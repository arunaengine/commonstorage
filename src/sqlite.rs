// SPDX-License-Identifier: MIT OR Apache-2.0
//! The adapter for SQLite: one file with a table per keyspace and a write log, one connection
//! that writes and a pool of others that read.

mod errors;
mod files;
mod journal;
mod pool;
mod table;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, PoisonError, RwLock};
use std::thread::JoinHandle;

use crate::buffered::{Buffered, CommitLog, CommitWrites, KeyspaceId};
use crate::config::{Durability, KeyspaceOptions, OpenOptions, Strengths};
use crate::engine::Engine;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::files::{Files, Role};
use crate::sqlite::journal::Journal;
use crate::sqlite::pool::{Pool, SqliteSnapshot, read_sequence, run};
use crate::sqlite::table::{SqliteTable, TableInfo};
use crate::sqlite::writer::SqliteBatch;

/// Older releases can damage a file while one connection writes and another copies the log.
const OLDEST_VERSION: i32 = 3_051_003;
/// The writer keeps its cache over commits, so it gets a quarter of what the caller allows.
/// Those of readers start empty after every commit and stay small.
const WRITER_CACHE: u64 = 16 << 20;

/// An open SQLite database.
#[derive(Clone)]
pub(crate) struct Sqlite(Arc<State>);

/// The parts close in this order: readers, the log with its writer, and last the lock.
pub(crate) struct State {
    pool: Pool,
    tables: RwLock<Tables>,
    commits: Arc<CommitLog>,
    transactions: bool,
    files: Arc<Files>,
    journal: Arc<Journal>,
    thread: Option<JoinHandle<()>>,
    _lock: File,
}

#[derive(Default)]
struct Tables {
    names: BTreeMap<String, Arc<TableInfo>>,
    ids: HashMap<KeyspaceId, Arc<TableInfo>>,
}

impl Sqlite {
    pub(crate) fn open(folder: &Path, options: &OpenOptions) -> Result<Self> {
        if rusqlite::version_number() < OLDEST_VERSION {
            let message = format!("SQLite {} is too old", rusqlite::version());
            return Err(Error::new(ErrorKind::Unsupported, message));
        }
        let files = Arc::new(Files::new(folder)?);
        let lock = files.lock()?;
        files.create_missing()?;
        let cache_bytes = (options.cache_bytes.unwrap_or(0) / 4).max(WRITER_CACHE);
        let writer = files.open_writer(cache_bytes)?;
        let mut tables = Tables::default();
        for table in TableInfo::load(&writer)? {
            tables.add(Arc::new(table));
        }
        let copier = files.connect(Role::Copier)?;
        // A connection that has read nothing yet does not know that there is a log to copy.
        read_sequence(&copier)?;
        let log = files.open_log()?;
        let journal = Arc::new(Journal::new(log, copier, writer, options.journal_bytes)?);
        let thread = {
            let journal = Arc::clone(&journal);
            let builder = std::thread::Builder::new().name("sqlite-journal".to_owned());
            builder.spawn(move || journal.run())?
        };
        Ok(Self(Arc::new(State {
            pool: Pool::new(Arc::clone(&files)),
            tables: RwLock::new(tables),
            commits: Arc::default(),
            transactions: options.transactions,
            files,
            journal,
            thread: Some(thread),
            _lock: lock,
        })))
    }

    fn handle(&self, info: Arc<TableInfo>) -> SqliteTable {
        SqliteTable {
            state: Arc::clone(&self.0),
            info,
        }
    }
}

impl State {
    fn find(&self, name: &str) -> Option<Arc<TableInfo>> {
        let tables = self.tables.read().unwrap_or_else(PoisonError::into_inner);
        tables.names.get(name).cloned()
    }

    fn table(&self, id: KeyspaceId) -> Result<Arc<TableInfo>> {
        let tables = self.tables.read().unwrap_or_else(PoisonError::into_inner);
        let table = tables.ids.get(&id).cloned();
        table.ok_or_else(|| Error::deleted(&id.to_string()))
    }

    fn snapshot(self: &Arc<Self>) -> Result<SqliteSnapshot> {
        SqliteSnapshot::begin(self, self.pool.take()?)
    }

    /// Commits `writes` and returns the number of the commit.
    fn apply(&self, writes: &CommitWrites, durability: Durability) -> Result<u64> {
        let mut tables = Vec::with_capacity(writes.len());
        for (id, rows) in writes {
            tables.push((self.table(*id)?, rows));
        }
        tables.sort_unstable_by_key(|(table, _)| table.id);
        let mut turn = self.journal.writer()?;
        let sequence = turn.sequence() + 1;
        turn.commit(durability, sequence, |connection| {
            (tables.iter()).try_for_each(|(table, rows)| table.write(connection, rows))
        })?;
        Ok(sequence)
    }

    /// Transactions need not know of it, since none conflicts with it.
    fn clear(&self, table: &TableInfo) -> Result<()> {
        let mut turn = self.journal.writer()?;
        let sequence = turn.sequence() + 1;
        turn.commit(Durability::Buffer, sequence, |connection| {
            run(connection, table.clear_sql())
        })?;
        drop(turn);
        self.journal.ask();
        Ok(())
    }
}

impl Drop for State {
    fn drop(&mut self) {
        self.journal.stop();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Tables {
    fn add(&mut self, table: Arc<TableInfo>) {
        self.names.insert(table.name.clone(), Arc::clone(&table));
        self.ids.insert(table.id, table);
    }
}

impl Engine for Sqlite {
    type Keyspace = SqliteTable;
    type Snapshot = SqliteSnapshot;
    type Transaction = Buffered<SqliteSnapshot>;
    type Batch = SqliteBatch;

    fn open_keyspace(&self, name: &str, options: &KeyspaceOptions) -> Result<SqliteTable> {
        if let Some(table) = self.0.find(name) {
            return Ok(self.handle(table));
        }
        let mut turn = self.0.journal.writer()?;
        // Another thread may have created it before this one got its turn.
        if let Some(table) = self.0.find(name) {
            return Ok(self.handle(table));
        }
        let id = turn.sequence() + 1;
        let table = Arc::new(TableInfo::new(id, name, options.small_rows));
        turn.commit(Durability::Buffer, id, |connection| {
            table.create(connection)
        })?;
        let mut tables = (self.0.tables.write()).unwrap_or_else(PoisonError::into_inner);
        tables.add(Arc::clone(&table));
        Ok(self.handle(table))
    }

    fn has_keyspace(&self, name: &str) -> Result<bool> {
        Ok(self.0.find(name).is_some())
    }

    fn keyspace_names(&self) -> Result<Vec<String>> {
        let tables = (self.0.tables.read()).unwrap_or_else(PoisonError::into_inner);
        Ok(tables.names.keys().cloned().collect())
    }

    fn snapshot(&self) -> Result<SqliteSnapshot> {
        self.0.snapshot()
    }

    /// Asks the file, since a commit is visible there a moment before the writer knows it.
    fn sequence(&self) -> Result<u64> {
        self.0.pool.read(read_sequence)
    }

    fn raise_sequence(&self, least: u64) -> Result<()> {
        let mut turn = self.0.journal.writer()?;
        match least > turn.sequence() {
            true => turn.commit(Durability::Buffer, least, |_| Ok(())),
            false => Ok(()),
        }
    }

    fn batch(&self) -> Result<SqliteBatch> {
        Ok(SqliteBatch::new(Arc::clone(&self.0)))
    }

    fn transaction(&self) -> Result<Self::Transaction> {
        // Taken before the commit log is locked, since opening a connection takes a while.
        let connection = self.0.pool.take()?;
        let open = || {
            let snapshot = SqliteSnapshot::begin(&self.0, connection)?;
            let sequence = snapshot.sequence();
            Ok((snapshot, sequence))
        };
        let (snapshot, ticket) = self.0.commits.begin(open)?;
        Ok(Buffered::new(snapshot, ticket))
    }

    fn sync(&self, durability: Durability) -> Result<()> {
        self.0.journal.sync(durability)
    }

    fn is_refused(&self) -> bool {
        self.0.journal.check().is_err()
    }

    fn strengths(&self) -> Strengths {
        Strengths {
            cheap_syncs: false,
            deletes_in_place: true,
        }
    }

    fn disk_bytes(&self) -> Result<u64> {
        // Opening the file here would release the locks of all connections.
        let database = self.0.files.database.metadata()?.len();
        Ok(database + self.0.journal.bytes()?)
    }

    fn journal_bytes(&self) -> Result<u64> {
        self.0.journal.bytes()
    }

    fn journal_files(&self) -> usize {
        1
    }

    fn buffer_bytes(&self) -> u64 {
        0
    }

    fn trim_journal(&self) -> Result<()> {
        self.0.journal.copy().map(drop)
    }
}
