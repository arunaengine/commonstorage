// SPDX-License-Identifier: MIT OR Apache-2.0
//! The adapter for SQLite: one file with a table per keyspace and a write log, one connection
//! that writes and a pool of others that read.

mod errors;
mod files;
mod journal;
mod numbers;
mod pool;
mod recent;
mod table;
#[cfg(test)]
mod tests;
mod writer;

use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::thread::JoinHandle;

use crate::buffered::{Applier, Batch, Buffered, CommitLog, Writes};
use crate::config::{Durability, KeyspaceOptions, OpenOptions, Strengths};
use crate::engine::Engine;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::files::{Files, Role};
use crate::sqlite::journal::Journal;
use crate::sqlite::numbers::next_number;
use crate::sqlite::pool::{Pool, SqliteSnapshot, Start, read_sequence, run};
use crate::sqlite::table::{SqliteTable, TableInfo};

/// Older releases can damage a file while one connection writes and another copies the log.
const OLDEST_VERSION: i32 = 3_051_003;
/// The writer keeps its cache over commits, so it gets a quarter of what the caller allows.
/// Those of readers start empty after every commit and stay small.
const WRITER_CACHE: u64 = 16 << 20;

/// An open SQLite database.
#[derive(Clone)]
pub(crate) struct Sqlite(Arc<State>);

pub(crate) struct State {
    pool: Arc<Pool>,
    tables: RwLock<BTreeMap<String, Arc<TableInfo>>>,
    commits: Arc<CommitLog<SqliteTable>>,
    files: Arc<Files>,
    journal: Arc<Journal>,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Gone after a close, so that the folder can be opened again.
    lock: Mutex<Option<File>>,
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
        let tables = TableInfo::load(&writer)?.into_iter();
        let tables = tables.map(|table| (table.name.clone(), Arc::new(table)));
        let tables = tables.collect();
        let copier = files.connect(Role::Copier)?;
        // A connection that has read nothing yet does not know that there is a log to copy.
        read_sequence(&copier)?;
        let log = files.open_log()?;
        let pool = Arc::new(Pool::new(Arc::clone(&files)));
        let readers = Arc::clone(&pool);
        let journal = Journal::new(log, copier, writer, readers, options.journal_bytes)?;
        let journal = Arc::new(journal);
        let thread = {
            let journal = Arc::clone(&journal);
            let builder = std::thread::Builder::new().name("sqlite-journal".to_owned());
            builder.spawn(move || journal.run())?
        };
        Ok(Self(Arc::new(State {
            pool,
            tables: RwLock::new(tables),
            commits: Arc::default(),
            files,
            journal,
            thread: Mutex::new(Some(thread)),
            lock: Mutex::new(Some(lock)),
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
        tables.get(name).cloned()
    }

    fn snapshot(self: &Arc<Self>) -> Result<SqliteSnapshot> {
        SqliteSnapshot::begin(self, self.start()?)
    }

    fn start(&self) -> Result<Start> {
        (self.pool).start(|| self.journal.recent.view(&self.journal.numbers))
    }

    /// Transactions need not know of it, since none conflicts with it. It takes turns with the
    /// commits, so that it does not come between what a joined one has read and its rows.
    fn clear(&self, table: &TableInfo) -> Result<()> {
        let _lead = self.commits.lead();
        let mut turn = self.journal.writer()?;
        // It may write many pages, however short the statement is.
        let (last, sequence, bytes) = (turn.sequence(), turn.next(1), usize::MAX);
        turn.commit(Durability::Buffer, sequence, bytes, |connection| {
            self.journal.recent.part(last, sequence);
            run(connection, table.clear_sql())
        })?;
        drop(turn);
        self.journal.ask();
        Ok(())
    }
}

impl State {
    /// Closes the readers, then the log with its writer, and last the lock.
    fn close(&self) -> Result<()> {
        self.journal.stop();
        let mut thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(thread) = thread.take() {
            let _ = thread.join();
        }
        self.journal.close()?;
        drop((self.lock.lock().unwrap_or_else(PoisonError::into_inner)).take());
        Ok(())
    }
}

impl Drop for State {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl Engine for Sqlite {
    type Keyspace = SqliteTable;
    type Snapshot = SqliteSnapshot;
    type Transaction = Buffered<Self>;
    type Batch = Batch<Self>;

    fn open_keyspace(&self, name: &str, options: &KeyspaceOptions) -> Result<SqliteTable> {
        if let Some(table) = self.0.find(name) {
            return Ok(self.handle(table));
        }
        let mut turn = self.0.journal.writer()?;
        // Another thread may have created it before this one got its turn.
        if let Some(table) = self.0.find(name) {
            return Ok(self.handle(table));
        }
        let id = turn.next(1);
        let table = Arc::new(TableInfo::new(id, name, options.small_rows));
        turn.commit(Durability::Buffer, id, 0, |connection| {
            table.create(connection)
        })?;
        let mut tables = (self.0.tables.write()).unwrap_or_else(PoisonError::into_inner);
        tables.insert(table.name.clone(), Arc::clone(&table));
        Ok(self.handle(table))
    }

    fn has_keyspace(&self, name: &str) -> Result<bool> {
        Ok(self.0.find(name).is_some())
    }

    fn keyspace_names(&self) -> Result<Vec<String>> {
        let tables = (self.0.tables.read()).unwrap_or_else(PoisonError::into_inner);
        Ok(tables.keys().cloned().collect())
    }

    fn snapshot(&self) -> Result<SqliteSnapshot> {
        self.0.snapshot()
    }

    fn sequence(&self) -> Result<u64> {
        Ok(self.0.journal.numbers.last())
    }

    fn raise_sequence(&self, least: u64) -> Result<()> {
        let mut turn = self.0.journal.writer()?;
        match least > turn.sequence() {
            true => turn.commit(Durability::Buffer, next_number(least, 0), 0, |_| Ok(())),
            false => Ok(()),
        }
    }

    fn batch(&self) -> Result<Self::Batch> {
        Ok(Batch::new(self.clone()))
    }

    fn transaction(&self) -> Result<Self::Transaction> {
        // Taken before the commit log is locked, since opening a connection takes a while.
        let start = self.0.start()?;
        Buffered::begin(self, || SqliteSnapshot::begin(&self.0, start))
    }

    fn sync(&self, durability: Durability) -> Result<()> {
        self.0.journal.sync(durability)
    }

    fn close(&self) -> Result<()> {
        let synced = self.0.journal.sync(Durability::SyncAll);
        synced.and(self.0.close())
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
        self.0.journal.copy()
    }
}

impl Applier for Sqlite {
    fn log(&self) -> &Arc<CommitLog<SqliteTable>> {
        &self.0.commits
    }

    /// Neighbours in a table are written together. The last write to a key stays the last.
    fn arrange(writes: &mut Writes<SqliteTable>) {
        writes.rows.sort_by(|one, other| {
            let order = one.table.cmp(&other.table);
            order.then_with(|| one.key.cmp(&other.key))
        });
    }

    fn apply(&self, commits: &mut [Writes<SqliteTable>], durability: Durability) -> Result<u64> {
        let mut turn = self.0.journal.writer()?;
        let (last, sequence) = (turn.sequence(), turn.next(commits.len()));
        let bytes = commits.iter().map(|writes| writes.bytes).sum();
        turn.commit(durability, sequence, bytes, |connection| {
            for writes in &*commits {
                for rows in (writes.rows).chunk_by(|one, next| one.table == next.table) {
                    let table = &writes.tables[rows[0].table];
                    table.info.write(connection, rows)?;
                }
            }
            let crowd = || self.0.pool.has_crowd();
            (self.0.journal.recent).add((last, sequence), commits, crowd);
            Ok(())
        })?;
        Ok(sequence)
    }
}
