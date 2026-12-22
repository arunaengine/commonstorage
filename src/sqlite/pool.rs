// SPDX-License-Identifier: MIT OR Apache-2.0
//! Connections for reads. A snapshot keeps one for itself, every other read borrows one.

use std::sync::{Arc, Mutex, PoisonError};

use byteview::ByteView;
use rusqlite::Connection;

use crate::buffered::{BaseSnapshot, KeyspaceId};
use crate::engine::KeyBounds;
use crate::error::{Error, ErrorKind, Result};
use crate::paged::Page;
use crate::sqlite::State;
use crate::sqlite::errors::named_error;
use crate::sqlite::files::{Files, Role};
use crate::sqlite::table::TableInfo;

/// One state of the whole database, held by a read transaction on a connection of its own.
#[derive(Clone)]
pub(crate) struct SqliteSnapshot(Arc<Pin>);

struct Pin {
    state: Arc<State>,
    connection: Mutex<Option<Connection>>,
    sequence: u64,
}

impl SqliteSnapshot {
    /// Pins the state of the last visible commit on `connection`.
    pub(crate) fn begin(state: &Arc<State>, connection: Connection) -> Result<Self> {
        run(&connection, "BEGIN")?;
        // The first read fixes the state, so the number belongs to exactly this one.
        let sequence = read_sequence(&connection)?;
        Ok(Self(Arc::new(Pin {
            state: Arc::clone(state),
            connection: Mutex::new(Some(connection)),
            sequence,
        })))
    }

    pub(crate) fn state(&self) -> &Arc<State> {
        &self.0.state
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.0.sequence
    }

    /// Runs `read` on the rows of `table`, or answers `absent` when this state is older.
    pub(crate) fn read_table<T>(
        &self,
        table: &TableInfo,
        absent: T,
        read: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        if table.id > self.0.sequence {
            return Ok(absent);
        }
        let connection = self.0.connection.lock();
        // SQLite ends a transaction whose read failed. Rows of later commits would follow.
        match &*connection.unwrap_or_else(PoisonError::into_inner) {
            Some(connection) if !connection.is_autocommit() => read(connection),
            _ => {
                let message = "an earlier failed read has ended this snapshot";
                Err(Error::new(ErrorKind::Io, message))
            }
        }
    }
}

impl BaseSnapshot for SqliteSnapshot {
    fn read(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<ByteView>> {
        let table = self.0.state.table(keyspace)?;
        self.read_table(&table, None, |connection| table.get(connection, key))
    }

    fn size(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<u32>> {
        let table = self.0.state.table(keyspace)?;
        self.read_table(&table, None, |connection| table.size(connection, key))
    }

    fn page(
        &self,
        keyspace: KeyspaceId,
        bounds: KeyBounds<'_>,
        reverse: bool,
        limit: usize,
    ) -> Result<Page> {
        let table = self.0.state.table(keyspace)?;
        self.read_table(&table, Page::of(Vec::new(), limit), |connection| {
            table.page(connection, bounds, reverse, limit)
        })
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let connection = self.connection.get_mut();
        let connection = connection.unwrap_or_else(PoisonError::into_inner).take();
        if let Some(connection) = connection
            && run(&connection, "COMMIT").is_ok()
        {
            self.state.pool.give(connection);
        }
        self.state.journal.note_end(self.sequence);
    }
}

/// Idle connections for reads.
pub(crate) struct Pool {
    files: Arc<Files>,
    idle: Mutex<Vec<Connection>>,
    kept: usize,
}

impl Pool {
    pub(crate) fn new(files: Arc<Files>) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        Self {
            files,
            idle: Mutex::default(),
            kept: (cores * 2).max(8),
        }
    }

    /// An idle connection or a new one. It never waits for one to come back, since the caller
    /// may be the thread that has to end the snapshots that hold them.
    pub(crate) fn take(&self) -> Result<Connection> {
        let idle = self
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        match idle {
            Some(connection) => Ok(connection),
            None => {
                let connection = self.files.connect(Role::Reader)?;
                // Loads the names of all tables now, and not while the caller holds a lock.
                read_sequence(&connection)?;
                Ok(connection)
            }
        }
    }

    /// Keeps a connection without an open transaction for the next read.
    pub(crate) fn give(&self, connection: Connection) {
        let mut idle = self.idle.lock().unwrap_or_else(PoisonError::into_inner);
        if idle.len() < self.kept {
            idle.push(connection);
        }
    }

    /// Runs one read of the latest rows. A connection whose read failed is closed.
    pub(crate) fn read<T>(&self, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let connection = self.take()?;
        let value = read(&connection)?;
        self.give(connection);
        Ok(value)
    }
}

/// The number of the last commit that `connection` sees.
pub(crate) fn read_sequence(connection: &Connection) -> Result<u64> {
    let sequence: i64 = connection
        .prepare_cached("SELECT sequence FROM database WHERE id=0")
        .and_then(|mut statement| statement.query_row([], |row| row.get(0)))
        .map_err(named_error)?;
    u64::try_from(sequence).map_err(|error| Error::new(ErrorKind::Damaged, error))
}

/// Runs a statement that has no parameters and gives no rows.
pub(crate) fn run(connection: &Connection, sql: &str) -> Result<()> {
    connection
        .prepare_cached(sql)
        .and_then(|mut statement| statement.execute([]))
        .map(drop)
        .map_err(named_error)
}
