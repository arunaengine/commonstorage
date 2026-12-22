// SPDX-License-Identifier: MIT OR Apache-2.0
//! Connections for reads. A snapshot keeps one for itself, every other read borrows one.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::Connection;

use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::State;
use crate::sqlite::errors::named_error;
use crate::sqlite::files::{Files, Role};
use crate::sqlite::numbers::Numbers;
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
    /// Pins the state of the last visible commit.
    pub(crate) fn begin(state: &Arc<State>, idle: IdleConnection) -> Result<Self> {
        let IdleConnection { connection, parked } = idle;
        let fix = || {
            if !connection.is_autocommit() {
                run(&connection, "COMMIT")?;
            }
            run(&connection, "BEGIN")?;
            // Only the first read fixes the state. This one loads no page of a table.
            (connection.prepare_cached("SELECT 1 FROM database WHERE 0"))
                .and_then(|mut statement| statement.exists([]))
                .map(drop)
                .map_err(named_error)
        };
        let stored = || read_sequence(&connection);
        let numbers = &state.journal.numbers;
        let sequence = match parked {
            Some(sequence) if numbers.is_last(sequence) => sequence,
            _ => numbers.of_state(fix, stored)?,
        };
        Ok(Self(Arc::new(Pin {
            state: Arc::clone(state),
            connection: Mutex::new(Some(connection)),
            sequence,
        })))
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

impl Drop for Pin {
    fn drop(&mut self) {
        let connection = self.connection.get_mut();
        let connection = connection.unwrap_or_else(PoisonError::into_inner).take();
        if let Some(connection) = connection {
            // The next reader gets this state as it is if nothing was committed until then.
            let parks =
                !connection.is_autocommit() && self.state.journal.numbers.is_last(self.sequence);
            let parked = parks.then_some(self.sequence);
            self.state.pool.give(IdleConnection { connection, parked });
        }
        self.state.journal.note_end(self.sequence);
    }
}

/// Idle connections for reads.
pub(crate) struct Pool {
    files: Arc<Files>,
    idle: Mutex<Idle>,
    kept: usize,
}

#[derive(Default)]
struct Idle {
    connections: Vec<IdleConnection>,
    /// Whether no connection may be parked now.
    clears: bool,
}

pub(crate) struct IdleConnection {
    pub(crate) connection: Connection,
    /// The number of the state in which the connection still is.
    pub(crate) parked: Option<u64>,
}

impl IdleConnection {
    /// Ends the state it is in. A connection that cannot do so is of no use.
    fn leave(&mut self) -> Result<()> {
        self.parked = None;
        match self.connection.is_autocommit() {
            true => Ok(()),
            false => run(&self.connection, "COMMIT"),
        }
    }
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

    fn lock(&self) -> MutexGuard<'_, Idle> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// An idle connection or a new one. It never waits for one to come back, since the caller
    /// may be the thread that has to end the snapshots that hold them.
    pub(crate) fn take(&self) -> Result<IdleConnection> {
        let idle = self.lock().connections.pop();
        match idle {
            Some(idle) => Ok(idle),
            None => {
                let connection = self.files.connect(Role::Reader)?;
                // Loads the names of all tables now, and not while the caller holds a lock.
                read_sequence(&connection)?;
                let parked = None;
                Ok(IdleConnection { connection, parked })
            }
        }
    }

    /// Keeps a connection for the next read, unless its last one failed.
    fn give(&self, mut idle: IdleConnection) {
        if idle.parked.is_none() && idle.leave().is_err() {
            return;
        }
        let mut kept = self.lock();
        if kept.clears && idle.leave().is_err() {
            return;
        }
        if kept.connections.len() < self.kept {
            kept.connections.push(idle);
        }
    }

    /// Lets all idle connections leave their state, which may be one that holds the log.
    pub(crate) fn clear(&self) {
        let mut idle = self.lock();
        idle.connections.retain_mut(|idle| idle.leave().is_ok());
    }

    /// Whether connections that come back have to leave their state at once.
    pub(crate) fn keep_clear(&self, clears: bool) {
        self.lock().clears = clears;
    }

    /// Closes all idle connections.
    pub(crate) fn close(&self) {
        self.lock().connections.clear();
    }

    /// Runs one read of the latest rows. A connection whose read failed is closed.
    pub(crate) fn read<T>(
        &self,
        numbers: &Numbers,
        read: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        let mut idle = self.take()?;
        if !idle
            .parked
            .is_some_and(|sequence| numbers.is_last(sequence))
        {
            idle.leave()?;
        }
        let value = read(&idle.connection)?;
        self.give(idle);
        Ok(value)
    }
}

/// The number that the file holds in the state that `connection` sees.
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
