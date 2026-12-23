// SPDX-License-Identifier: MIT OR Apache-2.0
//! Connections for reads. A snapshot keeps one for itself, every other read borrows one.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use rusqlite::Connection;

use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::State;
use crate::sqlite::errors::named_error;
use crate::sqlite::files::{Files, Role};
use crate::sqlite::numbers::Numbers;
use crate::sqlite::table::TableInfo;

/// Parts of the list of open snapshots, so that threads seldom wait for each other there.
const PARTS: usize = 32;
/// Pause between two looks at the snapshots that a commit waits for.
const WAIT_POLL: Duration = Duration::from_millis(1);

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
    pub(crate) fn begin(state: &Arc<State>, start: Start) -> Result<Self> {
        let IdleConnection { connection, parked } = match start {
            Start::Idle(idle) => idle,
            Start::Shared(open) if state.journal.numbers.is_last(open.sequence()) => {
                return Ok(open);
            }
            // Something was committed since it was chosen.
            Start::Shared(_) => state.pool.take()?,
        };
        let fix = || fix_state(&connection);
        let stored = || read_sequence(&connection);
        let numbers = &state.journal.numbers;
        let sequence = match parked {
            Some(sequence) if numbers.is_last(sequence) => sequence,
            _ => numbers.of_state(fix, stored)?,
        };
        let pin = Arc::new(Pin {
            state: Arc::clone(state),
            connection: Mutex::new(Some(connection)),
            sequence,
        });
        state.pool.enter(&pin);
        Ok(Self(pin))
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

impl Pin {
    /// Begins its state again, which has to be the present one still. If the log is copied as a
    /// whole by now, the state needs only the database file from then on.
    fn renew(&self) {
        let connection = self.connection.lock();
        let mut connection = connection.unwrap_or_else(PoisonError::into_inner);
        let failed = |open: &Connection| !open.is_autocommit() && fix_state(open).is_err();
        if connection.as_ref().is_some_and(failed) {
            // It could show a later state from now on, so its reads have to fail.
            *connection = None;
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
        self.state.pool.leave(self);
        self.state.journal.note_end(self.sequence);
    }
}

/// What a snapshot begins with.
pub(crate) enum Start {
    Idle(IdleConnection),
    /// An open snapshot, which serves as long as it shows the last commit.
    Shared(SqliteSnapshot),
}

/// Idle connections for reads.
pub(crate) struct Pool {
    files: Arc<Files>,
    idle: Mutex<Idle>,
    kept: usize,
    open: [Part; PARTS],
}

/// A part of the open snapshots. Threads that use different ones share no cache line.
#[derive(Default)]
#[repr(align(128))]
struct Part(Mutex<Pins>);

/// Open snapshots by the number of their state and their place in memory, the oldest first.
type Pins = BTreeMap<(u64, usize), Weak<Pin>>;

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
            open: Default::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Idle> {
        lock(&self.idle)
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

    /// What the next snapshot begins with. Opening a connection takes much longer than waiting
    /// for a short read, so a crowd of snapshots with one state shares those that it has.
    pub(crate) fn start(&self, numbers: &Numbers) -> Result<Start> {
        let idle = self.lock().connections.pop();
        let shared = || self.share(numbers.last()?).map(Start::Shared);
        match idle.map(Start::Idle).or_else(shared) {
            Some(start) => Ok(start),
            None => self.take().map(Start::Idle),
        }
    }

    /// The open snapshot of the commit `last` that the fewest share, if there are many.
    fn share(&self, last: u64) -> Option<SqliteSnapshot> {
        let pins = self.shown(last);
        let many = pins.len() >= self.kept / 2;
        let least = pins.into_iter().min_by_key(Arc::strong_count);
        least.filter(|_| many).map(SqliteSnapshot)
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

    /// The open snapshots that have the one at `place` among them.
    fn part(&self, place: usize) -> MutexGuard<'_, Pins> {
        lock(&self.open[place / size_of::<Pin>() % PARTS].0)
    }

    fn enter(&self, pin: &Arc<Pin>) {
        let place = Arc::as_ptr(pin).addr();
        let pins = &mut self.part(place);
        pins.insert((pin.sequence, place), Arc::downgrade(pin));
    }

    fn leave(&self, pin: &Pin) {
        let place = std::ptr::from_ref(pin).addr();
        self.part(place).remove(&(pin.sequence, place));
    }

    /// Connections that open snapshots hold.
    #[cfg(test)]
    pub(crate) fn open_connections(&self) -> usize {
        self.open.iter().map(|part| lock(&part.0).len()).sum()
    }

    /// The number of the oldest open snapshot.
    pub(crate) fn oldest(&self) -> Option<u64> {
        let first = |part: &Part| lock(&part.0).keys().next().copied();
        let oldest = self.open.iter().filter_map(first).min();
        oldest.map(|(sequence, _)| sequence)
    }

    /// Whether every open snapshot shows the commit `last`. Waits up to `patience` for the end
    /// of older ones.
    pub(crate) fn outlast(&self, last: u64, patience: Duration) -> bool {
        let start = Instant::now();
        while self.oldest().is_some_and(|oldest| oldest < last) {
            if start.elapsed() >= patience {
                return false;
            }
            std::thread::sleep(WAIT_POLL);
        }
        true
    }

    /// The open snapshots of the commit `last`, which is the last.
    fn shown(&self, last: u64) -> Vec<Arc<Pin>> {
        let mut pins = Vec::new();
        for part in &self.open {
            let part = lock(&part.0);
            let shown = part.range((last, 0)..);
            pins.extend(shown.filter_map(|(_, pin)| pin.upgrade()));
        }
        pins
    }

    /// Lets the open snapshots of the last commit do without the log, which is copied. The
    /// caller has the turn to write, so that they still show the same.
    pub(crate) fn renew(&self, last: u64) {
        for pin in self.shown(last) {
            pin.renew();
        }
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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Ends the state that `connection` is in and fixes the present one.
fn fix_state(connection: &Connection) -> Result<()> {
    if !connection.is_autocommit() {
        run(connection, "COMMIT")?;
    }
    run(connection, "BEGIN")?;
    // Only the first read fixes the state. This one loads no page of a table.
    (connection.prepare_cached("SELECT 1 FROM database WHERE 0"))
        .and_then(|mut statement| statement.exists([]))
        .map(drop)
        .map_err(named_error)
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
