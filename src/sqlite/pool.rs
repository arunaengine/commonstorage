// SPDX-License-Identifier: MIT OR Apache-2.0
//! Connections for reads. Each stays in its state for as long as the rows in memory complete it,
//! and snapshots share those that are left when there are many.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use rusqlite::Connection;

use crate::error::{Error, ErrorKind, Result};
#[cfg(test)]
use crate::gate::pause;
use crate::gate::thread_number;
use crate::sqlite::State;
use crate::sqlite::errors::named_error;
use crate::sqlite::files::{Files, Role};
use crate::sqlite::recent::{Base, View};
use crate::sqlite::table::TableInfo;

/// Parts of the list of open snapshots, so that threads seldom wait for each other there.
const PARTS: usize = 32;
/// Connections that the snapshots of one layer may have when all others are in use.
const FEW: usize = 4;
/// Pause between two looks at the reads that a close waits for.
const WAIT_POLL: Duration = Duration::from_millis(1);

/// One state of the whole database: the older one that a connection holds, and what the commits
/// after it have written.
#[derive(Clone)]
pub(crate) struct SqliteSnapshot {
    pin: Arc<Pin>,
    pub(crate) view: View,
}

/// A read transaction on a connection of its own.
pub(crate) struct Pin {
    state: Arc<State>,
    connection: Arc<PinnedConnection>,
    /// What the tables have in the state of the connection.
    base: Base,
    /// The number of its first snapshot. Those that share it are later.
    sequence: u64,
}

impl SqliteSnapshot {
    /// Shows the last visible commit.
    pub(crate) fn begin(state: &Arc<State>, start: Start) -> Result<Self> {
        let recent = &state.journal.recent;
        let IdleConnection { connection, parked } = match start {
            Start::Idle(idle) => idle,
            Start::Shared(pin) => {
                let view = recent.view();
                if view.completes(pin.base) {
                    return Ok(Self { pin, view });
                }
                #[cfg(test)]
                pause("shared");
                // Its rows have left memory since it was chosen.
                state.pool.take()?
            }
        };
        // The layers are looked at after the state of the connection has begun, so that they show
        // every commit whose rows the tables may have there.
        let mut view = recent.view();
        let mut parked = parked.filter(|base| view.completes(*base));
        let base = loop {
            if let Some(base) = parked {
                break base;
            }
            let _held = recent.hold();
            let base = recent.base();
            fix_state(&connection)?;
            view = recent.view();
            parked = Some(base).filter(|base| view.completes(*base));
        };
        let pin = Arc::new(Pin {
            state: Arc::clone(state),
            connection: Arc::new(Mutex::new(Some(connection))),
            base,
            sequence: view.sequence,
        });
        state.pool.enter(&pin);
        // A close has either found it there or is found here.
        if state.pool.is_closed() {
            pin.take();
            return Err(Error::closed());
        }
        Ok(Self { pin, view })
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.view.sequence
    }

    /// Lets another snapshot begin as one that shares this connection.
    #[cfg(test)]
    pub(crate) fn shared(&self) -> Start {
        Start::Shared(Arc::clone(&self.pin))
    }

    /// The last commit up to which the tables have all rows in the state of the connection.
    #[cfg(test)]
    pub(crate) fn moved(&self) -> u64 {
        self.pin.base.moved
    }

    /// Runs `read` on the rows of `table` in the older state, or answers `absent` when the table
    /// was not there yet.
    pub(crate) fn read_table<T>(
        &self,
        table: &TableInfo,
        absent: T,
        read: impl FnOnce(&Connection) -> Result<T>,
    ) -> Result<T> {
        if table.id > self.pin.base.last {
            return match self.pin.state.pool.is_closed() {
                true => Err(Error::closed()),
                false => Ok(absent),
            };
        }
        let connection = self.pin.connection.lock();
        // SQLite ends a transaction whose read failed. Rows of later commits would follow.
        match &*connection.unwrap_or_else(PoisonError::into_inner) {
            Some(connection) if !connection.is_autocommit() => read(connection),
            _ if self.pin.state.pool.is_closed() => Err(Error::closed()),
            _ => {
                let message = "an earlier failed read has ended this snapshot";
                Err(Error::new(ErrorKind::Io, message))
            }
        }
    }
}

impl Pin {
    /// Takes the connection away once no read uses it.
    fn take(&self) -> Option<ReadConnection> {
        let connection = self.connection.lock();
        connection.unwrap_or_else(PoisonError::into_inner).take()
    }

    /// Begins its state again, while nobody writes and no row was moved that its snapshots do not
    /// show. If the log is copied as a whole by now, it needs only the database file then.
    fn renew(connection: &PinnedConnection) {
        let mut connection = lock(connection);
        let failed = |open: &ReadConnection| !open.is_autocommit() && fix_state(open).is_err();
        if connection.as_ref().is_some_and(failed) {
            // It could show later rows from now on, so its reads have to fail.
            *connection = None;
        }
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        if let Some(connection) = self.take() {
            // The next reader gets this state as it is if the rows in memory complete it.
            let parked = (!connection.is_autocommit()).then_some(self.base);
            self.state.pool.give(IdleConnection { connection, parked });
        }
        self.state.pool.leave(self);
        self.state.journal.note_end(self.sequence);
    }
}

/// What a snapshot begins with.
pub(crate) enum Start {
    Idle(IdleConnection),
    /// That of an open snapshot, which serves as long as its state can be completed.
    Shared(Arc<Pin>),
}

/// Idle connections for reads.
pub(crate) struct Pool {
    files: Arc<Files>,
    /// Each thread begins with a part of its own, so it mostly finds the connection again whose
    /// cache it has filled.
    idle: Box<[Part<Idle>]>,
    kept: usize,
    open: [Part<Pins>; PARTS],
    /// Set by a close, after which no connection is given or taken back.
    closed: AtomicBool,
    /// Every connection has a clone, so that a close can wait for those that are in use.
    using: Arc<()>,
}

/// Threads that use different parts share no cache line.
#[derive(Default)]
#[repr(align(128))]
struct Part<T>(Mutex<T>);

/// A connection for reads.
pub(crate) struct ReadConnection {
    connection: Connection,
    /// Dropped after the connection, which is closed by then.
    _using: Arc<()>,
}

impl std::ops::Deref for ReadConnection {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.connection
    }
}

/// Gone after a close.
type PinnedConnection = Mutex<Option<ReadConnection>>;

/// Open connections by the number of their first snapshot and their place in memory.
type Pins = BTreeMap<(u64, usize), (Weak<Pin>, Arc<PinnedConnection>)>;

#[derive(Default)]
struct Idle {
    connections: Vec<IdleConnection>,
    /// Whether no connection may be parked now.
    clears: bool,
}

pub(crate) struct IdleConnection {
    pub(crate) connection: ReadConnection,
    /// What the tables have in the state in which the connection still is.
    pub(crate) parked: Option<Base>,
}

impl IdleConnection {
    /// Ends the state it is in. A connection that cannot do so is of no use.
    pub(crate) fn leave(&mut self) -> Result<()> {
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
            idle: (0..cores.max(4)).map(|_| Part::default()).collect(),
            kept: (cores * 2).max(8),
            open: Default::default(),
            closed: AtomicBool::new(false),
            using: Arc::default(),
        }
    }

    /// All parts of the idle connections, that of this thread first.
    fn idle(&self) -> impl Iterator<Item = MutexGuard<'_, Idle>> {
        let own = thread_number() % self.idle.len();
        let (others, first) = self.idle.split_at(own);
        first.iter().chain(others).map(|part| lock(&part.0))
    }

    fn pop(&self) -> Option<IdleConnection> {
        self.idle().find_map(|mut idle| idle.connections.pop())
    }

    /// An idle connection or a new one. It never waits for one to come back, since the caller
    /// may be the thread that has to end the snapshots that hold them.
    pub(crate) fn take(&self) -> Result<IdleConnection> {
        // Before the look at the idle ones, so that a close waits for it or is found here.
        let using = Arc::clone(&self.using);
        match self.pop() {
            Some(idle) => Ok(idle),
            None if self.is_closed() => Err(Error::closed()),
            None => {
                #[cfg(test)]
                pause("opening");
                let connection = ReadConnection {
                    connection: self.files.connect(Role::Reader)?,
                    _using: using,
                };
                // Loads the names of all tables now, and not while the caller holds a lock.
                read_sequence(&connection)?;
                if self.is_closed() {
                    return Err(Error::closed());
                }
                let parked = None;
                Ok(IdleConnection { connection, parked })
            }
        }
    }

    /// What the next snapshot begins with. Opening a connection takes much longer than waiting
    /// for a short read, so a crowd of snapshots with one state shares those that it has.
    pub(crate) fn start(&self, view: impl FnOnce() -> View) -> Result<Start> {
        let shared = || self.share(&view()).map(Start::Shared);
        match self.pop().map(Start::Idle).or_else(shared) {
            Some(start) => Ok(start),
            None => self.take().map(Start::Idle),
        }
    }

    /// The connection that the fewest snapshots share among those that can show `view`, if there
    /// are many.
    fn share(&self, view: &View) -> Option<Arc<Pin>> {
        let (mut open, mut fitting) = (0, Vec::new());
        for part in &self.open {
            let part = lock(&part.0);
            open += part.len();
            // One of them may end here, which takes the lock of its part.
            let pins: Vec<_> = part.values().filter_map(|(pin, _)| pin.upgrade()).collect();
            drop(part);
            fitting.extend(pins.into_iter().filter(|pin| view.completes(pin.base)));
        }
        let many = if open < self.kept { self.kept / 2 } else { FEW };
        let many = fitting.len() >= many;
        let least = fitting.into_iter().min_by_key(Arc::strong_count);
        least.filter(|_| many)
    }

    /// Keeps a connection for the next read, unless its last one failed.
    fn give(&self, mut idle: IdleConnection) {
        if idle.parked.is_none() && idle.leave().is_err() {
            return;
        }
        let most = self.kept.div_ceil(self.idle.len());
        let Some(mut kept) = self.idle().find(|kept| kept.connections.len() < most) else {
            return;
        };
        if !self.is_closed() && (!kept.clears || idle.leave().is_ok()) {
            kept.connections.push(idle);
        }
    }

    /// Lets all idle connections leave their state, which may be one that holds the log.
    pub(crate) fn clear(&self) {
        for mut idle in self.idle() {
            idle.connections.retain_mut(|idle| idle.leave().is_ok());
        }
    }

    /// Whether connections that come back have to leave their state at once.
    pub(crate) fn keep_clear(&self, clears: bool) {
        self.idle().for_each(|mut idle| idle.clears = clears);
    }

    /// The open snapshots that have the one at `place` among them.
    fn part(&self, place: usize) -> MutexGuard<'_, Pins> {
        lock(&self.open[place / size_of::<Pin>() % PARTS].0)
    }

    fn enter(&self, pin: &Arc<Pin>) {
        let place = Arc::as_ptr(pin).addr();
        let pins = &mut self.part(place);
        let open = (Arc::downgrade(pin), Arc::clone(&pin.connection));
        pins.insert((pin.sequence, place), open);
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
        let first = |part: &Part<Pins>| lock(&part.0).keys().next().copied();
        let oldest = self.open.iter().filter_map(first).min();
        oldest.map(|(sequence, _)| sequence)
    }

    /// Lets connections of snapshots that show the commit `least` begin the present state of the
    /// file. The tables have no row of a later commit, and the caller has the turn to write, so
    /// they still show the same.
    pub(crate) fn renew(&self, least: u64) {
        for part in &self.open {
            let part = lock(&part.0);
            // The thread of the log comes here too. The database could end with a snapshot that
            // it holds, and that waits for this thread.
            let open = part.range((least, 0)..);
            let open: Vec<_> = open.map(|(_, (_, held))| Arc::clone(held)).collect();
            drop(part);
            #[cfg(test)]
            if !open.is_empty() {
                pause("renewing");
            }
            open.iter().for_each(|connection| Pin::renew(connection));
        }
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// Closes all connections, also those of open snapshots, once no read uses them.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.idle().for_each(|mut idle| idle.connections.clear());
        for part in &self.open {
            let part = lock(&part.0);
            let pins: Vec<_> = part.values().filter_map(|(pin, _)| pin.upgrade()).collect();
            drop(part);
            pins.iter().for_each(|pin| drop(pin.take()));
        }
        // Whoever has one in hand finds the note above soon.
        while Arc::strong_count(&self.using) > 1 {
            #[cfg(test)]
            pause("waiting");
            std::thread::sleep(WAIT_POLL);
        }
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
