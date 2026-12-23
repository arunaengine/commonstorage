// SPDX-License-Identifier: MIT OR Apache-2.0
//! The write log: whose turn it is to write, the syncs, the thread that copies rows into the
//! database file, and what a failed write means for all of them.

use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard};
use std::time::Duration;

use rusqlite::config::DbConfig;
use rusqlite::wal::CheckpointMode;
use rusqlite::{Connection, DEFAULT_NAME, ErrorCode};

use crate::config::Durability;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::errors::{is_lost_sync, named_error};
use crate::sqlite::numbers::Numbers;
use crate::sqlite::pool::Pool;
use crate::sqlite::recent::Recent;
use crate::sqlite::writer::{WriteConnection, WriterTurn};

/// Bytes of one page in the log with its header.
const FRAME_BYTES: u64 = 4096 + 24;
const LOG_BYTES: u64 = 64 << 20;
const LEAST_BYTES: u64 = 1 << 20;
/// Bytes of the last commits that stay in memory, unless the log is so small that readers of an
/// older state would hold it.
const RECENT_BYTES: u64 = 16 << 20;
/// Tries to copy the log. The commit in the way of one needs some microseconds.
const COPY_TRIES: usize = 1_000;
/// Tries to copy the rest of a full log while all readers show the last commit.
const MARK_TRIES: usize = 3;
/// How long a commit waits for older snapshots at most, and only for a log of twice its limit.
const PATIENCE: Duration = Duration::from_millis(100);
/// Free pages that one step gives back. It holds up commits for some 16 milliseconds.
pub(crate) const VACUUM_PAGES: i64 = 1000;

/// The log of an open database. The writer closes last, since the last connection empties it.
pub(crate) struct Journal {
    /// Another handle of the log file, so that a sync needs no turn to write. Gone after a close.
    file: RwLock<Option<File>>,
    /// The turn to sync that handle.
    syncing: Mutex<()>,
    copier: Mutex<Connection>,
    writer: Mutex<WriteConnection>,
    /// Idle readers, which may be in an old state that needs the log.
    readers: Arc<Pool>,
    pub(crate) numbers: Numbers,
    pub(crate) recent: Recent,
    /// Set by a write or sync with an unknown outcome. Nothing is written after it.
    broken: AtomicBool,
    /// Set by a close, before it waits for those who use a connection.
    closed: AtomicBool,
    /// Frames at which the log is to start again from its beginning.
    limit: u32,
    /// Whether a full log is copied but for a little, so that a commit may start it again.
    ready: AtomicBool,
    /// The oldest snapshot when one kept a full log from being copied, or zero.
    held: AtomicU64,
    /// Commits that have waited for snapshots.
    #[cfg(test)]
    pub(crate) waits: AtomicU64,
    work: Mutex<Work>,
    wake: Condvar,
}

/// What the thread has to do.
#[derive(Default)]
struct Work {
    /// Frames in the log after the last commit.
    frames: u32,
    /// Frames at which the log is copied next.
    due: u32,
    /// Frames from which a commit waits for older snapshots.
    patient: u32,
    /// The commit and the frames since which new readers show the last commit from the file, so
    /// that a full log can start again.
    paused: Option<(u64, u32)>,
    /// The snapshot that stayed open for so long that this was in vain.
    vain: u64,
    grown: bool,
    asked: bool,
    stopped: bool,
    #[cfg(test)]
    running: bool,
}

impl Journal {
    pub(crate) fn new(
        file: File,
        copier: Connection,
        writer: Connection,
        readers: Arc<Pool>,
        bytes: Option<u64>,
    ) -> Result<Self> {
        let bytes = bytes.unwrap_or(LOG_BYTES).max(LEAST_BYTES);
        let limit = u32::try_from(bytes / FRAME_BYTES).unwrap_or(u32::MAX);
        writer
            .pragma_update(None, "journal_size_limit", bytes.min(1 << 40) as i64)
            .map_err(named_error)?;
        let work = Work {
            due: limit / 2,
            patient: limit.saturating_mul(2),
            ..Work::default()
        };
        let writer = WriteConnection::new(writer)?;
        Ok(Self {
            numbers: Numbers::new(writer.sequence()),
            recent: Recent::new(writer.sequence(), (bytes / 4).min(RECENT_BYTES) as usize),
            file: RwLock::new(Some(file)),
            syncing: Mutex::default(),
            copier: Mutex::new(copier),
            writer: Mutex::new(writer),
            readers,
            broken: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            limit,
            ready: AtomicBool::new(false),
            held: AtomicU64::new(0),
            #[cfg(test)]
            waits: AtomicU64::new(0),
            work: Mutex::new(work),
            wake: Condvar::new(),
        })
    }

    /// Waits for the turn to write. The flag is read with the turn held, so nothing is written
    /// after a commit that failed meanwhile.
    pub(crate) fn writer(&self) -> Result<WriterTurn<'_>> {
        let Ok(writer) = self.writer.lock() else {
            // A panic has left a commit open.
            self.broken.store(true, Ordering::Release);
            return Err(Error::refused());
        };
        self.check()?;
        Ok(WriterTurn::new(self, writer))
    }

    /// Fails after a close and once a write or sync had an unknown outcome.
    pub(crate) fn check(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::closed());
        }
        match self.broken.load(Ordering::Acquire) {
            true => Err(Error::refused()),
            false => Ok(()),
        }
    }

    /// Stops all writes after `error` and returns it.
    pub(crate) fn fail(&self, error: Error) -> Error {
        self.broken.store(true, Ordering::Release);
        error
    }

    /// Passes on an error of a write that certainly changed nothing. Later writes go on unless
    /// a sync was among what failed.
    pub(crate) fn pass(&self, error: Error) -> Error {
        match is_lost_sync(&error) {
            true => self.fail(error.unapplied()),
            false => error.unapplied(),
        }
    }

    /// Brings every visible commit to the disk. Each is in the log or in the database file,
    /// which SQLite syncs before it writes over the log.
    pub(crate) fn sync(&self, durability: Durability) -> Result<()> {
        // The system reports a failed write to one sync only, so the next waits for its note.
        let _turn = lock(&self.syncing);
        self.check()?;
        let file = self.file();
        let synced = match (durability, &*file) {
            (_, None) => return Err(Error::closed()),
            (Durability::Buffer, _) => return Ok(()),
            (Durability::SyncData, Some(file)) => file.sync_data(),
            (Durability::SyncAll, Some(file)) => file.sync_all(),
        };
        synced.map_err(|error| self.fail(error.into()))?;
        // Another sync may have failed and taken the report of lost pages with it.
        self.check()
    }

    pub(crate) fn bytes(&self) -> Result<u64> {
        match &*self.file() {
            Some(file) => Ok(file.metadata()?.len()),
            None => Err(Error::closed()),
        }
    }

    fn file(&self) -> RwLockReadGuard<'_, Option<File>> {
        self.file.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Copies rows from the log into the database file as far as no snapshot needs the old
    /// ones. Commits and reads go on meanwhile.
    pub(crate) fn copy(&self) -> Result<()> {
        self.readers.clear();
        let mut tries = 1;
        let (frames, copied) = loop {
            let checkpoint = self.checkpoint(&lock(&self.copier));
            match checkpoint {
                // It has met the head of the log while a commit was writing it.
                Err(error) if error.kind() == ErrorKind::Locked && tries < COPY_TRIES => {
                    tries += 1;
                    std::thread::yield_now();
                }
                result => break result?,
            }
        };
        let full = frames >= self.limit;
        // Without a snapshot in the way it has copied all frames that it has found.
        let hindered = frames.saturating_sub(copied) > self.limit / 4;
        let held = if full && hindered {
            self.readers.oldest().unwrap_or(0)
        } else {
            0
        };
        self.held.store(held, Ordering::Release);
        if full {
            self.pause_readers(frames, held);
        }
        self.ready.store(full && !hindered, Ordering::Release);
        Ok(())
    }

    /// Only readers of the last commit let a full log start again, so new ones begin there, unless
    /// the snapshot `held` has been in the way for too long.
    fn pause_readers(&self, frames: u32, held: u64) {
        let mut work = lock(&self.work);
        match work.paused {
            None if held == 0 || held != work.vain => {
                work.paused = Some((self.numbers.last(), frames));
            }
            Some((since, start)) if (1..since).contains(&held) && frames >= start + self.limit => {
                (work.paused, work.vain) = (None, held);
            }
            _ => {}
        }
        self.recent.pause(work.paused.is_some());
    }

    /// Lets the commit that has the turn start a full log from its beginning. That takes the
    /// rest of the copy, and no open snapshot from before the commit `last`, which is the last.
    pub(crate) fn start_again(&self, last: u64) {
        if !self.ready.load(Ordering::Acquire) || !self.outlasts(last) {
            return;
        }
        // While the thread copies the log, a later commit has less to do.
        let Ok(copier) = self.copier.try_lock() else {
            return;
        };
        // A try syncs files, so there is one after each copy at most.
        self.ready.store(false, Ordering::Release);
        self.readers.keep_clear(true);
        self.readers.clear();
        // SQLite notes only four places in the log where readers are. With more of them, those of
        // the last commit may hold an older place until they begin again.
        for _ in 0..MARK_TRIES {
            // An error that endangers the commit has stopped all writes.
            let Ok((frames, copied)) = self.checkpoint(&copier) else {
                break;
            };
            self.readers.renew(last);
            if copied == frames {
                break;
            }
        }
        self.readers.keep_clear(false);
    }

    /// Whether no snapshot is older than the last commit. Waiting for one may be in vain, so the
    /// log has to double before the next commit does so.
    fn outlasts(&self, last: u64) -> bool {
        if self.readers.outlast(last, Duration::ZERO) {
            return true;
        }
        let mut work = lock(&self.work);
        if work.frames < work.patient {
            return false;
        }
        work.patient = work.frames.saturating_mul(2);
        drop(work);
        #[cfg(test)]
        self.waits.fetch_add(1, Ordering::SeqCst);
        self.readers.outlast(last, PATIENCE)
    }

    /// Copies what it can without waiting for anyone, and returns the frames of the log and how
    /// many of them are copied.
    fn checkpoint(&self, copier: &Connection) -> Result<(u32, u32)> {
        self.check()?;
        let _copying = self.numbers.expect_sync();
        let count = |frames| u32::try_from(frames).unwrap_or(0);
        match copier.wal_checkpoint_v2(DEFAULT_NAME, CheckpointMode::PASSIVE) {
            Ok((frames, copied)) => Ok((count(frames), count(copied))),
            // After a failed sync the next one may succeed although the log has a hole.
            Err(error) if error.sqlite_error_code() == Some(ErrorCode::SystemIoFailure) => {
                Err(self.fail(named_error(error)))
            }
            Err(error) => Err(named_error(error)),
        }
    }

    /// Gives some free pages back. The file shrinks with the next copy.
    pub(crate) fn vacuum(&self) -> Result<()> {
        self.writer()?.vacuum()
    }

    /// Whether free pages take so much of the file that new rows will not fill them soon.
    fn wastes_space(&self) -> Result<bool> {
        let copier = lock(&self.copier);
        let count =
            |name| -> Result<i64> { copier.pragma_query_one(None, name).map_err(named_error) };
        let free = count("freelist_count")?;
        Ok(free > VACUUM_PAGES && free > count("page_count")? / 4)
    }

    /// Works until the database closes, on a thread of its own.
    pub(crate) fn run(&self) {
        while self.next_work() {
            // A failure loses no row, and one that endangers later commits has stopped them.
            let _ = self.tend();
        }
    }

    fn tend(&self) -> Result<()> {
        self.copy()?;
        while self.wastes_space()? && !lock(&self.work).stopped {
            self.vacuum()?;
            self.copy()?;
        }
        Ok(())
    }

    /// Waits for work, or returns `false` when the thread ends.
    fn next_work(&self) -> bool {
        let mut work = lock(&self.work);
        #[cfg(test)]
        {
            work.running = false;
            self.wake.notify_all();
        }
        loop {
            if work.stopped {
                return false;
            }
            let grown = std::mem::take(&mut work.grown);
            if grown {
                // Little is left to copy for the commit that starts a full log again.
                let parts = if work.frames < self.limit { 2 } else { 8 };
                work.due = work.frames.saturating_add(self.limit / parts);
            }
            if std::mem::take(&mut work.asked) || grown {
                #[cfg(test)]
                {
                    work.running = true;
                }
                return true;
            }
            work = self.wake.wait(work).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Notes the length of the log after a commit.
    pub(crate) fn note_length(&self, frames: u32) {
        let mut work = lock(&self.work);
        if frames < work.frames {
            work.due = self.limit / 2;
            work.patient = self.limit.saturating_mul(2);
            (work.paused, work.vain) = (None, 0);
            self.recent.pause(false);
        }
        work.frames = frames;
        if frames >= work.due {
            work.grown = true;
            self.wake.notify_all();
        }
    }

    /// Notes the end of a snapshot, which may have been the one that held the log.
    pub(crate) fn note_end(&self, sequence: u64) {
        let held = self.held.load(Ordering::Acquire);
        if held > 0 && sequence <= held {
            self.ask();
        }
    }

    /// Lets the thread copy the log and look for free pages.
    pub(crate) fn ask(&self) {
        lock(&self.work).asked = true;
        self.wake.notify_all();
    }

    pub(crate) fn stop(&self) {
        lock(&self.work).stopped = true;
        self.wake.notify_all();
    }

    /// Waits until the thread has done everything it was asked for.
    #[cfg(test)]
    pub(crate) fn wait_idle(&self) {
        let work = lock(&self.work);
        let busy = |work: &mut Work| work.grown || work.asked || work.running;
        drop(self.wake.wait_while(work, busy));
    }
}

impl Journal {
    /// Closes all connections, the writer last, since the last connection empties the log. Those
    /// who use one finish before. The thread of the log has ended.
    pub(crate) fn close(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.readers.close();
        let writer = self.writer.lock();
        let mut writer = writer.unwrap_or_else(PoisonError::into_inner);
        if self.broken.load(Ordering::Acquire) {
            // The last connection would sync a log with a hole and then copy it.
            let keep = DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
            let _ = writer.connection().set_db_config(keep, true);
        } else {
            // Without it the numbers go on from the stored bound.
            let _ = writer.store_sequence();
        }
        drop((self.file.write().unwrap_or_else(PoisonError::into_inner)).take());
        // An empty database in memory takes the place of each connection.
        for connection in [&mut *lock(&self.copier), writer.connection_mut()] {
            let empty = Connection::open_in_memory().map_err(named_error)?;
            drop(std::mem::replace(connection, empty));
        }
        Ok(())
    }
}

impl Drop for Journal {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
