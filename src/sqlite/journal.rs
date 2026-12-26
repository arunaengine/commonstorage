// SPDX-License-Identifier: MIT OR Apache-2.0
//! The write log: whose turn it is to write, the syncs, the thread that copies rows into the
//! database file, and what a failed write means for all of them.

use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard};
use std::time::{Duration, Instant};

use rusqlite::config::DbConfig;
use rusqlite::wal::CheckpointMode;
use rusqlite::{Connection, DEFAULT_NAME, ErrorCode};

use crate::config::Durability;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::errors::{is_lost_sync, named_error};
use crate::sqlite::pool::Pool;
use crate::sqlite::recent::Recent;
use crate::sqlite::writer::{WriteConnection, WriterTurn};

/// Bytes of one page in the log with its header.
const FRAME_BYTES: u64 = PAGE_BYTES as u64 + 24;
pub(crate) const PAGE_BYTES: usize = 4096;
const LOG_BYTES: u64 = 256 << 20;
const LEAST_BYTES: u64 = 1 << 20;
/// The part of the log that the last commits may take in memory before their rows move to the
/// tables. The more there are, the more of them share a page of their table.
const LAYER_PART: u64 = 4;
/// Tries to copy the log. The commit in the way of one needs some microseconds.
const COPY_TRIES: usize = 1_000;
/// Tries to copy the rest of a full log while no reader needs an older state. A reader that is just
/// beginning or ending is awaited for some moments.
const MARK_TRIES: usize = 3;
const MARK_PAUSE: Duration = Duration::from_millis(1);
const MARK_PATIENCE: Duration = Duration::from_millis(20);
/// Copies of a full log one after another, each of what was written during the one before. Little
/// is left then for the commit that starts it again.
const PASSES: usize = 8;
/// Frames that may be left, about eight megabytes. The commit has to sync them twice.
const REST_FRAMES: u32 = 2048;
/// How many times longer than a full one the log is when commits slow down, and by how much at most.
const LONG_LOG: u32 = 2;
const MOST_SLOWED: Duration = Duration::from_millis(500);
/// Bytes that are cut off a log file at once. SQLite would cut it in one go within a commit, and
/// some file systems need half a second for a few gigabytes.
const CUT_BYTES: u64 = if cfg!(test) { 1 << 20 } else { 64 << 20 };
/// Bytes at the start of the log, before its first frame.
const HEAD_BYTES: u64 = 32;
/// Pause between two parts of work that needs the turn to write.
const PARTS_PAUSE: Duration = Duration::from_millis(1);
/// Free pages that one step gives back. It holds up commits for some 16 milliseconds.
pub(crate) const VACUUM_PAGES: i64 = 1000;

/// The log of an open database. The writer closes last, since the last connection empties it.
pub(crate) struct Journal {
    /// Another handle of the log file, so that a sync needs no turn to write. Gone after a close.
    file: RwLock<Option<File>>,
    /// The turn to sync that handle.
    syncing: Mutex<()>,
    /// Another handle of the database file. To drop it would release the locks of SQLite, so it
    /// goes after all connections.
    rows: RwLock<Option<File>>,
    copier: Mutex<Connection>,
    writer: Mutex<WriteConnection>,
    /// Idle readers, which may be in an old state that needs the log.
    readers: Arc<Pool>,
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
    work: Mutex<Work>,
    wake: Condvar,
}

/// What the thread has to do.
#[derive(Default)]
struct Work {
    /// Frames in the log after the last commit, and how many times it has started again.
    frames: u32,
    starts: u64,
    /// Frames for which the commits have not waited yet.
    owed: f64,
    /// Frames at which the log is copied next.
    due: u32,
    /// Frames of the log that are copied, and how many the last long copy managed in a second.
    copied: u32,
    pace: f64,
    grown: bool,
    asked: bool,
    stopped: bool,
    #[cfg(test)]
    running: bool,
}

impl Work {
    /// Takes in a copy that has come up to the frame `copied`. A short one tells nothing about the
    /// disk.
    fn note_copy(&mut self, copied: u32, took: Duration, limit: u32) {
        let done = copied.saturating_sub(self.copied);
        self.copied = copied;
        if done >= REST_FRAMES.min(limit / 4) {
            self.pace = f64::from(done) / took.as_secs_f64().max(0.001);
        }
    }

    /// How long the next commit waits, which pays for frames that others have written. A long log
    /// grows half as fast as it is copied then, so each copy leaves less than the one before.
    fn pay(&mut self, limit: u32) -> Duration {
        if self.frames / limit < LONG_LOG || self.pace == 0.0 {
            self.owed = 0.0;
            return Duration::ZERO;
        }
        let slowed = Duration::from_secs_f64(2.0 * self.owed / self.pace).min(MOST_SLOWED);
        // The wait is a whole number of nanoseconds, so it can pay for a little more.
        self.owed = (self.owed - slowed.as_secs_f64() * self.pace / 2.0).max(0.0);
        slowed
    }
}

impl Journal {
    pub(crate) fn new(
        [file, rows]: [File; 2],
        copier: Connection,
        writer: WriteConnection,
        readers: Arc<Pool>,
        bytes: Option<u64>,
    ) -> Result<Self> {
        let bytes = bytes.unwrap_or(LOG_BYTES).max(LEAST_BYTES);
        let limit = u32::try_from(bytes / FRAME_BYTES).unwrap_or(u32::MAX);
        let work = Work {
            due: limit / 2,
            ..Work::default()
        };
        Ok(Self {
            recent: Recent::new(writer.sequence(), (bytes / LAYER_PART) as usize)?,
            file: RwLock::new(Some(file)),
            syncing: Mutex::default(),
            rows: RwLock::new(Some(rows)),
            copier: Mutex::new(copier),
            writer: Mutex::new(writer),
            readers,
            broken: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            limit,
            ready: AtomicBool::new(false),
            held: AtomicU64::new(0),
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
        let (mut frames, mut copied) = self.copy_once()?;
        let full = frames >= self.limit;
        let left = |copied| lock(&self.work).frames.saturating_sub(copied);
        let rest = REST_FRAMES.min(self.limit / 4);
        let mut before = u32::MAX;
        for _ in 1..PASSES {
            let now = left(copied);
            // On a slow disk a further copy leaves as much again, and readers get old meanwhile.
            if !full || copied < frames || now < rest || now >= before {
                break;
            }
            before = now;
            (frames, copied) = self.copy_once()?;
        }
        // Without a snapshot in the way it has copied all frames that it has found. Those that show
        // all rows in the tables have been let go on.
        let hindered = frames.saturating_sub(copied) > self.limit / 4;
        let oldest = self.readers.oldest().filter(|_| full && hindered);
        let held = oldest.filter(|oldest| *oldest < self.recent.begun());
        self.held.store(held.unwrap_or(0), Ordering::Release);
        // The more often a log has passed its limit, the more may be left. Otherwise it would never
        // start again on a disk where more than the rest is written during each copy.
        let short = left(copied) < rest.saturating_mul((frames / self.limit).max(1));
        let ready = full && !hindered && short;
        self.ready.store(ready, Ordering::Release);
        Ok(())
    }

    /// Copies the rows of the log once and syncs them. SQLite would do so only when nothing is left
    /// to copy, and that is while a commit waits.
    fn copy_once(&self) -> Result<(u32, u32)> {
        let turn = self.writer()?;
        self.readers.keep_clear(true);
        self.readers.clear();
        // SQLite notes only four places in the log. If all have readers, the first to begin again
        // meets an old one, and the others make room for it.
        for _ in 0..2 {
            self.readers.renew(self.recent.begun());
        }
        self.readers.keep_clear(false);
        let starts = lock(&self.work).starts;
        drop(turn);
        let begun = Instant::now();
        let mut tries = 1;
        let done = loop {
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
        let rows = self.rows.read().unwrap_or_else(PoisonError::into_inner);
        #[cfg(test)]
        crate::gate::pause("copied");
        if let Some(rows) = &*rows {
            rows.sync_data().map_err(|error| self.fail(error.into()))?;
        }
        let mut work = lock(&self.work);
        if work.starts != starts {
            // It tells about a log that a commit has started again meanwhile.
            return Ok((0, 0));
        }
        work.note_copy(done.1, begun.elapsed(), self.limit);
        Ok(done)
    }

    /// Slows down the next commit if the log grows faster than it can be copied. The copy may need
    /// the turn to write meanwhile. A snapshot that holds the log costs space and no time.
    pub(crate) fn slow_down(&self) {
        let mut work = lock(&self.work);
        if self.held.load(Ordering::Acquire) > 0 {
            work.owed = 0.0;
            return;
        }
        let slowed = work.pay(self.limit);
        drop(work);
        if !slowed.is_zero() {
            // The next copy begins at once, and with it a new look at the speed of the disk.
            self.ask();
            std::thread::sleep(slowed);
        }
    }

    /// Lets the commit that has the turn start a full log from its beginning. That takes the
    /// rest of the copy, and no open snapshot that is older than rows in the tables.
    pub(crate) fn start_again(&self) {
        let begun = self.recent.begun();
        let is_older = |oldest| oldest < begun;
        if !self.ready.load(Ordering::Acquire) || self.oldest_reader().is_some_and(is_older) {
            return;
        }
        // A copy may tell that it has ended after an earlier commit has started the log again.
        if lock(&self.work).frames < self.limit {
            self.ready.store(false, Ordering::Release);
            return;
        }
        // While the thread copies the log, a later commit has less to do.
        let Ok(copier) = self.copier.try_lock() else {
            return;
        };
        #[cfg(test)]
        crate::gate::pause("starting");
        // A try syncs files, so there is one after each copy at most.
        self.ready.store(false, Ordering::Release);
        self.readers.keep_clear(true);
        self.readers.clear();
        // Readers that began before the copy hold a place in the log until they begin again.
        self.readers.renew(begun);
        let (mut tries, mut before, mut blocked) = (0, 0, None);
        while tries < MARK_TRIES {
            // An error that endangers the commit has stopped all writes.
            let Ok((frames, copied)) = self.checkpoint(&copier) else {
                break;
            };
            lock(&self.work).copied = copied;
            self.readers.renew(begun);
            if copied > before {
                (tries, before, blocked) = (tries + 1, copied, None);
            }
            if copied == frames || self.oldest_reader().is_some_and(is_older) {
                break;
            }
            #[cfg(test)]
            crate::gate::pause("blocked");
            if blocked.get_or_insert_with(Instant::now).elapsed() > MARK_PATIENCE {
                break;
            }
            std::thread::sleep(MARK_PAUSE);
        }
        self.readers.keep_clear(false);
    }

    /// The commit that the oldest open snapshot shows.
    pub(crate) fn oldest_reader(&self) -> Option<u64> {
        self.readers.oldest()
    }

    /// Copies what it can without waiting for anyone, and returns the frames of the log and how
    /// many of them are copied.
    fn checkpoint(&self, copier: &Connection) -> Result<(u32, u32)> {
        self.check()?;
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

    /// Moves the rows of all commits until now into their tables, while others go on.
    pub(crate) fn settle(&self) -> Result<()> {
        let last = self.recent.last();
        while self.writer()?.settle_part(last)? {
            #[cfg(test)]
            crate::gate::pause("settled");
            self.slow_down();
            // Whoever waits for the turn takes it.
            std::thread::sleep(PARTS_PAUSE);
        }
        Ok(())
    }

    /// Cuts the file of a log that has started again down to its limit, while commits go on.
    fn shorten(&self) -> Result<()> {
        loop {
            let turn = self.writer()?;
            // Asked with the turn held, since a frame that was cut off would be a lost commit.
            let frames = turn.frames()?.max(self.limit);
            let used = HEAD_BYTES + u64::from(frames) * FRAME_BYTES;
            let file = self.file();
            let Some(file) = &*file else {
                return Ok(());
            };
            let length = file.metadata()?.len();
            if length <= used {
                return Ok(());
            }
            file.set_len(used.max(length.saturating_sub(CUT_BYTES)))?;
            drop(turn);
            std::thread::sleep(PARTS_PAUSE);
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
        // The next blocks take the pages of the last ones.
        let blocks = (self.recent.limit() / PAGE_BYTES * 4) as i64;
        let free = count("freelist_count")? - blocks;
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
        self.shorten()?;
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
            (work.copied, work.starts, work.owed) = (0, work.starts + 1, 0.0);
            // Its file may be longer than it has to be.
            work.asked = true;
            self.wake.notify_all();
        }
        work.owed += f64::from(frames.saturating_sub(work.frames));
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
        #[cfg(test)]
        crate::gate::pause("closing");
        // A copy or sync that still runs ends before the look at what has failed.
        let mut copier = lock(&self.copier);
        // SQLite loses its locks when this file closes, so it stays until no connection is left.
        let _rows = (self.rows.write().unwrap_or_else(PoisonError::into_inner)).take();
        drop((self.file.write().unwrap_or_else(PoisonError::into_inner)).take());
        let copied = self.copy_last(writer.connection());
        if copied.is_err() {
            // The last connection would sync a log with a hole and then copy it.
            let keep = DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
            let _ = writer.connection().set_db_config(keep, true);
        }
        // An empty database in memory takes the place of each connection.
        for connection in [&mut *copier, writer.connection_mut()] {
            let empty = Connection::open_in_memory().map_err(named_error)?;
            drop(std::mem::replace(connection, empty));
        }
        self.recent.close();
        copied
    }

    /// Copies what is left in the log. SQLite does so too when the last connection closes, but it
    /// tells nobody if that fails.
    fn copy_last(&self, writer: &Connection) -> Result<()> {
        if self.broken.load(Ordering::Acquire) {
            return Err(Error::refused());
        }
        #[cfg(test)]
        crate::gate::pause("copying last");
        let copied = writer.wal_checkpoint_v2(DEFAULT_NAME, CheckpointMode::FULL);
        copied
            .map(drop)
            .map_err(|error| self.fail(named_error(error)))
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

#[cfg(test)]
mod tests {
    use super::*;

    /// Commits write half as much as is copied once the log is twice too long. None waits longer
    /// than half a second, and the next ones pay for the rest.
    #[test]
    fn commits_follow_copies() {
        const LIMIT: u32 = 10_000;
        let mut work = Work::default();
        work.note_copy(100_000, Duration::from_secs(100), LIMIT);
        (work.frames, work.owed) = (19_999, 50.0);
        assert_eq!(work.pay(LIMIT), Duration::ZERO);
        (work.frames, work.owed) = (20_000, 50.0);
        assert_eq!(work.pay(LIMIT), Duration::from_millis(100));
        assert_eq!(work.pay(LIMIT), Duration::ZERO);
        work.owed = 300.0;
        assert_eq!(work.pay(LIMIT), MOST_SLOWED);
        assert_eq!(work.pay(LIMIT), Duration::from_millis(100));
        // A short copy says nothing about the disk.
        work.note_copy(100_010, Duration::from_secs(100), LIMIT);
        work.owed = 50.0;
        assert_eq!(work.pay(LIMIT), Duration::from_millis(100));
        // A wait that is rounded up leaves no debt below zero.
        work.note_copy(103_010, Duration::from_secs(1), LIMIT);
        (work.frames, work.owed) = (103_011, 1.0);
        assert_eq!(work.pay(LIMIT), Duration::from_nanos(666_667));
        assert_eq!(work.pay(LIMIT), Duration::ZERO);
    }
}
