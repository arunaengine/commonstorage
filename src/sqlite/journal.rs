// SPDX-License-Identifier: MIT OR Apache-2.0
//! The write log: whose turn it is to write, the syncs, the thread that copies rows into the
//! database file, and what a failed write means for all of them.

use std::fs::File;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use rusqlite::config::DbConfig;
use rusqlite::wal::CheckpointMode;
use rusqlite::{Connection, DEFAULT_NAME, ErrorCode};

use crate::config::Durability;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::errors::{is_lost_sync, named_error};
use crate::sqlite::numbers::Numbers;
use crate::sqlite::pool::Pool;
use crate::sqlite::writer::{WriteConnection, WriterTurn};

/// Bytes of one page in the log with its header.
const FRAME_BYTES: u64 = 4096 + 24;
const LOG_BYTES: u64 = 64 << 20;
const LEAST_BYTES: u64 = 1 << 20;
/// Tries to copy the log. The commit in the way of one needs some microseconds.
const COPY_TRIES: usize = 1_000;
/// Free pages that one step gives back. It holds up commits for some 16 milliseconds.
pub(crate) const VACUUM_PAGES: i64 = 1000;

/// The log of an open database. The writer closes last, since the last connection empties it.
pub(crate) struct Journal {
    /// Another handle of the log file, so that a sync needs no turn to write.
    file: File,
    /// The turn to sync that handle.
    syncing: Mutex<()>,
    copier: Mutex<Connection>,
    writer: Mutex<WriteConnection>,
    /// Idle readers, which may be in an old state that needs the log.
    readers: Arc<Pool>,
    pub(crate) numbers: Numbers,
    /// Set by a write or sync with an unknown outcome. Nothing is written after it.
    broken: AtomicBool,
    /// Frames at which the log is to start again from its beginning.
    limit: u32,
    /// The last commit when a snapshot kept the log from starting again, or zero.
    held: AtomicU64,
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
            ..Work::default()
        };
        let writer = WriteConnection::new(writer)?;
        Ok(Self {
            numbers: Numbers::new(writer.sequence()),
            file,
            syncing: Mutex::default(),
            copier: Mutex::new(copier),
            writer: Mutex::new(writer),
            readers,
            broken: AtomicBool::new(false),
            limit,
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

    /// Fails once a write or sync had an unknown outcome.
    pub(crate) fn check(&self) -> Result<()> {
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
        let synced = match durability {
            Durability::Buffer => return Ok(()),
            Durability::SyncData => self.file.sync_data(),
            Durability::SyncAll => self.file.sync_all(),
        };
        synced.map_err(|error| self.fail(error.into()))?;
        // Another sync may have failed and taken the report of lost pages with it.
        self.check()
    }

    pub(crate) fn bytes(&self) -> Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    /// Copies rows from the log into the database file as far as no snapshot needs the old
    /// ones, and returns the frames of the log. Commits and reads go on meanwhile.
    pub(crate) fn copy(&self) -> Result<u32> {
        self.readers.clear();
        let mut tries = 1;
        let (frames, copied) = loop {
            match self.checkpoint(CheckpointMode::PASSIVE) {
                // It has met the head of the log while a commit was writing it.
                Err(error) if error.kind() == ErrorKind::Locked && tries < COPY_TRIES => {
                    tries += 1;
                    std::thread::yield_now();
                }
                result => break result?,
            }
        };
        if copied == frames {
            self.held.store(0, Ordering::Release);
        }
        Ok(frames)
    }

    /// Lets the next commit start the log from its beginning. Commits wait meanwhile for the
    /// rest of the copy and a moment for snapshots that still read the log.
    fn restart(&self) -> Result<()> {
        let turn = self.writer()?;
        self.readers.keep_clear(true);
        self.readers.clear();
        let restarted = self.checkpoint(CheckpointMode::RESTART);
        self.readers.keep_clear(false);
        match restarted {
            Err(error) if error.kind() == ErrorKind::Locked => {
                self.held.store(turn.sequence(), Ordering::Release);
                Ok(())
            }
            restarted => restarted.map(drop),
        }
    }

    fn checkpoint(&self, mode: CheckpointMode) -> Result<(u32, u32)> {
        let copier = lock(&self.copier);
        self.check()?;
        let _copying = self.numbers.expect_sync();
        let count = |frames| u32::try_from(frames).unwrap_or(0);
        match copier.wal_checkpoint_v2(DEFAULT_NAME, mode) {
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
        while let Some(grown) = self.next_work() {
            // A failure loses no row, and one that endangers later commits has stopped them.
            let _ = self.tend(grown);
        }
    }

    fn tend(&self, grown: bool) -> Result<()> {
        let frames = self.copy()?;
        if grown && frames >= self.limit {
            self.restart()?;
        }
        while self.wastes_space()? && !lock(&self.work).stopped {
            self.vacuum()?;
            self.copy()?;
        }
        Ok(())
    }

    /// Waits for work and tells whether the log has grown, or `None` when the thread ends.
    fn next_work(&self) -> Option<bool> {
        let mut work = lock(&self.work);
        #[cfg(test)]
        {
            work.running = false;
            self.wake.notify_all();
        }
        loop {
            if work.stopped {
                return None;
            }
            let grown = std::mem::take(&mut work.grown);
            if grown {
                work.due = work.frames.saturating_add(self.limit / 2);
            }
            if std::mem::take(&mut work.asked) || grown {
                #[cfg(test)]
                {
                    work.running = true;
                }
                return Some(grown);
            }
            work = self.wake.wait(work).unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Notes the length of the log after a commit.
    pub(crate) fn note_length(&self, frames: u32) {
        let mut work = lock(&self.work);
        if frames < work.frames {
            work.due = self.limit / 2;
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

impl Drop for Journal {
    fn drop(&mut self) {
        self.readers.close();
        let writer = self
            .writer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if *self.broken.get_mut() {
            // The last connection would sync a log with a hole and then copy it.
            let keep = DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE;
            let _ = writer.connection().set_db_config(keep, true);
        } else {
            // Without it the numbers go on from the stored bound.
            let _ = writer.store_sequence();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
