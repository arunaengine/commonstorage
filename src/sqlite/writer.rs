// SPDX-License-Identifier: MIT OR Apache-2.0
//! Commits: the one connection that changes rows.

use std::sync::MutexGuard;

use rusqlite::wal::CheckpointMode;
use rusqlite::{Connection, DEFAULT_NAME};

use crate::config::Durability;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::errors::named_error;
use crate::sqlite::journal::{Journal, VACUUM_PAGES};
use crate::sqlite::numbers::{Number, Numbering, next_number};
use crate::sqlite::pool::{read_sequence, run};

/// The most bytes of a commit that readers may wait for.
const QUICK_BYTES: usize = 64 << 10;

/// The only connection that changes rows.
pub(crate) struct WriteConnection {
    connection: Connection,
    /// Whether a commit waits for the disk now.
    durable: bool,
    /// The number of the last commit.
    sequence: u64,
    /// The number or bound that the file holds.
    stored: u64,
    numbering: Numbering,
}

impl WriteConnection {
    /// Takes over a connection that does not wait for the disk.
    pub(crate) fn new(connection: Connection) -> Result<Self> {
        let stored = read_sequence(&connection)?;
        Ok(Self {
            sequence: stored,
            stored,
            numbering: Numbering::default(),
            connection,
            durable: false,
        })
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.connection
    }

    pub(crate) fn connection_mut(&mut self) -> &mut Connection {
        &mut self.connection
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Replaces a bound in the file by the last number.
    pub(crate) fn store_sequence(&mut self) -> Result<()> {
        match self.stored == self.sequence {
            true => Ok(()),
            false => self.store(self.sequence),
        }
    }

    fn store(&self, number: u64) -> Result<()> {
        let number = i64::try_from(number);
        let number = number.map_err(|error| Error::new(ErrorKind::Invalid, error))?;
        let sql = "UPDATE database SET sequence=?1 WHERE id=0";
        (self.connection.prepare_cached(sql))
            .and_then(|mut statement| statement.execute((number,)))
            .map(drop)
            .map_err(named_error)
    }
}

/// The turn to write. All others wait until it drops.
pub(crate) struct WriterTurn<'a> {
    journal: &'a Journal,
    writer: MutexGuard<'a, WriteConnection>,
}

impl<'a> WriterTurn<'a> {
    pub(crate) fn new(journal: &'a Journal, writer: MutexGuard<'a, WriteConnection>) -> Self {
        Self { journal, writer }
    }

    pub(crate) fn sequence(&self) -> u64 {
        self.writer.sequence
    }

    /// The number of the next commit, which holds the writes of `count` callers.
    pub(crate) fn next(&self, count: usize) -> u64 {
        next_number(self.writer.sequence, count as u64)
    }

    /// Runs `work`, which writes about `bytes`, and sets the sequence in one commit. Except for a
    /// commit that failed on the disk, an error means that nothing has changed.
    pub(crate) fn commit(
        &mut self,
        durability: Durability,
        sequence: u64,
        bytes: usize,
        work: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        self.journal.start_again(self.writer.sequence);
        // Readers wait for a commit without its number, so it must be a short one.
        let quick = durability == Durability::Buffer && bytes <= QUICK_BYTES;
        let ready = self.prepare(durability, work).and_then(|()| {
            let writer = &mut *self.writer;
            // Asked last, since the log may have been copied meanwhile.
            let stored = !(quick && writer.numbering.takes_bound(&self.journal.numbers));
            let number = Number { sequence, stored };
            let in_file = number.in_file(writer.stored);
            if in_file != writer.stored {
                writer.store(in_file)?;
            }
            self.journal.check()?;
            Ok((number, in_file))
        });
        let (number, in_file) = match ready {
            Ok(ready) => ready,
            Err(error) => {
                self.forget(sequence);
                return Err(self.journal.pass(error));
            }
        };
        let commit = || run(&self.writer.connection, "COMMIT");
        if let Err(error) = self.journal.numbers.show(number, commit) {
            self.forget(sequence);
            return Err(match error.kind() {
                // The frame that ends the commit is missing in the log, so no recovery finds it.
                ErrorKind::OutOfSpace | ErrorKind::Locked => error.unapplied(),
                _ => self.journal.fail(error),
            });
        }
        self.writer.sequence = sequence;
        self.writer.stored = in_file;
        if quick {
            self.writer.numbering.count();
        }
        self.note_length();
        if self.journal.check().is_err() {
            // The log may have a hole before this commit, which ends it for a recovery.
            return Err(Error::new(
                ErrorKind::Io,
                "the log is not whole on the disk",
            ));
        }
        Ok(())
    }

    fn prepare(
        &mut self,
        durability: Durability,
        work: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        self.set_durable(durability > Durability::Buffer)?;
        let connection = &self.writer.connection;
        run(connection, "BEGIN IMMEDIATE")?;
        work(connection)
    }

    fn set_durable(&mut self, durable: bool) -> Result<()> {
        if self.writer.durable != durable {
            // FULL syncs the log in each commit, NORMAL only before rows leave the log.
            let level = if durable { 2 } else { 1 };
            let connection = &self.writer.connection;
            let set = connection.pragma_update(None, "synchronous", level);
            set.map_err(named_error)?;
            self.writer.durable = durable;
        }
        Ok(())
    }

    /// Ends the failed commit `sequence`, whose rows may be in memory already.
    fn forget(&self, sequence: u64) {
        (self.journal.recent).part(self.writer.sequence, sequence);
        self.roll_back();
    }

    /// Ends a failed commit, unless SQLite has done so already.
    fn roll_back(&self) {
        let connection = &self.writer.connection;
        if !connection.is_autocommit()
            && let Err(error) = run(connection, "ROLLBACK")
        {
            self.journal.fail(error);
        }
    }

    /// Gives up to [`VACUUM_PAGES`] free pages back to the file.
    pub(crate) fn vacuum(&mut self) -> Result<()> {
        self.set_durable(false)?;
        let connection = &self.writer.connection;
        connection
            .pragma(None, "incremental_vacuum", VACUUM_PAGES, |_| Ok(()))
            .map_err(|error| self.journal.pass(named_error(error)))?;
        self.note_length();
        Ok(())
    }

    /// Tells the journal how long the log is. The size of its file would not, since a log that
    /// started again is shorter than its file.
    fn note_length(&self) {
        let connection = &self.writer.connection;
        let length = connection.wal_checkpoint_v2(DEFAULT_NAME, CheckpointMode::NOOP);
        if let Ok((frames, _)) = length {
            self.journal.note_length(u32::try_from(frames).unwrap_or(0));
        }
    }

    #[cfg(test)]
    pub(crate) fn connection(&self) -> &Connection {
        &self.writer.connection
    }
}
