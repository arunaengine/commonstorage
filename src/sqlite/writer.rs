// SPDX-License-Identifier: MIT OR Apache-2.0
//! Commits: the one connection that changes rows, and the batches and transactions it applies.

use std::collections::HashMap;
use std::sync::{Arc, MutexGuard};

use byteview::ByteView;
use rusqlite::wal::CheckpointMode;
use rusqlite::{Connection, DEFAULT_NAME};

use crate::buffered::{Buffered, CommitWrites};
use crate::config::Durability;
use crate::engine::Writer;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::State;
use crate::sqlite::errors::named_error;
use crate::sqlite::journal::{Journal, VACUUM_PAGES};
use crate::sqlite::pool::{SqliteSnapshot, read_sequence, run};
use crate::sqlite::table::SqliteTable;

/// The only connection that changes rows.
pub(crate) struct WriteConnection {
    connection: Connection,
    /// Whether a commit waits for the disk now.
    durable: bool,
    /// The number of the last commit. Only this connection raises the stored one.
    sequence: u64,
}

impl WriteConnection {
    /// Takes over a connection that does not wait for the disk.
    pub(crate) fn new(connection: Connection) -> Result<Self> {
        Ok(Self {
            sequence: read_sequence(&connection)?,
            connection,
            durable: false,
        })
    }

    pub(crate) fn connection(&self) -> &Connection {
        &self.connection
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

    /// Runs `work` and sets the sequence in one commit. Except for a commit that failed on the
    /// disk, an error means that nothing has changed.
    pub(crate) fn commit(
        &mut self,
        durability: Durability,
        sequence: u64,
        work: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        let ready = self.prepare(durability, sequence, work);
        if let Err(error) = ready {
            self.roll_back();
            return Err(self.journal.pass(error));
        }
        if let Err(error) = run(&self.writer.connection, "COMMIT") {
            self.roll_back();
            return Err(match error.kind() {
                // The frame that ends the commit is missing in the log, so no recovery finds it.
                ErrorKind::OutOfSpace | ErrorKind::Locked => error.unapplied(),
                _ => self.journal.fail(error),
            });
        }
        self.writer.sequence = sequence;
        self.note_length();
        if durability > Durability::Buffer && self.journal.check().is_err() {
            // The log may have a hole before this commit, whatever its own sync reported.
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
        sequence: u64,
        work: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        let stored = i64::try_from(sequence);
        let stored = stored.map_err(|error| Error::new(ErrorKind::Invalid, error))?;
        self.set_durable(durability > Durability::Buffer)?;
        let connection = &self.writer.connection;
        run(connection, "BEGIN IMMEDIATE")?;
        work(connection)?;
        connection
            .prepare_cached("UPDATE database SET sequence=?1 WHERE id=0")
            .and_then(|mut statement| statement.execute((stored,)))
            .map(drop)
            .map_err(named_error)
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

/// Writes that wait in memory for their commit.
pub(crate) struct SqliteBatch {
    state: Arc<State>,
    writes: CommitWrites,
}

impl SqliteBatch {
    pub(crate) fn new(state: Arc<State>) -> Self {
        Self {
            state,
            writes: HashMap::new(),
        }
    }

    fn write(&mut self, keyspace: &SqliteTable, key: ByteView, value: Option<ByteView>) {
        let rows = self.writes.entry(keyspace.info.id).or_default();
        Arc::make_mut(rows).insert(key, value);
    }
}

impl Writer<SqliteTable> for SqliteBatch {
    fn insert(&mut self, keyspace: &SqliteTable, key: ByteView, value: ByteView) {
        self.write(keyspace, key, Some(value));
    }

    fn remove(&mut self, keyspace: &SqliteTable, key: ByteView) {
        self.write(keyspace, key, None);
    }

    fn commit(self, durability: Durability) -> Result<()> {
        let apply = |writes: &CommitWrites| self.state.apply(writes, durability);
        match self.state.transactions {
            true => self.state.commits.commit(None, self.writes, apply),
            false => apply(&self.writes).map(drop),
        }
    }
}

impl Writer<SqliteTable> for Buffered<SqliteSnapshot> {
    fn insert(&mut self, keyspace: &SqliteTable, key: ByteView, value: ByteView) {
        self.write(keyspace.info.id, key, Some(value));
    }

    fn remove(&mut self, keyspace: &SqliteTable, key: ByteView) {
        self.write(keyspace.info.id, key, None);
    }

    fn commit(self, durability: Durability) -> Result<()> {
        let state = Arc::clone(self.snapshot().state());
        self.commit_with(|writes| state.apply(writes, durability))
    }
}
