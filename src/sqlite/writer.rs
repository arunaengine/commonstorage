// SPDX-License-Identifier: MIT OR Apache-2.0
//! Commits: the one connection that changes rows. A commit writes its rows as a block, and now
//! and then it also moves a part of the older ones into their tables.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, MutexGuard};
use std::time::{Duration, Instant};

use rusqlite::wal::CheckpointMode;
use rusqlite::{Connection, DEFAULT_NAME};

use crate::changes::{Writes, key_hash};
use crate::config::Durability;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::blocks::{self, damaged};
use crate::sqlite::errors::named_error;
use crate::sqlite::journal::{Journal, VACUUM_PAGES};
use crate::sqlite::pool::{read_sequence, run};
use crate::sqlite::recent::{Layer, Part, RowPlace, layer_bytes};
use crate::sqlite::table::{SqliteTable, TableInfo};

/// Bytes of older rows that are moved for each byte of a commit, so that the rows of a layer have
/// been moved before the next one is full.
const MOVED_BYTES: usize = 2;
/// Bytes that are moved at once: at least so many, since rows that lie together cost least, and
/// at most so many while memory is not full, since other commits wait meanwhile.
const LEAST_BYTES: usize = 128 << 10;
const MOST_BYTES: usize = 4 << 20;
/// How long a commit moves rows of others while memory is not full. Their pages may have to be
/// read from the disk.
const MOVED_TIME: Duration = Duration::from_millis(40);

/// The only connection that changes rows.
pub(crate) struct WriteConnection {
    connection: Connection,
    /// Whether a commit waits for the disk now.
    durable: bool,
    /// The number of the last commit.
    sequence: u64,
    next_block: i64,
    /// The blocks in the file, the oldest first.
    blocks: VecDeque<Block>,
    moving: Option<Moving>,
    /// Bytes that are to be moved with one of the next commits.
    owed: usize,
}

struct Block {
    id: i64,
    /// The commit that wrote it.
    sequence: u64,
    bytes: usize,
}

/// A layer whose rows are being moved into their tables, up to `place` so far.
struct Moving {
    layer: Arc<Layer>,
    place: Option<RowPlace>,
}

impl WriteConnection {
    /// Takes over a connection that does not wait for the disk, and moves the rows that a crash
    /// has left in blocks.
    pub(crate) fn new(connection: Connection, tables: &[Arc<TableInfo>]) -> Result<Self> {
        let mut writer = Self {
            sequence: read_sequence(&connection)?,
            connection,
            durable: false,
            next_block: 1,
            blocks: VecDeque::new(),
            moving: None,
            owed: 0,
        };
        writer.move_blocks(tables)?;
        Ok(writer)
    }

    fn move_blocks(&mut self, tables: &[Arc<TableInfo>]) -> Result<()> {
        let tables: HashMap<_, _> = tables.iter().map(|table| (table.id, table)).collect();
        let layer = Layer::new(0);
        let mut found = false;
        let mut read = (self.connection)
            .prepare("SELECT sequence, rows FROM log ORDER BY id")
            .map_err(named_error)?;
        let mut blocks = read.query([]).map_err(named_error)?;
        while let Some(block) = blocks.next().map_err(named_error)? {
            found = true;
            let sequence: i64 = block.get(0).map_err(named_error)?;
            let sequence = u64::try_from(sequence).map_err(|_| damaged())?;
            self.sequence = self.sequence.max(sequence);
            let rows = block.get_ref(1).and_then(|rows| Ok(rows.as_blob()?));
            blocks::decode(rows.map_err(named_error)?, |id, key, value| {
                let table = tables.get(&id).ok_or_else(damaged)?;
                let row = (key_hash(id, &key), key, value);
                layer.add_rows(sequence, table, std::iter::once(row));
                Ok(())
            })?;
        }
        drop(blocks);
        drop(read);
        if found {
            run(&self.connection, "BEGIN IMMEDIATE")?;
            layer.move_rows(&self.connection, None, Part::ALL)?;
            self.forget_blocks(self.sequence)?;
            run(&self.connection, "COMMIT")?;
        }
        Ok(())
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

    /// Stores a number that no block tells any more.
    pub(crate) fn store(&self, sequence: u64) -> Result<()> {
        let number = i64::try_from(sequence);
        let number = number.map_err(|error| Error::new(ErrorKind::Invalid, error))?;
        let sql = "UPDATE database SET sequence=?1 WHERE id=0";
        (self.connection.prepare_cached(sql))
            .and_then(|mut statement| statement.execute((number,)))
            .map(drop)
            .map_err(named_error)
    }

    fn forget_blocks(&self, sequence: u64) -> Result<()> {
        run(&self.connection, "DELETE FROM log")?;
        self.store(sequence)
    }

    fn store_block(&self, id: i64, sequence: u64, block: &[u8]) -> Result<()> {
        let sql = "INSERT INTO log(id,sequence,rows) VALUES(?1,?2,?3)";
        (self.connection.prepare_cached(sql))
            .and_then(|mut statement| statement.execute((id, sequence.cast_signed(), block)))
            .map(drop)
            .map_err(named_error)
    }

    /// Removes blocks of about `bytes` from the front whose rows are all in their tables, and
    /// returns how many. After a crash the rows of all blocks that are left are
    /// moved again, so none may be missing before another. The last one also tells the number of
    /// the last commit.
    fn remove_blocks(&self, moved: u64, bytes: usize) -> Result<usize> {
        let (mut count, mut left) = (0, bytes);
        while let Some(block) = self.blocks.get(count)
            && block.sequence <= moved
            && count + 1 < self.blocks.len()
            && left > 0
        {
            left = left.saturating_sub(block.bytes);
            count += 1;
        }
        if let Some(last) = count.checked_sub(1) {
            let sql = "DELETE FROM log WHERE id<=?1";
            (self.connection.prepare_cached(sql))
                .and_then(|mut statement| statement.execute((self.blocks[last].id,)))
                .map_err(named_error)?;
        }
        Ok(count)
    }

    /// Moves the next part of the older layer and returns its last row.
    fn move_part(&self, part: Part) -> Result<Option<RowPlace>> {
        let Some(Moving { layer, place }) = &self.moving else {
            return Ok(None);
        };
        layer.move_rows(&self.connection, place.as_ref(), part)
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

    /// Writes the rows of `commits` as one commit, makes them visible and returns its number,
    /// which each of them raises. Except for a commit that failed on the disk, an error means
    /// that nothing has changed.
    pub(crate) fn write(
        &mut self,
        commits: &[Writes<SqliteTable>],
        durability: Durability,
    ) -> Result<u64> {
        let recent = &self.journal.recent;
        let sequence = self.writer.sequence + commits.len() as u64;
        let blocks = blocks::encode(commits);
        let own = commits.iter().map(layer_bytes).sum::<usize>() * MOVED_BYTES;
        self.writer.owed += own;
        let owed = self.writer.owed;
        // Neither memory nor the file may grow on, so a commit makes more room than it takes.
        let due = owed.min(own.max(MOST_BYTES));
        let part = if recent.is_full() {
            Part {
                bytes: due,
                until: None,
            }
        } else {
            let until = Some(Instant::now() + MOVED_TIME);
            let bytes = owed.min(MOST_BYTES);
            Part { bytes, until }
        };
        let work = |writer: &WriteConnection| {
            for (id, block) in (writer.next_block..).zip(&blocks) {
                writer.store_block(id, sequence, block)?;
            }
            if owed < LEAST_BYTES {
                return Ok(None);
            }
            let place = writer.move_part(part)?;
            let removed = writer.remove_blocks(recent.moved(), due)?;
            Ok(Some((place, removed)))
        };
        let moved = self.commit(durability, sequence, work)?;
        let writer = &mut *self.writer;
        for block in &blocks {
            let (id, bytes) = (writer.next_block, block.len());
            writer.blocks.push_back(Block {
                id,
                sequence,
                bytes,
            });
            writer.next_block += 1;
        }
        recent.add(sequence, commits);
        if let Some(moved) = moved {
            self.note_moved(moved, part.bytes);
        }
        recent.end_full(false);
        self.begin_moving(|| self.journal.oldest_reader());
        Ok(sequence)
    }

    /// Notes that a commit has moved rows up to a place, or all of the layer, and removed blocks.
    fn note_moved(&mut self, (place, removed): (Option<RowPlace>, usize), bytes: usize) {
        let writer = &mut *self.writer;
        writer.owed = writer.owed.saturating_sub(bytes);
        writer.blocks.drain(..removed);
        match (place, &mut writer.moving) {
            (None, Some(_)) => {
                writer.moving = None;
                self.journal.recent.drop_moved();
            }
            (place, Some(moving)) => moving.place = place,
            // Nothing is owed to rows that stay in memory.
            (_, None) => writer.owed = 0,
        }
    }

    fn begin_moving(&mut self, oldest: impl FnOnce() -> Option<u64>) {
        if self.writer.moving.is_none() {
            let next = self.journal.recent.next_moved(oldest);
            self.writer.moving = next.map(|layer| Moving { layer, place: None });
        }
    }

    /// Moves a part of the rows that the commits up to `last` have written, also if snapshots are
    /// older. Returns whether more may be left.
    pub(crate) fn settle_part(&mut self, last: u64) -> Result<bool> {
        let recent = &self.journal.recent;
        if recent.moved() >= last {
            return Ok(false);
        }
        recent.end_full(true);
        self.begin_moving(|| None);
        if self.writer.moving.is_none() {
            // The last commits have written no rows.
            return Ok(false);
        }
        let until = Some(Instant::now() + MOVED_TIME);
        let bytes = MOST_BYTES;
        let sequence = self.writer.sequence;
        let moved = self.commit(Durability::Buffer, sequence, |writer| {
            let place = writer.move_part(Part { bytes, until })?;
            Ok((place, writer.remove_blocks(recent.moved(), bytes)?))
        })?;
        self.note_moved(moved, bytes);
        Ok(true)
    }

    /// Moves all rows into their tables, so that the file holds no block any more.
    pub(crate) fn settle(&mut self) -> Result<()> {
        if self.writer.blocks.is_empty() {
            return Ok(());
        }
        let layers = self.journal.recent.view().layers;
        let sequence = self.writer.sequence;
        self.commit(Durability::Buffer, sequence, |writer| {
            writer.move_part(Part::ALL)?;
            // The first layer is the one that is being moved.
            let rest = layers.iter().skip(usize::from(writer.moving.is_some()));
            for layer in rest {
                layer.move_rows(&writer.connection, None, Part::ALL)?;
            }
            writer.forget_blocks(sequence)
        })?;
        let writer = &mut *self.writer;
        writer.blocks.clear();
        (writer.moving, writer.owed) = (None, 0);
        self.journal.recent.restart(sequence);
        Ok(())
    }

    /// Runs `work`, which changes no row, as a commit of its own and returns its number.
    pub(crate) fn note(
        &mut self,
        sequence: u64,
        work: impl FnOnce(&Connection) -> Result<()>,
    ) -> Result<()> {
        self.commit(Durability::Buffer, sequence, |writer| {
            work(&writer.connection)?;
            writer.store(sequence)
        })?;
        self.journal.recent.advance(sequence);
        Ok(())
    }

    /// Removes all rows of a table. No layer tells of it, so the others have to be moved before.
    pub(crate) fn clear(&mut self, table: &TableInfo) -> Result<()> {
        self.settle()?;
        let sequence = self.writer.sequence + 1;
        self.begin(Durability::Buffer, |writer| {
            run(&writer.connection, table.clear_sql())?;
            writer.store(sequence)
        })?;
        let recent = &self.journal.recent;
        let _changing = recent.change_tables();
        let ended = self.end(sequence);
        #[cfg(test)]
        crate::gate::pause("cleared");
        // The rows may be gone although it has failed.
        if self.writer.sequence == sequence {
            recent.restart(sequence);
        }
        ended
    }

    fn commit<T>(
        &mut self,
        durability: Durability,
        sequence: u64,
        work: impl FnOnce(&WriteConnection) -> Result<T>,
    ) -> Result<T> {
        let done = self.begin(durability, work)?;
        self.end(sequence)?;
        Ok(done)
    }

    /// Runs `work` in a transaction that is ready to be committed.
    fn begin<T>(
        &mut self,
        durability: Durability,
        work: impl FnOnce(&WriteConnection) -> Result<T>,
    ) -> Result<T> {
        self.journal.start_again();
        let ready = (self.set_durable(durability > Durability::Buffer))
            .and_then(|()| run(&self.writer.connection, "BEGIN IMMEDIATE"))
            .and_then(|()| work(&self.writer))
            .and_then(|done| self.journal.check().map(|()| done));
        ready.map_err(|error| {
            self.roll_back();
            self.journal.pass(error)
        })
    }

    /// Commits what [`Self::begin`] has made ready.
    fn end(&mut self, sequence: u64) -> Result<()> {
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
        #[cfg(test)]
        crate::gate::pause("committed");
        if self.journal.check().is_err() {
            // The log may have a hole before this commit, which ends it for a recovery.
            return Err(Error::new(
                ErrorKind::Io,
                "the log is not whole on the disk",
            ));
        }
        Ok(())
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
        if let Ok(frames) = self.frames() {
            self.journal.note_length(frames);
        }
    }

    /// The frames of the log after the last commit.
    pub(crate) fn frames(&self) -> Result<u32> {
        let connection = &self.writer.connection;
        let length = connection.wal_checkpoint_v2(DEFAULT_NAME, CheckpointMode::NOOP);
        let (frames, _) = length.map_err(named_error)?;
        u32::try_from(frames).map_err(|error| Error::new(ErrorKind::Io, error))
    }

    #[cfg(test)]
    pub(crate) fn connection(&self) -> &Connection {
        &self.writer.connection
    }
}
