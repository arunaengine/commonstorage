// SPDX-License-Identifier: MIT OR Apache-2.0
//! The adapter for Fjall. No Fjall type leaves this module except the row types of `Rows`.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};
use std::time::Duration;

use byteview::ByteView;
use fjall::compaction::Leveled;
use fjall::config::{BlockSizePolicy, CompressionPolicy};
use fjall::{
    AbstractTree, CompressionType, Database, KeyspaceCreateOptions, LsmError, OptimisticTxDatabase,
    OptimisticWriteTx, OwnedWriteBatch, PersistMode,
};

use crate::config::{
    AccessPattern, Compression, Durability, KeyspaceOptions, OpenOptions, Strengths,
};
use crate::engine::{Engine, KeyBounds, Reader, Table, Writer};
use crate::error::{Error, ErrorKind, Result};
use crate::read::{Rows, value_size};
use crate::write::KEY_BYTES;

/// Key that a checkpoint writes back unchanged, or removes while it is absent.
const CHECKPOINT: &[u8] = b"\xffcheckpoint";
/// The least size of the journals that Fjall accepts as a limit.
const JOURNAL_BYTES: u64 = 64 << 20;
/// The largest block that Fjall writes without a panic.
const BLOCK_BYTES: u32 = 4 << 20;
/// Fjall slows writes down at 20 tables in the first level and stops them at 30, so merging has
/// to begin well before.
const FIRST_TABLES: u8 = 16;
/// Pause between two looks at a running flush.
const FLUSH_POLL: Duration = Duration::from_millis(10);

/// An open Fjall database. Every commit names its durability, so Fjall flushes none by itself.
#[derive(Clone)]
pub(crate) struct Fjall(Arc<Open>);

/// Behind one pointer, since every batch and transaction holds it.
struct Open {
    database: OptimisticTxDatabase,
    transactions: bool,
    writing: Writing,
}

/// The state from before the commit that is being written. A flush can publish a number above
/// that commit, and a snapshot with such a number would gain its rows later.
#[derive(Default)]
struct Writing {
    order: Mutex<()>,
    before: RwLock<Option<fjall::Snapshot>>,
}

/// Lets new snapshots see the finished commit, also when it panicked.
struct Written<'a>(&'a Writing);

impl Drop for Written<'_> {
    fn drop(&mut self) {
        *(self.0.before.write()).unwrap_or_else(PoisonError::into_inner) = None;
    }
}

impl Fjall {
    pub(crate) fn open(folder: &Path, options: &OpenOptions) -> Result<Self> {
        let mut builder = OptimisticTxDatabase::builder(folder).manual_journal_persist(true);
        if let Some(bytes) = options.cache_bytes {
            builder = builder.cache_size(bytes);
        }
        if let Some(bytes) = options.journal_bytes {
            builder = builder.max_journaling_size(bytes.max(JOURNAL_BYTES));
        }
        if let Some(threads) = options.worker_threads {
            builder = builder.worker_threads(threads.max(1));
        }
        match options.journal_compression {
            Compression::Standard => {}
            Compression::Never => builder = builder.journal_compression(CompressionType::None),
            Compression::Always => builder = builder.journal_compression(CompressionType::Lz4),
        }
        let database = Self(Arc::new(Open {
            database: builder.open().map_err(named_error)?,
            transactions: options.transactions,
            writing: Writing::default(),
        }));
        // Fjall takes the number zero for none when it looks for the oldest open transaction, and
        // then forgets commits that this transaction conflicts with.
        database.raise_sequence(1)?;
        Ok(database)
    }

    fn inner(&self) -> &Database {
        self.0.database.inner()
    }

    /// The turn to change the database or its log.
    fn order(&self) -> MutexGuard<'_, ()> {
        (self.0.writing.order.lock()).unwrap_or_else(PoisonError::into_inner)
    }

    fn persist(&self, durability: Durability) -> Result<()> {
        let mode = persist_mode(durability);
        self.inner().persist(mode).map_err(named_error)
    }

    /// Runs one commit at a time, as Fjall does, and keeps the state from before it at hand.
    fn commit_alone(&self, commit: impl FnOnce() -> Result<()>) -> Result<()> {
        let _order = self.order();
        let before = Some(self.inner().snapshot());
        *(self.0.writing.before.write()).unwrap_or_else(PoisonError::into_inner) = before;
        let _written = Written(&self.0.writing);
        commit()
    }

    /// Reads the state before a running commit, or the current one, with no commit in between.
    fn stable<T>(
        &self,
        before: impl FnOnce(&fjall::Snapshot) -> T,
        current: impl FnOnce(&Database) -> T,
    ) -> T {
        let writing = (self.0.writing.before.read()).unwrap_or_else(PoisonError::into_inner);
        match &*writing {
            Some(snapshot) => before(snapshot),
            None => current(self.inner()),
        }
    }
}

impl Engine for Fjall {
    type Keyspace = FjallTable;
    type Snapshot = fjall::Snapshot;
    type Transaction = FjallTransaction;
    type Batch = FjallBatch;

    fn open_keyspace(&self, name: &str, options: &KeyspaceOptions) -> Result<FjallTable> {
        #[cfg(unix)]
        let created = !self.inner().keyspace_exists(name);
        let rows = (self.inner())
            .keyspace(name, || create_options(options))
            .map_err(named_error)?;
        // Fjall syncs the new folder but not its name, without which a restart skips its rows.
        #[cfg(unix)]
        if created && let Some(parent) = rows.path().parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(FjallTable {
            rows,
            database: self.clone(),
        })
    }

    fn has_keyspace(&self, name: &str) -> Result<bool> {
        Ok(self.inner().keyspace_exists(name))
    }

    fn keyspace_names(&self) -> Result<Vec<String>> {
        let names = self.inner().list_keyspace_names();
        Ok(names.iter().map(|name| String::from(&**name)).collect())
    }

    fn snapshot(&self) -> Result<fjall::Snapshot> {
        Ok(self.stable(fjall::Snapshot::clone, Database::snapshot))
    }

    fn sequence(&self) -> Result<u64> {
        Ok(self.stable(fjall::Snapshot::seqno, Database::visible_seqno))
    }

    fn raise_sequence(&self, least: u64) -> Result<()> {
        let supervisor = &self.inner().supervisor;
        self.commit_alone(|| {
            supervisor.seqno.fetch_max(least);
            supervisor.snapshot_tracker.set(least);
            Ok(())
        })
    }

    fn batch(&self) -> Result<FjallBatch> {
        // Fjall checks transactions only against other transactions, so a batch must be one.
        Ok(match self.0.transactions {
            true => FjallBatch::Tracked(self.transaction()?),
            false => FjallBatch::Direct(self.inner().batch(), self.clone()),
        })
    }

    fn transaction(&self) -> Result<FjallTransaction> {
        // It reads the current state, which new snapshots do not show before the turn ends.
        let _order = self.order();
        Ok(FjallTransaction {
            inner: self.0.database.write_tx().map_err(named_error)?,
            database: self.clone(),
        })
    }

    fn sync(&self, durability: Durability) -> Result<()> {
        if durability == Durability::Buffer {
            return self.persist(durability);
        }
        // Fjall notes a failed sync after it has given its log free, and a second sync of a
        // failed file can succeed. In turn, the second one finds the note.
        let _order = self.order();
        self.persist(durability)?;
        // One of Fjall's own threads may have failed while this sync waited for the log.
        self.persist(Durability::Buffer)
    }

    fn strengths(&self) -> Strengths {
        Strengths {
            cheap_syncs: false,
            deletes_in_place: false,
        }
    }

    fn disk_bytes(&self) -> Result<u64> {
        self.inner().disk_space().map_err(named_error)
    }

    fn journal_bytes(&self) -> Result<u64> {
        self.inner().journal_disk_space().map_err(named_error)
    }

    fn journal_files(&self) -> usize {
        self.inner().journal_count()
    }

    fn buffer_bytes(&self) -> u64 {
        self.inner().write_buffer_size()
    }

    /// Checkpoints every keyspace without unflushed rows, since any of them may hold old
    /// journals. Fjall flushes the others itself once journals grow.
    fn trim_journal(&self) -> Result<()> {
        for name in self.inner().list_keyspace_names() {
            let table = self.open_keyspace(&name, &KeyspaceOptions::default())?;
            let rows = &table.rows;
            if rows.tree.active_memtable().is_empty() && rows.sealed_memtable_count() == 0 {
                table.release_journal()?;
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct FjallTable {
    rows: fjall::Keyspace,
    database: Fjall,
}

impl Table for FjallTable {
    fn name(&self) -> &str {
        self.rows.name()
    }

    #[inline]
    fn get(&self, key: &[u8]) -> Result<Option<ByteView>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        let value = self.rows.get(key).map_err(named_error)?;
        Ok(value.map(Into::into))
    }

    #[inline]
    fn contains_key(&self, key: &[u8]) -> Result<bool> {
        Ok(key.len() <= KEY_BYTES && self.rows.contains_key(key).map_err(named_error)?)
    }

    #[inline]
    fn size_of(&self, key: &[u8]) -> Result<Option<u32>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        self.rows.size_of(key).map_err(named_error)
    }

    fn range(&self, bounds: KeyBounds<'_>) -> Rows {
        let rows = self.rows.range::<&[u8], _>(bounds);
        Rows::fjall(rows, self.database.clone())
    }

    /// Fjall drops the tables on disk at once, so earlier commits are synced before. It keeps
    /// every journal after a clear until the keyspace flushes again, also over restarts.
    fn clear(&self) -> Result<()> {
        // In turn with the commits, since one that runs meanwhile shows the state before it to
        // new snapshots.
        self.database.commit_alone(|| {
            self.database.persist(Durability::SyncAll)?;
            self.rows.clear().map_err(named_error)?;
            // The rows are gone, so nothing that fails from here on may say otherwise. The next
            // write reports a database that has failed meanwhile.
            let _ = self.rows.remove(CHECKPOINT);
            Ok(())
        })?;
        let _ = self.rows.rotate_memtable();
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        self.rows.rotate_memtable().map_err(named_error)?;
        while self.rows.sealed_memtable_count() > 0 {
            // Fails once a background flush failed, after which the count never falls.
            self.database.sync(Durability::Buffer)?;
            std::thread::sleep(FLUSH_POLL);
        }
        Ok(())
    }

    fn compact(&self) -> Result<()> {
        self.flush()?;
        self.rows.major_compact().map_err(named_error)
    }

    /// Flushes a write newer than every journal that holds the keyspace. A compaction can drop
    /// its newest rows, and Fjall keeps those journals until a table is that new again.
    fn release_journal(&self) -> Result<()> {
        // In turn with the commits and clears, so that none changes the key in between.
        self.database.commit_alone(|| {
            let transaction = (self.database.0.database).write_tx();
            let mut transaction = transaction.map_err(named_error)?;
            match self.rows.get(CHECKPOINT).map_err(named_error)? {
                Some(value) => transaction.insert(&self.rows, CHECKPOINT, value),
                None => transaction.remove(&self.rows, CHECKPOINT),
            }
            transaction.commit().map_err(named_error)?.ok();
            Ok(())
        })?;
        self.rows.rotate_memtable().map(drop).map_err(named_error)
    }

    fn disk_bytes(&self) -> u64 {
        self.rows.disk_space()
    }

    fn table_count(&self) -> usize {
        self.rows.table_count()
    }
}

/// An open Fjall transaction and the database that orders its commit.
pub(crate) struct FjallTransaction {
    inner: OptimisticWriteTx,
    database: Fjall,
}

impl Reader<FjallTable> for fjall::Snapshot {
    fn sequence(&self) -> u64 {
        self.seqno()
    }

    #[inline]
    fn get(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<ByteView>> {
        read_value(self, keyspace, key)
    }

    #[inline]
    fn contains_key(&self, keyspace: &FjallTable, key: &[u8]) -> Result<bool> {
        read_presence(self, keyspace, key)
    }

    #[inline]
    fn size_of(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<u32>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        fjall::Readable::size_of(self, &keyspace.rows, key).map_err(named_error)
    }

    fn range(&self, keyspace: &FjallTable, bounds: KeyBounds<'_>) -> Rows {
        read_range(self, keyspace, bounds)
    }
}

impl Reader<FjallTable> for FjallTransaction {
    /// Fjall keeps the sequence of an open transaction to itself.
    fn sequence(&self) -> u64 {
        0
    }

    #[inline]
    fn get(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<ByteView>> {
        read_value(&self.inner, keyspace, key)
    }

    #[inline]
    fn contains_key(&self, keyspace: &FjallTable, key: &[u8]) -> Result<bool> {
        read_presence(&self.inner, keyspace, key)
    }

    /// Reads the whole value, since Fjall notes a value as a read but not a size.
    fn size_of(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<u32>> {
        let value = read_value(&self.inner, keyspace, key)?;
        Ok(value.map(|value| value_size(&value)))
    }

    fn range(&self, keyspace: &FjallTable, bounds: KeyBounds<'_>) -> Rows {
        read_range(&self.inner, keyspace, bounds)
    }
}

#[inline]
fn read_value(
    reader: &impl fjall::Readable,
    keyspace: &FjallTable,
    key: &[u8],
) -> Result<Option<ByteView>> {
    // Fjall panics on a key that is longer than any it can hold.
    if key.len() > KEY_BYTES {
        return Ok(None);
    }
    let value = reader.get(&keyspace.rows, key).map_err(named_error)?;
    Ok(value.map(Into::into))
}

#[inline]
fn read_presence(reader: &impl fjall::Readable, keyspace: &FjallTable, key: &[u8]) -> Result<bool> {
    Ok(key.len() <= KEY_BYTES
        && reader
            .contains_key(&keyspace.rows, key)
            .map_err(named_error)?)
}

fn read_range(reader: &impl fjall::Readable, keyspace: &FjallTable, bounds: KeyBounds<'_>) -> Rows {
    let rows = reader.range::<&[u8], _>(&keyspace.rows, bounds);
    Rows::fjall(rows, keyspace.database.clone())
}

impl Writer<FjallTable> for FjallTransaction {
    #[inline]
    fn insert(&mut self, keyspace: &FjallTable, key: ByteView, value: ByteView) {
        self.inner.insert(&keyspace.rows, key, value);
    }

    #[inline]
    fn remove(&mut self, keyspace: &FjallTable, key: ByteView) {
        self.inner.remove(&keyspace.rows, key);
    }

    fn commit(self, durability: Durability) -> Result<()> {
        let inner = self.inner.durability(Some(persist_mode(durability)));
        (self.database).commit_alone(|| match inner.commit().map_err(named_error)? {
            Ok(()) => Ok(()),
            Err(fjall::Conflict) => Err(Error::conflict()),
        })
    }
}

pub(crate) enum FjallBatch {
    /// Written straight to the journal, unseen by transactions.
    Direct(OwnedWriteBatch, Fjall),
    Tracked(FjallTransaction),
}

impl Writer<FjallTable> for FjallBatch {
    #[inline]
    fn insert(&mut self, keyspace: &FjallTable, key: ByteView, value: ByteView) {
        match self {
            Self::Direct(batch, _) => batch.insert(&keyspace.rows, key, value),
            Self::Tracked(transaction) => transaction.insert(keyspace, key, value),
        }
    }

    #[inline]
    fn remove(&mut self, keyspace: &FjallTable, key: ByteView) {
        match self {
            Self::Direct(batch, _) => batch.remove(&keyspace.rows, key),
            Self::Tracked(transaction) => transaction.remove(keyspace, key),
        }
    }

    fn commit(self, durability: Durability) -> Result<()> {
        match self {
            Self::Direct(batch, database) => {
                let batch = batch.durability(Some(persist_mode(durability)));
                database.commit_alone(|| batch.commit().map_err(named_error))
            }
            Self::Tracked(transaction) => transaction.commit(durability),
        }
    }
}

fn persist_mode(durability: Durability) -> PersistMode {
    match durability {
        Durability::Buffer => PersistMode::Buffer,
        Durability::SyncData => PersistMode::SyncData,
        Durability::SyncAll => PersistMode::SyncAll,
    }
}

fn create_options(options: &KeyspaceOptions) -> KeyspaceCreateOptions {
    let mut created = KeyspaceCreateOptions::default();
    if options.access == AccessPattern::PresentKeys {
        created = created.expect_point_read_hits(true);
    }
    match options.compression {
        Compression::Standard => {}
        Compression::Never => {
            created = created
                .data_block_compression_policy(CompressionPolicy::disabled())
                .index_block_compression_policy(CompressionPolicy::disabled());
        }
        Compression::Always => {
            let policy = CompressionPolicy::all(CompressionType::Lz4);
            created = created.data_block_compression_policy(policy);
        }
    }
    if let Some(bytes) = options.buffer_bytes {
        created = created.max_memtable_size(bytes);
    }
    if let Some(bytes) = options.block_bytes {
        let bytes = bytes.clamp(1, BLOCK_BYTES);
        created = created.data_block_size_policy(BlockSizePolicy::all(bytes));
    }
    if let Some(shape) = options.levels {
        let strategy = Leveled::default()
            .with_l0_threshold(shape.first_tables.clamp(1, FIRST_TABLES))
            .with_table_target_size(shape.table_bytes)
            .with_level_ratio_policy(vec![shape.growth]);
        created = created.compaction_strategy(Arc::new(strategy));
    }
    created
}

/// The parts of a row, which Fjall has decoded already.
#[inline]
pub(crate) fn read_row(row: fjall::Guard) -> Result<(ByteView, ByteView)> {
    let (key, value) = row.into_inner().map_err(named_error)?;
    Ok((key.into(), value.into()))
}

/// Names a Fjall error by what a caller can do about it.
fn named_error(error: fjall::Error) -> Error {
    let kind = match &error {
        fjall::Error::Io(cause) => return io_error(cause.kind(), error),
        fjall::Error::Storage(LsmError::Io(cause)) => return io_error(cause.kind(), error),
        fjall::Error::Locked => ErrorKind::Locked,
        fjall::Error::Poisoned => ErrorKind::Refused,
        fjall::Error::KeyspaceDeleted => ErrorKind::Missing,
        fjall::Error::InvalidVersion(_) => ErrorKind::Unsupported,
        fjall::Error::Storage(LsmError::InvalidVersion(_)) => ErrorKind::Unsupported,
        _ => ErrorKind::Damaged,
    };
    Error::new(kind, error)
}

fn io_error(kind: std::io::ErrorKind, error: fjall::Error) -> Error {
    let kind = match kind {
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded => {
            ErrorKind::OutOfSpace
        }
        _ => ErrorKind::Io,
    };
    Error::new(kind, error)
}
