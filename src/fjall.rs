// SPDX-License-Identifier: MIT OR Apache-2.0
//! The adapter for Fjall. No Fjall type leaves this module except the row types of `Rows`.

use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering, fence};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use byteview::ByteView;
use fjall::compaction::Leveled;
use fjall::config::{BlockSizePolicy, CompressionPolicy};
use fjall::{
    AbstractTree, CompressionType, Database, KeyspaceCreateOptions, LsmError, OwnedWriteBatch,
    PersistMode,
};

use crate::buffered::{Applier, Batch, Buffered, CommitLog, KeyspaceId, Writes};
use crate::config::{
    AccessPattern, Compression, Durability, KeyspaceOptions, OpenOptions, Strengths,
};
use crate::engine::{Engine, KeyBounds, Reader, Table};
use crate::error::{Error, ErrorKind, Result};
use crate::read::Rows;
use crate::write::KEY_BYTES;
use lsm_tree::Guard as _;

/// Key that a checkpoint writes back unchanged, or removes while it is absent.
const CHECKPOINT: &[u8] = b"\xffcheckpoint";
/// The least size of the journals that Fjall accepts as a limit.
const JOURNAL_BYTES: u64 = 64 << 20;
/// The largest block that Fjall writes without a panic.
const BLOCK_BYTES: u32 = 4 << 20;
/// Fjall slows writes down at 20 tables in the first level and stops them at 30, so merging has
/// to begin well before.
const FIRST_TABLES: u8 = 16;
/// Sealed memtables and runs in the first level from which a commit waits. Fjall waits from 4 and
/// 30, and while a commit is written two more memtables and four more runs can come.
const SEALED_MEMTABLES: usize = 2;
const FIRST_RUNS: usize = 26;
/// Bytes of new rows after which the pin is renewed. A commit counts for some more, so that it
/// is renewed at least every 64 commits.
const PINNED_BYTES: u64 = 1 << 20;
const COMMIT_BYTES: u64 = PINNED_BYTES / 64;
/// Pause between two looks at a running flush.
const FLUSH_POLL: Duration = Duration::from_millis(10);

/// An open Fjall database. Every commit names its durability, so Fjall flushes none by itself.
#[derive(Clone)]
pub(crate) struct Fjall(Arc<Open>);

/// Behind one pointer, since every batch and transaction holds it.
struct Open {
    database: Database,
    transactions: bool,
    log: Arc<CommitLog<FjallTable>>,
    states: States,
}

/// Which state new snapshots show. Upkeep can publish a number above that of a commit that is
/// being written, and a snapshot with such a number would gain its rows later.
struct States {
    /// The state before the change that runs now. The highest number of all while none runs.
    before: AtomicU64,
    /// Keeps the rows of its own state and of all later ones from being merged away, so that one
    /// serves many snapshots. Only a caller with the lead renews it, so it is never newer than a
    /// state that a reader can still ask for.
    pin: RwLock<Arc<fjall::Snapshot>>,
    /// Bytes that were written since the pin was renewed.
    pinned: AtomicU64,
}

/// Lets new snapshots see the finished commit, also when it panicked.
struct Written<'a>(&'a States);

impl Drop for Written<'_> {
    fn drop(&mut self) {
        self.0.before.store(u64::MAX, Ordering::Release);
    }
}

impl Fjall {
    pub(crate) fn open(folder: &Path, options: &OpenOptions) -> Result<Self> {
        let mut builder = Database::builder(folder).manual_journal_persist(true);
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
        let database = builder.open().map_err(named_error)?;
        let states = States {
            before: AtomicU64::new(u64::MAX),
            pin: RwLock::new(Arc::new(database.snapshot())),
            pinned: AtomicU64::new(0),
        };
        Ok(Self(Arc::new(Open {
            database,
            transactions: options.transactions,
            log: Arc::default(),
            states,
        })))
    }

    fn inner(&self) -> &Database {
        &self.0.database
    }

    fn persist(&self, durability: Durability) -> Result<()> {
        let mode = persist_mode(durability);
        self.inner().persist(mode).map_err(named_error)
    }

    /// Waits until Fjall has flushed and merged enough of the tables to take more rows. Fjall
    /// itself waits for that within a commit, and forever once the thread that flushes has failed.
    fn make_room(&self, tables: &[FjallTable]) -> Result<()> {
        for table in tables {
            while !table.has_room() {
                self.persist(Durability::Buffer)?;
                std::thread::sleep(FLUSH_POLL);
            }
        }
        Ok(())
    }

    /// Runs a change while no commit runs.
    fn change_alone<T>(&self, change: impl FnOnce() -> Result<T>) -> Result<T> {
        let _lead = self.0.log.lead();
        self.change(|_| change())
    }

    /// Runs a change for the caller that has the lead and hides it from new snapshots until it is
    /// done. `change` gets the least number that it can have, which no state without it exceeds.
    fn change<T>(&self, change: impl FnOnce(u64) -> Result<T>) -> Result<T> {
        let before = self.inner().visible_seqno();
        self.0.states.before.store(before, Ordering::Release);
        let _written = Written(&self.0.states);
        // Upkeep takes numbers from the same counter at any time. A reader that has not seen the
        // store has read its number before this fence, so the counter is not below it.
        fence(Ordering::SeqCst);
        change(self.inner().seqno())
    }

    fn pin(&self) -> Arc<fjall::Snapshot> {
        Arc::clone(&(self.0.states.pin.read()).unwrap_or_else(PoisonError::into_inner))
    }

    /// Lets compactions drop the rows that only states before the present one hold. The caller
    /// has the lead, and no change runs.
    fn renew_pin(&self) {
        let states = &self.0.states;
        let pin = Arc::new(self.inner().snapshot());
        states.pinned.store(0, Ordering::Relaxed);
        let mut current = states.pin.write().unwrap_or_else(PoisonError::into_inner);
        // Closing the old one can take a while.
        let old = std::mem::replace(&mut *current, pin);
        drop(current);
        drop(old);
    }
}

impl Engine for Fjall {
    type Keyspace = FjallTable;
    type Snapshot = FjallSnapshot;
    type Transaction = Buffered<Self>;
    type Batch = Batch<Self>;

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

    fn snapshot(&self) -> Result<FjallSnapshot> {
        // In this order the pin is not newer than the state.
        let pin = self.pin();
        let sequence = self.sequence()?;
        Ok(FjallSnapshot { pin, sequence })
    }

    fn sequence(&self) -> Result<u64> {
        let visible = self.inner().visible_seqno();
        // Pairs with the one of a change. A change with a number below the visible one took it
        // after its store, which is seen here then unless the change is finished.
        fence(Ordering::SeqCst);
        Ok(visible.min(self.0.states.before.load(Ordering::Acquire)))
    }

    fn raise_sequence(&self, least: u64) -> Result<()> {
        let supervisor = &self.inner().supervisor;
        self.change_alone(|| {
            supervisor.seqno.fetch_max(least);
            supervisor.snapshot_tracker.set(least);
            Ok(())
        })
    }

    fn batch(&self) -> Result<Self::Batch> {
        Ok(Batch::new(self.clone()))
    }

    fn transaction(&self) -> Result<Self::Transaction> {
        Buffered::begin(self, || self.snapshot())
    }

    fn sync(&self, durability: Durability) -> Result<()> {
        if durability == Durability::Buffer {
            return self.persist(durability);
        }
        // Fjall notes a failed sync after it has given its log free, and a second sync of a
        // failed file can succeed. In turn, the second one finds the note.
        let _lead = self.0.log.lead();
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

impl Applier for Fjall {
    fn log(&self) -> &Arc<CommitLog<FjallTable>> {
        &self.0.log
    }

    fn has_room(&self, writes: &Writes<FjallTable>) -> bool {
        writes.tables.iter().all(FjallTable::has_room)
    }

    fn wait_room(&self, writes: &Writes<FjallTable>) -> Result<()> {
        self.make_room(&writes.tables)
    }

    /// A row that is written twice in one commit is missing for a moment. Without transactions
    /// a reader of the latest rows may rely on their order, so there each key comes once.
    fn joint(&self, commits: &[Writes<FjallTable>]) -> usize {
        if self.0.transactions || commits.len() < 2 {
            return commits.len();
        }
        let mut written = HashSet::new();
        let fresh = commits.iter().take_while(|writes| {
            let key =
                |row: &'_ crate::buffered::Write| (writes.tables[row.table].id(), row.key.clone());
            let keys: HashSet<_> = writes.rows.iter().map(key).collect();
            let fresh = written.is_disjoint(&keys);
            written.extend(keys);
            fresh
        });
        fresh.count()
    }

    fn apply(&self, commits: &mut [Writes<FjallTable>], durability: Durability) -> Result<u64> {
        let bytes = |writes: &Writes<_>| writes.bytes as u64 + COMMIT_BYTES;
        let bytes: u64 = commits.iter().map(bytes).sum();
        if self.0.states.pinned.fetch_add(bytes, Ordering::Relaxed) >= PINNED_BYTES {
            self.renew_pin();
        }
        let rows = commits.iter().map(|writes| writes.rows.len()).sum();
        let count = commits.len() as u64;
        let mut batch = OwnedWriteBatch::with_capacity(self.inner().clone(), rows)
            .durability(Some(persist_mode(durability)));
        for writes in commits {
            for row in &mut writes.rows {
                let table = &writes.tables[row.table].rows;
                // Open transactions are told of the keys afterwards.
                let key = match self.0.transactions {
                    true => row.key.clone(),
                    false => std::mem::take(&mut row.key),
                };
                match row.value.take() {
                    Some(value) => batch.insert(table, key, value),
                    None => batch.remove(table, key),
                }
            }
        }
        self.change(|least| {
            // The database counts all as one commit, and each raises the sequence.
            self.inner().supervisor.seqno.fetch_max(least + count - 1);
            batch.commit().map_err(named_error)?;
            Ok(least + count)
        })
    }
}

#[derive(Clone)]
pub(crate) struct FjallTable {
    rows: fjall::Keyspace,
    database: Fjall,
}

impl FjallTable {
    fn has_room(&self) -> bool {
        self.rows.sealed_memtable_count() < SEALED_MEMTABLES
            && self.rows.tree.l0_run_count() < FIRST_RUNS
    }

    fn rows_at(&self, sequence: u64, pin: Arc<fjall::Snapshot>, bounds: KeyBounds<'_>) -> Rows {
        let rows = self.rows.tree.range::<&[u8], _>(bounds, sequence, None);
        Rows::fjall(FjallRows {
            rows,
            _pin: pin,
            _database: self.database.clone(),
        })
    }
}

impl Table for FjallTable {
    fn id(&self) -> KeyspaceId {
        self.rows.id()
    }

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
        self.rows_at(u64::MAX, self.database.pin(), bounds)
    }

    /// Fjall drops the tables on disk at once, so earlier commits are synced before. It keeps
    /// every journal after a clear until the keyspace flushes again, also over restarts.
    fn clear(&self) -> Result<()> {
        // In turn with the commits, since one that runs meanwhile shows the state before it to
        // new snapshots.
        self.database.change_alone(|| {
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
        let lead = self.database.0.log.lead();
        self.database.renew_pin();
        drop(lead);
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
        let table = std::slice::from_ref(self);
        self.database.make_room(table)?;
        // No commit runs meanwhile, so the row that is read is still the latest.
        let written = self.database.change_alone(|| {
            self.database.make_room(table)?;
            match self.rows.get(CHECKPOINT).map_err(named_error)? {
                Some(value) => self.rows.insert(CHECKPOINT, value),
                None => self.rows.remove(CHECKPOINT),
            }
            .map_err(named_error)
        });
        written?;
        self.rows.rotate_memtable().map(drop).map_err(named_error)
    }

    fn disk_bytes(&self) -> u64 {
        self.rows.disk_space()
    }

    fn table_count(&self) -> usize {
        self.rows.table_count()
    }
}

/// The state of all keyspaces at one number.
#[derive(Clone)]
pub(crate) struct FjallSnapshot {
    pin: Arc<fjall::Snapshot>,
    sequence: u64,
}

impl Reader<FjallTable> for FjallSnapshot {
    fn sequence(&self) -> u64 {
        self.sequence
    }

    #[inline]
    fn get(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<ByteView>> {
        // Fjall panics on a key that is longer than any it can hold.
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        let value = keyspace.rows.tree.get(key, self.sequence);
        Ok(value.map_err(tree_error)?.map(Into::into))
    }

    #[inline]
    fn contains_key(&self, keyspace: &FjallTable, key: &[u8]) -> Result<bool> {
        let found = |key| keyspace.rows.tree.contains_key(key, self.sequence);
        Ok(key.len() <= KEY_BYTES && found(key).map_err(tree_error)?)
    }

    #[inline]
    fn size_of(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<u32>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        (keyspace.rows.tree.size_of(key, self.sequence)).map_err(tree_error)
    }

    fn range(&self, keyspace: &FjallTable, bounds: KeyBounds<'_>) -> Rows {
        keyspace.rows_at(self.sequence, Arc::clone(&self.pin), bounds)
    }
}

/// A range that keeps its rows from being merged away, and its database open: Fjall removes a
/// file once its last reader ends, also after the database was opened anew and uses that name
/// again.
pub(crate) struct FjallRows {
    rows: Box<dyn DoubleEndedIterator<Item = lsm_tree::IterGuardImpl> + Send>,
    _pin: Arc<fjall::Snapshot>,
    _database: Fjall,
}

impl FjallRows {
    #[inline]
    pub(crate) fn take(&mut self, reverse: bool) -> Option<Result<(ByteView, ByteView)>> {
        let row = match reverse {
            true => self.rows.next_back(),
            false => self.rows.next(),
        };
        row.map(|row| {
            let (key, value) = row.into_inner().map_err(tree_error)?;
            Ok((key.into(), value.into()))
        })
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

fn tree_error(error: LsmError) -> Error {
    named_error(error.into())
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

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use crate::buffered::Applier;
    use crate::engine::{AnyKeyspace, Engine, Writer};
    use crate::fjall::{FLUSH_POLL, Fjall, FjallTable, PINNED_BYTES};
    use crate::{
        Database, DatabaseKind, Durability, Keyspace, KeyspaceOptions, OpenOptions, Readable,
    };

    fn open(folder: &Path) -> (Database, Keyspace) {
        let options = OpenOptions::new();
        let database = Database::open(DatabaseKind::Fjall, folder, options).unwrap();
        let table = database.keyspace("rows", KeyspaceOptions::default());
        (database, table.unwrap())
    }

    /// The part of the adapter behind a keyspace.
    fn adapter<'a>(database: &Database, table: &'a Keyspace) -> &'a FjallTable {
        match table.owned_by(database.id()).unwrap() {
            AnyKeyspace::Fjall(table) => table,
            _ => panic!("another database"),
        }
    }

    /// A snapshot that shares an older pin keeps every row of its own state.
    #[test]
    fn pin_keeps_rows() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let snapshots: Vec<_> = (0..300_u32)
            .map(|number| {
                table.insert("key", number.to_string()).unwrap();
                table.insert(number.to_be_bytes(), "row").unwrap();
                if number % 50 == 0 {
                    table.compact().unwrap();
                }
                (number, database.snapshot())
            })
            .collect();
        table.compact().unwrap();
        for (number, snapshot) in snapshots {
            let stored = snapshot.get(&table, "key").unwrap().unwrap();
            assert_eq!(&*stored, number.to_string().as_bytes());
            assert_eq!(snapshot.iter(&table).count(), number as usize + 2);
        }
    }

    /// The pin follows the commits, also without upkeep, and not beyond a running one.
    #[test]
    fn pin_moves_on() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let fjall: &Fjall = &adapter(&database, &table).database;
        let first = fjall.pin();
        table.insert("key", vec![7; PINNED_BYTES as usize]).unwrap();
        assert!(Arc::ptr_eq(&first, &fjall.pin()));
        table.insert("key", "row").unwrap();
        let second = fjall.pin();
        assert!(second.seqno() > first.seqno());
        for _ in 0..100 {
            table.insert("key", "row").unwrap();
        }
        let third = fjall.pin();
        assert!(third.seqno() > second.seqno());
        table.flush().unwrap();
        assert!(fjall.pin().seqno() > third.seqno());
    }

    /// Upkeep can publish a number above a commit that is being written, also before that takes
    /// its own number. No snapshot shows the commit until it is finished.
    #[test]
    fn upkeep_shows_nothing() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let fjall: &Fjall = &adapter(&database, &table).database;
        table.insert("key", "old").unwrap();
        let before = fjall.sequence().unwrap();
        let supervisor = &fjall.inner().supervisor;
        // Stands for a flush that ends now.
        let publish = || supervisor.snapshot_tracker.set(supervisor.seqno.next() + 1);
        let _lead = fjall.0.log.lead();
        let least = fjall.change(|least| {
            publish();
            let snapshot = database.snapshot();
            assert_eq!(snapshot.sequence(), before);
            assert_eq!(fjall.sequence()?, before);
            adapter(&database, &table)
                .rows
                .insert("key", "new")
                .unwrap();
            publish();
            for snapshot in [&snapshot, &database.snapshot()] {
                assert_eq!(snapshot.sequence(), before);
                assert_eq!(snapshot.get(&table, "key")?, Some("old".into()));
            }
            Ok(least)
        });
        assert!(least.unwrap() >= before);
        let after = database.snapshot();
        assert_eq!(after.get(&table, "key").unwrap(), Some("new".into()));
        assert!(after.sequence() > before);
    }

    /// Everything that changes the database or syncs its log waits for a commit that runs.
    #[test]
    fn changes_wait_turn() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        table.insert("key", "row").unwrap();
        let changes: [&(dyn Fn() -> crate::Result<()> + Sync); 5] = [
            &|| table.clear(),
            &|| table.release_journal(),
            &|| table.flush(),
            &|| database.raise_sequence(1_000),
            &|| database.sync(Durability::SyncData),
        ];
        std::thread::scope(|scope| {
            let lead = adapter(&database, &table).database.0.log.lead();
            let changes = changes.map(|change| scope.spawn(change));
            std::thread::sleep(FLUSH_POLL * 20);
            let early = changes.iter().filter(|change| change.is_finished());
            assert_eq!(early.count(), 0);
            drop(lead);
            for change in changes {
                change.join().unwrap().unwrap();
            }
        });
    }

    /// Without transactions a reader of the latest rows may rely on their order, so commits that
    /// write the same key are applied one after another.
    #[test]
    fn repeated_keys_part() {
        for transactions in [false, true] {
            let folder = tempfile::tempdir().unwrap();
            let options = OpenOptions::new().transactions(transactions);
            let fjall = Fjall::open(folder.path(), &options).unwrap();
            let open = |name| (fjall.open_keyspace(name, &KeyspaceOptions::default())).unwrap();
            let (left, right) = (open("left"), open("right"));
            let writes = |table: &FjallTable, keys: &[&str]| {
                let mut batch = fjall.batch().unwrap();
                for key in keys {
                    batch.write(table, (*key).into(), Some("row".into()));
                }
                batch.into_writes()
            };
            let commits = [
                writes(&left, &["a", "b", "a"]),
                writes(&right, &["a"]),
                writes(&left, &["c"]),
                writes(&left, &["d", "b"]),
                writes(&left, &["e"]),
            ];
            let expected = if transactions { [5, 2] } else { [3, 2] };
            assert_eq!(
                [fjall.joint(&commits), fjall.joint(&commits[3..])],
                expected
            );
        }
    }

    /// Removed rows leave the disk with a compaction, whatever the pin has kept until then.
    #[test]
    fn compaction_frees_space() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        for round in 0..3_u32 {
            let mut batch = database.batch();
            for number in 0..2_000_u32 {
                let value = [number.wrapping_mul(2_654_435_761) ^ round; 50];
                let value: Vec<u8> = value.iter().flat_map(|part| part.to_le_bytes()).collect();
                batch.insert(&table, number.to_be_bytes(), value);
            }
            batch.commit().unwrap();
        }
        table.compact().unwrap();
        let full = table.disk_bytes();
        let mut batch = database.batch();
        for number in 0..2_000_u32 {
            batch.remove(&table, number.to_be_bytes());
        }
        batch.commit().unwrap();
        // The newest commit is always kept, so another one follows.
        table.insert("last", "row").unwrap();
        table.compact().unwrap();
        assert_eq!(table.iter().count(), 1);
        assert!(
            table.disk_bytes() < full / 10,
            "{} of {full}",
            table.disk_bytes()
        );
    }

    /// Fjall's threads end once a flush has failed, and no writer may wait for them.
    #[cfg(unix)]
    #[test]
    fn failed_flush_frees() {
        use std::sync::mpsc;
        use std::time::Duration;

        use crate::ErrorKind;
        use fjall::AbstractTree;

        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let other = database.keyspace("other", KeyspaceOptions::default());
        let (other, rows) = (other.unwrap(), adapter(&database, &table));
        // As many memtables as Fjall allows, with no thread on its way to flush them.
        for number in 0..4_u32 {
            rows.rows.tree.insert(number.to_be_bytes(), "row", 1);
            rows.rows.tree.rotate_memtable().unwrap();
        }
        std::fs::remove_dir_all(folder.path().join("keyspaces")).unwrap();
        // Threads that hang must fail the test and not hold it, so they are not joined.
        let (ended_tx, ended) = mpsc::channel();
        let start = |work: Box<dyn FnOnce() -> crate::Result<()> + Send>| {
            let ended_tx = ended_tx.clone();
            std::thread::spawn(move || ended_tx.send(work().map_err(|error| error.kind())));
        };
        for durability in [Durability::Buffer, Durability::SyncData] {
            for _ in 0..3 {
                let mut batch = database.batch().durability(durability);
                batch.insert(&table, "key", "row");
                start(Box::new(|| batch.commit()));
            }
        }
        let released = table.clone();
        start(Box::new(move || released.release_journal()));
        let next = |seconds| ended.recv_timeout(Duration::from_secs(seconds));
        assert_eq!(next(1), Err(mpsc::RecvTimeoutError::Timeout));
        // Those that wait hold back no other keyspace.
        let free = other.clone();
        start(Box::new(move || free.insert("key", "row")));
        assert_eq!(next(30).expect("another keyspace hangs"), Ok(()));
        rows.rows.tree.insert("last", "row", 1);
        rows.rows.rotate_memtable().unwrap();
        for _ in 0..7 {
            let refused = next(30).expect("a writer hangs");
            assert_eq!(refused, Err(ErrorKind::Refused));
        }
        assert!(database.is_refused());
        assert_eq!(
            other.insert("key", "row").unwrap_err().kind(),
            ErrorKind::Refused
        );
    }
}
