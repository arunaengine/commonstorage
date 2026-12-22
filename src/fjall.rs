// SPDX-License-Identifier: MIT OR Apache-2.0
//! The adapter for Fjall. No Fjall type leaves this module except the row types of `Rows`.

use std::collections::HashSet;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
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
    running: Running,
}

/// The commit that is being written. Upkeep can publish a number above that of the commit, and a
/// snapshot with such a number would gain its rows later.
struct Running {
    /// The commit gets this number or a higher one. The highest of all while none runs.
    least: AtomicU64,
    /// The state before the commit, for snapshots with too high a number.
    before: Mutex<Option<fjall::Snapshot>>,
}

/// Lets new snapshots see the finished commit, also when it panicked.
struct Written<'a>(&'a Running);

impl Default for Running {
    fn default() -> Self {
        Self {
            least: AtomicU64::new(u64::MAX),
            before: Mutex::default(),
        }
    }
}

impl Drop for Written<'_> {
    fn drop(&mut self) {
        self.0.least.store(u64::MAX, Ordering::Release);
        self.0.set_before(None);
    }
}

impl Running {
    fn set_before(&self, before: Option<fjall::Snapshot>) {
        let mut state = self.before.lock().unwrap_or_else(PoisonError::into_inner);
        let old = std::mem::replace(&mut *state, before);
        // Closing a snapshot can take a while.
        drop(state);
        drop(old);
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
        Ok(Self(Arc::new(Open {
            database: builder.open().map_err(named_error)?,
            transactions: options.transactions,
            log: Arc::default(),
            running: Running::default(),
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
    /// done. `change` gets the least number that it can have.
    fn change<T>(&self, change: impl FnOnce(u64) -> Result<T>) -> Result<T> {
        let running = &self.0.running;
        running.set_before(Some(self.inner().snapshot()));
        let least = self.inner().seqno();
        // Whoever sees a number above the one of the change also sees this store, since the
        // change takes its number from the same counter afterwards.
        running.least.store(least, Ordering::Release);
        let _written = Written(running);
        change(least)
    }
}

impl Engine for Fjall {
    type Keyspace = FjallTable;
    type Snapshot = fjall::Snapshot;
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

    fn snapshot(&self) -> Result<fjall::Snapshot> {
        let snapshot = self.inner().snapshot();
        let running = &self.0.running;
        // Every commit with a lower number is finished, and this one is not visible.
        if snapshot.seqno() <= running.least.load(Ordering::Acquire) {
            return Ok(snapshot);
        }
        let before = (running.before.lock()).unwrap_or_else(PoisonError::into_inner);
        // Without a state from before, the commit has finished meanwhile and is there as a whole.
        Ok(before.clone().unwrap_or(snapshot))
    }

    fn sequence(&self) -> Result<u64> {
        let visible = self.inner().visible_seqno();
        Ok(visible.min(self.0.running.least.load(Ordering::Acquire)))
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
        let rows = self.rows.range::<&[u8], _>(bounds);
        Rows::fjall(rows, self.database.clone())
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

impl Reader<FjallTable> for fjall::Snapshot {
    fn sequence(&self) -> u64 {
        self.seqno()
    }

    #[inline]
    fn get(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<ByteView>> {
        // Fjall panics on a key that is longer than any it can hold.
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        let value = fjall::Readable::get(self, &keyspace.rows, key).map_err(named_error)?;
        Ok(value.map(Into::into))
    }

    #[inline]
    fn contains_key(&self, keyspace: &FjallTable, key: &[u8]) -> Result<bool> {
        Ok(key.len() <= KEY_BYTES
            && fjall::Readable::contains_key(self, &keyspace.rows, key).map_err(named_error)?)
    }

    #[inline]
    fn size_of(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<u32>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        fjall::Readable::size_of(self, &keyspace.rows, key).map_err(named_error)
    }

    fn range(&self, keyspace: &FjallTable, bounds: KeyBounds<'_>) -> Rows {
        let rows = fjall::Readable::range::<&[u8], _>(self, &keyspace.rows, bounds);
        Rows::fjall(rows, keyspace.database.clone())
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

#[cfg(all(test, unix))]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use fjall::AbstractTree;

    use crate::engine::AnyKeyspace;
    use crate::{Database, DatabaseKind, Durability, ErrorKind, KeyspaceOptions, OpenOptions};

    /// Fjall's threads end once a flush has failed, and no writer may wait for them.
    #[test]
    fn failed_flush_frees() {
        let folder = tempfile::tempdir().unwrap();
        let options = OpenOptions::new();
        let database = Database::open(DatabaseKind::Fjall, folder.path(), options).unwrap();
        let open = |name| (database.keyspace(name, KeyspaceOptions::default())).unwrap();
        let (table, other) = (open("rows"), open("other"));
        let AnyKeyspace::Fjall(rows) = table.owned_by(database.id()).unwrap() else {
            panic!("another database");
        };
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
