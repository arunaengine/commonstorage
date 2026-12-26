// SPDX-License-Identifier: MIT OR Apache-2.0
//! The adapter for Fjall. No Fjall type leaves this module except the row types of `Rows`.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockWriteGuard, Weak};
use std::time::{Duration, Instant};

use byteview::ByteView;
use fjall::compaction::Leveled;
use fjall::config::{BlockSizePolicy, CompressionPolicy};
use fjall::{
    AbstractTree, CompressionType, Database, KeyspaceCreateOptions, LsmError, OwnedWriteBatch,
    PersistMode,
};

use crate::buffered::{Applier, Batch, Buffered, CommitLog};
use crate::changes::{KeyspaceId, Write, Writes};
use crate::config::{
    AccessPattern, Compression, Durability, KeyspaceOptions, OpenOptions, Strengths,
};
use crate::engine::{Engine, KeyBounds, Reader, Table};
use crate::error::{Error, ErrorKind, Result};
#[cfg(test)]
use crate::gate::pause;
use crate::gate::{Gate, thread_number};
use crate::holder::LastHolder;
use crate::read::{Rows, value_size};
use crate::write::KEY_BYTES;
use crate::written::WrittenRows;
use lsm_tree::{Guard as _, Memtable, SequenceNumberCounter};

/// Key that a checkpoint writes back unchanged, or removes while it is absent.
const CHECKPOINT: &[u8] = b"\xffcheckpoint";
/// The least size of the journals that Fjall accepts as a limit.
const JOURNAL_BYTES: u64 = 64 << 20;
/// The largest block that Fjall writes without a panic.
const BLOCK_BYTES: u32 = 4 << 20;
/// Fjall slows writes down at 20 tables in the first level and stops them at 30, so merging has
/// to begin well before.
const FIRST_TABLES: u8 = 16;
/// The least number of Fjall's threads. One that puts work into their full queue waits for the
/// others to empty it, and if all of them do, no write ends any more.
const WORKER_THREADS: usize = 4;
/// The least and the largest target size of a table. Below, Fjall often cannot merge the tables of
/// a flush, and above, it cannot reckon with the sizes of the levels.
const TABLE_BYTES: [u64; 2] = [8 << 20, 1 << 40];
/// Sealed memtables and runs in the first level from which a commit waits. Fjall waits from 4 and
/// 30, and while a commit is written two more memtables and four more runs can come.
const SEALED_MEMTABLES: usize = 2;
const FIRST_RUNS: usize = 26;
/// How long a commit waits for Fjall before the adapter merges a full first level by itself.
const STALLED: Duration = Duration::from_secs(1);
/// Bytes of new rows after which the pin is renewed. A commit counts for some more, so that it
/// is renewed at least every 64 commits.
const PINNED_BYTES: u64 = 1 << 20;
const COMMIT_BYTES: u64 = PINNED_BYTES / 64;
/// Bytes of the rows written last that are found without a search. They get a quarter of what the
/// caller allows if that is more.
const WRITTEN_BYTES: u64 = 64 << 20;
/// Pause between two looks at a running flush.
const FLUSH_POLL: Duration = Duration::from_millis(10);

/// An open Fjall database. Every commit names its durability, so Fjall flushes none by itself.
#[derive(Clone)]
pub(crate) struct Fjall(Arc<Open>);

/// Behind one pointer, since every batch and transaction holds it.
struct Open {
    /// Gone after a close, as the rows of every table are. Each of them holds the folder.
    database: Gate<Database>,
    /// The number that the next commit gets, and the one after the last visible commit.
    numbers: [SequenceNumberCounter; 2],
    tables: Mutex<Tables>,
    ranges: Ranges,
    transactions: bool,
    log: Arc<CommitLog<FjallTable>>,
    states: States,
    /// Rows for reads of a state. It stays empty without transactions, since the rows of a commit
    /// then have to appear in their order.
    written: WrittenRows,
    memtables: LastHolder<Memtable>,
    /// Whether the name of a keyspace may not be on disk yet. Held while one is created.
    #[cfg(unix)]
    unsynced: Mutex<bool>,
}

/// What a close has to take away, since it may be in the hands of any caller.
#[derive(Default)]
struct Tables {
    open: HashMap<KeyspaceId, Arc<Gate<fjall::Keyspace>>>,
    closed: bool,
}

/// Which state new snapshots show. Upkeep can publish a number above that of a commit that is
/// being written, and a snapshot with such a number would gain its rows later.
struct States {
    shown: RwLock<Shown>,
    /// Bytes that were written since the pin was renewed.
    pinned: AtomicU64,
}

struct Shown {
    /// The state before the change that runs now.
    before: Option<u64>,
    /// Keeps the rows of its own state and of all later ones from being merged away, so that one
    /// serves many snapshots. Only a caller with the lead renews it, so it is never newer than a
    /// state that a reader can still ask for.
    pin: Arc<fjall::Snapshot>,
}

/// Lets new snapshots see the finished commit, also when it panicked.
struct Written<'a>(&'a States);

impl Drop for Written<'_> {
    fn drop(&mut self) {
        self.0.lock().before = None;
    }
}

impl States {
    fn lock(&self) -> RwLockWriteGuard<'_, Shown> {
        self.shown.write().unwrap_or_else(PoisonError::into_inner)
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
        let threads = options.worker_threads.unwrap_or(WORKER_THREADS);
        builder = builder.worker_threads(threads.max(WORKER_THREADS));
        match options.journal_compression {
            Compression::Standard => {}
            Compression::Never => builder = builder.journal_compression(CompressionType::None),
            Compression::Always => builder = builder.journal_compression(CompressionType::Lz4),
        }
        let database = builder.open().map_err(named_error)?;
        // Fjall takes the number zero for none when it looks for the oldest open snapshot, and
        // would then forget what the first pin keeps.
        database.supervisor.seqno.fetch_max(1);
        database.supervisor.snapshot_tracker.set(1);
        let supervisor = &database.supervisor;
        let numbers = [
            supervisor.seqno.clone(),
            supervisor.snapshot_tracker.get_ref(),
        ];
        let states = States {
            shown: RwLock::new(Shown {
                before: None,
                pin: Arc::new(database.snapshot()),
            }),
            pinned: AtomicU64::new(0),
        };
        let written = (options.cache_bytes.unwrap_or(0) / 4).max(WRITTEN_BYTES);
        Ok(Self(Arc::new(Open {
            database: Gate::new(&database),
            numbers,
            tables: Mutex::default(),
            ranges: Ranges::default(),
            transactions: options.transactions,
            log: Arc::default(),
            states,
            written: WrittenRows::new(written),
            memtables: LastHolder::new()?,
            #[cfg(unix)]
            unsynced: Mutex::new(!options.read_only),
        })))
    }

    /// Runs `work` on the database unless it is closed.
    fn with<T>(&self, work: impl FnOnce(&Database) -> Result<T>) -> Result<T> {
        self.0.database.with(work)
    }

    #[cfg(test)]
    fn raw(&self) -> Database {
        self.with(|database| Ok(database.clone())).unwrap()
    }

    /// The number after the last visible commit.
    fn visible(&self) -> u64 {
        self.0.numbers[1].get()
    }

    fn persist(&self, durability: Durability) -> Result<()> {
        let mode = persist_mode(durability);
        self.with(|database| database.persist(mode).map_err(named_error))
    }

    /// Waits until Fjall has flushed and merged enough of the tables to take more rows. Fjall
    /// itself waits for that within a commit, and forever once the thread that flushes has failed.
    fn make_room(&self, tables: &[FjallTable]) -> Result<()> {
        let start = Instant::now();
        for table in tables {
            while !table.has_room()? {
                self.persist(Durability::Buffer)?;
                if start.elapsed() >= STALLED {
                    table.merge_first_level(start.elapsed().as_secs())?;
                }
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
        let states = &self.0.states;
        // Read with the lock held, so that no reader gets a higher number and then this one.
        let mut shown = states.lock();
        shown.before = Some(self.visible());
        #[cfg(test)]
        pause("before");
        drop(shown);
        let _written = Written(states);
        // A state chosen until now was visible, and one chosen until the end is the state before.
        // Neither is above the counter, so `least` is not below any state without this change.
        let least = self.0.numbers[0].get();
        #[cfg(test)]
        pause("least");
        change(least)
    }

    /// Lets reads find the rows of a commit without a search, before a new snapshot shows them.
    fn note_rows(&self, commits: &mut [Writes<FjallTable>], sequence: u64) {
        for writes in commits {
            for row in &mut writes.rows {
                let keyspace = writes.tables[row.table].id();
                self.0.written.note(keyspace, row, sequence);
            }
        }
    }

    /// The state that a new snapshot shows. No change begins or ends while it is chosen.
    fn state(&self) -> FjallSnapshot {
        let shown = self.0.states.shown.read();
        let shown = shown.unwrap_or_else(PoisonError::into_inner);
        let visible = self.visible();
        #[cfg(test)]
        pause("visible");
        FjallSnapshot {
            pin: Arc::clone(&shown.pin),
            sequence: shown.before.unwrap_or(visible),
        }
    }

    /// Lets compactions drop the rows that only states before the present one hold. The caller
    /// has the lead, and no change runs.
    fn renew_pin(&self) -> Result<()> {
        let states = &self.0.states;
        let pin = Arc::new(self.with(|database| Ok(database.snapshot()))?);
        states.pinned.store(0, Ordering::Relaxed);
        // Closing the old one can take a while, so the lock ends before.
        let old = std::mem::replace(&mut states.lock().pin, pin);
        drop(old);
        self.hold_memtables();
        Ok(())
    }

    /// Keeps Fjall from freeing a memtable by itself. A new one takes longer to fill up than the
    /// pin lasts, and a small one is freed soon.
    fn hold_memtables(&self) {
        let tables = lock(&self.0.tables);
        let active = |(id, rows): (&KeyspaceId, &Arc<Gate<fjall::Keyspace>>)| {
            let active = rows.with(|rows| Ok(rows.tree.active_memtable()));
            active.ok().map(|active| (*id, active))
        };
        (self.0.memtables).hold(tables.open.iter().filter_map(active));
    }
}

impl Engine for Fjall {
    type Keyspace = FjallTable;
    type Snapshot = FjallSnapshot;
    type Transaction = Buffered<Self>;
    type Batch = Batch<Self>;

    fn open_keyspace(&self, name: &str, options: &KeyspaceOptions) -> Result<FjallTable> {
        if !self.has_keyspace(name)? {
            // Fjall would create it also after a flush failed in the background.
            self.persist(Durability::Buffer)?;
        }
        #[cfg(unix)]
        let mut unsynced = (self.0.unsynced.lock()).unwrap_or_else(PoisonError::into_inner);
        #[cfg(unix)]
        if !self.has_keyspace(name)? {
            *unsynced = true;
        }
        self.with(|database| {
            let rows =
                (database.keyspace(name, || create_options(options))).map_err(named_error)?;
            // Fjall syncs the new folder but not its name, without which a restart skips its rows.
            #[cfg(unix)]
            if *unsynced && let Some(parent) = rows.path().parent() {
                std::fs::File::open(parent)?.sync_all()?;
                *unsynced = false;
            }
            let mut tables = lock(&self.0.tables);
            if tables.closed {
                return Err(Error::closed());
            }
            let gate = || Arc::new(Gate::new(&rows));
            Ok(FjallTable {
                id: rows.id(),
                name: (&**rows.name()).into(),
                rows: Arc::clone(tables.open.entry(rows.id()).or_insert_with(gate)),
                database: self.clone(),
            })
        })
    }

    fn has_keyspace(&self, name: &str) -> Result<bool> {
        self.with(|database| Ok(database.keyspace_exists(name)))
    }

    fn keyspace_names(&self) -> Result<Vec<String>> {
        let names = self.with(|database| Ok(database.list_keyspace_names()))?;
        Ok(names.iter().map(|name| String::from(&**name)).collect())
    }

    fn snapshot(&self) -> Result<FjallSnapshot> {
        Ok(self.state())
    }

    fn sequence(&self) -> Result<u64> {
        Ok(self.state().sequence)
    }

    fn raise_sequence(&self, least: u64) -> Result<()> {
        self.change_alone(|| {
            self.with(|database| {
                database.supervisor.seqno.fetch_max(least);
                database.supervisor.snapshot_tracker.set(least);
                Ok(())
            })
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

    /// The tables go first, so that none of them asks the threads of Fjall for more work or gives
    /// a new range, and the ranges before the folder is free.
    fn close(&self) -> Result<()> {
        let synced = self.persist(Durability::SyncAll);
        let mut tables = lock(&self.0.tables);
        tables.closed = true;
        let open = std::mem::take(&mut tables.open);
        drop(tables);
        open.values().for_each(|rows| rows.close());
        self.0.ranges.close();
        // Its last handle waits for the threads of Fjall to end.
        self.0.database.close();
        #[cfg(test)]
        pause("unlocked");
        self.0.written.clear();
        self.0.memtables.stop();
        synced
    }

    fn strengths(&self) -> Strengths {
        Strengths {
            cheap_syncs: false,
            deletes_in_place: false,
        }
    }

    fn disk_bytes(&self) -> Result<u64> {
        self.with(|database| database.disk_space().map_err(named_error))
    }

    fn journal_bytes(&self) -> Result<u64> {
        self.with(|database| database.journal_disk_space().map_err(named_error))
    }

    fn journal_files(&self) -> usize {
        self.with(|database| Ok(database.journal_count()))
            .unwrap_or(0)
    }

    fn buffer_bytes(&self) -> u64 {
        self.with(|database| Ok(database.write_buffer_size()))
            .unwrap_or(0)
    }

    /// Checkpoints every keyspace without unflushed rows, since any of them may hold old
    /// journals. Fjall flushes the others itself once journals grow.
    fn trim_journal(&self) -> Result<()> {
        for name in self.keyspace_names()? {
            let table = self.open_keyspace(&name, &KeyspaceOptions::default())?;
            let is_empty = table.rows.with(|rows| {
                let sealed = rows.sealed_memtable_count();
                Ok(rows.tree.active_memtable().is_empty() && sealed == 0)
            });
            if is_empty? {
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

    /// Without transactions the rows have to appear in the order they were written.
    fn arrange(&self, writes: &mut Writes<FjallTable>) {
        if self.0.transactions {
            writes.sort();
        }
    }

    fn has_room(&self, writes: &Writes<FjallTable>) -> bool {
        let full = |table: &FjallTable| table.has_room().is_ok_and(|has_room| !has_room);
        !writes.tables.iter().any(full)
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
            let key = |row: &Write| (writes.tables[row.table].id(), row.key.clone());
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
            self.renew_pin()?;
        }
        let rows = commits.iter().map(|writes| writes.rows.len()).sum();
        let count = commits.len() as u64;
        let batch = |database: &Database| OwnedWriteBatch::with_capacity(database.clone(), rows);
        let batch = self.with(|database| Ok(batch(database)))?;
        let mut batch = batch.durability(Some(persist_mode(durability)));
        for writes in &mut *commits {
            for row in &mut writes.rows {
                let table = &writes.tables[row.table].rows;
                // Later readers and open transactions are told of the rows afterwards.
                let (key, value) = match self.0.transactions {
                    true => (row.key.clone(), row.value.clone()),
                    false => (std::mem::take(&mut row.key), row.value.take()),
                };
                table.with(|table| {
                    match value {
                        Some(value) => batch.insert(table, key, value),
                        None => batch.remove(table, key),
                    }
                    Ok(())
                })?;
            }
        }
        self.change(|least| {
            // The database counts all as one commit, and each raises the sequence.
            self.0.numbers[0].fetch_max(least + count - 1);
            batch.commit().map_err(named_error)?;
            if self.0.transactions {
                self.note_rows(commits, least + count);
            }
            Ok(least + count)
        })
    }
}

#[derive(Clone)]
pub(crate) struct FjallTable {
    id: KeyspaceId,
    name: Arc<str>,
    rows: Arc<Gate<fjall::Keyspace>>,
    database: Fjall,
}

impl FjallTable {
    #[cfg(test)]
    fn raw(&self) -> fjall::Keyspace {
        self.rows.with(|rows| Ok(rows.clone())).unwrap()
    }

    fn has_room(&self) -> Result<bool> {
        self.rows.with(|rows| {
            let sealed = rows.sealed_memtable_count();
            Ok(sealed < SEALED_MEMTABLES && rows.tree.l0_run_count() < FIRST_RUNS)
        })
    }

    /// Fjall leaves a full first level alone while a lower level is further above its size, also if
    /// it can merge nothing there. Here no level below the next one counts, and that one less with
    /// each second. Does nothing while Fjall works on the two.
    fn merge_first_level(&self, seconds: u64) -> Result<()> {
        let strategy = Leveled::default()
            .with_l0_threshold(1)
            .with_table_target_size(seconds.clamp(1, 16) * (256 << 20))
            .with_level_ratio_policy(vec![1e6]);
        let oldest = |database: &Database| {
            let tracker = &database.supervisor.snapshot_tracker;
            Ok(tracker.get_seqno_safe_to_gc())
        };
        let oldest = self.database.with(oldest)?;
        self.rows.with(|rows| {
            if rows.tree.l0_run_count() < FIRST_RUNS {
                return Ok(());
            }
            let merged = rows.tree.compact(Arc::new(strategy), oldest);
            merged.map_err(|error| tree_error(error).unapplied())
        })
    }

    /// The row in the state `sequence`, if it was written lately and not again since.
    #[inline]
    fn find(&self, key: &[u8], sequence: u64) -> Option<Option<ByteView>> {
        self.database.0.written.find(self.id, key, sequence)
    }

    /// Hands the rows in memory over to the threads of Fjall.
    fn rotate(&self) -> Result<()> {
        let rotate = |rows: &fjall::Keyspace| rows.rotate_memtable().map(drop);
        self.rows.with(|rows| rotate(rows).map_err(named_error))?;
        self.database.hold_memtables();
        Ok(())
    }

    fn rows_at(&self, sequence: u64, pin: Arc<fjall::Snapshot>, bounds: KeyBounds<'_>) -> Rows {
        let open = |rows: &fjall::Keyspace| {
            let rows = rows.tree.range::<&[u8], _>(bounds, sequence, None);
            Ok(self.database.0.ranges.enter(rows))
        };
        match self.rows.with(open) {
            Ok((part, rows)) => Rows::fjall(FjallRows {
                rows,
                part,
                closed: false,
                _pin: pin,
                database: self.database.clone(),
            }),
            Err(error) => Rows::failed(error),
        }
    }
}

impl Table for FjallTable {
    fn id(&self) -> KeyspaceId {
        self.id
    }

    fn name(&self) -> &str {
        &self.name
    }

    #[inline]
    fn get(&self, key: &[u8]) -> Result<Option<ByteView>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        if let Some(value) = self.find(key, u64::MAX) {
            return Ok(value);
        }
        let value = self.rows.with(|rows| rows.get(key).map_err(named_error))?;
        Ok(value.map(Into::into))
    }

    #[inline]
    fn contains_key(&self, key: &[u8]) -> Result<bool> {
        let found = |rows: &fjall::Keyspace| rows.contains_key(key).map_err(named_error);
        Ok(key.len() <= KEY_BYTES && self.rows.with(found)?)
    }

    #[inline]
    fn size_of(&self, key: &[u8]) -> Result<Option<u32>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        self.rows
            .with(|rows| rows.size_of(key).map_err(named_error))
    }

    fn range(&self, bounds: KeyBounds<'_>) -> Rows {
        self.rows_at(u64::MAX, self.database.state().pin, bounds)
    }

    /// Fjall drops the tables on disk at once, so earlier commits are synced before. It keeps
    /// every journal after a clear until the keyspace flushes again, also over restarts.
    fn clear(&self) -> Result<()> {
        // In turn with the commits, since one that runs meanwhile shows the state before it to
        // new snapshots.
        self.database.change_alone(|| {
            self.database.persist(Durability::SyncAll)?;
            self.database.0.written.clear();
            self.rows.with(|rows| {
                rows.clear().map_err(named_error)?;
                // The rows are gone, so nothing that fails from here on may say otherwise. The next
                // write reports a database that has failed meanwhile.
                let _ = rows.remove(CHECKPOINT);
                Ok(())
            })
        })?;
        let _ = self.rotate();
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        let lead = self.database.0.log.lead();
        self.database.renew_pin()?;
        drop(lead);
        self.rotate()?;
        while self.rows.with(|rows| Ok(rows.sealed_memtable_count()))? > 0 {
            // Fails once a background flush failed, after which the count never falls.
            self.database.sync(Durability::Buffer)?;
            std::thread::sleep(FLUSH_POLL);
        }
        Ok(())
    }

    fn compact(&self) -> Result<()> {
        self.flush()?;
        (self.rows).with(|rows| rows.major_compact().map_err(named_error))
    }

    /// Flushes a write newer than every journal that holds the keyspace. A compaction can drop
    /// its newest rows, and Fjall keeps those journals until a table is that new again.
    fn release_journal(&self) -> Result<()> {
        let table = std::slice::from_ref(self);
        self.database.make_room(table)?;
        // No commit runs meanwhile, so the row that is read is still the latest.
        let written = self.database.change_alone(|| {
            self.database.make_room(table)?;
            self.rows.with(|rows| {
                match rows.get(CHECKPOINT).map_err(named_error)? {
                    Some(value) => rows.insert(CHECKPOINT, value),
                    None => rows.remove(CHECKPOINT),
                }
                .map_err(named_error)
            })
        });
        written?;
        self.rotate()
    }

    fn disk_bytes(&self) -> u64 {
        self.rows.with(|rows| Ok(rows.disk_space())).unwrap_or(0)
    }

    fn table_count(&self) -> usize {
        self.rows.with(|rows| Ok(rows.table_count())).unwrap_or(0)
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
        if let Some(value) = keyspace.find(key, self.sequence) {
            return Ok(value);
        }
        let read = |rows: &fjall::Keyspace| rows.tree.get(key, self.sequence).map_err(tree_error);
        Ok(keyspace.rows.with(read)?.map(Into::into))
    }

    #[inline]
    fn contains_key(&self, keyspace: &FjallTable, key: &[u8]) -> Result<bool> {
        if let Some(value) = keyspace.find(key, self.sequence) {
            return Ok(value.is_some());
        }
        let found = |rows: &fjall::Keyspace| {
            (rows.tree.contains_key(key, self.sequence)).map_err(tree_error)
        };
        Ok(key.len() <= KEY_BYTES && keyspace.rows.with(found)?)
    }

    #[inline]
    fn size_of(&self, keyspace: &FjallTable, key: &[u8]) -> Result<Option<u32>> {
        if key.len() > KEY_BYTES {
            return Ok(None);
        }
        if let Some(value) = keyspace.find(key, self.sequence) {
            return Ok(value.map(|value| value_size(&value)));
        }
        let size =
            |rows: &fjall::Keyspace| (rows.tree.size_of(key, self.sequence)).map_err(tree_error);
        keyspace.rows.with(size)
    }

    fn range(&self, keyspace: &FjallTable, bounds: KeyBounds<'_>) -> Rows {
        keyspace.rows_at(self.sequence, Arc::clone(&self.pin), bounds)
    }
}

/// The open ranges, so that a close can end them. Fjall removes a file once its last reader ends,
/// also after the database was opened anew and uses that name again.
#[derive(Default)]
struct Ranges([Part; 32]);

/// Threads that use different parts share no cache line.
#[derive(Default)]
#[repr(align(128))]
struct Part(Mutex<HashMap<usize, Weak<OpenRange>>>);

type OpenRange = Mutex<Option<RangeRows>>;
type RangeRows = Box<dyn DoubleEndedIterator<Item = lsm_tree::IterGuardImpl> + Send>;

impl Ranges {
    /// Notes a range and returns it with its part.
    fn enter(&self, rows: RangeRows) -> (usize, Arc<OpenRange>) {
        let rows = Arc::new(Mutex::new(Some(rows)));
        let part = thread_number() % self.0.len();
        let place = Arc::as_ptr(&rows).addr();
        lock(&self.0[part].0).insert(place, Arc::downgrade(&rows));
        (part, rows)
    }

    fn leave(&self, part: usize, rows: &Arc<OpenRange>) {
        lock(&self.0[part].0).remove(&Arc::as_ptr(rows).addr());
    }

    fn close(&self) {
        for Part(open) in &self.0 {
            let open = std::mem::take(&mut *lock(open));
            for rows in open.values().filter_map(Weak::upgrade) {
                drop(lock(&rows).take());
            }
        }
    }
}

/// A range that keeps its rows from being merged away, and its database open.
pub(crate) struct FjallRows {
    /// Gone after a close.
    rows: Arc<OpenRange>,
    part: usize,
    /// Whether the caller knows of the close.
    closed: bool,
    _pin: Arc<fjall::Snapshot>,
    database: Fjall,
}

impl Drop for FjallRows {
    fn drop(&mut self) {
        // A close has to find the range until its files are let go.
        drop(lock(&self.rows).take());
        self.database.0.ranges.leave(self.part, &self.rows);
    }
}

impl FjallRows {
    #[inline]
    pub(crate) fn take(&mut self, reverse: bool) -> Option<Result<(ByteView, ByteView)>> {
        let mut rows = lock(&self.rows);
        let Some(rows) = &mut *rows else {
            let told = std::mem::replace(&mut self.closed, true);
            return (!told).then(|| Err(Error::closed()));
        };
        let row = match reverse {
            true => rows.next_back(),
            false => rows.next(),
        };
        row.map(|row| {
            let (key, value) = row.into_inner().map_err(tree_error)?;
            Ok((key.into(), value.into()))
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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
        let [least, largest] = TABLE_BYTES;
        let strategy = Leveled::default()
            .with_l0_threshold(shape.first_tables.clamp(1, FIRST_TABLES))
            .with_table_target_size(shape.table_bytes.clamp(least, largest))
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
    use std::sync::{Arc, Weak, mpsc};
    use std::time::Duration;

    use crate::buffered::Applier;
    use crate::changes::{Write, key_hash};
    use crate::engine::{AnyKeyspace, Engine, Writer};
    use crate::fjall::{
        CompressionPolicy, FLUSH_POLL, Fjall, FjallRows, FjallTable, KeyspaceCreateOptions,
        Leveled, PINNED_BYTES, Part, lock,
    };
    use crate::gate::PAUSE;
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

    /// The first pin of a new database keeps the versions that a later snapshot needs.
    #[test]
    fn first_pin_counts() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        table.insert("key", "old").unwrap();
        let snapshot = database.snapshot();
        table.flush().unwrap();
        while database.sequence().unwrap() < 8 {
            table.insert("key", "new").unwrap();
        }
        table.flush().unwrap();
        let stored = snapshot.get(&table, "key").unwrap();
        assert_eq!(stored, Some("old".into()));
    }

    /// The pin follows the commits, also without upkeep, and not beyond a running one.
    #[test]
    fn pin_moves_on() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let fjall: &Fjall = &adapter(&database, &table).database;
        let first = fjall.state().pin;
        table.insert("key", vec![7; PINNED_BYTES as usize]).unwrap();
        assert!(Arc::ptr_eq(&first, &fjall.state().pin));
        table.insert("key", "row").unwrap();
        let second = fjall.state().pin;
        assert!(second.seqno() > first.seqno());
        for _ in 0..100 {
            table.insert("key", "row").unwrap();
        }
        let third = fjall.state().pin;
        assert!(third.seqno() > second.seqno());
        table.flush().unwrap();
        assert!(fjall.state().pin.seqno() > third.seqno());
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
        let _lead = fjall.0.log.lead();
        let least = fjall.change(|least| {
            end_flush(fjall);
            let snapshot = database.snapshot();
            assert_eq!(snapshot.sequence(), before);
            assert_eq!(fjall.sequence()?, before);
            let rows = &adapter(&database, &table).raw();
            rows.insert("key", "new").unwrap();
            let mut row = Write {
                table: 0,
                key: "key".into(),
                value: Some("new".into()),
                hash: key_hash(rows.id(), b"key"),
            };
            fjall.0.written.note(rows.id(), &mut row, least + 1);
            end_flush(fjall);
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

    /// Stands for a flush that ends now, which takes a number and publishes it.
    fn end_flush(fjall: &Fjall) {
        let supervisor = &fjall.raw().supervisor;
        (supervisor.snapshot_tracker).set(supervisor.seqno.next() + 1);
    }

    /// Upkeep takes a number just before a commit does, and a transaction that picks its state
    /// meanwhile is held up until the commit is done. It has missed the commit and conflicts.
    #[test]
    fn paused_start_conflicts() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        table.insert("key", "old").unwrap();
        let fjall = adapter(&database, &table).database.clone();
        let (runs_tx, runs) = mpsc::channel();
        let (go_tx, go) = mpsc::channel();
        let written = table.clone();
        let commit = std::thread::spawn(move || {
            let hook = move || {
                end_flush(&fjall);
                runs_tx.send(()).unwrap();
                go.recv().unwrap();
            };
            PAUSE.set(Some(("least", Box::new(hook))));
            written.insert("key", "new").unwrap();
        });
        runs.recv().unwrap();
        let hook = move || {
            go_tx.send(()).unwrap();
            // Long enough for the commit, if it does not have to wait for this thread.
            std::thread::sleep(Duration::from_millis(200));
        };
        PAUSE.set(Some(("visible", Box::new(hook))));
        let mut transaction = database.transaction().unwrap();
        let stored = transaction.get(&table, "key").unwrap();
        assert_eq!(stored, Some("old".into()));
        transaction.insert(&table, "key", "stale");
        commit.join().unwrap();
        assert!(transaction.commit().unwrap_err().is_conflict());
        assert_eq!(table.get("key").unwrap(), Some("new".into()));
    }

    /// Nobody reads the number of a flush that ends while a commit begins and then a lower one.
    #[test]
    fn sequence_stays_up() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let fjall = &adapter(&database, &table).database;
        let (seen_tx, seen) = mpsc::channel();
        let reader = fjall.clone();
        let hook = move || {
            end_flush(&reader);
            std::thread::spawn(move || seen_tx.send(reader.sequence().unwrap()));
            std::thread::sleep(Duration::from_millis(200));
        };
        PAUSE.set(Some(("before", Box::new(hook))));
        let _lead = fjall.0.log.lead();
        let checked = fjall.change(|_| {
            let seen = seen.recv().unwrap();
            assert!(seen <= fjall.sequence()?);
            Ok(())
        });
        checked.unwrap();
    }

    /// The files of a range are let go before another database can open the folder.
    #[test]
    fn close_ends_ranges() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        table.insert("key", "row").unwrap();
        let _range = table.iter();
        let ranges = &adapter(&database, &table).database.0.ranges;
        let find = |Part(open): &Part| lock(open).values().find_map(Weak::upgrade);
        let range = ranges.0.iter().find_map(find).unwrap();
        let (seen_tx, seen) = mpsc::channel();
        let path = folder.path().to_owned();
        let hook = move || {
            drop(open(&path));
            seen_tx.send(lock(&range).is_none()).unwrap();
        };
        PAUSE.set(Some(("unlocked", Box::new(hook))));
        database.close().unwrap();
        assert!(seen.try_recv().unwrap(), "the range was open");
    }

    /// A close finds a range until its files are let go.
    #[test]
    fn dropped_range_found() {
        struct Watched(Fjall, mpsc::Sender<usize>);
        impl Iterator for Watched {
            type Item = lsm_tree::IterGuardImpl;
            fn next(&mut self) -> Option<Self::Item> {
                None
            }
        }
        impl DoubleEndedIterator for Watched {
            fn next_back(&mut self) -> Option<Self::Item> {
                None
            }
        }
        impl Drop for Watched {
            fn drop(&mut self) {
                let open = |Part(open): &Part| lock(open).len();
                let open = self.0.0.ranges.0.iter().map(open).sum();
                self.1.send(open).unwrap();
            }
        }
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let fjall = adapter(&database, &table).database.clone();
        let (seen_tx, seen) = mpsc::channel();
        let watched = Watched(fjall.clone(), seen_tx);
        let (part, rows) = fjall.0.ranges.enter(Box::new(watched));
        drop(FjallRows {
            rows,
            part,
            closed: false,
            _pin: fjall.state().pin,
            database: fjall.clone(),
        });
        assert_eq!(seen.try_recv().unwrap(), 1);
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

    /// Large commits become large tables that Fjall merges no more in a keyspace with small ones,
    /// which may be an old one. Commits go on all the same.
    #[test]
    fn large_tables_merge() {
        use fjall::AbstractTree;

        let folder = tempfile::tempdir().unwrap();
        let (database, rows) = open(folder.path());
        let options = || {
            let small = Leveled::default().with_table_target_size(1 << 20);
            let small = small
                .with_l0_threshold(1)
                .with_level_ratio_policy(vec![2.0]);
            KeyspaceCreateOptions::default()
                .data_block_compression_policy(CompressionPolicy::disabled())
                .compaction_strategy(Arc::new(small))
        };
        let fjall = adapter(&database, &rows).database.raw();
        fjall.keyspace("large", options).unwrap();
        let table = (database.keyspace("large", KeyspaceOptions::default())).unwrap();
        let (ended_tx, ended) = mpsc::channel();
        std::thread::spawn(move || {
            let rows = &adapter(&database, &table).raw();
            for _ in 0..2 {
                let mut batch = database.batch();
                for number in 0..60 {
                    batch.insert(&table, [b'k', number], vec![7; 1 << 20]);
                }
                batch.commit().unwrap();
                table.flush().unwrap();
                // The next one shall find it in a lower level.
                while rows.tree.l0_run_count() > 0 {
                    std::thread::sleep(FLUSH_POLL);
                }
            }
            for _ in 0..60 {
                table.insert([b'k', 7], "row").unwrap();
                table.flush().unwrap();
            }
            ended_tx.send(()).unwrap();
        });
        (ended.recv_timeout(Duration::from_secs(60))).expect("a commit waits for ever");
    }

    /// Three flushes that hang leave a thread for the work of another keyspace.
    #[test]
    fn small_pool_grows() {
        use fjall::AbstractTree;

        let folder = tempfile::tempdir().unwrap();
        let options = OpenOptions::new().worker_threads(1);
        let database = Database::open(DatabaseKind::Fjall, folder.path(), options).unwrap();
        let table = |name| database.keyspace(name, KeyspaceOptions::default()).unwrap();
        let slow = ["one", "two", "three"].map(table);
        let trees = (slow.each_ref()).map(|table| adapter(&database, table).raw());
        let held = trees.each_ref().map(|rows| rows.tree.get_flush_lock());
        for (table, rows) in slow.iter().zip(&trees) {
            table.insert("key", "row").unwrap();
            rows.rotate_memtable().unwrap();
        }
        let free = table("free");
        free.insert("key", "row").unwrap();
        let (ended_tx, ended) = mpsc::channel();
        std::thread::spawn(move || ended_tx.send(free.flush()));
        let flushed = ended.recv_timeout(Duration::from_secs(20));
        drop(held);
        flushed.expect("a flush waits for the others").unwrap();
    }

    /// A keyspace whose name could not be synced is not handed out by the next attempt either.
    #[cfg(unix)]
    #[test]
    fn unsynced_keyspace_waits() {
        use std::os::unix::fs::PermissionsExt;

        let place = tempfile::tempdir().unwrap();
        let (database, _table) = open(place.path());
        let folder = place.path().join("keyspaces");
        let allow = |mode| {
            std::fs::set_permissions(&folder, PermissionsExt::from_mode(mode)).unwrap();
        };
        // New names are allowed, but not to open the folder for a sync.
        allow(0o300);
        let as_root = std::fs::read_dir(&folder).is_ok();
        let create = || database.keyspace("new", KeyspaceOptions::default());
        let tries = [create().map(drop), create().map(drop)];
        allow(0o700);
        assert!(as_root || tries.iter().all(Result::is_err), "{tries:?}");
        create().unwrap().insert("key", "row").unwrap();
    }

    /// A flush that failed in the background is known before a keyspace is created.
    #[cfg(unix)]
    #[test]
    fn failed_flush_noticed() {
        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let rows = adapter(&database, &table);
        table.insert("key", "row").unwrap();
        let files = folder.path().join("keyspaces");
        std::fs::remove_dir_all(&files).unwrap();
        rows.raw().rotate_memtable().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while rows.database.persist(Durability::Buffer).is_ok() {
            assert!(std::time::Instant::now() < deadline, "no flush failed");
            std::thread::sleep(FLUSH_POLL);
        }
        std::fs::create_dir(&files).unwrap();
        let refused = database.keyspace("new", KeyspaceOptions::default());
        assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Refused);
        assert!(!database.keyspace_exists("new").unwrap());
        assert!(database.is_refused());
        database
            .keyspace("rows", KeyspaceOptions::default())
            .unwrap();
    }

    /// Fjall's threads end once a flush has failed, and no writer may wait for them.
    #[cfg(unix)]
    #[test]
    fn failed_flush_frees() {
        use crate::ErrorKind;
        use fjall::AbstractTree;

        let folder = tempfile::tempdir().unwrap();
        let (database, table) = open(folder.path());
        let other = database.keyspace("other", KeyspaceOptions::default());
        let (other, rows) = (other.unwrap(), adapter(&database, &table));
        // As many memtables as Fjall allows, with no thread on its way to flush them.
        for number in 0..4_u32 {
            rows.raw().tree.insert(number.to_be_bytes(), "row", 1);
            rows.raw().tree.rotate_memtable().unwrap();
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
        rows.raw().tree.insert("last", "row", 1);
        rows.raw().rotate_memtable().unwrap();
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
