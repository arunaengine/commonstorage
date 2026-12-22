// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keeps rows in memory with one version per commit that an open snapshot may still read.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{self, Arc, Mutex, MutexGuard, PoisonError, RwLock};

use byteview::ByteView;

use crate::buffered::{BaseSnapshot, Buffered, CommitLog, CommitWrites, KeyspaceId, TableSource};
use crate::config::{Durability, KeyspaceOptions, Strengths};
use crate::engine::{Engine, KeyBounds, Reader, Table, Writer};
use crate::error::{Error, Result};
use crate::paged::{Page, PagedRows, PagedValue, Pair};
use crate::read::{Rows, value_size};

/// A database in memory. Its rows end with its last handle.
#[derive(Clone, Default)]
pub(crate) struct Memory(Arc<State>);

#[derive(Default)]
struct State {
    rows: RwLock<Tables>,
    log: Arc<CommitLog>,
    /// How many open snapshots read each sequence.
    snapshots: Mutex<BTreeMap<u64, usize>>,
}

#[derive(Default)]
struct Tables {
    names: BTreeMap<String, KeyspaceId>,
    tables: HashMap<KeyspaceId, BTreeMap<ByteView, Versions>>,
    last_id: KeyspaceId,
    sequence: u64,
    /// Rows with an older version that goes once no snapshot reads below the sequence.
    outdated: BTreeSet<(u64, KeyspaceId, ByteView)>,
}

/// Values of one key with the sequence that wrote them, oldest first.
type Versions = Vec<(u64, Option<ByteView>)>;

impl State {
    fn read(&self) -> sync::RwLockReadGuard<'_, Tables> {
        self.rows.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> sync::RwLockWriteGuard<'_, Tables> {
        self.rows.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn snapshots(&self) -> MutexGuard<'_, BTreeMap<u64, usize>> {
        (self.snapshots.lock()).unwrap_or_else(PoisonError::into_inner)
    }

    fn commit(&self, writes: &CommitWrites) -> Result<u64> {
        let mut rows = self.write();
        if let Some(id) = writes.keys().find(|id| !rows.tables.contains_key(id)) {
            return Err(Error::deleted(&id.to_string()));
        }
        let sequence = rows.sequence + 1;
        rows.sequence = sequence;
        for (id, writes) in writes {
            for (key, value) in writes.iter() {
                rows.put(*id, key, value.clone(), sequence);
            }
        }
        let oldest = self.snapshots().keys().next().copied();
        rows.prune(oldest.unwrap_or(sequence));
        Ok(sequence)
    }
}

impl Tables {
    fn put(&mut self, id: KeyspaceId, key: &ByteView, value: Option<ByteView>, sequence: u64) {
        let Some(table) = self.tables.get_mut(&id) else {
            return;
        };
        let versions = table.entry(key.clone()).or_default();
        if !versions.is_empty() || value.is_none() {
            self.outdated.insert((sequence, id, key.clone()));
        }
        versions.push((sequence, value));
    }

    /// Drops versions that no snapshot at `oldest` or later reads.
    fn prune(&mut self, oldest: u64) {
        while let Some((sequence, _, _)) = self.outdated.first()
            && *sequence <= oldest
        {
            let Some((sequence, id, key)) = self.outdated.pop_first() else {
                return;
            };
            let Some(table) = self.tables.get_mut(&id) else {
                continue;
            };
            let Some(versions) = table.get_mut(&key) else {
                continue;
            };
            versions.retain(|(written, _)| *written >= sequence);
            if matches!(versions.as_slice(), [(_, None)]) {
                table.remove(&key);
            }
        }
    }
}

fn visible(versions: &Versions, sequence: u64) -> Option<&ByteView> {
    let version = (versions.iter().rev()).find(|(written, _)| *written <= sequence);
    version.and_then(|(_, value)| value.as_ref())
}

impl Engine for Memory {
    type Keyspace = MemoryTable;
    type Snapshot = MemorySnapshot;
    type Transaction = Buffered<MemorySnapshot>;
    type Batch = MemoryBatch;

    fn open_keyspace(&self, name: &str, _options: &KeyspaceOptions) -> Result<MemoryTable> {
        let mut rows = self.0.write();
        let id = match rows.names.get(name) {
            Some(id) => *id,
            None => {
                rows.last_id += 1;
                let id = rows.last_id;
                rows.names.insert(name.to_owned(), id);
                rows.tables.insert(id, BTreeMap::new());
                id
            }
        };
        Ok(MemoryTable {
            database: self.clone(),
            name: name.into(),
            id,
        })
    }

    fn has_keyspace(&self, name: &str) -> Result<bool> {
        Ok(self.0.read().names.contains_key(name))
    }

    fn keyspace_names(&self) -> Result<Vec<String>> {
        Ok(self.0.read().names.keys().cloned().collect())
    }

    fn snapshot(&self) -> Result<MemorySnapshot> {
        // Registered while no commit can run, so none drops a version this snapshot reads.
        let rows = self.0.read();
        *self.0.snapshots().entry(rows.sequence).or_default() += 1;
        Ok(MemorySnapshot(Arc::new(OpenSnapshot {
            database: self.clone(),
            sequence: rows.sequence,
        })))
    }

    fn sequence(&self) -> Result<u64> {
        Ok(self.0.read().sequence)
    }

    fn raise_sequence(&self, least: u64) -> Result<()> {
        let mut rows = self.0.write();
        rows.sequence = rows.sequence.max(least);
        Ok(())
    }

    fn batch(&self) -> Result<MemoryBatch> {
        Ok(MemoryBatch {
            database: self.clone(),
            writes: HashMap::new(),
        })
    }

    fn transaction(&self) -> Result<Self::Transaction> {
        let open = || {
            self.snapshot()
                .map(|snapshot| (snapshot.clone(), snapshot.0.sequence))
        };
        let (snapshot, ticket) = self.0.log.begin(open)?;
        Ok(Buffered::new(snapshot, ticket))
    }

    fn sync(&self, _durability: Durability) -> Result<()> {
        Ok(())
    }

    fn strengths(&self) -> Strengths {
        Strengths {
            cheap_syncs: true,
            deletes_in_place: true,
        }
    }

    fn disk_bytes(&self) -> Result<u64> {
        Ok(0)
    }

    fn journal_bytes(&self) -> Result<u64> {
        Ok(0)
    }

    fn journal_files(&self) -> usize {
        0
    }

    fn buffer_bytes(&self) -> u64 {
        0
    }

    fn trim_journal(&self) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct MemoryTable {
    database: Memory,
    name: Arc<str>,
    id: KeyspaceId,
}

impl Table for MemoryTable {
    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self, key: &[u8]) -> Result<Option<ByteView>> {
        let rows = self.database.0.read();
        read_row(&rows, self.id, key, u64::MAX)
    }

    fn contains_key(&self, key: &[u8]) -> Result<bool> {
        self.get(key).map(|value| value.is_some())
    }

    fn size_of(&self, key: &[u8]) -> Result<Option<u32>> {
        Ok(self.get(key)?.map(|value| value_size(&value)))
    }

    fn range(&self, bounds: KeyBounds<'_>) -> Rows {
        match self.database.snapshot() {
            Ok(snapshot) => snapshot.range(self, bounds),
            Err(error) => Rows::failed(error),
        }
    }

    fn clear(&self) -> Result<()> {
        let mut rows = self.database.0.write();
        let sequence = rows.sequence + 1;
        rows.sequence = sequence;
        let Some(table) = rows.tables.get(&self.id) else {
            return Err(Error::deleted(&self.name));
        };
        let keys: Vec<ByteView> = table.keys().cloned().collect();
        for key in &keys {
            rows.put(self.id, key, None, sequence);
        }
        let oldest = self.database.0.snapshots().keys().next().copied();
        rows.prune(oldest.unwrap_or(sequence));
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        Ok(())
    }

    fn compact(&self) -> Result<()> {
        Ok(())
    }

    fn release_journal(&self) -> Result<()> {
        Ok(())
    }

    fn disk_bytes(&self) -> u64 {
        0
    }

    fn table_count(&self) -> usize {
        0
    }
}

fn read_row(rows: &Tables, id: KeyspaceId, key: &[u8], sequence: u64) -> Result<Option<ByteView>> {
    let Some(table) = rows.tables.get(&id) else {
        return Err(Error::deleted(&id.to_string()));
    };
    let versions = table.get(key);
    Ok(versions
        .and_then(|versions| visible(versions, sequence))
        .cloned())
}

#[derive(Clone)]
pub(crate) struct MemorySnapshot(Arc<OpenSnapshot>);

struct OpenSnapshot {
    database: Memory,
    sequence: u64,
}

impl Drop for OpenSnapshot {
    fn drop(&mut self) {
        let mut snapshots = self.database.0.snapshots();
        if let Some(count) = snapshots.get_mut(&self.sequence) {
            *count -= 1;
            if *count == 0 {
                snapshots.remove(&self.sequence);
            }
        }
    }
}

impl BaseSnapshot for MemorySnapshot {
    fn read(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<ByteView>> {
        read_row(&self.0.database.0.read(), keyspace, key, self.0.sequence)
    }

    fn page(
        &self,
        keyspace: KeyspaceId,
        bounds: KeyBounds<'_>,
        reverse: bool,
        limit: usize,
    ) -> Result<Page> {
        let rows = self.0.database.0.read();
        let Some(table) = rows.tables.get(&keyspace) else {
            return Err(Error::deleted(&keyspace.to_string()));
        };
        let shown = |(key, versions): (&ByteView, &Versions)| -> Option<Pair> {
            let value = visible(versions, self.0.sequence)?;
            Some((key.clone(), PagedValue::Read(value.clone())))
        };
        let range = table.range::<[u8], (Bound<&[u8]>, Bound<&[u8]>)>(bounds);
        let rows = match reverse {
            true => range.rev().filter_map(shown).take(limit).collect(),
            false => range.filter_map(shown).take(limit).collect(),
        };
        Ok(Page::of(rows, limit))
    }
}

impl Reader<MemoryTable> for MemorySnapshot {
    fn sequence(&self) -> u64 {
        self.0.sequence
    }

    fn get(&self, keyspace: &MemoryTable, key: &[u8]) -> Result<Option<ByteView>> {
        self.read(keyspace.id, key)
    }

    fn contains_key(&self, keyspace: &MemoryTable, key: &[u8]) -> Result<bool> {
        self.read(keyspace.id, key).map(|value| value.is_some())
    }

    fn size_of(&self, keyspace: &MemoryTable, key: &[u8]) -> Result<Option<u32>> {
        let value = self.read(keyspace.id, key)?;
        Ok(value.map(|value| value_size(&value)))
    }

    fn range(&self, keyspace: &MemoryTable, bounds: KeyBounds<'_>) -> Rows {
        let source = TableSource {
            snapshot: self.clone(),
            keyspace: keyspace.id,
        };
        Rows::paged(PagedRows::new(source, bounds))
    }
}

impl Reader<MemoryTable> for Buffered<MemorySnapshot> {
    fn sequence(&self) -> u64 {
        Buffered::sequence(self)
    }

    fn get(&self, keyspace: &MemoryTable, key: &[u8]) -> Result<Option<ByteView>> {
        self.read(keyspace.id, key)
    }

    fn contains_key(&self, keyspace: &MemoryTable, key: &[u8]) -> Result<bool> {
        self.size(keyspace.id, key).map(|size| size.is_some())
    }

    fn size_of(&self, keyspace: &MemoryTable, key: &[u8]) -> Result<Option<u32>> {
        self.size(keyspace.id, key)
    }

    fn range(&self, keyspace: &MemoryTable, bounds: KeyBounds<'_>) -> Rows {
        Rows::paged(PagedRows::new(self.source(keyspace.id, bounds), bounds))
    }
}

impl Writer<MemoryTable> for Buffered<MemorySnapshot> {
    fn insert(&mut self, keyspace: &MemoryTable, key: ByteView, value: ByteView) {
        self.write(keyspace.id, key, Some(value));
    }

    fn remove(&mut self, keyspace: &MemoryTable, key: ByteView) {
        self.write(keyspace.id, key, None);
    }

    fn commit(self, _durability: Durability) -> Result<()> {
        let database = self.database();
        self.commit_with(|writes| database.0.commit(writes))
    }
}

pub(crate) struct MemoryBatch {
    database: Memory,
    writes: CommitWrites,
}

impl MemoryBatch {
    fn write(&mut self, keyspace: &MemoryTable, key: ByteView, value: Option<ByteView>) {
        Arc::make_mut(self.writes.entry(keyspace.id).or_default()).insert(key, value);
    }
}

impl Writer<MemoryTable> for MemoryBatch {
    fn insert(&mut self, keyspace: &MemoryTable, key: ByteView, value: ByteView) {
        self.write(keyspace, key, Some(value));
    }

    fn remove(&mut self, keyspace: &MemoryTable, key: ByteView) {
        self.write(keyspace, key, None);
    }

    fn commit(self, _durability: Durability) -> Result<()> {
        let database = self.database;
        (database.0.log).commit(None, self.writes, |writes| database.0.commit(writes))
    }
}

impl Buffered<MemorySnapshot> {
    fn database(&self) -> Memory {
        self.snapshot().0.database.clone()
    }
}
