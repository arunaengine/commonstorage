// SPDX-License-Identifier: MIT OR Apache-2.0
//! The rows of the last commits in memory. In the file they are blocks at first, and the tables get
//! them later. So a reader stays in an older state of the tables and finds here what is newer.

use std::cmp::Ordering as Order;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Instant;

use byteview::ByteView;
use rusqlite::Connection;

use crate::changes::{KeyspaceId, Writes, key_hash};
use crate::engine::KeyBounds;
use crate::error::Result;
use crate::holder::LastHolder;
use crate::paged::{Page, PagedValue};
use crate::sqlite::table::{SqliteTable, TableInfo};

/// What a row takes in memory apart from its key and value.
const ROW_BYTES: usize = 100;
/// Rows that are added at once. Readers wait meanwhile.
const ADDED_ROWS: usize = 64;
/// Rows that are moved before the next look at the time.
const TIMED_ROWS: usize = 32;
/// Words of the filter of a layer. With the rows of a full one it is wrong about few keys.
const FILTER_WORDS: usize = 1 << 16;
/// Removed rows that a page may pass. With more, the layer ends early, so that they leave memory
/// and the tables soon.
const PASSED_ROWS: usize = 1_000;

/// Layers that memory holds at most, apart from what the last one takes while the first is moved.
const LAYERS: usize = 4;

/// The layers and what they add up to with the tables.
pub(crate) struct Recent {
    /// The oldest first. The last one takes the next commits.
    layers: RwLock<Arc<[Arc<Layer>]>>,
    /// The number of the last visible commit.
    last: AtomicU64,
    /// The last commit up to which the tables have all rows.
    moved: AtomicU64,
    /// The last commit of which the tables may have rows.
    begun: AtomicU64,
    /// Bytes at which a layer ends.
    limit: usize,
    tables: RwLock<()>,
    /// Frees the layers, so that no commit or reader has to.
    dropped: LastHolder<Layer>,
}

/// The rows of successive commits.
pub(crate) struct Layer {
    /// The last commit before them.
    start: u64,
    bytes: AtomicUsize,
    /// Whether scans pass many removed rows.
    worn: AtomicBool,
    /// Two bits for each key, so that most keys that are not here are known without a search.
    filter: OnceLock<Box<[AtomicU64]>>,
    tables: RwLock<BTreeMap<KeyspaceId, LayerTable>>,
}

struct LayerTable {
    info: Arc<TableInfo>,
    rows: BTreeMap<ByteView, Versions>,
}

/// A row in a table, as the place up to which the rows of a layer have been moved.
pub(crate) type RowPlace = (KeyspaceId, ByteView);

/// How many rows of a layer are moved at once.
#[derive(Clone, Copy)]
pub(crate) struct Part {
    pub(crate) bytes: usize,
    /// When to stop earlier.
    pub(crate) until: Option<Instant>,
}

impl Part {
    pub(crate) const ALL: Self = Self {
        bytes: usize::MAX,
        until: None,
    };
}

/// What the commits of a layer have made of one row.
struct Versions {
    last: Version,
    /// The versions before, the oldest first.
    older: Vec<Version>,
}

struct Version {
    sequence: u64,
    /// The new value, or `None` for a removed row.
    value: Option<ByteView>,
}

/// The state after the last visible commit, as a new reader shows it.
#[derive(Clone)]
pub(crate) struct View {
    pub(crate) layers: Arc<[Arc<Layer>]>,
    pub(crate) sequence: u64,
}

/// What a connection finds in the file if it begins a state after this was read.
#[derive(Clone, Copy)]
pub(crate) struct Base {
    /// The tables have all rows up to this commit, and maybe some of later ones.
    pub(crate) moved: u64,
    /// The keyspaces up to this one are there.
    pub(crate) last: u64,
}

impl Recent {
    pub(crate) fn new(last: u64, limit: usize) -> Result<Self> {
        Ok(Self {
            layers: RwLock::new(Arc::new([Arc::new(Layer::new(last))])),
            last: AtomicU64::new(last),
            moved: AtomicU64::new(last),
            begun: AtomicU64::new(last),
            limit,
            tables: RwLock::default(),
            dropped: LastHolder::new()?,
        })
    }

    /// The number of the last visible commit.
    pub(crate) fn last(&self) -> u64 {
        self.last.load(Ordering::Acquire)
    }

    /// The last commit up to which the tables have all rows.
    pub(crate) fn moved(&self) -> u64 {
        self.moved.load(Ordering::Acquire)
    }

    /// The last commit of which the tables may have rows, for the caller with the turn to write.
    pub(crate) fn begun(&self) -> u64 {
        self.begun.load(Ordering::Acquire)
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// What the rows in memory take.
    pub(crate) fn bytes(&self) -> u64 {
        let layers = self.view().layers;
        let bytes = layers
            .iter()
            .map(|layer| layer.bytes.load(Ordering::Relaxed));
        bytes.sum::<usize>() as u64
    }

    pub(crate) fn base(&self) -> Base {
        let moved = self.moved();
        let last = self.last().max(moved);
        Base { moved, last }
    }

    /// Keeps out a change of the tables that no layer tells of, while a reader begins a state and
    /// looks at the layers.
    pub(crate) fn hold(&self) -> RwLockReadGuard<'_, ()> {
        self.tables.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Held from before such a change is visible until the layers have started again.
    pub(crate) fn change_tables(&self) -> RwLockWriteGuard<'_, ()> {
        self.tables.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn view(&self) -> View {
        loop {
            let sequence = self.last();
            let layers = self.layers.read().unwrap_or_else(PoisonError::into_inner);
            let layers = Arc::clone(&layers);
            // Otherwise the layers have started again meanwhile, behind a later commit.
            if layers.last().is_some_and(|layer| layer.start <= sequence) {
                return View { layers, sequence };
            }
        }
    }

    /// Takes the rows of a commit that is in the file and makes them visible.
    pub(crate) fn add(&self, sequence: u64, commits: &[Writes<SqliteTable>]) {
        if let Some(layer) = self.view().layers.last() {
            commits
                .iter()
                .for_each(|writes| layer.add(sequence, writes));
        }
        self.advance(sequence);
    }

    /// Whether the rows take as much memory as they should at most.
    pub(crate) fn is_full(&self) -> bool {
        self.bytes() > (LAYERS * self.limit) as u64
    }

    /// Makes a commit without rows visible.
    pub(crate) fn advance(&self, sequence: u64) {
        self.last.store(sequence, Ordering::Release);
    }

    /// Begins another layer when the last one is full, or when it has any rows and is the only one
    /// although `all` are to be moved.
    pub(crate) fn end_full(&self, all: bool) {
        let mut layers = self.change();
        let full = layers.last().is_some_and(|layer| {
            let bytes = layer.bytes.load(Ordering::Relaxed);
            let wanted = all && layers.len() == 1 && bytes > 0;
            bytes > self.limit || layer.worn.load(Ordering::Relaxed) || wanted
        });
        if full && layers.len() < LAYERS {
            let next = Arc::new(Layer::new(self.last()));
            *layers = layers.iter().cloned().chain([next]).collect();
        }
    }

    /// The layer whose rows are to be moved next. While the snapshot `oldest` is older than them,
    /// its connection could not go on to a later state, and so they stay unless memory is full.
    pub(crate) fn next_moved(&self, oldest: impl FnOnce() -> Option<u64>) -> Option<Arc<Layer>> {
        let layers = self.view().layers;
        let [first, next, ..] = &*layers else {
            return None;
        };
        if layers.len() < LAYERS && oldest().is_some_and(|oldest| oldest < next.start) {
            return None;
        }
        self.begun.store(next.start, Ordering::Release);
        Some(Arc::clone(first))
    }

    /// Drops the first layer, whose rows are all in the tables now.
    pub(crate) fn drop_moved(&self) {
        let mut layers = self.change();
        if let [first, rest @ ..] = &**layers
            && let [next, ..] = rest
        {
            self.dropped.keep(Arc::clone(first));
            // A reader that finds the layers without it has to begin its state after this.
            self.moved.store(next.start, Ordering::Release);
            *layers = rest.into();
        }
    }

    /// Begins anew with tables that have all rows of the commit `sequence` and those before.
    pub(crate) fn restart(&self, sequence: u64) {
        let mut layers = self.change();
        self.begun.store(sequence, Ordering::Release);
        self.moved.store(sequence, Ordering::Release);
        layers
            .iter()
            .cloned()
            .for_each(|layer| self.dropped.keep(layer));
        *layers = Arc::new([Arc::new(Layer::new(sequence))]);
        drop(layers);
        self.advance(sequence);
    }

    /// Frees all layers that nobody reads, and those that are read when that ends.
    pub(crate) fn close(&self) {
        self.dropped.stop();
    }

    fn change(&self) -> RwLockWriteGuard<'_, Arc<[Arc<Layer>]>> {
        self.layers.write().unwrap_or_else(PoisonError::into_inner)
    }
}

impl View {
    /// Whether the tables in this state and the layers have all rows together.
    pub(crate) fn completes(&self, base: Base) -> bool {
        (self.layers.first()).is_some_and(|layer| layer.start <= base.moved)
    }

    /// What the commits of the layers have made of a row, if one of them has written it.
    pub(crate) fn find(&self, id: KeyspaceId, key: &[u8]) -> Option<Option<ByteView>> {
        let bits = filter_bits(key_hash(id, key));
        let mut layers = self.layers.iter().rev();
        layers.find_map(|layer| {
            if !layer.may_hold(bits) {
                return None;
            }
            let tables = layer.read();
            tables.get(&id)?.rows.get(key)?.at(self.sequence).cloned()
        })
    }

    /// Lays the rows of the layers over a page of the tables.
    pub(crate) fn complete(
        &self,
        id: KeyspaceId,
        page: Page,
        part: (KeyBounds<'_>, bool, usize),
    ) -> Page {
        (self.layers.iter()).fold(page, |page, layer| {
            layer.complete(self.sequence, id, page, part)
        })
    }
}

impl Layer {
    pub(crate) fn new(start: u64) -> Self {
        Self {
            start,
            bytes: AtomicUsize::new(0),
            worn: AtomicBool::new(false),
            filter: OnceLock::new(),
            tables: RwLock::default(),
        }
    }

    fn may_hold(&self, bits: [(usize, u64); 2]) -> bool {
        self.filter.get().is_some_and(|words| {
            let mut bits = bits.into_iter();
            bits.all(|(word, bit)| words[word].load(Ordering::Relaxed) & bit != 0)
        })
    }

    fn read(&self) -> RwLockReadGuard<'_, BTreeMap<KeyspaceId, LayerTable>> {
        self.tables.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// No reader looks for this commit yet, so it does not matter that they find a part of it.
    fn add(&self, sequence: u64, writes: &Writes<SqliteTable>) {
        for rows in (writes.rows).chunk_by(|one, next| one.table == next.table) {
            let info = &writes.tables[rows[0].table].info;
            for rows in rows.chunks(ADDED_ROWS) {
                let rows = rows.iter();
                let rows = rows.map(|row| (row.hash, row.key.clone(), row.value.clone()));
                self.add_rows(sequence, info, rows);
            }
        }
    }

    /// Adds rows with the hashes of their keys.
    pub(crate) fn add_rows(
        &self,
        sequence: u64,
        info: &Arc<TableInfo>,
        rows: impl Iterator<Item = (u64, ByteView, Option<ByteView>)>,
    ) {
        let words = || (0..FILTER_WORDS).map(|_| AtomicU64::new(0)).collect();
        let words = self.filter.get_or_init(words);
        let mut tables = self.tables.write().unwrap_or_else(PoisonError::into_inner);
        let table = tables.entry(info.id).or_insert_with(|| LayerTable {
            info: Arc::clone(info),
            rows: BTreeMap::new(),
        });
        let mut bytes = 0;
        for (hash, key, value) in rows {
            for (word, bit) in filter_bits(hash) {
                words[word].fetch_or(bit, Ordering::Relaxed);
            }
            bytes += row_bytes(&key, &value);
            let version = Version { sequence, value };
            match table.rows.entry(key) {
                Entry::Occupied(mut versions) => versions.get_mut().put(version),
                Entry::Vacant(versions) => drop(versions.insert(Versions::new(version))),
            }
        }
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Writes the rows behind `place` into their tables until they make up the part. Returns the
    /// last of them, or `None` when no row is left.
    pub(crate) fn move_rows(
        &self,
        connection: &Connection,
        place: Option<&RowPlace>,
        part: Part,
    ) -> Result<Option<RowPlace>> {
        let tables = self.read();
        let (mut left, mut count) = (part.bytes, 0_usize);
        for (id, table) in tables.range(place.map_or(0, |(id, _)| *id)..) {
            let start = match place {
                Some((moved, key)) if moved == id => Bound::Excluded(&**key),
                _ => Bound::Unbounded,
            };
            let mut last = None;
            let rows = table.rows.range::<[u8], _>((start, Bound::Unbounded));
            let rows = rows.map(|(key, versions)| (key, &versions.last.value));
            let rows = rows.take_while(|(key, value)| {
                let wanted = left > 0;
                if wanted {
                    left = left.saturating_sub(row_bytes(key, value));
                    last = Some(*key);
                    count += 1;
                    let is_late = |until| Instant::now() >= until;
                    if count.is_multiple_of(TIMED_ROWS) && part.until.is_some_and(is_late) {
                        left = 0;
                    }
                }
                wanted
            });
            table.info.write(connection, rows)?;
            if left == 0
                && let Some(last) = last
            {
                return Ok(Some((*id, last.clone())));
            }
        }
        Ok(None)
    }

    fn complete(
        &self,
        sequence: u64,
        id: KeyspaceId,
        page: Page,
        (bounds, reverse, limit): (KeyBounds<'_>, bool, usize),
    ) -> Page {
        let tables = self.read();
        let Some(table) = tables.get(&id) else {
            return page;
        };
        // The page tells nothing about the keys behind its last one.
        let last = page.next.as_ref().map(|key| Bound::Included(&**key));
        let window = match reverse {
            true => (last.unwrap_or(bounds.0), bounds.1),
            false => (bounds.0, last.unwrap_or(bounds.1)),
        };
        let mut newer = (table.rows.range::<[u8], KeyBounds<'_>>(window))
            .filter_map(|(key, versions)| Some((key, versions.at(sequence)?)));
        let mut newer = std::iter::from_fn(|| match reverse {
            true => newer.next_back(),
            false => newer.next(),
        })
        .peekable();
        if newer.peek().is_none() {
            return page;
        }
        let mut older = page.rows.into_iter().peekable();
        let (mut merged, mut passed) = (Vec::with_capacity(limit), 0);
        while merged.len() < limit {
            let order = match (older.peek(), newer.peek()) {
                (None, None) => break,
                (Some(_), None) => Order::Less,
                (None, Some(_)) => Order::Greater,
                (Some((old, _)), Some((new, _))) if reverse => (*new).cmp(old),
                (Some((old, _)), Some((new, _))) => old.cmp(new),
            };
            let old = older.next_if(|_| order.is_le());
            match newer.next_if(|_| order.is_ge()) {
                Some((key, Some(value))) => {
                    merged.push((key.clone(), PagedValue::Read(value.clone())));
                }
                Some((_, None)) => passed += 1,
                None => merged.extend(old),
            }
        }
        if passed > PASSED_ROWS {
            self.worn.store(true, Ordering::Relaxed);
        }
        // A page that is full before its end goes on behind its last row.
        let next = match older.peek().is_some() || newer.peek().is_some() {
            true => merged.last().map(|(key, _)| key.clone()),
            false => page.next,
        };
        Page { rows: merged, next }
    }
}

impl Versions {
    fn new(last: Version) -> Self {
        let older = Vec::new();
        Self { last, older }
    }

    fn put(&mut self, version: Version) {
        // The last write of a commit to a key wins.
        let same = self.last.sequence == version.sequence;
        let before = std::mem::replace(&mut self.last, version);
        if !same {
            self.older.push(before);
        }
    }

    /// The value in the state `sequence`, if a commit of the layer has written it until then.
    fn at(&self, sequence: u64) -> Option<&Option<ByteView>> {
        if self.last.sequence <= sequence {
            return Some(&self.last.value);
        }
        let later = (self.older).partition_point(|version| version.sequence <= sequence);
        let shown = later.checked_sub(1)?;
        Some(&self.older[shown].value)
    }
}

/// What the rows of a commit take in a layer.
pub(crate) fn layer_bytes(writes: &Writes<SqliteTable>) -> usize {
    writes.bytes + writes.rows.len() * ROW_BYTES
}

/// What a row takes in memory.
fn row_bytes(key: &ByteView, value: &Option<ByteView>) -> usize {
    ROW_BYTES + key.len() + value.as_ref().map_or(0, |value| value.len())
}

/// The words of a filter and their bits that stand for the hash of a key.
fn filter_bits(hash: u64) -> [(usize, u64); 2] {
    [hash, hash >> 32].map(|part| {
        let part = part as usize;
        (part / 64 % FILTER_WORDS, 1 << (part % 64))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::Recent;

    /// Whatever ends and begins meanwhile, a state that begins after its base was read is completed
    /// by the layers that are seen after it, or the reader finds out.
    #[test]
    fn views_fit_layers() {
        let recent = Recent::new(1, 0).unwrap();
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    let mut fitting = 0;
                    while !done.load(Ordering::Relaxed) {
                        let base = recent.base();
                        let view = recent.view();
                        assert!(view.sequence >= base.moved);
                        let newest = view.layers.last().unwrap();
                        assert!(newest.start <= view.sequence);
                        fitting += u64::from(view.completes(base));
                    }
                    assert!(fitting > 0);
                });
            }
            for last in 2..100_000 {
                if let Some(layer) = recent.view().layers.last() {
                    layer.worn.store(true, Ordering::Relaxed);
                }
                recent.advance(last);
                match last % 7 {
                    0 => recent.restart(last + 1),
                    1 | 2 | 4 => recent.end_full(last % 2 == 0),
                    3 | 6 => recent.drop_moved(),
                    _ => {}
                }
            }
            done.store(true, Ordering::Relaxed);
        });
    }
}
