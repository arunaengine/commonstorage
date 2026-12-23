// SPDX-License-Identifier: MIT OR Apache-2.0
//! The rows of the last commits in memory. A new state costs a connection its cache, so a reader
//! stays in an older one and finds here what was written after it.

use std::cmp::Ordering as Order;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock, RwLockReadGuard};

use byteview::ByteView;
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::buffered::{KeyspaceId, Writes};
use crate::engine::KeyBounds;
use crate::paged::{Page, PagedValue};
use crate::sqlite::numbers::Numbers;
use crate::sqlite::table::SqliteTable;

/// What a row takes in memory apart from its key and value.
const ROW_BYTES: usize = 100;
/// The part of a layer that one commit may take. A longer one would pay more for it than the
/// readers of a few such commits save.
const COMMIT_PART: usize = 16;
/// Rows that are added at once. Readers wait meanwhile.
const ADDED_ROWS: usize = 64;
/// Words of the filter of a layer. With the rows of a full one it is wrong about few keys.
const FILTER_WORDS: usize = 1 << 13;
/// Removed rows that a page may pass even if it finds fewer. A later state does not hold them.
const PASSED_ROWS: usize = 16;

/// The layer that takes the next commits.
pub(crate) struct Recent {
    layer: RwLock<Arc<Layer>>,
    /// Bytes at which a layer ends.
    limit: usize,
    /// Whether every commit begins a layer, so that new readers show the last one from the file.
    paused: AtomicBool,
}

/// The rows of successive commits.
pub(crate) struct Layer {
    /// This state and all later ones up to the last commit of the layer can be completed.
    start: u64,
    /// The last commit whose rows are here, as long as no other has ended the layer.
    end: AtomicU64,
    bytes: AtomicUsize,
    /// Whether scans pass many removed rows, so that no new reader shall use it.
    worn: AtomicBool,
    /// Two bits for each key, so that most keys that are not here are known without a search.
    filter: OnceLock<Box<[AtomicU64]>>,
    rows: RwLock<Tables>,
}

type Tables = HashMap<KeyspaceId, BTreeMap<ByteView, Versions>>;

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
    layer: Arc<Layer>,
    pub(crate) sequence: u64,
}

impl Recent {
    pub(crate) fn new(last: u64, limit: usize) -> Self {
        Self {
            layer: RwLock::new(Arc::new(Layer::new(last))),
            limit,
            paused: AtomicBool::new(false),
        }
    }

    fn layer(&self) -> Arc<Layer> {
        let layer = self.layer.read().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&layer)
    }

    pub(crate) fn view(&self, numbers: &Numbers) -> View {
        loop {
            let layer = self.layer();
            let sequence = numbers.last();
            // Otherwise a commit that is not in this layer has become visible meanwhile.
            if sequence <= layer.end.load(Ordering::Acquire) {
                return View { layer, sequence };
            }
        }
    }

    /// Takes the rows of the commit `sequence` before it becomes visible. `last` is the one
    /// before it. In a `crowd` of snapshots new readers do not leave older states, since each
    /// would need a connection of its own.
    pub(crate) fn add(
        &self,
        (last, sequence): (u64, u64),
        commits: &[Writes<SqliteTable>],
        crowd: impl FnOnce() -> bool,
    ) {
        let size = |writes: &Writes<_>| writes.bytes + writes.rows.len() * ROW_BYTES;
        let bytes: usize = commits.iter().map(size).sum();
        let layer = self.layer();
        let filled = layer.bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        let full = filled > self.limit || bytes > self.limit / COMMIT_PART;
        let paused = self.paused.load(Ordering::Relaxed) && !crowd();
        if full || paused || layer.worn.load(Ordering::Relaxed) {
            return self.part(last, sequence);
        }
        for writes in commits {
            layer.add(sequence, writes);
        }
    }

    /// Ends the layer with the commit `last`, before the commit `next` can become visible. It
    /// has to be read from the file, since its rows are missing here or it may fail.
    pub(crate) fn part(&self, last: u64, next: u64) {
        let mut layer = self.layer.write().unwrap_or_else(PoisonError::into_inner);
        layer.end.store(last, Ordering::Release);
        *layer = Arc::new(Layer::new(next));
    }

    /// Lets new readers do without older states, or not.
    pub(crate) fn pause(&self, paused: bool) {
        self.paused.store(paused, Ordering::Relaxed);
    }
}

impl View {
    /// Whether a connection in the state `base` can show this one with the rows of the layer.
    pub(crate) fn completes(&self, base: u64) -> bool {
        let layer = &self.layer;
        base == self.sequence || (base >= layer.start && !layer.worn.load(Ordering::Relaxed))
    }

    /// What was made of a row after the state `base`, or `None` if it is as it was there.
    pub(crate) fn find(&self, base: u64, id: KeyspaceId, key: &[u8]) -> Option<Option<ByteView>> {
        if base == self.sequence || !self.layer.may_hold(id, key) {
            return None;
        }
        let tables = self.layer.read();
        tables.get(&id)?.get(key)?.at(self.sequence).cloned()
    }

    /// Lays the rows of the layer over a page of the state `base`.
    pub(crate) fn complete(
        &self,
        base: u64,
        id: KeyspaceId,
        page: Page,
        (bounds, reverse, limit): (KeyBounds<'_>, bool, usize),
    ) -> Page {
        if base == self.sequence {
            return page;
        }
        let tables = self.layer.read();
        let Some(rows) = tables.get(&id) else {
            return page;
        };
        // The page tells nothing about the keys behind its last one.
        let last = page.next.as_ref().map(|key| Bound::Included(&**key));
        let window = match reverse {
            true => (last.unwrap_or(bounds.0), bounds.1),
            false => (bounds.0, last.unwrap_or(bounds.1)),
        };
        let mut newer = (rows.range::<[u8], KeyBounds<'_>>(window))
            .filter_map(|(key, versions)| Some((key, versions.at(self.sequence)?)));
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
        if passed > PASSED_ROWS.max(merged.len()) {
            self.layer.worn.store(true, Ordering::Relaxed);
        }
        // A page that is full before its end goes on behind its last row.
        let next = match older.peek().is_some() || newer.peek().is_some() {
            true => merged.last().map(|(key, _)| key.clone()),
            false => page.next,
        };
        Page { rows: merged, next }
    }
}

impl Layer {
    fn new(start: u64) -> Self {
        Self {
            start,
            end: AtomicU64::new(u64::MAX),
            bytes: AtomicUsize::new(0),
            worn: AtomicBool::new(false),
            filter: OnceLock::new(),
            rows: RwLock::default(),
        }
    }

    fn may_hold(&self, id: KeyspaceId, key: &[u8]) -> bool {
        self.filter.get().is_some_and(|words| {
            let mut bits = filter_bits(id, key).into_iter();
            bits.all(|(word, bit)| words[word].load(Ordering::Relaxed) & bit != 0)
        })
    }

    fn read(&self) -> RwLockReadGuard<'_, Tables> {
        self.rows.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// No reader looks for this commit yet, so it does not matter that they find a part of it.
    fn add(&self, sequence: u64, writes: &Writes<SqliteTable>) {
        let words = || (0..FILTER_WORDS).map(|_| AtomicU64::new(0)).collect();
        let words = self.filter.get_or_init(words);
        for rows in (writes.rows).chunk_by(|one, next| one.table == next.table) {
            let id = writes.tables[rows[0].table].info.id;
            for rows in rows.chunks(ADDED_ROWS) {
                let mut tables = self.rows.write().unwrap_or_else(PoisonError::into_inner);
                let table = tables.entry(id).or_default();
                for row in rows {
                    for (word, bit) in filter_bits(id, &row.key) {
                        words[word].fetch_or(bit, Ordering::Relaxed);
                    }
                    let value = row.value.clone();
                    let version = Version { sequence, value };
                    match table.entry(row.key.clone()) {
                        Entry::Occupied(mut versions) => versions.get_mut().put(version),
                        Entry::Vacant(versions) => drop(versions.insert(Versions::new(version))),
                    }
                }
            }
        }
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
        let versions = std::iter::once(&self.last).chain(self.older.iter().rev());
        let shown = |version: &&Version| version.sequence <= sequence;
        versions.into_iter().find(shown).map(|found| &found.value)
    }
}

/// The words of a filter and their bits that stand for a key.
fn filter_bits(id: KeyspaceId, key: &[u8]) -> [(usize, u64); 2] {
    let hash = xxh3_64_with_seed(key, id);
    [hash, hash >> 32].map(|part| {
        let part = part as usize;
        (part / 64 % FILTER_WORDS, 1 << (part % 64))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use super::Recent;
    use crate::sqlite::numbers::{Number, Numbers};

    /// No view shows a commit that its layer does not know, however often layers end meanwhile.
    #[test]
    fn views_fit_layers() {
        let (recent, numbers) = (Recent::new(1, 0), Numbers::new(1));
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                scope.spawn(|| {
                    while !done.load(Ordering::Relaxed) {
                        let view = recent.view(&numbers);
                        let end = view.layer.end.load(Ordering::Acquire);
                        assert!(view.sequence <= end, "{} of {end}", view.sequence);
                    }
                });
            }
            for last in 1..200_000 {
                recent.part(last, last + 1);
                let (sequence, stored) = (last + 1, false);
                (numbers.show(Number { sequence, stored }, || Ok(()))).unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
    }
}
