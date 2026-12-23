// SPDX-License-Identifier: MIT OR Apache-2.0
//! The rows that one commit writes, and how a transaction finds its own among them.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use byteview::ByteView;
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::engine::{KeyBounds, Table};

/// Number of a keyspace, never used again after the keyspace is deleted.
pub(crate) type KeyspaceId = u64;
/// New value per key, or `None` where the row is removed.
pub(crate) type TableWrites = BTreeMap<ByteView, Option<ByteView>>;
/// Something for each key, by its hash.
pub(crate) type HashedKeys<V> = HashMap<u64, V, BuildHasherDefault<KeyHash>>;

/// Keys that are compared as a whole when they are sorted.
const FEW_KEYS: usize = 8;

/// The writes of one commit, first in the order they were made.
pub(crate) struct Writes<T> {
    pub(crate) tables: Vec<T>,
    pub(crate) rows: Vec<Write>,
    pub(crate) bytes: usize,
}

pub(crate) struct Write {
    /// Place of the keyspace among the tables.
    pub(crate) table: usize,
    pub(crate) key: ByteView,
    pub(crate) value: Option<ByteView>,
    /// Hash of the key, which the thread of the caller has worked out.
    pub(crate) hash: u64,
}

/// Stands for a key where it does no harm that another one has the same.
#[inline]
pub(crate) fn key_hash(id: KeyspaceId, key: &[u8]) -> u64 {
    xxh3_64_with_seed(key, id)
}

/// Takes a number that is a hash already as it is.
#[derive(Default)]
pub(crate) struct KeyHash(u64);

impl Hasher for KeyHash {
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxh3_64_with_seed(bytes, self.0);
    }

    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

impl Write {
    fn size(&self) -> usize {
        self.key.len() + self.value.as_ref().map_or(0, |value| value.len())
    }
}

impl<T: Table> Writes<T> {
    pub(crate) fn new() -> Self {
        Self {
            tables: Vec::new(),
            rows: Vec::new(),
            bytes: 0,
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, keyspace: &T, key: ByteView, value: Option<ByteView>) {
        let row = self.row(keyspace, key, value);
        self.bytes += row.size();
        self.rows.push(row);
    }

    #[inline]
    fn row(&mut self, keyspace: &T, key: ByteView, value: Option<ByteView>) -> Write {
        Write {
            table: self.place(keyspace),
            hash: key_hash(keyspace.id(), &key),
            key,
            value,
        }
    }

    #[inline]
    fn place(&mut self, table: &T) -> usize {
        let known = |known: &T| known.id() == table.id();
        // Neighbours are mostly of one keyspace.
        if let Some(last) = self.rows.last()
            && known(&self.tables[last.table])
        {
            return last.table;
        }
        self.tables.iter().position(known).unwrap_or_else(|| {
            self.tables.push(table.clone());
            self.tables.len() - 1
        })
    }

    /// Brings the rows into the order of their tables and keys and keeps the last write to each.
    pub(crate) fn sort(&mut self) {
        let after = |pair: &[Write]| {
            let order = pair[0].table.cmp(&pair[1].table);
            order.then_with(|| pair[0].key.cmp(&pair[1].key)).is_lt()
        };
        if self.rows.windows(2).all(after) {
            return;
        }
        let order = self.order();
        let mut rows: Vec<_> = self.rows.drain(..).map(Some).collect();
        let mut sorted: Vec<Write> = Vec::with_capacity(rows.len());
        for place in order {
            let Some(row) = rows[place].take() else {
                continue;
            };
            match sorted.last_mut() {
                Some(last) if last.table == row.table && last.key == row.key => {
                    self.bytes -= last.size();
                    *last = row;
                }
                _ => sorted.push(row),
            }
        }
        self.rows = sorted;
    }

    /// Whether one of the sorted rows lies between the bounds.
    pub(crate) fn touches(&self, id: KeyspaceId, bounds: KeyBounds<'_>) -> bool {
        let Some(table) = self.tables.iter().position(|table| table.id() == id) else {
            return false;
        };
        let start = self.rows.partition_point(|row| row.table < table);
        let end = self.rows.partition_point(|row| row.table <= table);
        let rows = &self.rows[start..end];
        touches(rows.len(), |place| &rows[place].key, bounds)
    }

    /// The places of the rows in the order of their tables and keys, and of their writes.
    fn order(&self) -> Vec<usize> {
        let rows = self.rows.iter().enumerate();
        let mut order: Vec<_> = rows.map(|(place, row)| (row.table as u64, place)).collect();
        order.sort_unstable();
        for table in order.chunk_by_mut(|one, next| one.0 == next.0) {
            self.sort_keys(table, 0);
        }
        order.into_iter().map(|(_, place)| place).collect()
    }

    /// Sorts places by keys that have at least `common` bytes in common. The eight bytes behind
    /// all that they share mostly tell them apart, and numbers are sorted fast.
    fn sort_keys(&self, order: &mut [(u64, usize)], common: usize) {
        let key = |place: usize| &*self.rows[place].key;
        if order.len() <= FEW_KEYS {
            return order.sort_by(|one, next| key(one.1)[common..].cmp(&key(next.1)[common..]));
        }
        let first = key(order[0].1);
        let mut shared = first.len();
        for (_, place) in &*order {
            let pairs = first[common..shared].iter().zip(&key(*place)[common..]);
            shared = common + pairs.take_while(|(one, other)| one == other).count();
        }
        for (part, place) in &mut *order {
            let rest = &key(*place)[shared..];
            let mut bytes = [0; 8];
            let count = rest.len().min(8);
            bytes[..count].copy_from_slice(&rest[..count]);
            *part = u64::from_be_bytes(bytes);
        }
        order.sort_unstable();
        for equal in order.chunk_by_mut(|one, next| one.0 == next.0) {
            // A key that ends within these bytes looks like one that goes on with zeros.
            match equal
                .iter()
                .all(|(_, place)| key(*place).len() >= shared + 8)
            {
                true => self.sort_keys(equal, shared + 8),
                false => equal.sort_by(|one, next| key(one.1).cmp(key(next.1))),
            }
        }
    }
}

/// The writes of a transaction, each key once.
pub(crate) struct Changes<T> {
    writes: Writes<T>,
    /// The place of each row by the hash of its key, or by a number after it if another key has
    /// that hash.
    places: HashedKeys<usize>,
    /// The rows of a table in the order of their keys, once someone has asked for a range.
    sorted: Mutex<Vec<(usize, Arc<TableWrites>)>>,
}

impl<T: Table> Changes<T> {
    pub(crate) fn new() -> Self {
        Self {
            writes: Writes::new(),
            places: HashedKeys::default(),
            sorted: Mutex::default(),
        }
    }

    pub(crate) fn put(&mut self, keyspace: &T, key: ByteView, value: Option<ByteView>) {
        let row = self.writes.row(keyspace, key, value);
        self.put_row(row);
    }

    fn put_row(&mut self, row: Write) {
        let sorted = (self.sorted.get_mut()).unwrap_or_else(PoisonError::into_inner);
        if let Some((_, rows)) = sorted.iter_mut().find(|(table, _)| *table == row.table) {
            // A range that is still read keeps the writes it began with.
            Arc::make_mut(rows).insert(row.key.clone(), row.value.clone());
        }
        let writes = &mut self.writes;
        writes.bytes += row.size();
        let mut hash = row.hash;
        loop {
            match self.places.entry(hash) {
                Entry::Vacant(place) => {
                    place.insert(writes.rows.len());
                    return writes.rows.push(row);
                }
                Entry::Occupied(place) => {
                    let known = &mut writes.rows[*place.get()];
                    if known.table == row.table && known.key == row.key {
                        writes.bytes -= known.size();
                        *known = row;
                        return;
                    }
                }
            }
            hash = hash.wrapping_add(1);
        }
    }

    /// The new value of a key, or `None` if it is not among the writes.
    pub(crate) fn find(&self, keyspace: &T, key: &[u8]) -> Option<&Option<ByteView>> {
        if self.writes.rows.is_empty() {
            return None;
        }
        let mut hash = key_hash(keyspace.id(), key);
        loop {
            let row = &self.writes.rows[*self.places.get(&hash)?];
            if *row.key == *key && self.writes.tables[row.table].id() == keyspace.id() {
                return Some(&row.value);
            }
            hash = hash.wrapping_add(1);
        }
    }

    /// Whether a key with this hash is among the writes.
    pub(crate) fn may_hold(&self, hash: u64) -> bool {
        self.places.contains_key(&hash)
    }

    /// The writes to a keyspace in the order of their keys, if any lies between the bounds.
    pub(crate) fn range(&self, id: KeyspaceId, bounds: KeyBounds<'_>) -> Option<Arc<TableWrites>> {
        let table = (self.writes.tables.iter()).position(|table| table.id() == id)?;
        let mut sorted = self.sorted();
        let known = sorted.iter().find(|(known, _)| *known == table);
        let rows = match known {
            Some((_, rows)) => Arc::clone(rows),
            None => {
                let own = self.writes.rows.iter().filter(|row| row.table == table);
                let rows = own.map(|row| (row.key.clone(), row.value.clone()));
                let rows = Arc::new(rows.collect());
                sorted.push((table, Arc::clone(&rows)));
                rows
            }
        };
        let found = rows.range::<[u8], _>(bounds).next().is_some();
        found.then_some(rows)
    }

    /// Lays later writes over these.
    pub(crate) fn append(&mut self, later: Self) {
        let tables = later.writes.tables.iter();
        let places: Vec<_> = tables.map(|table| self.writes.place(table)).collect();
        for row in later.writes.rows {
            let table = places[row.table];
            self.put_row(Write { table, ..row });
        }
    }

    pub(crate) fn into_writes(self) -> Writes<T> {
        self.writes
    }

    fn sorted(&self) -> MutexGuard<'_, Vec<(usize, Arc<TableWrites>)>> {
        self.sorted.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The keys that one commit has written, in the order of their keyspaces and bytes.
pub(crate) struct WrittenKeys {
    /// Each keyspace with the place behind its last key.
    tables: Vec<(KeyspaceId, usize)>,
    keys: Vec<ByteView>,
}

impl WrittenKeys {
    /// Takes the keys of sorted writes and lets go of the values.
    pub(crate) fn new<T: Table>(writes: Writes<T>) -> Self {
        let mut tables: Vec<(KeyspaceId, usize)> = Vec::with_capacity(writes.tables.len());
        for (place, row) in writes.rows.iter().enumerate() {
            let id = writes.tables[row.table].id();
            match tables.last_mut() {
                Some((last, end)) if *last == id => *end = place + 1,
                _ => tables.push((id, place + 1)),
            }
        }
        let keys = writes.rows.into_iter().map(|row| row.key).collect();
        Self { tables, keys }
    }

    /// Whether a key between the bounds was written.
    pub(crate) fn touches(&self, id: KeyspaceId, bounds: KeyBounds<'_>) -> bool {
        let Some(place) = self.tables.iter().position(|(table, _)| *table == id) else {
            return false;
        };
        let start = place
            .checked_sub(1)
            .map_or(0, |before| self.tables[before].1);
        let keys = &self.keys[start..self.tables[place].1];
        touches(keys.len(), |place| &keys[place], bounds)
    }
}

/// Whether one of `count` sorted keys lies between the bounds.
fn touches<'a>(count: usize, key: impl Fn(usize) -> &'a [u8], bounds: KeyBounds<'_>) -> bool {
    let before = |key: &[u8]| match bounds.0 {
        Bound::Included(start) => key < start,
        Bound::Excluded(start) => key <= start,
        Bound::Unbounded => false,
    };
    let (mut first, mut end) = (0, count);
    while first < end {
        let middle = first + (end - first) / 2;
        match before(key(middle)) {
            true => first = middle + 1,
            false => end = middle,
        }
    }
    first < count
        && match bounds.1 {
            Bound::Included(end) => key(first) <= end,
            Bound::Excluded(end) => key(first) < end,
            Bound::Unbounded => true,
        }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ops::Bound;

    use byteview::ByteView;

    use super::{Changes, KeyspaceId, Write, Writes, WrittenKeys, key_hash};
    use crate::KeyspaceOptions;
    use crate::engine::{Engine, Table};
    use crate::memory::{Memory, MemoryTable};

    fn tables() -> [MemoryTable; 3] {
        let memory = Memory::default();
        ["a", "b", "c"].map(|name| {
            let table = memory.open_keyspace(name, &KeyspaceOptions::default());
            table.unwrap()
        })
    }

    /// Keys that share a start, end early, end with zeros or come again.
    fn key(number: u64) -> Vec<u8> {
        let mixed = number.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 32;
        let starts: [&[u8]; 4] = [b"", b"group one", b"group two", b"group\0"];
        let start = starts[mixed as usize % 4];
        let end = (mixed / 4 % 97).to_be_bytes();
        let ends = [&end[..], &end[6..], &end[..5], b"\0\0\0\0\0\0\0\0\0"];
        [start, b"key", ends[mixed as usize / 400 % 4]].concat()
    }

    fn filled(tables: &[MemoryTable; 3], rows: u64) -> Writes<MemoryTable> {
        let mut writes = Writes::new();
        for number in 0..rows {
            let value = (number % 5 > 0).then(|| number.to_be_bytes().into());
            let table = &tables[number as usize * 7 / 5 % 3];
            writes.push(table, key(number).into(), value);
        }
        writes
    }

    /// Rows come in the order of their keys, and of several writes to one the last is left.
    #[test]
    fn sorts_like_map() {
        let tables = tables();
        for count in [0, 1, 2, 30, 3_000] {
            let mut writes = filled(&tables, count);
            let mut expected = BTreeMap::new();
            for row in &writes.rows {
                expected.insert((row.table, row.key.clone()), row.value.clone());
            }
            writes.sort();
            let rows =
                (writes.rows.iter()).map(|row| ((row.table, row.key.clone()), row.value.clone()));
            assert!(rows.eq(expected.clone()), "{count} rows");
            let size = |((_, key), value): (&(usize, ByteView), &Option<ByteView>)| {
                key.len() + value.as_ref().map_or(0, |value| value.len())
            };
            assert_eq!(writes.bytes, expected.iter().map(size).sum::<usize>());
        }
    }

    /// Both ways to look for a written range agree with a look at every row.
    #[test]
    fn touches_like_scan() {
        let tables = tables();
        let mut writes = filled(&tables, 60);
        writes.sort();
        let rows: Vec<(KeyspaceId, ByteView)> = (writes.rows.iter())
            .map(|row| (writes.tables[row.table].id(), row.key.clone()))
            .collect();
        let bound = |number: u64, kind: u64| match kind % 3 {
            0 => Bound::Included(key(number)),
            1 => Bound::Excluded(key(number)),
            _ => Bound::Unbounded,
        };
        let mut checks = Vec::new();
        for number in 0..4_000 {
            let bounds = (bound(number * 31, number), bound(number * 17, number / 3));
            let id = tables[number as usize % 3].id();
            let inside = |key: &[u8]| {
                let after = match &bounds.0 {
                    Bound::Included(start) => key >= &**start,
                    Bound::Excluded(start) => key > &**start,
                    Bound::Unbounded => true,
                };
                let before = match &bounds.1 {
                    Bound::Included(end) => key <= &**end,
                    Bound::Excluded(end) => key < &**end,
                    Bound::Unbounded => true,
                };
                after && before
            };
            let expected = rows.iter().any(|(table, key)| *table == id && inside(key));
            let borrowed = (
                bounds.0.as_ref().map(|key| &**key),
                bounds.1.as_ref().map(|key| &**key),
            );
            assert_eq!(writes.touches(id, borrowed), expected, "{bounds:?}");
            checks.push((id, bounds, expected));
        }
        assert!(checks.iter().filter(|(_, _, found)| *found).count() > 500);
        assert!(checks.iter().filter(|(_, _, found)| !*found).count() > 500);
        let keys = WrittenKeys::new(writes);
        for (id, bounds, expected) in checks {
            let borrowed = (
                bounds.0.as_ref().map(|key| &**key),
                bounds.1.as_ref().map(|key| &**key),
            );
            assert_eq!(keys.touches(id, borrowed), expected, "{bounds:?}");
        }
        assert!(!keys.touches(u64::MAX, (Bound::Unbounded, Bound::Unbounded)));
    }

    /// Two keys with one hash stay apart, and each is still written once.
    #[test]
    fn hashes_may_clash() {
        let [table, other, _] = tables();
        let mut changes = Changes::new();
        changes.put(&table, "first".into(), Some("1".into()));
        let hash = key_hash(table.id(), b"second");
        let clashing = Write {
            table: 0,
            key: "third".into(),
            value: Some("3".into()),
            hash,
        };
        changes.put_row(clashing);
        assert_eq!(changes.find(&table, b"second"), None);
        for value in ["old", "new"] {
            changes.put(&table, "second".into(), Some(value.into()));
        }
        assert_eq!(changes.find(&table, b"second"), Some(&Some("new".into())));
        assert_eq!(changes.find(&other, b"second"), None);
        assert_eq!(changes.writes.rows.len(), 3);
        assert_eq!(changes.writes.bytes, 5 + 1 + 5 + 1 + 6 + 3);
        assert!(changes.may_hold(hash));
    }

    /// A range that was asked for keeps its rows, and the next one shows later writes too.
    #[test]
    fn ranges_follow_writes() {
        let [table, other, _] = tables();
        let all = (Bound::Unbounded, Bound::Unbounded);
        let mut changes = Changes::new();
        assert!(changes.range(table.id(), all).is_none());
        changes.put(&table, "b".into(), Some("1".into()));
        let first = changes.range(table.id(), all).unwrap();
        let mut later = Changes::new();
        later.put(&other, "z".into(), None);
        later.put(&table, "b".into(), None);
        later.put(&table, "a".into(), Some("2".into()));
        changes.append(later);
        assert_eq!(first.len(), 1);
        let second = changes.range(table.id(), all).unwrap();
        let rows: Vec<_> = second.iter().collect();
        assert_eq!(
            rows,
            [(&"a".into(), &Some("2".into())), (&"b".into(), &None)]
        );
        assert!(changes.range(other.id(), all).is_some());
        let behind = (Bound::Excluded(&b"b"[..]), Bound::Unbounded);
        assert!(changes.range(table.id(), behind).is_none());
    }
}
