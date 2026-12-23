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

    /// The places of the rows in the order of their tables and keys, and of their writes. Eight
    /// bytes behind what the keys of a table have in common mostly tell them apart.
    fn order(&self) -> Vec<usize> {
        let mut common: Vec<Option<(&[u8], usize)>> = vec![None; self.tables.len()];
        for row in &self.rows {
            let (first, length) = common[row.table].get_or_insert((&row.key, row.key.len()));
            let same = first[..*length].iter().zip(&*row.key);
            *length = same.take_while(|(one, other)| one == other).count();
        }
        let part = |row: &Write| {
            let length = common[row.table].map_or(0, |(_, length)| length);
            let mut part = [0; 8];
            let rest = &row.key[length..];
            let count = rest.len().min(8);
            part[..count].copy_from_slice(&rest[..count]);
            u64::from_be_bytes(part)
        };
        let rows = self.rows.iter().enumerate();
        let mut order: Vec<_> = rows
            .map(|(place, row)| (row.table, part(row), place))
            .collect();
        order.sort_unstable();
        // A key that ends early looks like one that goes on with zeros.
        let same = |one: &(usize, u64, usize), next: &(usize, u64, usize)| {
            (one.0, one.1) == (next.0, next.1)
        };
        for equal in order.chunk_by_mut(same).filter(|equal| equal.len() > 1) {
            equal.sort_by(|one, next| self.rows[one.2].key.cmp(&self.rows[next.2].key));
        }
        order.into_iter().map(|(_, _, place)| place).collect()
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
