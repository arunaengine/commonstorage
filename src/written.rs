// SPDX-License-Identifier: MIT OR Apache-2.0
//! The last version of each key that was written lately. It spares a reader the search through all
//! rows that a database holds in memory in their order, and any row may be missing here.

use std::sync::{PoisonError, RwLock};

use byteview::ByteView;

use crate::changes::{HashedKeys, KeyspaceId, Write, key_hash};

/// Parts of the rows, so that threads seldom wait for each other.
const PARTS: usize = 64;
/// What a row takes in memory apart from its key and value.
const ROW_BYTES: usize = 120;

pub(crate) struct WrittenRows {
    parts: Box<[Part]>,
    /// Bytes at which the rows of a part replace those that it had before them.
    limit: usize,
}

/// Threads that use different parts share no cache line.
#[derive(Default)]
#[repr(align(128))]
struct Part(RwLock<Generations>);

#[derive(Default)]
struct Generations {
    new: Versions,
    old: Versions,
    bytes: usize,
}

/// Rows by the hash of their key. Of two keys with one hash only the later one is known.
type Versions = HashedKeys<Version>;

struct Version {
    keyspace: KeyspaceId,
    key: ByteView,
    sequence: u64,
    /// The value, or `None` for a removed row.
    value: Option<ByteView>,
}

impl WrittenRows {
    pub(crate) fn new(bytes: u64) -> Self {
        let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
        Self {
            parts: (0..PARTS).map(|_| Part::default()).collect(),
            limit: bytes / PARTS / 2,
        }
    }

    /// The row in the state `sequence`, if the last write to it is known and not a later one.
    #[inline]
    pub(crate) fn find(
        &self,
        keyspace: KeyspaceId,
        key: &[u8],
        sequence: u64,
    ) -> Option<Option<ByteView>> {
        let hash = key_hash(keyspace, key);
        let rows = self.part(hash).read();
        let rows = rows.unwrap_or_else(PoisonError::into_inner);
        // What the new ones know under a hash is later than anything the old ones do.
        let row = rows.new.get(&hash).or_else(|| rows.old.get(&hash))?;
        let same = row.keyspace == keyspace && *row.key == *key;
        (same && row.sequence <= sequence).then(|| row.value.clone())
    }

    /// Notes a write of the commit `sequence` and takes its value. All writes have to be noted in
    /// their order, each before a reader can show it and expect it here.
    pub(crate) fn note(&self, keyspace: KeyspaceId, row: &mut Write, sequence: u64) {
        let (key, value, hash) = (row.key.clone(), row.value.take(), row.hash);
        let rows = self.part(hash).write();
        let mut rows = rows.unwrap_or_else(PoisonError::into_inner);
        rows.bytes += ROW_BYTES + key.len() + value.as_ref().map_or(0, |value| value.len());
        let version = Version {
            keyspace,
            key,
            sequence,
            value,
        };
        rows.new.insert(hash, version);
        if rows.bytes > self.limit {
            rows.old = std::mem::take(&mut rows.new);
            rows.bytes = 0;
        }
    }

    /// Forgets the row whose key has this hash, since another version was written elsewhere.
    pub(crate) fn forget(&self, hash: u64) {
        let rows = self.part(hash).write();
        let mut rows = rows.unwrap_or_else(PoisonError::into_inner);
        rows.new.remove(&hash);
        rows.old.remove(&hash);
    }

    pub(crate) fn clear(&self) {
        for Part(rows) in &self.parts {
            *rows.write().unwrap_or_else(PoisonError::into_inner) = Generations::default();
        }
    }

    fn part(&self, hash: u64) -> &RwLock<Generations> {
        // A map takes the lowest and the highest bits of a hash.
        &self.parts[(hash >> 32) as usize % PARTS].0
    }
}

#[cfg(test)]
mod tests {
    use super::{ByteView, PARTS, ROW_BYTES, Write, WrittenRows, key_hash};

    fn row(keyspace: u64, key: &[u8], value: Option<ByteView>) -> Write {
        Write {
            table: 0,
            key: key.into(),
            value,
            hash: key_hash(keyspace, key),
        }
    }

    /// A row is the last version or unknown, however many generations have passed since.
    #[test]
    fn last_version_known() {
        let rows = WrittenRows::new((PARTS * 2 * ROW_BYTES * 4) as u64);
        let mut known = 0;
        for sequence in 1..4_000_u64 {
            // Neighbours are written often and the others seldom.
            let key = if sequence % 3 == 0 {
                sequence % 500
            } else {
                sequence % 5
            };
            let value = (sequence % 7 > 0).then(|| sequence.to_be_bytes().into());
            let mut row = row(sequence % 2, &key.to_be_bytes(), value.clone());
            rows.note(sequence % 2, &mut row, sequence);
            let find = |keyspace, state| rows.find(keyspace, &key.to_be_bytes(), state);
            for state in [sequence, u64::MAX] {
                let found = find(sequence % 2, state);
                assert!(found.is_none_or(|found| found == value), "{sequence}");
            }
            known += usize::from(find(sequence % 2, sequence).is_some());
            assert_eq!(find(sequence % 2, sequence - 1), None, "a later version");
            let other = find((sequence + 1) % 2, u64::MAX).flatten();
            assert!(other.is_none_or(|other| *other != sequence.to_be_bytes()));
        }
        assert!(known > 3_900, "{known} rows");
        rows.clear();
        assert_eq!(rows.find(1, &1_u64.to_be_bytes(), u64::MAX), None);
    }

    /// A key whose hash another one has is unknown and never takes its value.
    #[test]
    fn hashes_may_clash() {
        let rows = WrittenRows::new(1 << 20);
        rows.note(1, &mut row(1, b"stored", Some("row".into())), 1);
        let (stored, other) = (key_hash(1, b"stored"), key_hash(1, b"other"));
        let version = (rows.part(stored).write().unwrap().new).remove(&stored);
        (rows.part(other).write().unwrap().new).insert(other, version.unwrap());
        assert_eq!(rows.find(1, b"other", 1), None);
    }
}
