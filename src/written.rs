// SPDX-License-Identifier: MIT OR Apache-2.0
//! The last version of each key that was written lately. It spares a reader the search through all
//! rows that a database holds in memory in their order, and any row may be missing here.

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::{PoisonError, RwLock};

use byteview::ByteView;
use xxhash_rust::xxh3::xxh3_64_with_seed;

use crate::buffered::KeyspaceId;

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
type Versions = HashMap<u64, Version, BuildHasherDefault<KeyHash>>;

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
        let hash = xxh3_64_with_seed(key, keyspace);
        let rows = self.part(hash).read();
        let rows = rows.unwrap_or_else(PoisonError::into_inner);
        // What the new ones know under a hash is later than anything the old ones do.
        let row = rows.new.get(&hash).or_else(|| rows.old.get(&hash))?;
        let same = row.keyspace == keyspace && *row.key == *key;
        (same && row.sequence <= sequence).then(|| row.value.clone())
    }

    /// Notes a write of the commit `sequence`. All writes have to be noted in their order, each
    /// before a reader can show it and expect it here.
    pub(crate) fn note(
        &self,
        keyspace: KeyspaceId,
        key: ByteView,
        value: Option<ByteView>,
        sequence: u64,
    ) {
        let hash = xxh3_64_with_seed(&key, keyspace);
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

/// Takes a number that is a hash already as it is.
#[derive(Default)]
struct KeyHash(u64);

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

#[cfg(test)]
mod tests {
    use super::{PARTS, ROW_BYTES, WrittenRows, xxh3_64_with_seed};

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
            rows.note(
                sequence % 2,
                key.to_be_bytes().into(),
                value.clone(),
                sequence,
            );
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
        rows.note(1, "stored".into(), Some("row".into()), 1);
        let (stored, other) = (
            xxh3_64_with_seed(b"stored", 1),
            xxh3_64_with_seed(b"other", 1),
        );
        let version = (rows.part(stored).write().unwrap().new).remove(&stored);
        (rows.part(other).write().unwrap().new).insert(other, version.unwrap());
        assert_eq!(rows.find(1, b"other", 1), None);
    }
}
