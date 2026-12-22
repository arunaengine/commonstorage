// SPDX-License-Identifier: MIT OR Apache-2.0
//! Reads of one consistent state: snapshots, ranges and their rows.

use std::ops::{Bound, RangeBounds};

use byteview::ByteView;

use crate::engine::{AnyKeyspace, AnySnapshot, KeyBounds, Reader, each_engine, with_keyspace};
use crate::error::{Error, Result};
#[cfg(feature = "fjall")]
use crate::fjall::{Fjall, read_row};
use crate::keyspace::Keyspace;
use crate::overlay::Overlay;
use crate::paged::{LateRow, PagedRows, PagedValue, Pair};
use crate::write::KEY_BYTES;

/// Reads that a snapshot and a write transaction have in common.
pub trait Readable {
    fn get<K: AsRef<[u8]>>(
        &self,
        keyspace: impl AsRef<Keyspace>,
        key: K,
    ) -> Result<Option<ByteView>>;

    /// The values of `keys` in their order.
    fn get_many<K: AsRef<[u8]>>(
        &self,
        keyspace: impl AsRef<Keyspace>,
        keys: &[K],
    ) -> Result<Vec<Option<ByteView>>>;

    fn contains_key<K: AsRef<[u8]>>(&self, keyspace: impl AsRef<Keyspace>, key: K) -> Result<bool>;

    /// The length of the value of `key` in bytes.
    fn size_of<K: AsRef<[u8]>>(
        &self,
        keyspace: impl AsRef<Keyspace>,
        key: K,
    ) -> Result<Option<u32>>;

    fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(
        &self,
        keyspace: impl AsRef<Keyspace>,
        range: R,
    ) -> Rows;

    fn prefix<K: AsRef<[u8]>>(&self, keyspace: impl AsRef<Keyspace>, prefix: K) -> Rows {
        let prefix = prefix.as_ref();
        let end = prefix_end(prefix);
        let end = end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        self.range::<&[u8], _>(keyspace, (Bound::Included(prefix), end))
    }

    fn iter(&self, keyspace: impl AsRef<Keyspace>) -> Rows {
        self.range::<&[u8], _>(keyspace, ..)
    }

    fn is_empty(&self, keyspace: impl AsRef<Keyspace>) -> Result<bool> {
        self.iter(keyspace).has_row().map(|found| !found)
    }

    fn first_key_value(&self, keyspace: impl AsRef<Keyspace>) -> Option<Row> {
        self.iter(keyspace).next()
    }

    fn last_key_value(&self, keyspace: impl AsRef<Keyspace>) -> Option<Row> {
        self.iter(keyspace).next_back()
    }
}

/// The state of all keyspaces after one commit. Clones read the same state.
#[derive(Clone)]
pub struct Snapshot {
    inner: Result<AnySnapshot>,
    owner: u64,
}

impl Snapshot {
    pub(crate) fn new(owner: u64, inner: Result<AnySnapshot>) -> Self {
        Self { inner, owner }
    }

    fn inner(&self) -> Result<&AnySnapshot> {
        self.inner.as_ref().map_err(Error::clone)
    }

    fn owner(&self) -> u64 {
        self.owner
    }

    /// The sequence of the database when this snapshot was opened, zero if that failed.
    pub fn sequence(&self) -> u64 {
        match &self.inner {
            Ok(inner) => each_engine!(AnySnapshot, inner, reader => Reader::sequence(reader)),
            Err(_) => 0,
        }
    }
}

/// Implements [`Readable`] for a handle whose `inner` gives an adapter's reader.
macro_rules! impl_readable {
    ($handle:ident, $kind:ident) => {
        impl $crate::read::Readable for $handle {
            #[inline]
            fn get<K: AsRef<[u8]>>(
                &self,
                keyspace: impl AsRef<$crate::keyspace::Keyspace>,
                key: K,
            ) -> $crate::error::Result<Option<byteview::ByteView>> {
                with_keyspace!(
                    $kind, self.inner()?, keyspace.as_ref().owned_by(self.owner())?,
                    (reader, table) => reader.get(table, key.as_ref()),
                    Err($crate::error::Error::foreign())
                )
            }

            fn get_many<K: AsRef<[u8]>>(
                &self,
                keyspace: impl AsRef<$crate::keyspace::Keyspace>,
                keys: &[K],
            ) -> $crate::error::Result<Vec<Option<byteview::ByteView>>> {
                let keys: Vec<&[u8]> = keys.iter().map(AsRef::as_ref).collect();
                with_keyspace!(
                    $kind, self.inner()?, keyspace.as_ref().owned_by(self.owner())?,
                    (reader, table) => reader.get_many(table, &keys),
                    Err($crate::error::Error::foreign())
                )
            }

            #[inline]
            fn contains_key<K: AsRef<[u8]>>(
                &self,
                keyspace: impl AsRef<$crate::keyspace::Keyspace>,
                key: K,
            ) -> $crate::error::Result<bool> {
                with_keyspace!(
                    $kind, self.inner()?, keyspace.as_ref().owned_by(self.owner())?,
                    (reader, table) => reader.contains_key(table, key.as_ref()),
                    Err($crate::error::Error::foreign())
                )
            }

            #[inline]
            fn size_of<K: AsRef<[u8]>>(
                &self,
                keyspace: impl AsRef<$crate::keyspace::Keyspace>,
                key: K,
            ) -> $crate::error::Result<Option<u32>> {
                with_keyspace!(
                    $kind, self.inner()?, keyspace.as_ref().owned_by(self.owner())?,
                    (reader, table) => reader.size_of(table, key.as_ref()),
                    Err($crate::error::Error::foreign())
                )
            }

            fn range<K: AsRef<[u8]>, R: std::ops::RangeBounds<K>>(
                &self,
                keyspace: impl AsRef<$crate::keyspace::Keyspace>,
                range: R,
            ) -> $crate::read::Rows {
                let handles = (self.inner(), keyspace.as_ref().owned_by(self.owner()));
                let (inner, table) = match handles {
                    (Ok(inner), Ok(table)) => (inner, table),
                    (Err(error), _) | (_, Err(error)) => {
                        return $crate::read::Rows::failed(error);
                    }
                };
                let Some(bounds) = $crate::read::key_bounds(&range) else {
                    return $crate::read::Rows::empty();
                };
                with_keyspace!(
                    $kind, inner, table,
                    (reader, table) => reader.range(table, bounds),
                    $crate::read::Rows::failed($crate::error::Error::foreign())
                )
            }
        }
    };
}

pub(crate) use impl_readable;

impl_readable!(Snapshot, AnySnapshot);

/// The rows of a range, read as the caller asks for them. A failed read also comes as a [`Row`],
/// whose key and value give the error, so counting rows does not check them. After an error the
/// rest is not complete, and a caller stops there.
pub struct Rows(RowSource);

enum RowSource {
    Paged(Box<PagedRows>),
    Overlaid(Box<Overlay>),
    Failed(Option<Error>),
    /// Fjall removes a file once its last reader ends, also after the database was opened anew
    /// and uses that name again. So a range keeps its database open.
    #[cfg(feature = "fjall")]
    Fjall {
        rows: ::fjall::Iter,
        _database: Fjall,
    },
}

impl Rows {
    /// Whether the range has a row left. A failed read is an error and not a row.
    pub fn has_row(mut self) -> Result<bool> {
        Ok(self.next().map(Row::key).transpose()?.is_some())
    }

    pub(crate) fn paged(rows: PagedRows) -> Self {
        Self(RowSource::Paged(Box::new(rows)))
    }

    pub(crate) fn overlaid(rows: Overlay) -> Self {
        Self(RowSource::Overlaid(Box::new(rows)))
    }

    pub(crate) fn failed(error: Error) -> Self {
        Self(RowSource::Failed(Some(error)))
    }

    pub(crate) fn empty() -> Self {
        Self(RowSource::Failed(None))
    }

    #[cfg(feature = "fjall")]
    pub(crate) fn fjall(rows: ::fjall::Iter, database: Fjall) -> Self {
        Self(RowSource::Fjall {
            rows,
            _database: database,
        })
    }
}

impl Iterator for Rows {
    type Item = Row;

    #[inline]
    fn next(&mut self) -> Option<Row> {
        match &mut self.0 {
            #[cfg(feature = "fjall")]
            RowSource::Fjall { rows, .. } => rows.next().map(|row| Row::from_read(read_row(row))),
            RowSource::Paged(rows) => rows.next().map(|row| Row::from_page(row, rows)),
            RowSource::Overlaid(rows) => rows.take(false),
            RowSource::Failed(error) => error.take().map(|error| Row(RowData::Failed(error))),
        }
    }
}

impl DoubleEndedIterator for Rows {
    #[inline]
    fn next_back(&mut self) -> Option<Row> {
        match &mut self.0 {
            #[cfg(feature = "fjall")]
            RowSource::Fjall { rows, .. } => {
                rows.next_back().map(|row| Row::from_read(read_row(row)))
            }
            RowSource::Paged(rows) => rows.next_back().map(|row| Row::from_page(row, rows)),
            RowSource::Overlaid(rows) => rows.take(true),
            RowSource::Failed(error) => error.take().map(|error| Row(RowData::Failed(error))),
        }
    }
}

/// One row of a range. Its value may not have been read yet, so taking the key alone can be
/// cheaper than taking both.
pub struct Row(RowData);

enum RowData {
    Pair(ByteView, ByteView),
    Late(Box<LateRow>),
    Failed(Error),
}

impl Row {
    #[inline]
    fn from_read(row: Result<(ByteView, ByteView)>) -> Self {
        Self(match row {
            Ok((key, value)) => RowData::Pair(key, value),
            Err(error) => RowData::Failed(error),
        })
    }

    pub(crate) fn pair(key: ByteView, value: ByteView) -> Self {
        Self(RowData::Pair(key, value))
    }

    /// The key without taking the row, or `None` after a failed read.
    pub(crate) fn known_key(&self) -> Option<&ByteView> {
        match &self.0 {
            RowData::Pair(key, _) => Some(key),
            RowData::Late(row) => Some(&row.key),
            RowData::Failed(_) => None,
        }
    }

    /// Takes a row of a page, whose value may still wait to be read.
    fn from_page(row: Result<Pair>, rows: &PagedRows) -> Self {
        Self::from_read(match row {
            Ok((key, PagedValue::Late(size))) => {
                return Self(RowData::Late(Box::new(rows.late(key, size))));
            }
            Ok((key, PagedValue::Read(value))) => Ok((key, value)),
            Err(error) => Err(error),
        })
    }

    #[inline]
    pub fn key(self) -> Result<ByteView> {
        match self.0 {
            RowData::Pair(key, _) => Ok(key),
            RowData::Late(row) => Ok(row.key),
            RowData::Failed(error) => Err(error),
        }
    }

    #[inline]
    pub fn value(self) -> Result<ByteView> {
        match self.0 {
            RowData::Pair(_, value) => Ok(value),
            RowData::Late(row) => row.value(),
            RowData::Failed(error) => Err(error),
        }
    }

    /// The key and the value.
    #[inline]
    pub fn into_inner(self) -> Result<(ByteView, ByteView)> {
        match self.0 {
            RowData::Pair(key, value) => Ok((key, value)),
            RowData::Late(row) => row.value().map(|value| (row.key, value)),
            RowData::Failed(error) => Err(error),
        }
    }

    /// The length of the value in bytes.
    pub fn size(self) -> Result<u32> {
        match self.0 {
            RowData::Pair(_, value) => Ok(value_size(&value)),
            RowData::Late(row) => Ok(row.size),
            RowData::Failed(error) => Err(error),
        }
    }
}

/// The smallest key above every key that starts with `prefix`, if there is one.
pub fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let last = prefix.iter().rposition(|byte| *byte != u8::MAX)?;
    let mut end = prefix[..=last].to_vec();
    end[last] += 1;
    Some(end)
}

pub(crate) fn value_size(value: &[u8]) -> u32 {
    u32::try_from(value.len()).unwrap_or(u32::MAX)
}

/// The bounds of `range`, or `None` when no key can lie between them.
pub(crate) fn key_bounds<'a, K: AsRef<[u8]> + 'a>(
    range: &'a impl RangeBounds<K>,
) -> Option<KeyBounds<'a>> {
    // No key is as long as a longer bound, so its first bytes part the same keys.
    let start = match range.start_bound().map(AsRef::as_ref) {
        Bound::Included(key) | Bound::Excluded(key) if key.len() > KEY_BYTES => {
            Bound::Excluded(&key[..KEY_BYTES])
        }
        start => start,
    };
    let end = match range.end_bound().map(AsRef::as_ref) {
        Bound::Included(key) | Bound::Excluded(key) if key.len() > KEY_BYTES => {
            Bound::Included(&key[..KEY_BYTES])
        }
        end => end,
    };
    let empty = match (start, end) {
        (Bound::Included(start), Bound::Included(end)) => start > end,
        (
            Bound::Included(start) | Bound::Excluded(start),
            Bound::Included(end) | Bound::Excluded(end),
        ) => start >= end,
        _ => false,
    };
    (!empty).then_some((start, end))
}
