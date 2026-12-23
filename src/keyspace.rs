// SPDX-License-Identifier: MIT OR Apache-2.0
//! A named, ordered set of rows and the upkeep of its files.

use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use byteview::ByteView;

use crate::changes::Writes;
use crate::config::Durability;
use crate::database::Shared;
use crate::engine::{AnyEngine, AnyKeyspace, Engine, Table, each_engine, with_keyspace};
use crate::error::{Error, ErrorKind, Result};
use crate::read::{Readable, Row, Rows, key_bounds, prefix_end};
use crate::write::check_row;

/// A keyspace of an open database. Clones name the same rows.
#[derive(Clone)]
pub struct Keyspace(Arc<Handle>);

/// Behind one pointer, since a query clones its keyspaces for every cursor.
struct Handle {
    table: AnyKeyspace,
    /// Number of the database, beside the table to be at hand on every read.
    owner: u64,
    database: Arc<Shared>,
}

impl Keyspace {
    pub(crate) fn new(database: Arc<Shared>, table: AnyKeyspace) -> Self {
        Self(Arc::new(Handle {
            table,
            owner: database.id(),
            database,
        }))
    }

    /// The adapter's keyspace, or `Invalid` when it belongs to another database than `owner`.
    #[inline]
    pub(crate) fn owned_by(&self, owner: u64) -> Result<&AnyKeyspace> {
        match self.0.owner == owner {
            true => self.table(),
            false => Err(Error::foreign()),
        }
    }

    /// The adapter's keyspace while the database is open.
    #[inline]
    fn table(&self) -> Result<&AnyKeyspace> {
        self.0.database.check_open()?;
        Ok(&self.0.table)
    }

    pub fn name(&self) -> &str {
        each_engine!(AnyKeyspace, &self.0.table, table => table.name())
    }

    /// The latest value of `key`. Rows that must fit together are read from one snapshot.
    #[inline]
    pub fn get<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<ByteView>> {
        each_engine!(AnyKeyspace, self.table()?, table => table.get(key.as_ref()))
    }

    /// The latest values of `keys` in their order, all from one state.
    pub fn get_many<K: AsRef<[u8]>>(&self, keys: &[K]) -> Result<Vec<Option<ByteView>>> {
        self.0.database.snapshot().get_many(self, keys)
    }

    #[inline]
    pub fn contains_key<K: AsRef<[u8]>>(&self, key: K) -> Result<bool> {
        each_engine!(AnyKeyspace, self.table()?, table => table.contains_key(key.as_ref()))
    }

    /// The length of the latest value of `key` in bytes.
    #[inline]
    pub fn size_of<K: AsRef<[u8]>>(&self, key: K) -> Result<Option<u32>> {
        each_engine!(AnyKeyspace, self.table()?, table => table.size_of(key.as_ref()))
    }

    /// The rows of `range`: at least the commits visible now, and maybe rows of later ones.
    pub fn range<K: AsRef<[u8]>, R: RangeBounds<K>>(&self, range: R) -> Rows {
        match (self.table(), key_bounds(&range)) {
            (Ok(table), Some(bounds)) => {
                each_engine!(AnyKeyspace, table, table => table.range(bounds))
            }
            (Ok(_), None) => Rows::empty(),
            (Err(error), _) => Rows::failed(error),
        }
    }

    pub fn prefix<K: AsRef<[u8]>>(&self, prefix: K) -> Rows {
        let prefix = prefix.as_ref();
        let end = prefix_end(prefix);
        let end = end.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        self.range::<&[u8], _>((Bound::Included(prefix), end))
    }

    pub fn iter(&self) -> Rows {
        self.range::<&[u8], _>(..)
    }

    pub fn is_empty(&self) -> Result<bool> {
        self.iter().has_row().map(|found| !found)
    }

    pub fn first_key_value(&self) -> Option<Row> {
        self.iter().next()
    }

    pub fn last_key_value(&self) -> Option<Row> {
        self.iter().next_back()
    }

    /// Writes one row in a commit of its own with [`crate::Durability::Buffer`].
    pub fn insert(&self, key: impl Into<ByteView>, value: impl Into<ByteView>) -> Result<()> {
        let mut batch = self.0.database.batch();
        batch.insert(self, key, value);
        batch.commit()
    }

    /// Removes one row in a commit of its own with [`crate::Durability::Buffer`].
    pub fn remove(&self, key: impl Into<ByteView>) -> Result<()> {
        let mut batch = self.0.database.batch();
        batch.remove(self, key);
        batch.commit()
    }

    /// Writes many rows as one commit and removes those with `None`. They have to come in the
    /// ascending order of their keys, each once. If there are thousands of them, other commits
    /// wait much shorter than for a batch where the database can write them on its own first.
    /// They may then be as durable as with [`Durability::SyncAll`], whatever is asked for.
    pub fn commit_sorted(
        &self,
        rows: impl IntoIterator<Item = (ByteView, Option<ByteView>)>,
        durability: Durability,
    ) -> Result<()> {
        let database = &self.0.database;
        with_keyspace!(
            AnyEngine, database.engine(), self.table()?,
            (engine, table) => {
                let mut writes = Writes::new();
                for (key, value) in rows {
                    check_row(&key, value.as_ref())?;
                    if writes.rows.last().is_some_and(|last| last.key >= key) {
                        let message = "sorted rows need ascending keys";
                        return Err(Error::new(ErrorKind::Invalid, message));
                    }
                    writes.push(table, key, value);
                }
                if writes.rows.is_empty() {
                    return Ok(());
                }
                database.sort_open(|| engine.commit_sorted(writes, durability, database))
            },
            Err(Error::foreign())
        )
    }

    /// Replaces the value of `key` by what `update` makes of it, `None` for no row, and returns
    /// the new value. `update` runs again when another commit changed the row meanwhile. An
    /// unchanged value writes nothing.
    pub fn update_fetch(
        &self,
        key: impl Into<ByteView>,
        mut update: impl FnMut(Option<&ByteView>) -> Option<ByteView>,
    ) -> Result<Option<ByteView>> {
        let key = key.into();
        loop {
            let mut transaction = self.0.database.begin()?;
            let stored = transaction.get(self, &key)?;
            let value = update(stored.as_ref());
            if value == stored {
                return Ok(value);
            }
            match &value {
                Some(value) => transaction.insert(self, key.clone(), value.clone()),
                None => transaction.remove(self, key.clone()),
            }
            match transaction.commit() {
                Err(error) if error.is_conflict() => {}
                result => return result.map(|()| value),
            }
        }
    }

    /// Removes every row at once. Snapshots and transactions opened before keep the rows, and no
    /// transaction conflicts with it.
    pub fn clear(&self) -> Result<()> {
        self.0
            .database
            .apply(|| each_engine!(AnyKeyspace, &self.0.table, table => table.clear()))
    }

    /// Writes rows held in memory to their final place and waits for it.
    pub fn flush(&self) -> Result<()> {
        self.maintain(|| each_engine!(AnyKeyspace, &self.0.table, table => table.flush()))
    }

    /// Gives back the space of deleted and replaced rows, so that scans no longer pass them.
    /// [`Self::release_journal`] afterwards also frees the log files of this keyspace.
    pub fn compact(&self) -> Result<()> {
        self.maintain(|| each_engine!(AnyKeyspace, &self.0.table, table => table.compact()))
    }

    /// Lets the database drop write log files that only this keyspace still needs.
    pub fn release_journal(&self) -> Result<()> {
        self.maintain(|| each_engine!(AnyKeyspace, &self.0.table, table => table.release_journal()))
    }

    fn maintain(&self, work: impl FnOnce() -> Result<()>) -> Result<()> {
        self.0.database.maintain(work)
    }

    /// Bytes this keyspace takes on disk without the write log, or zero if that is unknown.
    pub fn disk_bytes(&self) -> u64 {
        each_engine!(AnyKeyspace, &self.0.table, table => table.disk_bytes())
    }

    /// How many files hold rows of this keyspace; zero while all rows are only in the write log.
    pub fn table_count(&self) -> usize {
        each_engine!(AnyKeyspace, &self.0.table, table => table.table_count())
    }
}

impl AsRef<Self> for Keyspace {
    fn as_ref(&self) -> &Self {
        self
    }
}

impl std::fmt::Debug for Keyspace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Keyspace").field(&self.name()).finish()
    }
}
