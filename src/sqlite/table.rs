// SPDX-License-Identifier: MIT OR Apache-2.0
//! One keyspace as a table: its statements, its rows and their checksums.

use std::borrow::Cow;
use std::ops::Bound;
use std::sync::Arc;

use byteview::ByteView;
use rusqlite::types::ValueRef;
use rusqlite::{Connection, Row, Statement};
use xxhash_rust::xxh3::{Xxh3Default, xxh3_64};

use crate::buffered::{KeyspaceId, Write};
use crate::engine::{KeyBounds, Reader, Table};
use crate::error::{Error, ErrorKind, Result};
use crate::paged::{Page, PageSource, PagedRows, PagedValue, Pair};
use crate::read::{Rows, value_size};
use crate::sqlite::State;
use crate::sqlite::errors::named_error;
use crate::sqlite::pool::SqliteSnapshot;

/// Bytes of a value that a page reads at once. A longer one waits until a caller asks for it.
const EARLY_BYTES: usize = 4096;
/// Bytes of keys and values after which a page ends, however few rows it has.
const PAGE_BYTES: usize = 1 << 20;
/// Bytes of a row that are hashed in one piece.
const SHORT_BYTES: usize = 240;
/// Characters of a keyspace name that its table name keeps.
const NAME_CHARS: usize = 60;

/// A stored keyspace with its statements. Their text finds the prepared ones again.
pub(crate) struct TableInfo {
    /// Also the sequence of the commit that created it, so older snapshots know it is empty.
    pub(crate) id: KeyspaceId,
    pub(crate) name: String,
    table_name: String,
    small_rows: bool,
    get: String,
    contains: String,
    size: String,
    put: String,
    remove: String,
    clear: String,
    /// From a key to the end, then from a key to another, each forwards and backwards.
    pages: [String; 4],
}

impl TableInfo {
    pub(crate) fn new(id: KeyspaceId, name: &str, small_rows: bool) -> Self {
        let kept = |letter: char| match letter {
            'a'..='z' | 'A'..='Z' | '0'..='9' | '.' | '-' => letter,
            _ => '_',
        };
        // The number keeps names apart that differ only in case or in other characters.
        let readable: String = name.chars().take(NAME_CHARS).map(kept).collect();
        Self::stored(id, name, format!("k{id}_{readable}"), small_rows)
    }

    fn stored(id: KeyspaceId, name: &str, table_name: String, small_rows: bool) -> Self {
        let table = format!("\"{}\"", table_name.replace('"', "\"\""));
        let page = |limit: &str, range: &str, order: &str| {
            // Short rows are read as they are, since asking for each length takes a while.
            let value = match small_rows {
                true => "value".to_owned(),
                false => {
                    format!("CASE WHEN length(value)<={limit} THEN value ELSE length(value) END")
                }
            };
            format!("SELECT key, checksum, {value} FROM {table} WHERE {range} ORDER BY key {order}")
        };
        let (open, closed) = ("key>=?1", "key>=?1 AND key<?2");
        // Without a second tree a row can be replaced where it is.
        let put = match small_rows {
            true => format!("INSERT OR REPLACE INTO {table}(key,value,checksum) VALUES(?1,?2,?3)"),
            false => format!(
                "INSERT INTO {table}(key,value,checksum) VALUES(?1,?2,?3) \
                 ON CONFLICT(key) DO UPDATE SET value=excluded.value, checksum=excluded.checksum"
            ),
        };
        Self {
            id,
            name: name.to_owned(),
            small_rows,
            get: format!("SELECT value, checksum FROM {table} WHERE key=?1"),
            contains: format!("SELECT 1 FROM {table} WHERE key=?1"),
            size: format!("SELECT length(value) FROM {table} WHERE key=?1"),
            put,
            remove: format!("DELETE FROM {table} WHERE key=?1"),
            clear: format!("DELETE FROM {table}"),
            pages: [
                page("?2", open, "ASC"),
                page("?2", open, "DESC"),
                page("?3", closed, "ASC"),
                page("?3", closed, "DESC"),
            ],
            table_name,
        }
    }

    /// Reads all keyspaces of a database.
    pub(crate) fn load(connection: &Connection) -> Result<Vec<Self>> {
        let sql = "SELECT id, name, table_name, small_rows FROM keyspaces";
        let read = |row: &Row<'_>| {
            let name: String = row.get(1)?;
            let id = row.get(0)?;
            let wrong = |_| rusqlite::Error::IntegralValueOutOfRange(0, id);
            let id = u64::try_from(id).map_err(wrong)?;
            Ok(Self::stored(id, &name, row.get(2)?, row.get(3)?))
        };
        connection
            .prepare(sql)
            .and_then(|mut statement| statement.query_map([], read)?.collect())
            .map_err(named_error)
    }

    /// Creates the table. Only one of small rows keeps them in the tree of the keys, where a
    /// search would read every large row on its way as a whole.
    pub(crate) fn create(&self, connection: &Connection) -> Result<()> {
        let layout = match self.small_rows {
            true => "WITHOUT ROWID",
            false => "",
        };
        let create = format!(
            "CREATE TABLE \"{}\"(key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL, \
             checksum INTEGER NOT NULL) {layout}",
            self.table_name
        );
        let note = "INSERT INTO keyspaces(id,name,table_name,small_rows) VALUES(?1,?2,?3,?4)";
        let row = (
            self.id.cast_signed(),
            &self.name,
            &self.table_name,
            self.small_rows,
        );
        connection
            .execute_batch(&create)
            .and_then(|()| connection.execute(note, row))
            .map(drop)
            .map_err(named_error)
    }

    pub(crate) fn get(&self, connection: &Connection, key: &[u8]) -> Result<Option<ByteView>> {
        let mut statement = connection.prepare_cached(&self.get).map_err(named_error)?;
        self.fetch(&mut statement, key)
    }

    /// Reads the keys at `places` into the same places of `values`.
    fn get_many(
        &self,
        connection: &Connection,
        (keys, places): (&[&[u8]], &[usize]),
        values: &mut [Option<ByteView>],
    ) -> Result<()> {
        let mut statement = connection.prepare_cached(&self.get).map_err(named_error)?;
        for place in places {
            values[*place] = self.fetch(&mut statement, keys[*place])?;
        }
        Ok(())
    }

    fn fetch(&self, statement: &mut Statement<'_>, key: &[u8]) -> Result<Option<ByteView>> {
        let mut rows = statement.query((key,)).map_err(named_error)?;
        let Some(row) = rows.next().map_err(named_error)? else {
            return Ok(None);
        };
        let value = blob(row, 0).map_err(named_error)?;
        self.check(key, value, row.get(1).map_err(named_error)?)?;
        Ok(Some(value.into()))
    }

    pub(crate) fn contains(&self, connection: &Connection, key: &[u8]) -> Result<bool> {
        connection
            .prepare_cached(&self.contains)
            .and_then(|mut statement| statement.exists((key,)))
            .map_err(named_error)
    }

    pub(crate) fn size(&self, connection: &Connection, key: &[u8]) -> Result<Option<u32>> {
        let mut statement = connection.prepare_cached(&self.size).map_err(named_error)?;
        let mut rows = statement.query((key,)).map_err(named_error)?;
        let row = rows.next().map_err(named_error)?;
        row.map(|row| row.get(0)).transpose().map_err(named_error)
    }

    pub(crate) fn page(
        &self,
        connection: &Connection,
        bounds: KeyBounds<'_>,
        reverse: bool,
        limit: usize,
    ) -> Result<Page> {
        let start = match bounds.0 {
            Bound::Included(key) => Cow::Borrowed(key),
            Bound::Excluded(key) => next_key(key),
            Bound::Unbounded => Cow::Borrowed(&[][..]),
        };
        let end = match bounds.1 {
            Bound::Included(key) => Some(next_key(key)),
            Bound::Excluded(key) => Some(Cow::Borrowed(key)),
            Bound::Unbounded => None,
        };
        let sql = &self.pages[usize::from(end.is_some()) * 2 + usize::from(reverse)];
        let mut statement = connection.prepare_cached(sql).map_err(named_error)?;
        let early = EARLY_BYTES as i64;
        let mut found = match (&end, self.small_rows) {
            (Some(end), true) => statement.query((&*start, &**end)),
            (Some(end), false) => statement.query((&*start, &**end, early)),
            (None, true) => statement.query((&*start,)),
            (None, false) => statement.query((&*start, early)),
        }
        .map_err(named_error)?;
        let (mut rows, mut bytes) = (Vec::with_capacity(limit), 0);
        while rows.len() < limit && bytes < PAGE_BYTES {
            let Some(row) = found.next().map_err(named_error)? else {
                return Ok(Page { rows, next: None });
            };
            let (key, value) = self.read_pair(row)?;
            bytes += key.len();
            if let PagedValue::Read(value) = &value {
                bytes += value.len();
            }
            rows.push((key, value));
        }
        let next = rows.last().map(|(key, _)| key.clone());
        Ok(Page { rows, next })
    }

    fn read_pair(&self, row: &Row<'_>) -> Result<Pair> {
        let key = blob(row, 0).map_err(named_error)?;
        // A long value has only its length here.
        if let ValueRef::Integer(size) = row.get_ref(2).map_err(named_error)? {
            let size = u32::try_from(size).unwrap_or(u32::MAX);
            return Ok((key.into(), PagedValue::Late(size)));
        }
        let value = blob(row, 2).map_err(named_error)?;
        self.check(key, value, row.get(1).map_err(named_error)?)?;
        Ok((key.into(), PagedValue::Read(value.into())))
    }

    /// Applies the writes of one commit to this table, in the order of their keys.
    pub(crate) fn write(&self, connection: &Connection, rows: &[Write]) -> Result<()> {
        // Each is found once, and only if a row needs it.
        let (mut put, mut remove) = (None, None);
        for Write { key, value, .. } in rows {
            let (statement, sql) = match value {
                Some(_) => (&mut put, &self.put),
                None => (&mut remove, &self.remove),
            };
            let statement = match statement {
                Some(statement) => statement,
                None => statement.insert(connection.prepare_cached(sql).map_err(named_error)?),
            };
            match value {
                Some(value) => statement.execute((&**key, &**value, checksum(key, value))),
                None => statement.execute((&**key,)),
            }
            .map_err(named_error)?;
        }
        Ok(())
    }

    pub(crate) fn clear_sql(&self) -> &str {
        &self.clear
    }

    fn check(&self, key: &[u8], value: &[u8], stored: i64) -> Result<()> {
        if checksum(key, value) == stored {
            return Ok(());
        }
        let message = format!("a row of {} has another checksum", self.name);
        Err(Error::new(ErrorKind::Damaged, message))
    }

    #[cfg(test)]
    pub(crate) fn reads(&self) -> impl Iterator<Item = &String> {
        [&self.get, &self.contains, &self.size]
            .into_iter()
            .chain(&self.pages)
    }
}

/// Stored with every row, since SQLite checks its log but not its database file.
pub(crate) fn checksum(key: &[u8], value: &[u8]) -> i64 {
    // Keys have up to 65,535 bytes. The length keeps the end of a key from passing as value.
    let length = (key.len() as u32).to_le_bytes();
    let parts = [&length[..], key, value];
    let mut short = [0; SHORT_BYTES];
    let hash = match short.get_mut(..length.len() + key.len() + value.len()) {
        // The hash of one piece is the same as that of its parts, and much faster.
        Some(row) => {
            let mut rest = &mut *row;
            for part in parts {
                let (start, end) = rest.split_at_mut(part.len());
                start.copy_from_slice(part);
                rest = end;
            }
            xxh3_64(row)
        }
        None => {
            let mut hash = Xxh3Default::new();
            parts.iter().for_each(|part| hash.update(part));
            hash.digest()
        }
    };
    i64::from(hash as i32)
}

/// The smallest key above `key`.
fn next_key(key: &[u8]) -> Cow<'_, [u8]> {
    Cow::Owned([key, &[0]].concat())
}

fn blob<'a>(row: &'a Row<'_>, column: usize) -> rusqlite::Result<&'a [u8]> {
    Ok(row.get_ref(column)?.as_blob()?)
}

/// A keyspace of an open database.
#[derive(Clone)]
pub(crate) struct SqliteTable {
    pub(crate) state: Arc<State>,
    pub(crate) info: Arc<TableInfo>,
}

impl Table for SqliteTable {
    fn id(&self) -> KeyspaceId {
        self.info.id
    }

    fn name(&self) -> &str {
        &self.info.name
    }

    fn get(&self, key: &[u8]) -> Result<Option<ByteView>> {
        Reader::get(&self.state.snapshot()?, self, key)
    }

    fn contains_key(&self, key: &[u8]) -> Result<bool> {
        Reader::contains_key(&self.state.snapshot()?, self, key)
    }

    fn size_of(&self, key: &[u8]) -> Result<Option<u32>> {
        Reader::size_of(&self.state.snapshot()?, self, key)
    }

    fn range(&self, bounds: KeyBounds<'_>) -> Rows {
        match self.state.snapshot() {
            Ok(snapshot) => snapshot.range(self, bounds),
            Err(error) => Rows::failed(error),
        }
    }

    fn clear(&self) -> Result<()> {
        self.state.clear(&self.info)
    }

    /// Rows are never only in memory.
    fn flush(&self) -> Result<()> {
        Ok(())
    }

    /// One step for the whole file, since SQLite has none for a table.
    fn compact(&self) -> Result<()> {
        self.state.journal.vacuum()?;
        self.release_journal()
    }

    fn release_journal(&self) -> Result<()> {
        self.state.journal.copy()
    }

    /// Unknown, since only reading all pages would tell it.
    fn disk_bytes(&self) -> u64 {
        0
    }

    fn table_count(&self) -> usize {
        0
    }
}

impl Reader<SqliteTable> for SqliteSnapshot {
    fn sequence(&self) -> u64 {
        SqliteSnapshot::sequence(self)
    }

    fn get(&self, keyspace: &SqliteTable, key: &[u8]) -> Result<Option<ByteView>> {
        self.get_row(&keyspace.info, key)
    }

    /// One turn on the connection serves all keys. Neighbours come one after another, since they
    /// share most pages.
    fn get_many(&self, keyspace: &SqliteTable, keys: &[&[u8]]) -> Result<Vec<Option<ByteView>>> {
        let table = &keyspace.info;
        let mut places = Vec::with_capacity(keys.len());
        let mut values: Vec<_> = (keys.iter().enumerate())
            .map(|(place, key)| {
                let found = self.find(table, key);
                if found.is_none() {
                    places.push(place);
                }
                found.flatten()
            })
            .collect();
        places.sort_unstable_by_key(|place| keys[*place]);
        self.read_table(table, (), |connection| {
            table.get_many(connection, (keys, &places), &mut values)
        })?;
        Ok(values)
    }

    fn contains_key(&self, keyspace: &SqliteTable, key: &[u8]) -> Result<bool> {
        let table = &keyspace.info;
        match self.find(table, key) {
            Some(value) => Ok(value.is_some()),
            None => self.read_table(table, false, |connection| table.contains(connection, key)),
        }
    }

    fn size_of(&self, keyspace: &SqliteTable, key: &[u8]) -> Result<Option<u32>> {
        let table = &keyspace.info;
        match self.find(table, key) {
            Some(value) => Ok(value.map(|value| value_size(&value))),
            None => self.read_table(table, None, |connection| table.size(connection, key)),
        }
    }

    fn range(&self, keyspace: &SqliteTable, bounds: KeyBounds<'_>) -> Rows {
        let source = TableRows {
            snapshot: self.clone(),
            table: Arc::clone(&keyspace.info),
        };
        Rows::paged(PagedRows::new(source, bounds))
    }
}

impl SqliteSnapshot {
    /// What the commits after the older state have made of a row, if one of them has written it.
    fn find(&self, table: &TableInfo, key: &[u8]) -> Option<Option<ByteView>> {
        self.view.find(self.base(), table.id, key)
    }

    fn get_row(&self, table: &TableInfo, key: &[u8]) -> Result<Option<ByteView>> {
        match self.find(table, key) {
            Some(value) => Ok(value),
            None => self.read_table(table, None, |connection| table.get(connection, key)),
        }
    }
}

/// A keyspace of a snapshot as a source of pages.
struct TableRows {
    snapshot: SqliteSnapshot,
    table: Arc<TableInfo>,
}

impl PageSource for TableRows {
    fn page(&self, bounds: KeyBounds<'_>, reverse: bool, limit: usize) -> Result<Page> {
        let (snapshot, table) = (&self.snapshot, &self.table);
        let absent = Page::of(Vec::new(), limit);
        let page = snapshot.read_table(table, absent, |connection| {
            table.page(connection, bounds, reverse, limit)
        })?;
        let part = (bounds, reverse, limit);
        Ok((snapshot.view).complete(snapshot.base(), table.id, page, part))
    }

    fn value(&self, key: &[u8]) -> Result<Option<ByteView>> {
        self.snapshot.get_row(&self.table, key)
    }
}
