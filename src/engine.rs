// SPDX-License-Identifier: MIT OR Apache-2.0
//! What an adapter implements, and the closed set of adapters every public handle chooses from.

use std::ops::Bound;

use byteview::ByteView;

use crate::changes::{KeyspaceId, Writes};
use crate::config::{Durability, KeyspaceOptions, Strengths};
use crate::database::Shared;
use crate::error::Result;
use crate::read::Rows;

/// Borrowed lower and upper key bound of a range, never inverted.
pub(crate) type KeyBounds<'a> = (Bound<&'a [u8]>, Bound<&'a [u8]>);

/// An open database. Its clones share one state.
pub(crate) trait Engine: Clone + Send + Sync + 'static {
    type Keyspace: Table;
    type Snapshot: Reader<Self::Keyspace> + Clone;
    type Transaction: Reader<Self::Keyspace> + Writer<Self::Keyspace>;
    type Batch: Writer<Self::Keyspace>;

    /// Opens the keyspace, or creates it with `options`.
    fn open_keyspace(&self, name: &str, options: &KeyspaceOptions) -> Result<Self::Keyspace>;
    fn has_keyspace(&self, name: &str) -> Result<bool>;
    fn keyspace_names(&self) -> Result<Vec<String>>;
    fn snapshot(&self) -> Result<Self::Snapshot>;
    /// Number that rises with every visible commit.
    fn sequence(&self) -> Result<u64>;
    /// Raises the sequence to at least `least`, before the first commit of a copy.
    fn raise_sequence(&self, least: u64) -> Result<()>;
    /// A batch that open transactions notice when they check for conflicts.
    fn batch(&self) -> Result<Self::Batch>;
    fn transaction(&self) -> Result<Self::Transaction>;
    /// Commits many sorted rows of one keyspace, in a way that holds up others less if the
    /// database has one.
    fn commit_sorted(
        &self,
        writes: Writes<Self::Keyspace>,
        durability: Durability,
        owner: &Shared,
    ) -> Result<()>;
    fn sync(&self, durability: Durability) -> Result<()>;
    /// Syncs what was committed and ends the database for all its handles, also when the sync
    /// fails. The caller has the lead. Whoever comes later gets an error.
    fn close(&self) -> Result<()>;
    /// Whether the database has refused writes by itself, as far as it tells without a call.
    fn is_refused(&self) -> bool {
        false
    }
    fn strengths(&self) -> Strengths;
    fn disk_bytes(&self) -> Result<u64>;
    fn journal_bytes(&self) -> Result<u64>;
    fn journal_files(&self) -> usize;
    fn buffer_bytes(&self) -> u64;
    fn trim_journal(&self) -> Result<()>;
}

/// One keyspace, read at its latest rows.
pub(crate) trait Table: Clone + Send + Sync + 'static {
    fn id(&self) -> KeyspaceId;
    fn name(&self) -> &str;
    fn get(&self, key: &[u8]) -> Result<Option<ByteView>>;
    fn contains_key(&self, key: &[u8]) -> Result<bool>;
    fn size_of(&self, key: &[u8]) -> Result<Option<u32>>;
    fn range(&self, bounds: KeyBounds<'_>) -> Rows;
    fn clear(&self) -> Result<()>;
    fn flush(&self) -> Result<()>;
    fn compact(&self) -> Result<()>;
    fn release_journal(&self) -> Result<()>;
    fn disk_bytes(&self) -> u64;
    fn table_count(&self) -> usize;
}

/// Reads of one consistent state.
pub(crate) trait Reader<K>: Send + Sync {
    /// The sequence of the database when this state was opened.
    fn sequence(&self) -> u64;
    fn get(&self, keyspace: &K, key: &[u8]) -> Result<Option<ByteView>>;
    fn contains_key(&self, keyspace: &K, key: &[u8]) -> Result<bool>;
    fn size_of(&self, keyspace: &K, key: &[u8]) -> Result<Option<u32>>;
    fn range(&self, keyspace: &K, bounds: KeyBounds<'_>) -> Rows;

    /// Values in the order of `keys`. A database behind a network answers them in one call.
    fn get_many(&self, keyspace: &K, keys: &[&[u8]]) -> Result<Vec<Option<ByteView>>> {
        keys.iter().map(|key| self.get(keyspace, key)).collect()
    }
}

/// Collected writes that are applied together or not at all.
pub(crate) trait Writer<K>: Send {
    /// Sets the value of a key, or removes its row with `None`.
    fn write(&mut self, keyspace: &K, key: ByteView, value: Option<ByteView>);
    /// `owner` is told of each commit that the database runs.
    fn commit(self, durability: Durability, owner: &Shared) -> Result<()>;
}

/// Declares an enum with one variant per adapter, each holding that adapter's type.
macro_rules! engine_enum {
    ($(#[$meta:meta])* $name:ident, $part:ident) => {
        $(#[$meta])*
        pub(crate) enum $name {
            Memory(<crate::memory::Memory as crate::engine::Engine>::$part),
            #[cfg(feature = "fjall")]
            Fjall(<crate::fjall::Fjall as crate::engine::Engine>::$part),
            #[cfg(feature = "sqlite")]
            Sqlite(<crate::sqlite::Sqlite as crate::engine::Engine>::$part),
        }
    };
}

/// Runs the same expression on whichever adapter `$value` holds.
macro_rules! each_engine {
    ($kind:ident, $value:expr, $engine:ident => $body:expr) => {
        match $value {
            $kind::Memory($engine) => $body,
            #[cfg(feature = "fjall")]
            $kind::Fjall($engine) => $body,
            #[cfg(feature = "sqlite")]
            $kind::Sqlite($engine) => $body,
        }
    };
}

/// Like `each_engine` for two handles, which must be of one adapter.
macro_rules! with_pair {
    (($kind:ident, $value:expr), ($second:ident, $pair:expr), ($engine:ident, $part:ident) => $body:expr, $other:expr) => {
        match ($value, $pair) {
            ($kind::Memory($engine), $second::Memory($part)) => $body,
            #[cfg(feature = "fjall")]
            ($kind::Fjall($engine), $second::Fjall($part)) => $body,
            #[cfg(feature = "sqlite")]
            ($kind::Sqlite($engine), $second::Sqlite($part)) => $body,
            #[allow(unreachable_patterns)]
            _ => $other,
        }
    };
}

/// Like `each_engine` for a handle and a keyspace, which must be of one adapter.
macro_rules! with_keyspace {
    ($kind:ident, $value:expr, $keyspace:expr, $names:tt => $body:expr, $other:expr) => {
        $crate::engine::with_pair!(
            ($kind, $value), (AnyKeyspace, $keyspace), $names => $body, $other
        )
    };
}

/// Wraps an adapter's part into the variant of the adapter that `$value` holds.
macro_rules! map_engine {
    ($kind:ident => $target:ident, $value:expr, $engine:ident => $body:expr) => {
        match $value {
            $kind::Memory($engine) => $body.map($target::Memory),
            #[cfg(feature = "fjall")]
            $kind::Fjall($engine) => $body.map($target::Fjall),
            #[cfg(feature = "sqlite")]
            $kind::Sqlite($engine) => $body.map($target::Sqlite),
        }
    };
}

pub(crate) use {each_engine, map_engine, with_keyspace, with_pair};

#[derive(Clone)]
pub(crate) enum AnyEngine {
    Memory(crate::memory::Memory),
    #[cfg(feature = "fjall")]
    Fjall(crate::fjall::Fjall),
    #[cfg(feature = "sqlite")]
    Sqlite(crate::sqlite::Sqlite),
}

engine_enum!(
    #[derive(Clone)]
    AnyKeyspace,
    Keyspace
);
engine_enum!(
    #[derive(Clone)]
    AnySnapshot,
    Snapshot
);
engine_enum!(AnyTransaction, Transaction);
engine_enum!(AnyBatch, Batch);
