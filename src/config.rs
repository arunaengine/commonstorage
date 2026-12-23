// SPDX-License-Identifier: MIT OR Apache-2.0
//! Choices a caller makes when it opens a database or keyspace, and what a database is good at.

use std::path::Path;

use crate::error::{Error, ErrorKind, Result};

/// The one file that holds all rows of an SQLite database.
pub(crate) const SQLITE_FILE: &str = "database.sqlite";

/// The databases this crate has adapters for.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub enum DatabaseKind {
    /// Keeps rows in memory only.
    Memory,
    #[default]
    Fjall,
    Sqlite,
}

impl DatabaseKind {
    pub const DURABLE: &'static [Self] = &[Self::Fjall, Self::Sqlite];

    pub fn label(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Fjall => "fjall",
            Self::Sqlite => "sqlite",
        }
    }

    /// The file whose presence shows that a folder holds this database.
    fn marker(self) -> Option<&'static str> {
        match self {
            Self::Memory => None,
            Self::Fjall => Some("version"),
            Self::Sqlite => Some(SQLITE_FILE),
        }
    }

    /// Whether a file or folder of this name in its database folder belongs to the database. The
    /// folder may hold others, which a program that moves it has to look after.
    pub fn owns_file(self, name: &str) -> bool {
        match self {
            Self::Memory => false,
            Self::Fjall => {
                // Fjall takes every file with this ending for its log.
                let ending = Path::new(name).extension();
                matches!(name, "version" | "lock" | "keyspaces")
                    || ending.is_some_and(|ending| ending.eq_ignore_ascii_case("jnl"))
            }
            Self::Sqlite => {
                // A new file has another name until it is complete.
                let rest = name.strip_prefix(SQLITE_FILE);
                let rest = rest.map(|rest| rest.strip_prefix(".new").unwrap_or(rest));
                name == "lock" || matches!(rest, Some("" | "-wal" | "-shm" | "-journal"))
            }
        }
    }

    /// The durable database `folder` holds, if any. It creates and opens nothing.
    pub fn detect(folder: impl AsRef<Path>) -> Result<Option<Self>> {
        let folder = folder.as_ref();
        let mut found = None;
        for kind in Self::DURABLE {
            let Some(marker) = kind.marker() else {
                continue;
            };
            if !folder.join(marker).try_exists()? {
                continue;
            }
            if let Some(first) = found.replace(*kind) {
                let message = format!("{} holds a {first} and a {kind} database", folder.display());
                return Err(Error::new(ErrorKind::Mismatch, message));
            }
        }
        Ok(found)
    }
}

impl std::fmt::Display for DatabaseKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.label())
    }
}

/// Reads the name of a durable database, since a setting must not name one that forgets.
impl std::str::FromStr for DatabaseKind {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let name = value.trim();
        let known = |kind: &&Self| kind.label().eq_ignore_ascii_case(name);
        Self::DURABLE.iter().find(known).copied().ok_or_else(|| {
            let known: Vec<_> = Self::DURABLE.iter().map(|kind| kind.label()).collect();
            let message = format!("unknown database `{name}`, expected {}", known.join(" or "));
            Error::new(ErrorKind::Unsupported, message)
        })
    }
}

/// How far a commit or sync must have reached before it returns.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Durability {
    /// Handed to the operating system: survives a crash of the process, not a power loss.
    Buffer,
    /// On disk, without metadata that is not needed to read the data again.
    SyncData,
    /// On disk with all file metadata.
    SyncAll,
}

/// Limits and hints for a whole database. An adapter may ignore a hint.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct OpenOptions {
    /// Create the database when the folder holds none; otherwise opening it fails with `Missing`.
    pub create: bool,
    /// Refuse every write, new keyspace and upkeep, and create no database. Opening may still
    /// finish what a crash left.
    pub read_only: bool,
    /// Whether write transactions are used. Without them the database keeps no conflict records.
    pub transactions: bool,
    /// Memory for cached rows of the whole database, however many connections it has.
    pub cache_bytes: Option<u64>,
    /// Size of the write log above which the database writes rows to their final place.
    pub journal_bytes: Option<u64>,
    pub journal_compression: Compression,
    pub worker_threads: Option<usize>,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self {
            create: true,
            read_only: false,
            transactions: true,
            cache_bytes: None,
            journal_bytes: None,
            journal_compression: Compression::Standard,
            worker_threads: None,
        }
    }
}

impl OpenOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create(mut self, create: bool) -> Self {
        self.create = create;
        self
    }

    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn transactions(mut self, transactions: bool) -> Self {
        self.transactions = transactions;
        self
    }

    pub fn cache_bytes(mut self, bytes: u64) -> Self {
        self.cache_bytes = Some(bytes);
        self
    }

    pub fn journal_bytes(mut self, bytes: u64) -> Self {
        self.journal_bytes = Some(bytes);
        self
    }

    pub fn journal_compression(mut self, compression: Compression) -> Self {
        self.journal_compression = compression;
        self
    }

    pub fn worker_threads(mut self, threads: usize) -> Self {
        self.worker_threads = Some(threads);
        self
    }
}

/// Hints for a new keyspace. A database may ignore them; a stored keyspace keeps its own.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
#[non_exhaustive]
pub struct KeyspaceOptions {
    pub access: AccessPattern,
    pub compression: Compression,
    /// Bytes of new rows held in memory before they are written to their final place.
    pub buffer_bytes: Option<u64>,
    /// Bytes of rows that are read from disk together.
    pub block_bytes: Option<u32>,
    /// All rows are short, up to some 200 bytes of key and value.
    pub small_rows: bool,
    pub levels: Option<LevelShape>,
}

impl KeyspaceOptions {
    pub fn access(mut self, access: AccessPattern) -> Self {
        self.access = access;
        self
    }

    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    pub fn buffer_bytes(mut self, bytes: u64) -> Self {
        self.buffer_bytes = Some(bytes);
        self
    }

    pub fn block_bytes(mut self, bytes: u32) -> Self {
        self.block_bytes = Some(bytes);
        self
    }

    pub fn small_rows(mut self, small: bool) -> Self {
        self.small_rows = small;
        self
    }

    pub fn levels(mut self, levels: LevelShape) -> Self {
        self.levels = Some(levels);
        self
    }
}

/// Which reads a keyspace mostly serves.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AccessPattern {
    #[default]
    Mixed,
    /// Point reads of keys that usually exist.
    PresentKeys,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Compression {
    /// What the database does by default.
    #[default]
    Standard,
    Never,
    Always,
}

/// Shape of a log-structured tree. Databases of another kind ignore it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LevelShape {
    /// Tables the first level gathers before they are merged.
    pub first_tables: u8,
    pub table_bytes: u64,
    /// How many times larger each level is than the one above it.
    pub growth: f32,
}

/// What a database is good at. Callers choose a strategy by these facts, never by its name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub struct Strengths {
    /// A sync costs about as much as a commit without one, so nothing is gained by sharing it.
    pub cheap_syncs: bool,
    /// Deleted rows cost later scans little and not for long, so no compaction is needed.
    pub deletes_in_place: bool,
}

#[cfg(test)]
mod tests {
    use super::DatabaseKind;
    use crate::error::ErrorKind;

    #[test]
    fn setting_names_durable() {
        assert_eq!(
            " Fjall ".parse::<DatabaseKind>().unwrap(),
            DatabaseKind::Fjall
        );
        assert_eq!(
            "sqlite".parse::<DatabaseKind>().unwrap(),
            DatabaseKind::Sqlite
        );
        for name in ["memory", "", "postgres"] {
            let refused = name.parse::<DatabaseKind>().unwrap_err().to_string();
            assert!(refused.contains("fjall or sqlite"), "{refused}");
        }
    }

    #[test]
    fn owned_files_named() {
        let (fjall, sqlite) = (DatabaseKind::Fjall, DatabaseKind::Sqlite);
        for (name, owners) in [
            ("lock", [true, true]),
            ("version", [true, false]),
            ("keyspaces", [true, false]),
            ("17.jnl", [true, false]),
            ("notes.jnl", [true, false]),
            ("database.sqlite", [false, true]),
            ("database.sqlite-wal", [false, true]),
            ("database.sqlite.new-journal", [false, true]),
            ("database.sqlite.bak", [false, false]),
            ("git", [false, false]),
        ] {
            let found = [fjall.owns_file(name), sqlite.owns_file(name)];
            assert_eq!(found, owners, "{name}");
            assert!(!DatabaseKind::Memory.owns_file(name));
        }
    }

    #[test]
    fn mixed_folder_refused() {
        let folder = tempfile::tempdir().unwrap();
        assert_eq!(DatabaseKind::detect(folder.path()).unwrap(), None);
        std::fs::write(folder.path().join("database.sqlite"), "").unwrap();
        let found = DatabaseKind::detect(folder.path()).unwrap();
        assert_eq!(found, Some(DatabaseKind::Sqlite));
        std::fs::write(folder.path().join("version"), "").unwrap();
        let mixed = DatabaseKind::detect(folder.path()).unwrap_err();
        assert_eq!(mixed.kind(), ErrorKind::Mismatch);
    }
}
