// SPDX-License-Identifier: MIT OR Apache-2.0
//! The files of one database: their names, the lock, a new file, and the checks before a
//! stored one is used.

use std::fs::{File, TryLockError};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rusqlite::config::DbConfig;
use rusqlite::{Connection, OpenFlags};

use crate::config::SQLITE_FILE;
use crate::error::{Error, ErrorKind, Result};
use crate::sqlite::errors::named_error;
use crate::sqlite::journal::PAGE_BYTES;

const LOG_FILE: &str = "database.sqlite-wal";
const JOURNAL_FILE: &str = "database.sqlite-journal";
const NEW_FILE: &str = "database.sqlite.new";
const LOCK_FILE: &str = "lock";
const LOCK_TRIES: usize = 3;
/// Prepared statements that a reader keeps. Each keyspace has several, and preparing one again
/// takes longer than most reads.
const READER_STATEMENTS: usize = 512;
const LOCK_PAUSE: Duration = Duration::from_millis(100);
/// "CSTO" in the file header shows whose file it is.
const APPLICATION_ID: i32 = 0x4353_544F;
/// Number of the stored layout. A file with a higher one is not opened.
const LAYOUT: i32 = 2;
/// The write log is turned on last, so that the new file never needs one beside it.
const SCHEMA: &str = "
PRAGMA page_size=4096;
PRAGMA auto_vacuum=INCREMENTAL;
BEGIN IMMEDIATE;
CREATE TABLE database(id INTEGER PRIMARY KEY CHECK(id=0), sequence INTEGER NOT NULL);
INSERT INTO database VALUES(0,0);
CREATE TABLE keyspaces(
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  table_name TEXT NOT NULL,
  small_rows INTEGER NOT NULL);
CREATE TABLE log(id INTEGER PRIMARY KEY, sequence INTEGER NOT NULL, rows BLOB NOT NULL);
PRAGMA application_id=1129534543;
PRAGMA user_version=2;
COMMIT;
PRAGMA journal_mode=WAL;";
/// Brings a file of the first layout to the present one, which has blocks of rows.
const FIRST_LAYOUT: i32 = 1;
const ADD_BLOCKS: &str = "
BEGIN IMMEDIATE;
CREATE TABLE log(id INTEGER PRIMARY KEY, sequence INTEGER NOT NULL, rows BLOB NOT NULL);
PRAGMA user_version=2;
COMMIT;";
/// On Unix no other process may open the file meanwhile, and the index of the log stays in
/// memory. Windows has no such mode, so there only the lock file protects.
const FILE_SYSTEM: &str = if cfg!(windows) {
    "win32-longpath"
} else {
    "unix-excl"
};

/// The absolute paths of a database.
pub(crate) struct Files {
    folder: PathBuf,
    pub(crate) database: PathBuf,
}

/// What a connection is for, which decides its settings.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Role {
    Writer {
        cache_bytes: u64,
    },
    Reader,
    /// Copies the log into the database file.
    Copier,
}

impl Files {
    pub(crate) fn new(folder: &Path) -> Result<Self> {
        std::fs::create_dir_all(folder)?;
        // The process may change its folder while the database is open.
        let folder = std::path::absolute(folder)?;
        Ok(Self {
            database: folder.join(SQLITE_FILE),
            folder,
        })
    }

    /// Takes the lock of the folder, which also keeps out a second open in this process.
    pub(crate) fn lock(&self) -> Result<File> {
        let mut options = File::options();
        options.read(true).write(true).create(true).truncate(false);
        let file = options.open(self.folder.join(LOCK_FILE))?;
        let mut tries = 1;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(file),
                Err(TryLockError::Error(error)) => return Err(error.into()),
                Err(TryLockError::WouldBlock) if tries == LOCK_TRIES => {
                    let message = format!("{} is open already", self.folder.display());
                    return Err(Error::new(ErrorKind::Locked, message));
                }
                Err(TryLockError::WouldBlock) => std::thread::sleep(LOCK_PAUSE),
            }
            tries += 1;
        }
    }

    /// Creates the database if the folder has none. It is built under another name, so that a
    /// file under the right name is always complete.
    pub(crate) fn create_missing(&self) -> Result<()> {
        if self.database.try_exists()? {
            return Ok(());
        }
        for left in [LOG_FILE, JOURNAL_FILE] {
            let left = self.folder.join(left);
            let length = match left.metadata() {
                Ok(left) => left.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
                Err(error) => return Err(error.into()),
            };
            if length > 0 {
                // A new database would take its rows for its own.
                let message = format!("{} has lost its database", left.display());
                return Err(Error::new(ErrorKind::Damaged, message));
            }
        }
        let new = self.folder.join(NEW_FILE);
        // A journal that is left would be applied to the new file, so the journals go first.
        for ending in ["-journal", "-wal", ""] {
            let left = self.folder.join(format!("{NEW_FILE}{ending}"));
            if left.try_exists()? {
                std::fs::remove_file(left)?;
            }
        }
        let connection = open_file(&new, OpenFlags::SQLITE_OPEN_CREATE)?;
        connection.execute_batch(SCHEMA).map_err(named_error)?;
        connection
            .close()
            .map_err(|(_, error)| named_error(error))?;
        File::options().write(true).open(&new)?.sync_all()?;
        std::fs::rename(&new, &self.database)?;
        Ok(())
    }

    /// Opens the connection that writes, after checking that the file is one to write to.
    pub(crate) fn open_writer(&self, cache_bytes: u64) -> Result<Connection> {
        let opened = self.connect(Role::Writer { cache_bytes });
        let checked = opened.and_then(|connection| {
            check_identity(&connection)?;
            Ok(connection)
        });
        // SQLite calls a file of a newer format no database. No connection is open any more, so
        // reading the file takes no lock from one.
        match checked {
            Err(error) if error.kind() == ErrorKind::Damaged && self.has_newer_format() => {
                Err(Error::new(ErrorKind::Unsupported, error))
            }
            checked => checked,
        }
    }

    /// Opens a connection. Every one can write, since a file opened to be read only would take
    /// locks of its own and release those of all others.
    pub(crate) fn connect(&self, role: Role) -> Result<Connection> {
        let connection = open_file(&self.database, OpenFlags::empty())?;
        let (cache_bytes, statements, patience) = match role {
            Role::Writer { cache_bytes } => (cache_bytes, 256, Duration::from_secs(5)),
            Role::Reader => (2 << 20, READER_STATEMENTS, Duration::from_secs(5)),
            Role::Copier => (2 << 20, 8, Duration::from_millis(100)),
        };
        connection.set_prepared_statement_cache_capacity(statements);
        let set_up = || -> rusqlite::Result<()> {
            connection.busy_timeout(patience)?;
            // SQLite takes a negative size for a number of kilobytes.
            let cache = -i64::try_from(cache_bytes >> 10)
                .unwrap_or(i64::MAX)
                .min(i64::from(i32::MAX));
            for (name, value) in [
                ("cache_size", cache),
                ("temp_store", 2),
                ("synchronous", 1),
                ("fullfsync", 1),
                ("wal_autocheckpoint", 0),
                ("query_only", i64::from(role == Role::Reader)),
            ] {
                connection.pragma_update(None, name, value)?;
            }
            let keeps_log = !matches!(role, Role::Writer { .. });
            connection.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, keeps_log)?;
            Ok(())
        };
        set_up().map_err(named_error)?;
        Ok(connection)
    }

    /// Opens the database file beside SQLite, before any connection. This process loses the locks
    /// that SQLite holds when it is closed, so it has to outlive all connections.
    pub(crate) fn open_rows(&self) -> Result<File> {
        let file = File::options().read(true).write(true).open(&self.database);
        Ok(file?)
    }

    /// Opens the log beside SQLite, which holds no lock on it. The log exists once the writer
    /// has read something, and it stays the same file until the writer closes.
    pub(crate) fn open_log(&self) -> Result<File> {
        let log = File::options()
            .read(true)
            .write(true)
            .open(self.folder.join(LOG_FILE))?;
        // Makes the names of new files durable before the first commit.
        #[cfg(unix)]
        File::open(&self.folder)?.sync_all()?;
        Ok(log)
    }

    fn has_newer_format(&self) -> bool {
        let mut header = [0; 20];
        let read = File::open(&self.database).and_then(|mut file| file.read_exact(&mut header));
        read.is_ok() && header.starts_with(b"SQLite format 3\0") && header[19] > 2
    }
}

fn open_file(path: &Path, flags: OpenFlags) -> Result<Connection> {
    let flags = flags | OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    Connection::open_with_flags_and_vfs(path, flags, FILE_SYSTEM).map_err(named_error)
}

fn check_identity(connection: &Connection) -> Result<()> {
    let number =
        |name| -> Result<i32> { connection.pragma_query_one(None, name).map_err(named_error) };
    if number("application_id")? != APPLICATION_ID {
        let message = "the file was not made by this adapter";
        return Err(Error::new(ErrorKind::Damaged, message));
    }
    let layout = number("user_version")?;
    if layout != LAYOUT && layout != FIRST_LAYOUT {
        let kind = match layout > LAYOUT {
            true => ErrorKind::Unsupported,
            false => ErrorKind::Damaged,
        };
        let message = format!("the file has the layout {layout}, not {LAYOUT}");
        return Err(Error::new(kind, message));
    }
    let page = number("page_size")?;
    if page != PAGE_BYTES as i32 {
        let message = format!("the file has pages of {page} bytes, not {PAGE_BYTES}");
        return Err(Error::new(ErrorKind::Unsupported, message));
    }
    if connection.is_readonly("main").map_err(named_error)? {
        let message = "a newer SQLite wrote the file, and this one can only read it";
        return Err(Error::new(ErrorKind::Unsupported, message));
    }
    // Runs to the end of the statement, since the change is written only after its one row.
    let mode: String = connection
        .query_one("PRAGMA journal_mode=wal", [], |row| row.get(0))
        .map_err(named_error)?;
    if mode != "wal" {
        let message = format!("the file cannot use a write log, only {mode}");
        return Err(Error::new(ErrorKind::Unsupported, message));
    }
    if layout == FIRST_LAYOUT {
        connection.execute_batch(ADD_BLOCKS).map_err(named_error)?;
    }
    Ok(())
}
