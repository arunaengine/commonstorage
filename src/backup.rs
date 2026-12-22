// SPDX-License-Identifier: MIT OR Apache-2.0
//! Backups: a checked stream of keyspaces and files, and whole databases written to one and
//! restored from it.

use std::collections::HashSet;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::Path;
use std::time::Duration;

use blake3::Hasher;
use byteview::ByteView;

use crate::config::{DatabaseKind, Durability, KeyspaceOptions, OpenOptions};
use crate::database::Database;
use crate::error::Error;
use crate::keyspace::Keyspace;
use crate::read::{Readable, Snapshot};
use crate::staging::Staging;
use crate::tree::TreeValue;
use crate::write::WriteBatch;

/// Old backups must stay readable, so neither of these two ever changes.
const MAGIC: &[u8] = b"ARUNA_DB_SNAPSHOT";
const VERSION: u16 = 1;
const RECORD_BEGIN_KEYSPACE: u8 = 1;
const RECORD_ENTRY: u8 = 2;
const RECORD_END_KEYSPACE: u8 = 3;
const RECORD_FOOTER: u8 = 4;
/// The longest name of a section: a prefix and a keyspace name of up to 255 bytes.
const MAX_NAME_BYTES: u64 = 512;
const MAX_KEY_BYTES: u64 = u16::MAX as u64;
/// The longest value that is read into memory. One that streams into a writer has no limit.
const MAX_VALUE_BYTES: u64 = u32::MAX as u64;
/// Tries and pause between tries to open snapshots of several databases at one instant.
const CUT_ATTEMPTS: u32 = 1_000;
const CUT_PAUSE: Duration = Duration::from_millis(1);
/// Rows and bytes one batch of a [`RowWriter`] gathers before it commits.
const BATCH_ROWS: usize = 1_000;
const BATCH_BYTES: usize = 16 << 20;

/// Writes all rows of `database` to `out`, as one snapshot shows them. It may keep serving
/// writes. The caller syncs the file behind `out`.
pub fn backup_database(
    database: &Database,
    out: impl Write,
    created_unix_seconds: u64,
) -> Result<BackupStats, BackupError> {
    let mut writer = BackupWriter::new(BufWriter::new(out), created_unix_seconds)?;
    writer.database(database, "")?;
    Ok(writer.finish()?.1)
}

/// Restores a backup into a database of `kind` in the new folder `folder`, which appears only
/// once the whole backup was read, matched its checksum and is on disk.
pub fn restore_database(
    input: impl Read,
    folder: impl AsRef<Path>,
    kind: DatabaseKind,
) -> Result<BackupStats, BackupError> {
    let staging = Staging::for_database(folder.as_ref(), kind)?;
    let options = OpenOptions::new().transactions(false);
    let database = Database::open(kind, staging.folder(), options)?;
    let stats = restore_rows(input, &database)?;
    // Windows moves no folder with open files.
    drop(database);
    staging.publish()?;
    Ok(stats)
}

/// Restores a backup into an open database and syncs it. The database may have keyspaces with
/// options of their own but no rows. The checksum comes last in a backup, so after an error the
/// database holds rows that nothing vouches for.
pub fn restore_rows(input: impl Read, database: &Database) -> Result<BackupStats, BackupError> {
    check_empty(database)?;
    let mut reader = BackupReader::new(BufReader::new(input))?;
    let mut writer = None;
    while let Some(record) = reader.next_record()? {
        match record {
            BackupRecord::Keyspace(name) => {
                let keyspace = database.keyspace(&name, KeyspaceOptions::default())?;
                writer = Some(RowWriter::new(database, keyspace));
            }
            BackupRecord::Entry { key, value } => {
                if let Some(writer) = &mut writer {
                    writer.insert(key, value)?;
                }
            }
            BackupRecord::EndKeyspace => {
                if let Some(writer) = writer.take() {
                    writer.finish()?;
                }
            }
        }
    }
    database.sync(Durability::SyncAll)?;
    Ok(reader.stats())
}

/// Refuses a database with rows, which a restore or copy would mix with others.
pub(crate) fn check_empty(database: &Database) -> crate::error::Result<()> {
    for name in database.keyspace_names()? {
        let keyspace = database.keyspace(&name, KeyspaceOptions::default())?;
        if !keyspace.is_empty()? {
            let message = format!("keyspace {name} of the target holds rows already");
            return Err(Error::new(crate::error::ErrorKind::Invalid, message));
        }
    }
    Ok(())
}

/// What a backup holds.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackupStats {
    /// When the backup was made, as its writer said.
    pub created_unix_seconds: u64,
    pub keyspace_count: u64,
    pub entry_count: u64,
}

/// Why a backup could not be written, read or restored.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BackupError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Database(#[from] Error),
    #[error("the file is no backup")]
    InvalidMagic,
    #[error("unsupported backup version: {0}")]
    UnsupportedVersion(u16),
    #[error("invalid backup structure: {0}")]
    InvalidStructure(&'static str),
    #[error("duplicate keyspace in backup: {0}")]
    DuplicateKeyspace(String),
    #[error("the backup does not match its checksum")]
    ChecksumMismatch,
    #[error("the backup has a keyspace name that is no UTF-8")]
    InvalidKeyspaceName,
    #[error("the databases kept changing while their snapshots were opened")]
    BusyDatabases,
}

/// One record of a backup, in the order of the stream.
#[derive(Debug, Eq, PartialEq)]
pub enum BackupRecord {
    Keyspace(String),
    Entry { key: Vec<u8>, value: Vec<u8> },
    EndKeyspace,
}

/// Writes a backup: a section of entries for each keyspace, then a footer with counts and a
/// BLAKE3 checksum over all sections. It writes in small pieces, so give it a `BufWriter`.
pub struct BackupWriter<W: Write> {
    out: W,
    hasher: Hasher,
    created_unix_seconds: u64,
    keyspace_count: u64,
    entry_count: u64,
    open_entries: Option<u64>,
    #[cfg(unix)]
    output_id: Option<(u64, u64)>,
}

impl<W: Write> BackupWriter<W> {
    pub fn new(mut out: W, created_unix_seconds: u64) -> Result<Self, BackupError> {
        out.write_all(MAGIC)?;
        out.write_all(&VERSION.to_be_bytes())?;
        out.write_all(&created_unix_seconds.to_be_bytes())?;
        Ok(Self {
            out,
            hasher: Hasher::new(),
            created_unix_seconds,
            keyspace_count: 0,
            entry_count: 0,
            open_entries: None,
            #[cfg(unix)]
            output_id: None,
        })
    }

    /// Records the output file's filesystem identity so `tree` aborts if a captured path
    /// resolves to the growing archive itself, such as through a bind mount or hard link.
    pub fn exclude_output(&mut self, metadata: &std::fs::Metadata) {
        #[cfg(unix)]
        {
            self.output_id = Some(file_identity(metadata));
        }
        #[cfg(not(unix))]
        let _ = metadata;
    }

    pub fn begin_keyspace(&mut self, name: &str) -> Result<(), BackupError> {
        if self.open_entries.is_some() {
            return Err(BackupError::InvalidStructure(
                "began a keyspace before closing the previous keyspace",
            ));
        }
        check_length(name.as_bytes(), MAX_NAME_BYTES)?;
        self.write_hashed(&[RECORD_BEGIN_KEYSPACE])?;
        self.write_prefixed(name.as_bytes())?;
        self.open_entries = Some(0);
        self.keyspace_count += 1;
        Ok(())
    }

    pub fn entry(&mut self, key: &[u8], value: &[u8]) -> Result<(), BackupError> {
        self.open_entry(key)?;
        self.write_prefixed(value)?;
        self.count_entry();
        Ok(())
    }

    /// Writes an entry whose `len` value bytes are copied from `value` piece by piece, so a
    /// large value is never held whole. A source that ends early fails the entry.
    pub fn entry_from(
        &mut self,
        key: &[u8],
        len: u64,
        value: impl Read,
    ) -> Result<(), BackupError> {
        self.open_entry(key)?;
        self.write_hashed(&len.to_be_bytes())?;
        let mut out = Hashed {
            out: &mut self.out,
            hasher: &mut self.hasher,
        };
        if std::io::copy(&mut value.take(len), &mut out)? != len {
            let early = std::io::Error::new(ErrorKind::UnexpectedEof, "an entry value ended early");
            return Err(early.into());
        }
        self.count_entry();
        Ok(())
    }

    fn open_entry(&mut self, key: &[u8]) -> Result<(), BackupError> {
        if self.open_entries.is_none() {
            return Err(BackupError::InvalidStructure(
                "wrote an entry outside a keyspace section",
            ));
        }
        check_length(key, MAX_KEY_BYTES)?;
        self.write_hashed(&[RECORD_ENTRY])?;
        self.write_prefixed(key)
    }

    fn count_entry(&mut self) {
        self.open_entries = self.open_entries.map(|count| count + 1);
        self.entry_count += 1;
    }

    pub fn end_keyspace(&mut self) -> Result<(), BackupError> {
        let Some(entry_count) = self.open_entries.take() else {
            return Err(BackupError::InvalidStructure(
                "ended a keyspace outside a keyspace section",
            ));
        };
        self.write_hashed(&[RECORD_END_KEYSPACE])?;
        self.write_hashed(&entry_count.to_be_bytes())
    }

    /// Writes every keyspace of `db` from one read snapshot, sorted by name and each name
    /// prefixed with `prefix`. The database may keep serving writes meanwhile.
    pub fn database(&mut self, db: &Database, prefix: &str) -> Result<(), BackupError> {
        self.database_at(db, &db.snapshot(), prefix)
    }

    /// Writes every keyspace of `db` as `snapshot` shows it, like [`Self::database`].
    pub fn database_at(
        &mut self,
        db: &Database,
        snapshot: &Snapshot,
        prefix: &str,
    ) -> Result<(), BackupError> {
        for name in db.keyspace_names()? {
            let keyspace = db.keyspace(&name, KeyspaceOptions::default())?;
            self.begin_keyspace(&format!("{prefix}{name}"))?;
            for entry in snapshot.iter(&keyspace) {
                let (key, value) = entry.into_inner()?;
                self.entry(&key, &value)?;
            }
            self.end_keyspace()?;
        }
        Ok(())
    }

    /// Writes the files below `dir` in name order, keyed by relative path; a directory's key ends
    /// with `/`. Names `skip` accepts and entries that vanish meanwhile are left out. `hold` runs
    /// for each top level directory, and its value is kept while that directory is read.
    pub fn tree<G>(
        &mut self,
        dir: &Path,
        skip: fn(&str) -> bool,
        hold: impl Fn(&str) -> G,
    ) -> Result<(), BackupError> {
        self.subtree(dir, "", skip, Some(&hold))
    }

    fn subtree<G>(
        &mut self,
        dir: &Path,
        relative: &str,
        skip: fn(&str) -> bool,
        hold: Option<&dyn Fn(&str) -> G>,
    ) -> Result<(), BackupError> {
        let mut entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries.collect::<Result<Vec<_>, _>>()?,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                return Err(std::io::Error::new(
                    ErrorKind::InvalidData,
                    format!("non UTF-8 path {} in backup tree", entry.path().display()),
                )
                .into());
            };
            if skip(&name) {
                continue;
            }
            let path = format!("{relative}{name}");
            let file_type = match entry.file_type() {
                Ok(file_type) => file_type,
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if file_type.is_dir() {
                let _held = hold.map(|hold| hold(&name));
                self.entry(format!("{path}/").as_bytes(), &[])?;
                self.subtree::<G>(&entry.path(), &format!("{path}/"), skip, None)?;
            } else if file_type.is_file() {
                let file = match std::fs::File::open(entry.path()) {
                    Ok(file) => file,
                    Err(error) if error.kind() == ErrorKind::NotFound => continue,
                    Err(error) => return Err(error.into()),
                };
                let metadata = file.metadata()?;
                #[cfg(unix)]
                if self.output_id == Some(file_identity(&metadata)) {
                    return Err(std::io::Error::new(
                        ErrorKind::InvalidInput,
                        format!(
                            "backup output file {} lies inside captured tree",
                            entry.path().display()
                        ),
                    )
                    .into());
                }
                self.entry_from(path.as_bytes(), metadata.len(), file)?;
            } else {
                return Err(std::io::Error::new(
                    ErrorKind::Unsupported,
                    format!(
                        "unsupported entry {} in backup tree",
                        entry.path().display()
                    ),
                )
                .into());
            }
        }
        Ok(())
    }

    /// Writes the footer and returns the flushed output with the stream totals.
    pub fn finish(mut self) -> Result<(W, BackupStats), BackupError> {
        if self.open_entries.is_some() {
            return Err(BackupError::InvalidStructure(
                "finished before closing the active keyspace",
            ));
        }
        let checksum = *self.hasher.finalize().as_bytes();
        self.out.write_all(&[RECORD_FOOTER])?;
        self.out.write_all(&self.keyspace_count.to_be_bytes())?;
        self.out.write_all(&self.entry_count.to_be_bytes())?;
        self.out.write_all(&checksum)?;
        self.out.flush()?;
        let stats = BackupStats {
            created_unix_seconds: self.created_unix_seconds,
            keyspace_count: self.keyspace_count,
            entry_count: self.entry_count,
        };
        Ok((self.out, stats))
    }

    fn write_hashed(&mut self, bytes: &[u8]) -> Result<(), BackupError> {
        self.out.write_all(bytes)?;
        self.hasher.update(bytes);
        Ok(())
    }

    fn write_prefixed(&mut self, bytes: &[u8]) -> Result<(), BackupError> {
        self.write_hashed(&(bytes.len() as u64).to_be_bytes())?;
        self.write_hashed(bytes)
    }
}

/// Writes to the output and the checksum together.
struct Hashed<'a, W> {
    out: &'a mut W,
    hasher: &'a mut Hasher,
}

impl<W: Write> Write for Hashed<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.out.write(bytes)?;
        self.hasher.update(&bytes[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.out.flush()
    }
}

/// Opens one read snapshot per database, all showing the same instant. Writers go on
/// meanwhile, so a try that a commit crossed is dropped and repeated.
pub fn consistent_snapshots(databases: &[&Database]) -> Result<Vec<Snapshot>, BackupError> {
    for _ in 0..CUT_ATTEMPTS {
        let snapshots: Vec<Snapshot> = databases.iter().map(|db| db.snapshot()).collect();
        if same_instant(databases, &snapshots)? {
            return Ok(snapshots);
        }
        std::thread::sleep(CUT_PAUSE);
    }
    Err(BackupError::BusyDatabases)
}

/// Each commit raises the sequence, so a database that still has its snapshot's sequence has
/// shown no commit since the snapshot was opened.
fn same_instant(databases: &[&Database], snapshots: &[Snapshot]) -> Result<bool, BackupError> {
    for (db, snapshot) in databases.iter().zip(snapshots) {
        if db.sequence()? != snapshot.sequence() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Writes many rows to one keyspace in batches of bounded rows and bytes. Rows of the last batch
/// are lost without [`Self::finish`].
#[must_use = "the last rows are written by `finish`"]
pub struct RowWriter {
    database: Database,
    keyspace: Keyspace,
    batch: Option<WriteBatch>,
    batch_bytes: usize,
}

impl RowWriter {
    pub fn new(database: &Database, keyspace: Keyspace) -> Self {
        Self {
            database: database.clone(),
            keyspace,
            batch: None,
            batch_bytes: 0,
        }
    }

    pub fn insert(
        &mut self,
        key: impl Into<ByteView>,
        value: impl Into<ByteView>,
    ) -> crate::error::Result<()> {
        let (key, value) = (key.into(), value.into());
        let batch = self.batch.get_or_insert_with(|| self.database.batch());
        self.batch_bytes += key.len() + value.len();
        batch.insert(&self.keyspace, key, value);
        match batch.len() >= BATCH_ROWS || self.batch_bytes >= BATCH_BYTES {
            true => self.commit(),
            false => Ok(()),
        }
    }

    /// Commits the last rows with [`Durability::Buffer`], as all before.
    pub fn finish(mut self) -> crate::error::Result<()> {
        self.commit()
    }

    fn commit(&mut self) -> crate::error::Result<()> {
        self.batch_bytes = 0;
        self.batch.take().map_or(Ok(()), WriteBatch::commit)
    }
}
