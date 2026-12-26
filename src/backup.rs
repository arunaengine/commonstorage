// SPDX-License-Identifier: MIT OR Apache-2.0
//! Backups: a checked stream of keyspaces and files, and whole databases written to one and
//! restored from it.

use std::collections::HashSet;
use std::io::{BufReader, BufWriter, ErrorKind, Read, Write};
use std::path::Path;
use std::time::Duration;

use byteview::ByteView;

use crate::config::{DatabaseKind, Durability, KeyspaceOptions, OpenOptions};
use crate::database::Database;
use crate::error::Error;
use crate::hash::Hasher;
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
/// A field up to this length is read at once.
const SHORT_BYTES: u64 = 64 << 10;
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
/// options of their own but no rows, and nobody else may write to it meanwhile. The checksum comes last in a backup, so after an error the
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
    /// Names of all keyspaces so far, since a reader refuses a name that comes twice.
    names: HashSet<String>,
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
            hasher: Hasher::default(),
            created_unix_seconds,
            keyspace_count: 0,
            entry_count: 0,
            open_entries: None,
            names: HashSet::new(),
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
        if !self.names.insert(name.to_owned()) {
            return Err(BackupError::DuplicateKeyspace(name.to_owned()));
        }
        self.write_hashed(&[RECORD_BEGIN_KEYSPACE])?;
        self.write_prefixed(name.as_bytes())?;
        self.open_entries = Some(0);
        self.keyspace_count += 1;
        Ok(())
    }

    /// Writes one entry. The keys of a keyspace must differ: a restore keeps the last of two.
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

    /// Writes every keyspace of `db` as `snapshot` shows it, like [`Self::database`]. One that is
    /// younger than the snapshot comes out empty.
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
    /// with `/`. A `dir` that does not exist has no files. Paths `skip` accepts and entries that vanish meanwhile are left out. `hold` runs
    /// for each top level directory, and its value is kept while that directory is read.
    pub fn tree<G>(
        &mut self,
        dir: &Path,
        skip: fn(&str) -> bool,
        hold: impl Fn(&str) -> G,
    ) -> Result<(), BackupError> {
        // The process may change its folder while the files are read.
        let dir = std::path::absolute(dir)?;
        self.subtree(&dir, "", skip, Some(&hold))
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
            let path = format!("{relative}{name}");
            if skip(&path) {
                continue;
            }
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
        let checksum = self.hasher.finish();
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

/// Reads a backup record by record and refuses bad structure, wrong counts, a wrong checksum and
/// trailing bytes. It reads in small pieces, so give it a `BufReader`.
pub struct BackupReader<R: Read> {
    input: R,
    hasher: Hasher,
    created_unix_seconds: u64,
    seen_keyspaces: HashSet<String>,
    open_entries: Option<u64>,
    keyspace_count: u64,
    entry_count: u64,
    finished: bool,
}

impl<R: Read> BackupReader<R> {
    pub fn new(mut input: R) -> Result<Self, BackupError> {
        let mut magic = vec![0_u8; MAGIC.len()];
        input.read_exact(&mut magic)?;
        if magic.as_slice() != MAGIC {
            return Err(BackupError::InvalidMagic);
        }
        let version = u16::from_be_bytes(read_array(&mut input)?);
        if version != VERSION {
            return Err(BackupError::UnsupportedVersion(version));
        }
        let created_unix_seconds = u64::from_be_bytes(read_array(&mut input)?);
        Ok(Self {
            input,
            hasher: Hasher::default(),
            created_unix_seconds,
            seen_keyspaces: HashSet::new(),
            open_entries: None,
            keyspace_count: 0,
            entry_count: 0,
            finished: false,
        })
    }

    pub fn stats(&self) -> BackupStats {
        BackupStats {
            created_unix_seconds: self.created_unix_seconds,
            keyspace_count: self.keyspace_count,
            entry_count: self.entry_count,
        }
    }

    /// The next record, or `None` once the footer matched and no bytes follow it.
    pub fn next_record(&mut self) -> Result<Option<BackupRecord>, BackupError> {
        self.next_with(|_| Ok(None::<std::io::Sink>))
    }

    /// Like [`Self::next_record`], but when `sink` answers a writer for an entry's key, the value
    /// streams into it piece by piece and the returned entry holds an empty value.
    pub fn next_with<W: Write>(
        &mut self,
        sink: impl FnOnce(&[u8]) -> Result<Option<W>, BackupError>,
    ) -> Result<Option<BackupRecord>, BackupError> {
        if self.finished {
            return Ok(None);
        }
        let tag = match read_array::<1>(&mut self.input) {
            Ok([tag]) => tag,
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => {
                return Err(BackupError::InvalidStructure("missing footer record"));
            }
            Err(error) => return Err(error.into()),
        };
        match tag {
            RECORD_BEGIN_KEYSPACE => self.read_begin(tag).map(Some),
            RECORD_ENTRY => {
                let Some(count) = self.open_entries else {
                    return Err(BackupError::InvalidStructure(
                        "encountered an entry outside a keyspace section",
                    ));
                };
                self.hasher.update(&[tag]);
                let key = self.read_hashed_bytes(MAX_KEY_BYTES)?;
                let value = match sink(&key)? {
                    Some(mut out) => {
                        self.copy_hashed(&mut out)?;
                        // A writer with a buffer would hide a full disk when it drops.
                        out.flush()?;
                        Vec::new()
                    }
                    None => self.read_hashed_bytes(MAX_VALUE_BYTES)?,
                };
                self.open_entries = Some(count + 1);
                self.entry_count += 1;
                Ok(Some(BackupRecord::Entry { key, value }))
            }
            RECORD_END_KEYSPACE => {
                let Some(count) = self.open_entries.take() else {
                    return Err(BackupError::InvalidStructure(
                        "encountered end-of-keyspace outside a keyspace section",
                    ));
                };
                self.hasher.update(&[tag]);
                let expected = self.read_hashed_u64()?;
                if count != expected {
                    return Err(BackupError::InvalidStructure(
                        "keyspace entry count did not match the section footer",
                    ));
                }
                Ok(Some(BackupRecord::EndKeyspace))
            }
            RECORD_FOOTER => {
                self.read_footer()?;
                self.finished = true;
                Ok(None)
            }
            _ => Err(BackupError::InvalidStructure("unknown record tag")),
        }
    }

    /// Restores the files of the keyspace that just began into `root` and reads up to its end, as
    /// [`BackupWriter::tree`] wrote them. Each file is synced, the folders are not:
    /// [`Staging::publish`] does that.
    ///
    /// `root` must be new or empty, since links in it could lead elsewhere. A path that leaves it
    /// is refused, and so is one `accept` does not take. No file is replaced.
    pub fn tree(&mut self, root: &Path, accept: impl Fn(&str) -> bool) -> Result<(), BackupError> {
        if self.open_entries.is_none() {
            return Err(BackupError::InvalidStructure("no keyspace is open"));
        }
        // The process may change its folder while the files are written.
        let root = &std::path::absolute(root)?;
        std::fs::create_dir_all(root)?;
        if std::fs::read_dir(root)?.next().is_some() {
            let message = format!("{} is not empty", root.display());
            return Err(std::io::Error::new(ErrorKind::AlreadyExists, message).into());
        }
        loop {
            let mut value = None;
            let record = self.next_with(|key| {
                let created = TreeValue::create(root, key, &accept)?;
                Ok(Some(value.insert(created)))
            })?;
            // Through the handle that wrote, since Windows syncs no file opened to be read.
            if let Some(TreeValue::File(file)) = value {
                file.sync_all()?;
            }
            if record == Some(BackupRecord::EndKeyspace) {
                return Ok(());
            }
        }
    }

    fn read_begin(&mut self, tag: u8) -> Result<BackupRecord, BackupError> {
        if self.open_entries.is_some() {
            return Err(BackupError::InvalidStructure(
                "encountered a new keyspace before closing the previous keyspace",
            ));
        }
        self.hasher.update(&[tag]);
        let name = String::from_utf8(self.read_hashed_bytes(MAX_NAME_BYTES)?)
            .map_err(|_| BackupError::InvalidKeyspaceName)?;
        if !self.seen_keyspaces.insert(name.clone()) {
            return Err(BackupError::DuplicateKeyspace(name));
        }
        self.open_entries = Some(0);
        self.keyspace_count += 1;
        Ok(BackupRecord::Keyspace(name))
    }

    fn read_footer(&mut self) -> Result<(), BackupError> {
        if self.open_entries.is_some() {
            return Err(BackupError::InvalidStructure(
                "encountered footer before closing the active keyspace",
            ));
        }
        let keyspace_count = u64::from_be_bytes(read_array(&mut self.input)?);
        let entry_count = u64::from_be_bytes(read_array(&mut self.input)?);
        let checksum: [u8; 32] = read_array(&mut self.input)?;
        if self.keyspace_count != keyspace_count {
            return Err(BackupError::InvalidStructure(
                "keyspace count did not match the footer",
            ));
        }
        if self.entry_count != entry_count {
            return Err(BackupError::InvalidStructure(
                "entry count did not match the footer",
            ));
        }
        if std::mem::take(&mut self.hasher).finish() != checksum {
            return Err(BackupError::ChecksumMismatch);
        }
        let mut trailing = [0_u8; 1];
        match self.input.read(&mut trailing)? {
            0 => Ok(()),
            _ => Err(BackupError::InvalidStructure(
                "the backup has trailing bytes after the footer",
            )),
        }
    }

    fn read_hashed_u64(&mut self) -> Result<u64, BackupError> {
        let bytes = read_array(&mut self.input)?;
        self.hasher.update(&bytes);
        Ok(u64::from_be_bytes(bytes))
    }

    /// Reads a length-prefixed field of at most `limit` bytes, refused at its length prefix;
    /// memory grows with the bytes that arrive, never with the length a corrupt stream claims.
    fn read_hashed_bytes(&mut self, limit: u64) -> Result<Vec<u8>, BackupError> {
        let len = self.read_hashed_u64()?;
        if len > limit {
            return Err(BackupError::InvalidStructure(
                "a field is longer than the format allows",
            ));
        }
        let mut bytes = Vec::new();
        if len <= SHORT_BYTES {
            bytes.resize(len as usize, 0);
            self.input
                .read_exact(&mut bytes)
                .map_err(|error| match error.kind() {
                    ErrorKind::UnexpectedEof => cut_field(),
                    _ => error.into(),
                })?;
        } else if (&mut self.input).take(len).read_to_end(&mut bytes)? as u64 != len {
            return Err(cut_field());
        }
        self.hasher.update(&bytes);
        Ok(bytes)
    }

    fn copy_hashed(&mut self, out: &mut impl Write) -> Result<(), BackupError> {
        let len = self.read_hashed_u64()?;
        let mut out = Hashed {
            out,
            hasher: &mut self.hasher,
        };
        if std::io::copy(&mut (&mut self.input).take(len), &mut out)? != len {
            return Err(cut_field());
        }
        Ok(())
    }
}

/// Refuses to write what the reader would refuse to read.
fn check_length(bytes: &[u8], limit: u64) -> Result<(), BackupError> {
    match bytes.len() as u64 > limit {
        true => Err(BackupError::InvalidStructure(
            "a name or key is longer than the format allows",
        )),
        false => Ok(()),
    }
}

fn cut_field() -> BackupError {
    std::io::Error::new(
        ErrorKind::UnexpectedEof,
        "a field of the backup ended early",
    )
    .into()
}

fn read_array<const N: usize>(input: &mut impl Read) -> Result<[u8; N], std::io::Error> {
    let mut bytes = [0_u8; N];
    input.read_exact(&mut bytes)?;
    Ok(bytes)
}

#[cfg(unix)]
fn file_identity(metadata: &std::fs::Metadata) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (metadata.dev(), metadata.ino())
}

#[cfg(test)]
mod tests {
    use super::{
        BackupError, BackupReader, BackupRecord, BackupWriter, consistent_snapshots, same_instant,
    };
    use crate::{Database, KeyspaceOptions};

    fn sample_backup() -> Vec<u8> {
        let mut writer = BackupWriter::new(Vec::new(), 7).unwrap();
        writer.begin_keyspace("a").unwrap();
        writer.entry(b"k1", b"v1").unwrap();
        writer.entry(b"k2", b"v2").unwrap();
        writer.end_keyspace().unwrap();
        writer.finish().unwrap().0
    }

    fn read_all(bytes: &[u8]) -> Result<Vec<BackupRecord>, BackupError> {
        let mut reader = BackupReader::new(bytes)?;
        let mut records = Vec::new();
        while let Some(record) = reader.next_record()? {
            records.push(record);
        }
        Ok(records)
    }

    #[test]
    fn streamed_entry_matches() {
        let mut writer = BackupWriter::new(Vec::new(), 7).unwrap();
        writer.begin_keyspace("a").unwrap();
        writer.entry_from(b"k1", 2, &b"v1"[..]).unwrap();
        writer.entry(b"k2", b"v2").unwrap();
        writer.end_keyspace().unwrap();
        assert_eq!(writer.finish().unwrap().0, sample_backup());
        let mut writer = BackupWriter::new(Vec::new(), 7).unwrap();
        writer.begin_keyspace("a").unwrap();
        let Err(BackupError::Io(early)) = writer.entry_from(b"k1", 3, &b"v1"[..]) else {
            panic!("a short source fails the entry");
        };
        assert_eq!(early.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn streams_entry_value() {
        let bytes = sample_backup();
        let mut reader = BackupReader::new(&bytes[..]).unwrap();
        let mut sunk = Vec::new();
        let mut records = Vec::new();
        while let Some(record) = reader
            .next_with(|key| Ok((key == b"k2").then_some(&mut sunk)))
            .unwrap()
        {
            records.push(record);
        }
        let streamed = BackupRecord::Entry {
            key: b"k2".to_vec(),
            value: Vec::new(),
        };
        assert_eq!(records[2], streamed);
        assert_eq!(sunk, b"v2");
    }

    /// A value that is lost when its writer empties its buffer fails the entry.
    #[test]
    fn full_sink_noticed() {
        struct Full;
        impl std::io::Write for Full {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::StorageFull.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let bytes = sample_backup();
        let mut reader = BackupReader::new(&bytes[..]).unwrap();
        reader.next_record().unwrap();
        let entry = reader.next_with(|_| Ok(Some(std::io::BufWriter::new(Full))));
        assert!(matches!(entry, Err(BackupError::Io(error))
            if error.kind() == std::io::ErrorKind::StorageFull));
    }

    /// A reader refuses a name that comes twice, so the writer does too.
    #[test]
    fn repeated_name_refused() {
        let database = Database::memory();
        database
            .keyspace("items", KeyspaceOptions::default())
            .unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.database(&database, "main/").unwrap();
        let repeated = writer.database(&database, "main/");
        assert!(matches!(repeated, Err(BackupError::DuplicateKeyspace(name))
            if name == "main/items"));
        writer.database(&database, "other/").unwrap();
        assert_eq!(read_all(&writer.finish().unwrap().0).unwrap().len(), 4);
    }

    /// The writer refuses a name and a key that the reader refuses at their length.
    #[test]
    fn long_names_refused() {
        let mut writer = BackupWriter::new(Vec::new(), 7).unwrap();
        let long = writer.begin_keyspace(&"k".repeat(513));
        assert!(matches!(long, Err(BackupError::InvalidStructure(_))));
        writer.begin_keyspace(&"k".repeat(512)).unwrap();
        let long = writer.entry(&[b'k'; 65_536], b"value");
        assert!(matches!(long, Err(BackupError::InvalidStructure(_))));
        writer.entry(&[b'k'; 65_535], b"value").unwrap();
        writer.end_keyspace().unwrap();
        assert_eq!(read_all(&writer.finish().unwrap().0).unwrap().len(), 3);

        let mut bytes = sample_backup()[..27].to_vec();
        bytes.push(1);
        bytes.extend_from_slice(&513_u64.to_be_bytes());
        bytes.extend_from_slice(&[b'k'; 513]);
        let refused = read_all(&bytes);
        assert!(matches!(refused, Err(BackupError::InvalidStructure(_))));
    }

    /// A length within the limit with fewer bytes behind it than it claims.
    #[test]
    fn claimed_length_bounded() {
        let mut bytes = sample_backup()[..27].to_vec();
        bytes.push(1);
        bytes.extend_from_slice(&200_u64.to_be_bytes());
        bytes.extend_from_slice(b"ab");
        assert!(matches!(read_all(&bytes), Err(BackupError::Io(_))));
    }

    #[test]
    fn crossed_cut_noticed() {
        let (first, second) = (Database::memory(), Database::memory());
        let keyspace = second.keyspace("items", KeyspaceOptions::default());
        let keyspace = keyspace.unwrap();
        keyspace.insert("old", "value").unwrap();
        let databases = [&first, &second];

        let snapshots = consistent_snapshots(&databases).unwrap();
        assert!(same_instant(&databases, &snapshots).unwrap());
        keyspace.insert("new", "value").unwrap();
        assert!(!same_instant(&databases, &snapshots).unwrap());

        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.database_at(&second, &snapshots[1], "main/").unwrap();
        let expected = [
            BackupRecord::Keyspace("main/items".to_string()),
            BackupRecord::Entry {
                key: b"old".to_vec(),
                value: b"value".to_vec(),
            },
            BackupRecord::EndKeyspace,
        ];
        assert_eq!(read_all(&writer.finish().unwrap().0).unwrap(), expected);
    }

    #[test]
    fn writes_file_tree() {
        let folder = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(folder.path().join("b/empty")).unwrap();
        std::fs::write(folder.path().join("b/file"), "inner").unwrap();
        std::fs::write(folder.path().join("b/file.lock"), "skipped").unwrap();
        std::fs::write(folder.path().join("a"), "outer").unwrap();
        // The path tells it from the file of the same name in `b`.
        std::fs::write(folder.path().join("file"), "skipped").unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace("files").unwrap();
        let skip = |path: &str| path.ends_with(".lock") || path == "file";
        writer.tree(folder.path(), skip, |_| ()).unwrap();
        writer.end_keyspace().unwrap();
        let mut entries = Vec::new();
        for record in read_all(&writer.finish().unwrap().0).unwrap() {
            if let BackupRecord::Entry { key, value } = record {
                let text = |bytes| String::from_utf8(bytes).unwrap();
                entries.push((text(key), text(value)));
            }
        }
        let expected = [
            ("a", "outer"),
            ("b/", ""),
            ("b/empty/", ""),
            ("b/file", "inner"),
        ];
        assert_eq!(
            entries,
            expected.map(|(key, value)| (key.to_string(), value.to_string()))
        );
    }

    #[cfg(unix)]
    #[test]
    fn tree_refuses_links() {
        let folder = tempfile::tempdir().unwrap();
        let kept = folder.path().join("kept");
        std::fs::write(&kept, "ok").unwrap();
        std::os::unix::fs::symlink(&kept, folder.path().join("link")).unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace("files").unwrap();
        let refused = writer.tree(folder.path(), |_| false, |_| ());
        let Err(BackupError::Io(error)) = refused else {
            panic!("a link must not be left out silently");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn tree_needs_text() {
        use std::os::unix::ffi::OsStringExt;

        let folder = tempfile::tempdir().unwrap();
        let name = std::ffi::OsString::from_vec(vec![b'b', b'a', b'd', 0xff]);
        std::fs::write(folder.path().join(name), "ok").unwrap();
        let mut writer = BackupWriter::new(Vec::new(), 1).unwrap();
        writer.begin_keyspace("files").unwrap();
        let refused = writer.tree(folder.path(), |_| false, |_| ());
        let Err(BackupError::Io(error)) = refused else {
            panic!("a name without text must fail the backup");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    }
}
