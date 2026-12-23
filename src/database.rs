// SPDX-License-Identifier: MIT OR Apache-2.0
//! Opens a database and hands out its keyspaces, snapshots, batches and transactions.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};

use crate::config::{DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Strengths};
use crate::engine::{
    AnyBatch, AnyEngine, AnyKeyspace, AnySnapshot, AnyTransaction, Engine, each_engine, map_engine,
};
use crate::error::{Error, ErrorKind, Result};
use crate::keyspace::Keyspace;
use crate::memory::Memory;
use crate::read::Snapshot;
use crate::sync::SyncGate;
use crate::write::{WriteBatch, WriteTransaction};

/// The longest keyspace name, in bytes.
const NAME_BYTES: usize = 255;
/// The highest sequence a copy may start with. Fjall uses only 63 bits.
const LAST_START: u64 = 1 << 62;
/// Number of the last database this process opened.
static LAST_ID: AtomicU64 = AtomicU64::new(0);

/// An open database. Clones share it, and it closes when the last clone and keyspace drop.
#[derive(Clone)]
pub struct Database(Arc<Shared>);

/// State every handle of one open database shares.
pub(crate) struct Shared {
    engine: AnyEngine,
    id: u64,
    kind: DatabaseKind,
    path: Option<PathBuf>,
    read_only: bool,
    transactions: bool,
    /// Latched by the first commit or sync with an unknown outcome.
    refused: AtomicBool,
    /// Set once no commit runs any more, and before anything is closed.
    closed: AtomicBool,
    /// What the first close returned.
    ending: OnceLock<Result<()>>,
    /// Held by commits of sorted rows, which wait for their turn with a part of the database in
    /// use. A close waits for them before it takes the turn.
    sorting: RwLock<()>,
    data_syncs: SyncGate,
    full_syncs: SyncGate,
    /// Durable commits and syncs that ran.
    sync_count: AtomicU64,
    #[cfg(feature = "test-hooks")]
    failure: std::sync::Mutex<Option<(Failure, Error)>>,
}

/// Whether an injected failure hides a change that did not happen or one that did.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    BeforeChange,
    AfterChange,
    /// The database itself knows that nothing changed.
    Unapplied,
    /// The thread that runs the change panics before it.
    Panic,
}

/// Refuses all later changes when it drops, also by a panic within a change.
struct Unknown<'a>(&'a AtomicBool);

impl Drop for Unknown<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Database {
    /// Opens the database of `kind` in `folder`, which must not hold a database of another kind.
    pub fn open(
        kind: DatabaseKind,
        folder: impl AsRef<Path>,
        options: OpenOptions,
    ) -> Result<Self> {
        let folder = folder.as_ref();
        if kind == DatabaseKind::Memory {
            return Ok(Self::with_engine(memory_engine(), kind, None, &options));
        }
        let found = DatabaseKind::detect(folder)?;
        match found {
            Some(found) if found != kind => {
                let message = format!("{} holds a {found} database", folder.display());
                return Err(Error::new(ErrorKind::Mismatch, message));
            }
            None if !options.create || options.read_only => {
                let message = format!("{} holds no database", folder.display());
                return Err(Error::new(ErrorKind::Missing, message));
            }
            _ => {}
        }
        if found.is_none() {
            create_folder(folder)?;
        }
        let engine = durable_engine(kind, folder, &options)?;
        Ok(Self::with_engine(
            engine,
            kind,
            Some(folder.to_path_buf()),
            &options,
        ))
    }

    /// Opens whatever durable database `folder` holds and never creates one.
    pub fn open_existing(folder: impl AsRef<Path>, options: OpenOptions) -> Result<Self> {
        let folder = folder.as_ref();
        let kind = DatabaseKind::detect(folder)?.unwrap_or_default();
        Self::open(kind, folder, options.create(false))
    }

    /// An empty database that keeps its rows in memory only.
    pub fn memory() -> Self {
        let options = OpenOptions::default();
        Self::with_engine(memory_engine(), DatabaseKind::Memory, None, &options)
    }

    fn with_engine(
        engine: AnyEngine,
        kind: DatabaseKind,
        path: Option<PathBuf>,
        options: &OpenOptions,
    ) -> Self {
        Self(Arc::new(Shared {
            engine,
            id: LAST_ID.fetch_add(1, Ordering::Relaxed) + 1,
            kind,
            path,
            read_only: options.read_only,
            transactions: options.transactions,
            refused: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            ending: OnceLock::new(),
            sorting: RwLock::default(),
            data_syncs: SyncGate::default(),
            full_syncs: SyncGate::default(),
            sync_count: AtomicU64::new(0),
            #[cfg(feature = "test-hooks")]
            failure: std::sync::Mutex::default(),
        }))
    }

    pub fn kind(&self) -> DatabaseKind {
        self.0.kind
    }

    /// A number that only this open database and its clones have in this process.
    pub fn id(&self) -> u64 {
        self.0.id
    }

    /// The folder of the database files; a database in memory has none.
    pub fn path(&self) -> Option<&Path> {
        self.0.path.as_deref()
    }

    pub fn strengths(&self) -> Strengths {
        each_engine!(AnyEngine, &self.0.engine, engine => engine.strengths())
    }

    /// Opens the keyspace, or creates it with `options`; an existing one keeps its own options.
    pub fn keyspace(&self, name: &str, options: KeyspaceOptions) -> Result<Keyspace> {
        if name.is_empty() || name.len() > NAME_BYTES {
            let message = "a keyspace name has 1 to 255 bytes";
            return Err(Error::new(ErrorKind::Invalid, message));
        }
        self.0.check_open()?;
        if (self.0.read_only || self.is_refused()) && !self.keyspace_exists(name)? {
            self.0.check_refused()?;
        }
        let inner = map_engine!(
            AnyEngine => AnyKeyspace, &self.0.engine, engine => engine.open_keyspace(name, &options)
        );
        let inner = self.0.note_refusal(inner)?;
        Ok(Keyspace::new(Arc::clone(&self.0), inner))
    }

    /// The keyspace if it exists. Unlike [`Self::keyspace`] this never creates one.
    pub fn existing_keyspace(&self, name: &str) -> Result<Option<Keyspace>> {
        match self.keyspace_exists(name)? {
            true => self.keyspace(name, KeyspaceOptions::default()).map(Some),
            false => Ok(None),
        }
    }

    pub fn keyspace_exists(&self, name: &str) -> Result<bool> {
        self.0.check_open()?;
        each_engine!(AnyEngine, &self.0.engine, engine => engine.has_keyspace(name))
    }

    /// The names of all keyspaces in byte order.
    pub fn keyspace_names(&self) -> Result<Vec<String>> {
        self.0.check_open()?;
        let mut names = each_engine!(AnyEngine, &self.0.engine, engine => engine.keyspace_names())?;
        names.sort_unstable();
        Ok(names)
    }

    /// The state of the last visible commit over all keyspaces. A snapshot that could not be
    /// opened reports the reason on every read.
    pub fn snapshot(&self) -> Snapshot {
        self.0.snapshot()
    }

    /// A number that rises with every visible commit. While it equals [`Snapshot::sequence`] of a
    /// snapshot, nothing was committed after that snapshot was opened.
    pub fn sequence(&self) -> Result<u64> {
        self.0.sequence()
    }

    /// Raises the sequence to at least `least`, so that a copy goes on where its source ended.
    /// Call it before the first copied row: only a row written later keeps it over a reopen.
    pub fn raise_sequence(&self, least: u64) -> Result<()> {
        if least > LAST_START {
            let message = format!("a sequence starts at {LAST_START} at most");
            return Err(Error::new(ErrorKind::Invalid, message));
        }
        self.0.apply(
            || each_engine!(AnyEngine, &self.0.engine, engine => engine.raise_sequence(least)),
        )
    }

    /// Writes that are applied together without a conflict check.
    pub fn batch(&self) -> WriteBatch {
        self.0.batch()
    }

    /// Starts a transaction, whose commit fails if what it read has changed since.
    pub fn transaction(&self) -> Result<WriteTransaction> {
        self.0.begin()
    }

    /// Commits `members` as one commit, checked in their order as if each committed after the one
    /// before. `prepare` gets each with its place and the state it commits on, may add writes and
    /// may refuse it. Other commits wait meanwhile, so `prepare` must not run one itself.
    pub fn commit_joined(
        &self,
        members: Vec<WriteTransaction>,
        durability: Durability,
        mut prepare: impl FnMut(usize, &WriteTransaction, &mut WriteTransaction) -> Result<()>,
    ) -> Vec<Result<()>> {
        self.0.hold_commits(|| {
            let mut joined = match self.transaction() {
                Ok(joined) => joined.durability(durability),
                Err(error) => return vec![Err(error.unapplied()); members.len()],
            };
            let accept = |(place, mut member): (usize, WriteTransaction)| {
                member.check_joined(&joined)?;
                prepare(place, &joined, &mut member).map_err(Error::unapplied)?;
                // It may have read and written more.
                member.check_joined(&joined)?;
                joined.append(member);
                Ok(())
            };
            let mut answers: Vec<_> = members.into_iter().enumerate().map(accept).collect();
            let outcome = joined.commit_joined();
            for answer in answers.iter_mut().filter(|answer| answer.is_ok()) {
                answer.clone_from(&outcome);
            }
            answers
        })
    }

    /// Brings every visible commit to at least `durability`. Callers that wait together share
    /// one sync, and one without anything to do is skipped. `Buffer` always asks the database,
    /// may wait for a running sync, and fails if writes are refused.
    pub fn sync(&self, durability: Durability) -> Result<()> {
        self.0.sync(durability)
    }

    /// Ends the database for all its handles and frees its folder, whoever still has one. A running
    /// commit or read is finished before, and what was committed is synced. Later calls and those
    /// that wait fail with [`ErrorKind::Closed`]. Another close returns the same as the first.
    pub fn close(&self) -> Result<()> {
        self.0.close()
    }

    /// How often this database made commits durable since it was opened, for tests and reports.
    pub fn sync_count(&self) -> u64 {
        self.0.sync_count.load(Ordering::Relaxed)
    }

    /// Whether writes are refused until the database is reopened.
    pub fn is_refused(&self) -> bool {
        self.0.is_refused()
    }

    /// Bytes of the files with rows and of the write log, about what the database takes on disk.
    /// Files that only an open snapshot still needs may be missing.
    pub fn disk_bytes(&self) -> Result<u64> {
        self.0.check_open()?;
        each_engine!(AnyEngine, &self.0.engine, engine => engine.disk_bytes())
    }

    /// Bytes of the write log.
    pub fn journal_bytes(&self) -> Result<u64> {
        self.0.check_open()?;
        each_engine!(AnyEngine, &self.0.engine, engine => engine.journal_bytes())
    }

    /// How many files the write log has; a growing count calls for [`Self::trim_journal`].
    pub fn journal_files(&self) -> usize {
        each_engine!(AnyEngine, &self.0.engine, engine => engine.journal_files())
    }

    /// About how many bytes of rows are held in memory until they are written to their final
    /// place. Rows removed by a clear may count until the next open.
    pub fn buffer_bytes(&self) -> u64 {
        each_engine!(AnyEngine, &self.0.engine, engine => engine.buffer_bytes())
    }

    /// Drops write log files whose rows have reached their final place. It changes no row.
    pub fn trim_journal(&self) -> Result<()> {
        self.0
            .maintain(|| each_engine!(AnyEngine, &self.0.engine, engine => engine.trim_journal()))
    }

    /// Makes the next commit or sync report `error`, instead of running or although it ran.
    #[cfg(feature = "test-hooks")]
    pub fn fail_next(&self, failure: Failure, error: Error) {
        let mut next = self.0.failure.lock().unwrap_or_else(|e| e.into_inner());
        *next = Some((failure, error));
    }

    /// Runs `work` while no commit runs and all of them wait.
    #[cfg(feature = "test-hooks")]
    pub fn hold_commits<T>(&self, work: impl FnOnce() -> T) -> T {
        self.0.hold_commits(work)
    }

    /// Commits that wait for another one now.
    #[cfg(feature = "test-hooks")]
    pub fn waiting_commits(&self) -> usize {
        each_engine!(AnyEngine, &self.0.engine, engine => {
            crate::buffered::Applier::log(engine).waiting()
        })
    }
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database")
            .field("kind", &self.0.kind)
            .field("path", &self.0.path)
            .finish_non_exhaustive()
    }
}

impl Shared {
    /// Runs one change of rows. An error with an unknown outcome refuses all later changes, and
    /// so does a database that refuses writes by itself.
    pub(crate) fn apply(&self, change: impl FnOnce() -> Result<()>) -> Result<()> {
        self.check_refused()?;
        let unknown = Unknown(&self.refused);
        let result = self.with_failure(change);
        match &result {
            Err(error) if !error.is_unapplied() || error.kind() == ErrorKind::Refused => {}
            _ => std::mem::forget(unknown),
        }
        result
    }

    /// Runs `work` while no commit runs and all of them wait.
    fn hold_commits<T>(&self, work: impl FnOnce() -> T) -> T {
        each_engine!(AnyEngine, &self.engine, engine => {
            let _lead = crate::buffered::Applier::log(engine).lead();
            work()
        })
    }

    /// Runs upkeep that changes no row, so that its failure leaves writes possible. Only the
    /// database itself may refuse them after it.
    pub(crate) fn maintain(&self, work: impl FnOnce() -> Result<()>) -> Result<()> {
        self.check_refused()?;
        work().inspect_err(|_| {
            let probe = each_engine!(
                AnyEngine, &self.engine, engine => engine.sync(Durability::Buffer)
            );
            let _ = self.note_refusal(probe);
        })
    }

    /// Remembers that the database refuses writes, whichever call finds it out.
    pub(crate) fn note_refusal<T>(&self, result: Result<T>) -> Result<T> {
        if matches!(&result, Err(error) if error.kind() == ErrorKind::Refused) {
            self.refused.store(true, Ordering::Release);
        }
        result
    }

    pub(crate) fn id(&self) -> u64 {
        self.id
    }

    pub(crate) fn engine(&self) -> &AnyEngine {
        &self.engine
    }

    /// Runs one commit of the database, which may hold those of several callers. `commit` returns
    /// the sequence after it.
    pub(crate) fn apply_commits(
        &self,
        durability: Durability,
        commit: impl FnOnce() -> Result<u64>,
    ) -> Result<u64> {
        let mut sequence = 0;
        self.apply(|| {
            sequence = commit()?;
            Ok(())
        })?;
        if durability > Durability::Buffer {
            self.sync_count.fetch_add(1, Ordering::Relaxed);
            // It brought all earlier commits to the disk with it.
            self.data_syncs.cover(Some(sequence));
            if durability == Durability::SyncAll {
                self.full_syncs.cover(Some(sequence));
            }
        }
        Ok(sequence)
    }

    /// Runs a commit of sorted rows while the database cannot be closed.
    pub(crate) fn sort_open<T>(&self, commit: impl FnOnce() -> Result<T>) -> Result<T> {
        let _sorting = self.sorting.read().unwrap_or_else(PoisonError::into_inner);
        self.check_refused()?;
        commit()
    }

    fn close(&self) -> Result<()> {
        let end = || {
            let _none_sorts = self.sorting.write().unwrap_or_else(PoisonError::into_inner);
            each_engine!(AnyEngine, &self.engine, engine => {
                // A running commit needs the database until its end. Those that wait behind this
                // caller find the note.
                let _lead = crate::buffered::Applier::log(engine).lead();
                self.closed.store(true, Ordering::SeqCst);
                let refused = self.refused.load(Ordering::Acquire);
                let ended = engine.close();
                // A sync proves nothing after a change with an unknown outcome.
                if refused { Err(Error::refused()) } else { ended }
            })
        };
        self.ending.get_or_init(end).clone()
    }

    /// Fails once the database is being closed.
    #[inline]
    pub(crate) fn check_open(&self) -> Result<()> {
        match self.closed.load(Ordering::Acquire) {
            true => Err(Error::closed()),
            false => Ok(()),
        }
    }

    pub(crate) fn check_refused(&self) -> Result<()> {
        self.check_open()?;
        if self.read_only {
            return Err(Error::read_only());
        }
        match self.is_refused() {
            true => Err(Error::refused()),
            false => Ok(()),
        }
    }

    fn is_refused(&self) -> bool {
        self.refused.load(Ordering::Acquire)
            || self.closed.load(Ordering::Acquire)
            || each_engine!(AnyEngine, &self.engine, engine => engine.is_refused())
    }

    #[cfg(not(feature = "test-hooks"))]
    fn with_failure(&self, change: impl FnOnce() -> Result<()>) -> Result<()> {
        change()
    }

    #[cfg(feature = "test-hooks")]
    fn with_failure(&self, change: impl FnOnce() -> Result<()>) -> Result<()> {
        let next = (self.failure.lock().unwrap_or_else(|e| e.into_inner())).take();
        match next {
            None => change(),
            Some((Failure::BeforeChange, error)) => Err(error),
            Some((Failure::Unapplied, error)) => Err(error.unapplied()),
            Some((Failure::AfterChange, error)) => change().and(Err(error)),
            Some((Failure::Panic, error)) => panic!("{error}"),
        }
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        let open =
            || map_engine!(AnyEngine => AnySnapshot, &self.engine, engine => engine.snapshot());
        Snapshot::new(self.id, self.check_open().and_then(|()| open()))
    }

    pub(crate) fn begin(self: &Arc<Self>) -> Result<WriteTransaction> {
        self.check_open()?;
        if !self.transactions {
            let message = "the database was opened without transactions";
            return Err(Error::new(ErrorKind::Invalid, message));
        }
        let inner = map_engine!(
            AnyEngine => AnyTransaction, &self.engine, engine => engine.transaction()
        );
        Ok(WriteTransaction::new(
            Arc::clone(self),
            self.note_refusal(inner)?,
        ))
    }

    pub(crate) fn batch(self: &Arc<Self>) -> WriteBatch {
        let open = || map_engine!(AnyEngine => AnyBatch, &self.engine, engine => engine.batch());
        let writes = self.check_open().and_then(|()| open());
        WriteBatch::new(Arc::clone(self), self.note_refusal(writes))
    }

    fn sequence(&self) -> Result<u64> {
        self.check_open()?;
        each_engine!(AnyEngine, &self.engine, engine => engine.sequence())
    }

    fn sync(&self, durability: Durability) -> Result<()> {
        let sync = || {
            each_engine!(AnyEngine, &self.engine, engine => engine.sync(durability))?;
            self.sync_count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        };
        match durability {
            Durability::Buffer => self
                .apply(|| each_engine!(AnyEngine, &self.engine, engine => engine.sync(durability))),
            Durability::SyncData => self.apply(|| {
                let covered = self.data_syncs.wait(|| self.sequence(), sync);
                covered.map(drop)
            }),
            Durability::SyncAll => self.apply(|| {
                let covered = self.full_syncs.wait(|| self.sequence(), sync)?;
                self.data_syncs.cover(covered);
                Ok(())
            }),
        }
    }
}

/// Creates `folder` with its parents and makes their names durable. Without that a power loss
/// could take a database whose commits were synced. A folder that is there already may be left
/// from an attempt whose sync failed.
fn create_folder(folder: &Path) -> Result<()> {
    let found = folder.exists();
    let parent = (folder.parent()).filter(|parent| !parent.as_os_str().is_empty());
    if !found && let Some(parent) = parent {
        create_folder(parent)?;
    }
    #[cfg(unix)]
    let above = {
        let parent = parent.unwrap_or(Path::new("."));
        // Another file system is mounted here, and its folder needs no name in the one above. With
        // a slash at the end the folder behind a link would be asked.
        let name = folder.components().as_path();
        if found && name.symlink_metadata()?.dev() != parent.metadata()?.dev() {
            return Ok(());
        }
        match std::fs::File::open(parent) {
            // Another program made the folder, since this one creates none that it cannot sync.
            Err(error) if found && error.kind() == std::io::ErrorKind::PermissionDenied => {
                return Ok(());
            }
            above => above?,
        }
    };
    std::fs::create_dir_all(folder)?;
    #[cfg(unix)]
    above.sync_all()?;
    Ok(())
}

fn memory_engine() -> AnyEngine {
    AnyEngine::Memory(Memory::default())
}

#[allow(unused_variables)]
fn durable_engine(kind: DatabaseKind, folder: &Path, options: &OpenOptions) -> Result<AnyEngine> {
    match kind {
        #[cfg(feature = "fjall")]
        DatabaseKind::Fjall => crate::fjall::Fjall::open(folder, options).map(AnyEngine::Fjall),
        #[cfg(feature = "sqlite")]
        DatabaseKind::Sqlite => crate::sqlite::Sqlite::open(folder, options).map(AnyEngine::Sqlite),
        #[allow(unreachable_patterns)]
        other => Err(Error::new(
            ErrorKind::Unsupported,
            format!("this build has no {other} adapter"),
        )),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    /// No name in the file system of the kernel can be synced, and what is mounted there needs none.
    #[cfg(target_os = "linux")]
    #[test]
    fn mounted_folder_taken() {
        let folder = Path::new("/sys/fs/cgroup");
        let device = |folder: &Path| folder.metadata().map(|data| data.dev()).ok();
        if device(folder) != device("/sys/fs".as_ref()) {
            create_folder(folder).unwrap();
        }
    }

    /// A folder whose name could not be made durable is no more so at the next attempt.
    #[test]
    fn folder_retry_syncs() {
        let place = tempfile::tempdir().unwrap();
        let allow = |mode| {
            std::fs::set_permissions(place.path(), PermissionsExt::from_mode(mode)).unwrap();
        };
        // New names are allowed, but not to open the folder for a sync.
        allow(0o300);
        let as_root = std::fs::read_dir(place.path()).is_ok();
        let folder = place.path().join("above/database");
        let tries = [create_folder(&folder), create_folder(&folder)];
        allow(0o700);
        assert!(as_root || tries.iter().all(Result::is_err), "{tries:?}");
        create_folder(&folder).unwrap();
        assert!(folder.is_dir());
    }
}
