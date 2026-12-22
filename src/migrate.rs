// SPDX-License-Identifier: MIT OR Apache-2.0
//! Copies whole databases to another kind or folder and compares every row of the copy.

use std::path::Path;

use byteview::ByteView;

use crate::backup::{RowWriter, check_empty};
use crate::config::{DatabaseKind, Durability, KeyspaceOptions, OpenOptions};
use crate::database::Database;
use crate::error::{Error, ErrorKind, Result};
use crate::hash::Hasher;
use crate::read::{Readable, Snapshot};
use crate::staging::Staging;

/// The rows of one keyspace in short. Equal rows give an equal value in every database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct KeyspaceRows {
    pub name: String,
    pub rows: u64,
    /// BLAKE3 over all keys and values in key order, each after its length in eight bytes.
    pub hash: [u8; 32],
}

/// Copies the closed database in the folder `from` into the new folder `to` as a database of
/// `kind`, which may be the same. The new folder appears only once every row was compared. The
/// source stays as it is, and other files in its folder are not copied.
///
/// `prepare` is described at [`copy_database`].
pub fn migrate_database(
    from: impl AsRef<Path>,
    to: impl AsRef<Path>,
    kind: DatabaseKind,
    prepare: impl FnOnce(&Database) -> Result<()>,
) -> Result<Vec<KeyspaceRows>> {
    // Open, and so locked, until the copy has its place.
    let source = Database::open_existing(from, OpenOptions::new().read_only(true))?;
    let staging = Staging::for_database(to.as_ref(), kind)?;
    let copied = copy_database(&source, staging.folder(), kind, prepare)?;
    staging.publish()?;
    Ok(copied)
}

/// Copies all rows of `source` into a new database of `kind` in `folder`, closes it, opens it
/// again and compares every row. The folder may hold other files but no database. After an
/// error it can hold an unfinished one.
///
/// `prepare` gets the new database first and may create keyspaces with options of their own,
/// which a stored keyspace keeps. It drops every handle before it returns. The rows it writes
/// are removed again.
pub fn copy_database(
    source: &Database,
    folder: impl AsRef<Path>,
    kind: DatabaseKind,
    prepare: impl FnOnce(&Database) -> Result<()>,
) -> Result<Vec<KeyspaceRows>> {
    copy_named(source, None, folder.as_ref(), kind, prepare)
}

/// [`copy_database`] for the keyspaces with the names `chosen`, or for all.
pub(crate) fn copy_named(
    source: &Database,
    chosen: Option<&[&str]>,
    folder: &Path,
    kind: DatabaseKind,
    prepare: impl FnOnce(&Database) -> Result<()>,
) -> Result<Vec<KeyspaceRows>> {
    // The process may change its folder before the target is opened again and cleared.
    let folder = &std::path::absolute(folder)?;
    if DatabaseKind::detect(folder)?.is_some() {
        let message = format!("{} holds a database already", folder.display());
        return Err(Error::new(ErrorKind::Invalid, message));
    }
    let target = Database::open(kind, folder, OpenOptions::new())?;
    prepare(&target)?;
    drop(target);
    // Without transactions the rows need no bookkeeping for conflicts.
    let target = Database::open_existing(folder, OpenOptions::new().transactions(false))?;
    for name in target.keyspace_names()? {
        let keyspace = target.keyspace(&name, KeyspaceOptions::default())?;
        keyspace.clear()?;
    }
    let copied = fill_empty(source, chosen, &target)?;
    drop(target);
    #[cfg(test)]
    BEFORE_CHECK.with_borrow(|hook| {
        if let Some(hook) = hook {
            hook(folder);
        }
    });
    let target = Database::open_existing(folder, OpenOptions::new().read_only(true))?;
    check_rows(&target, &copied)?;
    Ok(copied)
}

/// Copies every keyspace of one snapshot of `source` into `target`, which must hold no rows and
/// which nobody else may write to meanwhile, and syncs it. Empty keyspaces are created too. The sequence of `target` goes on where that of
/// `source` is, so numbers of it that the rows hold stay valid.
pub fn copy_rows(source: &Database, target: &Database) -> Result<Vec<KeyspaceRows>> {
    fill_empty(source, None, target)
}

fn fill_empty(
    source: &Database,
    chosen: Option<&[&str]>,
    target: &Database,
) -> Result<Vec<KeyspaceRows>> {
    check_empty(target)?;
    // The number is read after the snapshot, so it is not below one that a row of it holds. The
    // first row that is written now keeps it over a reopen.
    let snapshot = source.snapshot();
    target.raise_sequence(source.sequence()?)?;
    let mut sink = DatabaseSink {
        database: target,
        writer: None,
    };
    let copied = read_rows(source, &snapshot, chosen, &mut sink)?;
    target.sync(Durability::SyncAll)?;
    Ok(copied)
}

/// Counts and hashes the rows of every keyspace in one snapshot, in the order of their names.
pub fn count_rows(database: &Database) -> Result<Vec<KeyspaceRows>> {
    read_rows(database, &database.snapshot(), None, &mut CountOnly)
}

/// Fails with [`ErrorKind::Damaged`] unless `database` holds exactly the `expected` rows.
/// Further keyspaces are fine while they are empty.
pub fn check_rows(database: &Database, expected: &[KeyspaceRows]) -> Result<()> {
    let found = count_rows(database)?;
    let missing = expected.iter().find(|rows| !found.contains(rows));
    let extra = (found.iter()).find(|rows| rows.rows > 0 && !expected.contains(rows));
    match missing.or(extra) {
        None => Ok(()),
        Some(rows) => {
            let message = format!("keyspace {} differs from its source", rows.name);
            Err(Error::new(ErrorKind::Damaged, message))
        }
    }
}

/// Takes the rows that [`read_rows`] reads, one keyspace after the other.
pub(crate) trait RowSink {
    fn begin(&mut self, _name: &str) -> Result<()> {
        Ok(())
    }

    fn row(&mut self, _key: ByteView, _value: ByteView) -> Result<()> {
        Ok(())
    }

    fn end(&mut self) -> Result<()> {
        Ok(())
    }
}

struct CountOnly;

impl RowSink for CountOnly {}

/// Writes the rows to keyspaces of the same names.
struct DatabaseSink<'a> {
    database: &'a Database,
    writer: Option<RowWriter>,
}

impl RowSink for DatabaseSink<'_> {
    fn begin(&mut self, name: &str) -> Result<()> {
        let keyspace = self.database.keyspace(name, KeyspaceOptions::default())?;
        self.writer = Some(RowWriter::new(self.database, keyspace));
        Ok(())
    }

    fn row(&mut self, key: ByteView, value: ByteView) -> Result<()> {
        match &mut self.writer {
            Some(writer) => writer.insert(key, value),
            None => Ok(()),
        }
    }

    fn end(&mut self) -> Result<()> {
        self.writer.take().map_or(Ok(()), RowWriter::finish)
    }
}

/// Reads the keyspaces with the names `chosen`, or all, from `snapshot` in the order of their
/// names, gives each row to `sink`, and counts and hashes them. An unknown name is `Missing`.
pub(crate) fn read_rows(
    source: &Database,
    snapshot: &Snapshot,
    chosen: Option<&[&str]>,
    sink: &mut impl RowSink,
) -> Result<Vec<KeyspaceRows>> {
    // Asked after the snapshot was opened, so that no keyspace with rows in it is left out.
    let mut names = source.keyspace_names()?;
    if let Some(chosen) = chosen {
        let is_known = |name: &str| names.iter().any(|known| known == name);
        if let Some(unknown) = chosen.iter().find(|name| !is_known(name)) {
            let message = format!("there is no keyspace {unknown}");
            return Err(Error::new(ErrorKind::Missing, message));
        }
        names.retain(|name| chosen.contains(&name.as_str()));
    }
    let mut keyspaces = Vec::new();
    for name in names {
        let stored = source.keyspace(&name, KeyspaceOptions::default())?;
        sink.begin(&name)?;
        let (mut rows, mut hasher) = (0, Hasher::default());
        for row in snapshot.iter(&stored) {
            let (key, value) = row.into_inner()?;
            // The lengths tell `ab` with `c` from `a` with `bc`.
            for part in [&key, &value] {
                hasher.update(&(part.len() as u64).to_be_bytes());
                hasher.update(part);
            }
            rows += 1;
            sink.row(key, value)?;
        }
        sink.end()?;
        let hash = hasher.finish();
        keyspaces.push(KeyspaceRows { name, rows, hash });
    }
    Ok(keyspaces)
}

#[cfg(test)]
type CheckHook = Option<Box<dyn Fn(&Path)>>;

#[cfg(test)]
thread_local! {
    /// Runs on a written copy after it was closed and before it is compared.
    static BEFORE_CHECK: std::cell::RefCell<CheckHook> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{BEFORE_CHECK, migrate_database};
    use crate::{Database, DatabaseKind, ErrorKind, Keyspace, KeyspaceOptions, OpenOptions};

    fn rows(database: &Database, name: &str) -> Keyspace {
        (database.keyspace(name, KeyspaceOptions::default())).unwrap()
    }

    fn open(folder: &Path) -> Database {
        Database::open_existing(folder, OpenOptions::new()).unwrap()
    }

    /// The durable databases of this build.
    fn kinds() -> impl Iterator<Item = DatabaseKind> {
        DatabaseKind::DURABLE.iter().copied().filter(|kind| {
            let folder = tempfile::tempdir().unwrap();
            let opened = Database::open(*kind, folder.path(), OpenOptions::new());
            !opened.is_err_and(|error| error.kind() == ErrorKind::Unsupported)
        })
    }

    /// The files are damaged where only the move itself can find it, between write and check.
    #[test]
    fn damaged_move_unpublished() {
        let damages: [fn(&Path); 3] = [
            |folder| rows(&open(folder), "rows").insert("key", "other").unwrap(),
            |folder| rows(&open(folder), "rows").remove("key").unwrap(),
            |folder| rows(&open(folder), "more").insert("key", "row").unwrap(),
        ];
        for kind in kinds() {
            let root = tempfile::tempdir().unwrap();
            let (from, to) = (root.path().join("from"), root.path().join("to"));
            let source = Database::open(kind, &from, OpenOptions::new()).unwrap();
            rows(&source, "rows").insert("key", "row").unwrap();
            drop(source);
            for damage in damages {
                BEFORE_CHECK.set(Some(Box::new(damage)));
                let moved = migrate_database(&from, &to, kind, |_| Ok(()));
                BEFORE_CHECK.set(None);
                assert_eq!(moved.unwrap_err().kind(), ErrorKind::Damaged, "{kind}");
                let left = std::fs::read_dir(root.path()).unwrap().count();
                assert_eq!(left, 1, "only the source is left");
            }
            migrate_database(&from, &to, kind, |_| Ok(())).unwrap();
        }
    }
}
