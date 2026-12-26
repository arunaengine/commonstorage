// SPDX-License-Identifier: MIT OR Apache-2.0
//! Backups, moves and exports of whole databases, for every durable database of this build and
//! from each to each.

#![recursion_limit = "256"]

use std::path::Path;

use commonstorage::backup::{
    BackupError, BackupStats, BackupWriter, backup_database, restore_database, restore_rows,
};
#[cfg(feature = "sqlite")]
use commonstorage::export::export_sqlite;
use commonstorage::export::{export_lines, write_lines};
use commonstorage::migrate::{check_rows, copy_rows, count_rows, migrate_database};
use commonstorage::staging::Staging;
use commonstorage::{
    AccessPattern, Database, DatabaseKind, Error, ErrorKind, Keyspace, KeyspaceOptions,
    OpenOptions, Result,
};

/// A backup from before this crate existed: made at second 7, the keyspace `a` with two rows.
const OLD_BACKUP: &[u8] = b"ARUNA_DB_SNAPSHOT\0\x01\
    \0\0\0\0\0\0\0\x07\
    \x01\0\0\0\0\0\0\0\x01a\
    \x02\0\0\0\0\0\0\0\x02k1\0\0\0\0\0\0\0\x02v1\
    \x02\0\0\0\0\0\0\0\x02k2\0\0\0\0\0\0\0\x02v2\
    \x03\0\0\0\0\0\0\0\x02\
    \x04\0\0\0\0\0\0\0\x01\0\0\0\0\0\0\0\x02\
    \xaa\x7a\x84\xa3\x68\xcc\xc5\xed\x47\x0c\x62\x24\xac\x39\xc4\x7a\
    \x67\x9f\xcb\x67\xd0\x71\xdb\xae\x2f\xdc\x4e\xb3\x9b\xdb\x60\x74";
/// Where the time stands in a backup. The checksum does not cover it.
const TIME: std::ops::Range<usize> = 19..27;
const START: u64 = 5_000_000;

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn kinds() -> Vec<DatabaseKind> {
    let is_built = |kind: &DatabaseKind| {
        let folder = tempfile::tempdir().unwrap();
        let opened = Database::open(*kind, folder.path(), OpenOptions::new());
        !opened.is_err_and(|error| error.kind() == ErrorKind::Unsupported)
    };
    let durable = DatabaseKind::DURABLE.iter().copied();
    durable.filter(is_built).collect()
}

/// Each durable database of the build with each, also with itself.
fn pairs() -> Vec<(DatabaseKind, DatabaseKind)> {
    let kinds = &kinds();
    (kinds.iter())
        .flat_map(|from| kinds.iter().map(|to| (*from, *to)))
        .collect()
}

fn rows(database: &Database, name: &str) -> Keyspace {
    (database.keyspace(name, KeyspaceOptions::default())).unwrap()
}

fn open(folder: &Path) -> Database {
    Database::open_existing(folder, OpenOptions::new()).unwrap()
}

/// Every keyspace with its rows, read without the code under test.
fn content(folder: &Path) -> Vec<(String, Pairs)> {
    let database = open(folder);
    let read = |name: String| {
        let pairs = rows(&database, &name).iter().map(|row| {
            let (key, value) = row.into_inner().unwrap();
            (key.to_vec(), value.to_vec())
        });
        let pairs = pairs.collect();
        (name, pairs)
    };
    let names = database.keyspace_names().unwrap();
    names.into_iter().map(read).collect()
}

/// A closed database with more rows than one batch takes, long and empty values and an empty
/// keyspace, whose sequence is far above the number of its commits.
fn fill(kind: DatabaseKind, folder: &Path) {
    let database = Database::open(kind, folder, OpenOptions::new()).unwrap();
    database.raise_sequence(START).unwrap();
    rows(&database, "empty");
    let many = rows(&database, "many");
    let mut batch = database.batch();
    for number in 0..2_500_u32 {
        batch.insert(&many, number.to_be_bytes(), number.to_string());
    }
    batch.commit().unwrap();
    let odd = rows(&database, "Odd name/with \"quotes\"");
    odd.insert([0xff_u8; 300], vec![7_u8; 9 << 20]).unwrap();
    odd.insert([0_u8], vec![8_u8; 9 << 20]).unwrap();
    odd.insert("no value", "").unwrap();
}

fn entries(folder: &Path) -> usize {
    std::fs::read_dir(folder).unwrap().count()
}

fn database_kind(error: BackupError) -> Option<ErrorKind> {
    match error {
        BackupError::Database(error) => Some(error.kind()),
        _ => None,
    }
}

#[test]
fn old_backup_restores() {
    let mut writer = BackupWriter::new(Vec::new(), 7).unwrap();
    writer.begin_keyspace("a").unwrap();
    writer.entry(b"k1", b"v1").unwrap();
    writer.entry(b"k2", b"v2").unwrap();
    writer.end_keyspace().unwrap();
    assert_eq!(writer.finish().unwrap().0, OLD_BACKUP);

    let stats = BackupStats {
        created_unix_seconds: 7,
        keyspace_count: 1,
        entry_count: 2,
    };
    let memory = Database::memory();
    assert_eq!(restore_rows(OLD_BACKUP, &memory).unwrap(), stats);
    let value = rows(&memory, "a").get("k2").unwrap();
    assert_eq!(value.as_deref(), Some(&b"v2"[..]));
    let root = tempfile::tempdir().unwrap();
    for kind in kinds() {
        let folder = root.path().join(kind.label());
        assert_eq!(restore_database(OLD_BACKUP, &folder, kind).unwrap(), stats);
        let pair = |key: &str, value: &str| -> (Vec<u8>, Vec<u8>) { (key.into(), value.into()) };
        let expected = vec![pair("k1", "v1"), pair("k2", "v2")];
        assert_eq!(content(&folder), [("a".to_string(), expected)]);
        let mut again = Vec::new();
        backup_database(&open(&folder), &mut again, 7).unwrap();
        assert_eq!(again, OLD_BACKUP, "{kind}");
    }
}

#[test]
fn backup_keeps_rows() {
    for (from, to) in pairs() {
        let root = tempfile::tempdir().unwrap();
        let (source, target) = (root.path().join("source"), root.path().join("target"));
        fill(from, &source);
        let mut backup = Vec::new();
        let written = backup_database(&open(&source), &mut backup, 11).unwrap();
        assert_eq!((written.keyspace_count, written.entry_count), (3, 2_503));
        let restored = restore_database(&backup[..], &target, to).unwrap();
        assert_eq!(restored, written);
        assert_eq!(DatabaseKind::detect(&target).unwrap(), Some(to));
        assert!(content(&target) == content(&source), "{from} to {to}");
        assert_eq!(entries(root.path()), 2, "nothing unfinished is left");
    }
}

/// Each cut and each changed byte is found, and no target appears for a damaged backup.
#[test]
fn damaged_backup_refused() {
    for length in 0..OLD_BACKUP.len() {
        let cut = restore_rows(&OLD_BACKUP[..length], &Database::memory());
        assert!(cut.is_err(), "cut at {length}");
    }
    for position in 0..OLD_BACKUP.len() {
        let mut changed = OLD_BACKUP.to_vec();
        changed[position] ^= 1;
        let restored = restore_rows(&changed[..], &Database::memory());
        assert_eq!(restored.is_ok(), TIME.contains(&position), "at {position}");
    }
    let longer = [OLD_BACKUP, b"\0"].concat();
    let trailing = restore_rows(&longer[..], &Database::memory()).unwrap_err();
    assert!(matches!(trailing, BackupError::InvalidStructure(_)));

    let root = tempfile::tempdir().unwrap();
    let mut changed = OLD_BACKUP.to_vec();
    changed[TIME.end + 30] ^= 1;
    for kind in kinds() {
        for bad in [&changed[..], &OLD_BACKUP[..100], &longer[..]] {
            assert!(restore_database(bad, root.path().join("target"), kind).is_err());
            assert_eq!(entries(root.path()), 0, "{kind}");
        }
    }
}

/// A restore mixes with no other rows, but takes keyspaces that were made for it.
#[test]
fn restore_needs_empty() {
    let database = Database::memory();
    let options = KeyspaceOptions::default().access(AccessPattern::PresentKeys);
    let prepared = database.keyspace("a", options).unwrap();
    restore_rows(OLD_BACKUP, &database).unwrap();
    assert_eq!(prepared.iter().count(), 2);
    let refused = restore_rows(OLD_BACKUP, &database).unwrap_err();
    assert_eq!(database_kind(refused), Some(ErrorKind::Invalid));

    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target");
    std::fs::create_dir(&target).unwrap();
    for kind in kinds() {
        let refused = restore_database(OLD_BACKUP, &target, kind).unwrap_err();
        assert_eq!(database_kind(refused), Some(ErrorKind::Invalid));
    }
    assert_eq!(entries(&target), 0);
    let nowhere = restore_database(OLD_BACKUP, root.path().join("new"), DatabaseKind::Memory);
    let refused = database_kind(nowhere.unwrap_err());
    assert_eq!(refused, Some(ErrorKind::Invalid));
    assert_eq!(entries(root.path()), 1);
}

/// A move keeps all rows, empty keyspaces and the sequence, and changes nothing in the source.
/// Rows that the preparation wrote are not part of the copy.
#[test]
fn move_keeps_rows() {
    for (from, to) in pairs() {
        let root = tempfile::tempdir().unwrap();
        let (source, target) = (root.path().join("source"), root.path().join("target"));
        fill(from, &source);
        std::fs::write(source.join("notes"), "of another program").unwrap();
        let before = content(&source);
        let sequence = open(&source).sequence().unwrap();
        let prepare = |database: &Database| {
            assert_eq!(database.kind(), to);
            let options = KeyspaceOptions::default().small_rows(true);
            database.keyspace("many", options)?.insert("marker", "1")
        };
        let moved = migrate_database(&source, &target, to, prepare).unwrap();
        assert_eq!(DatabaseKind::detect(&target).unwrap(), Some(to));
        assert!(content(&target) == before, "{from} to {to}");
        assert!(content(&source) == before, "the source of {from} to {to}");
        assert!(open(&target).sequence().unwrap() >= sequence);
        assert!(sequence > START);
        assert!(!target.join("notes").exists());
        assert_eq!(count_rows(&open(&source)).unwrap(), moved);
        let counts: Vec<_> = moved.iter().map(|rows| rows.rows).collect();
        assert_eq!(counts, [3, 0, 2_500]);
        assert_eq!(entries(root.path()), 2, "nothing unfinished is left");
    }
}

/// Every refused move leaves its source usable and no target.
#[test]
fn failed_move_unpublished() {
    for kind in kinds() {
        let root = tempfile::tempdir().unwrap();
        let (source, target) = (root.path().join("source"), root.path().join("target"));
        let missing = migrate_database(&source, &target, kind, |_| Ok(()));
        assert_eq!(missing.unwrap_err().kind(), ErrorKind::Missing);
        assert_eq!(entries(root.path()), 0);

        fill(kind, &source);
        let running = open(&source);
        let locked = migrate_database(&source, &target, kind, |_| Ok(()));
        assert_eq!(locked.unwrap_err().kind(), ErrorKind::Locked);
        drop(running);

        let failed = migrate_database(&source, &target, kind, |_| {
            Err(Error::new(ErrorKind::Unsupported, "the preparation failed"))
        });
        assert_eq!(failed.unwrap_err().kind(), ErrorKind::Unsupported);
        // The source must stay locked while a move runs.
        let refused = migrate_database(&source, &target, kind, |_| {
            Database::open_existing(&source, OpenOptions::new()).map(drop)
        });
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::Locked);
        let mut kept = None;
        let kept_open = migrate_database(&source, &target, kind, |database| {
            kept = Some(database.clone());
            Ok(())
        });
        assert_eq!(kept_open.unwrap_err().kind(), ErrorKind::Locked);
        drop(kept);
        let memory = migrate_database(&source, &target, DatabaseKind::Memory, |_| Ok(()));
        assert_eq!(memory.unwrap_err().kind(), ErrorKind::Invalid);
        assert!(!target.exists());

        std::fs::write(&target, "a file").unwrap();
        let used = migrate_database(&source, &target, kind, |_| Ok(()));
        assert_eq!(used.unwrap_err().kind(), ErrorKind::Invalid);
        assert_eq!(std::fs::read(&target).unwrap(), b"a file");
        assert_eq!(content(&source).len(), 3);
    }
}

#[test]
fn different_copy_refused() {
    let source = Database::memory();
    rows(&source, "empty");
    rows(&source, "rows").insert("ab", "c").unwrap();
    let target = Database::memory();
    let copied = copy_rows(&source, &target).unwrap();
    assert_eq!(copied, count_rows(&source).unwrap());
    let twice = copy_rows(&source, &target).unwrap_err();
    assert_eq!(twice.kind(), ErrorKind::Invalid);
    // This program may know keyspaces that the source never had.
    rows(&target, "later");
    check_rows(&target, &copied).unwrap();

    let refused = |database: &Database, name: &str| {
        let error = check_rows(database, &copied).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Damaged);
        assert!(error.to_string().contains(name), "{error}");
    };
    rows(&target, "later").insert("key", "row").unwrap();
    refused(&target, "later");
    rows(&target, "later").remove("key").unwrap();
    rows(&target, "rows").insert("ab", "d").unwrap();
    refused(&target, "rows");
    // The same bytes in one line, with another end of the key.
    rows(&target, "rows").remove("ab").unwrap();
    rows(&target, "rows").insert("a", "bc").unwrap();
    refused(&target, "rows");
    let without_empty = Database::memory();
    rows(&without_empty, "rows").insert("ab", "c").unwrap();
    refused(&without_empty, "empty");
}

/// A folder gets its place whole or not at all, also when another one appears there meanwhile.
#[test]
fn staging_replaces_nothing() {
    let root = tempfile::tempdir().unwrap();
    let target = root.path().join("target");
    let fill = || {
        let staging = Staging::begin(&target, ".restore-").unwrap();
        std::fs::create_dir(staging.folder().join("inner")).unwrap();
        std::fs::write(staging.folder().join("inner/file"), "new").unwrap();
        staging
    };
    let staging = fill();
    let name = staging.folder().file_name().unwrap().to_str().unwrap();
    assert!(name.starts_with(".restore-"), "{name}");
    assert_eq!(staging.folder().parent(), Some(root.path()));
    #[cfg(unix)]
    assert_eq!(mode(staging.folder()), 0o700);
    std::fs::create_dir(&target).unwrap();
    let refused = staging.publish().unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Invalid);
    assert_eq!(entries(&target), 0);
    assert_eq!(entries(root.path()), 1, "the refused folder is removed");
    assert!(Staging::begin(&target, ".restore-").is_err());

    std::fs::remove_dir(&target).unwrap();
    drop(fill());
    assert_eq!(entries(root.path()), 0, "a dropped folder is removed");
    fill().publish().unwrap();
    assert_eq!(std::fs::read(target.join("inner/file")).unwrap(), b"new");
    assert_eq!(entries(root.path()), 1);
}

#[cfg(unix)]
fn mode(path: &Path) -> u32 {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(path).unwrap().permissions().mode() & 0o777
}

/// The exported file is one complete SQLite file for any program, and a database again.
#[cfg(feature = "sqlite")]
#[test]
fn sqlite_file_returns() {
    for from in kinds() {
        let root = tempfile::tempdir().unwrap();
        let (source, file) = (root.path().join("source"), root.path().join("node.sqlite"));
        fill(from, &source);
        let before = content(&source);
        let database = open(&source);
        let sequence = database.sequence().unwrap();
        let exported = export_sqlite(&database, &file, None).unwrap();
        assert_eq!(count_rows(&database).unwrap(), exported);
        drop(database);
        assert_eq!(entries(root.path()), 2, "the source and one file");

        let plain = rusqlite::Connection::open(&file).unwrap();
        let text = |sql: &str| -> String { plain.query_row(sql, [], |row| row.get(0)).unwrap() };
        assert_eq!(text("PRAGMA integrity_check"), "ok");
        assert_eq!(text("PRAGMA journal_mode"), "delete");
        let table = text("SELECT table_name FROM keyspaces WHERE name='many'");
        let rows = text(&format!("SELECT CAST(count(*) AS TEXT) FROM \"{table}\""));
        assert_eq!(rows, "2500");
        let key = "x'00000007'";
        let value = text(&format!(
            "SELECT CAST(value AS TEXT) FROM \"{table}\" WHERE key={key}"
        ));
        assert_eq!(value, "7");
        plain.close().unwrap();

        let folder = root.path().join("folder");
        std::fs::create_dir(&folder).unwrap();
        std::fs::rename(&file, folder.join("database.sqlite")).unwrap();
        for to in kinds() {
            let back = root.path().join(format!("back to {to}"));
            assert_eq!(
                migrate_database(&folder, &back, to, |_| Ok(())).unwrap(),
                exported
            );
            assert!(content(&back) == before, "{from} to a file to {to}");
            assert!(open(&back).sequence().unwrap() >= sequence);
        }
    }
}

/// Another thread puts the same rows into two keyspaces while they are exported. Both must hold
/// the same number of them in every export.
#[cfg(feature = "sqlite")]
#[test]
fn export_beside_writer() {
    use std::sync::atomic::{AtomicBool, Ordering};

    for kind in kinds() {
        let root = tempfile::tempdir().unwrap();
        let source = Database::open(kind, root.path().join("source"), OpenOptions::new());
        let database = &source.unwrap();
        let tables = [&rows(database, "left"), &rows(database, "right")];
        let stop = &AtomicBool::new(false);
        let (began, begun) = std::sync::mpsc::channel();
        let exports = std::thread::scope(|scope| {
            scope.spawn(move || {
                for number in 0_u32.. {
                    let mut batch = database.batch();
                    for table in tables {
                        batch.insert(table, number.to_be_bytes(), "row");
                    }
                    batch.commit().unwrap();
                    if number == 100 {
                        began.send(()).unwrap();
                    }
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                }
            });
            // Fails when the writer has failed, as its end of the channel is gone then.
            let ready = begun.recv();
            let file = export_sqlite(database, root.path().join("node.sqlite"), None);
            let lines = export_lines(database, root.path().join("node.jsonl"), None);
            stop.store(true, Ordering::Relaxed);
            ready.unwrap();
            [file.unwrap(), lines.unwrap()]
        });
        for exported in exports {
            let [left, right] = &exported[..] else {
                panic!("two keyspaces are exported");
            };
            assert!(left.rows > 100, "{kind}");
            assert_eq!((left.rows, left.hash), (right.rows, right.hash), "{kind}");
        }
    }
}

type Export = fn(&Database, &Path, Option<&[&str]>) -> Result<()>;

/// Every kind of file this build can export.
fn exports() -> Vec<Export> {
    fn lines(database: &Database, file: &Path, names: Option<&[&str]>) -> Result<()> {
        export_lines(database, file, names).map(drop)
    }
    #[cfg_attr(not(feature = "sqlite"), allow(unused_mut))]
    let mut exports = vec![lines as Export];
    #[cfg(feature = "sqlite")]
    {
        fn sqlite(database: &Database, file: &Path, names: Option<&[&str]>) -> Result<()> {
            export_sqlite(database, file, names).map(drop)
        }
        exports.push(sqlite);
    }
    exports
}

#[test]
fn export_replaces_nothing() {
    let database = Database::memory();
    rows(&database, "left").insert("key", "secret").unwrap();
    rows(&database, "right").insert("key", "value").unwrap();
    for export in exports() {
        let root = tempfile::tempdir().unwrap();
        let file = root.path().join("node");
        std::fs::write(&file, "kept").unwrap();
        let used = export(&database, &file, None).unwrap_err();
        assert_eq!(used.kind(), ErrorKind::Invalid);
        assert_eq!(std::fs::read(&file).unwrap(), b"kept");
        std::fs::remove_file(&file).unwrap();

        let unknown = export(&database, &file, Some(&["left", "wrong"])).unwrap_err();
        assert_eq!(unknown.kind(), ErrorKind::Missing);
        assert_eq!(entries(root.path()), 0, "a failed export leaves nothing");
        export(&database, &file, Some(&["right"])).unwrap();
        #[cfg(unix)]
        assert_eq!(mode(&file), 0o600, "it can hold secrets");
        let bytes = std::fs::read(&file).unwrap();
        let holds = |text: &[u8]| bytes.windows(text.len()).any(|part| part == text);
        assert!(holds(b"value") && !holds(b"secret"));
        assert_eq!(entries(root.path()), 1);
    }
    // SQLite would read a log beside the new file as a part of it.
    #[cfg(feature = "sqlite")]
    for log in ["node-wal", "node-journal"] {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join(log), "kept").unwrap();
        let refused = export_sqlite(&database, root.path().join("node"), None).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Invalid);
        assert_eq!(std::fs::read(root.path().join(log)).unwrap(), b"kept");
        assert_eq!(entries(root.path()), 1);
    }
    let mut lines = Vec::new();
    write_lines(&database, &mut lines, Some(&["right"])).unwrap();
    let expected = r#"{"keyspace":"right"}
{"keyspace":"right","key":"6b6579","key_text":"key","value":"76616c7565","value_text":"value"}
"#;
    assert_eq!(String::from_utf8(lines).unwrap(), expected);
}
