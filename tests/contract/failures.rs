// SPDX-License-Identifier: MIT OR Apache-2.0
//! Failed writes, locked folders and damaged files.

use commonstorage::{
    Database, DatabaseKind, Durability, Error, ErrorKind, Failure, KeyspaceOptions, LevelShape,
    OpenOptions, Readable,
};

use crate::support::{Place, collect, files, rows, text};

fn disk_error() -> Error {
    Error::from(std::io::Error::other("injected by the test"))
}

pub fn failed_commit_refuses(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("before", "row").unwrap();
    database.fail_next(Failure::BeforeChange, disk_error());
    let mut transaction = database.transaction().unwrap();
    transaction.insert(&table, "failed", "row");
    let failed = transaction.commit().unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Io);
    assert!(!failed.is_unapplied());
    assert!(database.is_refused());
    let refused = |result: commonstorage::Result<()>| {
        let error = result.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Refused);
        assert!(error.is_unapplied());
    };
    refused(table.insert("later", "row"));
    refused(table.clear());
    refused(database.sync(Durability::SyncAll));
    let mut batch = database.batch();
    batch.insert(&table, "later", "row");
    refused(batch.commit());
    // Reads go on.
    assert_eq!(text(table.get("before").unwrap()).unwrap(), "row");
    assert_eq!(database.snapshot().iter(&table).count(), 1);
}

pub fn failed_sync_refuses(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("before", "row").unwrap();
    let full = std::io::Error::from(std::io::ErrorKind::StorageFull);
    database.fail_next(Failure::BeforeChange, Error::from(full));
    let failed = database.sync(Durability::SyncAll).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::OutOfSpace);
    assert!(database.is_refused());
    let refused = table.insert("later", "row").unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Refused);
}

/// A commit may have reached the disk although it reported an error.
pub fn failed_commit_survives(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    database.fail_next(Failure::AfterChange, disk_error());
    assert!(!table.insert("key", "row").unwrap_err().is_unapplied());
    drop((table, database));
    let database = place.open();
    let stored = rows(&database, "rows").get("key").unwrap();
    assert_eq!(text(stored).as_deref(), Some("row"));
}

pub fn invalid_rows_fail(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for key in [Vec::new(), vec![b'k'; 65_536]] {
        let mut batch = database.batch();
        batch.insert(&table, "good", "row");
        batch.insert(&table, key.clone(), "row");
        assert_eq!(batch.commit().unwrap_err().kind(), ErrorKind::Invalid);
        let mut transaction = database.transaction().unwrap();
        transaction.insert(&table, "good", "row");
        transaction.remove(&table, key);
        let error = transaction.commit().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Invalid);
    }
    assert_eq!(table.iter().count(), 0);
    table.insert("good", "row").unwrap();
}

pub fn conflict_refuses_nothing(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut transaction = database.transaction().unwrap();
    transaction.get(&table, "key").unwrap();
    transaction.insert(&table, "mine", "row");
    table.insert("key", "other").unwrap();
    assert!(transaction.commit().unwrap_err().is_conflict());
    assert!(!database.is_refused());
    table.insert("later", "row").unwrap();
}

pub fn second_open_locked(place: &Place) {
    let database = place.open();
    let error = place.open_with(OpenOptions::new()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Locked);
    drop(database);
    place.open();
}

/// An open range still reads files of its database, so the folder is not free before it ends.
pub fn range_holds_folder(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for number in 0..300_u32 {
        table.insert(number.to_be_bytes(), "old").unwrap();
    }
    table.flush().unwrap();
    let mut range = table.iter();
    range.next().unwrap().key().unwrap();
    table.clear().unwrap();
    table.compact().unwrap();
    drop((table, database));
    let error = place.open_with(OpenOptions::new()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Locked);
    assert_eq!(collect(range).len(), 299);
    assert!(rows(&place.open(), "rows").is_empty().unwrap());
}

pub fn reopen_accepts_writes(place: &Place) {
    let database = place.open();
    rows(&database, "rows").insert("before", "row").unwrap();
    database.fail_next(Failure::BeforeChange, disk_error());
    rows(&database, "rows").insert("failed", "row").unwrap_err();
    drop(database);
    let database = place.open();
    let table = rows(&database, "rows");
    assert!(!database.is_refused());
    table.insert("after", "row").unwrap();
    assert_eq!(text(table.get("before").unwrap()).unwrap(), "row");
}

pub fn missing_not_created(place: &Place) {
    let missing = place.open_with(OpenOptions::new().create(false));
    assert_eq!(missing.unwrap_err().kind(), ErrorKind::Missing);
    assert!(!place.folder().exists());
    drop(place.open());
    place.open_with(OpenOptions::new().create(false)).unwrap();
}

/// A wrong path opened to be read is an error and not an empty database.
pub fn read_only_creates_nothing(place: &Place) {
    let missing = place.open_with(OpenOptions::new().read_only(true));
    assert_eq!(missing.unwrap_err().kind(), ErrorKind::Missing);
    assert!(!place.folder().exists());
}

/// A database that refuses writes makes no keyspace, but those it has can still be read.
pub fn refused_creates_nothing(place: &Place) {
    let database = place.open();
    rows(&database, "rows").insert("key", "row").unwrap();
    database.fail_next(Failure::AfterChange, disk_error());
    database.sync(Durability::SyncAll).unwrap_err();
    assert!(database.is_refused());
    let refused = database.keyspace("other", KeyspaceOptions::default());
    assert_eq!(refused.unwrap_err().kind(), ErrorKind::Refused);
    assert_eq!(database.keyspace_names().unwrap(), ["rows"]);
    assert_eq!(rows(&database, "rows").iter().count(), 1);
}

/// A database opened to be read refuses every change and keeps its rows.
pub fn read_only_refuses(place: &Place) {
    let database = place.open();
    rows(&database, "rows").insert("key", "row").unwrap();
    drop(database);
    let options = OpenOptions::new().read_only(true);
    let database = Database::open_existing(place.folder(), options).unwrap();
    let table = rows(&database, "rows");
    assert_eq!(text(table.get("key").unwrap()).as_deref(), Some("row"));
    let created = database.keyspace("other", KeyspaceOptions::default());
    assert_eq!(created.unwrap_err().kind(), ErrorKind::Invalid);
    for refused in [table.insert("key", "new"), table.clear(), table.compact()] {
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::Invalid);
    }
    drop((table, database));
    let database = place.open();
    assert_eq!(database.keyspace_names().unwrap(), ["rows"]);
    assert_eq!(rows(&database, "rows").iter().count(), 1);
}

/// A database leaves files of others in its folder alone and does not mix with another one.
pub fn folder_is_shared(place: &Place) {
    std::fs::create_dir_all(place.folder().join("git")).unwrap();
    std::fs::write(place.folder().join("git").join("notes"), "kept").unwrap();
    let database = place.open();
    rows(&database, "rows").insert("key", "row").unwrap();
    let kind = database.kind();
    drop(database);
    assert_eq!(DatabaseKind::detect(place.folder()).unwrap(), Some(kind));
    let kept = std::fs::read(place.folder().join("git").join("notes")).unwrap();
    assert_eq!(kept, b"kept");
    let empty = place.folder().join("git");
    let missing = Database::open_existing(empty, OpenOptions::new());
    assert_eq!(missing.unwrap_err().kind(), ErrorKind::Missing);
}

/// A database names every file it makes, while it is open and after it was closed.
pub fn owns_all_files(place: &Place) {
    let database = place.open();
    let kind = database.kind();
    let check = || {
        for entry in std::fs::read_dir(place.folder()).unwrap() {
            let name = entry.unwrap().file_name();
            assert!(kind.owns_file(name.to_str().unwrap()), "{name:?}");
        }
    };
    let table = rows(&database, "rows");
    table.insert("key", vec![7_u8; 100_000]).unwrap();
    table.flush().unwrap();
    database.sync(Durability::SyncAll).unwrap();
    check();
    drop((table, database));
    check();
}

/// Hints that a database cannot follow change nothing, also over many flushes.
pub fn large_hints_ignored(place: &Place) {
    let database = place.open();
    let hints = KeyspaceOptions::default()
        .block_bytes(u32::MAX)
        .buffer_bytes(u64::MAX)
        .levels(LevelShape {
            first_tables: u8::MAX,
            table_bytes: u64::MAX,
            growth: 10.0,
        });
    let table = database.keyspace("rows", hints).unwrap();
    for number in 0..40_u32 {
        table.insert("key", number.to_string()).unwrap();
        table.flush().unwrap();
    }
    assert_eq!(text(table.get("key").unwrap()).unwrap(), "39");
}

/// Tables far smaller than the rows that are written at once hold back no merging, so writers
/// never wait for it in vain.
pub fn tiny_tables_ignored(place: &Place) {
    let database = place.open();
    let (ended_tx, ended) = std::sync::mpsc::channel();
    for (name, buffer) in [("default", None), ("tiny", Some(1))] {
        let mut hints = KeyspaceOptions::default().levels(LevelShape {
            first_tables: 1,
            table_bytes: 1,
            growth: 10.0,
        });
        hints.buffer_bytes = buffer;
        let table = database.keyspace(name, hints).unwrap();
        let ended_tx = ended_tx.clone();
        // A writer that waits for ever must fail the test and not hold it, so nobody joins it.
        std::thread::spawn(move || {
            for number in 0..60_u32 {
                table.insert("key", number.to_string()).unwrap();
                table.insert(number.to_be_bytes(), [7; 1_000]).unwrap();
                table.flush().unwrap();
            }
            ended_tx.send(text(table.get("key").unwrap())).unwrap();
        });
    }
    for _ in 0..2 {
        let last = ended.recv_timeout(std::time::Duration::from_secs(120));
        assert_eq!(last.expect("a writer waits for ever").unwrap(), "59");
    }
}

/// Sizes and thread numbers are hints, however small.
pub fn hints_never_fail(place: &Place) {
    let smallest = OpenOptions::new()
        .journal_bytes(1)
        .worker_threads(0)
        .cache_bytes(1);
    let database = place.open_with(smallest).unwrap();
    let hints = KeyspaceOptions::default()
        .buffer_bytes(1)
        .block_bytes(4_096)
        .small_rows(true);
    let table = database.keyspace("rows", hints).unwrap();
    table.insert("key", vec![7_u8; 100_000]).unwrap();
    assert_eq!(table.size_of("key").unwrap(), Some(100_000));
}

/// Overwritten bytes are reported as an error. They never come back as a row.
pub fn damage_is_reported(place: &Place) {
    const ROWS: u32 = 4_000;
    let database = place.open();
    let table = rows(&database, "rows");
    let mut batch = database.batch();
    for number in 0..ROWS {
        batch.insert(&table, number.to_be_bytes(), number.to_string().repeat(20));
    }
    batch.commit().unwrap();
    table.flush().unwrap();
    database.sync(Durability::SyncAll).unwrap();
    let expected = collect(table.iter());
    drop((table, database));
    let largest = (files(&place.folder()).into_iter())
        .filter(|path| !path.to_string_lossy().ends_with(".jnl"))
        .max_by_key(|path| path.metadata().unwrap().len())
        .unwrap();
    let mut bytes = std::fs::read(&largest).unwrap();
    let middle = bytes.len() / 2;
    for byte in &mut bytes[middle..middle + 6_000] {
        *byte ^= 0x5A;
    }
    std::fs::write(&largest, bytes).unwrap();
    let kind = match place.open_with(OpenOptions::new()) {
        Err(error) => error.kind(),
        Ok(database) => {
            let read = |row: commonstorage::Row| row.into_inner();
            let table = rows(&database, "rows");
            let mut found = None;
            for (row, expected) in table.iter().map(read).zip(&expected) {
                match row {
                    Ok((key, value)) => {
                        assert_eq!((&*key, &*value), (&*expected.0, &*expected.1));
                    }
                    Err(error) => {
                        found = Some(error.kind());
                        break;
                    }
                }
            }
            found.expect("the damage is noticed")
        }
    };
    assert_eq!(kind, ErrorKind::Damaged);
}
