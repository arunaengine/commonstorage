// SPDX-License-Identifier: MIT OR Apache-2.0
//! What is still there after a database was closed, crashed or lost the end of its log.

use std::path::{Path, PathBuf};

use commonstorage::{Durability, ErrorKind, OpenOptions};

use crate::support::{Place, collect, files, rows, text};

pub fn rows_survive_reopen(place: &Place) {
    for (round, durability) in [
        Durability::Buffer,
        Durability::SyncData,
        Durability::SyncAll,
    ]
    .into_iter()
    .enumerate()
    {
        let database = place.open();
        let table = rows(&database, "rows");
        assert_eq!(table.iter().count(), round * 2);
        let mut batch = database.batch().durability(durability);
        batch.insert(&table, format!("batch {round}"), "row");
        batch.commit().unwrap();
        let mut transaction = database.transaction().unwrap().durability(durability);
        transaction.insert(&table, format!("transaction {round}"), "row");
        transaction.commit().unwrap();
        database.sync(durability).unwrap();
    }
    let database = place.open();
    assert_eq!(rows(&database, "rows").iter().count(), 6);
}

/// A finished commit is there after a crash of the process, whatever its durability.
pub fn buffer_survives_crash(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("single", "row").unwrap();
    let mut batch = database.batch();
    batch.insert(&table, "batch", "row");
    batch.commit().unwrap();
    let mut transaction = database.transaction().unwrap();
    transaction.insert(&table, "transaction", "row");
    transaction.remove(&table, "single");
    transaction.commit().unwrap();
    let copy = place.crashed_copy("crashed");
    let survivor = place.open_at(&copy, OpenOptions::new()).unwrap();
    let survived = collect(rows(&survivor, "rows").iter());
    assert_eq!(survived, collect(table.iter()));
    assert_eq!(survived.len(), 2);
}

/// The number of a commit is never given again, however the database ended.
pub fn sequence_survives_crash(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for number in 0..200_u32 {
        table.insert(number.to_be_bytes(), "row").unwrap();
    }
    let last = database.sequence().unwrap();
    let copy = place.crashed_copy("crashed");
    let survivor = place.open_at(&copy, OpenOptions::new()).unwrap();
    let sequence = survivor.sequence().unwrap();
    assert!(sequence >= last, "{sequence} is below {last}");
    rows(&survivor, "rows").insert("later", "row").unwrap();
    assert!(survivor.sequence().unwrap() > sequence);
}

pub fn sequence_survives_reopen(place: &Place) {
    let mut last = 0;
    for _ in 0..3 {
        let database = place.open();
        let sequence = database.sequence().unwrap();
        assert!(sequence >= last, "{sequence} is below {last}");
        rows(&database, "rows").insert("key", "value").unwrap();
        last = database.sequence().unwrap();
        assert!(last > sequence);
    }
}

/// A copy can go on from the sequence of its source.
pub fn sequence_can_start(place: &Place) {
    const START: u64 = 5_000_000;
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("marker", "row").unwrap();
    table.clear().unwrap();
    let refused = database.raise_sequence(u64::MAX).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Invalid);
    database.raise_sequence(START).unwrap();
    table.insert("key", "row").unwrap();
    assert!(database.sequence().unwrap() > START);
    assert_eq!(table.iter().count(), 1);
    database.raise_sequence(7).unwrap();
    assert!(database.sequence().unwrap() > START);
    drop((table, database));
    let database = place.open();
    assert!(database.sequence().unwrap() > START);
    assert_eq!(rows(&database, "rows").iter().count(), 1);
}

/// A sync after a durable commit has nothing left to do.
pub fn idle_sync_skipped(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let commit = |durability| {
        let mut batch = database.batch().durability(durability);
        batch.insert(&table, "key", "row");
        batch.commit().unwrap();
    };
    commit(Durability::Buffer);
    let before = database.sync_count();
    database.sync(Durability::SyncAll).unwrap();
    database.sync(Durability::SyncAll).unwrap();
    assert_eq!(database.sync_count(), before + 1);
    commit(Durability::SyncAll);
    database.sync(Durability::SyncAll).unwrap();
    database.sync(Durability::SyncData).unwrap();
    assert_eq!(database.sync_count(), before + 2);
    commit(Durability::SyncData);
    database.sync(Durability::SyncData).unwrap();
    assert_eq!(database.sync_count(), before + 3);
    database.sync(Durability::SyncAll).unwrap();
    assert_eq!(database.sync_count(), before + 4);
    commit(Durability::Buffer);
    database.sync(Durability::SyncAll).unwrap();
    database.sync(Durability::SyncData).unwrap();
    assert_eq!(database.sync_count(), before + 5);
}

/// Losing the end of the log loses whole commits from the end and never a part of one.
pub fn torn_log_prefix(place: &Place) {
    const COMMITS: u32 = 40;
    let database = place.open();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    for number in 1..=COMMITS {
        let mut batch = database.batch().durability(Durability::SyncAll);
        batch.insert(&left, number.to_be_bytes(), vec![b'l'; 300]);
        batch.insert(&right, number.to_be_bytes(), vec![b'r'; 300]);
        batch.insert(&right, "last", number.to_string());
        batch.commit().unwrap();
    }
    let mut shortest = COMMITS;
    // A database that logs whole pages loses only a few commits with 20,000 bytes.
    let log = std::fs::read(newest_log(&place.folder())).expect("readable log");
    for cut in [1, 50, 700, 5_000, 20_000, written_bytes(&log) / 2] {
        let copy = place.crashed_copy(&format!("cut {cut}"));
        tear_log(&newest_log(&copy), cut);
        let survivor = place.open_at(&copy, OpenOptions::new()).unwrap();
        let (left, right) = (rows(&survivor, "left"), rows(&survivor, "right"));
        let last = text(right.get("last").unwrap()).map_or(0, |last| last.parse().unwrap());
        let expected: Vec<_> = (1..=last).map(|n: u32| n.to_be_bytes().to_vec()).collect();
        let found = |rows: commonstorage::Rows| -> Vec<Vec<u8>> {
            let rows = collect(rows).into_iter().map(|(key, _)| key);
            rows.filter(|key| key != b"last").collect()
        };
        assert_eq!(found(left.iter()), expected, "{cut} bytes lost");
        assert_eq!(found(right.iter()), expected, "{cut} bytes lost");
        assert!(last < COMMITS, "{cut} bytes lost, but no commit");
        shortest = shortest.min(last);
    }
    assert!(shortest < COMMITS - 10);
}

pub fn newest_log(folder: &Path) -> PathBuf {
    let is_log = |path: &PathBuf| {
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        name.ends_with(".jnl") || name.ends_with("-wal")
    };
    (files(folder).into_iter().rfind(is_log)).expect("the database has a log")
}

/// Cuts the last `bytes` written bytes off a log.
pub fn tear_log(path: &Path, bytes: usize) {
    let mut log = std::fs::read(path).expect("readable log");
    log.truncate(written_bytes(&log).saturating_sub(bytes));
    std::fs::write(path, log).expect("writable log");
}

/// The length of a log without the unused zeros at its end.
pub fn written_bytes(log: &[u8]) -> usize {
    log.iter()
        .rposition(|byte| *byte != 0)
        .map_or(0, |last| last + 1)
}
