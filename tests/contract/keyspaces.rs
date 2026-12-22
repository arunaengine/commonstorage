// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keyspaces: names, deletion, clearing and upkeep.

use std::sync::atomic::{AtomicBool, Ordering};

use commonstorage::{Database, ErrorKind, KeyspaceOptions, OpenOptions, Readable};

use crate::support::{Place, collect, rows, text};

pub fn names_are_separate(place: &Place) {
    let database = place.open();
    let odd = "Odd name/with \"quotes\"; and %signs";
    let (left, right) = (rows(&database, "left"), rows(&database, odd));
    left.insert("key", "left").unwrap();
    right.insert("key", "right").unwrap();
    assert_eq!(text(left.get("key").unwrap()).unwrap(), "left");
    assert_eq!(text(right.get("key").unwrap()).unwrap(), "right");
    assert_eq!(right.name(), odd);
    assert_eq!(database.keyspace_names().unwrap(), [odd, "left"]);
    let longest = "n".repeat(255);
    rows(&database, &longest).insert("key", "long").unwrap();
    let too_long = "n".repeat(256);
    for name in ["", too_long.as_str()] {
        let refused = database.keyspace(name, KeyspaceOptions::default());
        assert_eq!(refused.unwrap_err().kind(), ErrorKind::Invalid);
    }
}

pub fn missing_stays_missing(place: &Place) {
    let database = place.open();
    assert!(!database.keyspace_exists("rows").unwrap());
    assert!(database.existing_keyspace("rows").unwrap().is_none());
    assert!(database.keyspace_names().unwrap().is_empty());
    let table = rows(&database, "rows");
    assert!(table.is_empty().unwrap());
    table.insert("key", "row").unwrap();
    assert!(!database.snapshot().is_empty(&table).unwrap());
    assert!(database.keyspace_exists("rows").unwrap());
    assert!(database.existing_keyspace("rows").unwrap().is_some());
}

/// Older snapshots and transactions read a keyspace that was created later as empty.
pub fn later_keyspace_empty(place: &Place) {
    let database = place.open();
    rows(&database, "first").insert("key", "row").unwrap();
    let snapshot = database.snapshot();
    let mut transaction = database.transaction().unwrap();
    let later = rows(&database, "later");
    later.insert("key", "row").unwrap();
    assert_eq!(snapshot.get(&later, "key").unwrap(), None);
    assert_eq!(snapshot.iter(&later).count(), 0);
    assert!(!snapshot.contains_key(&later, "key").unwrap());
    assert_eq!(transaction.get(&later, "key").unwrap(), None);
    transaction.insert(&later, "other", "row");
    assert!(transaction.commit().unwrap_err().is_conflict());
    let mut blind = database.transaction().unwrap();
    let newest = rows(&database, "newest");
    blind.insert(&newest, "key", "row");
    blind.commit().unwrap();
    assert_eq!(newest.iter().count(), 1);
}

/// Clearing takes no row from an older snapshot and disturbs no transaction.
pub fn clear_spares_readers(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("key", "row").unwrap();
    let snapshot = database.snapshot();
    let mut transaction = database.transaction().unwrap();
    assert_eq!(transaction.iter(&table).count(), 1);
    transaction.insert(&table, "own", "row");
    table.clear().unwrap();
    assert_eq!(snapshot.iter(&table).count(), 1);
    assert_eq!(
        text(transaction.get(&table, "key").unwrap()).unwrap(),
        "row"
    );
    transaction.commit().unwrap();
    assert_eq!(collect(table.iter()), [(b"own".to_vec(), b"row".to_vec())]);
}

pub fn clear_removes_rows(place: &Place) {
    let database = place.open();
    let (table, kept) = (rows(&database, "rows"), rows(&database, "kept"));
    for number in 0..1_000_u32 {
        table.insert(number.to_be_bytes(), "row").unwrap();
    }
    kept.insert("key", "kept").unwrap();
    table.clear().unwrap();
    assert_eq!(table.iter().count(), 0);
    assert!(!table.contains_key(1_u32.to_be_bytes()).unwrap());
    table.insert("new", "row").unwrap();
    assert_eq!(table.iter().count(), 1);
    assert_eq!(text(kept.get("key").unwrap()).unwrap(), "kept");
}

/// A snapshot opened after a clear shows it, also while another thread commits. The commits are
/// long and follow each other at once, so that a clear ends within one.
pub fn clear_hides_rows(place: &Place) {
    let options = OpenOptions::new().transactions(false);
    let database = place.open_with(options).unwrap();
    let (table, other) = (rows(&database, "rows"), rows(&database, "other"));
    let mut batches = Vec::new();
    for _ in 0..60 {
        let mut batch = database.batch();
        for row in 0..3_000_u32 {
            batch.insert(&other, row.to_be_bytes(), "row");
        }
        batches.push(batch);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for batch in batches {
                batch.commit().unwrap();
            }
            done.store(true, Ordering::Release);
        });
        while !done.load(Ordering::Acquire) {
            table.insert("key", "row").unwrap();
            table.clear().unwrap();
            let hidden = database.snapshot().is_empty(&table).unwrap();
            assert!(hidden, "a cleared row is still visible");
        }
    });
}

/// Upkeep may use a key of its own in a keyspace, but a row that a caller has there is safe.
pub fn upkeep_spares_rows(place: &Place) {
    const KEY: &[u8] = b"\xffcheckpoint";
    for transactions in [false, true] {
        let options = OpenOptions::new().transactions(transactions);
        let database = place.open_with(options).unwrap();
        let table = rows(&database, "rows");
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    while !done.load(Ordering::Acquire) {
                        table.release_journal().unwrap();
                    }
                });
            }
            for number in 0..400_u32 {
                table.insert(KEY, number.to_string()).unwrap();
                std::thread::yield_now();
                let stored = text(table.get(KEY).unwrap());
                if stored != Some(number.to_string()) {
                    done.store(true, Ordering::Release);
                }
                assert_eq!(stored, Some(number.to_string()), "a row was changed");
                table.clear().unwrap();
                std::thread::yield_now();
                let cleared = table.get(KEY).unwrap().is_none();
                if !cleared {
                    done.store(true, Ordering::Release);
                }
                assert!(cleared, "a cleared row came back");
            }
            done.store(true, Ordering::Release);
        });
    }
}

pub fn upkeep_changes_nothing(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for number in 0..2_000_u32 {
        table.insert(number.to_be_bytes(), "row").unwrap();
    }
    for number in (0..2_000_u32).filter(|number| number % 3 != 0) {
        table.remove(number.to_be_bytes()).unwrap();
    }
    let before = collect(table.iter());
    let snapshot = database.snapshot();
    table.flush().unwrap();
    table.compact().unwrap();
    table.release_journal().unwrap();
    database.trim_journal().unwrap();
    assert_eq!(before.len(), 667);
    assert_eq!(collect(table.iter()), before);
    assert_eq!(collect(snapshot.iter(&table)), before);
    let _sizes = (
        database.disk_bytes().unwrap(),
        database.journal_bytes().unwrap(),
        table.disk_bytes(),
    );
}

/// Handles of another database are refused, also when both databases are of one kind.
pub fn foreign_handles_fail(place: &Place) {
    let database = place.open();
    let own = rows(&database, "rows");
    let elsewhere = Place::new(database.kind());
    for other in [Database::memory(), elsewhere.open()] {
        let foreign = rows(&other, "rows");
        foreign.insert("key", "foreign").unwrap();
        let refused = database.snapshot().get(&foreign, "key").unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Invalid);
        let range = database.snapshot().iter(&foreign).has_row().unwrap_err();
        assert_eq!(range.kind(), ErrorKind::Invalid);
        let mut batch = database.batch();
        batch.insert(&own, "key", "value");
        batch.insert(&foreign, "key", "value");
        assert_eq!(batch.commit().unwrap_err().kind(), ErrorKind::Invalid);
        let mut transaction = database.transaction().unwrap();
        transaction.insert(&foreign, "key", "value");
        let error = transaction.commit().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Invalid);
    }
    assert!(own.is_empty().unwrap());
    assert!(!database.is_refused());
}
