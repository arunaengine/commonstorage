// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions read one state, see their own writes and fail when what they read has changed.

use commonstorage::{ErrorKind, OpenOptions, Readable, Result};

use crate::support::{Place, collect, keys, rows, text};

fn assert_conflict(result: Result<()>) {
    let error = result.expect_err("the transaction conflicts");
    assert!(error.is_conflict(), "{error}");
    assert!(error.is_unapplied());
}

pub fn reads_own_writes(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for number in 0..100_u32 {
        table.insert(number.to_be_bytes(), "stored").unwrap();
    }
    let mut transaction = database.transaction().unwrap();
    transaction.insert(&table, 5_u32.to_be_bytes(), "own");
    transaction.insert(&table, 500_u32.to_be_bytes(), "own");
    for number in 10..90_u32 {
        transaction.remove(&table, number.to_be_bytes());
    }
    let read = |key: u32| text(transaction.get(&table, key.to_be_bytes()).unwrap());
    assert_eq!(read(5).as_deref(), Some("own"));
    assert_eq!(read(6).as_deref(), Some("stored"));
    assert_eq!(read(20), None);
    assert!(
        !transaction
            .contains_key(&table, 20_u32.to_be_bytes())
            .unwrap()
    );
    let forward = keys(transaction.iter(&table));
    assert_eq!(forward.len(), 21);
    assert_eq!(forward.last().unwrap(), &500_u32.to_be_bytes());
    let mut backward = keys(transaction.iter(&table).rev());
    backward.reverse();
    assert_eq!(backward, forward);
    // A range keeps the writes it began with.
    let range = transaction.iter(&table);
    transaction.insert(&table, 600_u32.to_be_bytes(), "own");
    assert_eq!(range.count(), 21);
    assert_eq!(table.iter().count(), 100);
    transaction.commit().unwrap();
    assert_eq!(table.iter().count(), 22);
}

pub fn point_read_conflicts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("read", "old").unwrap();
    let mut transaction = database.transaction().unwrap();
    assert_eq!(
        text(transaction.get(&table, "read").unwrap()).unwrap(),
        "old"
    );
    transaction.insert(&table, "written", "mine");
    table.insert("read", "new").unwrap();
    assert_eq!(
        text(transaction.get(&table, "read").unwrap()).unwrap(),
        "old"
    );
    assert_conflict(transaction.commit());
    assert_eq!(table.get("written").unwrap(), None);
}

pub fn absent_read_conflicts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut transaction = database.transaction().unwrap();
    assert!(!transaction.contains_key(&table, "absent").unwrap());
    transaction.insert(&table, "absent", "mine");
    table.insert("absent", "other").unwrap();
    assert_conflict(transaction.commit());
    assert_eq!(text(table.get("absent").unwrap()).unwrap(), "other");
}

/// Asking for a size and reading an own write count as reads.
pub fn small_reads_conflict(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("sized", "row").unwrap();
    let mut transaction = database.transaction().unwrap();
    assert_eq!(transaction.size_of(&table, "sized").unwrap(), Some(3));
    transaction.insert(&table, "mine", "row");
    table.insert("sized", "longer").unwrap();
    assert_conflict(transaction.commit());
    let mut own = database.transaction().unwrap();
    own.insert(&table, "own", "mine");
    assert_eq!(text(own.get(&table, "own").unwrap()).unwrap(), "mine");
    table.insert("own", "other").unwrap();
    assert_conflict(own.commit());
}

/// Every key of one call counts as read, also a missing one and one that the transaction wrote.
pub fn many_reads_conflict(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("stored", "old").unwrap();
    for (changed, conflicts) in [
        ("stored", true),
        ("own", true),
        ("none", true),
        ("x", false),
    ] {
        let mut transaction = database.transaction().unwrap();
        transaction.insert(&table, "own", "mine");
        let read = transaction.get_many(&table, &["none", "own", "stored"]);
        let read: Vec<_> = read.unwrap().into_iter().map(text).collect();
        assert_eq!(read[1..], [Some("mine".to_owned()), Some("old".to_owned())]);
        assert_eq!(read[0], None);
        table.insert(changed, "old").unwrap();
        match conflicts {
            true => assert_conflict(transaction.commit()),
            false => transaction.commit().unwrap(),
        }
        table.remove("none").unwrap();
    }
}

/// The first transaction of a new database conflicts like any later one, however many commits,
/// snapshots and flushes come between.
pub fn first_transaction_conflicts(place: &Place) {
    for round in 0..16 {
        let folder = place.folder().join(round.to_string());
        let database = place.open_at(&folder, OpenOptions::new()).unwrap();
        let mut transaction = database.transaction().unwrap();
        let table = rows(&database, "rows");
        assert_eq!(transaction.get(&table, "key").unwrap(), None);
        table.insert("key", "other").unwrap();
        for _ in 0..=round {
            table.insert("unrelated", "row").unwrap();
        }
        let _newer = database.snapshot();
        table.flush().unwrap();
        table.insert("unrelated", "again").unwrap();
        transaction.insert(&table, "key", "mine");
        assert!(transaction.commit().unwrap_err().is_conflict());
    }
}

pub fn range_read_conflicts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("a1", "row").unwrap();
    let mut transaction = database.transaction().unwrap();
    assert_eq!(collect(transaction.prefix(&table, "a")).len(), 1);
    transaction.insert(&table, "count", "1");
    table.insert("a2", "row").unwrap();
    assert_conflict(transaction.commit());
    let mut removing = database.transaction().unwrap();
    assert_eq!(collect(removing.prefix(&table, "a")).len(), 2);
    removing.insert(&table, "count", "2");
    table.remove("a1").unwrap();
    assert_conflict(removing.commit());
}

/// A range counts as read as a whole, also behind the row where the reader stopped.
pub fn unread_part_conflicts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for key in ["a", "b", "c"] {
        table.insert(key, "row").unwrap();
    }
    let mut transaction = database.transaction().unwrap();
    assert!(transaction.range(&table, "a"..="c").next().is_some());
    transaction.insert(&table, "z", "mine");
    table.insert("c", "other").unwrap();
    assert_conflict(transaction.commit());
}

pub fn blind_writes_pass(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut first = database.transaction().unwrap();
    let mut second = database.transaction().unwrap();
    first.insert(&table, "key", "first");
    second.insert(&table, "key", "second");
    second.commit().unwrap();
    first.commit().unwrap();
    assert_eq!(text(table.get("key").unwrap()).unwrap(), "first");
}

pub fn batch_causes_conflict(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut transaction = database.transaction().unwrap();
    assert_eq!(transaction.get(&table, "key").unwrap(), None);
    transaction.insert(&table, "other", "mine");
    let mut batch = database.batch();
    batch.insert(&table, "key", "batch");
    batch.commit().unwrap();
    assert_conflict(transaction.commit());
}

pub fn other_keys_pass(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("b", "row").unwrap();
    let mut transaction = database.transaction().unwrap();
    transaction.get(&table, "b").unwrap();
    assert_eq!(collect(transaction.range(&table, "b".."d")).len(), 1);
    transaction.insert(&table, "mine", "row");
    table.insert("a", "other").unwrap();
    table.insert("d", "other").unwrap();
    transaction.commit().unwrap();
    // A commit before the transaction began is part of what it reads.
    let mut later = database.transaction().unwrap();
    assert_eq!(later.iter(&table).count(), 4);
    later.insert(&table, "e", "row");
    later.commit().unwrap();
}

pub fn keyspaces_stay_apart(place: &Place) {
    let database = place.open();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    let mut transaction = database.transaction().unwrap();
    transaction.get(&left, "key").unwrap();
    transaction.insert(&left, "mine", "row");
    right.insert("key", "other").unwrap();
    transaction.commit().unwrap();
}

pub fn rollback_leaves_nothing(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut rolled = database.transaction().unwrap();
    rolled.insert(&table, "rolled", "back");
    rolled.rollback();
    let mut dropped = database.transaction().unwrap();
    dropped.insert(&table, "dropped", "row");
    drop(dropped);
    assert_eq!(table.iter().count(), 0);
}

pub fn read_only_commits(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let transaction = database.transaction().unwrap();
    transaction.get(&table, "key").unwrap();
    table.insert("key", "other").unwrap();
    transaction.commit().unwrap();
}

/// Upkeep changes no row, so a transaction that has read all of them still commits.
pub fn upkeep_spares_transactions(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("key", "row").unwrap();
    let mut transaction = database.transaction().unwrap();
    assert_eq!(transaction.iter(&table).count(), 1);
    transaction.insert(&table, "count", "1");
    table.release_journal().unwrap();
    table.flush().unwrap();
    table.compact().unwrap();
    database.trim_journal().unwrap();
    transaction.commit().unwrap();
}

/// Updating a row to the value it has writes nothing.
pub fn same_value_unwritten(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("key", "same").unwrap();
    let sequence = database.sequence().unwrap();
    let kept = table.update_fetch("key", |value| value.cloned()).unwrap();
    assert_eq!(text(kept).as_deref(), Some("same"));
    assert_eq!(table.update_fetch("absent", |_| None).unwrap(), None);
    assert_eq!(database.sequence().unwrap(), sequence);
}

/// Threads that retry conflicts lose no increment.
pub fn counter_loses_nothing(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..50 {
                    table
                        .update_fetch("counter", |value| {
                            let count: u32 = value.map_or(0, |value| {
                                std::str::from_utf8(value).unwrap().parse().unwrap()
                            });
                            Some((count + 1).to_string().into())
                        })
                        .unwrap();
                }
            });
        }
    });
    assert_eq!(text(table.get("counter").unwrap()).unwrap(), "200");
    assert_eq!(table.update_fetch("counter", |_| None).unwrap(), None);
    assert!(!table.contains_key("counter").unwrap());
}

/// Two transactions that each read what the other writes cannot both commit.
pub fn write_skew_fails(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("left", "1").unwrap();
    table.insert("right", "1").unwrap();
    let mut first = database.transaction().unwrap();
    let mut second = database.transaction().unwrap();
    first.get(&table, "right").unwrap();
    second.get(&table, "left").unwrap();
    first.insert(&table, "left", "0");
    second.insert(&table, "right", "0");
    first.commit().unwrap();
    assert_conflict(second.commit());
}

pub fn transactions_turned_off(place: &Place) {
    let database = place
        .open_with(OpenOptions::new().transactions(false))
        .unwrap();
    let table = rows(&database, "rows");
    table.insert("key", "value").unwrap();
    let refused = database.transaction().err().expect("no transaction starts");
    assert_eq!(refused.kind(), ErrorKind::Invalid);
    assert_eq!(text(table.get("key").unwrap()).unwrap(), "value");
}
