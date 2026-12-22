// SPDX-License-Identifier: MIT OR Apache-2.0
//! Snapshots stay as they were opened, and commits show up as a whole.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use commonstorage::{
    Database, Durability, Keyspace, OpenOptions, Readable, Rows, Snapshot, WriteTransaction,
};

use crate::support::{Place, collect, rows, text};

pub fn snapshot_never_changes(place: &Place) {
    let database = place.open();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    left.insert("kept", "old").unwrap();
    left.insert("removed", "old").unwrap();
    let snapshot = database.snapshot();
    left.insert("kept", "new").unwrap();
    left.remove("removed").unwrap();
    right.insert("later", "new").unwrap();
    for table in [&left, &right] {
        table.flush().unwrap();
        table.compact().unwrap();
    }
    let copy = snapshot.clone();
    drop(snapshot);
    assert_eq!(text(copy.get(&left, "kept").unwrap()).unwrap(), "old");
    assert_eq!(text(copy.get(&left, "removed").unwrap()).unwrap(), "old");
    assert_eq!(copy.get(&right, "later").unwrap(), None);
    assert_eq!(copy.iter(&left).count(), 2);
    assert_eq!(copy.iter(&right).count(), 0);
    let now = database.snapshot();
    assert_eq!(text(now.get(&left, "kept").unwrap()).unwrap(), "new");
    assert_eq!(now.iter(&left).count(), 1);
}

pub fn range_outlives_snapshot(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for number in 0..300_u32 {
        table.insert(number.to_be_bytes(), "old").unwrap();
    }
    let snapshot = database.snapshot();
    let mut range = snapshot.iter(&table);
    let first = range.next().unwrap().into_inner().unwrap();
    drop(snapshot);
    for number in 0..300_u32 {
        table.remove(number.to_be_bytes()).unwrap();
    }
    table.compact().unwrap();
    assert_eq!(first.0, 0_u32.to_be_bytes().into());
    let rest = collect(range);
    assert_eq!(rest.len(), 299);
    assert!(rest.iter().all(|(_, value)| value == b"old"));
}

pub fn batch_is_atomic(place: &Place) {
    let database = place.open();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    let mut batch = database.batch();
    batch.insert(&left, "key", "first");
    batch.insert(&right, "key", "right");
    batch.insert(&left, "key", "last");
    batch.insert(&left, "gone", "row");
    batch.remove(&left, "gone");
    assert_eq!(batch.len(), 5);
    assert_eq!(left.iter().count() + right.iter().count(), 0);
    batch.commit().unwrap();
    assert_eq!(text(left.get("key").unwrap()).unwrap(), "last");
    assert_eq!(text(right.get("key").unwrap()).unwrap(), "right");
    assert_eq!(left.get("gone").unwrap(), None);
    let mut dropped = database.batch();
    dropped.insert(&left, "dropped", "row");
    drop(dropped);
    assert_eq!(left.get("dropped").unwrap(), None);
    assert!(database.batch().is_empty());
    database.batch().commit().unwrap();
}

pub fn sequence_rises(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut last = database.sequence().unwrap();
    for number in 0..20_u32 {
        let before = database.snapshot();
        assert_eq!(before.sequence(), database.sequence().unwrap());
        table.insert(number.to_be_bytes(), "row").unwrap();
        let after = database.sequence().unwrap();
        assert!(after > last, "commit {number} raises the sequence");
        assert_ne!(before.sequence(), after);
        last = after;
    }
}

/// Snapshots with one sequence show one state, and the sequence never goes back.
pub fn sequence_names_state(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let done = AtomicBool::new(false);
    let found = std::thread::scope(|scope| {
        let readers: Vec<_> = (0..3)
            .map(|_| {
                scope.spawn(|| {
                    let (mut states, mut last) = (BTreeMap::new(), 0);
                    while !done.load(Ordering::Acquire) {
                        let snapshot = database.snapshot();
                        let sequence = snapshot.sequence();
                        let later = database.sequence().unwrap();
                        assert!(last <= sequence && sequence <= later);
                        last = later;
                        let value = text(snapshot.get(&table, "number").unwrap());
                        let number = value.map_or(0, |value| value.parse::<u32>().unwrap());
                        assert_eq!(*states.entry(sequence).or_insert(number), number);
                    }
                    states
                })
            })
            .collect();
        for number in 1..=1_500_u32 {
            let durability = match number % 10 {
                0 => Durability::SyncData,
                _ => Durability::Buffer,
            };
            let mut batch = database.batch().durability(durability);
            batch.insert(&table, "number", number.to_string());
            batch.commit().unwrap();
        }
        done.store(true, Ordering::Release);
        let states = readers.into_iter().map(|reader| reader.join().unwrap());
        states.collect::<Vec<_>>()
    });
    let mut all = BTreeMap::new();
    for (sequence, number) in found.into_iter().flatten() {
        assert_eq!(*all.entry(sequence).or_insert(number), number);
    }
    assert!(all.values().is_sorted());
}

/// Neither a snapshot nor a transaction nor a batch waits at its start for the disk, whatever
/// is written or tidied up meanwhile.
pub fn starts_never_wait(place: &Place) {
    let database = place.open();
    let (table, other) = (rows(&database, "rows"), rows(&database, "other"));
    table.insert("key", "row").unwrap();
    let started = Instant::now();
    database.sync(Durability::SyncAll).unwrap();
    let sync = started.elapsed();
    assert!(
        sync >= Duration::from_millis(50),
        "the disk is too fast: {sync:?}"
    );
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let readers = [(); 3].map(|()| {
            scope.spawn(|| {
                let mut longest = Duration::ZERO;
                while !done.load(Ordering::Acquire) {
                    let started = Instant::now();
                    let snapshot = database.snapshot();
                    let transaction = database.transaction().unwrap();
                    drop(database.batch());
                    longest = longest.max(started.elapsed());
                    assert!(snapshot.contains_key(&table, "key").unwrap());
                    drop(transaction);
                    std::thread::sleep(Duration::from_micros(200));
                }
                longest
            })
        });
        for round in 0..6_u32 {
            for number in 0..100_u32 {
                table.insert(number.to_be_bytes(), "row").unwrap();
            }
            let mut batch = database.batch().durability(Durability::SyncAll);
            batch.insert(&other, round.to_be_bytes(), vec![7_u8; 300_000]);
            batch.commit().unwrap();
            table.insert("large", vec![7_u8; 2_000_000]).unwrap();
            other.flush().unwrap();
            table.release_journal().unwrap();
            table.insert("key", "again").unwrap();
            database.trim_journal().unwrap();
        }
        done.store(true, Ordering::Release);
        for longest in readers.map(|reader| reader.join().unwrap()) {
            assert!(longest < sync / 2, "a start took {longest:?} of {sync:?}");
        }
    });
}

/// Readers beside a writer always find both rows of a commit with the same value.
pub fn threads_see_whole(place: &Place) {
    let database = place.open();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut last = 0;
                while !done.load(Ordering::Acquire) {
                    let snapshot = database.snapshot();
                    let number = |table| -> u32 {
                        let value = text(snapshot.get(table, "number").unwrap());
                        value.map_or(0, |value| value.parse().unwrap())
                    };
                    let (first, second) = (number(&left), number(&right));
                    assert_eq!(first, second);
                    assert!(first >= last, "a later snapshot goes back");
                    last = first;
                }
            });
        }
        for number in 1..=300_u32 {
            let mut batch = database.batch();
            batch.insert(&left, "number", number.to_string());
            batch.insert(&right, "number", number.to_string());
            batch.commit().unwrap();
        }
        done.store(true, Ordering::Release);
    });
}

/// A snapshot opened while a commit is written and other threads flush never gains its rows.
/// The commits are long and follow each other at once, so that a flush ends within one.
pub fn flush_keeps_snapshots(place: &Place) {
    const FILLING: u32 = 5_000;
    // Without transactions the rows are applied in this order, so the compared ones stand apart.
    let options = OpenOptions::new().transactions(false);
    let database = place.open_with(options).unwrap();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    let other = rows(&database, "other");
    let mut batches = Vec::new();
    for number in 1..=40_u32 {
        let mut batch = database.batch();
        batch.insert(&left, "number", number.to_string());
        for row in 0..FILLING {
            batch.insert(&left, row.to_be_bytes(), number.to_be_bytes());
        }
        batch.insert(&right, "number", number.to_string());
        batches.push(batch);
    }
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Ordering::Acquire) {
                other.insert("key", "row").unwrap();
                other.flush().unwrap();
            }
        });
        for _ in 0..3 {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let snapshot = database.snapshot();
                    let read = |table| text(snapshot.get(table, "number").unwrap());
                    let first = (read(&right), read(&left));
                    let again = (read(&right), read(&left));
                    if first.0 != first.1 || first != again {
                        done.store(true, Ordering::Release);
                    }
                    assert_eq!(first.0, first.1, "half a commit is visible");
                    assert_eq!(again, first, "a snapshot changed");
                }
            });
        }
        for batch in batches {
            batch.commit().unwrap();
        }
        done.store(true, Ordering::Release);
    });
}

/// Without transactions a direct reader never finds a later row of a commit before an earlier.
pub fn rows_keep_order(place: &Place) {
    let options = OpenOptions::new().transactions(false);
    let database = place.open_with(options).unwrap();
    let (first, second) = (rows(&database, "first"), rows(&database, "second"));
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    let Some(row) = second.last_key_value() else {
                        continue;
                    };
                    assert!(first.contains_key(row.key().unwrap()).unwrap());
                }
            });
        }
        for number in 0..2_000_u32 {
            let mut batch = database.batch();
            batch.insert(&first, number.to_be_bytes(), "row");
            batch.insert(&second, number.to_be_bytes(), "row");
            batch.commit().unwrap();
        }
        done.store(true, Ordering::Release);
    });
}

/// One snapshot serves many ranges at once, also from several threads.
pub fn ranges_interleave(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let mut batch = database.batch();
    for number in 0..4_000_u32 {
        batch.insert(&table, number.to_be_bytes(), "row");
    }
    batch.commit().unwrap();
    let snapshot = database.snapshot();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let (snapshot, table) = (snapshot.clone(), table.clone());
            scope.spawn(move || {
                let mut ranges: Vec<_> = (0..32_u32)
                    .map(|part| {
                        let bounds = (part * 125).to_be_bytes()..((part + 1) * 125).to_be_bytes();
                        snapshot.range(&table, bounds)
                    })
                    .collect();
                for step in 0..125_u32 {
                    for (part, range) in (0..32_u32).zip(&mut ranges) {
                        let key = range.next().unwrap().key().unwrap();
                        assert_eq!(key, (part * 125 + step).to_be_bytes().into());
                    }
                }
                assert!(ranges.iter_mut().all(|range| range.next().is_none()));
            });
        }
    });
}

/// Compiles only while handles may move to other threads and be shared by them.
#[test]
fn handles_cross_threads() {
    fn shared<T: Send + Sync>() {}
    fn moved<T: Send>() {}
    shared::<Database>();
    shared::<Keyspace>();
    shared::<Snapshot>();
    shared::<WriteTransaction>();
    moved::<Rows>();
}
