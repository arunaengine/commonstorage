// SPDX-License-Identifier: MIT OR Apache-2.0
//! Many sorted rows of one keyspace as one commit. There are so many that a database that writes
//! them in another way than a batch does so.

use std::sync::atomic::{AtomicBool, Ordering};

use commonstorage::{ByteView, Durability, ErrorKind, Keyspace, OpenOptions, Readable, Result};

use crate::support::{Place, collect, rows, text};

const ROWS: u32 = 25_000;

/// Writes `value` to every row, but removes one of a thousand.
fn write(table: &Keyspace, value: &str, durability: Durability) -> Result<()> {
    let rows = (0..ROWS).map(|number| {
        let value = (number % 1_000 != 7).then(|| value.into());
        (number.to_be_bytes().into(), value)
    });
    table.commit_sorted(rows, durability)
}

/// How many rows have which first and last value.
fn seen(view: &impl Readable, table: &Keyspace) -> (usize, String, String) {
    let rows = collect(view.iter(table));
    let text = |row: Option<&(Vec<u8>, Vec<u8>)>| {
        row.map_or_else(String::new, |(_, value)| {
            String::from_utf8_lossy(value).into()
        })
    };
    (rows.len(), text(rows.first()), text(rows.last()))
}

/// The rows take their place between the commits before and after, for snapshots and for reads
/// of the latest rows.
pub fn sorted_keep_order(place: &Place) {
    for transactions in [true, false] {
        let folder = place.folder().join(transactions.to_string());
        let options = OpenOptions::new().transactions(transactions);
        let database = place.open_at(&folder, options).unwrap();
        let (table, other) = (rows(&database, "rows"), rows(&database, "other"));
        for key in [0, 7, ROWS - 1, ROWS + 5] {
            table.insert(key.to_be_bytes(), "before").unwrap();
        }
        other.insert("key", "row").unwrap();
        let before = database.snapshot();
        write(&table, "sorted", Durability::Buffer).unwrap();
        let after = database.snapshot();
        assert!(after.sequence() > before.sequence());
        table.insert(1_u32.to_be_bytes(), "later").unwrap();
        let get = |key: u32| text(table.get(key.to_be_bytes()).unwrap());
        assert_eq!(get(0).as_deref(), Some("sorted"));
        assert_eq!(get(1).as_deref(), Some("later"));
        assert_eq!(get(7), None);
        assert_eq!(get(ROWS + 5).as_deref(), Some("before"));
        assert_eq!(seen(&before, &table), (4, "before".into(), "before".into()));
        let count = (ROWS - ROWS / 1_000 + 1) as usize;
        assert_eq!(
            seen(&after, &table),
            (count, "sorted".into(), "before".into())
        );
        let first = after.get(&table, 1_u32.to_be_bytes()).unwrap();
        assert_eq!(text(first).as_deref(), Some("sorted"));
        assert_eq!(other.iter().count(), 1);
    }
}

/// Whoever has read one of the rows or a range with one conflicts, and nobody else.
pub fn sorted_cause_conflicts(place: &Place) {
    let database = place.open();
    let (table, other) = (rows(&database, "rows"), rows(&database, "other"));
    let begin = |read: &dyn Fn(&commonstorage::WriteTransaction)| {
        let mut transaction = database.transaction().unwrap();
        read(&transaction);
        transaction.insert(&other, "key", "row");
        transaction
    };
    let key = |number: u32| number.to_be_bytes();
    let lost = [
        begin(&|view| drop(view.get(&table, key(3)).unwrap())),
        begin(&|view| assert!(!view.contains_key(&table, key(7)).unwrap())),
        begin(&|view| assert!(view.range(&table, key(9)..key(10)).next().is_none())),
    ];
    let kept = [
        begin(&|view| drop(view.get(&table, key(ROWS)).unwrap())),
        begin(&|view| drop(view.get(&other, key(3)).unwrap())),
        begin(&|view| assert!(view.range(&table, key(ROWS)..).next().is_none())),
    ];
    write(&table, "sorted", Durability::Buffer).unwrap();
    for transaction in lost {
        assert!(transaction.commit().unwrap_err().is_conflict());
    }
    for transaction in kept {
        transaction.commit().unwrap();
    }
    let mut later = database.transaction().unwrap();
    assert!(later.get(&table, key(3)).unwrap().is_some());
    later.insert(&table, key(3), "later");
    later.commit().unwrap();
}

/// Rows in another order, twice or too long change nothing.
pub fn wrong_rows_fail(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let before = database.sequence().unwrap();
    let row = |key: &[u8]| (ByteView::from(key), Some(ByteView::from("row")));
    let long = vec![b'z'; 65_536];
    for wrong in [
        vec![row(b"b"), row(b"a")],
        vec![row(b"a"), row(b"a")],
        vec![row(b"a"), row(&long)],
        vec![row(b""), row(b"a")],
    ] {
        let failed = table.commit_sorted(wrong, Durability::Buffer).unwrap_err();
        assert_eq!(failed.kind(), ErrorKind::Invalid);
        assert!(!database.is_refused());
    }
    table.commit_sorted([], Durability::SyncAll).unwrap();
    assert_eq!(table.iter().count(), 0);
    assert_eq!(database.sequence().unwrap(), before);
    table
        .commit_sorted([row(b"a"), row(b"b")], Durability::SyncData)
        .unwrap();
    assert_eq!(table.iter().count(), 2);
}

/// Beside other commits every snapshot shows all of the rows or none, and the others go on.
pub fn sorted_beside_commits(place: &Place) {
    let database = place.open();
    let (table, counters) = (rows(&database, "rows"), rows(&database, "counters"));
    let done = AtomicBool::new(false);
    let count = std::thread::scope(|scope| {
        let writer = scope.spawn(|| {
            let mut count = 0_u32;
            while !done.load(Ordering::Acquire) {
                count += 1;
                counters.insert("count", count.to_be_bytes()).unwrap();
            }
            count
        });
        scope.spawn(|| {
            while !done.load(Ordering::Acquire) {
                let snapshot = database.snapshot();
                let (count, first, last) = seen(&snapshot, &table);
                assert!(
                    [0, (ROWS - ROWS / 1_000) as usize].contains(&count),
                    "{count} rows"
                );
                assert_eq!(first, last);
                assert_eq!(seen(&snapshot, &table), (count, first, last));
            }
        });
        for round in 0..6 {
            write(&table, &round.to_string(), Durability::Buffer).unwrap();
        }
        done.store(true, Ordering::Release);
        writer.join().unwrap()
    });
    let stored = counters.get("count").unwrap().unwrap();
    assert_eq!(*stored, count.to_be_bytes());
}

/// After a crash the rows are there, and so is every commit before and after them.
pub fn sorted_survive_crash(place: &Place) {
    let database = place.open();
    let (table, other) = (rows(&database, "rows"), rows(&database, "other"));
    table.insert(3_u32.to_be_bytes(), "before").unwrap();
    other.insert("before", "row").unwrap();
    write(&table, "sorted", Durability::Buffer).unwrap();
    table.insert(5_u32.to_be_bytes(), "after").unwrap();
    other.insert("after", "row").unwrap();
    let copy = place.crashed_copy("crashed");
    let survivor = place.open_at(&copy, OpenOptions::new()).unwrap();
    assert_eq!(rows(&survivor, "other").iter().count(), 2);
    let survived = collect(rows(&survivor, "rows").iter());
    assert!(survived == collect(table.iter()));
    assert_eq!(survived.len(), (ROWS - ROWS / 1_000) as usize);
    assert!(survivor.sequence().unwrap() >= database.sequence().unwrap());
}

/// A close waits for sorted rows that are being written, and later ones find it closed.
pub fn close_awaits_sorted(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let outcomes = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|_| scope.spawn(|| write(&table, "sorted", Durability::Buffer)))
            .collect();
        database.close().unwrap();
        let ended = writers.into_iter().map(|writer| writer.join().unwrap());
        ended.collect::<Vec<_>>()
    });
    let mut written = 0;
    for outcome in outcomes {
        match outcome {
            Ok(()) => written = (ROWS - ROWS / 1_000) as usize,
            Err(error) => assert_eq!(error.kind(), ErrorKind::Closed),
        }
    }
    let failed = write(&table, "late", Durability::Buffer).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Closed);
    let database = place.open();
    assert_eq!(rows(&database, "rows").iter().count(), written);
}
