// SPDX-License-Identifier: MIT OR Apache-2.0
//! A close ends the database for every handle, frees its folder and loses nothing.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::time::Duration;

use commonstorage::{
    Database, Durability, Error, ErrorKind, Failure, KeyspaceOptions, Readable, Result, Rows,
    WriteTransaction,
};

use crate::support::{Numbers, Place, collect, open_files, rows, text};

fn assert_closed<T>(result: Result<T>) {
    let error = result.err().expect("the database is closed");
    assert_eq!(error.kind(), ErrorKind::Closed, "{error}");
    assert!(error.is_unapplied());
}

/// A range tells of the close and ends. Only own writes of a transaction can come after it.
fn assert_ends(mut range: Rows) {
    let row = range
        .by_ref()
        .map(commonstorage::Row::key)
        .find(Result::is_err)
        .expect("the error comes");
    assert_closed(row);
    assert!(range.take(10).count() <= 1);
}

/// Every call of every handle answers the error, and none of them panics or waits.
pub fn closed_handles_fail(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for number in 0..2_000_u32 {
        table.insert(number.to_be_bytes(), "row").unwrap();
    }
    table.insert("large", vec![7_u8; 50_000]).unwrap();
    let late = table.range("large"..="large").next().unwrap();
    let snapshot = database.snapshot();
    let mut transaction = database.transaction().unwrap();
    transaction.insert(&table, "own", "row");
    let mut joined = database.transaction().unwrap();
    joined.insert(&table, "joined", "row");
    let mut batch = database.batch();
    batch.insert(&table, "batch", "row");
    let mut ranges = [
        table.iter(),
        snapshot.iter(&table),
        transaction.iter(&table),
    ];
    for range in &mut ranges {
        range.next().unwrap().key().unwrap();
    }
    // The snapshot does not know this keyspace, and nothing is read of it before the close.
    let unread = snapshot.iter(rows(&database, "newer"));
    let sequence = snapshot.sequence();
    database.close().unwrap();
    database.close().unwrap();
    database.clone().close().unwrap();
    ranges.into_iter().chain([unread]).for_each(assert_ends);
    // A row that was given before may have its value already.
    if let Err(error) = late.value() {
        assert_eq!(error.kind(), ErrorKind::Closed);
    }
    assert_closed(table.get("own"));
    assert_closed(table.get_many(&["own"]));
    assert_closed(table.contains_key("own"));
    assert_closed(table.size_of("own"));
    assert_closed(table.is_empty());
    assert_closed(table.first_key_value().unwrap().key());
    assert_closed(table.insert("later", "row"));
    assert_closed(table.remove("later"));
    assert_closed(table.update_fetch("own", |_| None));
    for upkeep in [
        table.clear(),
        table.flush(),
        table.compact(),
        table.release_journal(),
    ] {
        assert_closed(upkeep);
    }
    fn read(view: &impl Readable, table: &commonstorage::Keyspace) {
        assert_closed(view.get(table, "own"));
        assert_closed(view.get_many(table, &["own"]));
        assert_closed(view.contains_key(table, "own"));
        assert_closed(view.size_of(table, "own"));
        assert_ends(view.prefix(table, "o"));
    }
    read(&snapshot, &table);
    read(&transaction, &table);
    read(&database.snapshot(), &table);
    assert_eq!(snapshot.sequence(), sequence);
    transaction.insert(&table, "more", "row");
    assert_closed(transaction.commit());
    assert_closed(batch.commit());
    assert_closed(database.batch().commit());
    assert_closed(database.transaction());
    let answers = database.commit_joined(vec![joined], Durability::Buffer, |_, _, _| Ok(()));
    answers.into_iter().for_each(assert_closed);
    for durability in [
        Durability::Buffer,
        Durability::SyncData,
        Durability::SyncAll,
    ] {
        assert_closed(database.sync(durability));
    }
    for name in ["rows", "other"] {
        assert_closed(database.keyspace(name, KeyspaceOptions::default()));
        assert_closed(database.existing_keyspace(name));
    }
    assert_closed(database.keyspace_names());
    assert_closed(database.sequence());
    assert_closed(database.raise_sequence(1 << 40));
    assert_closed(database.trim_journal());
    assert_closed(database.disk_bytes());
    assert_closed(database.journal_bytes());
    assert!(database.is_refused());
    // These cannot fail.
    let _ = (
        database.journal_files(),
        database.buffer_bytes(),
        database.strengths(),
    );
    assert_eq!(
        (table.name(), table.disk_bytes(), table.table_count()),
        ("rows", 0, 0)
    );
}

/// The folder can be opened again in this process while all kinds of old handles are alive, and
/// when those end, they do no harm to the new database.
pub fn close_frees_folder(place: &Place) {
    let mut kept = Vec::new();
    for round in 0..4_u32 {
        let database = place.open();
        let table = rows(&database, "rows");
        let stored = collect(table.iter());
        assert_eq!(stored.len(), round as usize * 300, "round {round}");
        assert!(stored.iter().all(|(_, value)| value == b"row"));
        for number in 0..300_u32 {
            table
                .insert((round * 300 + number).to_be_bytes(), "row")
                .unwrap();
        }
        let snapshot = database.snapshot();
        let mut range = snapshot.iter(&table);
        range.next().unwrap().key().unwrap();
        table.flush().unwrap();
        let mut flushed = table.iter();
        flushed.next().unwrap().key().unwrap();
        // The files that the ranges read are replaced now and removed when nobody reads them.
        table.insert("extra", "row").unwrap();
        table.remove("extra").unwrap();
        table.compact().unwrap();
        let mut transaction = database.transaction().unwrap();
        transaction.insert(&table, "never", "row");
        assert!(cfg!(not(target_os = "linux")) || !open_files(&place.folder()).is_empty());
        database.close().unwrap();
        assert_eq!(open_files(&place.folder()), [""; 0]);
        // Half of the old handles end while the next database is open.
        kept.push((database, table, transaction, [range, flushed]));
        if round % 2 == 1 {
            let next = place.open();
            let table = rows(&next, "rows");
            kept.clear();
            assert_eq!(table.iter().count(), (round as usize + 1) * 300);
            table.compact().unwrap();
            assert_eq!(table.iter().count(), (round as usize + 1) * 300);
        }
    }
}

/// Threads write, read and tidy up while the database is closed. Each stops with the error for
/// that and with no other, and the new database holds exactly what was confirmed.
pub fn close_beside_work(place: &Place) {
    const WRITERS: u64 = 4;
    let mut confirmed = [0_u64; WRITERS as usize];
    for round in 0..6 {
        let database = place.open();
        let table = rows(&database, "rows");
        for (writer, last) in (0..WRITERS).zip(&confirmed) {
            let stored = table.get(writer.to_be_bytes()).unwrap();
            let stored = stored.map_or(0, |stored| {
                u64::from_be_bytes(stored[..].try_into().unwrap())
            });
            assert_eq!(stored, *last, "writer {writer} before round {round}");
        }
        let commits = AtomicU64::new(0);
        let write = |writer: u64, last: &mut u64| -> Result<()> {
            loop {
                let (number, name) = (*last + 1, writer.to_be_bytes());
                let durability = match number % 40 {
                    0 => Durability::SyncData,
                    _ => Durability::Buffer,
                };
                let mut transaction = database.transaction()?.durability(durability);
                transaction.get(&table, name)?;
                transaction.insert(&table, name, number.to_be_bytes());
                match number % 3 {
                    0 => transaction.commit()?,
                    1 => {
                        let members = vec![transaction];
                        let mut answers =
                            database.commit_joined(members, durability, |_, _, _| Ok(()));
                        answers.remove(0)?;
                    }
                    _ => {
                        let mut batch = database.batch();
                        batch.insert(&table, name, number.to_be_bytes());
                        batch.insert(&table, "long", vec![7; 100_000]);
                        batch.commit()?;
                    }
                }
                *last = number;
                commits.fetch_add(1, Ordering::Relaxed);
            }
        };
        let read = |seed: u64| -> Result<()> {
            let mut numbers = Numbers::new(seed);
            let mut open = Vec::new();
            loop {
                let name = numbers.below(WRITERS).to_be_bytes();
                match numbers.below(6) {
                    0 => drop(table.get(name)?),
                    1 => drop(database.snapshot().get_many(&table, &[name])?),
                    2 => open.push(database.snapshot()),
                    3 => table
                        .iter()
                        .try_for_each(|row| row.into_inner().map(drop))?,
                    4 => drop(database.transaction()?.get(&table, name)?),
                    _ => open
                        .iter()
                        .try_for_each(|open| open.get(&table, name).map(drop))?,
                }
                open.truncate(5);
            }
        };
        let tidy = || -> Result<()> {
            for number in 0.. {
                database.trim_journal()?;
                table.flush()?;
                table.compact()?;
                database.sync(Durability::SyncData)?;
                rows_of(&database, &format!("other {round} {}", number % 3))?;
            }
            Ok(())
        };
        std::thread::scope(|scope| {
            let writers: Vec<_> = (0..WRITERS)
                .zip(&mut confirmed)
                .map(|(writer, last)| scope.spawn(move || write(writer, last)))
                .collect();
            let others = [
                scope.spawn(|| read(1)),
                scope.spawn(|| read(2)),
                scope.spawn(tidy),
            ];
            while commits.load(Ordering::Relaxed) < 40 {
                assert!(!writers.iter().any(|writer| writer.is_finished()));
                std::thread::yield_now();
            }
            let closers = [
                scope.spawn(|| database.close()),
                scope.spawn(|| database.close()),
            ];
            for closer in closers {
                closer.join().unwrap().unwrap();
                assert_eq!(open_files(&place.folder()), [""; 0]);
            }
            // Nobody has to end before the folder is free.
            drop(place.open());
            for worker in writers.into_iter().chain(others) {
                assert_closed(worker.join().unwrap());
            }
        });
    }
    assert!(confirmed.iter().sum::<u64>() >= 240);
}

fn rows_of(database: &Database, name: &str) -> Result<()> {
    let table = database.keyspace(name, KeyspaceOptions::default())?;
    table.insert("key", "row")
}

/// A commit that runs when the close begins ends with its own outcome, also if it reads more. One
/// that comes later is there or was refused, as it says.
pub fn close_awaits_commit(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let (runs_tx, runs) = mpsc::channel();
    let (go_tx, go) = mpsc::channel();
    std::thread::scope(|scope| {
        // Ends with this closure, so that the commit does not wait after a failed check.
        let go_tx = go_tx;
        let (open, running) = (&database, &table);
        let running = scope.spawn(move || {
            let mut member = open.transaction().unwrap();
            member.insert(running, "running", "row");
            let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
                runs_tx.send(()).unwrap();
                go.recv().unwrap();
                assert_eq!(view.get(running, "late")?, None);
                member.insert(running, "prepared", "row");
                Ok(())
            };
            open.commit_joined(vec![member], Durability::SyncData, prepare)
        });
        runs.recv().unwrap();
        let closing = scope.spawn(|| database.close());
        std::thread::sleep(Duration::from_millis(100));
        let late = scope.spawn(|| table.insert("late", "row"));
        std::thread::sleep(Duration::from_millis(20));
        assert!(!closing.is_finished(), "the commit still runs");
        go_tx.send(()).unwrap();
        let answers = running.join().unwrap();
        assert!(answers.iter().all(Result::is_ok), "{answers:?}");
        closing.join().unwrap().unwrap();
        let late = late.join().unwrap().inspect_err(|error| {
            assert_eq!(error.kind(), ErrorKind::Closed);
        });
        let database = place.open();
        let table = rows(&database, "rows");
        for name in ["running", "prepared"] {
            assert_eq!(text(table.get(name).unwrap()).as_deref(), Some("row"));
        }
        assert_eq!(table.contains_key("late").unwrap(), late.is_ok());
    });
}

/// A database that refuses writes says so once more, and its folder is free all the same.
pub fn refused_can_close(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("before", "row").unwrap();
    let failure = Error::from(std::io::Error::other("injected by the test"));
    database.fail_next(Failure::BeforeChange, failure);
    table.insert("failed", "row").unwrap_err();
    for _ in 0..2 {
        assert_eq!(database.close().unwrap_err().kind(), ErrorKind::Refused);
    }
    assert_closed(table.get("before"));
    let again = place.open();
    assert_eq!(collect(rows(&again, "rows").iter()).len(), 1);
}
