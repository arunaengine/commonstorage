// SPDX-License-Identifier: MIT OR Apache-2.0
//! Commits that wait at the same time share one sync, and each keeps its own outcome.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use commonstorage::{
    Database, Durability, Error, ErrorKind, Failure, Keyspace, Readable, Result, WriteBatch,
};

use crate::support::{Numbers, Place, collect, rows, text};

type Commit<'a> = Box<dyn FnOnce() -> Result<()> + Send + 'a>;

/// Lets `commits` wait in their order until all are there and answers what each returned, or
/// `None` where it panicked.
fn together(database: &Database, commits: Vec<Commit<'_>>) -> Vec<Option<Result<()>>> {
    std::thread::scope(|scope| {
        let waiting = database.hold_commits(|| {
            let start = |(number, commit)| {
                let thread = scope.spawn(commit);
                await_commits(database, number + 1);
                thread
            };
            commits
                .into_iter()
                .enumerate()
                .map(start)
                .collect::<Vec<_>>()
        });
        waiting
            .into_iter()
            .map(|thread| thread.join().ok())
            .collect()
    })
}

fn await_commits(database: &Database, count: usize) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while database.waiting_commits() < count {
        assert!(Instant::now() < deadline, "commit {count} never waited");
        std::thread::yield_now();
    }
}

fn batch(database: &Database, table: &Keyspace, key: &str, value: &str) -> WriteBatch {
    let mut batch = database.batch().durability(Durability::SyncAll);
    batch.insert(table, key, value);
    batch
}

fn all_stored(answers: &[Option<Result<()>>]) -> bool {
    answers.iter().all(|answer| matches!(answer, Some(Ok(()))))
}

pub fn waiting_share_sync(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let (syncs, sequence) = (database.sync_count(), database.sequence().unwrap());
    let commits = (0..8).map(|number| -> Commit<'_> {
        let durability = [Durability::SyncData, Durability::SyncAll][number % 2];
        let key = format!("key {number}");
        if number < 4 {
            let mut batch = database.batch().durability(durability);
            batch.insert(&table, key, "row");
            return Box::new(|| batch.commit());
        }
        let mut transaction = database.transaction().unwrap().durability(durability);
        assert_eq!(transaction.get(&table, &key).unwrap(), None);
        transaction.insert(&table, key, "row");
        Box::new(|| transaction.commit())
    });
    assert!(all_stored(&together(&database, commits.collect())));
    assert_eq!(database.sync_count(), syncs + 1);
    assert_eq!(table.iter().count(), 8);
    assert!(
        database.sequence().unwrap() >= sequence + 8,
        "each commit has a number"
    );
    // The shared sync was as strong as the strongest member asked for.
    database.sync(Durability::SyncAll).unwrap();
    assert_eq!(database.sync_count(), syncs + 1);
}

/// Commits that need no disk go before those that wait for it, in a commit of their own.
pub fn quick_commits_pass(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let commits = |database: &Database| -> Vec<Commit<'static>> {
        let commit = |number: u32| -> Commit<'static> {
            let durability = [Durability::SyncAll, Durability::Buffer][number as usize % 2];
            let mut batch = database.batch().durability(durability);
            batch.insert(&table, format!("key {number}"), "row");
            Box::new(|| batch.commit())
        };
        (0..6).map(commit).collect()
    };
    let syncs = database.sync_count();
    assert!(all_stored(&together(&database, commits(&database))));
    assert_eq!(database.sync_count(), syncs + 1);
    assert_eq!(table.iter().count(), 6);
    // Only the first commit of the database meets the failure, and the later one is refused.
    let broken = Error::from(std::io::Error::other("injected by the test"));
    database.fail_next(Failure::BeforeChange, broken);
    let answers = together(&database, commits(&database));
    let kinds = answers
        .into_iter()
        .map(|answer| answer.unwrap().unwrap_err().kind());
    let kinds: Vec<_> = kinds.collect();
    assert_eq!(kinds, [ErrorKind::Refused, ErrorKind::Io].repeat(3));
}

/// Commits of one group count in the order they came, and the last write to a key wins.
pub fn groups_keep_order(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("key", "old").unwrap();
    let before = database.snapshot();
    let commits = (0..8).map(|number| -> Commit<'_> {
        let mut batch = batch(&database, &table, "key", &number.to_string());
        batch.insert(&table, format!("own {number}"), "row");
        if number == 3 {
            batch.remove(&table, "own 2");
        }
        Box::new(|| batch.commit())
    });
    assert!(all_stored(&together(&database, commits.collect())));
    assert_eq!(text(table.get("key").unwrap()).as_deref(), Some("7"));
    assert_eq!(table.iter().count(), 8);
    assert!(!table.contains_key("own 2").unwrap());
    assert_eq!(collect(before.iter(&table)).len(), 1);
}

/// Of two transactions in one group that read what the other writes, the first one wins, and
/// no other member notices.
pub fn conflicts_in_group(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("read", "old").unwrap();
    let begin = |own: &'static str, range: bool| {
        let mut transaction = database.transaction().unwrap();
        match range {
            true => assert_eq!(transaction.prefix(&table, "read").count(), 1),
            false => assert!(transaction.contains_key(&table, "read").unwrap()),
        }
        transaction.insert(&table, "read", own);
        transaction.insert(&table, own, "row");
        transaction.durability(Durability::SyncAll)
    };
    let (first, second, third) = (begin("a", false), begin("b", false), begin("c", true));
    let blind = batch(&database, &table, "blind", "row");
    let mut apart = database
        .transaction()
        .unwrap()
        .durability(Durability::SyncAll);
    apart.get(&table, "other").unwrap();
    apart.insert(&table, "apart", "row");
    let syncs = database.sync_count();
    let commits: Vec<Commit<'_>> = vec![
        Box::new(|| first.commit()),
        Box::new(|| blind.commit()),
        Box::new(|| second.commit()),
        Box::new(|| third.commit()),
        Box::new(|| apart.commit()),
    ];
    let mut answers = together(&database, commits).into_iter().map(Option::unwrap);
    let mut next = || answers.next().unwrap();
    assert!(next().is_ok() && next().is_ok());
    for lost in [next(), next()] {
        assert!(lost.unwrap_err().is_conflict());
    }
    assert!(next().is_ok());
    assert_eq!(database.sync_count(), syncs + 1);
    assert_eq!(text(table.get("read").unwrap()).as_deref(), Some("a"));
    assert!(!table.contains_key("b").unwrap() && !table.contains_key("c").unwrap());
}

/// A transaction that is older than a group conflicts with each of its members.
pub fn groups_cause_conflicts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let older: Vec<_> = (0..4)
        .map(|number| {
            let mut transaction = database.transaction().unwrap();
            let key = format!("key {number}");
            assert_eq!(transaction.get(&table, &key).unwrap(), None);
            transaction.insert(&table, format!("mine {number}"), "row");
            transaction
        })
        .collect();
    let commits = (0..3).map(|number| -> Commit<'_> {
        let batch = batch(&database, &table, &format!("key {number}"), "row");
        Box::new(|| batch.commit())
    });
    assert!(all_stored(&together(&database, commits.collect())));
    let mut newer = database.transaction().unwrap();
    assert!(newer.contains_key(&table, "key 0").unwrap());
    newer.insert(&table, "newer", "row");
    let answers: Vec<_> = older.into_iter().map(|old| old.commit()).collect();
    for lost in &answers[..3] {
        assert!(lost.as_ref().unwrap_err().is_conflict());
    }
    assert!(answers[3].is_ok());
    newer.commit().unwrap();
}

/// A lost transaction in a refused database hears that no other try will help.
pub fn refusal_beats_conflict(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let lost = || {
        let mut transaction = database.transaction().unwrap();
        assert_eq!(transaction.get(&table, "key").unwrap(), None);
        transaction.insert(&table, "mine", "row");
        transaction
    };
    let (waiting, alone) = (lost(), lost());
    table.insert("key", "other").unwrap();
    let waited = std::thread::scope(|scope| {
        let thread = database.hold_commits(|| {
            let thread = scope.spawn(|| waiting.commit());
            await_commits(&database, 1);
            let broken = Error::from(std::io::Error::other("injected by the test"));
            database.fail_next(Failure::BeforeChange, broken);
            database.sync(Durability::Buffer).unwrap_err();
            thread
        });
        thread.join().unwrap()
    });
    for answer in [waited, alone.commit()] {
        assert_eq!(answer.unwrap_err().kind(), ErrorKind::Refused);
    }
}

/// If the disk fails a group, every member hears of it and none is there.
pub fn failure_reaches_members(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let commits = |database: &Database| -> Vec<WriteBatch> {
        let batch = |number: u32| batch(database, &table, &format!("key {number}"), "row");
        (0..6).map(batch).collect()
    };
    let boxed = |batches: Vec<WriteBatch>| -> Vec<Commit<'static>> {
        let boxed = |batch: WriteBatch| -> Commit<'static> { Box::new(|| batch.commit()) };
        batches.into_iter().map(boxed).collect()
    };
    // Nothing was changed, so each member gets its own try and none is lost.
    let locked = Error::new(ErrorKind::Locked, "injected by the test");
    database.fail_next(Failure::BeforeChange, locked);
    assert!(all_stored(&together(&database, boxed(commits(&database)))));
    assert_eq!(table.iter().count(), 6);
    table.clear().unwrap();

    let broken = Error::from(std::io::Error::other("injected by the test"));
    database.fail_next(Failure::BeforeChange, broken);
    for answer in together(&database, boxed(commits(&database))) {
        let error = answer.unwrap().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Io);
        assert!(!error.is_unapplied());
    }
    assert_eq!(table.iter().count(), 0);
    assert!(database.is_refused());
    assert_eq!(
        table.insert("later", "row").unwrap_err().kind(),
        ErrorKind::Refused
    );
}

/// A leader that panics leaves nobody waiting, and nobody is told that its rows are stored.
pub fn panic_frees_waiters(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    // More than one commit takes, so some of them wait for a second leader.
    let commits = (0..70).map(|number| -> Commit<'_> {
        let batch = batch(&database, &table, &format!("key {number}"), "row");
        Box::new(|| batch.commit())
    });
    let injected = Error::from(std::io::Error::other("injected by the test"));
    database.fail_next(Failure::Panic, injected);
    let answers = together(&database, commits.collect());
    assert_eq!(answers.iter().filter(|answer| answer.is_none()).count(), 1);
    assert!(answers.iter().flatten().all(Result::is_err));
    assert_eq!(table.iter().count(), 0);
    assert!(database.is_refused());
    assert_eq!(
        table.insert("later", "row").unwrap_err().kind(),
        ErrorKind::Refused
    );
}

/// Nobody sees a commit before its sync is done, whether it commits alone or with others.
pub fn synced_before_visible(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("key", "row").unwrap();
    let started = Instant::now();
    database.sync(Durability::SyncAll).unwrap();
    let sync = started.elapsed();
    assert!(
        sync >= Duration::from_millis(50),
        "the disk is too fast: {sync:?}"
    );
    for count in [1, 5] {
        let commit = |number: u32| -> Commit<'_> {
            let batch = batch(&database, &table, &format!("{count} {number}"), "row");
            Box::new(|| batch.commit())
        };
        let commits = (0..count).map(commit).collect();
        let (prefix, done) = (format!("{count} "), AtomicBool::new(false));
        let seen = |rows: &dyn Fn() -> usize| {
            let started = Instant::now();
            while rows() == 0 && !done.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(1));
            }
            started.elapsed()
        };
        std::thread::scope(|scope| {
            let latest = scope.spawn(|| seen(&|| table.prefix(&prefix).count()));
            let snapshot = || database.snapshot().prefix(&table, &prefix).count();
            let snapshot = scope.spawn(move || seen(&snapshot));
            assert!(all_stored(&together(&database, commits)));
            done.store(true, Ordering::Release);
            for seen in [latest, snapshot].map(|look| look.join().unwrap()) {
                assert!(seen >= sync / 2, "visible after {seen:?} of {sync:?}");
            }
        });
    }
}

/// A leader that panics while it commits for others takes its own waiting commit with it.
pub fn panic_before_turn(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let injected = Error::from(std::io::Error::other("injected by the test"));
    database.fail_next(Failure::Panic, injected);
    let (ended_tx, ended) = mpsc::channel();
    // The first one leads and commits for the second one before its own turn.
    let durabilities = [Durability::SyncAll, Durability::Buffer, Durability::SyncAll];
    database.hold_commits(|| {
        for (number, durability) in durabilities.into_iter().enumerate() {
            let mut batch = database.batch().durability(durability);
            batch.insert(&table, number.to_string(), "row");
            let ended_tx = ended_tx.clone();
            // Not joined, since a thread that hangs must fail the test and not hold it.
            std::thread::spawn(move || ended_tx.send(batch.commit()));
            await_commits(&database, number + 1);
        }
    });
    drop(ended_tx);
    let next = || ended.recv_timeout(Duration::from_secs(20));
    for _ in 0..2 {
        assert!(next().expect("a commit waits for ever").is_err());
    }
    assert!(matches!(next(), Err(mpsc::RecvTimeoutError::Disconnected)));
    let refused = table.insert("later", "row").unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Refused);
}

/// Money moves between accounts in two keyspaces while others read, flush and compact. No
/// snapshot, and no reopened database, ever shows another sum.
pub fn sums_never_change(place: &Place) {
    const ACCOUNTS: u64 = 40;
    const SUM: u64 = ACCOUNTS * 2 * 100;
    let database = place.open();
    let tables = [rows(&database, "left"), rows(&database, "right")];
    let mut batch = database.batch();
    for account in 0..ACCOUNTS {
        for table in &tables {
            batch.insert(table, account.to_be_bytes(), 100_u64.to_be_bytes());
        }
    }
    batch.commit().unwrap();
    let amount = |value: &[u8]| u64::from_be_bytes(value.try_into().unwrap());
    let sum = |database: &Database| -> u64 {
        let snapshot = database.snapshot();
        let tables = tables.iter().map(|table| rows(database, table.name()));
        let rows = tables.flat_map(|table| collect(snapshot.iter(&table)));
        rows.map(|(_, value)| amount(&value)).sum()
    };
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for reader in 0..3 {
            let (database, tables, done, sum) = (&database, &tables, &done, &sum);
            scope.spawn(move || {
                while !done.load(Ordering::Acquire) {
                    match reader {
                        0 => {
                            tables[0].flush().unwrap();
                            tables[1].compact().unwrap();
                        }
                        _ => {
                            let found = sum(database);
                            if found != SUM {
                                done.store(true, Ordering::Release);
                            }
                            assert_eq!(found, SUM);
                        }
                    }
                }
            });
        }
        let writers: Vec<_> = (0..8)
            .map(|seed| {
                let (database, tables) = (&database, &tables);
                scope.spawn(move || {
                    let mut numbers = Numbers::new(seed);
                    for _ in 0..100 {
                        let durability = match numbers.below(4) {
                            0 => Durability::SyncAll,
                            1 => Durability::SyncData,
                            _ => Durability::Buffer,
                        };
                        let places = [(), ()].map(|()| {
                            let table = &tables[numbers.below(2) as usize];
                            (table, numbers.below(ACCOUNTS).to_be_bytes())
                        });
                        let wanted = numbers.below(20);
                        loop {
                            let transaction = database.transaction().unwrap();
                            let mut transaction = transaction.durability(durability);
                            let [(from, source), (to, target)] = &places;
                            let read = |transaction: &commonstorage::WriteTransaction,
                                        table: &Keyspace,
                                        key: &[u8; 8]| {
                                amount(&transaction.get(table, key).unwrap().unwrap())
                            };
                            let left = read(&transaction, from, source);
                            let moved = wanted.min(left);
                            transaction.insert(from, *source, (left - moved).to_be_bytes());
                            let held = read(&transaction, to, target);
                            transaction.insert(to, *target, (held + moved).to_be_bytes());
                            match transaction.commit() {
                                Ok(()) => break,
                                Err(error) => assert!(error.is_conflict(), "{error}"),
                            }
                        }
                    }
                })
            })
            .collect();
        let ended = writers.into_iter().map(|writer| writer.join());
        let ended: Vec<_> = ended.collect();
        done.store(true, Ordering::Release);
        assert!(ended.iter().all(std::thread::Result::is_ok));
    });
    assert_eq!(sum(&database), SUM);
    if database.path().is_some() {
        let copy = place.crashed_copy("crashed");
        let survivor = place
            .open_at(&copy, commonstorage::OpenOptions::new())
            .unwrap();
        assert_eq!(sum(&survivor), SUM);
    }
}
