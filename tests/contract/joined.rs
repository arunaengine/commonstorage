// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions that one caller commits together, as if each committed after the one before.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use commonstorage::{
    ByteView, Database, Durability, Error, ErrorKind, Failure, Keyspace, OpenOptions, Readable,
    Result, WriteTransaction,
};

use crate::durability::{newest_log, tear_log, written_bytes};
use crate::support::{Numbers, Place, collect, keys, rows, text};

const LOST: Option<ErrorKind> = Some(ErrorKind::Conflict);

/// A transaction that writes `own` after it has read `read`, unless that is empty.
fn member(database: &Database, table: &Keyspace, read: &str, own: &str) -> WriteTransaction {
    let mut transaction = database.transaction().unwrap();
    if !read.is_empty() {
        transaction.get(table, read).unwrap();
    }
    transaction.insert(table, own, own);
    transaction
}

/// Joins the transactions as they are.
fn join(database: &Database, members: Vec<WriteTransaction>) -> Vec<Option<ErrorKind>> {
    kinds(&database.commit_joined(members, Durability::Buffer, |_, _, _| Ok(())))
}

/// The error of each refused member, or `None` where it was accepted.
fn kinds(answers: &[Result<()>]) -> Vec<Option<ErrorKind>> {
    let kind = |answer: &Result<()>| answer.as_ref().err().map(Error::kind);
    answers.iter().map(kind).collect()
}

fn count(view: &impl Readable, table: &Keyspace) -> i64 {
    let stored = text(view.get(table, "count").unwrap());
    stored.map_or(0, |stored| stored.parse().unwrap())
}

/// Adds to the counter that `view` shows, which never falls below zero.
fn add(view: &impl Readable, table: &Keyspace, member: &mut WriteTransaction, change: i64) {
    let sum = (count(view, table) + change).max(0);
    member.insert(table, "count", sum.to_string());
}

fn injected() -> Error {
    Error::from(std::io::Error::other("injected by the test"))
}

/// Whoever has read a counter loses to an earlier member that changes it, also if only
/// `prepare` does so. Those that never read it add up in their order.
pub fn counters_add_up(place: &Place) {
    let database = place.open();
    let (table, counters) = (rows(&database, "rows"), rows(&database, "counters"));
    let begin = |own: &str, reads: bool| {
        let transaction = member(&database, &table, "", own);
        if reads {
            assert_eq!(count(&transaction, &counters), 0);
        }
        transaction
    };
    let members = ["a", "b", "c", "d", "e"];
    let members = members.map(|own| begin(own, own == "b")).into();
    // With the changes in another order, or as one sum, the end would be another one.
    let changes = [-3, 100, 5, -9, 4];
    let mut seen = Vec::new();
    let prepare = |place: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
        seen.push((place, count(view, &counters)));
        add(view, &counters, member, changes[place]);
        Ok(())
    };
    let answers = database.commit_joined(members, Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [None, LOST, None, None, None]);
    assert_eq!(seen, [(0, 0), (2, 0), (3, 5), (4, 0)]);
    assert_eq!(count(&database.snapshot(), &counters), 4);
    assert_eq!(keys(table.iter()), [b"a", b"c", b"d", b"e"]);
}

/// A member may have no writes of its own and get all its rows from `prepare`.
pub fn empty_members_prepared(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let empty = |read: &str| {
        let transaction = database.transaction().unwrap();
        transaction.contains_key(&table, read).unwrap();
        transaction
    };
    let members = vec![empty("free"), empty("free"), empty("count")];
    let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
        add(view, &table, member, 1);
        Ok(())
    };
    let answers = database.commit_joined(members, Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [None, None, LOST]);
    assert_eq!(count(&database.snapshot(), &table), 2);
    // Without any write there is no commit.
    let (syncs, sequence) = (database.sync_count(), database.sequence().unwrap());
    for members in [Vec::new(), vec![empty("free"), empty("count")]] {
        let expected = vec![None; members.len()];
        let answers = database.commit_joined(members, Durability::SyncAll, |_, _, _| Ok(()));
        assert_eq!(kinds(&answers), expected);
    }
    assert_eq!(database.sync_count(), syncs);
    assert_eq!(database.sequence().unwrap(), sequence);
}

/// A member loses to an earlier commit and to an accepted member before it. One that was
/// refused leaves nothing behind that another could meet.
pub fn refused_leave_nothing(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let late = member(&database, &table, "changed", "late");
    table.insert("changed", "row").unwrap();
    let ranged = |start: &str, end: &str, own: &str| {
        let mut transaction = database.transaction().unwrap();
        assert_eq!(transaction.range(&table, start..end).count(), 0);
        transaction.insert(&table, own, own);
        transaction
    };
    let members = vec![
        member(&database, &table, "b", "a"),
        late,
        member(&database, &table, "a", "b"),
        member(&database, &table, "", "wrong"),
        member(&database, &table, "", "unwanted"),
        member(&database, &table, "late", "c"),
        member(&database, &table, "b", "d"),
        member(&database, &table, "extra 3", "e"),
        ranged("a", "b", "f"),
        ranged("x", "z", "g"),
        ranged("d", "dd", "x"),
        ranged("u", "w", "y"),
        ranged("extra", "f", "z"),
    ];
    let prepare = |place: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
        assert!(!view.contains_key(&table, "late").unwrap());
        assert_eq!(view.prefix(&table, "extra").count(), usize::from(place > 0));
        match place {
            0 => member.insert(&table, "extra 0", "row"),
            3 => {
                member.insert(&table, "extra 3", "row");
                member.insert(&table, "", "a key that no row can have");
            }
            4 => {
                member.insert(&table, "extra 4", "row");
                return Err(injected());
            }
            _ => {}
        }
        Ok(())
    };
    let answers = database.commit_joined(members, Durability::Buffer, prepare);
    let (wrong, unwanted) = (Some(ErrorKind::Invalid), Some(ErrorKind::Io));
    let expected = [
        None, LOST, LOST, wrong, unwanted, None, None, None, LOST, None, LOST, None, LOST,
    ];
    assert_eq!(kinds(&answers), expected);
    let mut refused = answers.iter().filter_map(|answer| answer.as_ref().err());
    assert!(refused.all(Error::is_unapplied));
    let expected = ["a", "c", "changed", "d", "e", "extra 0", "g", "y"];
    assert_eq!(keys(table.iter()), expected.map(|key| key.as_bytes()));
    assert!(!database.is_refused());
}

/// `prepare` reads the rows that the earlier members leave, and not those of its own member.
pub fn view_shows_earlier(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for key in ["a", "c", "e", "g"] {
        table.insert(key, "stored").unwrap();
    }
    let changes: [&[(&str, Option<&str>)]; 3] = [
        &[("b", Some("first")), ("c", Some("first")), ("e", None)],
        &[("a", None), ("b", None), ("e", Some("second"))],
        &[("own", Some("third"))],
    ];
    let members = changes.map(|changes| {
        let mut transaction = database.transaction().unwrap();
        for (key, value) in changes {
            match value {
                Some(value) => transaction.insert(&table, *key, *value),
                None => transaction.remove(&table, *key),
            }
        }
        transaction
    });
    // Each `prepare` writes its place to the key `f`.
    let states: [&[(&str, &str)]; 3] = [
        &[
            ("a", "stored"),
            ("c", "stored"),
            ("e", "stored"),
            ("g", "stored"),
        ],
        &[
            ("a", "stored"),
            ("b", "first"),
            ("c", "first"),
            ("f", "0"),
            ("g", "stored"),
        ],
        &[("c", "first"), ("e", "second"), ("f", "1"), ("g", "stored")],
    ];
    let prepare = |place: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
        let expected: Vec<_> = (states[place].iter())
            .map(|(key, value)| (key.as_bytes().to_vec(), value.as_bytes().to_vec()))
            .collect();
        assert_eq!(collect(view.iter(&table)), expected);
        // The keys and values of the earlier members, with what `prepare` has added to them.
        assert_eq!(view.write_bytes(), [0, 15, 26][place]);
        let mut backward = keys(view.iter(&table).rev());
        backward.reverse();
        assert!(backward.iter().eq(expected.iter().map(|(key, _)| key)));
        assert_eq!(collect(view.range(&table, "b"..="f")), {
            let inner = |(key, _): &&(Vec<u8>, Vec<u8>)| (&b"b"[..]..=b"f").contains(&&**key);
            expected.iter().filter(inner).cloned().collect::<Vec<_>>()
        });
        let mut both = view.iter(&table);
        let ends = [both.next(), both.next_back()].map(|row| row.unwrap().key().unwrap().to_vec());
        assert_eq!(ends[0], expected[0].0);
        assert_eq!(ends[1], b"g");
        assert_eq!(both.count(), expected.len() - 2);
        for key in ["a", "b", "c", "e", "f", "own"] {
            let row = states[place].iter().find(|(stored, _)| *stored == key);
            let value = row.map(|(_, value)| *value);
            let stored = text(view.get(&table, key).unwrap());
            assert_eq!(stored.as_deref(), value);
            assert_eq!(view.contains_key(&table, key).unwrap(), value.is_some());
            let size = view.size_of(&table, key).unwrap();
            assert_eq!(size, value.map(|value| value.len() as u32));
        }
        member.insert(&table, "f", place.to_string());
        Ok(())
    };
    let answers = database.commit_joined(members.into(), Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [None; 3]);
    assert_eq!(
        keys(table.iter()),
        ["c", "e", "f", "g", "own"].map(str::as_bytes)
    );
    assert_eq!(text(table.get("f").unwrap()).as_deref(), Some("2"));
}

/// What `prepare` reads through the member itself counts as read by it.
pub fn late_reads_conflict(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let members = ["a", "b", "c"].map(|own| member(&database, &table, "", own));
    table.insert("changed", "row").unwrap();
    let prepare = |place: usize, _: &WriteTransaction, member: &mut WriteTransaction| {
        // The member still sees the state it began with.
        let read = ["free", "changed", "a"][place];
        assert_eq!(member.get(&table, read).unwrap(), None);
        Ok(())
    };
    let answers = database.commit_joined(members.into(), Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [None, LOST, LOST]);
    assert_eq!(keys(table.iter()), ["a", "changed"].map(str::as_bytes));
}

/// A transaction that `prepare` has kept back is checked from its first read on, whether it comes
/// again as a member or in the place of one.
pub fn kept_members_checked(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    for replaces in [false, true] {
        let mut kept = None;
        let first = vec![member(&database, &table, "read", "own")];
        let answers = database.commit_joined(first, Durability::Buffer, |_, _, member| {
            kept = Some(std::mem::replace(member, database.transaction()?));
            Err(injected())
        });
        assert_eq!(kinds(&answers), [Some(ErrorKind::Io)]);
        table.insert("read", "later").unwrap();
        let again = match replaces {
            true => member(&database, &table, "", "other"),
            false => kept.take().unwrap(),
        };
        let answers = database.commit_joined(vec![again], Durability::Buffer, |_, _, member| {
            if let Some(kept) = kept.take() {
                *member = kept;
            }
            Ok(())
        });
        assert_eq!(kinds(&answers), [LOST], "replaces {replaces}");
    }
    assert_eq!(keys(table.iter()), [b"read"]);
}

/// Members that cannot commit alone cannot do so here, and the others do not notice.
pub fn wrong_members_fail(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let other = Database::memory();
    let foreign = rows(&other, "rows");
    let mut long = member(&database, &table, "", "long");
    long.remove(&table, vec![b'k'; 65_536]);
    let mut mixed = member(&database, &table, "", "mixed");
    mixed.insert(&foreign, "key", "row");
    let members = vec![
        member(&database, &table, "", "good"),
        long,
        member(&other, &foreign, "", "foreign"),
        mixed,
        member(&database, &table, "", "swapped"),
        member(&database, &table, "", "last"),
    ];
    let mut prepared = Vec::new();
    let prepare = |place: usize, _: &WriteTransaction, own: &mut WriteTransaction| {
        prepared.push(place);
        if place == 4 {
            *own = member(&other, &foreign, "", "foreign");
        }
        Ok(())
    };
    let wrong = Some(ErrorKind::Invalid);
    let answers = database.commit_joined(members, Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [None, wrong, wrong, wrong, wrong, None]);
    assert_eq!(prepared, [0, 4, 5]);
    assert_eq!(keys(table.iter()), ["good", "last"].map(str::as_bytes));
    assert_eq!(foreign.iter().count(), 0);
}

/// However many members there are and however large they are, they are one commit. The last
/// write to a key wins.
pub fn members_share_commit(place: &Place) {
    const MEMBERS: usize = 200;
    let database = place.open();
    let table = rows(&database, "rows");
    for sizes in [vec![100_000; MEMBERS], vec![20_000_000]] {
        let before = database.snapshot();
        let (syncs, stored) = (database.sync_count(), before.iter(&table).count());
        let member = |(number, size): (usize, &usize)| {
            let mut transaction = database.transaction().unwrap();
            assert_eq!(transaction.write_bytes(), 0);
            transaction.insert(&table, "last", number.to_string());
            transaction.insert(&table, format!("{size} {number}"), vec![7; *size]);
            assert!(transaction.write_bytes() > *size);
            transaction
        };
        let count = sizes.len();
        let members = sizes.iter().enumerate().map(member).collect();
        let answers = database.commit_joined(members, Durability::SyncAll, |_, _, _| Ok(()));
        assert_eq!(kinds(&answers), vec![None; count]);
        assert_eq!(database.sync_count(), syncs + 1);
        assert!(database.sequence().unwrap() > before.sequence());
        let last = text(table.get("last").unwrap()).unwrap();
        assert_eq!(last, (count - 1).to_string());
        assert_eq!(table.prefix(sizes[0].to_string()).count(), count);
        assert_eq!(before.iter(&table).count(), stored);
    }
}

/// The commit is as durable as the strongest of those that ask for it.
pub fn strongest_durability_counts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let (weak, strong) = (Durability::Buffer, Durability::SyncAll);
    for (asked, own) in [(weak, weak), (weak, strong), (strong, weak)] {
        let member = member(&database, &table, "", "key").durability(own);
        let before = database.sync_count();
        let answers = database.commit_joined(vec![member], asked, |_, _, _| Ok(()));
        assert_eq!(kinds(&answers), [None]);
        let synced = database.sync_count() - before;
        assert_eq!(synced, u64::from(asked == strong || own == strong));
        // It has nothing left to do after a strong one.
        database.sync(strong).unwrap();
        assert_eq!(database.sync_count(), before + 1);
    }
}

fn three_members(database: &Database, table: &Keyspace) -> Vec<WriteTransaction> {
    vec![
        member(database, table, "", "a"),
        member(database, table, "a", "b"),
        member(database, table, "b", "c"),
    ]
}

/// A disk without space for all of them takes none, also if one alone would fit.
pub fn full_disk_undone(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let sequence = database.sequence().unwrap();
    let full = Error::new(ErrorKind::OutOfSpace, "injected by the test");
    database.fail_next(Failure::Unapplied, full);
    let members = three_members(&database, &table);
    let answers = database.commit_joined(members, Durability::Buffer, |_, _, _| Ok(()));
    let full = Some(ErrorKind::OutOfSpace);
    assert_eq!(kinds(&answers), [full, LOST, full]);
    let mut errors = answers.into_iter().map(Result::unwrap_err);
    assert!(errors.all(|error| error.is_unapplied()));
    assert_eq!(table.iter().count(), 0);
    assert_eq!(database.sequence().unwrap(), sequence);
    assert!(!database.is_refused());
    let members = three_members(&database, &table);
    assert_eq!(join(&database, members), [None, LOST, None]);
}

/// If nobody knows whether the commit is there, every accepted member hears so.
pub fn unknown_outcome_shared(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    database.fail_next(Failure::AfterChange, injected());
    let members = three_members(&database, &table);
    let answers = database.commit_joined(members, Durability::Buffer, |_, _, _| Ok(()));
    let unknown = Some(ErrorKind::Io);
    assert_eq!(kinds(&answers), [unknown, LOST, unknown]);
    for answer in [&answers[0], &answers[2]] {
        assert!(!answer.as_ref().unwrap_err().is_unapplied());
    }
    assert!(database.is_refused());
    // No other try helps now, so nobody hears of a conflict.
    let members = three_members(&database, &table);
    let prepare = |_: usize, _: &WriteTransaction, _: &mut WriteTransaction| {
        panic!("nothing can be committed any more")
    };
    let answers = database.commit_joined(members, Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [Some(ErrorKind::Refused); 3]);
}

/// A transaction that stays open notices every row of a joined commit, also those that only
/// `prepare` wrote. So does one that commits together with others later.
pub fn joined_causes_conflicts(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let open = ["a", "count", "free"].map(|read| member(&database, &table, read, "late"));
    let later = ["count", "free"].map(|read| member(&database, &table, read, "later"));
    let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
        add(view, &table, member, 1);
        Ok(())
    };
    let members = vec![member(&database, &table, "", "a")];
    let answers = database.commit_joined(members, Durability::Buffer, prepare);
    assert_eq!(kinds(&answers), [None]);
    let answers = open.map(WriteTransaction::commit);
    assert_eq!(kinds(&answers), [LOST, LOST, None]);
    assert_eq!(join(&database, later.into()), [LOST, None]);
}

/// Nothing is committed between the state that `prepare` reads and the joined commit.
pub fn nothing_comes_between(place: &Place) {
    let database = place.open();
    let (table, counters) = (rows(&database, "rows"), rows(&database, "counters"));
    counters.insert("count", "5").unwrap();
    std::thread::scope(|scope| {
        let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
            let others = [
                scope.spawn(|| table.insert("other", "row")),
                scope.spawn(|| counters.clear()),
            ];
            // Long enough for both, if they do not have to wait for this thread.
            std::thread::sleep(Duration::from_millis(200));
            assert!(others.iter().all(|other| !other.is_finished()));
            assert_eq!(count(view, &counters), 5);
            add(view, &counters, member, 1);
            Ok(())
        };
        let members = vec![member(&database, &table, "", "a")];
        let answers = database.commit_joined(members, Durability::Buffer, prepare);
        assert_eq!(kinds(&answers), [None]);
    });
    assert_eq!(counters.iter().count(), 0, "the clear came last");
    assert_eq!(table.iter().count(), 2);
}

/// Joined and single commits of several threads change the same counter, and none is lost.
pub fn counters_beside_commits(place: &Place) {
    const ROUNDS: u64 = 40;
    let database = place.open();
    let table = rows(&database, "rows");
    let accepted = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for thread in 0..2 {
            let (database, table, accepted) = (&database, &table, &accepted);
            scope.spawn(move || {
                for round in 0..ROUNDS {
                    let members = (0..5).map(|number| {
                        let own = format!("{thread} {round} {number}");
                        member(database, table, "shared", &own)
                    });
                    let mut members: Vec<_> = members.collect();
                    members[3].insert(table, "shared", "row");
                    let prepare =
                        |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
                            add(view, table, member, 1);
                            Ok(())
                        };
                    let answers = database.commit_joined(members, Durability::Buffer, prepare);
                    let count = answers.iter().filter(|answer| answer.is_ok()).count();
                    accepted.fetch_add(count as u64, Ordering::Relaxed);
                }
            });
            scope.spawn(move || {
                for _ in 0..ROUNDS {
                    let raise = |value: Option<&ByteView>| {
                        let stored = text(value.cloned());
                        let stored: u64 = stored.map_or(0, |stored| stored.parse().unwrap());
                        Some((stored + 1).to_string().into())
                    };
                    table.update_fetch("count", raise).unwrap();
                }
            });
        }
    });
    let accepted = accepted.into_inner();
    assert!(accepted > 0);
    let expected = (accepted + 2 * ROUNDS) as i64;
    assert_eq!(count(&database.snapshot(), &table), expected);
    // The counter and the shared row come on top.
    assert_eq!(table.iter().count() as u64, accepted + 2);
}

/// The same transactions give the same answers and rows, whether they are joined or committed
/// one after another.
pub fn joined_matches_single(place: &Place) {
    const KEYS: u64 = 24;
    let mut numbers = Numbers::new(20_261_223);
    let joined = place.open();
    let folder = place.folder().with_file_name("single");
    let single = place.open_at(&folder, OpenOptions::new()).unwrap();
    let sides = [&joined, &single];
    let tables = sides.map(|side| ["left", "right"].map(|name| rows(side, name)));
    // Both sides open the same transactions, and some stay open for a later round.
    let mut waiting: Vec<[WriteTransaction; 2]> = Vec::new();
    let mut found = [0; 3];
    for round in 0..150_u64 {
        for _ in 0..numbers.below(12) {
            let mut pair = sides.map(|side| side.transaction().unwrap());
            for _ in 0..numbers.below(6) {
                let (step, table) = (numbers.below(7), numbers.below(2) as usize);
                let [key, end] = [(), ()].map(|()| [numbers.below(KEYS) as u8]);
                let value = numbers.below(1 << 40).to_string();
                let mut seen = Vec::new();
                for (transaction, tables) in pair.iter_mut().zip(&tables) {
                    let table = &tables[table];
                    match step {
                        0 => seen.push(format!("{:?}", transaction.get(table, key).unwrap())),
                        1 => seen.push(format!("{:?}", transaction.size_of(table, key).unwrap())),
                        2 => {
                            let range = transaction.range(table, key..end);
                            seen.push(format!("{:?}", collect(range)));
                        }
                        3 => transaction.remove(table, key),
                        _ => transaction.insert(table, key, value.as_str()),
                    }
                }
                assert!(seen.windows(2).all(|pair| pair[0] == pair[1]));
            }
            waiting.push(pair);
        }
        if numbers.below(4) == 0 {
            let key = [numbers.below(KEYS) as u8];
            for tables in &tables {
                tables[0].insert(key, "plain").unwrap();
            }
        }
        let kept = numbers.below(waiting.len() as u64 + 1) as usize / 3;
        let taken = waiting.len() - kept;
        let (mut left, mut right) = (Vec::new(), Vec::new());
        for [one, other] in waiting.drain(..taken) {
            left.push(one);
            right.push(other);
        }
        let steps: Vec<_> = (0..taken).map(|_| numbers.below(1_000)).collect();
        let prepare = |place: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
            adjust(steps[place], view, &tables[0], member)
        };
        let left = kinds(&joined.commit_joined(left, Durability::Buffer, prepare));
        for (place, mut member) in right.into_iter().enumerate() {
            let adjusted = adjust(steps[place], &single.snapshot(), &tables[1], &mut member);
            let refused = adjusted.is_err();
            let answer = kinds(&[adjusted.and_then(|()| member.commit())])[0];
            // Alone, it is checked for a conflict only after it was not refused.
            assert!(left[place] == answer || (refused && left[place] == LOST));
            let kind = match left[place] {
                None => 0,
                LOST => 1,
                _ => 2,
            };
            found[kind] += 1;
        }
        for (one, other) in tables[0].iter().zip(&tables[1]) {
            assert_eq!(collect(one.iter()), collect(other.iter()), "round {round}");
        }
    }
    assert!(found.iter().all(|count| *count > 30), "{found:?}");
}

/// Adds rows that depend on the state which the member commits on, or refuses it.
fn adjust(
    step: u64,
    view: &impl Readable,
    tables: &[Keyspace; 2],
    member: &mut WriteTransaction,
) -> Result<()> {
    let sum = count(view, &tables[1]);
    if step.is_multiple_of(9) {
        return Err(injected());
    }
    add(view, &tables[1], member, step as i64 % 40 - 15);
    let key = [(step % 24) as u8];
    let next = match step % 3 {
        0 => view.range(&tables[0], key..).next(),
        1 => view.range(&tables[0], ..key).next_back(),
        _ => view.first_key_value(&tables[0]),
    };
    if let Some(next) = next {
        let (key, value) = next.into_inner()?;
        match value.len() > 8 {
            true => member.insert(&tables[0], key, sum.to_string()),
            false => member.remove(&tables[0], key),
        }
    }
    Ok(())
}

/// A joined commit is there as a whole or not at all, wherever the log ends after a crash.
pub fn torn_joined_whole(place: &Place) {
    const COMMITS: usize = 12;
    const MEMBERS: usize = 30;
    let database = place.open();
    let (left, right) = (rows(&database, "left"), rows(&database, "right"));
    for commit in 0..COMMITS {
        let members = (0..MEMBERS).map(|number| {
            let mut transaction = database.transaction().unwrap();
            let key = ((commit * MEMBERS + number) as u64).to_be_bytes();
            transaction.insert(&left, key, vec![b'l'; 300]);
            transaction.insert(&right, key, vec![b'r'; 300]);
            transaction
        });
        let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
            add(view, &left, member, 1);
            Ok(())
        };
        let answers = database.commit_joined(members.collect(), Durability::Buffer, prepare);
        assert_eq!(kinds(&answers), [None; MEMBERS]);
    }
    let log = std::fs::read(newest_log(&place.folder())).expect("readable log");
    let written = written_bytes(&log);
    let mut found = Vec::new();
    for cut in [0, 1, 700, 9_000, written / 7, written / 3, written / 2] {
        let copy = place.crashed_copy(&format!("cut {cut}"));
        tear_log(&newest_log(&copy), cut);
        let survivor = place.open_at(&copy, OpenOptions::new()).unwrap();
        let (left, right) = (rows(&survivor, "left"), rows(&survivor, "right"));
        let stored = count(&survivor.snapshot(), &left) as usize;
        assert_eq!(stored % MEMBERS, 0, "{cut} bytes lost");
        let expected: Vec<_> = (0..stored as u64).map(u64::to_be_bytes).collect();
        for table in [&left, &right] {
            let mut keys = keys(table.iter());
            keys.retain(|key| key != b"count");
            assert_eq!(keys, expected, "{cut} bytes lost");
        }
        found.push(stored);
    }
    assert_eq!(found[0], COMMITS * MEMBERS);
    assert!(found[1] < found[0] && found[6] < found[1], "{found:?}");
    assert!(found.is_sorted_by(|more, less| more >= less), "{found:?}");
}
