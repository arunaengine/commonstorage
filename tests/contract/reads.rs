// SPDX-License-Identifier: MIT OR Apache-2.0
//! Many keys in one call, many open states at once, and reads that begin after a commit.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::ops::RangeBounds;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use commonstorage::{Database, Durability, Keyspace, KeyspaceOptions, Readable, Snapshot};

use crate::support::{Numbers, Place, rows};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

const KEYS: u64 = 60;

/// Tells the other threads to end, also when a check fails and unwinds.
struct Ends<'a>(&'a AtomicBool);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn key(number: u64) -> Vec<u8> {
    format!("{number:02}").into_bytes()
}

/// Mostly short values, and some that a database may read only when they are asked for.
fn value(numbers: &mut Numbers) -> Vec<u8> {
    let length = [3, 40, 300, 5_000][numbers.below(4) as usize];
    vec![numbers.below(256) as u8; length]
}

/// Keys in any order, some of them twice, missing or longer than any key can be.
fn some_keys(numbers: &mut Numbers) -> Vec<Vec<u8>> {
    let count = numbers.below(40);
    (0..count)
        .map(|_| match numbers.below(20) {
            0 => vec![b'0'; 65_536],
            _ => key(numbers.below(KEYS + 5)),
        })
        .collect()
}

/// Many keys in one call are read like each alone, while other threads commit.
pub fn many_match_single(place: &Place) {
    let database = place.open();
    let table = rows(&database, "rows");
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        for seed in 0..2 {
            let (database, table, done) = (&database, &table, &done);
            scope.spawn(move || {
                let mut numbers = Numbers::new(seed);
                while !done.load(Ordering::Acquire) {
                    let mut batch = database.batch();
                    for _ in 0..numbers.below(8) {
                        match numbers.below(3) {
                            0 => batch.remove(table, key(numbers.below(KEYS))),
                            _ => batch.insert(table, key(numbers.below(KEYS)), value(&mut numbers)),
                        }
                    }
                    let pair = numbers.below(1_000).to_string();
                    batch.insert(table, "left", pair.clone());
                    batch.insert(table, "right", pair);
                    batch.commit().unwrap();
                }
            });
        }
        let _ends = Ends(&done);
        let mut numbers = Numbers::new(5);
        for round in 0..400 {
            let keys = some_keys(&mut numbers);
            let snapshot = database.snapshot();
            let many = snapshot.get_many(&table, &keys).unwrap();
            let single = keys.iter().map(|key| snapshot.get(&table, key).unwrap());
            assert!(many.into_iter().eq(single), "round {round}");
            let mut transaction = database.transaction().unwrap();
            for _ in 0..numbers.below(20) {
                match numbers.below(2) {
                    0 => transaction.remove(&table, key(numbers.below(KEYS))),
                    _ => transaction.insert(&table, key(numbers.below(KEYS)), value(&mut numbers)),
                }
            }
            let many = transaction.get_many(&table, &keys).unwrap();
            let single = keys.iter().map(|key| transaction.get(&table, key).unwrap());
            assert!(many.into_iter().eq(single), "own writes of round {round}");
            let pair = table.get_many(&["right", "left"]).unwrap();
            assert_eq!(pair[0], pair[1], "rows of two states");
        }
    });
}

/// A read that begins after a commit has finished shows it, whatever way it takes.
pub fn finished_commits_seen(place: &Place) {
    const WRITERS: usize = 3;
    let database = place.open();
    let (table, filling) = (rows(&database, "rows"), rows(&database, "filling"));
    let finished: [AtomicU64; WRITERS] = Default::default();
    let done = AtomicBool::new(false);
    let seen = |numbers: &mut Numbers| {
        let writer = numbers.below(WRITERS as u64);
        let least = finished[writer as usize].load(Ordering::Acquire);
        let name = key(writer);
        let found = match numbers.below(6) {
            0 => table.get(&name).unwrap(),
            1 => database.snapshot().get(&table, &name).unwrap(),
            2 => table.get_many(&[key(writer + 50), name]).unwrap().remove(1),
            3 => (database.transaction().unwrap()).get(&table, name).unwrap(),
            4 => (table.prefix(name).next()).map(|row| row.value().unwrap()),
            _ => (database.snapshot().range(&table, name..).next()).map(|row| row.value().unwrap()),
        };
        let found = found.map_or(0, |found| {
            u64::from_be_bytes(found[..8].try_into().unwrap())
        });
        assert!(
            found >= least,
            "{found} was read after {least} was finished"
        );
    };
    std::thread::scope(|scope| {
        for seed in 0..5 {
            let (seen, done) = (&seen, &done);
            scope.spawn(move || {
                let mut numbers = Numbers::new(seed);
                while !done.load(Ordering::Acquire) {
                    seen(&mut numbers);
                }
            });
        }
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let (database, table, filling, finished) = (&database, &table, &filling, &finished);
                scope.spawn(move || {
                    for number in 1..=400_u64 {
                        let durability = match number % 50 {
                            0 => Durability::SyncData,
                            _ => Durability::Buffer,
                        };
                        let mut batch = database.batch().durability(durability);
                        batch.insert(table, key(writer as u64), number.to_be_bytes());
                        if number % 20 == 0 {
                            // A commit of this size takes another way in some databases.
                            batch.insert(filling, key(writer as u64), vec![7; 1_500_000]);
                        }
                        batch.commit().unwrap();
                        finished[writer].store(number, Ordering::Release);
                        if number % 60 == 0 {
                            database.trim_journal().unwrap();
                        }
                    }
                })
            })
            .collect();
        let _ends = Ends(&done);
        for writer in writers {
            writer.join().unwrap();
        }
    });
}

/// An open state with the rows that it has to show.
struct Shown {
    snapshot: Snapshot,
    tables: Vec<Keyspace>,
    models: Vec<Model>,
}

impl Shown {
    fn check(&self, numbers: &mut Numbers) {
        let Self { snapshot, .. } = self;
        let table = numbers.below(self.tables.len() as u64) as usize;
        let none = Model::new();
        // A keyspace that is newer than the state is empty there.
        let model = self.models.get(table).unwrap_or(&none);
        let table = &self.tables[table];
        let keys = some_keys(numbers);
        let many = snapshot.get_many(table, &keys).unwrap();
        for (key, found) in keys.iter().zip(many) {
            let expected = model.get(key);
            assert_eq!(found.as_deref(), expected.map(Vec::as_slice));
            let size = expected.map(|value| value.len() as u32);
            assert_eq!(snapshot.size_of(table, key).unwrap(), size);
            assert_eq!(snapshot.contains_key(table, key).unwrap(), size.is_some());
        }
        let mut bound = || match (numbers.below(3), key(numbers.below(KEYS))) {
            (0, _) => Unbounded,
            (1, key) => Included(key),
            (_, key) => Excluded(key),
        };
        let bounds = (bound(), bound());
        let mut range = snapshot.range(table, bounds.clone());
        let within = model.iter().filter(|(key, _)| bounds.contains(*key));
        let mut expected: VecDeque<_> = within.collect();
        loop {
            let (found, wanted) = match numbers.below(3) {
                0 => (range.next_back(), expected.pop_back()),
                _ => (range.next(), expected.pop_front()),
            };
            let found = found.map(|row| row.into_inner().unwrap());
            let found = found.as_ref().map(|(key, value)| (&**key, &**value));
            let wanted = wanted.map(|(key, value)| (key.as_slice(), value.as_slice()));
            assert!(found == wanted, "{:?}", found.map(|(key, _)| key));
            if wanted.is_none() {
                return;
            }
        }
    }
}

/// Many states are open at once, and each shows its own rows, whatever is written, cleared,
/// created or tidied up after it.
pub fn open_states_stay(place: &Place) {
    let database = place.open();
    let mut numbers = Numbers::new(3);
    let mut tables = vec![rows(&database, "table 0")];
    let mut models = vec![Model::new()];
    let mut open: Vec<Shown> = Vec::new();
    for round in 0..600_u64 {
        let mut batch = database.batch();
        for _ in 0..numbers.below(12) {
            let table = numbers.below(tables.len() as u64) as usize;
            let picked = key(numbers.below(KEYS));
            if numbers.below(2) == 0 {
                batch.remove(&tables[table], picked.clone());
                models[table].remove(&picked);
            } else {
                let value = value(&mut numbers);
                batch.insert(&tables[table], picked.clone(), value.clone());
                models[table].insert(picked, value);
            }
        }
        batch.commit().unwrap();
        let table = numbers.below(tables.len() as u64) as usize;
        match numbers.below(60) {
            0 => {
                tables[table].clear().unwrap();
                models[table].clear();
            }
            1 => database.trim_journal().unwrap(),
            2 => tables[table].compact().unwrap(),
            3 => {
                tables.push(rows(&database, &format!("table {round}")));
                models.push(Model::new());
            }
            _ => {}
        }
        if open.len() == 25 {
            let ended = open.swap_remove(numbers.below(25) as usize);
            ended.check(&mut numbers);
        }
        open.push(Shown {
            snapshot: database.snapshot(),
            tables: Vec::new(),
            models: models.clone(),
        });
        for _ in 0..3 {
            let picked = numbers.below(open.len() as u64) as usize;
            open[picked].tables.clone_from(&tables);
            open[picked].check(&mut numbers);
        }
        open.iter_mut()
            .for_each(|state| state.tables.clone_from(&tables));
    }
}

/// Hundreds of transactions are open at once, each since another commit. All read their own
/// state, and exactly those conflict that have read what was changed since.
pub fn hundreds_stay_open(place: &Place) {
    const OPEN: u64 = 400;
    let database: Database = place.open();
    let table = rows(&database, "rows");
    let own = (database.keyspace("own", KeyspaceOptions::default())).unwrap();
    let mut numbers = Numbers::new(17);
    // The value of each key and the commit that wrote it.
    let mut state: Vec<Option<(u64, u64)>> = vec![None; 300];
    let mut open = Vec::new();
    for commit in 1..=OPEN {
        let picked = numbers.below(300);
        table.insert(key(picked), commit.to_be_bytes()).unwrap();
        state[picked as usize] = Some((commit, commit));
        open.push((commit, database.transaction().unwrap(), state.clone()));
    }
    let reads: Vec<Vec<u64>> = (open.iter())
        .map(|(_, transaction, seen)| {
            let picked: Vec<_> = (0..3).map(|_| numbers.below(300)).collect();
            let keys: Vec<_> = picked.iter().map(|number| key(*number)).collect();
            let many = transaction.get_many(&table, &keys).unwrap();
            for (number, found) in picked.iter().zip(many) {
                let expected = seen[*number as usize].map(|(value, _)| value.to_be_bytes());
                assert_eq!(found.as_deref(), expected.as_ref().map(|value| &value[..]));
            }
            picked
        })
        .collect();
    let mut conflicts = 0;
    let mut last = OPEN;
    for ((begun, mut transaction, _), picked) in open.into_iter().zip(reads) {
        last += 1;
        let changed = |number: &u64| matches!(state[*number as usize], Some((_, at)) if at > begun);
        let lost = picked.iter().any(changed);
        transaction.insert(&own, begun.to_be_bytes(), "row");
        transaction.insert(&table, key(picked[0]), last.to_be_bytes());
        match transaction.commit() {
            Ok(()) => {
                assert!(!lost, "a conflict was missed");
                state[picked[0] as usize] = Some((last, last));
            }
            Err(error) => {
                assert!(error.is_conflict() && lost, "{error}");
                conflicts += 1;
            }
        }
        let written = own.contains_key(begun.to_be_bytes()).unwrap();
        assert_eq!(written, !lost);
    }
    assert!((50..350).contains(&conflicts), "{conflicts} conflicts");
}
