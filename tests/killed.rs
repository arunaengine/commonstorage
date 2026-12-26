// SPDX-License-Identifier: MIT OR Apache-2.0
//! Kills a process that writes as fast as it can, again and again, and compares what is left with
//! what it had confirmed. The process is this test program, started for one ignored test.

#![recursion_limit = "256"]
#![cfg(any(feature = "fjall", feature = "sqlite"))]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::sync_channel;
use std::time::{Duration, Instant};

use commonstorage::{
    ByteView, Database, DatabaseKind, Durability, Keyspace, KeyspaceOptions, OpenOptions, Readable,
    WriteTransaction,
};

/// Tells the child which database it writes to and how durable its commits are.
const TASK: &str = "COMMONSTORAGE_KILLED_TASK";
const TABLES: usize = 9;
const ROWS: u64 = 20;
/// Documents after which the row of one in the queue is removed again.
const QUEUED: u64 = 50;
const MEMBERS: usize = 40;
const ROUNDS: usize = 14;
/// Commits that the child confirms before it is killed. It dies while it opens after none.
const CONFIRMED: [usize; 7] = [9, 0, 25, 2, 50, 0, 3];
/// About as long as a database takes to open.
const OPENING: Duration = Duration::from_millis(20);
/// Documents that are read in full after each round, and all of them after the last one.
const CHECKED: u64 = 400;

struct Store {
    database: Database,
    tables: Vec<Keyspace>,
    /// The number of a document by its place in the order of commits.
    order: Keyspace,
    queue: Keyspace,
    counters: Keyspace,
}

impl Store {
    /// Opens it with limits so small that flushes, merges and copies of the log never end.
    fn open(kind: DatabaseKind, folder: &Path) -> Self {
        let options = OpenOptions::new().journal_bytes(2 << 20);
        let database = Database::open(kind, folder, options).unwrap();
        let open = |name: String| {
            let options = KeyspaceOptions::default().buffer_bytes(256 << 10);
            database.keyspace(&name, options).unwrap()
        };
        Self {
            tables: (0..TABLES)
                .map(|table| open(format!("rows {table}")))
                .collect(),
            order: open("order".to_owned()),
            queue: open("queue".to_owned()),
            counters: open("counters".to_owned()),
            database,
        }
    }

    fn count(&self, view: &impl Readable) -> u64 {
        let stored = view.get(&self.counters, "count").unwrap();
        stored.map_or(0, |stored| number(&stored))
    }

    fn document(&self, document: u64) -> WriteTransaction {
        let mut transaction = self.database.transaction().unwrap();
        assert!(
            !transaction
                .contains_key(&self.tables[0], key(document, 0))
                .unwrap()
        );
        for row in 0..ROWS {
            let table = &self.tables[row as usize % TABLES];
            transaction.insert(table, key(document, row), value(document, row));
        }
        transaction
    }

    /// Gives a document its place in the order of commits.
    fn place(&self, view: &WriteTransaction, member: &mut WriteTransaction, document: u64) {
        let place = self.count(view) + 1;
        member.insert(&self.counters, "count", place.to_be_bytes());
        member.insert(&self.order, place.to_be_bytes(), document.to_be_bytes());
        member.insert(&self.queue, place.to_be_bytes(), "waits");
        if let Some(old) = place.checked_sub(QUEUED) {
            member.remove(&self.queue, old.to_be_bytes());
        }
    }

    /// Checks that the database holds the first commits as a whole and nothing else, and returns
    /// the number of their documents.
    fn check(&self, all: bool) -> u64 {
        let state = self.database.snapshot();
        let count = self.count(&state);
        let order: Vec<_> = pairs(state.iter(&self.order)).collect();
        let places = order.iter().map(|(place, _)| number(place));
        assert!(
            places.eq(1..=count),
            "the first {count} documents have a place"
        );
        let queue = pairs(state.iter(&self.queue)).map(|(place, _)| number(&place));
        assert!(
            queue.eq(count.saturating_sub(QUEUED) + 1..=count),
            "after {count}"
        );
        let documents: Vec<_> = order.iter().map(|(_, document)| number(document)).collect();
        let first = if all {
            0
        } else {
            count.saturating_sub(CHECKED)
        };
        let last = &documents[first as usize..];
        for (table, rows) in self.tables.iter().enumerate() {
            let mut expected = BTreeMap::new();
            for document in last {
                for row in (0..ROWS).filter(|row| *row as usize % TABLES == table) {
                    expected.insert(key(*document, row), value(*document, row));
                }
            }
            if all {
                let stored = pairs(state.iter(rows)).map(|(key, value)| (key.to_vec(), value));
                let expected = expected
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()));
                assert!(stored.eq(expected.map(|(key, value)| (key, value.into()))));
                continue;
            }
            let keys: Vec<_> = expected.keys().collect();
            let stored = state.get_many(rows, &keys).unwrap();
            for ((key, value), stored) in expected.iter().zip(stored) {
                assert_eq!(stored.as_deref(), Some(&value[..]), "{key:?} after {count}");
            }
            let rows = state.iter(rows).count() as u64;
            let each = (0..ROWS).filter(|row| *row as usize % TABLES == table);
            assert_eq!(
                rows,
                count * each.count() as u64,
                "table {table} after {count}"
            );
        }
        count
    }
}

fn number(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().expect("eight bytes"))
}

fn pairs(rows: commonstorage::Rows) -> impl Iterator<Item = (ByteView, ByteView)> {
    rows.map(|row| row.into_inner().expect("a readable row"))
}

/// Keys of one document are spread, and some tables have them in their order.
fn key(document: u64, row: u64) -> Vec<u8> {
    let spread = document.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let first = if row.is_multiple_of(4) {
        document
    } else {
        spread
    };
    let end = vec![b'k'; row as usize * 3];
    [
        &first.to_be_bytes()[..],
        &document.to_be_bytes(),
        &[row as u8],
        &end,
    ]
    .concat()
}

fn value(document: u64, row: u64) -> Vec<u8> {
    let length = 40 + (document * 31 + row * 97) as usize % 700;
    let bytes = (document ^ (row << 50))
        .wrapping_mul(0xBF58_476D_1CE4_E5B9)
        .to_le_bytes();
    bytes.into_iter().cycle().take(length).collect()
}

/// The child: joins the documents of three threads and confirms each commit.
#[test]
#[ignore = "only runs as the process that is killed"]
fn writes_until_killed() {
    let Ok(task) = std::env::var(TASK) else {
        return;
    };
    let mut parts = task.splitn(3, ' ');
    let kind = parts.next().unwrap().parse().unwrap();
    let durability = match parts.next().unwrap() {
        "sync" => Durability::SyncData,
        _ => Durability::Buffer,
    };
    confirm(0);
    let store = Store::open(kind, parts.next().unwrap().as_ref());
    let mut placed = store.count(&store.database.snapshot());
    // A document that was filled but not committed leaves its number unused.
    let next = AtomicU64::new(placed * 2);
    std::thread::scope(|scope| {
        let (filled, waiting) = sync_channel(MEMBERS * 2);
        for _ in 0..3 {
            let (filled, store, next) = (filled.clone(), &store, &next);
            scope.spawn(move || {
                loop {
                    let document = next.fetch_add(1, Ordering::Relaxed);
                    filled.send((document, store.document(document))).unwrap();
                }
            });
        }
        loop {
            let mut group = vec![waiting.recv().unwrap()];
            group.extend(waiting.try_iter().take(MEMBERS - 1));
            let (documents, members): (Vec<_>, Vec<_>) = group.into_iter().unzip();
            let answers =
                store
                    .database
                    .commit_joined(members, durability, |place, view, member| {
                        store.place(view, member, documents[place]);
                        Ok(())
                    });
            assert!(answers.iter().all(Result::is_ok), "{answers:?}");
            placed += documents.len() as u64;
            confirm(placed);
        }
    });
}

fn confirm(placed: u64) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "confirmed {placed}")
        .and_then(|()| out.flush())
        .unwrap();
}

/// Ends the process also when the test fails.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts the child, kills it in the middle of the commit after some others, and returns what it
/// had confirmed. `part` says after how many tenths of the time that the last one took.
fn kill_writer(
    (kind, durability): (DatabaseKind, &str),
    folder: &Path,
    commits: usize,
    part: u32,
) -> u64 {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "writes_until_killed", "--ignored", "--nocapture"])
        .env(TASK, format!("{kind} {durability} {}", folder.display()))
        .stdout(Stdio::piped());
    let mut running = Running(command.spawn().unwrap());
    let lines = BufReader::new(running.0.stdout.take().unwrap()).lines();
    let confirmed = lines.map_while(Result::ok).filter_map(|line| {
        let (_, placed) = line.rsplit_once("confirmed ")?;
        placed.parse::<u64>().ok()
    });
    let mut confirmed = confirmed;
    // The first line comes before the database is opened.
    let mut last = confirmed.next().expect("a line");
    let mut took = OPENING;
    for _ in 0..commits {
        let begun = Instant::now();
        last = confirmed.next().expect("a commit");
        took = begun.elapsed();
    }
    std::thread::sleep(took * part / 10);
    running.0.kill().unwrap();
    // What it wrote before it died is still in the pipe.
    last = confirmed.last().unwrap_or(last).max(last);
    let status = running.0.wait().unwrap();
    assert!(!status.success(), "the child ended by itself");
    last
}

fn kill_often(kind: DatabaseKind, durability: &str) {
    let place = tempfile::tempdir().unwrap();
    let folder = place.path().join("database");
    let mut before = 0;
    for round in 0..ROUNDS {
        let commits = CONFIRMED[round % CONFIRMED.len()];
        let part = round as u32 * 3 % 10;
        let confirmed = kill_writer((kind, durability), &folder, commits, part);
        let store = Store::open(kind, &folder);
        let found = store.check(round + 1 == ROUNDS);
        assert!(
            found >= confirmed,
            "{found} of {confirmed} in round {round}"
        );
        assert!(found >= before, "{found} after {before} in round {round}");
        before = found;
    }
    // Each confirmed commit has one document at least, however slow the disk is.
    let least: usize = CONFIRMED.iter().cycle().take(ROUNDS).sum();
    assert!(
        before >= least as u64,
        "only {before} documents were written"
    );
}

#[cfg(feature = "fjall")]
#[test]
fn fjall_buffer_kept() {
    kill_often(DatabaseKind::Fjall, "buffer");
}

#[cfg(feature = "fjall")]
#[test]
fn fjall_sync_kept() {
    kill_often(DatabaseKind::Fjall, "sync");
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_buffer_kept() {
    kill_often(DatabaseKind::Sqlite, "buffer");
}

#[cfg(feature = "sqlite")]
#[test]
fn sqlite_sync_kept() {
    kill_often(DatabaseKind::Sqlite, "sync");
}
