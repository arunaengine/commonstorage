// SPDX-License-Identifier: MIT OR Apache-2.0
//! Measures reads of rows with keys of 20 to 90 bytes and values of 50 bytes to 20 KiB in some
//! keyspaces, quiet and beside commits. Words on the command line choose cases, such as `sqlite`,
//! `beside` or `single,many`. `ROUNDS` sets the rounds, `PAUSE_US` the pause between two commits,
//! and `COMPACT=0` leaves the rows where the first commits have put them. `HOT` limits the reads to
//! so many rows of each keyspace, and `KEYSPACES` says how many share the rows. With `TURNS=1` each round waits for a line on the input and
//! prints its result, so that two versions can take turns.

#![recursion_limit = "256"]

use std::collections::VecDeque;
use std::hint::black_box;
use std::ops::Bound;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Barrier, LazyLock};
use std::time::{Duration, Instant};

use commonstorage::{
    Database, DatabaseKind, Keyspace, KeyspaceOptions, OpenOptions, Readable, WriteTransaction,
};

/// Rows of all keyspaces, four of which share the first 16 bytes of their key.
const ALL_ROWS: u64 = 96_000;
const GROUP: u64 = 4;
/// Rows of one commit beside the reads, spread over all keyspaces.
const COMMIT_ROWS: u64 = 20;
/// Removed rows in front of the only one of a queue.
const REMOVED: u32 = 10_000;
const WINDOW: Duration = Duration::from_millis(80);

static TABLES: LazyLock<u64> = LazyLock::new(|| setting("KEYSPACES", 8));
/// Rows of each keyspace.
static ROWS: LazyLock<u64> = LazyLock::new(|| ALL_ROWS / *TABLES);

/// What one thread does over and over with a number of its own. It returns what it has read.
type Work<'a> = Box<dyn FnMut(u64) -> usize + Send + 'a>;
type Case = (&'static str, u64, fn(&Store) -> Work<'_>);

/// Each case with how many keys or rows one step reads.
const CASES: [Case; 11] = [
    ("latest", 1, |store| {
        Box::new(|step| found(store.table(step).get(picked(step)).unwrap()))
    }),
    ("single", 1, |store| {
        Box::new(|step| {
            let snapshot = store.database.snapshot();
            found(snapshot.get(store.table(step), picked(step)).unwrap())
        })
    }),
    ("missing", 1, |store| {
        Box::new(|step| {
            let mut key = picked(step);
            key.push(0);
            let snapshot = store.database.snapshot();
            usize::from(snapshot.get(store.table(step), key).unwrap().is_none())
        })
    }),
    ("many 16", 16, |store| store.many(16)),
    ("many 256", 256, |store| store.many(256)),
    ("within", 16, |store| {
        Box::new(|step| {
            let transaction = store.database.transaction().unwrap();
            let values = transaction.get_many(store.table(step), &keys(step, 16));
            values.unwrap().into_iter().map(found).sum()
        })
    }),
    ("page 1", 1, |store| store.page(1)),
    ("page 10", 10, |store| store.page(10)),
    ("page 200", 200, |store| store.page(200)),
    ("queue", 1, |store| {
        Box::new(|_| {
            let mut rows = store.database.snapshot().iter(&store.queue);
            rows.next().unwrap().key().unwrap().len()
        })
    }),
    ("open 512", 1, |store| {
        let mut open: VecDeque<WriteTransaction> = VecDeque::new();
        Box::new(move |step| {
            open.push_back(store.database.transaction().unwrap());
            if open.len() > 512 {
                open.pop_front();
            }
            let oldest = open.front().unwrap();
            found(oldest.get(store.table(step), picked(step)).unwrap())
        })
    }),
];

fn main() {
    let words: Vec<String> = (std::env::args().skip(1))
        .filter(|word| !word.starts_with('-'))
        .collect();
    let rounds = setting("ROUNDS", 5);
    let turns = setting("TURNS", 0) == 1;
    println!(
        "{:<32} {:>10} {:>7} {:>10} {:>10}",
        "ns per row", "median", "spread", "processor", "commits/s"
    );
    for kind in DatabaseKind::DURABLE {
        let folder = tempfile::tempdir().expect("a temporary folder");
        let mut store = None;
        for (name, rows, prepare) in CASES {
            for beside in [false, true] {
                for threads in [1, 8] {
                    let beside_name = if beside { "beside" } else { "quiet" };
                    let title = format!("{kind} {name} {beside_name} x{threads}");
                    let named = |word: &String| word.split(',').any(|part| title.contains(part));
                    if !words.iter().all(named) {
                        continue;
                    }
                    let store = store.get_or_insert_with(|| Store::open(*kind, folder.path()));
                    let (mut times, mut busy) = (Vec::new(), Vec::new());
                    let mut commits = 0;
                    for _ in 0..rounds {
                        if turns {
                            std::io::stdin().read_line(&mut String::new()).unwrap();
                        }
                        let round = measure(store, threads, beside, prepare);
                        times.push(round.time / rows as f64);
                        busy.push(round.busy / rows as f64);
                        commits += round.commits;
                        if turns {
                            let (time, busy) = (times[times.len() - 1], busy[busy.len() - 1]);
                            println!("{title:<32} {time:.0} {busy:.0}");
                        }
                    }
                    if turns {
                        continue;
                    }
                    times.sort_unstable_by(f64::total_cmp);
                    busy.sort_unstable_by(f64::total_cmp);
                    let median = times[times.len() / 2];
                    let spread = times[times.len() * 3 / 4] - times[times.len() / 4];
                    let rate = commits as f64 / (WINDOW * rounds as u32).as_secs_f64();
                    println!(
                        "{title:<32} {median:>10.0} {:>6.0}% {:>10.0} {rate:>10.0}",
                        spread / median * 100.0,
                        busy[busy.len() / 2]
                    );
                }
            }
        }
    }
}

fn setting(name: &str, other: u64) -> u64 {
    let text = std::env::var(name).ok();
    text.and_then(|text| text.parse().ok()).unwrap_or(other)
}

/// Nanoseconds that a thread needs for one step, and those of them on a processor.
struct Round {
    time: f64,
    busy: f64,
    /// Commits beside the reads.
    commits: u64,
}

/// Lets `threads` work for one window.
fn measure(store: &Store, threads: usize, beside: bool, prepare: fn(&Store) -> Work<'_>) -> Round {
    static STEP: AtomicU64 = AtomicU64::new(0);
    let done = AtomicBool::new(false);
    let (finished, busy) = (AtomicU64::new(0), AtomicU64::new(0));
    let start = Barrier::new(threads + 1);
    let pause = Duration::from_micros(setting("PAUSE_US", 500));
    let (time, commits) = std::thread::scope(|scope| {
        for _ in 0..threads {
            let mut work = prepare(store);
            let (done, finished, busy, start) = (&done, &finished, &busy, &start);
            scope.spawn(move || {
                start.wait();
                let (before, mut count) = (busy_time(), 0);
                while !done.load(Ordering::Relaxed) {
                    assert!(black_box(work(STEP.fetch_add(1, Ordering::Relaxed))) > 0);
                    count += 1;
                }
                finished.fetch_add(count, Ordering::Relaxed);
                busy.fetch_add(busy_time() - before, Ordering::Relaxed);
            });
        }
        let writer = beside.then(|| {
            let done = &done;
            scope.spawn(move || {
                let mut count = 0;
                let started = Instant::now();
                while !done.load(Ordering::Relaxed) {
                    store.commit(STEP.fetch_add(1, Ordering::Relaxed));
                    count += 1;
                    while started.elapsed() < pause * count && !done.load(Ordering::Relaxed) {
                        std::thread::sleep(pause / 10);
                    }
                }
                u64::from(count)
            })
        });
        start.wait();
        let started = Instant::now();
        std::thread::sleep(WINDOW);
        done.store(true, Ordering::Relaxed);
        let elapsed = started.elapsed().as_nanos() as f64;
        let commits = writer.map_or(0, |writer| writer.join().unwrap());
        (elapsed * threads as f64, commits)
    });
    let steps = finished.into_inner() as f64;
    Round {
        time: time / steps,
        busy: busy.into_inner() as f64 / steps,
        commits,
    }
}

/// Nanoseconds that this thread has been on a processor, or zero where the system does not tell.
fn busy_time() -> u64 {
    let times = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
    let first = times.split_whitespace().next();
    first.and_then(|time| time.parse().ok()).unwrap_or(0)
}

struct Store {
    database: Database,
    tables: Vec<Keyspace>,
    queue: Keyspace,
}

impl Store {
    fn open(kind: DatabaseKind, folder: &Path) -> Self {
        let database = Database::open(kind, folder, OpenOptions::new()).unwrap();
        let open = |name: &str| database.keyspace(name, KeyspaceOptions::default()).unwrap();
        let tables: Vec<_> = (0..*TABLES)
            .map(|table| open(&format!("rows {table}")))
            .collect();
        let queue = open("queue");
        for start in (0..*ROWS).step_by(1_000) {
            for table in &tables {
                let mut batch = database.batch();
                for row in start..(start + 1_000).min(*ROWS) {
                    batch.insert(table, key(row), value(row));
                }
                batch.commit().unwrap();
            }
        }
        for table in &tables {
            if setting("COMPACT", 1) == 1 {
                table.compact().unwrap();
            }
        }
        // It is emptied from its front, as those are that wait for work.
        let mut batch = database.batch();
        for row in 0..=REMOVED {
            batch.insert(&queue, row.to_be_bytes(), value(u64::from(row)));
        }
        batch.commit().unwrap();
        for start in (0..REMOVED).step_by(100) {
            let mut batch = database.batch();
            for row in start..start + 100 {
                batch.remove(&queue, row.to_be_bytes());
            }
            batch.commit().unwrap();
        }
        Self {
            database,
            tables,
            queue,
        }
    }

    fn table(&self, step: u64) -> &Keyspace {
        &self.tables[(step % *TABLES) as usize]
    }

    fn many(&self, count: u64) -> Work<'_> {
        Box::new(move |step| {
            let snapshot = self.database.snapshot();
            let values = snapshot.get_many(self.table(step), &keys(step, count));
            values.unwrap().into_iter().map(found).sum()
        })
    }

    /// The first rows from a key on, and whether there is another, without an upper bound.
    fn page(&self, count: usize) -> Work<'_> {
        Box::new(move |step| {
            let snapshot = self.database.snapshot();
            let start = Bound::Included(picked(step));
            let mut rows = snapshot.range(self.table(step), (start, Bound::Unbounded));
            let page = rows.by_ref().take(count);
            let bytes: usize = page.map(|row| row.into_inner().unwrap().1.len()).sum();
            bytes + usize::from(rows.next().is_some()) + 1
        })
    }

    fn commit(&self, step: u64) {
        let mut batch = self.database.batch();
        for number in 0..COMMIT_ROWS {
            let row = scattered(step * COMMIT_ROWS + number);
            batch.insert(self.table(number), key(row), value(row));
        }
        batch.commit().unwrap();
    }
}

fn found(value: Option<commonstorage::ByteView>) -> usize {
    value.expect("a stored row").len()
}

/// The keys of rows that `step` picks without a random source.
fn picked(step: u64) -> Vec<u8> {
    key(scattered(step))
}

fn keys(step: u64, count: u64) -> Vec<Vec<u8>> {
    let first = step.wrapping_mul(count);
    (first..first + count).map(picked).collect()
}

fn scattered(step: u64) -> u64 {
    static HOT: LazyLock<u64> = LazyLock::new(|| setting("HOT", *ROWS));
    mixed(step) % *HOT
}

fn mixed(number: u64) -> u64 {
    let mut mixed = number.wrapping_add(1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    mixed ^ (mixed >> 27)
}

fn key(row: u64) -> Vec<u8> {
    let id = mixed(row / GROUP);
    let mut key = Vec::with_capacity(90);
    key.extend_from_slice(&id.to_be_bytes());
    key.extend_from_slice(&mixed(id).to_be_bytes());
    key.extend_from_slice(&((row % GROUP) as u32).to_be_bytes());
    key.resize(20 + (id % 71) as usize, b'k');
    key
}

/// Half of the values have up to 200 bytes, and one of a hundred has 20 KiB.
fn value(row: u64) -> Vec<u8> {
    let (part, length) = (mixed(row) % 100, mixed(!row));
    let length = match part {
        0..50 => 50 + length % 150,
        50..85 => 200 + length % 800,
        85..99 => 1_000 + length % 3_096,
        _ => 20 << 10,
    };
    let mut value = Vec::with_capacity(length as usize + 8);
    let mut state = row;
    while value.len() < length as usize {
        state = mixed(state);
        value.extend_from_slice(&state.to_le_bytes());
    }
    value.truncate(length as usize);
    value
}
