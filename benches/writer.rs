// SPDX-License-Identifier: MIT OR Apache-2.0
//! Measures the one writer of a node: other threads fill transactions with whole documents, and it
//! joins what waits. `KINDS`, `ROWS` and `MEMBERS` take lists such as `fjall,sqlite`, `20,97` and
//! `1,16,128,512`. `SYNC=1` brings every commit to the disk, `FOLDER` is where the databases go,
//! `SECONDS` is how long each case runs, and `FILLERS` how many threads fill transactions.
//! `RATE` sets documents per second instead of as many as possible, and then prints one line for
//! every ten seconds. After `LIVE` documents the oldest are written anew, so that space settles.
//! `CACHE` and `JOURNAL` set these limits in megabytes, `WORKERS` the threads of Fjall, and
//! `SMALL_ROWS=1` gives that hint. With `PLACE` a database stays there, and the next run goes on.

#![recursion_limit = "256"]

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::time::{Duration, Instant};

use commonstorage::{
    Database, DatabaseKind, Durability, Keyspace, KeyspaceOptions, OpenOptions, Readable,
    WriteTransaction,
};

/// Lengths of the values of the first rows of a document. Further rows have short ones.
const LENGTHS: [usize; 19] = [
    50, 80, 60, 120, 90, 300, 70, 150, 64, 100, 110, 55, 200, 75, 900, 60, 130, 85, 2000,
];
/// Documents after which the rows of a queue are removed again.
const QUEUED: u64 = 2_000;

fn main() {
    let list = |name: &str, other: &str| -> Vec<String> {
        let text = std::env::var(name).unwrap_or_else(|_| other.to_owned());
        text.split(',').map(str::to_owned).collect()
    };
    let numbers = |name: &str, other: &str| -> Vec<u64> {
        let parse = |text: &String| text.parse().expect("a number");
        list(name, other).iter().map(parse).collect()
    };
    let number = |name: &str, other: &str| numbers(name, other)[0];
    let kinds: Vec<DatabaseKind> = (list("KINDS", "fjall,sqlite").iter())
        .map(|kind| kind.parse().expect("a kind of database"))
        .collect();
    let folder = std::env::var("FOLDER").map_or_else(|_| std::env::temp_dir(), Into::into);
    println!(
        "{:<7} {:>4} {:>7} {:>10} {:>8} {:>8} {:>8} {:>8} {:>9} {:>9} {:>9}",
        "",
        "rows",
        "members",
        "docs/s",
        "us/doc",
        "us/row",
        "cpu/doc",
        "MB/s",
        "mean ms",
        "99% ms",
        "most ms"
    );
    for kind in kinds {
        for rows in numbers("ROWS", "20,97") {
            for members in numbers("MEMBERS", "1,16,128,512") {
                let case = Case {
                    rows,
                    members,
                    keyspaces: number("KEYSPACES", "30"),
                    reads: number("READS", "20"),
                    fillers: number("FILLERS", "8"),
                    live: number("LIVE", "1000000000"),
                    rate: number("RATE", "0"),
                    time: Duration::from_secs(number("SECONDS", "5")),
                    durability: match number("SYNC", "0") {
                        0 => Durability::Buffer,
                        _ => Durability::SyncData,
                    },
                };
                if let Some(place) = std::env::var_os("PLACE") {
                    case.run(kind, Path::new(&place));
                    continue;
                }
                let place = tempfile::tempdir_in(&folder).expect("a temporary folder");
                case.run(kind, place.path());
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Case {
    rows: u64,
    members: u64,
    keyspaces: u64,
    reads: u64,
    fillers: u64,
    live: u64,
    rate: u64,
    time: Duration,
    durability: Durability,
}

struct Store {
    database: Database,
    tables: Vec<Keyspace>,
    counters: Keyspace,
}

impl Case {
    fn run(self, kind: DatabaseKind, folder: &Path) {
        let opened = Instant::now();
        let store = Store::open(kind, folder, self.keyspaces);
        let first = store.count(&store.database.snapshot());
        if first > 0 {
            println!("{first} documents, opened in {:.1?}", opened.elapsed());
        }
        let (next, done) = (AtomicU64::new(first), AtomicBool::new(false));
        std::thread::scope(|scope| {
            let (filled, waiting) = sync_channel(2 * self.members.max(64) as usize);
            for _ in 0..self.fillers {
                let filled = filled.clone();
                scope.spawn(|| self.fill(&store, first, &next, &done, filled));
            }
            drop(filled);
            let written = self.write(kind, &store, &waiting);
            let stored = store.count(&store.database.snapshot());
            assert_eq!(stored, first + written);
            done.store(true, Ordering::Relaxed);
            while waiting.recv().is_ok() {}
        });
    }

    fn fill(
        &self,
        store: &Store,
        first: u64,
        next: &AtomicU64,
        done: &AtomicBool,
        filled: SyncSender<(WriteTransaction, Instant)>,
    ) {
        let started = Instant::now();
        while !done.load(Ordering::Relaxed) {
            let number = next.fetch_add(1, Ordering::Relaxed);
            if self.rate > 0 {
                let due = Duration::from_secs_f64((number - first) as f64 / self.rate as f64);
                std::thread::sleep(due.saturating_sub(started.elapsed()));
            }
            let document = store.document(number, self);
            if filled.send((document, Instant::now())).is_err() {
                return;
            }
        }
    }

    /// Joins what waits until the time is over, at most `members` at once, and returns how many
    /// documents it has written.
    fn write(
        &self,
        kind: DatabaseKind,
        store: &Store,
        waiting: &Receiver<(WriteTransaction, Instant)>,
    ) -> u64 {
        let (started, busy) = (Instant::now(), busy_time());
        let mut total = Totals::default();
        let mut part = Totals::default();
        let mut shown = Instant::now();
        while started.elapsed() < self.time {
            let mut group = Vec::new();
            while group.len() < self.members as usize {
                let next = match group.is_empty() || self.rate == 0 {
                    true => waiting.recv().ok(),
                    false => waiting.try_recv().ok(),
                };
                match next {
                    Some(member) => group.push(member),
                    None => break,
                }
            }
            let (members, since): (Vec<_>, Vec<_>) = group.into_iter().unzip();
            let bytes: usize = members.iter().map(WriteTransaction::write_bytes).sum();
            let count = members.len() as u64;
            let begun = Instant::now();
            store.join(members, self.durability);
            let took = begun.elapsed();
            let waited = since.iter().map(Instant::elapsed).max();
            for total in [&mut total, &mut part] {
                total.add(count, bytes, took, waited.unwrap_or_default());
            }
            if self.rate > 0 && shown.elapsed() >= Duration::from_secs(10) {
                let elapsed = shown.elapsed();
                std::mem::take(&mut part).show_part(started.elapsed(), elapsed, store);
                shown = Instant::now();
            }
        }
        let busy = busy_time() - busy;
        total.show(kind, self, started.elapsed(), busy);
        total.documents
    }
}

#[derive(Default)]
struct Totals {
    documents: u64,
    bytes: usize,
    commits: Vec<Duration>,
    waits: Vec<Duration>,
}

impl Totals {
    fn add(&mut self, documents: u64, bytes: usize, took: Duration, waited: Duration) {
        self.documents += documents;
        self.bytes += bytes;
        self.commits.push(took);
        self.waits.push(waited);
    }

    fn show(&mut self, kind: DatabaseKind, case: &Case, elapsed: Duration, busy: u64) {
        let documents = self.documents as f64;
        let working: Duration = self.commits.iter().sum();
        let each = working.as_secs_f64() * 1e6 / documents;
        self.commits.sort_unstable();
        let [middle, late, most] = marks(&self.commits);
        println!(
            "{:<7} {:>4} {:>7} {:>10.0} {:>8.1} {:>8.2} {:>8.1} {:>8.1} {middle:>9.2} {late:>9.2} {most:>9.2}",
            kind.label(),
            case.rows,
            case.members,
            documents / elapsed.as_secs_f64(),
            each,
            each / (case.rows + 1) as f64,
            busy as f64 / documents / 1e3,
            self.bytes as f64 / elapsed.as_secs_f64() / 1e6,
        );
    }

    fn show_part(mut self, at: Duration, elapsed: Duration, store: &Store) {
        self.commits.sort_unstable();
        self.waits.sort_unstable();
        let [middle, late, most] = marks(&self.commits);
        let [_, waited, longest] = marks(&self.waits);
        let database = &store.database;
        let long = |least| {
            let long = self.commits.iter().filter(|took| took.as_millis() >= least);
            long.count()
        };
        println!(
            "{:>5.0} s {:>8.0} docs/s, {:>5.1} each, commit {middle:.2} {late:.2} {most:.2} ms, \
             wait {waited:.2} {longest:.2} ms, {} over 20 ms and {} over 100, memory {} MB, disk {} MB, log {} MB, buffers {} MB",
            at.as_secs_f64(),
            self.documents as f64 / elapsed.as_secs_f64(),
            self.documents as f64 / self.commits.len() as f64,
            long(20),
            long(100),
            resident_bytes() >> 20,
            database.disk_bytes().unwrap() >> 20,
            database.journal_bytes().unwrap() >> 20,
            database.buffer_bytes() >> 20,
        );
    }
}

/// The mean, the 99th percentile and the most of sorted times in milliseconds.
fn marks(times: &[Duration]) -> [f64; 3] {
    let mean = times.iter().sum::<Duration>() / times.len() as u32;
    [mean, times[times.len() * 99 / 100], times[times.len() - 1]]
        .map(|time| time.as_secs_f64() * 1e3)
}

impl Store {
    fn open(kind: DatabaseKind, folder: &Path, keyspaces: u64) -> Self {
        let mut options = OpenOptions::new();
        let number = |name: &str| std::env::var(name).ok()?.parse::<u64>().ok();
        options.cache_bytes = number("CACHE").map(|size| size << 20);
        options.journal_bytes = number("JOURNAL").map(|size| size << 20);
        options.worker_threads = number("WORKERS").map(|threads| threads as usize);
        let database = Database::open(kind, folder, options).unwrap();
        let open = |name: String, small| {
            let options = KeyspaceOptions::default().small_rows(small);
            database.keyspace(&name, options).unwrap()
        };
        let small = std::env::var("SMALL_ROWS").is_ok_and(|small| small == "1");
        let tables = (0..keyspaces).map(|number| open(format!("rows {number}"), small));
        Self {
            tables: tables.collect(),
            counters: open("counters".to_owned(), true),
            database,
        }
    }

    fn join(&self, members: Vec<WriteTransaction>, durability: Durability) {
        let prepare = |_: usize, view: &WriteTransaction, member: &mut WriteTransaction| {
            let count = self.count(view) + 1;
            member.insert(&self.counters, "count", count.to_be_bytes());
            Ok(())
        };
        let answers = self.database.commit_joined(members, durability, prepare);
        assert!(answers.iter().all(Result::is_ok));
    }

    /// Reads whether the document is there and writes its rows. A tenth of them goes into queues,
    /// and as many of an earlier document are removed there.
    fn document(&self, number: u64, case: &Case) -> WriteTransaction {
        let mut transaction = self.database.transaction().unwrap();
        let queues = (case.rows / 10).max(1);
        let place = number % case.live;
        for row in 0..case.reads {
            let (table, key) = self.key(place, row);
            transaction.contains_key(table, key).unwrap();
        }
        for row in 0..case.rows - 2 * queues {
            let (table, key) = self.key(place, row);
            let length = match LENGTHS.get(row as usize) {
                Some(length) => *length,
                None => 50 + (row as usize * 37) % 100,
            };
            transaction.insert(table, key, value(number ^ (row << 48), length));
        }
        for row in 0..queues {
            let table = &self.tables[row as usize % self.tables.len()];
            let key =
                |number: u64| [&b"queue"[..], &number.to_be_bytes(), &[row as u8; 12]].concat();
            transaction.insert(table, key(number), value(number, 60));
            if let Some(old) = number.checked_sub(QUEUED) {
                transaction.remove(table, key(old));
            }
        }
        transaction
    }

    /// The place of a row: a few groups that many documents share, or none, and then a hash of the
    /// document or its number, in keys of 24 to 90 bytes.
    fn key(&self, document: u64, row: u64) -> (&Keyspace, Vec<u8>) {
        let number = row as usize % self.tables.len();
        let mut key = Vec::with_capacity(90);
        if number.is_multiple_of(2) {
            key.extend_from_slice(&[(document % 4) as u8 + 1; 16]);
        }
        let id = match number % 3 {
            0 => document,
            _ => document.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        };
        key.extend_from_slice(&id.to_be_bytes());
        key.extend_from_slice(&row.to_be_bytes());
        let length = 24 + number * 7 % 67;
        key.resize(length.max(key.len()), b'k');
        (&self.tables[number], key)
    }

    fn count(&self, view: &impl Readable) -> u64 {
        let stored = view.get(&self.counters, "count").unwrap();
        stored.map_or(0, |stored| {
            u64::from_be_bytes(stored[..].try_into().unwrap())
        })
    }
}

/// Bytes of which compression saves about a half, as with stored records.
fn value(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed;
    let mut value = Vec::with_capacity(length + 16);
    while value.len() < length {
        state = (state ^ (state >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        value.extend_from_slice(&state.to_le_bytes());
        value.extend_from_slice(b"constant");
    }
    value.truncate(length);
    value
}

/// Nanoseconds that this thread has been on a processor, or zero where the system does not tell.
fn busy_time() -> u64 {
    let times = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
    let first = times.split_whitespace().next();
    first.and_then(|time| time.parse().ok()).unwrap_or(0)
}

/// Memory of this process, or zero where the system does not tell.
fn resident_bytes() -> u64 {
    let sizes = std::fs::read_to_string("/proc/self/statm").unwrap_or_default();
    let pages = sizes.split_whitespace().nth(1);
    pages
        .and_then(|pages| pages.parse::<u64>().ok())
        .unwrap_or(0)
        * 4096
}
