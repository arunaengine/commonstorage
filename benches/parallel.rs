// SPDX-License-Identifier: MIT OR Apache-2.0
//! Compares commits and reads of several threads: plain Fjall and plain SQLite against the same
//! work through this crate. Words on the command line choose cases, such as `sync` or `x16`.
//! `ROUNDS` sets the rounds, and `SIDES=crate` leaves the plain databases out.

#![recursion_limit = "256"]

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Barrier, Mutex};
use std::time::{Duration, Instant};

use commonstorage::{Database, DatabaseKind, Durability, KeyspaceOptions, OpenOptions, Readable};
use rusqlite::{Connection, OpenFlags};

const ROWS: u64 = 100_000;
/// Rows of one short scan.
const SCAN_ROWS: u64 = 10;
const SCAN_BYTES: usize = 10 * 32;
const WINDOW: Duration = Duration::from_millis(150);
const THREADS: [usize; 3] = [1, 4, 16];

/// What one thread does over and over with a number of its own.
type Work<'a> = Box<dyn FnMut(u64) + Send + 'a>;

/// A database under test. Each call prepares the work of one thread.
trait Side: Sync {
    fn commits(&self, sync: bool) -> Work<'_>;
    /// Reads a row, adds one and commits, again after each conflict.
    fn updates(&self, sync: bool) -> Work<'_>;
    fn latest_reads(&self) -> Work<'_>;
    /// Opens a snapshot and reads one row of it.
    fn snapshots(&self) -> Work<'_>;
    fn short_scans(&self) -> Work<'_>;
}

fn main() {
    let words: Vec<String> = (std::env::args().skip(1))
        .filter(|word| !word.starts_with('-'))
        .collect();
    let number = |name| std::env::var(name).ok().and_then(|text| text.parse().ok());
    let rounds = number("ROUNDS").unwrap_or(9);
    let crate_only = std::env::var("SIDES").is_ok_and(|sides| sides == "crate");
    let root = tempfile::tempdir().expect("a temporary folder");
    let folder = |name| root.path().join(name);
    let fjall = PlainFjall::open(&folder("plain-fjall"));
    let sqlite = PlainSqlite::open(&folder("plain-sqlite"));
    let through_fjall = Through::open(DatabaseKind::Fjall, &folder("fjall"));
    let through_sqlite = Through::open(DatabaseKind::Sqlite, &folder("sqlite"));
    let mut sides: Vec<(&str, &dyn Side)> = vec![
        ("fjall", &through_fjall),
        ("sqlite", &through_sqlite),
        ("plain fjall", &fjall),
        ("plain sqlite", &sqlite),
    ];
    if crate_only {
        sides.truncate(2);
    }
    print!("{:<24}", "ns per operation");
    for (name, _) in &sides {
        print!(" {name:>12} {:>7}", "spread");
    }
    println!();
    for (name, writer, prepare) in cases() {
        for threads in THREADS {
            let title = format!("{name} x{threads}");
            if !words.iter().all(|word| title.contains(word.as_str())) {
                continue;
            }
            let mut times = vec![Vec::new(); sides.len()];
            for round in 0..rounds {
                for turn in 0..sides.len() {
                    let side = (turn + round) % sides.len();
                    times[side].push(measure(sides[side].1, threads, writer, prepare));
                }
            }
            print!("{title:<24}");
            for mut times in times {
                times.sort_unstable_by(f64::total_cmp);
                let median = times[times.len() / 2];
                let spread = times[times.len() * 3 / 4] - times[times.len() / 4];
                print!(" {median:>12.0} {:>6.0}%", spread / median * 100.0);
            }
            println!();
        }
    }
}

type Case = (&'static str, bool, fn(&dyn Side) -> Work<'_>);

/// Each case with whether another thread commits beside it.
fn cases() -> [Case; 10] {
    [
        ("commit buffer", false, |side| side.commits(false)),
        ("commit sync", false, |side| side.commits(true)),
        ("update buffer", false, |side| side.updates(false)),
        ("update sync", false, |side| side.updates(true)),
        ("latest quiet", false, |side| side.latest_reads()),
        ("snapshot quiet", false, |side| side.snapshots()),
        ("scan quiet", false, |side| side.short_scans()),
        ("latest beside", true, |side| side.latest_reads()),
        ("snapshot beside", true, |side| side.snapshots()),
        ("scan beside", true, |side| side.short_scans()),
    ]
}

/// Lets `threads` work for one window and returns the nanoseconds per finished operation.
fn measure(
    side: &dyn Side,
    threads: usize,
    writer: bool,
    prepare: fn(&dyn Side) -> Work<'_>,
) -> f64 {
    static STEP: AtomicU64 = AtomicU64::new(0);
    let (done, finished) = (AtomicBool::new(false), AtomicU64::new(0));
    let start = Barrier::new(threads + 1);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            let mut work = prepare(side);
            let (done, finished, start) = (&done, &finished, &start);
            scope.spawn(move || {
                start.wait();
                let mut count = 0;
                while !done.load(Ordering::Relaxed) {
                    work(STEP.fetch_add(1, Ordering::Relaxed));
                    count += 1;
                }
                finished.fetch_add(count, Ordering::Relaxed);
            });
        }
        if writer {
            let mut commit = side.commits(false);
            let done = &done;
            scope.spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    commit(STEP.fetch_add(1, Ordering::Relaxed));
                }
            });
        }
        start.wait();
        let started = Instant::now();
        std::thread::sleep(WINDOW);
        done.store(true, Ordering::Relaxed);
        started
    })
    .elapsed()
    .as_nanos() as f64
        / finished.into_inner() as f64
}

/// Two numbers as a query index stores them; neighbours share the first.
fn key(row: u64) -> [u8; 32] {
    let mut key = [0; 32];
    key[..8].copy_from_slice(&(row / SCAN_ROWS).to_be_bytes());
    key[8..16].copy_from_slice(&row.to_be_bytes());
    key[16..24].copy_from_slice(&row.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
    key
}

/// The key of a row that `step` picks without a random source.
fn picked(step: u64) -> [u8; 32] {
    key(step.wrapping_mul(0x9E37_79B9_7F4A_7C15) % ROWS)
}

fn increased(value: Option<&[u8]>) -> [u8; 8] {
    let stored = value.map_or(0, |value| u64::from_le_bytes(value.try_into().unwrap()));
    (stored + 1).to_le_bytes()
}

struct Through {
    database: Database,
    rows: commonstorage::Keyspace,
    written: commonstorage::Keyspace,
}

impl Through {
    fn open(kind: DatabaseKind, folder: &Path) -> Self {
        let database = Database::open(kind, folder, OpenOptions::new()).unwrap();
        let options = KeyspaceOptions::default().small_rows(true);
        let open = |name| database.keyspace(name, options).unwrap();
        let (rows, written) = (open("rows"), open("written"));
        let mut batch = database.batch();
        for row in 0..ROWS {
            batch.insert(&rows, key(row), row.to_le_bytes());
        }
        batch.commit().unwrap();
        rows.compact().unwrap();
        Self {
            database,
            rows,
            written,
        }
    }
}

fn durability(sync: bool) -> Durability {
    match sync {
        true => Durability::SyncAll,
        false => Durability::Buffer,
    }
}

impl Side for Through {
    fn commits(&self, sync: bool) -> Work<'_> {
        Box::new(move |step| {
            let mut batch = self.database.batch().durability(durability(sync));
            batch.insert(&self.written, picked(step), step.to_le_bytes());
            batch.commit().unwrap();
        })
    }

    fn updates(&self, sync: bool) -> Work<'_> {
        Box::new(move |step| {
            loop {
                let transaction = self.database.transaction().unwrap();
                let mut transaction = transaction.durability(durability(sync));
                let stored = transaction.get(&self.written, picked(step)).unwrap();
                let value = increased(stored.as_deref());
                transaction.insert(&self.written, picked(step), value);
                match transaction.commit() {
                    Ok(()) => break,
                    Err(error) => assert!(error.is_conflict(), "{error}"),
                }
            }
        })
    }

    fn latest_reads(&self) -> Work<'_> {
        Box::new(|step| assert!(self.rows.get(picked(step)).unwrap().is_some()))
    }

    fn snapshots(&self) -> Work<'_> {
        Box::new(|step| {
            let snapshot = self.database.snapshot();
            assert!(snapshot.get(&self.rows, picked(step)).unwrap().is_some());
        })
    }

    fn short_scans(&self) -> Work<'_> {
        Box::new(|step| {
            let rows = self.database.snapshot();
            let rows = rows.prefix(&self.rows, &picked(step)[..8]);
            assert_eq!(
                rows.map(|row| row.key().unwrap().len()).sum::<usize>(),
                SCAN_BYTES
            );
        })
    }
}

struct PlainFjall {
    database: fjall::OptimisticTxDatabase,
    rows: fjall::Keyspace,
    written: fjall::Keyspace,
}

impl PlainFjall {
    fn open(folder: &Path) -> Self {
        let database = fjall::OptimisticTxDatabase::builder(folder)
            .manual_journal_persist(true)
            .open()
            .unwrap();
        let open = |name| {
            (database.inner())
                .keyspace(name, fjall::KeyspaceCreateOptions::default)
                .unwrap()
        };
        let (rows, written) = (open("rows"), open("written"));
        let mut batch = database.inner().batch();
        for row in 0..ROWS {
            batch.insert(&rows, key(row), row.to_le_bytes());
        }
        batch.commit().unwrap();
        rows.rotate_memtable_and_wait().unwrap();
        rows.major_compact().unwrap();
        Self {
            database,
            rows,
            written,
        }
    }
}

fn persist_mode(sync: bool) -> Option<fjall::PersistMode> {
    Some(match sync {
        true => fjall::PersistMode::SyncAll,
        false => fjall::PersistMode::Buffer,
    })
}

impl Side for PlainFjall {
    fn commits(&self, sync: bool) -> Work<'_> {
        Box::new(move |step| {
            let batch = self.database.inner().batch();
            let mut batch = batch.durability(persist_mode(sync));
            batch.insert(&self.written, picked(step), step.to_le_bytes());
            batch.commit().unwrap();
        })
    }

    fn updates(&self, sync: bool) -> Work<'_> {
        Box::new(move |step| {
            loop {
                let transaction = self.database.write_tx().unwrap();
                let mut transaction = transaction.durability(persist_mode(sync));
                let stored = fjall::Readable::get(&transaction, &self.written, picked(step));
                let value = increased(stored.unwrap().as_deref());
                transaction.insert(&self.written, picked(step), value);
                if transaction.commit().unwrap().is_ok() {
                    break;
                }
            }
        })
    }

    fn latest_reads(&self) -> Work<'_> {
        Box::new(|step| assert!(self.rows.get(picked(step)).unwrap().is_some()))
    }

    fn snapshots(&self) -> Work<'_> {
        Box::new(|step| {
            let snapshot = self.database.read_tx();
            let found = fjall::Readable::get(&snapshot, &self.rows, picked(step));
            assert!(found.unwrap().is_some());
        })
    }

    fn short_scans(&self) -> Work<'_> {
        Box::new(|step| {
            let snapshot = self.database.read_tx();
            let rows = fjall::Readable::prefix(&snapshot, &self.rows, &picked(step)[..8]);
            assert_eq!(
                rows.map(|row| row.key().unwrap().len()).sum::<usize>(),
                SCAN_BYTES
            );
        })
    }
}

/// SQLite with the settings of the adapter, but without a number for each commit and checksums.
/// Each reading thread has a connection of its own.
struct PlainSqlite {
    file: std::path::PathBuf,
    writer: Mutex<Connection>,
}

impl PlainSqlite {
    fn open(folder: &Path) -> Self {
        std::fs::create_dir(folder).unwrap();
        let file = folder.join("database.sqlite");
        let writer = Self::connect(&file, -16_384);
        let table = "(key BLOB PRIMARY KEY NOT NULL, value BLOB NOT NULL) WITHOUT ROWID;";
        let set_up = format!(
            "PRAGMA journal_mode=WAL; CREATE TABLE rows{table} CREATE TABLE written{table} BEGIN"
        );
        writer.execute_batch(&set_up).unwrap();
        let mut insert = writer.prepare("INSERT INTO rows VALUES(?1,?2)").unwrap();
        for row in 0..ROWS {
            insert.execute((key(row), row.to_le_bytes())).unwrap();
        }
        drop(insert);
        let finish = "COMMIT; PRAGMA wal_checkpoint(RESTART)";
        writer.execute_batch(finish).unwrap();
        writer
            .pragma_update(None, "wal_autocheckpoint", 8_000)
            .unwrap();
        Self {
            file,
            writer: Mutex::new(writer),
        }
    }

    /// Readers have a small cache, as in the adapter.
    fn connect(file: &Path, cache_size: i64) -> Connection {
        let flags = OpenFlags::SQLITE_OPEN_READ_WRITE
            | OpenFlags::SQLITE_OPEN_CREATE
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let connection = match cfg!(unix) {
            true => Connection::open_with_flags_and_vfs(file, flags, "unix-excl").unwrap(),
            false => Connection::open_with_flags(file, flags).unwrap(),
        };
        connection.busy_timeout(Duration::from_secs(5)).unwrap();
        for (name, value) in [("cache_size", cache_size), ("synchronous", 1)] {
            connection.pragma_update(None, name, value).unwrap();
        }
        connection
    }

    fn write(&self, sync: bool, work: impl FnOnce(&Connection)) {
        let writer = self.writer.lock().unwrap();
        let level = if sync { 2 } else { 1 };
        let run = |sql: &str| {
            writer.prepare_cached(sql).unwrap().execute([]).unwrap();
        };
        if sync {
            writer.pragma_update(None, "synchronous", level).unwrap();
        }
        run("BEGIN IMMEDIATE");
        work(&writer);
        run("COMMIT");
        if sync {
            writer.pragma_update(None, "synchronous", 1).unwrap();
        }
    }
}

const PUT: &str = "INSERT OR REPLACE INTO written VALUES(?1,?2)";
const GET: &str = "SELECT value FROM rows WHERE key=?1";
const SCAN: &str = "SELECT key FROM rows WHERE key>=?1 AND key<?2 ORDER BY key";

fn plain_get(connection: &Connection, sql: &str, key: [u8; 32]) -> Option<[u8; 8]> {
    let mut statement = connection.prepare_cached(sql).unwrap();
    let mut rows = statement.query((key,)).unwrap();
    let row = rows.next().unwrap()?;
    Some(row.get(0).unwrap())
}

impl Side for PlainSqlite {
    fn commits(&self, sync: bool) -> Work<'_> {
        Box::new(move |step| {
            self.write(sync, |writer| {
                let mut put = writer.prepare_cached(PUT).unwrap();
                put.execute((picked(step), step.to_le_bytes())).unwrap();
            });
        })
    }

    fn updates(&self, sync: bool) -> Work<'_> {
        Box::new(move |step| {
            self.write(sync, |writer| {
                let sql = "SELECT value FROM written WHERE key=?1";
                let stored = plain_get(writer, sql, picked(step));
                let value = increased(stored.as_ref().map(|value| &value[..]));
                let mut put = writer.prepare_cached(PUT).unwrap();
                put.execute((picked(step), value)).unwrap();
            });
        })
    }

    fn latest_reads(&self) -> Work<'_> {
        let connection = Self::connect(&self.file, -2_048);
        Box::new(move |step| assert!(plain_get(&connection, GET, picked(step)).is_some()))
    }

    fn snapshots(&self) -> Work<'_> {
        let connection = Self::connect(&self.file, -2_048);
        Box::new(move |step| {
            let run = |sql: &str| {
                let mut statement = connection.prepare_cached(sql).unwrap();
                statement.execute([]).unwrap();
            };
            run("BEGIN");
            assert!(plain_get(&connection, GET, picked(step)).is_some());
            run("COMMIT");
        })
    }

    fn short_scans(&self) -> Work<'_> {
        let connection = Self::connect(&self.file, -2_048);
        Box::new(move |step| {
            let start = &picked(step)[..8];
            let end = commonstorage::prefix_end(start).unwrap();
            let mut statement = connection.prepare_cached(SCAN).unwrap();
            let rows = statement.query_map((start, end), |row| row.get::<_, [u8; 32]>(0));
            assert_eq!(
                rows.unwrap().map(|key| key.unwrap().len()).sum::<usize>(),
                SCAN_BYTES
            );
        })
    }
}
