// SPDX-License-Identifier: MIT OR Apache-2.0
//! Compares plain Fjall with the same work through this crate, in turns on equal databases.

use std::hint::black_box;
use std::path::Path;
use std::time::{Duration, Instant};

use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions, Readable as _};
use fjall::Readable as _;

const ROWS: u64 = 400_000;
const ROUNDS: usize = 9;
/// Point reads and short scans per round.
const READS: u64 = 100_000;
const SCANS: u64 = 40_000;
/// Rows of one short scan, about what a query cursor reads per probe.
const SCAN_ROWS: u64 = 10;
const COMMITS: u64 = 20_000;
const BATCHES: u64 = 200;
const BATCH_ROWS: u64 = 500;

fn main() {
    let root = tempfile::tempdir().expect("a temporary folder");
    let plain = Plain::open(&root.path().join("plain"));
    let through = Through::open(&root.path().join("through"));
    println!(
        "{:<22} {:>12} {:>12} {:>8}",
        "work", "fjall ns", "crate ns", "ratio"
    );
    compare(
        "full scan, keys",
        ROWS,
        || plain.scan_keys(),
        || through.scan_keys(),
    );
    compare(
        "full scan, rows",
        ROWS,
        || plain.scan_rows(),
        || through.scan_rows(),
    );
    compare(
        "short scan",
        SCANS,
        || plain.short_scans(),
        || through.short_scans(),
    );
    compare(
        "point read",
        READS,
        || plain.point_reads(),
        || through.point_reads(),
    );
    compare(
        "latest read",
        READS,
        || plain.latest_reads(),
        || through.latest_reads(),
    );
    let rows = BATCHES * BATCH_ROWS;
    compare(
        "batch row",
        rows,
        || plain.write_batches(),
        || through.write_batches(),
    );
    compare(
        "one-row commit",
        COMMITS,
        || plain.single_commits(),
        || through.single_commits(),
    );
    compare(
        "open a snapshot",
        READS,
        || plain.open_snapshots(),
        || through.open_snapshots(),
    );
}

/// Runs both in turns, so that both see the same machine, and prints the median per operation.
fn compare(name: &str, operations: u64, plain: impl Fn() -> u64, through: impl Fn() -> u64) {
    let mut times: [Vec<Duration>; 2] = [Vec::new(), Vec::new()];
    for round in 0..=ROUNDS {
        let turns: [(usize, &dyn Fn() -> u64); 2] = match round % 2 {
            0 => [(0, &plain), (1, &through)],
            _ => [(1, &through), (0, &plain)],
        };
        for (side, work) in turns {
            let started = Instant::now();
            black_box(work());
            // The first round only warms the caches.
            if round > 0 {
                times[side].push(started.elapsed());
            }
        }
    }
    let [plain, through] = times.map(|mut times| {
        times.sort_unstable();
        times[times.len() / 2].as_nanos() as f64 / operations as f64
    });
    println!(
        "{name:<22} {plain:>12.1} {through:>12.1} {:>8.3}",
        through / plain
    );
}

/// Four numbers as a query index stores them; neighbours share the first two.
fn key(row: u64) -> [u8; 32] {
    let mut key = [0; 32];
    key[..8].copy_from_slice(&(row / 1_000).to_be_bytes());
    key[8..16].copy_from_slice(&(row / SCAN_ROWS).to_be_bytes());
    key[16..24].copy_from_slice(&row.to_be_bytes());
    key[24..].copy_from_slice(&row.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
    key
}

/// Spreads `step` over all rows without a random source.
fn scattered(step: u64, limit: u64) -> u64 {
    step.wrapping_mul(0x9E37_79B9_7F4A_7C15) % limit
}

struct Plain {
    database: fjall::Database,
    rows: fjall::Keyspace,
    written: fjall::Keyspace,
}

impl Plain {
    fn open(folder: &Path) -> Self {
        let database = fjall::Database::builder(folder)
            .manual_journal_persist(true)
            .open()
            .unwrap();
        let open = |name| (database.keyspace(name, fjall::KeyspaceCreateOptions::default)).unwrap();
        let (rows, written) = (open("rows"), open("written"));
        for start in (0..ROWS).step_by(10_000) {
            let mut batch = database.batch();
            for row in start..start + 10_000 {
                batch.insert(&rows, key(row), row.to_le_bytes());
            }
            batch.commit().unwrap();
        }
        rows.rotate_memtable_and_wait().unwrap();
        rows.major_compact().unwrap();
        Self {
            database,
            rows,
            written,
        }
    }

    fn scan_keys(&self) -> u64 {
        let rows = self.database.snapshot().iter(&self.rows);
        rows.map(|row| u64::from(row.key().unwrap()[31])).sum()
    }

    fn scan_rows(&self) -> u64 {
        let rows = self.database.snapshot().iter(&self.rows);
        rows.map(|row| {
            row.into_inner()
                .map(|(key, value)| key[31] ^ value[0])
                .unwrap()
        })
        .map(u64::from)
        .sum()
    }

    fn short_scans(&self) -> u64 {
        let snapshot = self.database.snapshot();
        let found = |step| {
            let prefix = &key(scattered(step, ROWS))[..16];
            snapshot
                .prefix(&self.rows, prefix)
                .map(|row| row.key().unwrap().len() as u64)
                .sum::<u64>()
        };
        (0..SCANS).map(found).sum()
    }

    fn point_reads(&self) -> u64 {
        let snapshot = self.database.snapshot();
        let read = |step| {
            snapshot
                .get(&self.rows, key(scattered(step, ROWS)))
                .unwrap()
        };
        (0..READS)
            .filter_map(read)
            .map(|value| u64::from(value[0]))
            .sum()
    }

    fn latest_reads(&self) -> u64 {
        let read = |step| self.rows.get(key(scattered(step, ROWS))).unwrap();
        (0..READS)
            .filter_map(read)
            .map(|value| u64::from(value[0]))
            .sum()
    }

    fn single_commits(&self) -> u64 {
        for number in 0..COMMITS {
            let mode = Some(fjall::PersistMode::Buffer);
            let mut batch = self.database.batch().durability(mode);
            batch.insert(&self.written, key(number), number.to_le_bytes());
            batch.commit().unwrap();
        }
        COMMITS
    }

    fn open_snapshots(&self) -> u64 {
        (0..READS)
            .map(|_| self.database.snapshot().seqno())
            .max()
            .unwrap()
    }

    fn write_batches(&self) -> u64 {
        for number in 0..BATCHES {
            let mode = Some(fjall::PersistMode::Buffer);
            let mut batch = self.database.batch().durability(mode);
            for row in 0..BATCH_ROWS {
                let row = scattered(number * BATCH_ROWS + row, ROWS);
                batch.insert(&self.written, key(row), row.to_le_bytes());
            }
            batch.commit().unwrap();
        }
        BATCHES
    }
}

struct Through {
    database: Database,
    rows: commonstorage::Keyspace,
    written: commonstorage::Keyspace,
}

impl Through {
    fn open(folder: &Path) -> Self {
        let options = OpenOptions::new().transactions(false);
        let database = Database::open(DatabaseKind::Fjall, folder, options).unwrap();
        let open = |name| database.keyspace(name, KeyspaceOptions::default()).unwrap();
        let (rows, written) = (open("rows"), open("written"));
        for start in (0..ROWS).step_by(10_000) {
            let mut batch = database.batch();
            for row in start..start + 10_000 {
                batch.insert(&rows, key(row), row.to_le_bytes());
            }
            batch.commit().unwrap();
        }
        rows.compact().unwrap();
        Self {
            database,
            rows,
            written,
        }
    }

    fn scan_keys(&self) -> u64 {
        let rows = self.database.snapshot().iter(&self.rows);
        rows.map(|row| u64::from(row.key().unwrap()[31])).sum()
    }

    fn scan_rows(&self) -> u64 {
        let rows = self.database.snapshot().iter(&self.rows);
        rows.map(|row| {
            row.into_inner()
                .map(|(key, value)| key[31] ^ value[0])
                .unwrap()
        })
        .map(u64::from)
        .sum()
    }

    fn short_scans(&self) -> u64 {
        let snapshot = self.database.snapshot();
        let found = |step| {
            let prefix = &key(scattered(step, ROWS))[..16];
            snapshot
                .prefix(&self.rows, prefix)
                .map(|row| row.key().unwrap().len() as u64)
                .sum::<u64>()
        };
        (0..SCANS).map(found).sum()
    }

    fn point_reads(&self) -> u64 {
        let snapshot = self.database.snapshot();
        let read = |step| {
            snapshot
                .get(&self.rows, key(scattered(step, ROWS)))
                .unwrap()
        };
        (0..READS)
            .filter_map(read)
            .map(|value| u64::from(value[0]))
            .sum()
    }

    fn latest_reads(&self) -> u64 {
        let read = |step| self.rows.get(key(scattered(step, ROWS))).unwrap();
        (0..READS)
            .filter_map(read)
            .map(|value| u64::from(value[0]))
            .sum()
    }

    fn single_commits(&self) -> u64 {
        for number in 0..COMMITS {
            let mut batch = self.database.batch();
            batch.insert(&self.written, key(number), number.to_le_bytes());
            batch.commit().unwrap();
        }
        COMMITS
    }

    fn open_snapshots(&self) -> u64 {
        (0..READS)
            .map(|_| self.database.snapshot().sequence())
            .max()
            .unwrap()
    }

    fn write_batches(&self) -> u64 {
        for number in 0..BATCHES {
            let mut batch = self.database.batch();
            for row in 0..BATCH_ROWS {
                let row = scattered(number * BATCH_ROWS + row, ROWS);
                batch.insert(&self.written, key(row), row.to_le_bytes());
            }
            batch.commit().unwrap();
        }
        BATCHES
    }
}
