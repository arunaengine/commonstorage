// SPDX-License-Identifier: MIT OR Apache-2.0
//! Measures long writes and the tools on a million rows, on each database. Words on the command
//! line choose cases, such as `backup` or `sqlite`. `ROUNDS` sets the rounds.

#![recursion_limit = "256"]

use std::path::Path;
use std::time::Instant;

use commonstorage::{Database, DatabaseKind, KeyspaceOptions, OpenOptions};
use commonstorage::{backup, export, migrate};

const ROWS: u64 = 1_000_000;
const VALUE_BYTES: usize = 100;
/// Rows, bytes of a value and threads of the long writes.
const LONG_ROWS: u64 = 600_000;
const LONG_BYTES: usize = 1_000;
const THREADS: u64 = 4;

fn main() {
    let words: Vec<String> = (std::env::args().skip(1))
        .filter(|word| !word.starts_with('-'))
        .collect();
    let rounds = std::env::var("ROUNDS").ok();
    let rounds = rounds.and_then(|text| text.parse().ok()).unwrap_or(3);
    let root = tempfile::tempdir().expect("a temporary folder");
    println!("{:<24} {:>12} {:>7}", "ns per row", "median", "spread");
    for kind in DatabaseKind::DURABLE {
        let source = root.path().join(kind.label());
        let new = root.path().join("new");
        let stream = root.path().join("backup");
        let database = filled(*kind, &source);
        let write_backup = || {
            let file = std::fs::File::create(&stream).unwrap();
            backup::backup_database(&database, file, 0).unwrap();
        };
        write_backup();
        let cases: [(&str, u64, &dyn Fn()); 7] = [
            ("long writes", LONG_ROWS, &|| write_long(*kind, &new)),
            ("backup", ROWS, &write_backup),
            ("restore", ROWS, &|| {
                let file = std::fs::File::open(&stream).unwrap();
                backup::restore_database(file, &new, *kind).unwrap();
            }),
            ("count and hash", ROWS, &|| {
                assert_eq!(migrate::count_rows(&database).unwrap()[0].rows, ROWS);
            }),
            ("copy and compare", ROWS, &|| {
                migrate::copy_database(&database, &new, *kind, |_| Ok(())).unwrap();
            }),
            ("export lines", ROWS, &|| {
                export::export_lines(&database, &new, None).unwrap();
            }),
            ("export sqlite", ROWS, &|| {
                export::export_sqlite(&database, &new, None).unwrap();
            }),
        ];
        for (name, rows, work) in cases {
            let title = format!("{name}, {kind}");
            if !words.iter().all(|word| title.contains(word.as_str())) {
                continue;
            }
            let mut times = Vec::new();
            for _ in 0..rounds {
                let started = Instant::now();
                work();
                times.push(started.elapsed().as_nanos() as f64 / rows as f64);
                remove(&new);
            }
            times.sort_unstable_by(f64::total_cmp);
            let median = times[times.len() / 2];
            let spread = (times[times.len() * 3 / 4] - times[times.len() / 4]) / median;
            println!("{title:<24} {median:>12.0} {:>6.0}%", spread * 100.0);
        }
        drop(database);
        remove(&source);
    }
}

fn remove(path: &Path) {
    match path.is_dir() {
        true => std::fs::remove_dir_all(path).unwrap(),
        false if path.exists() => std::fs::remove_file(path).unwrap(),
        false => {}
    }
}

fn key(row: u64) -> [u8; 24] {
    let mut key = [0; 24];
    key[..8].copy_from_slice(&(row / 10).to_be_bytes());
    key[8..16].copy_from_slice(&row.to_be_bytes());
    key[16..].copy_from_slice(&row.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
    key
}

/// Bytes that no compression makes much shorter.
fn value(row: u64, length: usize) -> Vec<u8> {
    let mut state = row;
    let mut value = Vec::with_capacity(length + 8);
    while value.len() < length {
        state = (state ^ (state >> 29)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        value.extend_from_slice(&state.to_le_bytes());
    }
    value.truncate(length);
    value
}

fn open(kind: DatabaseKind, folder: &Path) -> (Database, commonstorage::Keyspace) {
    let options = OpenOptions::new().transactions(false);
    let database = Database::open(kind, folder, options).unwrap();
    let rows = database.keyspace("rows", KeyspaceOptions::default());
    (database, rows.unwrap())
}

fn filled(kind: DatabaseKind, folder: &Path) -> Database {
    let (database, table) = open(kind, folder);
    let mut rows = backup::RowWriter::new(&database, table.clone());
    for row in 0..ROWS {
        rows.insert(key(row), value(row, VALUE_BYTES)).unwrap();
    }
    rows.finish().unwrap();
    table.compact().unwrap();
    database
}

/// Writes more than any buffer holds, so that the database has to flush and merge meanwhile.
fn write_long(kind: DatabaseKind, folder: &Path) {
    const BATCH_ROWS: u64 = 100;
    let (database, table) = open(kind, folder);
    std::thread::scope(|scope| {
        for thread in 0..THREADS {
            let (database, table) = (&database, &table);
            scope.spawn(move || {
                for start in (thread..LONG_ROWS / BATCH_ROWS).step_by(THREADS as usize) {
                    let mut batch = database.batch();
                    for row in start * BATCH_ROWS..(start + 1) * BATCH_ROWS {
                        let place = row.wrapping_mul(0x9E37_79B9_7F4A_7C15) % LONG_ROWS;
                        batch.insert(table, key(place), value(row, LONG_BYTES));
                    }
                    batch.commit().unwrap();
                }
            });
        }
    });
}
