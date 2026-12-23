// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the contract leaves open: the stored layout, the log, free space, damage and the lock.

use std::collections::VecDeque;
use std::fs::File;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

use byteview::ByteView;
use rusqlite::Connection;

use crate::buffered::Applier;
use crate::engine::{AnyKeyspace, Engine, KeyBounds, Reader, Table, Writer};
use crate::sqlite::Sqlite;
use crate::sqlite::pool::{SqliteSnapshot, read_sequence, run};
use crate::sqlite::table::{SqliteTable, checksum};
use crate::{
    Database, DatabaseKind, Durability, ErrorKind, Keyspace, KeyspaceOptions, OpenOptions,
    Readable, Result,
};

const ALL: KeyBounds<'static> = (Bound::Unbounded, Bound::Unbounded);
/// Bytes at which the log of [`Place::adapter`] starts again.
const LIMIT: u64 = 1 << 20;

/// A folder for one database, removed when the test ends.
struct Place(tempfile::TempDir);

impl Place {
    fn new() -> Self {
        Self(tempfile::tempdir().unwrap())
    }

    fn file(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn open(&self) -> Database {
        self.try_open().unwrap()
    }

    fn try_open(&self) -> Result<Database> {
        Database::open(DatabaseKind::Sqlite, self.0.path(), OpenOptions::new())
    }

    /// Opens the adapter itself, to look at its parts.
    fn adapter(&self) -> Sqlite {
        let options = OpenOptions::new().journal_bytes(1);
        Sqlite::open(self.0.path(), &options).unwrap()
    }

    /// Opens the file of a closed database as any other program would.
    fn plain(&self) -> Connection {
        Connection::open(self.file("database.sqlite")).unwrap()
    }
}

fn rows(database: &Database, name: &str) -> Keyspace {
    (database.keyspace(name, KeyspaceOptions::default())).unwrap()
}

fn table(adapter: &Sqlite) -> SqliteTable {
    (adapter.open_keyspace("rows", &KeyspaceOptions::default())).unwrap()
}

fn put(adapter: &Sqlite, table: &SqliteTable, key: u32, value: Vec<u8>) -> Result<()> {
    put_with(adapter, table, key, value, Durability::Buffer)
}

fn put_with(
    adapter: &Sqlite,
    table: &SqliteTable,
    key: u32,
    value: Vec<u8>,
    durability: Durability,
) -> Result<()> {
    let mut batch = adapter.batch()?;
    batch.write(table, key.to_be_bytes().into(), Some(value.into()));
    let writes = &mut [batch.into_writes()];
    adapter.apply(writes, durability).map(drop)
}

/// Runs `read` on the present state of the file.
fn on_file<T>(adapter: &Sqlite, read: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let mut idle = adapter.0.pool.take()?;
    idle.leave()?;
    read(&idle.connection)
}

/// Stored files must stay readable, so none of this may change without a new layout number.
#[test]
fn stored_layout_fixed() {
    assert_eq!(checksum(b"key", b"value"), 1_518_060_798);
    assert_eq!(checksum(b"k", &[b'x'; 300]), -1_038_632_812);
    // Short rows are hashed in another way, with the same result.
    for length in [0, 1, 200, 234, 235, 236, 237, 300] {
        let value = &[b'x'; 300][..length];
        let whole = [&1_u32.to_le_bytes()[..], b"k", value].concat();
        let expected = xxhash_rust::xxh3::xxh3_64(&whole) as i32;
        assert_eq!(checksum(b"k", value), i64::from(expected), "{length}");
    }
    let place = Place::new();
    let database = place.open();
    rows(&database, "Some rows").insert("key", "value").unwrap();
    let small = KeyspaceOptions::default().small_rows(true);
    database.keyspace("small", small).unwrap();
    drop(database);
    let plain = place.plain();
    let number = |name| plain.pragma_query_one::<i64>(None, name).unwrap();
    assert_eq!(number("application_id"), 0x4353_544F);
    assert_eq!(number("user_version"), 1);
    assert_eq!(number("page_size"), 4096);
    assert_eq!(number("auto_vacuum"), 2);
    let text = |sql: &str| plain.query_row(sql, [], |row| row.get::<_, String>(0));
    let catalog = "SELECT group_concat(id || name || table_name || small_rows) FROM keyspaces";
    assert_eq!(
        text(catalog).unwrap(),
        "1Some rowsk1_Some_rows0,3smallk3_small1"
    );
    let row = "SELECT hex(key) || hex(value) || checksum FROM k1_Some_rows";
    assert_eq!(text(row).unwrap(), "6B657976616C75651518060798");
    let sequence = "SELECT CAST(sequence AS TEXT) FROM database WHERE id=0";
    assert_eq!(text(sequence).unwrap(), "3");
    let layout = "SELECT sql FROM sqlite_schema WHERE name='k3_small'";
    assert!(text(layout).unwrap().ends_with("WITHOUT ROWID"));
}

#[test]
fn odd_names_apart() {
    let place = Place::new();
    let long = "n".repeat(255);
    let names = [
        "later",
        "Later",
        "a\"b",
        "a'b",
        "sqlite_master",
        "ä\0ö",
        long.as_str(),
    ];
    for reopened in [false, true] {
        let database = place.open();
        for name in names {
            let table = rows(&database, name);
            assert_eq!(table.iter().count(), usize::from(reopened), "{name}");
            table.insert("key", name).unwrap();
        }
        for name in names {
            let stored = rows(&database, name).get("key").unwrap();
            assert_eq!(stored, Some(name.into()));
        }
    }
}

/// A wrong hint makes a keyspace slow and never wrong.
#[test]
fn small_rows_agree() {
    let place = Place::new();
    for reopened in [false, true] {
        let database = place.open();
        let small = KeyspaceOptions::default().small_rows(!reopened);
        let small = database.keyspace("small", small).unwrap();
        let mixed = rows(&database, "mixed");
        for table in [&small, &mixed] {
            for number in 0..600_u32 {
                let size = if number % 100 == 0 { 9_000 } else { 20 };
                let value = vec![u8::from(reopened); size];
                table.insert(number.to_be_bytes(), value).unwrap();
            }
            for number in (0..600_u32).step_by(3) {
                table.remove(number.to_be_bytes()).unwrap();
            }
        }
        let read = |table: &Keyspace, reverse: bool| -> Vec<(ByteView, ByteView)> {
            let bounds = 7_u32.to_be_bytes()..=555_u32.to_be_bytes();
            let range = table.range(bounds);
            match reverse {
                true => range.rev().map(|row| row.into_inner().unwrap()).collect(),
                false => range.map(|row| row.into_inner().unwrap()).collect(),
            }
        };
        for reverse in [false, true] {
            let found = read(&small, reverse);
            assert_eq!(found.len(), 366);
            assert!(found == read(&mixed, reverse));
        }
    }
}

/// Every read finds its rows through the keys and never sorts or passes other rows.
#[test]
fn reads_use_keys() {
    let place = Place::new();
    let adapter = place.adapter();
    for small in [false, true] {
        let options = KeyspaceOptions::default().small_rows(small);
        let table = adapter.open_keyspace(&small.to_string(), &options).unwrap();
        let explain = |connection: &Connection| {
            for sql in table.info.reads() {
                let mut plan = connection
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                    .unwrap();
                let steps = plan.raw_query().mapped(|row| row.get::<_, String>(3));
                let steps: Vec<_> = steps.map(|step| step.unwrap()).collect();
                assert_eq!(steps.len(), 1, "{steps:?}");
                assert!(steps[0].starts_with("SEARCH"), "{steps:?}");
            }
            Ok(())
        };
        on_file(&adapter, explain).unwrap();
    }
}

#[test]
fn many_snapshots_stay() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let snapshots: Vec<_> = (0..200_u8)
        .map(|number| {
            put(&adapter, &table, 1, vec![number]).unwrap();
            adapter.snapshot().unwrap()
        })
        .collect();
    put(&adapter, &table, 1, vec![255]).unwrap();
    adapter.trim_journal().unwrap();
    for (number, snapshot) in (0..200_u8).zip(&snapshots) {
        let stored = Reader::get(snapshot, &table, &1_u32.to_be_bytes()).unwrap();
        assert_eq!(stored, Some([number].into()));
    }
}

/// Snapshots of one state share connections when there are many, and each shows its own state.
#[test]
fn crowd_shares_connections() {
    const CROWD: usize = 1_000;
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let crowds: Vec<Vec<_>> = (0..3)
        .map(|number| {
            put_long(&adapter, &table, number);
            (0..CROWD).map(|_| adapter.snapshot().unwrap()).collect()
        })
        .collect();
    let connections = adapter.0.pool.open_connections();
    assert!(connections < CROWD, "{connections} connections");
    put_long(&adapter, &table, 9);
    for (number, crowd) in (0..).zip(crowds) {
        let sequence = crowd[0].sequence();
        for snapshot in crowd {
            assert_eq!(snapshot.sequence(), sequence);
            assert_shows(&snapshot, &table, number);
        }
    }
    assert_eq!(adapter.0.pool.open_connections(), 0);
    assert_shows(&adapter.snapshot().unwrap(), &table, 9);
}

/// Hundreds of snapshots since different commits need few connections, and so few files.
#[test]
fn states_share_connections() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let open: Vec<_> = (0..600)
        .map(|number| {
            put(&adapter, &table, number, vec![1]).unwrap();
            put(&adapter, &table, number / 2, vec![2]).unwrap();
            (number, adapter.transaction().unwrap())
        })
        .collect();
    let connections = adapter.0.pool.open_connections();
    // As many as threads can use, and a few for those since a new layer.
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    assert!(connections <= 3 * cores.max(4), "{connections} connections");
    #[cfg(target_os = "linux")]
    {
        let files = std::fs::read_dir("/proc/self/fd").unwrap();
        let files = files.filter_map(|file| std::fs::read_link(file.ok()?.path()).ok());
        let files = files
            .filter(|file| file.starts_with(place.0.path()))
            .count();
        assert!(files <= 2 * connections + 8, "{files} files");
    }
    for (number, transaction) in &open {
        let stored = |key: u32| transaction.get(&table, &key.to_be_bytes()).unwrap();
        assert_eq!(stored(number / 2), Some([2].into()));
        assert_eq!(stored(number + 1), None);
        assert_eq!(transaction.range(&table, ALL).count(), *number as usize + 1);
    }
}

/// Snapshots, reads and scans overlap all the time, and yet the log starts again and again.
#[test]
fn restarts_beside_reads() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put(&adapter, &table, 0, vec![0; 8_000]).unwrap();
    let done = AtomicBool::new(false);
    let lengths = std::thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                let mut open = VecDeque::new();
                while !done.load(Ordering::Acquire) {
                    open.push_back(adapter.snapshot().unwrap());
                    // The next one is open before this one ends.
                    open.drain(..open.len().saturating_sub(2));
                    for snapshot in &open {
                        let stored = Reader::get(snapshot, &table, &0_u32.to_be_bytes());
                        assert!(stored.unwrap().is_some());
                    }
                    assert!(table.get(&0_u32.to_be_bytes()).unwrap().is_some());
                    assert!(table.range(ALL).next().is_some());
                }
            });
        }
        let lengths = (0..6_000).map(|number| {
            put(&adapter, &table, number % 50, vec![1; 8_000]).unwrap();
            adapter.journal_bytes().unwrap()
        });
        let lengths: Vec<_> = lengths.collect();
        done.store(true, Ordering::Release);
        lengths
    });
    let restarts = lengths.windows(2).filter(|pair| pair[1] < pair[0]).count();
    let longest = lengths.iter().max().unwrap() / LIMIT;
    assert!(
        restarts > 3,
        "{restarts} restarts, {longest} times the limit"
    );
}

/// Rows that are not kept in memory are read from the file, also by a connection that has stayed
/// in an older state.
#[test]
fn unkept_commits_shown() {
    let place = Place::new();
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    let read = |key: u32| table.get(&key.to_be_bytes()).unwrap();
    let base = || adapter.snapshot().unwrap().base();
    put(&adapter, &table, 1, vec![1]).unwrap();
    let before = base();
    put(&adapter, &table, 1, vec![2; 2 << 20]).unwrap();
    assert_eq!(read(1).unwrap().len(), 2 << 20, "a long commit");
    let long = base();
    assert!(long > before);
    put(&adapter, &table, 2, vec![3]).unwrap();
    assert_eq!((read(2), base()), (Some([3].into()), long));
    let open = adapter.snapshot().unwrap();
    table.clear().unwrap();
    // Its connection comes back after the copy of the log that follows a clear.
    adapter.0.journal.wait_idle();
    drop(open);
    assert_eq!((read(1), read(2)), (None, None));
    assert_eq!(table.range(ALL).count(), 0);
}

/// Nobody finds the rows of a commit that failed after they were kept, although the next one
/// has the same number.
#[test]
fn failed_rows_forgotten() {
    let place = Place::new();
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    put(&adapter, &table, 0, vec![0]).unwrap();
    let on_writer = |sql| {
        let turn = adapter.0.journal.writer().unwrap();
        turn.connection().execute_batch(sql).unwrap();
    };
    drop(adapter.snapshot().unwrap());
    on_writer(
        "CREATE TEMP TRIGGER full BEFORE UPDATE ON database
         BEGIN SELECT RAISE(ABORT, 'injected by the test'); END",
    );
    put(&adapter, &table, 1, vec![1]).unwrap_err();
    on_writer("DROP TRIGGER full");
    assert_eq!(table.range(ALL).count(), 1);
    put(&adapter, &table, 2, vec![2]).unwrap();
    assert_eq!(table.get(&1_u32.to_be_bytes()).unwrap(), None);
    assert_eq!(table.range(ALL).count(), 2);
}

/// A scan that passes many rows removed since its state lets the next one begin in a later.
#[test]
fn removed_rows_passed() {
    let place = Place::new();
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    for number in 0..200 {
        put(&adapter, &table, number, vec![1]).unwrap();
    }
    let first = || {
        let row = table.range(ALL).next().unwrap();
        u32::from_be_bytes(row.key().unwrap()[..].try_into().unwrap())
    };
    let base = || adapter.snapshot().unwrap().base();
    let before = base();
    let remove = |number: u32| {
        let mut batch = adapter.batch().unwrap();
        batch.write(&table, number.to_be_bytes().into(), None);
        let writes = &mut [batch.into_writes()];
        adapter.apply(writes, Durability::Buffer).unwrap();
    };
    (0..10).for_each(remove);
    assert_eq!((first(), base()), (10, before));
    (10..100).for_each(remove);
    assert_eq!(first(), 100);
    assert!(base() > before, "the old state is still in use");
    remove(100);
    assert_eq!(first(), 101);
}

/// Large values are read when a caller asks for them, from the state of their range.
#[test]
fn late_values_fit() {
    let place = Place::new();
    let database = place.open();
    let table = rows(&database, "rows");
    let sizes = [0, 4_096, 4_097, 5_000_000];
    let value = |size: usize| vec![size as u8 ^ 0x5A; size];
    for size in sizes {
        table
            .insert((size as u32).to_be_bytes(), value(size))
            .unwrap();
    }
    let keys: Vec<_> = table.iter().map(|row| row.key().unwrap()).collect();
    assert_eq!(
        keys,
        sizes.map(|size| ByteView::from((size as u32).to_be_bytes()))
    );
    let found = table.iter().rev().map(|row| row.size().unwrap() as usize);
    assert!(found.eq(sizes.into_iter().rev()));
    let mut transaction = database.transaction().unwrap();
    transaction.insert(&table, 4_097_u32.to_be_bytes(), "own");
    let own: Vec<_> = transaction.iter(&table).collect();
    let late: Vec<_> = table.iter().collect();
    table.clear().unwrap();
    for (row, size) in late.into_iter().zip(sizes) {
        assert!(*row.into_inner().unwrap().1 == value(size));
    }
    for (row, size) in own.into_iter().zip(sizes) {
        let expected = if size == 4_097 {
            b"own".to_vec()
        } else {
            value(size)
        };
        assert!(*row.value().unwrap() == expected);
    }
}

/// A page ends early when its rows are long, and the range goes on behind it.
#[test]
fn long_pages_continue() {
    let place = Place::new();
    let database = place.open();
    let table = rows(&database, "rows");
    let mut batch = database.batch();
    for number in 0..1_500_u32 {
        batch.insert(&table, number.to_be_bytes(), vec![1_u8; 4_000]);
    }
    batch.commit().unwrap();
    let forward: Vec<_> = table.iter().map(|row| row.key().unwrap()).collect();
    assert_eq!(forward.len(), 1_500);
    assert!(forward.is_sorted());
    let mut backward: Vec<_> = table.iter().rev().map(|row| row.key().unwrap()).collect();
    backward.reverse();
    assert!(backward == forward);
}

#[test]
fn log_shrinks_again() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put(&adapter, &table, 0, vec![0]).unwrap();
    let snapshot = adapter.snapshot().unwrap();
    for number in 0..200 {
        put(&adapter, &table, number, vec![1; 8_000]).unwrap();
    }
    adapter.0.journal.wait_idle();
    assert!(adapter.journal_bytes().unwrap() > 2 * LIMIT);
    let old = Reader::get(&snapshot, &table, &0_u32.to_be_bytes()).unwrap();
    assert_eq!(old, Some([0_u8].into()));
    drop(snapshot);
    adapter.0.journal.wait_idle();
    // The log starts again with the first commit after the copy.
    put(&adapter, &table, 0, vec![2]).unwrap();
    assert!(adapter.journal_bytes().unwrap() <= LIMIT);
    assert_eq!(table.range(ALL).count(), 200);
}

/// Writes a long row and lets the thread of the log finish what it has to do after it.
fn put_long(adapter: &Sqlite, table: &SqliteTable, number: u32) {
    put(adapter, table, 0, vec![number as u8; 8_000]).unwrap();
    adapter.0.journal.wait_idle();
}

/// Checks that a snapshot still shows the row of [`put_long`] with this number.
fn assert_shows(snapshot: &SqliteSnapshot, table: &SqliteTable, number: u32) {
    let stored = Reader::get(snapshot, table, &0_u32.to_be_bytes()).unwrap();
    assert!(stored.unwrap() == vec![number as u8; 8_000].into());
}

fn vain_waits(adapter: &Sqlite) -> u64 {
    adapter.0.journal.waits.load(Ordering::SeqCst)
}

/// A snapshot is open whenever a commit begins, and yet the log starts again and no commit waits.
/// The snapshots show their own state all the same.
#[test]
fn restarts_beside_snapshots() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put_long(&adapter, &table, 0);
    let mut open = adapter.snapshot().unwrap();
    let mut lengths = Vec::new();
    for number in 1..1_500 {
        put_long(&adapter, &table, number);
        assert_shows(&open, &table, number - 1);
        open = adapter.snapshot().unwrap();
        lengths.push(adapter.journal_bytes().unwrap());
    }
    assert_eq!(vain_waits(&adapter), 0);
    let longest = lengths.iter().max().unwrap();
    assert!(*longest < 2 * LIMIT, "{longest} bytes");
    let restarts = lengths.windows(2).filter(|pair| pair[1] < pair[0]);
    assert!(restarts.count() > 5);
}

/// A snapshot that stays open makes the log longer and holds up no commit.
#[test]
fn long_snapshot_tolerated() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put_long(&adapter, &table, 7);
    let old = adapter.snapshot().unwrap();
    for number in 0..1_000 {
        put_long(&adapter, &table, number);
    }
    assert_eq!(vain_waits(&adapter), 0);
    assert!(adapter.journal_bytes().unwrap() > 8 * LIMIT);
    assert_shows(&old, &table, 7);
    drop(old);
    adapter.0.journal.wait_idle();
    let last = adapter.snapshot().unwrap();
    put_long(&adapter, &table, 8);
    assert!(adapter.journal_bytes().unwrap() <= LIMIT);
    assert_shows(&last, &table, 999_u32);
}

/// If every commit finds a snapshot from before the last one, the log needs a wait to start
/// again. It has to double after each wait in vain, so there are few of them.
#[test]
fn vain_waits_rare() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put_long(&adapter, &table, 0);
    // This thread commits, so nobody ends them meanwhile.
    let mut open = VecDeque::from([(0, adapter.snapshot().unwrap())]);
    for number in 1..1_500 {
        put_long(&adapter, &table, number);
        open.push_back((number, adapter.snapshot().unwrap()));
        if open.len() > 2 {
            let (number, snapshot) = open.pop_front().unwrap();
            assert_shows(&snapshot, &table, number);
        }
    }
    let grown = adapter.journal_bytes().unwrap() / LIMIT;
    let waits = vain_waits(&adapter);
    assert!(grown >= 8, "{grown} times the limit");
    let most = u64::from(grown.ilog2()) + 1;
    assert!((1..=most).contains(&waits), "{waits} waits");
}

/// A commit that waits goes on when the older snapshots have ended, and starts the log again.
#[test]
fn short_wait_restarts() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let (open_tx, open) = mpsc::channel();
    let waited = || vain_waits(&adapter);
    std::thread::scope(|scope| {
        scope.spawn(move || {
            // Keeps the last two snapshots, one of which is older than the last commit, until
            // the next commit waits.
            let (mut kept, mut seen) = (VecDeque::new(), 0);
            loop {
                match open.try_recv() {
                    Ok(snapshot) => {
                        kept.push_back(snapshot);
                        kept.drain(..kept.len().saturating_sub(2));
                    }
                    Err(mpsc::TryRecvError::Disconnected) => return,
                    Err(mpsc::TryRecvError::Empty) => std::thread::yield_now(),
                }
                let waits = waited();
                if waits > seen {
                    kept.extend(open.try_iter());
                    kept.clear();
                    seen = waits;
                }
            }
        });
        let mut longest = 0;
        // Usually the first wait is enough, but the other thread may be late.
        let restarted = (0..4_000).any(|number| {
            put_long(&adapter, &table, number);
            open_tx.send(adapter.snapshot().unwrap()).unwrap();
            let length = adapter.journal_bytes().unwrap();
            longest = longest.max(length);
            length < longest
        });
        assert!(restarted, "{longest} bytes");
        assert!(waited() > 0);
        drop(open_tx);
    });
}

/// Readers beside commits that start the log again and again see whole commits only, and the
/// same ones as long as their snapshot is open.
#[test]
fn restarts_spare_readers() {
    const ROWS: u32 = 40;
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let commit = |number: u32| {
        let mut batch = adapter.batch().unwrap();
        for row in 0..ROWS {
            let value = number.to_be_bytes().repeat(100);
            batch.write(&table, row.to_be_bytes().into(), Some(value.into()));
        }
        let writes = &mut [batch.into_writes()];
        adapter.apply(writes, Durability::Buffer).unwrap();
    };
    commit(0);
    let done = AtomicBool::new(false);
    let restarts = std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let shown = |snapshot: &SqliteSnapshot| {
                    let rows = snapshot.range(&table, ALL);
                    let rows: Vec<_> = rows.map(|row| row.value().unwrap()).collect();
                    assert_eq!(rows.len(), ROWS as usize);
                    assert!(rows.iter().all(|row| *row == rows[0]));
                    rows[0].clone()
                };
                let mut last = ByteView::from(0_u32.to_be_bytes());
                while !done.load(Ordering::Acquire) {
                    let snapshot = adapter.snapshot().unwrap();
                    let first = shown(&snapshot);
                    assert!(first >= last, "a later snapshot shows less");
                    std::thread::yield_now();
                    assert!(shown(&snapshot) == first);
                    last = first;
                }
            });
        }
        let mut length = 0;
        let commits = (1..2_000).filter(|number| {
            commit(*number);
            let before = std::mem::replace(&mut length, adapter.journal_bytes().unwrap());
            length < before
        });
        let restarts = commits.count();
        done.store(true, Ordering::Release);
        restarts
    });
    assert!(restarts > 0);
}

/// A reader stays in its state for the next one, which completes it with the rows of the later
/// commits, and it does not hold the log meanwhile.
#[test]
fn parked_state_serves() {
    let place = Place::new();
    // Its log is large, so that its thread copies nothing meanwhile.
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    put(&adapter, &table, 1, vec![0]).unwrap();
    let base = adapter.snapshot().unwrap().base();
    for number in 1..100 {
        put(&adapter, &table, 1, vec![number]).unwrap();
        let snapshot = adapter.snapshot().unwrap();
        assert_eq!(snapshot.base(), base, "the state is another");
        assert_eq!(snapshot.sequence(), adapter.sequence().unwrap());
        let stored = Reader::get(&snapshot, &table, &1_u32.to_be_bytes());
        assert_eq!(stored.unwrap(), Some([number].into()));
        let stored = table.get(&1_u32.to_be_bytes()).unwrap();
        assert_eq!(stored, Some([number].into()));
    }
    assert!(adapter.0.pool.take().unwrap().parked.is_some());
    drop(adapter.snapshot().unwrap());
    adapter.trim_journal().unwrap();
    assert!(adapter.0.pool.take().unwrap().parked.is_none());
}

/// Readers wait for a commit that leaves only a bound in the file. So one that syncs the start
/// of the log or is long stores its number, although it has no durability.
#[test]
fn waiting_commits_numbered() {
    let place = Place::new();
    // Its log is large, so that its thread copies nothing meanwhile.
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    let stored = || on_file(&adapter, read_sequence).unwrap() == adapter.sequence().unwrap();
    let put = |bytes: usize| {
        put(&adapter, &table, 1, vec![1; bytes]).unwrap();
        stored()
    };
    assert!(put(1), "the first commit begins the log");
    let settle = || assert!((0..100).any(|_| !put(1)), "short commits are quick");
    settle();
    assert!(put(100_000), "a long commit");
    assert!(!put(1));
    put_with(&adapter, &table, 1, vec![1], Durability::SyncData).unwrap();
    assert!(stored(), "a commit that waits for the disk");
    assert!(!put(1));
    adapter.trim_journal().unwrap();
    assert!(put(1), "the first commit after a copy");
    settle();
    table.clear().unwrap();
    assert!(stored(), "a clear can be long");
    // The clear has asked for a copy of the log.
    adapter.0.journal.wait_idle();
    settle();
    let last = adapter.sequence().unwrap();
    drop((table, adapter));
    let stored = "SELECT sequence FROM database";
    let stored = place.plain().query_row(stored, [], |row| row.get(0));
    assert_eq!(
        stored,
        Ok(last as i64),
        "a closed file has the number itself"
    );
}

/// Commits that fail leave it to the next one to begin the log again.
#[test]
fn failures_use_nothing() {
    let place = Place::new();
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    let put = |number| put(&adapter, &table, number, vec![1]);
    put(0).unwrap();
    adapter.trim_journal().unwrap();
    let on_writer = |sql| {
        let turn = adapter.0.journal.writer().unwrap();
        turn.connection().execute_batch(sql).unwrap();
    };
    on_writer(
        "CREATE TEMP TRIGGER full BEFORE UPDATE ON database
         BEGIN SELECT RAISE(ABORT, 'injected by the test'); END",
    );
    assert!((0..100).all(|number| put(number).is_err()));
    on_writer("DROP TRIGGER full");
    put(1).unwrap();
    let stored = on_file(&adapter, read_sequence).unwrap();
    let last = adapter.sequence().unwrap();
    assert_eq!(stored, last, "readers wait for a commit that syncs");
}

/// Nobody has to ask for the space of a cleared keyspace, and older snapshots keep its rows.
#[test]
fn free_space_returns() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    for number in 0..40 {
        let mut batch = adapter.batch().unwrap();
        for row in 0..100_u32 {
            let key = (number * 100 + row).to_be_bytes();
            batch.write(&table, key.into(), Some(vec![7_u8; 4_000].into()));
        }
        let writes = &mut [batch.into_writes()];
        adapter.apply(writes, Durability::Buffer).unwrap();
    }
    adapter.trim_journal().unwrap();
    let length = || place.file("database.sqlite").metadata().unwrap().len();
    let full = length();
    assert!(full > 16_000_000);
    let snapshot = adapter.snapshot().unwrap();
    table.clear().unwrap();
    adapter.0.journal.wait_idle();
    let old = snapshot.range(&table, ALL);
    let old: Vec<_> = old.map(|row| row.value().unwrap()).collect();
    assert_eq!(old.len(), 4_000);
    assert!(old.iter().all(|value| **value == [7; 4_000]));
    drop(snapshot);
    adapter.trim_journal().unwrap();
    assert!(length() < full / 3, "{} of {full}", length());
}

#[test]
fn half_made_files() {
    let place = Place::new();
    for left in ["database.sqlite.new", "database.sqlite.new-journal"] {
        std::fs::write(place.file(left), "half a database").unwrap();
    }
    let database = place.open();
    rows(&database, "rows").insert("key", "row").unwrap();
    drop(database);
    let mut names: Vec<_> = (std::fs::read_dir(place.0.path()).unwrap())
        .map(|entry| entry.unwrap().file_name())
        .collect();
    names.sort();
    assert_eq!(names, ["database.sqlite", "lock"]);
    let stored = rows(&place.open(), "rows").get("key").unwrap();
    assert_eq!(stored, Some("row".into()));
}

#[test]
fn wrong_files_refused() {
    let failure = |change: &dyn Fn(&Place)| {
        let place = Place::new();
        drop(place.open());
        change(&place);
        place.try_open().unwrap_err().kind()
    };
    let set = |sql: &'static str| move |place: &Place| place.plain().execute_batch(sql).unwrap();
    let header = |offset: usize, byte: u8| {
        move |place: &Place| {
            let mut bytes = std::fs::read(place.file("database.sqlite")).unwrap();
            bytes[offset] = byte;
            std::fs::write(place.file("database.sqlite"), bytes).unwrap();
        }
    };
    let newer = failure(&set("PRAGMA user_version=2"));
    assert_eq!(newer, ErrorKind::Unsupported);
    // The number of the file format that SQLite itself counts.
    assert_eq!(failure(&header(19, 3)), ErrorKind::Unsupported);
    // A newer format that this version could read but not write.
    assert_eq!(failure(&header(18, 3)), ErrorKind::Unsupported);
    let negative = failure(&set("UPDATE database SET sequence=-1"));
    assert_eq!(negative, ErrorKind::Damaged);
    let negative = failure(&set("INSERT INTO keyspaces VALUES(-1, 'rows', 'rows', 0)"));
    assert_eq!(negative, ErrorKind::Damaged);
    assert_eq!(failure(&header(0, b'x')), ErrorKind::Damaged);
    let other = failure(&set("PRAGMA application_id=7"));
    assert_eq!(other, ErrorKind::Damaged);
    assert_eq!(failure(&set("DROP TABLE keyspaces")), ErrorKind::Damaged);
    let empty = failure(&|place: &Place| {
        File::create(place.file("database.sqlite")).unwrap();
    });
    assert_eq!(empty, ErrorKind::Damaged);
    for log in ["database.sqlite-wal", "database.sqlite-journal"] {
        let lost = failure(&|place: &Place| {
            std::fs::rename(place.file("database.sqlite"), place.file(log)).unwrap();
        });
        assert_eq!(lost, ErrorKind::Damaged, "{log}");
    }
}

/// A changed byte is an error for whoever reads it and for nobody else.
#[test]
fn changed_byte_noticed() {
    let place = Place::new();
    let database = place.open();
    let table = rows(&database, "rows");
    table.insert("large", vec![0xA7_u8; 20_000]).unwrap();
    table.insert("small", vec![0xB3_u8; 50]).unwrap();
    table.insert("whole", "row").unwrap();
    drop((table, database));
    let mut bytes = std::fs::read(place.file("database.sqlite")).unwrap();
    for (byte, length) in [(0xA7, 1_000), (0xB3, 50)] {
        let at = (bytes.windows(length)).position(|part| part.iter().all(|found| *found == byte));
        bytes[at.unwrap() + length / 2] ^= 1;
    }
    std::fs::write(place.file("database.sqlite"), bytes).unwrap();
    let database = place.open();
    let table = rows(&database, "rows");
    for key in ["large", "small"] {
        assert_eq!(table.get(key).unwrap_err().kind(), ErrorKind::Damaged);
    }
    assert_eq!(table.get("whole").unwrap(), Some("row".into()));
    let large = || table.range("large"..="large").next().unwrap();
    assert_eq!(large().key().unwrap(), "large".into());
    assert_eq!(large().value().unwrap_err().kind(), ErrorKind::Damaged);
    let small = table.range("small"..).next().unwrap();
    assert_eq!(small.key().unwrap_err().kind(), ErrorKind::Damaged);
}

/// Frames that cannot be read stand for a disk that lost them. No commit may follow, and the
/// log stays as it is.
#[test]
fn failed_copy_refuses() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put(&adapter, &table, 1, vec![1]).unwrap();
    let log = place.file("database.sqlite-wal");
    let handle = File::options().write(true).open(&log).unwrap();
    handle.set_len(0).unwrap();
    let failed = adapter.trim_journal().unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Io);
    assert!(adapter.is_refused(), "known without another write");
    let refused = put(&adapter, &table, 2, vec![2]).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Refused);
    for durability in [Durability::Buffer, Durability::SyncAll] {
        let refused = adapter.sync(durability).unwrap_err();
        assert_eq!(refused.kind(), ErrorKind::Refused);
    }
    drop((table, adapter));
    assert!(log.exists());
}

/// A full disk changes nothing, and writes go on once there is space.
#[test]
fn full_disk_recovers() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let allow = |pages: i64| {
        let turn = adapter.0.journal.writer().unwrap();
        let set = |_: &rusqlite::Row<'_>| Ok(());
        (turn.connection().pragma(None, "max_page_count", pages, set)).unwrap();
    };
    allow(20);
    let before = adapter.sequence().unwrap();
    let failed = put(&adapter, &table, 1, vec![1; 500_000]).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::OutOfSpace);
    assert!(failed.is_unapplied());
    assert_eq!(adapter.sequence().unwrap(), before);
    assert!(!table.contains_key(&1_u32.to_be_bytes()).unwrap());
    allow(1_000_000);
    put(&adapter, &table, 1, vec![1; 500_000]).unwrap();
    let stored = table.size_of(&1_u32.to_be_bytes()).unwrap();
    assert_eq!(stored, Some(500_000));
    assert_eq!(adapter.sequence().unwrap(), before + 1);
}

/// A close waits for a connection that a read has in hand, so that no file stays open.
#[test]
fn close_awaits_reads() {
    let place = Place::new();
    let adapter = place.adapter();
    let idle = adapter.0.pool.take().unwrap();
    std::thread::scope(|scope| {
        // It ends also after a failed check.
        let idle = idle;
        let closing = scope.spawn(|| Engine::close(&adapter));
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(!closing.is_finished());
        drop(idle);
        closing.join().unwrap().unwrap();
    });
    let refused = adapter.0.pool.take().map(drop).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Closed);
}

/// SQLite ends the transaction of a snapshot after some errors. Later rows must not appear.
#[test]
fn ended_snapshot_fails() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put(&adapter, &table, 1, vec![1]).unwrap();
    let snapshot = adapter.snapshot().unwrap();
    let end = |connection: &Connection| run(connection, "ROLLBACK");
    snapshot.read_table(&table.info, (), end).unwrap();
    put(&adapter, &table, 1, vec![2]).unwrap();
    let failed = Reader::get(&snapshot, &table, &1_u32.to_be_bytes()).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Io);
}

/// What only the write log knows refuses everything, before a conflict is looked for.
#[test]
fn broken_log_refuses() {
    let place = Place::new();
    let database = place.open();
    let table = rows(&database, "rows");
    let mut lost = database.transaction().unwrap();
    assert_eq!(lost.get(&table, "key").unwrap(), None);
    lost.insert(&table, "mine", "row");
    table.insert("key", "row").unwrap();
    let AnyKeyspace::Sqlite(rows) = table.owned_by(database.id()).unwrap() else {
        panic!("another database");
    };
    let broken = std::io::Error::other("injected by the test");
    rows.state.journal.fail(broken.into());
    assert_eq!(lost.commit().unwrap_err().kind(), ErrorKind::Refused);
    let created = database.keyspace("new", KeyspaceOptions::default());
    assert_eq!(created.unwrap_err().kind(), ErrorKind::Refused);
    assert_eq!(database.keyspace_names().unwrap(), ["rows"]);
}

#[cfg(unix)]
const FOREIGN_FILE: &str = "COMMONSTORAGE_FOREIGN_FILE";

/// Another program cannot open the file of an open database, also not to read it.
#[cfg(unix)]
#[test]
fn other_process_locked() {
    let place = Place::new();
    let database = place.open();
    rows(&database, "rows").insert("key", "row").unwrap();
    // A copy of this process would copy its locks, so the other one is started anew.
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "sqlite::tests::foreign_open_fails", "--ignored"])
        .env(FOREIGN_FILE, place.file("database.sqlite"))
        .output()
        .unwrap();
    let report = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{report}");
    assert!(report.contains("1 passed"), "{report}");
}

#[cfg(unix)]
#[test]
#[ignore = "other_process_locked runs it in a process of its own"]
fn foreign_open_fails() {
    let file = std::env::var_os(FOREIGN_FILE).expect("the file of an open database");
    let connection = Connection::open(file).unwrap();
    connection.busy_timeout(std::time::Duration::ZERO).unwrap();
    let read = connection.query_row("SELECT sequence FROM database", [], |_| Ok(()));
    let code = read.unwrap_err().sqlite_error_code();
    assert_eq!(code, Some(rusqlite::ErrorCode::DatabaseBusy));
}
