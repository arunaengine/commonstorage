// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the contract leaves open: the stored layout, the log, free space, damage and the lock.

use std::collections::VecDeque;
use std::fs::File;
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};

use byteview::ByteView;
use rusqlite::Connection;

use crate::buffered::Applier;
use crate::engine::{AnyKeyspace, Engine, KeyBounds, Reader, Table, Writer};
use crate::gate::PAUSE;
use crate::sqlite::pool::{SqliteSnapshot, run};
use crate::sqlite::table::{SqliteTable, checksum};
use crate::sqlite::{Sqlite, blocks};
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
    let mut batch = adapter.batch()?;
    batch.write(table, key.to_be_bytes().into(), Some(value.into()));
    let writes = &mut [batch.into_writes()];
    adapter.apply(writes, Durability::Buffer).map(drop)
}

fn remove(adapter: &Sqlite, table: &SqliteTable, key: u32) {
    let mut batch = adapter.batch().unwrap();
    batch.write(table, key.to_be_bytes().into(), None);
    let writes = &mut [batch.into_writes()];
    adapter.apply(writes, Durability::Buffer).unwrap();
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
    assert_eq!(number("user_version"), 2);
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
    // A closed file has all rows in their tables. The blocks of an open one look like this.
    let blocks = plain.query_row("SELECT count(*) FROM log", [], |row| row.get::<_, i64>(0));
    assert_eq!(blocks.unwrap(), 0);
    let adapter = Place::new().adapter();
    let table = table(&adapter);
    let mut batch = adapter.batch().unwrap();
    batch.write(&table, "key".into(), Some("value".into()));
    batch.write(&table, "old".into(), None);
    let block = blocks::encode(&[batch.into_writes()]).remove(0);
    let rows = b"\x01\0\0\0\0\0\0\0\x02\0\0\0\x03\0\x05\0\0\0keyvalue\x03\0\xff\xff\xff\xffold";
    assert_eq!(block[8..], *rows);
    assert_eq!(block[..8], xxhash_rust::xxh3::xxh3_64(rows).to_le_bytes());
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

/// Rows that have left memory are read from their tables, and a snapshot from before they were
/// moved goes on to show the older ones.
#[test]
fn moved_rows_shown() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let value = |snapshot: &SqliteSnapshot, key: u32| {
        let stored = Reader::get(snapshot, &table, &key.to_be_bytes()).unwrap();
        stored.map(|stored| (stored[0], stored.len()))
    };
    let mut open = VecDeque::new();
    let mut moves = 0;
    for round in 0..90_u8 {
        for key in 0..50 {
            put(&adapter, &table, key * 3 % 50, vec![round; 500]).unwrap();
        }
        remove(&adapter, &table, u32::from(round % 50));
        let snapshot = adapter.snapshot().unwrap();
        let before = open
            .back()
            .map(|(_, open): &(_, SqliteSnapshot)| open.moved());
        moves += u32::from(before.is_some_and(|before| before < snapshot.moved()));
        open.push_back((round, snapshot));
        open.drain(..open.len().saturating_sub(6));
        for (shown, snapshot) in &open {
            let expected = |key: u32| (key != u32::from(*shown % 50)).then_some((*shown, 500));
            for key in 0..50 {
                assert_eq!(value(snapshot, key), expected(key), "{key} after {shown}");
            }
            assert_eq!(snapshot.range(&table, ALL).count(), 49);
            assert_eq!(snapshot.range(&table, ALL).rev().count(), 49);
        }
    }
    assert!(moves > 2, "{moves} moves");
}

/// A crash at any point between a commit and the move of its rows loses none of them, and brings
/// back none that a later commit has replaced or removed.
#[test]
fn crashes_beside_moves() {
    let place = Place::new();
    let adapter = place.adapter();
    let (first, second) = (
        table(&adapter),
        adapter.open_keyspace("more", &Default::default()),
    );
    let second = second.unwrap();
    for number in 0..600_u32 {
        let mut batch = adapter.batch().unwrap();
        for row in 0..8 {
            let key = (number * 7 + row * 40) % 320;
            let value = (row % 5 > 0).then(|| vec![number as u8; 300 + number as usize].into());
            batch.write(&first, key.to_be_bytes().into(), value.clone());
            batch.write(&second, key.to_be_bytes().into(), value);
        }
        let writes = &mut [batch.into_writes()];
        adapter.apply(writes, Durability::Buffer).unwrap();
        if number == 300 {
            second.clear().unwrap();
        }
        if number % 23 != 0 && number != 300 {
            continue;
        }
        // The thread of the log would change the file while it is copied.
        adapter.0.journal.wait_idle();
        let crashed = Place::new();
        for name in ["database.sqlite", "database.sqlite-wal"] {
            std::fs::copy(place.file(name), crashed.file(name)).unwrap();
        }
        let survivor = crashed.adapter();
        assert_eq!(survivor.sequence().unwrap(), adapter.sequence().unwrap());
        for name in ["rows", "more"] {
            let rows = |adapter: &Sqlite| -> Vec<_> {
                let table = adapter.open_keyspace(name, &KeyspaceOptions::default());
                let rows = table.unwrap().range(ALL);
                rows.map(|row| row.into_inner().unwrap()).collect()
            };
            assert!(rows(&survivor) == rows(&adapter), "{name} after {number}");
        }
    }
    let moved = adapter.snapshot().unwrap().moved();
    assert!(moved > 400, "rows of {moved} commits were moved");
}

/// A file without blocks, as an older version wrote it, opens with its rows and its number.
#[test]
fn first_layout_opens() {
    let place = Place::new();
    let database = place.open();
    rows(&database, "rows").insert("key", "row").unwrap();
    let last = database.sequence().unwrap();
    drop(database);
    let older = "DROP TABLE log; PRAGMA user_version=1";
    place.plain().execute_batch(older).unwrap();
    for _ in 0..2 {
        let database = place.open();
        assert_eq!(database.sequence().unwrap(), last);
        assert_eq!(
            rows(&database, "rows").get("key").unwrap(),
            Some("row".into())
        );
    }
}

/// Blocks that do not fit together are an error and never a wrong row.
#[test]
fn damaged_blocks_noticed() {
    let place = Place::new();
    drop(rows(&place.open(), "rows"));
    let block = |change: &dyn Fn(&mut Vec<u8>)| {
        let mut rows = b"\x01\0\0\0\0\0\0\0\x01\0\0\0\x03\0\x05\0\0\0keyvalue".to_vec();
        change(&mut rows);
        let checksum = xxhash_rust::xxh3::xxh3_64(&rows).to_le_bytes();
        [&checksum[..], &rows].concat()
    };
    let store = |block: Vec<u8>| {
        let plain = place.plain();
        plain.execute("DELETE FROM log", []).unwrap();
        let sql = "INSERT INTO log(id,sequence,rows) VALUES(1,9,?1)";
        plain.execute(sql, [block]).unwrap();
        drop(plain);
        place.try_open().map(|database| {
            let stored = rows(&database, "rows").get("key").unwrap();
            assert_eq!(
                (stored, database.sequence().unwrap()),
                (Some("value".into()), 9)
            );
        })
    };
    let mut changed = block(&|_| {});
    changed[20] ^= 1;
    let short = block(&|rows| rows.truncate(20));
    let foreign = block(&|rows| rows[0] = 77);
    for wrong in [changed, short, foreign, Vec::new()] {
        assert_eq!(store(wrong).unwrap_err().kind(), ErrorKind::Damaged);
    }
    store(block(&|_| {})).unwrap();
}

/// A commit that is longer than one block is there as a whole after a crash. Long rows of two
/// keyspaces do not share a block either.
#[test]
fn long_commit_parts() {
    let place = Place::new();
    let adapter = place.adapter();
    let names = ["rows", "rows", "more"];
    let open = |adapter: &Sqlite, name| {
        let table = adapter.open_keyspace(name, &KeyspaceOptions::default());
        table.unwrap()
    };
    let mut batch = adapter.batch().unwrap();
    for (number, name) in (0..).zip(names) {
        let value = vec![number; 40 << 20];
        batch.write(&open(&adapter, name), [number].into(), Some(value.into()));
    }
    let writes = batch.into_writes();
    assert_eq!(blocks::encode(std::slice::from_ref(&writes)).len(), 3);
    adapter.apply(&mut [writes], Durability::Buffer).unwrap();
    adapter.0.journal.wait_idle();
    let crashed = Place::new();
    for name in ["database.sqlite", "database.sqlite-wal"] {
        std::fs::copy(place.file(name), crashed.file(name)).unwrap();
    }
    let survivor = crashed.adapter();
    for (number, name) in (0..).zip(names) {
        let stored = open(&survivor, name).get(&[number]).unwrap().unwrap();
        assert!(stored == vec![number; 40 << 20].into());
    }
}

/// Nobody finds the rows of a commit that failed, although the next one has the same number.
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
        "CREATE TEMP TRIGGER full AFTER INSERT ON log
         BEGIN SELECT RAISE(ABORT, 'injected by the test'); END",
    );
    put(&adapter, &table, 1, vec![1]).unwrap_err();
    on_writer("DROP TRIGGER full");
    assert_eq!(table.range(ALL).count(), 1);
    put(&adapter, &table, 2, vec![2]).unwrap();
    assert_eq!(table.get(&1_u32.to_be_bytes()).unwrap(), None);
    assert_eq!(table.range(ALL).count(), 2);
}

/// A scan that passes many removed rows lets them leave memory and their table early.
#[test]
fn removed_rows_leave() {
    let place = Place::new();
    // Its layers are so large that they do not end by themselves here.
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let table = table(&adapter);
    let first = || {
        let row = table.range(ALL).next().unwrap();
        u32::from_be_bytes(row.key().unwrap()[..].try_into().unwrap())
    };
    let moved = || adapter.snapshot().unwrap().moved();
    (0..4_000).for_each(|key| put(&adapter, &table, key, vec![1]).unwrap());
    let before = moved();
    (0..500).for_each(|key| remove(&adapter, &table, key));
    assert_eq!(first(), 500);
    (500..1_500).for_each(|key| remove(&adapter, &table, key));
    assert_eq!(moved(), before, "rows were moved early");
    assert_eq!(first(), 1_500);
    let enough = (0..20_000).find(|number| {
        put(&adapter, &table, 9_000 + number, vec![1; 100]).unwrap();
        moved() > before
    });
    enough.expect("the removed rows stay in memory");
    assert_eq!(first(), 1_500);
}

/// Writes one more row until the connection of `old` can show no new snapshot any more.
fn put_until_moved(adapter: &Sqlite, table: &SqliteTable, old: &SqliteSnapshot) {
    let first = adapter.sequence().unwrap() as u32;
    let moved = (first..first + 10_000).any(|key| {
        put(adapter, table, key, vec![1; 1_000]).unwrap();
        adapter.snapshot().unwrap().moved() > old.moved()
    });
    assert!(moved, "no rows were moved");
}

/// A snapshot that finds the connection it was to share too old takes another one, which may show
/// later rows than were there when the snapshot began. It shows all commits until then.
#[test]
fn late_connection_fits() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let empty = adapter.sequence().unwrap();
    let old = adapter.snapshot().unwrap();
    put_until_moved(&adapter, &table, &old);
    let (other, rows) = (adapter.clone(), table.clone());
    let hook = move || {
        let snapshot = other.snapshot().unwrap();
        put_until_moved(&other, &rows, &snapshot);
        // Its connection is the next one.
        drop(snapshot);
        drop(other.snapshot().unwrap());
    };
    PAUSE.set(Some(("shared", Box::new(hook))));
    let snapshot = SqliteSnapshot::begin(&adapter.0, old.shared()).unwrap();
    let expected = snapshot.sequence() - empty;
    assert_eq!(snapshot.range(&table, ALL).count() as u64, expected);
    assert_eq!(snapshot.sequence(), adapter.sequence().unwrap());
}

/// So many snapshots begin and end that they share connections, while the rows of older ones leave
/// memory. Nobody waits for ever, and each shows all rows of its state.
#[test]
fn snapshots_come_go() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let empty = adapter.sequence().unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let (ended_tx, ended) = mpsc::channel();
    // Threads that hang must fail the test and not hold it, so they are not joined.
    const READERS: usize = 6;
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    let most = cores.max(4) * 3 / READERS + 4;
    for _ in 0..READERS {
        let (adapter, table) = (adapter.clone(), table.clone());
        let (done, ended_tx) = (Arc::clone(&done), ended_tx.clone());
        std::thread::spawn(move || {
            let mut open = VecDeque::new();
            while !done.load(Ordering::Acquire) {
                let snapshot = adapter.snapshot().unwrap();
                let count = (snapshot.sequence() - empty) as u32;
                let last = |key: u32| Reader::get(&snapshot, &table, &key.to_be_bytes());
                assert_eq!(last(count).unwrap(), None);
                if let Some(key) = count.checked_sub(1) {
                    assert!(last(key).unwrap().is_some());
                    assert!(last(key / 2).unwrap().is_some());
                }
                open.push_back(snapshot);
                open.drain(..open.len().saturating_sub(most));
            }
            ended_tx.send(()).unwrap();
        });
    }
    let (writer, rows) = (adapter.clone(), table.clone());
    std::thread::spawn(move || {
        for key in 0..4_000 {
            put(&writer, &rows, key, vec![1; 1_000]).unwrap();
        }
        done.store(true, Ordering::Release);
        ended_tx.send(()).unwrap();
    });
    for _ in 0..=READERS {
        let ended = ended.recv_timeout(std::time::Duration::from_secs(60));
        ended.expect("a thread waits for ever or has failed");
    }
}

/// A compaction and a clear move all rows in parts, and commits go on between them. Snapshots from
/// before stay as they are, and the clear also removes what came in meanwhile.
#[test]
fn commits_beside_settling() {
    let place = Place::new();
    // Its layers are so large that no rows are moved by the commits.
    let adapter = Sqlite::open(place.0.path(), &OpenOptions::new()).unwrap();
    let (table, other) = (
        table(&adapter),
        adapter.open_keyspace("more", &Default::default()),
    );
    let other = other.unwrap();
    let value = |key: u32| vec![key as u8; 9_000];
    for clears in [false, true] {
        let mut batch = adapter.batch().unwrap();
        for key in 0..1_000_u32 {
            batch.write(&table, key.to_be_bytes().into(), Some(value(key).into()));
            batch.write(&other, key.to_be_bytes().into(), Some(value(key).into()));
        }
        adapter
            .apply(&mut [batch.into_writes()], Durability::Buffer)
            .unwrap();
        let before = adapter.snapshot().unwrap();
        let shown = before.range(&table, ALL).count();
        let (writer, rows) = (adapter.clone(), table.clone());
        let hook = move || {
            put(&writer, &rows, 5, vec![1]).unwrap();
            put(&writer, &rows, 7_000, vec![2]).unwrap();
        };
        PAUSE.set(Some(("settled", Box::new(hook))));
        match clears {
            true => table.clear().unwrap(),
            false => table.compact().unwrap(),
        }
        assert!(PAUSE.take().is_none(), "all rows were moved at once");
        assert_eq!(before.range(&table, ALL).count(), shown);
        let old = Reader::get(&before, &table, &5_u32.to_be_bytes()).unwrap();
        assert!(old == Some(value(5).into()));
        let stored = |key: u32| table.get(&key.to_be_bytes()).unwrap();
        let expected = if clears {
            [None, None, None]
        } else {
            [
                Some(vec![1].into()),
                Some(value(6).into()),
                Some(vec![2].into()),
            ]
        };
        assert!([stored(5), stored(6), stored(7_000)] == expected);
        assert_eq!(table.range(ALL).count(), if clears { 0 } else { 1_001 });
        assert_eq!(other.range(ALL).count(), 1_000);
    }
    // Without any row left to move, both end at once.
    adapter.open_keyspace("empty", &Default::default()).unwrap();
    table.compact().unwrap();
    table.clear().unwrap();
}

/// Whoever begins a snapshot while a clear becomes visible sees all rows or none.
#[test]
fn clear_seen_whole() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    (0..50).for_each(|key| put(&adapter, &table, key, vec![1]).unwrap());
    let before = adapter.sequence().unwrap();
    let (other, rows) = (adapter.clone(), table.clone());
    let (seen_tx, seen) = mpsc::channel();
    let hook = move || {
        std::thread::spawn(move || {
            let snapshot = other.snapshot().unwrap();
            let count = snapshot.range(&rows, ALL).count();
            seen_tx.send((snapshot.sequence(), count)).unwrap();
        });
        // Long enough for the reader, if it does not have to wait for this thread.
        std::thread::sleep(std::time::Duration::from_millis(200));
    };
    PAUSE.set(Some(("cleared", Box::new(hook))));
    table.clear().unwrap();
    let seen = seen.recv().unwrap();
    assert!([(before, 50), (before + 1, 0)].contains(&seen), "{seen:?}");
}

/// The file has a change whose log then turns out to be broken. Readers in the older state of the
/// file and in the present one agree about it: they see a clear, and no commit that has failed.
#[test]
fn broken_changes_agree() {
    type Change = fn(&Sqlite, &SqliteTable) -> Result<()>;
    let changes: [(Change, usize); 4] = [
        (|_, table| table.clear(), 0),
        (|adapter, table| put(adapter, table, 2, vec![2]), 1),
        (|adapter, _| adapter.0.journal.settle(), 1),
        (|adapter, _| adapter.0.journal.writer()?.settle(), 1),
    ];
    for (number, (change, count)) in changes.into_iter().enumerate() {
        let place = Place::new();
        let adapter = place.adapter();
        let table = table(&adapter);
        // The next commit moves this row.
        put(&adapter, &table, 1, vec![1; LIMIT as usize / 2]).unwrap();
        if count == 0 {
            adapter.0.journal.writer().unwrap().settle().unwrap();
        }
        let old = adapter.snapshot().unwrap();
        let journal = Arc::clone(&adapter.0.journal);
        let hook = move || {
            let broken = std::io::Error::other("injected by the test");
            journal.fail(broken.into());
        };
        PAUSE.set(Some(("committed", Box::new(hook))));
        assert_eq!(change(&adapter, &table).unwrap_err().kind(), ErrorKind::Io);
        // The first gets a new connection, and the second the one in the older state.
        let present = adapter.snapshot().unwrap();
        drop(old);
        let older = adapter.snapshot().unwrap();
        let found = [present, older].map(|snapshot| snapshot.range(&table, ALL).count());
        assert_eq!(found, [count; 2], "change {number}");
    }
}

/// Blocks leave the file as fast as large commits add some, also when rows were replaced, so that
/// few are left to move.
#[test]
fn replaced_blocks_leave() {
    let place = Place::new();
    let options = OpenOptions::new().journal_bytes(64 << 20);
    let adapter = Sqlite::open(place.0.path(), &options).unwrap();
    let table = table(&adapter);
    let mut moved = Vec::new();
    for bytes in [vec![1 << 20; 17], vec![9 << 20; 12]].concat() {
        put(&adapter, &table, 1, vec![1; bytes]).unwrap();
        let blocks = on_file(&adapter, |connection| {
            let sql = "SELECT sum(length(rows)) FROM log";
            Ok(connection.query_row(sql, [], |row| row.get::<_, i64>(0)))
        });
        let blocks = blocks.unwrap().unwrap().cast_unsigned();
        moved.push(blocks.saturating_sub(adapter.0.journal.recent.bytes()) >> 20);
    }
    // At times only the blocks of rows in memory are left.
    assert!(moved[23..].contains(&0), "{moved:?}");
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
    adapter.0.journal.wait_idle();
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

/// A snapshot is open whenever a commit begins, and yet the log starts again. The snapshots show
/// their own state all the same.
#[test]
fn restarts_beside_snapshots() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    // So many that the first is older than the rows of two layers.
    let mut open = VecDeque::new();
    let mut lengths = Vec::new();
    for number in 0..1_500 {
        put_long(&adapter, &table, number);
        open.push_back((number, adapter.snapshot().unwrap()));
        if open.len() > 80 {
            let (number, snapshot) = open.pop_front().unwrap();
            assert_shows(&snapshot, &table, number);
        }
        lengths.push(adapter.journal_bytes().unwrap());
    }
    let longest = lengths.iter().max().unwrap();
    assert!(*longest < 6 * LIMIT, "{longest} bytes");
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
    assert!(adapter.journal_bytes().unwrap() > 8 * LIMIT);
    assert_shows(&old, &table, 7);
    drop(old);
    adapter.0.journal.wait_idle();
    let last = adapter.snapshot().unwrap();
    put_long(&adapter, &table, 8);
    assert!(adapter.journal_bytes().unwrap() <= LIMIT);
    assert_shows(&last, &table, 999_u32);
}

/// The log starts again although a third of its limit is written during each copy, as on a disk
/// whose syncs take seconds.
#[test]
fn slow_copies_suffice() {
    /// Writes a third of the limit whenever this thread has copied the log.
    fn overtake(adapter: &Arc<Sqlite>, table: &SqliteTable) {
        let (writer, rows) = (Arc::clone(adapter), table.clone());
        let hook = move || {
            put(&writer, &rows, 0, vec![3; LIMIT as usize / 3]).unwrap();
            overtake(&writer, &rows);
        };
        PAUSE.set(Some(("copied", Box::new(hook))));
    }
    let place = Place::new();
    let adapter = Arc::new(place.adapter());
    let table = table(&adapter);
    // The copies are made here and not by the thread of the log.
    adapter.0.journal.stop();
    overtake(&adapter, &table);
    let mut lengths = Vec::new();
    for _ in 0..30 {
        // As beside a commit that is written during the copy, the log cannot start again then.
        let reader = adapter.snapshot().unwrap();
        adapter.0.journal.copy().unwrap();
        drop(reader);
        put(&adapter, &table, 1, vec![4; 100]).unwrap();
        lengths.push(adapter.0.journal.writer().unwrap().frames().unwrap());
    }
    PAUSE.set(None);
    let restarts = lengths.windows(2).filter(|pair| pair[1] < pair[0]);
    assert!(restarts.count() > 2, "{lengths:?}");
}

/// SQLite notes four places in the log where readers are. With several readers at each of them, one
/// copy still gets past all, and the log starts again beside them.
#[test]
fn crowded_places_passed() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    adapter.0.journal.stop();
    for number in 0..5 {
        put(&adapter, &table, number, vec![1; LIMIT as usize / 4]).unwrap();
    }
    let mut open = Vec::new();
    for number in 0..4_u32 {
        put(&adapter, &table, 9, vec![number as u8; 100]).unwrap();
        for _ in 0..2 {
            open.push((number, adapter.snapshot().unwrap()));
        }
    }
    put(&adapter, &table, 5, vec![1; LIMIT as usize / 3]).unwrap();
    let frames = || adapter.0.journal.writer().unwrap().frames().unwrap();
    let before = frames();
    adapter.0.journal.copy().unwrap();
    put(&adapter, &table, 6, vec![2; 100]).unwrap();
    assert!(frames() < before, "{} after {before} frames", frames());
    for (number, snapshot) in &open {
        let stored = Reader::get(snapshot, &table, &9_u32.to_be_bytes()).unwrap();
        assert!(stored.unwrap() == vec![*number as u8; 100].into());
    }
}

/// A reader that is just ending while a commit wants to start the log again delays that by moments
/// and does not prevent it.
#[test]
fn ending_reader_awaited() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let journal = &adapter.0.journal;
    journal.stop();
    for number in 0..5 {
        put(&adapter, &table, number, vec![1; LIMIT as usize / 4]).unwrap();
    }
    let reader = adapter.0.pool.take().unwrap().connection;
    run(&reader, "BEGIN").unwrap();
    crate::sqlite::pool::read_sequence(&reader).unwrap();
    put(&adapter, &table, 9, vec![2; 100]).unwrap();
    journal.copy().unwrap();
    let frames = || journal.writer().unwrap().frames().unwrap();
    let before = frames();
    PAUSE.set(Some((
        "blocked",
        Box::new(move || run(&reader, "COMMIT").unwrap()),
    )));
    put(&adapter, &table, 9, vec![3; 100]).unwrap();
    assert!(
        PAUSE.take().is_none(),
        "the reader was not in the way at all"
    );
    assert!(frames() < before, "{} after {before} frames", frames());
}

/// A copy that ends after a commit has started the log again does not let the next commit do so once
/// more, which would sync the files for nothing.
#[test]
fn restarts_only_once() {
    let place = Place::new();
    let adapter = Arc::new(place.adapter());
    let table = table(&adapter);
    adapter.0.journal.stop();
    for number in 0..5 {
        put(&adapter, &table, number, vec![1; LIMIT as usize / 4]).unwrap();
    }
    adapter.0.journal.copy().unwrap();
    let (writer, rows) = (Arc::clone(&adapter), table.clone());
    let hook = move || put(&writer, &rows, 9, vec![2; 100]).unwrap();
    PAUSE.set(Some(("copied", Box::new(hook))));
    adapter.0.journal.copy().unwrap();
    assert!(PAUSE.take().is_none(), "nothing was written meanwhile");
    let frames = adapter.0.journal.writer().unwrap().frames().unwrap();
    assert!(frames < 100, "the log has {frames} frames");
    PAUSE.set(Some(("starting", Box::new(|| panic!("started once more")))));
    put(&adapter, &table, 9, vec![3; 100]).unwrap();
    PAUSE.set(None);
}

/// The file of a long log that has started again is cut in steps while commits go on. None of them
/// is lost, also not by a crash.
#[test]
fn long_log_cut() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    let old = adapter.snapshot().unwrap();
    for number in 0..2_000 {
        put(&adapter, &table, number % 300, vec![1; 8_000]).unwrap();
    }
    let longest = adapter.journal_bytes().unwrap();
    assert!(longest > 10 * LIMIT, "{longest} bytes");
    drop(old);
    let mut lengths = vec![longest];
    for number in 0..4_000 {
        put(&adapter, &table, 300 + number % 200, vec![2; 8_000]).unwrap();
        lengths.push(adapter.journal_bytes().unwrap());
        let shorter = lengths.windows(2).filter(|pair| pair[1] < pair[0]).count();
        if number % 200 != 0 && shorter < 8 {
            continue;
        }
        adapter.0.journal.wait_idle();
        let crashed = Place::new();
        for name in ["database.sqlite", "database.sqlite-wal"] {
            std::fs::copy(place.file(name), crashed.file(name)).unwrap();
        }
        let survivor = crashed.adapter();
        assert_eq!(survivor.sequence().unwrap(), adapter.sequence().unwrap());
        let rows = survivor.open_keyspace("rows", &KeyspaceOptions::default());
        assert_eq!(rows.unwrap().range(ALL).count(), table.range(ALL).count());
        if shorter >= 8 {
            break;
        }
    }
    let shorter = lengths.windows(2).filter(|pair| pair[1] < pair[0]);
    assert!(shorter.count() >= 8, "the file was not cut in steps");
}

/// Readers beside commits, moves of their rows and restarts of the log see whole commits only, and
/// the same ones as long as their snapshot is open. So many are open that they share connections.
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
        for _ in 0..8 {
            scope.spawn(|| {
                let mut open = VecDeque::new();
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
                    last.clone_from(&first);
                    open.push_back((snapshot, first));
                    if open.len() > 12 {
                        let (snapshot, first) = open.pop_front().unwrap();
                        assert!(shown(&snapshot) == first);
                    }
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
    let base = adapter.snapshot().unwrap().moved();
    for number in 1..100 {
        put(&adapter, &table, 1, vec![number]).unwrap();
        let snapshot = adapter.snapshot().unwrap();
        assert_eq!(snapshot.moved(), base, "the state is another");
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
    let newer = failure(&set("PRAGMA user_version=3"));
    assert_eq!(newer, ErrorKind::Unsupported);
    // The number of the file format that SQLite itself counts.
    assert_eq!(failure(&header(19, 3)), ErrorKind::Unsupported);
    // A newer format that this version could read but not write.
    assert_eq!(failure(&header(18, 3)), ErrorKind::Unsupported);
    // The log is cut at whole pages, so all of them need the size that is written here.
    let resized = "PRAGMA journal_mode=DELETE; PRAGMA page_size=8192; VACUUM";
    assert_eq!(failure(&set(resized)), ErrorKind::Unsupported);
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
        // The block of the commit has left another copy on free pages.
        let mut places = Vec::new();
        for (at, part) in bytes.windows(length).enumerate() {
            if part.iter().all(|found| *found == byte) {
                places.push(at + length / 2);
            }
        }
        assert!(!places.is_empty());
        places.into_iter().for_each(|place| bytes[place] = byte ^ 1);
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

/// A close also waits for a connection that is just being opened.
#[test]
fn close_awaits_opening() {
    let place = Place::new();
    let adapter = place.adapter();
    let closer = adapter.clone();
    let (first_tx, first) = mpsc::channel();
    let hook = move || {
        let (seen_tx, seen) = mpsc::channel();
        let closing = std::thread::spawn(move || {
            let waits_tx = seen_tx.clone();
            let waits = move || waits_tx.send("waits").unwrap();
            PAUSE.set(Some(("waiting", Box::new(waits))));
            Engine::close(&closer).unwrap();
            let _ = seen_tx.send("closed");
        });
        first_tx.send((seen.recv().unwrap(), closing)).unwrap();
    };
    PAUSE.set(Some(("opening", Box::new(hook))));
    let refused = adapter.0.pool.take().map(drop).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::Closed);
    let (first, closing) = first.try_recv().unwrap();
    closing.join().unwrap();
    assert_eq!(first, "waits");
}

/// A close that cannot move the last rows tells it, frees the folder all the same and loses none.
#[test]
fn failed_close_told() {
    let place = Place::new();
    let adapter = place.adapter();
    let rows = table(&adapter);
    put(&adapter, &rows, 1, vec![1; 100_000]).unwrap();
    let turn = adapter.0.journal.writer().unwrap();
    // The file keeps the pages that it has, and cannot get more.
    let set = |_: &rusqlite::Row<'_>| Ok(());
    (turn.connection().pragma(None, "max_page_count", 1, set)).unwrap();
    drop(turn);
    let failed = Engine::close(&adapter).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::OutOfSpace);
    let next = place.adapter();
    let stored = table(&next).size_of(&1_u32.to_be_bytes()).unwrap();
    assert_eq!(stored, Some(100_000));
}

/// A close tells of a sync that fails after its own, also of one that still runs beside it.
#[test]
fn late_failure_told() {
    let broken = || std::io::Error::other("injected by the test").into();
    let (before, beside) = (Place::new(), Place::new());
    let adapter = before.adapter();
    adapter.0.journal.fail(broken());
    assert_eq!(adapter.0.close().unwrap_err().kind(), ErrorKind::Refused);

    let adapter = beside.adapter();
    let journal = Arc::clone(&adapter.0.journal);
    let (copied_tx, copied) = mpsc::channel();
    let (closing_tx, closing) = mpsc::channel();
    let copy = std::thread::spawn(move || {
        let failing = Arc::clone(&journal);
        let hook = move || {
            copied_tx.send(()).unwrap();
            closing.recv().unwrap();
            failing.fail(broken());
        };
        PAUSE.set(Some(("copied", Box::new(hook))));
        let _ = journal.copy();
    });
    copied.recv().unwrap();
    let hook = move || closing_tx.send(()).unwrap();
    PAUSE.set(Some(("closing", Box::new(hook))));
    let failed = Engine::close(&adapter).unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Refused);
    copy.join().unwrap();
}

/// A close tells when it cannot copy the end of the log, and the next open finds all rows there.
#[test]
fn last_copy_told() {
    let place = Place::new();
    let adapter = place.adapter();
    put(&adapter, &table(&adapter), 1, vec![7; 9]).unwrap();
    let writer = adapter.0.journal.writer().unwrap();
    let interrupt = writer.connection().get_interrupt_handle();
    drop(writer);
    let hook = move || interrupt.interrupt();
    PAUSE.set(Some(("copying last", Box::new(hook))));
    Engine::close(&adapter).unwrap_err();
    let found = rows(&place.open(), "rows").get(1_u32.to_be_bytes());
    assert_eq!(found.unwrap().as_deref(), Some(&[7; 9][..]));
}

/// No other process may open the file before the last connection of a close is gone.
#[cfg(target_os = "linux")]
#[test]
fn close_keeps_lock() {
    use std::os::unix::fs::MetadataExt;
    let place = Place::new();
    let adapter = place.adapter();
    let inode = place.file("database.sqlite").metadata().unwrap().ino();
    let locked = move || {
        let locks = std::fs::read_to_string("/proc/locks").unwrap();
        locks.contains(&format!(":{inode} "))
    };
    assert!(locked());
    let (told, seen) = mpsc::channel();
    let hook = move || told.send(locked()).unwrap();
    PAUSE.set(Some(("copying last", Box::new(hook))));
    Engine::close(&adapter).unwrap();
    assert!(seen.recv().unwrap());
}

/// The thread of the log owns no reader while it lets them go on. The database would end with the
/// last one, and that waits for this thread.
#[test]
fn renewal_owns_nothing() {
    let place = Place::new();
    let adapter = place.adapter();
    let pool = Arc::clone(&adapter.0.pool);
    let state = Arc::downgrade(&adapter.0);
    let snapshot = adapter.snapshot().unwrap();
    let (left_tx, left) = mpsc::channel();
    let hook = move || {
        drop((snapshot, adapter));
        left_tx.send(state.strong_count()).unwrap();
    };
    PAUSE.set(Some(("renewing", Box::new(hook))));
    pool.renew(0);
    assert_eq!(left.try_recv().unwrap(), 0);
}

/// SQLite ends the transaction of a snapshot after some errors. Later rows must not appear.
#[test]
fn ended_snapshot_fails() {
    let place = Place::new();
    let adapter = place.adapter();
    let table = table(&adapter);
    put(&adapter, &table, 1, vec![1]).unwrap();
    // Rows in memory would be found without the connection.
    adapter.0.journal.writer().unwrap().settle().unwrap();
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
