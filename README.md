# commonstorage

`commonstorage` is a small Rust interface to embedded, ordered key-value stores.
Use it to look up records by key, scan them in order and update several collections in one commit.
Reads and writes work the same way on Fjall (a log-structured tree written in Rust), SQLite and
an in-memory store for tests. Choose another tool if you need SQL over your own columns, several
processes sharing one database folder or a database server on the network.

## Saving and listing datasets

Suppose you want to find a dataset by ID and list a group's datasets in order of creation.
Keep two named collections of key-value pairs, each sorted by key. These are **keyspaces**.
`datasets` stores titles by ID. `by_group` lists IDs by group and creation time.

One transaction adds both entries. To list the titles for March, take a **snapshot** so both
reads see the database at the same instant.

```rust
use commonstorage::{Database, Readable, Result};

let db = Database::memory();
let datasets = db.keyspace("datasets", Default::default())?;
let by_group = db.keyspace("by_group", Default::default())?;

let mut transaction = db.transaction()?;
transaction.insert(&datasets, "d7", "Daily rainfall");
transaction.insert(&by_group, "north/2026-03-12T09:00Z/d7", "d7");
transaction.commit()?;

let snapshot = db.snapshot();
let march = snapshot.range(&by_group, "north/2026-03".."north/2026-04");
let ids = march.map(|row| row.value()).collect::<Result<Vec<_>>>()?;
let titles = snapshot.get_many(&datasets, &ids)?;
assert_eq!(titles, [Some("Daily rainfall".into())]);
# Ok::<(), commonstorage::Error>(())
```

To save the data on disk, enable `fjall`, import `commonstorage::DatabaseKind` and replace `Database::memory()`
with `Database::open(DatabaseKind::Fjall, "data", Default::default())?`. For SQLite, enable `sqlite` and
use `DatabaseKind::Sqlite`. Both take a folder path. The rest of the code stays the same.

### Building an index

The second keyspace is an index you maintain. Each key combines the group, creation time and ID.
The ID distinguishes datasets created at the same time. If a dataset changes groups, remove the old index entry
and insert the new one in the same transaction.

Keys sort byte by byte, so all keys starting with `north/2026-03` fall in one range. For a `u64`
timestamp, `seconds.to_be_bytes()` puts the most significant byte first. This big-endian encoding
preserves numeric order.

### Snapshots and conflicts

Even if someone changes the title of `d7` between the range read and `get_many`, the snapshot still
returns `Daily rainfall`. A transaction sees its starting snapshot plus its own writes.

At commit time, commonstorage checks the keys and ranges your transaction read. If another commit
wrote to any of them after you started, your writes fail with `ErrorKind::Conflict`.

For example, if two transactions both check that `d8` is free and then insert it, only the first
can commit. Retry in a fresh transaction, including the reads. If both had simply written `d8`,
the last write would win.

### Durability

On Fjall and SQLite, the default `Durability::Buffer` hands writes to the operating system.
They survive a program crash. If the power fails, you can lose recent writes. On
[Fjall 3.1.13](https://github.com/arunaengine/commonstorage/blob/main/CONTRACT.md#known-faults-of-fjall-3113),
a power failure during a flush can leave only part of a buffered commit across keyspaces.

With `db.transaction()?.durability(Durability::SyncData)`, the commit waits until the data can
survive a power failure. `SyncAll` also waits for all file metadata.

## How the databases store your data

**Fjall** gives each keyspace its own tree. Commits across trees go into Fjall's shared journal.

**SQLite** gives each keyspace a table with `key` as its primary key and two more columns, `value`
and `checksum`. The adapter uses SQLite transactions, write-ahead logging (WAL) and prepared statements
for lookups and range scans on the primary key.

The adapter first writes a commit to a `log` table, usually as one block. This table is separate
from SQLite's WAL. Readers see the new rows from memory until the adapter moves them into their
tables in batches, sorted by key. Deferring those table updates makes commits faster at the cost of
writing more data to disk.

SQL tools can show you the tables, but the title of `d7` is just a blob of bytes to SQLite.
The adapter doesn't map your fields to columns, index them in SQL or join tables. That's the trade-off
for one set of rules across both databases and copies you can compare row by row.

## Choosing a database

Start with Fjall. SQLite is a good fit when you want lower memory use and a single database file
in a familiar format. It works best on NVMe storage and uses extra files while open.

These measurements come from Aruna, a research data platform, on one machine with 14 threads.
Each dataset took a few dozen rows in one or more commits. Results will vary with your workload.

| Measurement | Fjall | SQLite |
| --- | ---: | ---: |
| New datasets per second | 1,500 | 1,000 |
| Bytes written to disk per dataset | 19 KB | 120 KB |
| Memory with 20,600 datasets | 842 MB | 656 MB |

## Backups, copies and exports

With `tools`, `backup::backup_database` writes a snapshot of a running database to a stream.
You can also export JSON Lines or a standalone SQLite file. Both backups and exports let writers continue.

To copy a closed Fjall database to a new SQLite folder, enable `tools`, `fjall` and `sqlite`.
This example uses `tempfile` for both folders.

```rust
# #[cfg(all(feature = "tools", feature = "fjall", feature = "sqlite"))]
# {
use commonstorage::{Database, DatabaseKind, migrate::migrate_database};

let root = tempfile::tempdir()?;
let source = root.path().join("fjall");
let target = root.path().join("sqlite");
let db = Database::open(DatabaseKind::Fjall, &source, Default::default())?;
db.keyspace("datasets", Default::default())?.insert("d7", "Daily rainfall")?;
db.close()?;

migrate_database(source, target, DatabaseKind::Sqlite, |_| Ok(()))?;
# }
# Ok::<(), commonstorage::Error>(())
```

`migrate_database` detects the source format and leaves the original in place. It reopens the copy,
reads it row by row and compares each keyspace's row count and hash with the source before giving the
copy its final name. If a crash leaves an `.unfinished-*` folder, see the
[recovery instructions](https://github.com/arunaengine/commonstorage/blob/main/CONTRACT.md#errors-and-crashes).

## Features and license

The in-memory store is always available. Cargo enables no features by default.

| Feature | Adds |
| --- | --- |
| `fjall` | Fjall, the default `DatabaseKind` |
| `sqlite` | Bundled SQLite, which needs a C compiler to build |
| `tools` | Backups, copies and exports. SQLite exports also need `sqlite`. |
| `test-hooks` | Simulated commit and sync failures for tests |

The crate requires Rust 1.97.1 or later. You can use it under either the MIT or Apache 2.0 license.

The [storage contract](https://github.com/arunaengine/commonstorage/blob/main/CONTRACT.md#contents) lists
the guarantees for each operation and [which errors mean a commit changed nothing](https://github.com/arunaengine/commonstorage/blob/main/CONTRACT.md#errors).
