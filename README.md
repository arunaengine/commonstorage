# commonstorage

One small interface for an ordered key-value database, used by Irokle, Craqle and Aruna. A caller holds a `Database`,
a `Keyspace`, a `Snapshot`, a `WriteBatch` or a `WriteTransaction` and never learns which database is behind it.

| Feature | Database |
| --- | --- |
| always | rows in memory, for tests |
| `fjall` | Fjall, a log-structured tree |
| `sqlite` | SQLite, one file with a table per keyspace; its build needs a C compiler |

`tests/contract` runs the same tests against every adapter. A new adapter is one module behind one feature, one arm
in `src/engine.rs` and one line in that test suite.

# Contract

The words below bind every adapter. A caller may rely on them and on nothing else.

## Keys, values and keyspaces

- A key has 1 to 65,535 bytes. A value has up to 999,000,000 bytes. A commit with a row outside these limits fails
  with `Invalid`.
- Keys compare as unsigned bytes. A shorter key comes before a longer key it is a prefix of.
- A keyspace has a name of 1 to 255 bytes. Keyspaces are created when first opened and share commits and snapshots.
- A handle of another database is refused with `Invalid`.
- A keyspace may be opened or created at any time and from any thread. A snapshot or transaction that is older than the
  keyspace reads it as empty.

## Folder and lock

- A durable database lives in one folder. Opening creates the folder and its parents. The folder may hold other files,
  which the database neither reads nor changes nor counts in `disk_bytes`.
- One folder is open at most once, also within one process. A second open fails with `Locked`.
- A folder with the files of two databases is refused with `Mismatch`.
- A database opened with `read_only` refuses every change with `Invalid`. Opening it may still finish what a crash left,
  so its files can change while its rows do not.

## Reads

- A `Snapshot` holds exactly the commits that were visible when it was opened, over all keyspaces. Later commits,
  deletes and compactions never change it. It may be cloned and used by several threads. Opening one never waits for
  a commit that is being written to disk.
- A commit that has returned is part of every snapshot opened afterwards.
- A range reads lazily, forwards and backwards, and both ends may be read in turn. Every row comes at most once.
  An empty or inverted range has no rows. After an error a caller must stop: what the range returns then is not
  complete.
- A range keeps its state alive by itself. The snapshot and the transaction it came from may be dropped.
- A read or range on a `Keyspace` sees at least every commit that was visible when it began. It may also see rows of
  commits that become visible later, one by one. Rows that must fit together are read from one snapshot. In a database
  opened with `transactions(false)` the rows of one commit appear in the order they were written.
- Values are not copied on the way to the caller when the database can lend them.

## Commits

- A `WriteBatch` or `WriteTransaction` changes all its rows in all its keyspaces, or none. Within one commit the last
  write to a key wins.
- A commit names its `Durability`. Readers see it as a whole, and only after it reached that durability.
- Commits have one order. Each visible commit raises `sequence` by at least one. Upkeep may raise it too, so only an
  unchanged number says something: nothing was committed. After a reopen it is not below the number of any commit whose
  rows are still there.
- `clear` removes every row of a keyspace at once and takes its place in the order of commits with `Buffer`. Snapshots
  and transactions opened before keep the rows. No transaction conflicts with it. A power loss before the next sync may
  leave a part of the rows, so clear only what can be built again.
- `compact`, `flush`, `release_journal` and `trim_journal` change no row and may run at any time. A transaction that
  read a whole keyspace may conflict with them and is then run again like after any conflict. `compact` works on
  one keyspace.
- `disk_bytes`, `journal_bytes` and `buffer_bytes` are cheap enough to be asked before every commit. The first two may
  wait for a commit that is being written to disk.

## Transactions

- A transaction reads the snapshot it began with and its own writes.
- A commit fails with `Conflict` if a key it read, or any key inside a range it asked for, was written by a commit
  that became visible after the transaction began. A range counts as a whole, also the part that was not read. Asking
  for a size or for an own write counts as a read.
- A write without a read never conflicts; the later commit wins. Transactions are therefore serializable in the order
  of their commits.
- A transaction without writes always commits.
- Batches count as writes in this check. A database opened with `transactions(false)` skips the bookkeeping and
  refuses to start a transaction.
- An open transaction holds back no other writer. Starting one may wait for a commit that is being written to disk,
  and so may starting a batch while transactions are on.
- Several threads may read in one transaction at the same time. It ends without a change when its last handle drops.

## Durability

| Value | A finished commit survives |
| --- | --- |
| `Buffer` | a crash of the process |
| `SyncData` | also a power loss |
| `SyncAll` | also a power loss, with all file metadata written |

- After a power loss the database holds all commits up to some point of their order and none after it, or opening it
  fails with `Damaged`. No commit is ever there in part. `clear` is the one exception.
- `Database::sync` brings every commit that was visible when it was called to the given durability. Callers that wait
  at the same time share one sync, and a sync that has nothing to do is skipped. A sync to `Buffer` always asks the
  database, so it tells whether writes are possible. It may wait for a sync that is running.
- A `Buffer` commit may already be on disk when it returns, or at any time later. Files that its rows refer to must be
  synced before it.

## Errors

| Kind | Meaning | A commit with this error |
| --- | --- | --- |
| `Locked` | another process or connection holds the database | changed nothing |
| `Conflict` | see above | changed nothing |
| `Refused` | an earlier commit, sync or background work failed | changed nothing |
| `Missing` | the database or keyspace does not exist | changed nothing |
| `Invalid` | the call breaks this contract | changed nothing |
| `Damaged` | stored bytes failed a check | unknown |
| `OutOfSpace` | the disk is full | unknown |
| `Io` | any other input or output failure | unknown |
| `Unsupported` | the files have a format this version cannot open | only when opening |
| `Mismatch` | the folder holds another database | only when opening |

- An adapter that knows that a failed commit changed nothing says so, whatever the kind. `Error::is_unapplied` tells it.
- "Unknown" means that the commit may be there after the database is reopened, as a whole or not at all.
- After a commit or sync with an unknown outcome the database refuses every later write with `Refused` until it is
  reopened. Reads go on. `Database::is_refused` tells it without a write. Upkeep that a
  caller asked for refuses nothing by itself when it fails.

## Hints

`OpenOptions` and `KeyspaceOptions` carry sizes, access patterns and compression. A database may ignore each of them,
and none ever changes a result. A stored keyspace keeps the options it was created with. `Database::strengths` says
what a database is good at, so that a caller can choose a strategy without asking for its name.
