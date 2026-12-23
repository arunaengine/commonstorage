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

The feature `tools` adds backups, copies between databases and exports for other programs, see [Tools](#tools).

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
  which the database neither reads nor changes nor counts in `disk_bytes`. `DatabaseKind::owns_file` tells its own files
  from others.
- One folder is open at most once, also within one process. A second open fails with `Locked`.
- A folder stays open until the last `Database`, `Keyspace`, batch, transaction and range of it is dropped. A `Snapshot`
  may keep it open too.
- `Database::close` ends that early, see [Closing](#closing).
- A folder with the files of two databases is refused with `Mismatch`.
- In the folder of a Fjall database every name must be UTF-8, and every name that ends in `.jnl` belongs to Fjall.
- A database opened with `read_only` refuses every change with `Invalid`. It is never created: a folder without a
  database fails with `Missing`. Opening it may still finish what a crash left, so its files can change while its rows
  do not.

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
  opened with `transactions(false)` the rows of one commit appear in the order they were written, and a key that one
  commit writes twice can be missing to such a read for a moment.
- Values are not copied on the way to the caller when the database can lend them.

## Commits

- A `WriteBatch` or `WriteTransaction` changes all its rows in all its keyspaces, or none. Within one commit the last
  write to a key wins.
- A commit names its `Durability`. Readers see it as a whole, and only after it reached that durability.
- Commits have one order. Each visible commit raises `sequence` by at least one. Upkeep may raise it too, so only an
  unchanged number says something: nothing was committed. After a reopen it is not below the number of any commit whose
  rows are still there.
- `Keyspace::commit_sorted` writes many rows of one keyspace, which come in the order of their keys, as one commit. It
  takes its place, conflicts and survives like any other, and it may be more durable than asked for.
- `clear` removes every row of a keyspace at once and takes its place in the order of commits with `Buffer`. Snapshots
  and transactions opened before keep the rows. No transaction conflicts with it. A power loss before the next sync may
  leave a part of the rows, so clear only what can be built again.
- `compact`, `flush`, `release_journal` and `trim_journal` change no row and may run at any time. No transaction
  conflicts with them. `compact` works on at least the one keyspace.
- `disk_bytes`, `journal_bytes` and `buffer_bytes` are cheap enough to be asked before every commit. The first two may
  wait for a commit that is being written to disk.

## Transactions

- A transaction reads the snapshot it began with and its own writes.
- A commit fails with `Conflict` if a key it read, or any key inside a range it asked for, was written by a commit
  that became visible after the transaction began. A range counts as a whole, also the part that was not read. Asking
  for a size or for an own write counts as a read.
- A write without a read never conflicts; the later commit wins. Transactions that write are therefore serializable in
  the order of their commits. `clear` is outside of this: a transaction that began before may still commit what it
  worked out from the removed rows, so a caller keeps both apart itself.
- A transaction without writes always commits.
- Batches count as writes in this check. A database opened with `transactions(false)` skips the bookkeeping and
  refuses to start a transaction.
- An open transaction holds back no other writer. Neither starting one nor starting a batch waits for a commit that is
  being written to disk.
- Several threads may read in one transaction at the same time. It ends without a change when its last handle drops.

## Joined commits

`Database::commit_joined` serves a caller that commits the transactions of many others. It works through its members in
their order and answers each of them, as if each had committed alone after the accepted ones before it.

- A member fails with `Conflict` if something it read was written by a commit after its snapshot or by an accepted
  member before it. Here that also holds for a member without writes, since it may still get some.
- `prepare` then gets the place of the member, a view and the member. The view shows the last commit with the rows of all
  accepted members before this one. Nothing is committed meanwhile, so what is read through it needs no check.
- `prepare` may add writes to the member. They count like its own, so whoever has read such a row conflicts with it. What
  it reads through the member itself is checked like the reads before. An error refuses the member.
- A refused member leaves nothing behind, and the others go on.
- All accepted members are one commit with the strongest durability that the call or one of them asks for. Of several
  writes to a key the last one wins. The commit is never split or tried again in parts, so all of them share its outcome:
  either nothing was changed, which `Error::is_unapplied` tells, or nobody knows.
- Any number of members of any size can be joined. Their rows are in memory and other commits wait until the call ends,
  so a caller sets a limit that suits it. `WriteTransaction::write_bytes` tells the size of a member.
- Commits, syncs and upkeep of the same database must not be called within `prepare`. They would wait for its end forever.

## Durability

| Value | A finished commit survives |
| --- | --- |
| `Buffer` | a crash of the process |
| `SyncData` | also a power loss |
| `SyncAll` | also a power loss, with all file metadata written |

- After a power loss the database holds all commits up to some point of their order and none after it, or opening it
  fails with `Damaged`. No commit is ever there in part. `clear` is the one exception.
- Commits with `SyncData` or `SyncAll` that wait at the same time share one sync as far as the database allows, and
  nobody waits for more to come. Each keeps its own outcome: the conflict of one leaves the others alone, and a sync that
  fails is reported to all that shared it. Commits with `Buffer` do not join them.
- `Database::sync` brings every commit that was visible when it was called to the given durability. Callers that wait
  at the same time for the same durability share one sync, and a sync that has nothing to do is skipped. A sync to `Buffer` always asks the
  database, so it tells whether writes are possible. It may wait for a sync that is running.
- A `Buffer` commit may already be on disk when it returns, or at any time later. Files that its rows refer to must be
  synced before it.

## Closing

`Database::close` ends a database for all its handles, whoever still has one, and frees its folder. When it returns, the
folder can be opened again, also in this process and while old clones, keyspaces, snapshots, transactions and ranges are
alive. They do no harm to the new database.

- It waits for a commit that runs, which ends with its own outcome, and for the turn of those that came before it. A
  commit that comes later or still waits then fails with `Closed` and has changed nothing.
- Then it syncs all commits, stops the threads of the database and closes its files.
- A read of a single row or of many keys that runs meanwhile is finished, and so is upkeep, which can take a while. A
  range gives the rows that it has read already and then the error `Closed` once. Values that were given out stay valid.
- Every later call fails with `Closed`, and `is_refused` is true. Calls that cannot fail give zero or what they knew.
- Another close waits for the first and returns the same. An error tells that the last commits with `Buffer` may not
  survive a power loss, or that the database has refused writes before. The folder is free all the same.
- It must not be called within the closure of `commit_joined`, where it would wait for its own commit.

## Errors

| Kind | Meaning | A commit with this error |
| --- | --- | --- |
| `Locked` | another process or connection holds the database | changed nothing |
| `Conflict` | see above | changed nothing |
| `Refused` | an earlier commit, sync or background work failed | changed nothing |
| `Missing` | the database or keyspace does not exist | changed nothing |
| `Invalid` | the call breaks this contract | changed nothing |
| `Closed` | the database was closed with `Database::close` | changed nothing |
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

## Rows, snapshots and write log of SQLite

- A commit writes its rows as one block, whichever keyspaces they belong to, and keeps them in memory. Later commits move
  them into their tables, many at once in the order of their keys. An open file therefore holds the last rows twice for a
  while, and it may take as many bytes more as `buffer_bytes` tells at most. The first layout of the file, which had no
  blocks, is brought to the present one when it is opened.
- Rows gather in layers of a quarter of `journal_bytes`, which is 256 MiB unless it is set. Two layers are usual and four
  are the most, apart from what comes in while the first one is moved. `buffer_bytes` tells what they take. The larger a
  layer is, the more of its rows share a page of their table. With random keys and many rows a page is what a row costs, so
  more memory saves most of the work on the disk there.
- A closed file has all rows in their tables. A close moves the last ones, and after a crash the next open does, which can
  take some seconds. A `clear` and a `compact` move them too, in small parts between other commits.
- A snapshot or transaction reads through a connection of its own, which stays in its state and keeps its cache as long as the
  rows in memory complete it. If many are open, a further one shares the connection of another, and their reads take turns.
  So hundreds of open transactions need few connections.
- Rows are moved once no open snapshot is older than they are, or when memory is full. Until then every reader can go on to a
  later state of the file, and a log that has reached `journal_bytes` starts again from its beginning.
- Commits do not wait for snapshots. One that stays open while four layers fill up costs disk space and not time. The log
  grows until it ends. If the disk is too slow for all that is written, a log of three times its limit slows down commits
  by up to 80 milliseconds each.

## Known faults of Fjall 3.1.13

The adapter works around what it can. These cases remain:

- A row that is written with `Buffer` while its keyspace is flushed can reach the disk before the log. After a power loss
  in this moment a commit over several keyspaces may be there in part. Commits with `SyncData` or `SyncAll` are safe.
- If the disk fails while a database is opened that was cleared shortly before it closed, the cleared rows can come back.
- A database with more than 1,000 keyspaces can hang when it is opened.
- If about 1,000 commits go over the buffer limit of a keyspace during one long flush, Fjall's threads can end up waiting
  for each other, and no write ends any more. The adapter asks for at least four threads, so that this is unlikely.
- Fjall keeps all versions of a key in one table. If a key is replaced so often with very large values while a snapshot is
  open that they take about 100 GiB, Fjall may merge that table no more, and commits to the keyspace can wait forever.
- A merge that would write more than 4 GiB of index into one table panics, in a thread of Fjall or in one that commits.
  Fjall takes no more writes then, and the merge can come back after the database is reopened. That takes several hundred
  thousand keys of about 8 KiB that compress well, with small values.

## Hints

`OpenOptions` and `KeyspaceOptions` carry sizes, access patterns and compression. A database may ignore each of them,
and none ever changes a result. A stored keyspace keeps the options it was created with. `Database::strengths` says
what a database is good at, so that a caller can choose a strategy without asking for its name.

The adapter for Fjall also keeps the rows that were written last where a read finds them without a search, up to 64 MiB
or a quarter of `cache_bytes` if that is more. Each row that is written costs a little for it. A database that was
opened with `transactions(false)` does without.

Three uses decide more than any option:

- Many keys are cheapest in one `get_many`, which reads them from one state with one turn on a connection.
- A queue whose front is removed again and again should not be read from its beginning where `deletes_in_place` is false.
  Fjall passes every removed row, about half a microsecond each, until a compaction drops them. A scan that starts behind
  the last removed key passes none. If a queue cannot do that, it should have a keyspace of its own, which `compact`
  frees in some 10 milliseconds. SQLite passes only the rows that were removed by the last commits, and when a scan passes
  more than a thousand of them, they leave sooner.
- 20,000 rows or more of one keyspace, such as those of an index, belong into `commit_sorted`. Fjall writes them into tables
  of their own while other commits go on, and those then wait for a sync of these tables instead of for every row. For
  fewer rows, and in SQLite, it is the same as a batch with sorted rows, which is the cheapest way there.

# Tools

The feature `tools` adds the modules `backup`, `migrate`, `export` and `staging`. They use only the interface above, so
they work with every adapter and from each to each.

| Call | What it does |
| --- | --- |
| `backup::backup_database` | writes one snapshot of an open database to a stream |
| `backup::restore_database` | restores a backup into a new folder, as any kind of database |
| `backup::restore_rows` | restores a backup into an open database without rows |
| `backup::BackupWriter`, `backup::BackupReader` | write and read a backup of several databases, or of a folder with its files |
| `backup::consistent_snapshots` | opens snapshots of several databases that show one instant |
| `backup::RowWriter` | writes many rows in batches of bounded size |
| `migrate::migrate_database` | copies a closed database into a new folder, as any kind of database |
| `migrate::copy_database`, `copy_rows`, `count_rows`, `check_rows` | its steps, for a program that moves several databases together |
| `export::export_sqlite` | writes an open database as one SQLite file; needs the feature `sqlite` too |
| `export::export_lines`, `write_lines` | write an open database as JSON Lines to a file or a stream |
| `staging::Staging` | builds a folder beside its place and moves it there once it is complete |

## What is locked

- `migrate_database` opens its source with `read_only` and holds it until the end. A source in use fails with `Locked`,
  and nobody can open it meanwhile. Its rows stay as they are. Other files in its folder are not copied.
- `backup_database` and the exports take a `Database` that is open already. They read one snapshot and hold back no
  writer. Until they end, the database keeps the old rows and logs that the snapshot needs, so a busy one grows.

## What is kept and verified

- Both ways keep every keyspace, also an empty one, and every row. A copy also keeps the sequence: that of the target is
  not below that of the source, unless the source holds no rows. A backup holds no sequence, so a restored database counts from its own start.
- Neither keeps the options of a keyspace. `copy_database` and `migrate_database` let the caller create keyspaces with
  options first, and `restore_rows` takes a database that has them.
- A backup ends with the number of its keyspaces and rows and a BLAKE3 checksum over all names, keys and values. A backup
  that was cut, changed or extended is refused. Only the time in its header is not covered. A restore does not read the
  written rows again.
- A copy is closed, opened again and read in full. The number of rows and the hash of each keyspace must be those of the
  source, or it fails with `Damaged`.
- Version 1 of the backup format does not change, so old backups stay readable.
- `BackupReader::tree` puts files only below the folder it is given, which must be new or empty. It refuses absolute paths, `..`, on Windows also
  names of drives and streams, and a file that exists. `BackupWriter::tree` refuses links below the folder it reads. A
  link that is given as this folder is followed.

## What an export holds

- The stored bytes of every key and value. This crate does not know what they mean, so numbers and records of a program
  stay in its own encoding. `keyspaces` limits an export to the names a caller chooses.
- `export_sqlite` gives one file without others beside it. It has a table for each keyspace with the columns `key`,
  `value` and `checksum`, the table `keyspaces` with the name that belongs to each table, and an empty table `log`. Any SQLite program opens
  it. Its rows were compared like those of a copy.
- That file is a complete database: put it into an empty folder as `database.sqlite`, and open the folder or give it to
  `migrate_database`. It keeps empty keyspaces and the sequence. Rows that another program changes in it have no valid
  checksum any more.
- `export_lines` and `write_lines` give one JSON object per line. `{"keyspace":"name"}` begins a keyspace. A row has
  `keyspace`, `key` and `value` in lowercase hex, and `key_text` or `value_text` when the bytes are UTF-8 without control
  characters. There is no way back from lines.
- An export holds every secret that the rows hold. On Unix the file is readable for its owner only. On Windows it has the
  rights of its folder.

## What an error or a crash leaves behind

- Restores, moves and exports to a path need a target that does not exist in a folder that does. They build it in a folder
  `.unfinished-*` beside the target and sync it. Only then it gets the name of the target, and it replaces nothing. An
  error removes the unfinished folder. If that fails too, it stays.
- On Unix only its owner may enter the unfinished folder. On Windows it has the rights of the folder around it.
- After a crash the unfinished folder may stay as well. Delete it. A target that exists is complete; without one start again.
- If only the sync after the renaming fails, the call reports it although the target is there and complete. Windows has no
  such sync, so a power loss right after success may still take the name of the target.
- A file system that cannot refuse to replace a name, such as NFS, may replace an empty folder that appears under the name
  of the target in the last moment.
- `restore_rows`, `copy_rows` and `copy_database` write where the caller tells them. After an error the rows there are of
  no use.
