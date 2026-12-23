// SPDX-License-Identifier: MIT OR Apache-2.0
//! Batches and transactions that wait in memory, and the log that orders their commits and finds
//! the reads that a later commit has changed.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use byteview::ByteView;

use crate::config::Durability;
use crate::database::Shared;
use crate::engine::{Engine, KeyBounds, Reader, Table, Writer};
use crate::error::{Error, ErrorKind, Result};
use crate::group::{CommitGroup, Member};
use crate::overlay::Overlay;
use crate::read::{Rows, value_size};

/// Number of a keyspace, never used again after the keyspace is deleted.
pub(crate) type KeyspaceId = u64;
/// New value per key, or `None` where the row is removed.
pub(crate) type TableWrites = BTreeMap<ByteView, Option<ByteView>>;

/// A database whose commits wait in memory until it applies them, one group after another.
pub(crate) trait Applier: Engine {
    fn log(&self) -> &Arc<CommitLog<Self::Keyspace>>;

    /// Brings writes into the order that suits the database, before their commit waits.
    fn arrange(_writes: &mut Writes<Self::Keyspace>) {}

    /// Whether the database can take the writes now without waiting for its own upkeep.
    fn has_room(&self, _writes: &Writes<Self::Keyspace>) -> bool {
        true
    }

    /// Waits until it can, or fails if it never will.
    fn wait_room(&self, _writes: &Writes<Self::Keyspace>) -> Result<()> {
        Ok(())
    }

    /// How many commits from the front may be applied as one.
    fn joint(&self, commits: &[Writes<Self::Keyspace>]) -> usize {
        commits.len()
    }

    /// Applies `commits` as one, which no reader sees before it reached `durability`. It returns
    /// the sequence after them, which each of them raised. It leaves the keys where they are, and
    /// after an error that lets another try succeed also the values.
    fn apply(&self, commits: &mut [Writes<Self::Keyspace>], durability: Durability) -> Result<u64>;
}

/// The writes of one commit in the order they were made.
pub(crate) struct Writes<T> {
    pub(crate) tables: Vec<T>,
    pub(crate) rows: Vec<Write>,
    pub(crate) bytes: usize,
}

pub(crate) struct Write {
    /// Place of the keyspace among the tables.
    pub(crate) table: usize,
    pub(crate) key: ByteView,
    pub(crate) value: Option<ByteView>,
}

impl<T: Table> Writes<T> {
    fn new() -> Self {
        Self {
            tables: Vec::new(),
            rows: Vec::new(),
            bytes: 0,
        }
    }

    #[inline]
    fn push(&mut self, table: usize, key: ByteView, value: Option<ByteView>) {
        self.bytes += key.len() + value.as_ref().map_or(0, |value| value.len());
        self.rows.push(Write { table, key, value });
    }

    #[inline]
    fn place(&mut self, table: &T) -> usize {
        let known = |known: &T| known.id() == table.id();
        // Neighbours are mostly of one keyspace.
        if let Some(last) = self.rows.last()
            && known(&self.tables[last.table])
        {
            return last.table;
        }
        self.tables.iter().position(known).unwrap_or_else(|| {
            self.tables.push(table.clone());
            self.tables.len() - 1
        })
    }

    /// Adds every changed key to `written`.
    fn note(&self, written: &mut WrittenKeys) {
        let mut keys = vec![Vec::new(); self.tables.len()];
        for row in &self.rows {
            keys[row.table].push((row.key.clone(), ()));
        }
        for (table, keys) in self.tables.iter().zip(keys) {
            match written.entry(table.id()) {
                // Those of a transaction are sorted, and a map of sorted keys is made at once.
                Entry::Vacant(rows) => drop(rows.insert(keys.into_iter().collect())),
                Entry::Occupied(mut rows) => rows.get_mut().extend(keys),
            }
        }
    }
}

/// Writes without reads.
pub(crate) struct Batch<E: Engine> {
    engine: E,
    writes: Writes<E::Keyspace>,
}

impl<E: Applier> Batch<E> {
    pub(crate) fn new(engine: E) -> Self {
        let writes = Writes::new();
        Self { engine, writes }
    }

    /// The writes as an adapter gets them, for tests of one alone.
    #[cfg(all(test, any(feature = "fjall", feature = "sqlite")))]
    pub(crate) fn into_writes(mut self) -> Writes<E::Keyspace> {
        E::arrange(&mut self.writes);
        self.writes
    }
}

impl<E: Applier> Writer<E::Keyspace> for Batch<E> {
    #[inline]
    fn write(&mut self, keyspace: &E::Keyspace, key: ByteView, value: Option<ByteView>) {
        let table = self.writes.place(keyspace);
        self.writes.push(table, key, value);
    }

    fn commit(self, durability: Durability, owner: &Shared) -> Result<()> {
        let commit = Commit {
            reads: None,
            writes: self.writes,
            durability,
        };
        self.engine.log().commit(&self.engine, owner, commit)
    }
}

/// An open transaction: its snapshot, its own writes and everything it has read.
pub(crate) struct Buffered<E: Engine> {
    engine: E,
    snapshot: E::Snapshot,
    writes: Vec<(E::Keyspace, Arc<TableWrites>)>,
    reads: Mutex<Vec<(KeyspaceId, ReadKeys)>>,
    /// How many of the reads a joined commit has checked already.
    checked: usize,
    ticket: Ticket<E::Keyspace>,
}

pub(crate) enum ReadKeys {
    One(ByteView),
    Range(Bound<ByteView>, Bound<ByteView>),
}

impl<E: Applier> Buffered<E> {
    /// Begins with the snapshot that `open` returns.
    pub(crate) fn begin(engine: &E, open: impl FnOnce() -> Result<E::Snapshot>) -> Result<Self> {
        let (snapshot, ticket) = engine.log().begin(open)?;
        Ok(Self {
            engine: engine.clone(),
            snapshot,
            writes: Vec::new(),
            reads: Mutex::default(),
            checked: 0,
            ticket,
        })
    }

    /// Fails if a later commit wrote what this transaction has read, or `earlier` did, which
    /// shares a commit with it. No other commit runs, so each read is checked once.
    pub(crate) fn check_joined(&mut self, earlier: &Self) -> Result<()> {
        let reads = (self.reads.get_mut()).unwrap_or_else(PoisonError::into_inner);
        let fresh = &reads[self.checked..];
        self.checked = reads.len();
        let changed = |(id, keys): &(KeyspaceId, ReadKeys)| {
            let same = |(table, _): &&(E::Keyspace, _)| table.id() == *id;
            let rows = earlier.writes.iter().find(same);
            rows.is_some_and(|(_, rows)| keys.touch(rows))
        };
        match fresh.iter().any(changed) {
            true => Err(Error::conflict()),
            false => self.ticket.check(fresh),
        }
    }

    /// Lays the writes of a transaction that shares the commit over those of the earlier ones.
    pub(crate) fn append(&mut self, later: Self) {
        for (table, rows) in later.writes {
            let own = (self.writes.iter_mut()).find(|(own, _)| own.id() == table.id());
            match own {
                Some((_, own)) => Arc::make_mut(own).extend(Arc::unwrap_or_clone(rows)),
                None => self.writes.push((table, rows)),
            }
        }
    }

    /// Commits for the caller that keeps all others out.
    pub(crate) fn commit_joined(self, durability: Durability, owner: &Shared) -> Result<()> {
        let engine = self.engine.clone();
        let commit = self.into_commit(durability);
        let answers = engine.log().apply(&engine, owner, vec![commit]);
        answers.into_iter().collect()
    }

    fn into_commit(self, durability: Durability) -> Commit<E::Keyspace> {
        // Nothing is read any more. An open snapshot would hold up the upkeep that a commit may
        // have to wait for.
        drop(self.snapshot);
        let mut writes = Writes::new();
        for (table, rows) in self.writes {
            for (key, value) in Arc::unwrap_or_clone(rows) {
                writes.push(writes.tables.len(), key, value);
            }
            writes.tables.push(table);
        }
        let reads = (self.reads.into_inner()).unwrap_or_else(PoisonError::into_inner);
        Commit {
            reads: Some((self.ticket, reads)),
            writes,
            durability,
        }
    }

    fn own_rows(&self, keyspace: &E::Keyspace) -> Option<&Arc<TableWrites>> {
        let own = |(table, _): &&(E::Keyspace, _)| table.id() == keyspace.id();
        self.writes.iter().find(own).map(|(_, rows)| rows)
    }

    fn own_value(&self, keyspace: &E::Keyspace, key: &[u8]) -> Option<&Option<ByteView>> {
        self.own_rows(keyspace).and_then(|rows| rows.get(key))
    }

    fn note(&self, keyspace: &E::Keyspace, keys: ReadKeys) {
        let mut reads = self.reads.lock().unwrap_or_else(PoisonError::into_inner);
        reads.push((keyspace.id(), keys));
    }
}

impl<E: Applier> Reader<E::Keyspace> for Buffered<E> {
    fn sequence(&self) -> u64 {
        self.ticket.sequence
    }

    fn get(&self, keyspace: &E::Keyspace, key: &[u8]) -> Result<Option<ByteView>> {
        self.note(keyspace, ReadKeys::One(key.into()));
        match self.own_value(keyspace, key) {
            Some(value) => Ok(value.clone()),
            None => self.snapshot.get(keyspace, key),
        }
    }

    fn get_many(&self, keyspace: &E::Keyspace, keys: &[&[u8]]) -> Result<Vec<Option<ByteView>>> {
        let read = |key: &&[u8]| (keyspace.id(), ReadKeys::One((*key).into()));
        let mut reads = self.reads.lock().unwrap_or_else(PoisonError::into_inner);
        reads.extend(keys.iter().map(read));
        drop(reads);
        let Some(own) = self.own_rows(keyspace) else {
            return self.snapshot.get_many(keyspace, keys);
        };
        let stored: Vec<_> = (keys.iter().copied())
            .filter(|key| !own.contains_key(*key))
            .collect();
        let mut stored = self.snapshot.get_many(keyspace, &stored)?.into_iter();
        let value = |key: &&[u8]| match own.get(*key) {
            Some(value) => value.clone(),
            None => stored.next().flatten(),
        };
        Ok(keys.iter().map(value).collect())
    }

    fn contains_key(&self, keyspace: &E::Keyspace, key: &[u8]) -> Result<bool> {
        self.note(keyspace, ReadKeys::One(key.into()));
        match self.own_value(keyspace, key) {
            Some(value) => Ok(value.is_some()),
            None => self.snapshot.contains_key(keyspace, key),
        }
    }

    fn size_of(&self, keyspace: &E::Keyspace, key: &[u8]) -> Result<Option<u32>> {
        self.note(keyspace, ReadKeys::One(key.into()));
        match self.own_value(keyspace, key) {
            Some(value) => Ok(value.as_ref().map(|value| value_size(value))),
            None => self.snapshot.size_of(keyspace, key),
        }
    }

    /// The rows of the snapshot with this transaction's writes laid over them.
    fn range(&self, keyspace: &E::Keyspace, bounds: KeyBounds<'_>) -> Rows {
        let range = ReadKeys::Range(bounds.0.map(Into::into), bounds.1.map(Into::into));
        self.note(keyspace, range);
        let rows = self.snapshot.range(keyspace, bounds);
        match self.own_rows(keyspace) {
            Some(own) if own.range::<[u8], _>(bounds).next().is_some() => {
                Rows::overlaid(Overlay::new(rows, Arc::clone(own), bounds))
            }
            _ => rows,
        }
    }
}

impl<E: Applier> Writer<E::Keyspace> for Buffered<E> {
    fn write(&mut self, keyspace: &E::Keyspace, key: ByteView, value: Option<ByteView>) {
        let own = |(table, _): &(E::Keyspace, _)| table.id() == keyspace.id();
        let place = self.writes.iter().position(own).unwrap_or_else(|| {
            self.writes.push((keyspace.clone(), Arc::default()));
            self.writes.len() - 1
        });
        // A range that is still read keeps the writes it began with.
        Arc::make_mut(&mut self.writes[place].1).insert(key, value);
    }

    fn commit(self, durability: Durability, owner: &Shared) -> Result<()> {
        let engine = self.engine.clone();
        engine
            .log()
            .commit(&engine, owner, self.into_commit(durability))
    }
}

/// What one caller wants to commit. Batches have read nothing.
struct Commit<T> {
    reads: Option<Reads<T>>,
    writes: Writes<T>,
    durability: Durability,
}

type Reads<T> = (Ticket<T>, Vec<(KeyspaceId, ReadKeys)>);
type WrittenKeys = HashMap<KeyspaceId, BTreeMap<ByteView, ()>>;

/// Orders commits and remembers what each wrote while an older transaction is open.
pub(crate) struct CommitLog<T> {
    group: CommitGroup<Commit<T>>,
    state: Mutex<LogState>,
}

#[derive(Default)]
struct LogState {
    /// How many open transactions read each sequence.
    open: BTreeMap<u64, usize>,
    commits: BTreeMap<u64, WrittenKeys>,
}

/// Keeps the commits after `sequence` in the log until the transaction ends.
struct Ticket<T> {
    log: Arc<CommitLog<T>>,
    sequence: u64,
}

impl<T> Default for CommitLog<T> {
    fn default() -> Self {
        Self {
            group: CommitGroup::default(),
            state: Mutex::default(),
        }
    }
}

impl<T: Table> CommitLog<T> {
    /// Waits until no commit runs and keeps all others waiting while the guard lives.
    pub(crate) fn lead(&self) -> impl Drop + use<'_, T> {
        self.group.lead()
    }

    /// Commits that wait for their turn now.
    #[cfg(feature = "test-hooks")]
    pub(crate) fn waiting(&self) -> usize {
        self.group.waiting()
    }

    /// Opens a snapshot between two notes of commits.
    fn begin<S: Reader<T>>(
        self: &Arc<Self>,
        open: impl FnOnce() -> Result<S>,
    ) -> Result<(S, Ticket<T>)> {
        let mut state = self.lock();
        let snapshot = open()?;
        let sequence = snapshot.sequence();
        *state.open.entry(sequence).or_default() += 1;
        let log = Arc::clone(self);
        Ok((snapshot, Ticket { log, sequence }))
    }

    /// Applies a commit after checking what it has read, alone or with others that wait.
    fn commit<E: Applier<Keyspace = T>>(
        &self,
        engine: &E,
        owner: &Shared,
        mut commit: Commit<T>,
    ) -> Result<()> {
        E::arrange(&mut commit.writes);
        while let Some(lead) = self.group.try_lead() {
            if engine.has_room(&commit.writes) {
                // Another try helps after a conflict, but not once writes are refused.
                owner.check_refused()?;
                self.check(commit.reads)?;
                let writes = std::slice::from_mut(&mut commit.writes);
                return self.apply_joined(engine, owner, writes, commit.durability);
            }
            // Others may have room, so they get the turn meanwhile.
            drop(lead);
            owner.note_refusal(engine.wait_room(&commit.writes))?;
        }
        owner.note_refusal(engine.wait_room(&commit.writes))?;
        let durable = commit.durability > Durability::Buffer;
        let bytes = commit.writes.bytes;
        let member = Member::new(commit, durable, bytes);
        (self.group).wait(member, |commits| self.apply(engine, owner, commits))
    }

    /// Applies what no earlier commit has made invalid and answers each commit. One that lost to
    /// another of them fails with a conflict also if that one fails later. It only tries again.
    fn apply<E: Applier<Keyspace = T>>(
        &self,
        engine: &E,
        owner: &Shared,
        commits: Vec<Commit<T>>,
    ) -> Vec<Result<()>> {
        if let Err(refused) = owner.check_refused() {
            return commits.iter().map(|_| Err(refused.clone())).collect();
        }
        let durability = commits.iter().map(|commit| commit.durability).max();
        let durability = durability.unwrap_or(Durability::Buffer);
        // A single commit has no later member that could have read what it writes.
        let reading = commits.len() > 1 && commits.iter().any(|commit| commit.reads.is_some());
        let mut earlier = WrittenKeys::new();
        let mut writes = Vec::with_capacity(commits.len());
        let mut answers = Vec::with_capacity(commits.len());
        for commit in commits {
            let read = commit.reads.as_ref().map(|(_, reads)| reads.as_slice());
            if overlaps(read.unwrap_or_default(), &earlier) {
                answers.push(Err(Error::conflict()));
                continue;
            }
            let checked = self.check(commit.reads);
            if checked.is_ok() {
                if reading {
                    commit.writes.note(&mut earlier);
                }
                writes.push(commit.writes);
            }
            answers.push(checked);
        }
        let mut waiting = answers.iter_mut().filter(|answer| answer.is_ok());
        let mut rest = writes.as_mut_slice();
        while !rest.is_empty() {
            let (joined, later) = rest.split_at_mut(engine.joint(rest).max(1));
            // There was room when each began to wait, and it is seldom gone.
            let room = joined
                .iter()
                .try_for_each(|writes| engine.wait_room(writes));
            let has_room = room.is_ok();
            let outcome = owner.note_refusal(room).and_then(|()| {
                let writes = &mut *joined;
                self.apply_joined(engine, owner, writes, durability)
            });
            // One of them may be too large for the disk, and the others are not.
            let again = has_room
                && joined.len() > 1
                && matches!(&outcome, Err(error)
                    if error.is_unapplied() && error.kind() != ErrorKind::Refused);
            for (writes, answer) in joined.iter_mut().zip(&mut waiting) {
                let writes = std::slice::from_mut(writes);
                *answer = match again {
                    true => self.apply_joined(engine, owner, writes, durability),
                    false => outcome.clone(),
                };
            }
            rest = later;
        }
        answers
    }

    /// Applies `writes` as one commit.
    fn apply_joined<E: Applier<Keyspace = T>>(
        &self,
        engine: &E,
        owner: &Shared,
        writes: &mut [Writes<T>],
        durability: Durability,
    ) -> Result<()> {
        let sequence = owner.apply_commits(durability, || engine.apply(writes, durability))?;
        self.note(sequence, writes);
        Ok(())
    }

    /// Fails if a commit after the snapshot of a transaction wrote what it read. The transaction
    /// ends with it, so its own commit is not noted for it.
    fn check(&self, reads: Option<Reads<T>>) -> Result<()> {
        reads.map_or(Ok(()), |(ticket, reads)| ticket.check(&reads))
    }

    /// Remembers a commit for open transactions that are older. One that began while it was
    /// applied may have missed it, so it is noted after.
    fn note(&self, sequence: u64, writes: &[Writes<T>]) {
        let missed = |state: &LogState| {
            let oldest = state.open.keys().next();
            oldest.is_some_and(|oldest| *oldest < sequence)
        };
        if !missed(&self.lock()) {
            return;
        }
        let mut written = WrittenKeys::new();
        for writes in writes {
            writes.note(&mut written);
        }
        let mut state = self.lock();
        if missed(&state) {
            state.commits.insert(sequence, written);
        }
    }
}

impl<T> CommitLog<T> {
    fn lock(&self) -> MutexGuard<'_, LogState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T> Ticket<T> {
    /// Fails if a commit after the snapshot wrote what was read.
    fn check(&self, reads: &[(KeyspaceId, ReadKeys)]) -> Result<()> {
        let later = (Bound::Excluded(self.sequence), Bound::Unbounded);
        let state = self.log.lock();
        match (state.commits.range(later)).any(|(_, written)| overlaps(reads, written)) {
            true => Err(Error::conflict()),
            false => Ok(()),
        }
    }
}

impl<T> Drop for Ticket<T> {
    fn drop(&mut self) {
        let mut state = self.log.lock();
        if let Some(count) = state.open.get_mut(&self.sequence) {
            *count -= 1;
            if *count == 0 {
                state.open.remove(&self.sequence);
            }
        }
        // Only commits after the oldest open transaction can still conflict.
        match state.open.keys().next().copied() {
            Some(oldest) => state.commits = state.commits.split_off(&(oldest + 1)),
            None => state.commits.clear(),
        }
    }
}

impl ReadKeys {
    /// Whether a key that was read is among those of `rows`.
    fn touch<V>(&self, rows: &BTreeMap<ByteView, V>) -> bool {
        match self {
            Self::One(key) => rows.contains_key(key),
            Self::Range(start, end) => {
                let bounds = (start.as_ref(), end.as_ref());
                rows.range::<ByteView, _>(bounds).next().is_some()
            }
        }
    }
}

fn overlaps(reads: &[(KeyspaceId, ReadKeys)], written: &WrittenKeys) -> bool {
    let changed = |(keyspace, keys): &(KeyspaceId, ReadKeys)| {
        let rows = written.get(keyspace);
        rows.is_some_and(|rows| keys.touch(rows))
    };
    !written.is_empty() && reads.iter().any(changed)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{Applier, Batch, Buffered};
    use crate::engine::{Engine, Reader, Writer};
    use crate::memory::Memory;
    use crate::{Durability, KeyspaceOptions};

    /// A commit between the snapshot of a transaction and its entry in the log is noted for it.
    #[test]
    fn early_commit_noted() {
        let memory = Memory::default();
        let rows = memory.open_keyspace("rows", &KeyspaceOptions::default());
        let (rows, log) = (rows.unwrap(), memory.log());
        let commit = || {
            let mut batch = Batch::new(memory.clone());
            batch.write(&rows, "key".into(), Some("row".into()));
            let writes = &mut [batch.writes];
            let sequence = memory.apply(writes, Durability::Buffer).unwrap();
            log.note(sequence, writes);
        };
        std::thread::scope(|scope| {
            let open = || {
                let snapshot = memory.snapshot()?;
                let commit = scope.spawn(commit);
                // It is applied soon and then waits to be noted.
                let deadline = Instant::now() + Duration::from_millis(200);
                while !commit.is_finished() && Instant::now() < deadline {
                    std::thread::yield_now();
                }
                assert!(memory.sequence()? > snapshot.sequence());
                Ok(snapshot)
            };
            let transaction = Buffered::begin(&memory, open).unwrap();
            assert_eq!(transaction.get(&rows, b"key").unwrap(), None);
            let deadline = Instant::now() + Duration::from_secs(60);
            while log.lock().commits.is_empty() {
                assert!(Instant::now() < deadline, "the commit was not noted");
                std::thread::yield_now();
            }
            let reads = transaction.reads.into_inner().unwrap();
            let checked = log.check(Some((transaction.ticket, reads)));
            assert!(checked.unwrap_err().is_conflict());
        });
    }
}
