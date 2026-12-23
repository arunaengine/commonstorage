// SPDX-License-Identifier: MIT OR Apache-2.0
//! Batches and transactions that wait in memory, and the log that orders their commits and finds
//! the reads that a later commit has changed.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use byteview::ByteView;

use crate::changes::{Changes, HashedKeys, KeyspaceId, Writes, WrittenKeys, key_hash};
use crate::config::Durability;
use crate::database::Shared;
use crate::engine::{Engine, KeyBounds, Reader, Table, Writer};
use crate::error::{Error, ErrorKind, Result};
use crate::group::{CommitGroup, Member};
use crate::overlay::Overlay;
use crate::read::{Rows, value_size};

/// A database whose commits wait in memory until it applies them, one group after another.
pub(crate) trait Applier: Engine {
    fn log(&self) -> &Arc<CommitLog<Self::Keyspace>>;

    /// Brings writes into the order that suits the database, before their commit waits. One with
    /// transactions gets them sorted.
    fn arrange(&self, writes: &mut Writes<Self::Keyspace>) {
        writes.sort();
    }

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

    /// Commits writes that are there already.
    pub(crate) fn commit_writes(
        engine: &E,
        writes: Writes<E::Keyspace>,
        durability: Durability,
        owner: &Shared,
    ) -> Result<()> {
        let commit = Commit {
            reads: None,
            writes,
            durability,
        };
        engine.log().commit(engine, owner, commit)
    }

    /// The writes as an adapter gets them, for tests of one alone.
    #[cfg(all(test, any(feature = "fjall", feature = "sqlite")))]
    pub(crate) fn into_writes(mut self) -> Writes<E::Keyspace> {
        self.engine.arrange(&mut self.writes);
        self.writes
    }
}

impl<E: Applier> Writer<E::Keyspace> for Batch<E> {
    #[inline]
    fn write(&mut self, keyspace: &E::Keyspace, key: ByteView, value: Option<ByteView>) {
        self.writes.push(keyspace, key, value);
    }

    fn commit(self, durability: Durability, owner: &Shared) -> Result<()> {
        Self::commit_writes(&self.engine, self.writes, durability, owner)
    }
}

/// An open transaction: its snapshot, its own writes and everything it has read.
pub(crate) struct Buffered<E: Engine> {
    engine: E,
    snapshot: E::Snapshot,
    own: Changes<E::Keyspace>,
    reads: Mutex<Reads>,
    /// How many of the keys and ranges a joined commit has checked already.
    checked: [usize; 2],
    ticket: Ticket<E::Keyspace>,
}

/// What a transaction has read: the hash of each key, and ranges.
#[derive(Default)]
struct Reads {
    keys: Vec<u64>,
    ranges: Vec<ReadRange>,
}

struct ReadRange {
    keyspace: KeyspaceId,
    start: Bound<ByteView>,
    end: Bound<ByteView>,
}

impl ReadRange {
    fn bounds(&self) -> KeyBounds<'_> {
        (
            self.start.as_ref().map(|key| &**key),
            self.end.as_ref().map(|key| &**key),
        )
    }
}

impl<E: Applier> Buffered<E> {
    /// Begins with the snapshot that `open` returns.
    pub(crate) fn begin(engine: &E, open: impl FnOnce() -> Result<E::Snapshot>) -> Result<Self> {
        let (snapshot, ticket) = engine.log().begin(open)?;
        Ok(Self {
            engine: engine.clone(),
            snapshot,
            own: Changes::new(),
            reads: Mutex::default(),
            checked: [0; 2],
            ticket,
        })
    }

    /// Fails if a later commit wrote what this transaction has read, or `earlier` did, which
    /// shares a commit with it. No other commit runs, so each read is checked once.
    pub(crate) fn check_joined(&mut self, earlier: &Self) -> Result<()> {
        let reads = (self.reads.get_mut()).unwrap_or_else(PoisonError::into_inner);
        let [keys, ranges] = self.checked;
        self.checked = [reads.keys.len(), reads.ranges.len()];
        let (keys, ranges) = (&reads.keys[keys..], &reads.ranges[ranges..]);
        let changed = |range: &ReadRange| {
            let written = earlier.own.range(range.keyspace, range.bounds());
            written.is_some()
        };
        if keys.iter().any(|key| earlier.own.may_hold(*key)) || ranges.iter().any(changed) {
            return Err(Error::conflict());
        }
        self.ticket.check(keys, ranges)
    }

    /// Lays the writes of a transaction that shares the commit over those of the earlier ones.
    pub(crate) fn append(&mut self, later: Self) {
        self.own.append(later.own);
    }

    /// Commits for the caller that keeps all others out. What was read through this transaction
    /// is the last state, so it needs no check.
    pub(crate) fn commit_joined(self, durability: Durability, owner: &Shared) -> Result<()> {
        let engine = self.engine.clone();
        let mut commit = self.into_commit(durability);
        commit.reads = None;
        engine.arrange(&mut commit.writes);
        let answers = engine.log().apply(&engine, owner, vec![commit]);
        answers.into_iter().collect()
    }

    fn into_commit(self, durability: Durability) -> Commit<E::Keyspace> {
        // Nothing is read any more. An open snapshot would hold up the upkeep that a commit may
        // have to wait for.
        drop(self.snapshot);
        let reads = (self.reads.into_inner()).unwrap_or_else(PoisonError::into_inner);
        Commit {
            reads: Some((self.ticket, reads)),
            writes: self.own.into_writes(),
            durability,
        }
    }

    fn reads(&self) -> MutexGuard<'_, Reads> {
        self.reads.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn note(&self, keyspace: &E::Keyspace, key: &[u8]) {
        let key = key_hash(keyspace.id(), key);
        self.reads().keys.push(key);
    }
}

impl<E: Applier> Reader<E::Keyspace> for Buffered<E> {
    fn sequence(&self) -> u64 {
        self.ticket.sequence
    }

    fn get(&self, keyspace: &E::Keyspace, key: &[u8]) -> Result<Option<ByteView>> {
        self.note(keyspace, key);
        match self.own.find(keyspace, key) {
            Some(value) => Ok(value.clone()),
            None => self.snapshot.get(keyspace, key),
        }
    }

    fn get_many(&self, keyspace: &E::Keyspace, keys: &[&[u8]]) -> Result<Vec<Option<ByteView>>> {
        let hash = |key: &&[u8]| key_hash(keyspace.id(), key);
        self.reads().keys.extend(keys.iter().map(hash));
        let own: Vec<_> = (keys.iter())
            .map(|key| self.own.find(keyspace, key))
            .collect();
        let stored: Vec<_> = (keys.iter().zip(&own))
            .filter(|(_, own)| own.is_none())
            .map(|(key, _)| *key)
            .collect();
        let mut stored = self.snapshot.get_many(keyspace, &stored)?.into_iter();
        let value = |own: Option<&Option<ByteView>>| match own {
            Some(value) => value.clone(),
            None => stored.next().flatten(),
        };
        Ok(own.into_iter().map(value).collect())
    }

    fn contains_key(&self, keyspace: &E::Keyspace, key: &[u8]) -> Result<bool> {
        self.note(keyspace, key);
        match self.own.find(keyspace, key) {
            Some(value) => Ok(value.is_some()),
            None => self.snapshot.contains_key(keyspace, key),
        }
    }

    fn size_of(&self, keyspace: &E::Keyspace, key: &[u8]) -> Result<Option<u32>> {
        self.note(keyspace, key);
        match self.own.find(keyspace, key) {
            Some(value) => Ok(value.as_ref().map(|value| value_size(value))),
            None => self.snapshot.size_of(keyspace, key),
        }
    }

    /// The rows of the snapshot with this transaction's writes laid over them.
    fn range(&self, keyspace: &E::Keyspace, bounds: KeyBounds<'_>) -> Rows {
        self.reads().ranges.push(ReadRange {
            keyspace: keyspace.id(),
            start: bounds.0.map(Into::into),
            end: bounds.1.map(Into::into),
        });
        let rows = self.snapshot.range(keyspace, bounds);
        match self.own.range(keyspace.id(), bounds) {
            Some(own) => Rows::overlaid(Overlay::new(rows, own, bounds)),
            None => rows,
        }
    }
}

impl<E: Applier> Writer<E::Keyspace> for Buffered<E> {
    fn write(&mut self, keyspace: &E::Keyspace, key: ByteView, value: Option<ByteView>) {
        self.own.put(keyspace, key, value);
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
    reads: Option<(Ticket<T>, Reads)>,
    writes: Writes<T>,
    durability: Durability,
}

/// Orders commits and remembers what each wrote while an older transaction is open.
pub(crate) struct CommitLog<T> {
    group: CommitGroup<Commit<T>>,
    /// How many open transactions read each sequence.
    open: Mutex<BTreeMap<u64, usize>>,
    /// Only the caller that commits waits for it, and never for the lock above while it has it.
    written: Mutex<Written>,
}

/// What the commits since the oldest open transaction have written.
#[derive(Default)]
struct Written {
    /// The last commit that wrote a key with this hash.
    last: HashedKeys<u64>,
    /// How many hashes were left when old ones were last removed.
    kept: usize,
    commits: BTreeMap<u64, Vec<WrittenKeys>>,
}

/// Hashes that may gather before old ones are looked for.
const FEW_KEYS: usize = 10_000;

/// Keeps the commits after `sequence` in the log until the transaction ends.
struct Ticket<T> {
    log: Arc<CommitLog<T>>,
    sequence: u64,
}

impl<T> Default for CommitLog<T> {
    fn default() -> Self {
        Self {
            group: CommitGroup::default(),
            open: Mutex::default(),
            written: Mutex::default(),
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
        let mut others = lock(&self.open);
        let snapshot = open()?;
        let sequence = snapshot.sequence();
        *others.entry(sequence).or_default() += 1;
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
        engine.arrange(&mut commit.writes);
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
        let mut earlier = HashedKeys::default();
        let mut writes: Vec<Writes<T>> = Vec::with_capacity(commits.len());
        let mut answers = Vec::with_capacity(commits.len());
        for commit in commits {
            let lost = commit.reads.as_ref().is_some_and(|(_, reads)| {
                let written = |range: &ReadRange| {
                    let touches = |one: &Writes<T>| one.touches(range.keyspace, range.bounds());
                    writes.iter().any(touches)
                };
                reads.keys.iter().any(|key| earlier.contains_key(key))
                    || reads.ranges.iter().any(written)
            });
            if lost {
                answers.push(Err(Error::conflict()));
                continue;
            }
            let checked = self.check(commit.reads);
            if checked.is_ok() {
                if reading {
                    earlier.extend(commit.writes.rows.iter().map(|row| (row.hash, ())));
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

    /// Applies `writes` as one commit and takes them once it has succeeded.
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
    fn check(&self, reads: Option<(Ticket<T>, Reads)>) -> Result<()> {
        reads.map_or(Ok(()), |(ticket, reads)| {
            ticket.check(&reads.keys, &reads.ranges)
        })
    }

    /// Remembers a commit for open transactions that are older. One that began while it was
    /// applied may have missed it, so it is noted after.
    pub(crate) fn note(&self, sequence: u64, writes: &mut [Writes<T>]) {
        let oldest = lock(&self.open).keys().next().copied();
        let mut written = lock(&self.written);
        let Some(oldest) = oldest.filter(|oldest| *oldest < sequence) else {
            return written.clear();
        };
        written.forget(oldest);
        for row in writes.iter().flat_map(|writes| &writes.rows) {
            written.last.insert(row.hash, sequence);
        }
        let taken = writes.iter_mut().map(|writes| {
            let writes = std::mem::replace(writes, Writes::new());
            WrittenKeys::new(writes)
        });
        written.commits.insert(sequence, taken.collect());
    }
}

impl Written {
    fn clear(&mut self) {
        self.last.clear();
        self.commits.clear();
    }

    /// Removes what no transaction with the snapshot `oldest` or a later one can conflict with.
    fn forget(&mut self, oldest: u64) {
        self.commits = self.commits.split_off(&(oldest + 1));
        if self.last.len() > self.kept * 2 + FEW_KEYS {
            self.last.retain(|_, sequence| *sequence > oldest);
            self.kept = self.last.len();
        }
    }
}

impl<T> Ticket<T> {
    /// Fails if a commit after the snapshot wrote what was read. The caller has the lead.
    fn check(&self, keys: &[u64], ranges: &[ReadRange]) -> Result<()> {
        let written = lock(&self.log.written);
        let later = |key: &u64| {
            let last = written.last.get(key);
            last.is_some_and(|last| *last > self.sequence)
        };
        let commits = (Bound::Excluded(self.sequence), Bound::Unbounded);
        let touched = |range: &ReadRange| {
            let mut commits = written.commits.range(commits);
            commits.any(|(_, writes)| {
                let touches = |one: &WrittenKeys| one.touches(range.keyspace, range.bounds());
                writes.iter().any(touches)
            })
        };
        match keys.iter().any(later) || ranges.iter().any(touched) {
            true => Err(Error::conflict()),
            false => Ok(()),
        }
    }
}

impl<T> Drop for Ticket<T> {
    fn drop(&mut self) {
        let mut open = lock(&self.log.open);
        if let Some(count) = open.get_mut(&self.sequence) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.sequence);
            }
        }
        // Without a transaction nothing can conflict any more. A commit that runs notes later.
        if open.is_empty()
            && let Ok(mut written) = self.log.written.try_lock()
        {
            written.clear();
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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
            while super::lock(&log.written).commits.is_empty() {
                assert!(Instant::now() < deadline, "the commit was not noted");
                std::thread::yield_now();
            }
            let reads = transaction.reads.into_inner().unwrap();
            let checked = log.check(Some((transaction.ticket, reads)));
            assert!(checked.unwrap_err().is_conflict());
        });
    }
}
