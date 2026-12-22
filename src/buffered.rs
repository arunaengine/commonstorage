// SPDX-License-Identifier: MIT OR Apache-2.0
//! Transactions for databases without optimistic ones: writes wait in memory and a shared
//! commit log finds the reads that a later commit has changed.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use byteview::ByteView;

use crate::engine::KeyBounds;
use crate::error::{Error, Result};
use crate::paged::{Page, PageSource, PagedValue, Pair};
use crate::read::value_size;

/// Number of a keyspace, never used again after the keyspace is deleted.
pub(crate) type KeyspaceId = u64;
/// New value per key, or `None` where the row is removed.
pub(crate) type TableWrites = BTreeMap<ByteView, Option<ByteView>>;
/// The writes of one commit.
pub(crate) type CommitWrites = HashMap<KeyspaceId, Arc<TableWrites>>;

/// A snapshot of an adapter that pages through its keyspaces.
pub(crate) trait BaseSnapshot: Clone + Send + Sync + 'static {
    fn read(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<ByteView>>;

    /// The length of a value, which some databases know without reading it.
    fn size(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<u32>> {
        Ok(self.read(keyspace, key)?.map(|value| value_size(&value)))
    }

    fn page(
        &self,
        keyspace: KeyspaceId,
        bounds: KeyBounds<'_>,
        reverse: bool,
        limit: usize,
    ) -> Result<Page>;
}

/// A keyspace of a snapshot as a source of pages.
pub(crate) struct TableSource<S> {
    pub(crate) snapshot: S,
    pub(crate) keyspace: KeyspaceId,
}

impl<S: BaseSnapshot> PageSource for TableSource<S> {
    fn page(&self, bounds: KeyBounds<'_>, reverse: bool, limit: usize) -> Result<Page> {
        self.snapshot.page(self.keyspace, bounds, reverse, limit)
    }

    fn value(&self, key: &[u8]) -> Result<Option<ByteView>> {
        self.snapshot.read(self.keyspace, key)
    }
}

/// An open transaction: its snapshot, its own writes and everything it has read.
pub(crate) struct Buffered<S> {
    snapshot: S,
    writes: CommitWrites,
    reads: Mutex<Vec<(KeyspaceId, ReadKeys)>>,
    ticket: Ticket,
}

pub(crate) enum ReadKeys {
    One(ByteView),
    Range(Bound<ByteView>, Bound<ByteView>),
}

impl<S: BaseSnapshot> Buffered<S> {
    pub(crate) fn new(snapshot: S, ticket: Ticket) -> Self {
        Self {
            snapshot,
            writes: HashMap::new(),
            reads: Mutex::default(),
            ticket,
        }
    }

    pub(crate) fn snapshot(&self) -> &S {
        &self.snapshot
    }

    /// Sequence of the snapshot this transaction reads.
    pub(crate) fn sequence(&self) -> u64 {
        self.ticket.sequence
    }

    pub(crate) fn read(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<ByteView>> {
        self.note(keyspace, ReadKeys::One(key.into()));
        if let Some(value) = self.writes.get(&keyspace).and_then(|rows| rows.get(key)) {
            return Ok(value.clone());
        }
        self.snapshot.read(keyspace, key)
    }

    pub(crate) fn size(&self, keyspace: KeyspaceId, key: &[u8]) -> Result<Option<u32>> {
        self.note(keyspace, ReadKeys::One(key.into()));
        match self.writes.get(&keyspace).and_then(|rows| rows.get(key)) {
            Some(value) => Ok(value.as_ref().map(|value| value_size(value))),
            None => self.snapshot.size(keyspace, key),
        }
    }

    /// The rows of `bounds` with this transaction's writes laid over the snapshot.
    pub(crate) fn source(
        &self,
        keyspace: KeyspaceId,
        bounds: KeyBounds<'_>,
    ) -> impl PageSource + use<S> {
        let range = ReadKeys::Range(bounds.0.map(Into::into), bounds.1.map(Into::into));
        self.note(keyspace, range);
        Overlay {
            base: TableSource {
                snapshot: self.snapshot.clone(),
                keyspace,
            },
            writes: self.writes.get(&keyspace).cloned().unwrap_or_default(),
        }
    }

    pub(crate) fn write(&mut self, keyspace: KeyspaceId, key: ByteView, value: Option<ByteView>) {
        // A range that is still read keeps the writes it began with.
        Arc::make_mut(self.writes.entry(keyspace).or_default()).insert(key, value);
    }

    /// Runs `apply` with the writes unless a commit since the snapshot wrote what was read.
    pub(crate) fn commit_with(
        self,
        apply: impl FnOnce(&CommitWrites) -> Result<u64>,
    ) -> Result<()> {
        let reads = (self.reads.into_inner()).unwrap_or_else(PoisonError::into_inner);
        let log = Arc::clone(&self.ticket.log);
        log.commit(
            Some((self.ticket.sequence, reads.as_slice())),
            self.writes,
            apply,
        )
    }

    fn note(&self, keyspace: KeyspaceId, keys: ReadKeys) {
        let mut reads = self.reads.lock().unwrap_or_else(PoisonError::into_inner);
        reads.push((keyspace, keys));
    }
}

/// Writes of a transaction laid over pages of its snapshot.
struct Overlay<S> {
    base: TableSource<S>,
    writes: Arc<TableWrites>,
}

impl<S: BaseSnapshot> PageSource for Overlay<S> {
    fn page(&self, bounds: KeyBounds<'_>, reverse: bool, limit: usize) -> Result<Page> {
        let page = self.base.page(bounds, reverse, limit)?;
        if self.writes.is_empty() {
            return Ok(page);
        }
        // Only keys up to the last one the snapshot answered can be merged yet.
        let covered = match (&page.next, reverse) {
            (Some(next), true) => (Bound::Included(&**next), bounds.1),
            (Some(next), false) => (bounds.0, Bound::Included(&**next)),
            (None, _) => bounds,
        };
        let mut rows: BTreeMap<ByteView, PagedValue> = page.rows.into_iter().collect();
        for (key, value) in self.writes.range::<[u8], _>(covered) {
            match value {
                Some(value) => rows.insert(key.clone(), PagedValue::Read(value.clone())),
                None => rows.remove(key),
            };
        }
        let rows: Vec<Pair> = match reverse {
            true => rows.into_iter().rev().collect(),
            false => rows.into_iter().collect(),
        };
        Ok(Page {
            rows,
            next: page.next,
        })
    }

    /// Only rows of the snapshot come without their value.
    fn value(&self, key: &[u8]) -> Result<Option<ByteView>> {
        self.base.value(key)
    }
}

/// Orders commits and remembers what each wrote while an older transaction is open.
#[derive(Default)]
pub(crate) struct CommitLog {
    /// Held from the check of a commit until it is applied, which may wait for the disk.
    order: Mutex<()>,
    state: Mutex<LogState>,
}

#[derive(Default)]
struct LogState {
    /// How many open transactions read each sequence.
    open: BTreeMap<u64, usize>,
    commits: BTreeMap<u64, HashMap<KeyspaceId, BTreeSet<ByteView>>>,
}

/// Keeps the commits after `sequence` in the log until the transaction ends.
pub(crate) struct Ticket {
    log: Arc<CommitLog>,
    sequence: u64,
}

impl CommitLog {
    /// Opens a snapshot between two commits. `open` returns it with its sequence.
    pub(crate) fn begin<S>(
        self: &Arc<Self>,
        open: impl FnOnce() -> Result<(S, u64)>,
    ) -> Result<(S, Ticket)> {
        let mut state = self.lock();
        let (snapshot, sequence) = open()?;
        *state.open.entry(sequence).or_default() += 1;
        let log = Arc::clone(self);
        Ok((snapshot, Ticket { log, sequence }))
    }

    /// Runs `apply`, which returns the sequence of the new commit, after checking the reads of
    /// a transaction. Batches pass `None`.
    pub(crate) fn commit(
        &self,
        reads: Option<(u64, &[(KeyspaceId, ReadKeys)])>,
        writes: CommitWrites,
        apply: impl FnOnce(&CommitWrites) -> Result<u64>,
    ) -> Result<()> {
        let _order = self.order.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((sequence, reads)) = reads {
            let later = (Bound::Excluded(sequence), Bound::Unbounded);
            let state = self.lock();
            if (state.commits.range(later)).any(|(_, writes)| overlaps(reads, writes)) {
                return Err(Error::conflict());
            }
        }
        let sequence = apply(&writes)?;
        // A transaction that began meanwhile may have missed this commit, so it is noted after.
        let mut state = self.lock();
        if !state.open.is_empty() {
            let keys = |(id, rows): (&KeyspaceId, &Arc<TableWrites>)| {
                (*id, rows.keys().cloned().collect())
            };
            state
                .commits
                .insert(sequence, writes.iter().map(keys).collect());
        }
        Ok(())
    }

    fn lock(&self) -> MutexGuard<'_, LogState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Ticket {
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

fn overlaps(
    reads: &[(KeyspaceId, ReadKeys)],
    writes: &HashMap<KeyspaceId, BTreeSet<ByteView>>,
) -> bool {
    reads.iter().any(|(keyspace, keys)| {
        let Some(rows) = writes.get(keyspace) else {
            return false;
        };
        match keys {
            ReadKeys::One(key) => rows.contains(key),
            ReadKeys::Range(start, end) => {
                let bounds = (start.as_ref(), end.as_ref());
                rows.range::<ByteView, _>(bounds).next().is_some()
            }
        }
    })
}
