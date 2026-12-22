// SPDX-License-Identifier: MIT OR Apache-2.0
//! The numbers of commits. Writing each one would write one page again and again, which costs
//! more than the row of a small commit. So the file mostly holds a bound that is not below the
//! last number, and memory holds the number itself.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{PoisonError, RwLock};

use crate::config::Durability;
use crate::error::Result;

/// Every bound is a multiple of this, and no number that is stored as itself is one.
const COVERED: u64 = 1024;

pub(crate) struct Numbers {
    /// The number of the last visible commit. A commit that needs no disk holds it to write
    /// while it becomes visible, and a reader holds it to read while it fixes a state.
    last: RwLock<u64>,
    /// Whether a commit waits for the disk, which can become visible at any moment.
    syncing: AtomicBool,
}

impl Numbers {
    pub(crate) fn new(last: u64) -> Self {
        Self {
            last: RwLock::new(last),
            syncing: AtomicBool::new(false),
        }
    }

    /// The number of the last visible commit, or `None` while only the file can tell it.
    pub(crate) fn last(&self) -> Option<u64> {
        // Read first, so a commit that was visible before is either noted or still running.
        let syncing = self.syncing.load(Ordering::Acquire);
        (!syncing).then(|| *self.last.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// The number of the state that `fix` fixes. It returns what the file holds there.
    pub(crate) fn of_state(&self, fix: impl FnOnce() -> Result<u64>) -> Result<u64> {
        let last = self.last.read().unwrap_or_else(PoisonError::into_inner);
        let stored = fix()?;
        // A bound says that a commit without a sync came last, and none did since the lock.
        Ok(match stored.is_multiple_of(COVERED) {
            true => *last,
            false => stored,
        })
    }

    /// Runs `commit`, which makes the commit with the number `sequence` visible. Readers wait for
    /// one that needs no disk, but not for a sync.
    pub(crate) fn show(
        &self,
        sequence: u64,
        durability: Durability,
        commit: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        if durability == Durability::Buffer {
            let mut last = self.last.write().unwrap_or_else(PoisonError::into_inner);
            commit()?;
            *last = sequence;
            return Ok(());
        }
        self.syncing.store(true, Ordering::Release);
        let shown = commit();
        if shown.is_ok() {
            *self.last.write().unwrap_or_else(PoisonError::into_inner) = sequence;
        }
        self.syncing.store(false, Ordering::Release);
        shown
    }
}

/// The number of the commit after `last` that holds the writes of `count` callers.
pub(crate) fn next_number(last: u64, count: u64, durability: Durability) -> u64 {
    let next = last + count;
    match durability > Durability::Buffer && next.is_multiple_of(COVERED) {
        true => next + 1,
        false => next,
    }
}

/// What the file has to hold with the commit `sequence` if it holds `stored` before.
pub(crate) fn stored_number(stored: u64, sequence: u64, durability: Durability) -> u64 {
    match durability {
        Durability::Buffer if sequence <= stored => stored,
        Durability::Buffer => (sequence / COVERED + 1) * COVERED,
        // Readers can meet it before its number is noted.
        Durability::SyncData | Durability::SyncAll => sequence,
    }
}

#[cfg(test)]
mod tests {
    use super::{COVERED, next_number, stored_number};
    use crate::Durability::{Buffer, SyncAll};

    #[test]
    fn bounds_stay_apart() {
        let (mut last, mut stored) = (COVERED - 3, COVERED - 3);
        for step in 0..3 * COVERED {
            let durability = if step % 7 == 0 { SyncAll } else { Buffer };
            let number = next_number(last, 1, durability);
            assert!(number > last);
            stored = stored_number(stored, number, durability);
            assert!(stored >= number, "a crash would go back");
            let exact = !stored.is_multiple_of(COVERED);
            assert_eq!(exact, durability == SyncAll);
            assert!(!exact || stored == number);
            last = number;
        }
        assert_eq!(stored_number(2 * COVERED, COVERED + 1, Buffer), 2 * COVERED);
        assert_eq!(stored_number(COVERED, COVERED, Buffer), COVERED);
    }
}
