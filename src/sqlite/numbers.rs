// SPDX-License-Identifier: MIT OR Apache-2.0
//! The numbers of commits. Writing each one would write one page again and again, which costs
//! more than the row of a small commit. So a quick commit leaves a bound in the file that is not
//! below its number, and only memory holds the number itself.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{PoisonError, RwLock, RwLockReadGuard};

use crate::config::Durability;
use crate::error::Result;

/// Every bound is a multiple of this, and no number that is stored as itself is one.
const COVERED: u64 = 1024;
/// Commits that store their number after a reader has met a quick one.
const NUMBERED: u32 = 64;
/// How often a reader looks whether a quick commit has ended, and how often it starts again when
/// one came in between, before it keeps them out.
const SPINS: usize = 1_000;
const STATE_TRIES: usize = 8;

pub(crate) struct Numbers {
    /// The number of the last visible commit.
    last: AtomicU64,
    /// Odd while a quick commit becomes visible, and another number after each.
    quick: AtomicU64,
    /// Held to write by a quick commit, and to read by those who keep them out.
    turn: RwLock<()>,
    /// Whether a commit runs that stores its number. It may wait for the disk, so nobody waits
    /// for it, and a reader finds in the file whether it is there.
    numbered: AtomicBool,
    /// Whether a reader has met a quick commit.
    met: AtomicBool,
}

/// How the next commit is numbered.
#[derive(Clone, Copy)]
pub(crate) struct Number {
    pub(crate) sequence: u64,
    /// Whether the file holds the number and not only a bound.
    pub(crate) stored: bool,
}

/// Chooses how commits are numbered, for the one that writes.
#[derive(Default)]
pub(crate) struct Numbering {
    /// Commits that still store their number although they are quick.
    left: u32,
}

impl Numbers {
    pub(crate) fn new(last: u64) -> Self {
        Self {
            last: AtomicU64::new(last),
            quick: AtomicU64::new(0),
            turn: RwLock::default(),
            numbered: AtomicBool::new(false),
            met: AtomicBool::new(false),
        }
    }

    /// The number of the last visible commit, or `None` while only the file can tell it.
    pub(crate) fn last(&self) -> Option<u64> {
        // Whoever has seen a row of a commit finds it running here, or its number below.
        if self.numbered.load(Ordering::Acquire) {
            return None;
        }
        let _turn = self.settled().is_none().then(|| self.wait());
        Some(self.last.load(Ordering::Acquire))
    }

    /// Whether a state with this number is certainly still the present one.
    pub(crate) fn is_last(&self, sequence: u64) -> bool {
        !self.numbered.load(Ordering::Acquire)
            && self.quick.load(Ordering::Acquire).is_multiple_of(2)
            && self.last.load(Ordering::Acquire) == sequence
    }

    /// Runs `fix`, which fixes a state and may have to do so again, and returns the number of the
    /// state. `stored` reads what the file holds there.
    pub(crate) fn of_state(
        &self,
        mut fix: impl FnMut() -> Result<()>,
        stored: impl FnOnce() -> Result<u64>,
    ) -> Result<u64> {
        let quiet = || !self.numbered.load(Ordering::Acquire);
        let (last, was_quiet) = 'fixed: {
            for _ in 0..STATE_TRIES {
                let Some(before) = self.settled() else {
                    break;
                };
                let (was_quiet, last) = (quiet(), self.last.load(Ordering::Acquire));
                fix()?;
                // Pairs with the change of the counter before a commit writes the log.
                fence(Ordering::SeqCst);
                if self.quick.load(Ordering::Acquire) == before {
                    break 'fixed (last, was_quiet);
                }
                self.met.store(true, Ordering::Relaxed);
            }
            let _turn = self.wait();
            let (was_quiet, last) = (quiet(), self.last.load(Ordering::Acquire));
            fix()?;
            (last, was_quiet)
        };
        if was_quiet && quiet() && self.last.load(Ordering::Acquire) == last {
            return Ok(last);
        }
        // A commit with a stored number may have become visible before or after the state was
        // fixed. If it is there, the file tells it. A bound says that a quick one came last.
        let stored = stored()?;
        Ok(match stored.is_multiple_of(COVERED) {
            true => last,
            false => stored,
        })
    }

    /// Runs `commit`, which makes the commit with this number visible.
    pub(crate) fn show(&self, number: Number, commit: impl FnOnce() -> Result<()>) -> Result<()> {
        let note = |shown: Result<()>| {
            shown.inspect(|()| self.last.store(number.sequence, Ordering::Release))
        };
        if number.stored {
            self.numbered.store(true, Ordering::SeqCst);
            let shown = note(commit());
            self.numbered.store(false, Ordering::SeqCst);
            return shown;
        }
        let _turn = self.turn.write().unwrap_or_else(PoisonError::into_inner);
        self.quick.fetch_add(1, Ordering::SeqCst);
        let shown = note(commit());
        self.quick.fetch_add(1, Ordering::SeqCst);
        shown
    }

    /// The counter while no quick commit runs, or `None` if one takes unusually long. A sleeping
    /// thread would wake long after such a commit has ended.
    fn settled(&self) -> Option<u64> {
        for _ in 0..SPINS {
            let quick = self.quick.load(Ordering::Acquire);
            if quick.is_multiple_of(2) {
                return Some(quick);
            }
            std::hint::spin_loop();
        }
        None
    }

    /// Waits for a quick commit and keeps out others.
    fn wait(&self) -> RwLockReadGuard<'_, ()> {
        self.turn.read().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Numbering {
    /// The number of the commit after `last` that holds the writes of `count` callers.
    pub(crate) fn next(
        &mut self,
        numbers: &Numbers,
        last: u64,
        count: u64,
        durability: Durability,
    ) -> Number {
        if numbers.met.swap(false, Ordering::Relaxed) {
            self.left = NUMBERED;
        }
        let stored = durability > Durability::Buffer || self.left > 0;
        self.left = self.left.saturating_sub(1);
        let sequence = last + count;
        let sequence = match stored && sequence.is_multiple_of(COVERED) {
            true => sequence + 1,
            false => sequence,
        };
        Number { sequence, stored }
    }
}

impl Number {
    /// What the file has to hold with this commit if it holds `before` until then.
    pub(crate) fn in_file(self, before: u64) -> u64 {
        match self.stored {
            true => self.sequence,
            false if self.sequence <= before => before,
            false => (self.sequence / COVERED + 1) * COVERED,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{COVERED, NUMBERED, Number, Numbering, Numbers};
    use crate::Durability::{Buffer, SyncAll};

    #[test]
    fn bounds_stay_apart() {
        let (mut last, mut file) = (COVERED - 3, COVERED - 3);
        let (numbers, mut numbering) = (Numbers::new(last), Numbering::default());
        for step in 0..3 * COVERED {
            let durability = if step % 7 == 0 { SyncAll } else { Buffer };
            let number = numbering.next(&numbers, last, 1, durability);
            assert!(number.sequence > last);
            assert_eq!(number.stored, durability == SyncAll);
            file = number.in_file(file);
            assert!(file >= number.sequence, "a crash would go back");
            assert_eq!(number.stored, !file.is_multiple_of(COVERED));
            assert!(!number.stored || file == number.sequence);
            last = number.sequence;
        }
        let quick = |sequence| Number {
            sequence,
            stored: false,
        };
        assert_eq!(quick(COVERED + 1).in_file(2 * COVERED), 2 * COVERED);
        assert_eq!(quick(COVERED).in_file(COVERED), COVERED);
        let stored = numbering.next(&numbers, COVERED - 1, 1, SyncAll);
        assert_eq!(
            stored.in_file(0),
            COVERED + 1,
            "no number passes as a bound"
        );
    }

    /// A reader that meets a quick commit starts again, and the next commits store their number.
    #[test]
    fn crossed_reader_repeats() {
        let (numbers, mut numbering) = (Numbers::new(1), Numbering::default());
        let mut fixed = 0;
        let mut commit = |last| {
            let number = numbering.next(&numbers, last, 1, Buffer);
            numbers.show(number, || Ok(())).unwrap();
            number.stored
        };
        let fix = || {
            fixed += 1;
            assert_eq!(commit(fixed), fixed == 2);
            Ok(())
        };
        // The second commit is in the state that was fixed, and the file tells so.
        assert_eq!(numbers.of_state(fix, || Ok(3)).unwrap(), 3);
        assert_eq!(fixed, 2);
        assert_eq!(numbers.last(), Some(3));
        for last in 3..NUMBERED.into() {
            assert!(commit(last), "{last}");
        }
        let quick = (100..103).filter(|last| !commit(*last)).count();
        assert!(quick > 0, "commits are quick again");
        let state = numbers.of_state(|| Ok(()), || panic!("nothing was committed meanwhile"));
        assert_eq!(state.unwrap(), 103);
    }
}
