// SPDX-License-Identifier: MIT OR Apache-2.0
//! The numbers of commits. Writing each one would write one page again and again, which costs
//! more than the row of a small commit. So a quick commit leaves a bound in the file that is not
//! below its number, and only memory holds the number itself.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering, fence};
use std::sync::{PoisonError, RwLock, RwLockReadGuard};

use crate::error::Result;

/// Every bound is a multiple of this, and no number of a commit is one.
const COVERED: u64 = 1024;
/// Commits that store their number after it was asked for.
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
    /// Whether the next commits have to store their number.
    wanted: AtomicBool,
    /// Whether the log is being copied, so that each commit may be the first after it.
    copying: AtomicBool,
}

/// A running copy of the log.
pub(crate) struct Copying<'a>(&'a Numbers);

impl Drop for Copying<'_> {
    fn drop(&mut self) {
        // A commit that finds no copy running any more has to find the wish.
        self.0.wanted.store(true, Ordering::SeqCst);
        self.0.copying.store(false, Ordering::SeqCst);
    }
}

/// The number of a commit.
#[derive(Clone, Copy)]
pub(crate) struct Number {
    pub(crate) sequence: u64,
    /// Whether the file holds the number and not only a bound.
    pub(crate) stored: bool,
}

/// Commits that still have to store their number, for the one that writes.
#[derive(Default)]
pub(crate) struct Numbering(u32);

impl Numbers {
    pub(crate) fn new(last: u64) -> Self {
        Self {
            last: AtomicU64::new(last),
            quick: AtomicU64::new(0),
            turn: RwLock::default(),
            numbered: AtomicBool::new(false),
            // The first commit begins the log.
            wanted: AtomicBool::new(true),
            copying: AtomicBool::new(false),
        }
    }

    /// Has to live while the log is copied, one at a time. The first commit after a full copy
    /// begins the log again and syncs its start, so it must not pass as quick.
    pub(crate) fn expect_sync(&self) -> Copying<'_> {
        self.copying.store(true, Ordering::SeqCst);
        Copying(self)
    }

    /// The number of the last visible commit. Whoever finds a later one in the file notes it
    /// before anyone sees its rows, so nobody has seen more.
    pub(crate) fn last(&self) -> u64 {
        self.last.load(Ordering::Acquire)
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
                self.wanted.store(true, Ordering::Relaxed);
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
        if stored.is_multiple_of(COVERED) {
            return Ok(last);
        }
        self.last.fetch_max(stored, Ordering::AcqRel);
        Ok(stored)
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

/// The number of the commit after `last` that holds the writes of `count` callers.
pub(crate) fn next_number(last: u64, count: u64) -> u64 {
    let next = last + count;
    next + u64::from(next.is_multiple_of(COVERED))
}

impl Numbering {
    /// Whether the commit that is about to end may leave a bound.
    pub(crate) fn takes_bound(&mut self, numbers: &Numbers) -> bool {
        if numbers.copying.load(Ordering::SeqCst) {
            return false;
        }
        if numbers.wanted.swap(false, Ordering::SeqCst) {
            self.0 = NUMBERED;
        }
        self.0 == 0
    }

    /// Counts a commit that was asked about and has not failed.
    pub(crate) fn count(&mut self) {
        self.0 = self.0.saturating_sub(1);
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
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use super::{COVERED, NUMBERED, Number, Numbering, Numbers, STATE_TRIES, next_number};

    #[test]
    fn bounds_stay_apart() {
        let (mut last, mut file) = (COVERED - 3, COVERED - 3);
        for step in 0..3 * COVERED {
            let number = Number {
                sequence: next_number(last, 1),
                stored: step % 7 == 0,
            };
            assert!(number.sequence > last && !number.sequence.is_multiple_of(COVERED));
            file = number.in_file(file);
            assert!(file >= number.sequence, "a crash would go back");
            assert_eq!(number.stored, file == number.sequence);
            assert_eq!(number.stored, !file.is_multiple_of(COVERED));
            last = number.sequence;
        }
        assert_eq!(next_number(COVERED - 5, 5), COVERED + 1);
        let quick = |sequence| Number {
            sequence,
            stored: false,
        };
        assert_eq!(quick(COVERED + 1).in_file(2 * COVERED), 2 * COVERED);
        // Only a copy that begins with such a number has one.
        assert_eq!(quick(COVERED).in_file(COVERED), COVERED);
    }

    /// A reader that meets a quick commit starts again, and the next commits store their number.
    /// So do those after a copy of the log.
    #[test]
    fn crossed_reader_repeats() {
        let (numbers, mut numbering) = (Numbers::new(1), Numbering::default());
        let mut commit = || {
            let sequence = numbers.last.load(Ordering::Relaxed) + 1;
            let stored = !numbering.takes_bound(&numbers);
            let number = Number { sequence, stored };
            numbers.show(number, || Ok(())).unwrap();
            numbering.count();
            stored
        };
        let mut numbered = || (0..200).take_while(|_| commit()).count();
        assert_eq!(
            numbered(),
            NUMBERED as usize,
            "the first commits begin the log"
        );
        let last = numbers.last();
        let mut fixed = 0;
        let fix = || {
            fixed += 1;
            assert_eq!(commit(), fixed == 2);
            Ok(())
        };
        // The second commit is in the state that was fixed, and the file tells so.
        assert_eq!(numbers.of_state(fix, || Ok(last + 2)).unwrap(), last + 2);
        assert_eq!(fixed, 2);
        assert_eq!(numbers.last(), last + 2);
        let mut numbered = || (0..200).take_while(|_| commit()).count();
        assert_eq!(numbered(), NUMBERED as usize - 1);
        let copying = numbers.expect_sync();
        assert_eq!(numbered(), 200, "each may be the first after the copy");
        drop(copying);
        assert_eq!(numbered(), NUMBERED as usize);
        let state = numbers.of_state(|| Ok(()), || panic!("nothing was committed meanwhile"));
        assert_eq!(state.unwrap(), numbers.last());
    }

    /// A commit that a reader finds in the file is the last one for all, although the thread that
    /// writes it has not noted it yet.
    #[test]
    fn found_commit_noted() {
        let numbers = Numbers::new(1);
        let (sequence, stored) = (2, true);
        let commit = || {
            assert_eq!(numbers.last(), 1);
            assert_eq!(numbers.of_state(|| Ok(()), || Ok(sequence))?, sequence);
            assert_eq!(numbers.last(), sequence);
            Ok(())
        };
        numbers.show(Number { sequence, stored }, commit).unwrap();
    }

    /// A reader that quick commits cross again and again keeps them out at last.
    #[test]
    fn crossed_reader_waits() {
        let numbers = Numbers::new(1);
        let show = || {
            let sequence = numbers.last.load(Ordering::Relaxed) + 1;
            let stored = false;
            numbers
                .show(Number { sequence, stored }, || Ok(()))
                .unwrap();
        };
        std::thread::scope(|scope| {
            let (mut fixed, mut waiting) = (0, None);
            let fix = || {
                fixed += 1;
                if fixed <= STATE_TRIES {
                    show();
                    return Ok(());
                }
                let commit = waiting.insert(scope.spawn(show));
                std::thread::sleep(Duration::from_millis(100));
                assert!(!commit.is_finished(), "a commit crossed the reader again");
                Ok(())
            };
            // The commit may end before the reader looks again, which then finds a bound.
            let state = numbers.of_state(fix, || Ok(COVERED));
            assert_eq!(state.unwrap(), 1 + STATE_TRIES as u64);
            waiting.unwrap().join().unwrap();
        });
        assert_eq!(numbers.last(), 2 + STATE_TRIES as u64);
    }
}
