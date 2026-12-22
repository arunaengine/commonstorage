// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lets callers that wait for the disk at the same time share one sync.

use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use crate::error::{Error, ErrorKind, Result};

/// Shares syncs of one durability. A sync serves everyone who asked before it began.
#[derive(Default)]
pub(crate) struct SyncGate {
    state: Mutex<SyncState>,
    ended: Condvar,
}

#[derive(Default)]
struct SyncState {
    /// Number of the last sync that began.
    begun: u64,
    running: bool,
    /// Number of the last sync that succeeded.
    succeeded: u64,
    /// Every commit up to this sequence is on disk.
    covered: Option<u64>,
    failed: Option<Error>,
}

impl SyncGate {
    /// Returns once a sync that began after this call succeeded, running it when nobody else
    /// does, and tells what is on disk now. A sync that would cover nothing new is skipped.
    pub(crate) fn wait(
        &self,
        sequence: impl Fn() -> Result<u64>,
        sync: impl FnOnce() -> Result<()>,
    ) -> Result<Option<u64>> {
        // An unknown number only means that no sync can be skipped.
        let wanted = sequence().ok();
        let mut state = self.lock();
        let needed = state.begun + 1;
        loop {
            let on_disk = wanted.is_some() && state.covered >= wanted;
            if state.succeeded >= needed || on_disk {
                return Ok(state.covered);
            }
            if let Some(error) = &state.failed {
                return Err(error.clone());
            }
            if !state.running {
                break;
            }
            state = (self.ended.wait(state)).unwrap_or_else(PoisonError::into_inner);
        }
        state.begun += 1;
        state.running = true;
        let number = state.begun;
        drop(state);
        let mut turn = Turn {
            gate: self,
            outcome: Err(Error::new(ErrorKind::Io, "the sync did not finish")),
        };
        // Read before the sync begins, so everything up to it is covered.
        let covered = sequence().ok().or(wanted);
        turn.outcome = sync().map(|()| (number, covered));
        turn.outcome.clone().map(|(_, covered)| covered)
    }

    /// Notes that everything up to `sequence` reached the disk without this gate.
    pub(crate) fn cover(&self, sequence: Option<u64>) {
        let mut state = self.lock();
        state.covered = state.covered.max(sequence);
    }

    fn lock(&self) -> MutexGuard<'_, SyncState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Ends a running sync also when it panics, so nobody waits forever.
struct Turn<'a> {
    gate: &'a SyncGate,
    outcome: Result<(u64, Option<u64>)>,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock();
        state.running = false;
        match &self.outcome {
            Ok((number, covered)) => {
                state.succeeded = *number;
                state.covered = state.covered.max(*covered);
            }
            // Without a certain failure the next waiting caller tries again.
            Err(error) if error.is_unapplied() => {}
            Err(error) => state.failed = Some(error.clone()),
        }
        drop(state);
        self.gate.ended.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;

    use super::SyncGate;
    use crate::error::{Error, ErrorKind};

    #[test]
    fn skips_covered_sync() {
        let gate = SyncGate::default();
        let syncs = AtomicU64::new(0);
        let sync = || {
            syncs.fetch_add(1, Ordering::SeqCst);
            Ok(())
        };
        gate.wait(|| Ok(4), sync).unwrap();
        gate.wait(|| Ok(4), sync).unwrap();
        assert_eq!(syncs.load(Ordering::SeqCst), 1);
        gate.wait(|| Ok(5), sync).unwrap();
        assert_eq!(syncs.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn waiting_callers_share() {
        let gate = Arc::new(SyncGate::default());
        let sequence = Arc::new(AtomicU64::new(1));
        let syncs = Arc::new(AtomicU64::new(0));
        let (entered_tx, entered) = mpsc::channel();
        let (release, release_rx) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            let (first, seen, count) = (gate.clone(), sequence.clone(), syncs.clone());
            scope.spawn(move || {
                let sync = || {
                    count.fetch_add(1, Ordering::SeqCst);
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                };
                (first.wait(|| Ok(seen.load(Ordering::SeqCst)), sync)).unwrap();
            });
            entered.recv().unwrap();
            // Committed while the first sync ran, so that one covers none of these callers.
            sequence.store(2, Ordering::SeqCst);
            let (asked_tx, asked) = mpsc::channel();
            for _ in 0..8 {
                let (gate, seen, count) = (gate.clone(), sequence.clone(), syncs.clone());
                let asked_tx = asked_tx.clone();
                scope.spawn(move || {
                    let sequence = || {
                        let _ = asked_tx.send(());
                        Ok(seen.load(Ordering::SeqCst))
                    };
                    let sync = || {
                        count.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    };
                    gate.wait(sequence, sync).unwrap();
                });
            }
            for _ in 0..8 {
                asked.recv().unwrap();
            }
            release.send(()).unwrap();
        });
        assert_eq!(syncs.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn unknown_sequence_syncs() {
        let gate = SyncGate::default();
        let unknown = || Err(Error::new(ErrorKind::Io, "too many open files"));
        assert_eq!(gate.wait(unknown, || Ok(())).unwrap(), None);
        assert_eq!(gate.wait(|| Ok(3), || Ok(())).unwrap(), Some(3));
        assert_eq!(
            gate.wait(|| Ok(3), || panic!("already on disk")).unwrap(),
            Some(3)
        );
    }

    #[test]
    fn failure_reaches_waiters() {
        let gate = SyncGate::default();
        let failed = gate.wait(|| Ok(1), || Err(Error::new(ErrorKind::Io, "no disk")));
        assert_eq!(failed.unwrap_err().kind(), ErrorKind::Io);
        let later = gate.wait(|| Ok(2), || panic!("a failed gate syncs no more"));
        assert_eq!(later.unwrap_err().kind(), ErrorKind::Io);
    }
}
