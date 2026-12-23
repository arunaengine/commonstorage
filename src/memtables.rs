// SPDX-License-Identifier: MIT OR Apache-2.0
//! Frees the memtables of Fjall on a thread of its own. Fjall lets go of one while it holds a lock
//! that every write to the keyspace needs, and with many rows that takes some 100 milliseconds.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use lsm_tree::Memtable;

use crate::changes::KeyspaceId;
use crate::error::Result;

/// Pause between two looks at memtables that Fjall still needs.
const POLL: Duration = Duration::from_millis(20);
/// Looks at the others, once a second, after the last commits. One of them may be flushed late.
const LATE_LOOKS: u32 = 60;

/// Holds each memtable, so that Fjall is never the last one to do so.
pub(crate) struct Memtables {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

#[derive(Default)]
struct Shared {
    held: Mutex<Held>,
    wake: Condvar,
}

#[derive(Default)]
struct Held {
    /// The one that each keyspace writes to, as far as this knows.
    active: HashMap<KeyspaceId, Arc<Memtable>>,
    /// Those that are to be flushed.
    sealed: Vec<Arc<Memtable>>,
    looks: u32,
    stopped: bool,
}

impl Memtables {
    pub(crate) fn new() -> Result<Self> {
        let shared = Arc::new(Shared::default());
        let thread = {
            let shared = Arc::clone(&shared);
            let builder = std::thread::Builder::new().name("fjall-memtables".to_owned());
            builder.spawn(move || shared.run())?
        };
        let thread = Mutex::new(Some(thread));
        Ok(Self { shared, thread })
    }

    /// Takes the memtables that keyspaces write to now.
    pub(crate) fn hold(&self, active: impl Iterator<Item = (KeyspaceId, Arc<Memtable>)>) {
        let mut held = self.shared.lock();
        let held = &mut *held;
        for (id, memtable) in active {
            let same = |known: &Arc<Memtable>| Arc::ptr_eq(known, &memtable);
            if !held.active.get(&id).is_some_and(same) {
                held.sealed.extend(held.active.insert(id, memtable));
            }
        }
        if held.looks == 0 || !held.sealed.is_empty() {
            self.shared.wake.notify_one();
        }
        held.looks = LATE_LOOKS;
    }

    /// Lets go of all memtables and ends the thread.
    pub(crate) fn stop(&self) {
        self.shared.lock().stopped = true;
        self.shared.wake.notify_one();
        let thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(thread) = { thread }.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for Memtables {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn run(&self) {
        let mut held = self.lock();
        while !held.stopped {
            let free = held.take_free();
            if !free.is_empty() {
                drop(held);
                drop(free);
                held = self.lock();
                continue;
            }
            held = match (held.sealed.is_empty(), held.looks) {
                (true, 0) => (self.wake.wait(held)).unwrap_or_else(PoisonError::into_inner),
                (idle, _) => {
                    let pause = if idle { Duration::from_secs(1) } else { POLL };
                    let waited = self.wake.wait_timeout(held, pause);
                    let (mut held, _) = waited.unwrap_or_else(PoisonError::into_inner);
                    held.looks = held.looks.saturating_sub(u32::from(idle));
                    held
                }
            };
        }
        let last = std::mem::take(&mut *held);
        held.stopped = true;
        drop(held);
        drop(last);
    }
}

impl Held {
    /// Takes the memtables that nobody else has any more.
    fn take_free(&mut self) -> Vec<Arc<Memtable>> {
        let is_free = |memtable: &Arc<Memtable>| Arc::strong_count(memtable) == 1;
        let sealed = self.sealed.extract_if(.., |memtable| is_free(memtable));
        let flushed = self.active.extract_if(|_, memtable| is_free(memtable));
        sealed
            .chain(flushed.map(|(_, memtable)| memtable))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Weak};
    use std::time::{Duration, Instant};

    use lsm_tree::Memtable;

    use super::Memtables;

    fn wait_free(memtable: &Weak<Memtable>) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while memtable.strong_count() > 0 {
            assert!(Instant::now() < deadline, "the memtable stays");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Each memtable stays as long as another has it, and goes once nobody does, whether or not
    /// its keyspace has a new one.
    #[test]
    fn last_holder_frees() {
        let memtables = Memtables::new().unwrap();
        let [first, second, third] = [1, 2, 3].map(|id| Arc::new(Memtable::new(id)));
        memtables.hold([(1, Arc::clone(&first)), (2, Arc::clone(&third))].into_iter());
        memtables.hold([(1, Arc::clone(&first))].into_iter());
        memtables.hold([(1, Arc::clone(&second))].into_iter());
        std::thread::sleep(super::POLL * 3);
        let counts = [&first, &second, &third].map(Arc::strong_count);
        assert_eq!(counts, [2; 3]);
        for memtable in [first, third] {
            let weak = Arc::downgrade(&memtable);
            drop(memtable);
            wait_free(&weak);
        }
        assert_eq!(Arc::strong_count(&second), 2);
        memtables.stop();
        assert_eq!(Arc::strong_count(&second), 1);
    }
}
