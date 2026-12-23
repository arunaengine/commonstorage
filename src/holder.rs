// SPDX-License-Identifier: MIT OR Apache-2.0
//! Frees what holds many rows on a thread of its own, since that can take 100 milliseconds. Fjall
//! would free a memtable while it holds a lock that every write to the keyspace needs, and SQLite
//! commits would wait for a layer.

use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::changes::KeyspaceId;
use crate::error::Result;

/// Pause between two looks at what others still need.
const POLL: Duration = Duration::from_millis(20);
/// Looks at what is in use, once a second, after the last commits. Fjall may flush one of them late.
#[cfg(feature = "fjall")]
const LATE_LOOKS: u32 = 60;

/// Holds each part of the rows, so that nobody else is the last one to do so.
pub(crate) struct LastHolder<T> {
    shared: Arc<Shared<T>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

struct Shared<T> {
    held: Mutex<Held<T>>,
    wake: Condvar,
}

struct Held<T> {
    /// The one that each keyspace writes to, as far as this knows.
    active: HashMap<KeyspaceId, Arc<T>>,
    /// Those that take no more rows.
    sealed: Vec<Arc<T>>,
    looks: u32,
    stopped: bool,
}

impl<T> Default for Held<T> {
    fn default() -> Self {
        Self {
            active: HashMap::new(),
            sealed: Vec::new(),
            looks: 0,
            stopped: false,
        }
    }
}

impl<T: Send + Sync + 'static> LastHolder<T> {
    pub(crate) fn new() -> Result<Self> {
        let shared = Arc::new(Shared {
            held: Mutex::default(),
            wake: Condvar::new(),
        });
        let thread = {
            let shared = Arc::clone(&shared);
            let builder = std::thread::Builder::new().name("commonstorage-free".to_owned());
            builder.spawn(move || shared.run())?
        };
        let thread = Mutex::new(Some(thread));
        Ok(Self { shared, thread })
    }

    /// Takes one that gets no more rows.
    #[cfg(feature = "sqlite")]
    pub(crate) fn keep(&self, sealed: Arc<T>) {
        self.shared.lock().sealed.push(sealed);
        self.shared.wake.notify_one();
    }

    /// Takes those that keyspaces write to now.
    #[cfg(feature = "fjall")]
    pub(crate) fn hold(&self, active: impl Iterator<Item = (KeyspaceId, Arc<T>)>) {
        let mut held = self.shared.lock();
        let held = &mut *held;
        for (id, rows) in active {
            let same = |known: &Arc<T>| Arc::ptr_eq(known, &rows);
            if !held.active.get(&id).is_some_and(same) {
                held.sealed.extend(held.active.insert(id, rows));
            }
        }
        if held.looks == 0 || !held.sealed.is_empty() {
            self.shared.wake.notify_one();
        }
        held.looks = LATE_LOOKS;
    }
}

impl<T> LastHolder<T> {
    /// Lets go of all and ends the thread.
    pub(crate) fn stop(&self) {
        self.shared.lock().stopped = true;
        self.shared.wake.notify_one();
        let thread = self.thread.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(thread) = { thread }.take() {
            let _ = thread.join();
        }
    }
}

impl<T> Drop for LastHolder<T> {
    fn drop(&mut self) {
        self.stop();
    }
}

impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, Held<T>> {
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

impl<T> Held<T> {
    /// Takes those that nobody else has any more.
    fn take_free(&mut self) -> Vec<Arc<T>> {
        let is_free = |rows: &Arc<T>| Arc::strong_count(rows) == 1;
        let sealed = self.sealed.extract_if(.., |rows| is_free(rows));
        let flushed = self.active.extract_if(|_, rows| is_free(rows));
        sealed
            .chain(flushed.map(|(_, memtable)| memtable))
            .collect()
    }
}

#[cfg(all(test, feature = "fjall", feature = "sqlite"))]
mod tests {
    use std::sync::{Arc, Weak};
    use std::time::{Duration, Instant};

    use super::LastHolder;

    fn wait_free<T>(rows: &Weak<T>) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while rows.strong_count() > 0 {
            assert!(Instant::now() < deadline, "the rows stay");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Each part stays as long as another has it, and goes once nobody does, whether or not its
    /// keyspace has a new one.
    #[test]
    fn last_holder_frees() {
        let holder = LastHolder::new().unwrap();
        let [first, second, third, fourth] = [1, 2, 3, 4].map(Arc::new);
        holder.hold([(1, Arc::clone(&first)), (2, Arc::clone(&third))].into_iter());
        holder.hold([(1, Arc::clone(&first))].into_iter());
        holder.hold([(1, Arc::clone(&second))].into_iter());
        holder.keep(Arc::clone(&fourth));
        std::thread::sleep(super::POLL * 3);
        let counts = [&first, &second, &third, &fourth].map(Arc::strong_count);
        assert_eq!(counts, [2; 4]);
        for rows in [first, third, fourth] {
            let weak = Arc::downgrade(&rows);
            drop(rows);
            wait_free(&weak);
        }
        assert_eq!(Arc::strong_count(&second), 2);
        holder.stop();
        assert_eq!(Arc::strong_count(&second), 1);
    }
}
