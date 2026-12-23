// SPDX-License-Identifier: MIT OR Apache-2.0
//! A value that many threads use at the same time, until it is taken away from all of them.

use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(feature = "fjall")]
use std::sync::{PoisonError, RwLock};

#[cfg(feature = "fjall")]
use crate::error::{Error, Result};

#[cfg(feature = "fjall")]
/// Each part holds a clone of the value, so that threads seldom meet at one lock.
pub(crate) struct Gate<T>(Box<[Part<T>]>);

#[cfg(feature = "fjall")]
/// Threads that use different parts share no cache line.
#[repr(align(128))]
struct Part<T>(RwLock<Option<T>>);

#[cfg(feature = "fjall")]
impl<T: Clone> Gate<T> {
    pub(crate) fn new(value: &T) -> Self {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        let part = |_| Part(RwLock::new(Some(value.clone())));
        Self((0..cores.clamp(4, 32)).map(part).collect())
    }

    /// Runs `work` on the value, or fails once it was taken away. `work` must not come here
    /// again, since a [`Self::close`] that waits would hold it up for ever.
    #[inline]
    pub(crate) fn with<R>(&self, work: impl FnOnce(&T) -> Result<R>) -> Result<R> {
        let Part(value) = &self.0[thread_number() % self.0.len()];
        let value = value.read().unwrap_or_else(PoisonError::into_inner);
        value.as_ref().map_or_else(|| Err(Error::closed()), work)
    }

    /// Waits for those who use the value and drops it.
    pub(crate) fn close(&self) {
        for Part(value) in &self.0 {
            let mut value = value.write().unwrap_or_else(PoisonError::into_inner);
            drop(value.take());
        }
    }
}

/// A number of this thread, to spread threads over the parts of something.
#[inline]
pub(crate) fn thread_number() -> usize {
    static LAST: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static OWN: usize = LAST.fetch_add(1, Ordering::Relaxed);
    }
    OWN.with(|own| *own)
}

#[cfg(test)]
type Pause = (&'static str, Box<dyn FnOnce()>);

#[cfg(test)]
thread_local! {
    /// Runs once when this thread comes to the named place, where others could come in between.
    pub(crate) static PAUSE: std::cell::RefCell<Option<Pause>> = const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn pause(place: &str) {
    if PAUSE.with_borrow(|pause| pause.as_ref().is_some_and(|(at, _)| *at == place))
        && let Some((_, hook)) = PAUSE.take()
    {
        hook();
    }
}
