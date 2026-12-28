//! A one-shot rendezvous used by `flush`: every worker passes it through the pipeline, and the
//! folder completes it once all of them have arrived.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

pub(crate) struct Barrier {
    remaining: AtomicUsize,
    done: Mutex<bool>,
    signal: Condvar,
}

impl Barrier {
    pub(crate) fn new(parties: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(parties),
            done: Mutex::new(false),
            signal: Condvar::new(),
        }
    }

    /// Record one party's arrival. `true` for the last one.
    pub(crate) fn arrive(&self) -> bool {
        self.remaining.fetch_sub(1, Ordering::AcqRel) == 1
    }

    pub(crate) fn complete(&self) {
        *self.done.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.signal.notify_all();
    }

    /// Wait up to `timeout` for completion. `true` once complete.
    pub(crate) fn wait(&self, timeout: Duration) -> bool {
        let guard = self.done.lock().unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .signal
            .wait_timeout_while(guard, timeout, |done| !*done)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }
}
