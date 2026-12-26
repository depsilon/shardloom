//! Exclusive native execution and resource configuration share one wait policy.
//!
//! The mutex protects only admission state. No lock is held while a provider,
//! operator or incremental consumer runs. A release wakes waiters immediately.
//! External cancellation flags have no notifier, so also check them periodically.

use super::resident_error;
use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use std::{
    marker::PhantomData,
    sync::{Condvar, Mutex, MutexGuard},
    thread::{self, ThreadId},
    time::Duration,
};

#[derive(Default)]
struct State {
    active: Option<ThreadId>,
    waiting_for_consumer: bool,
    waiters: usize,
    entered_panicking: bool,
    poisoned: bool,
}

#[derive(Default)]
pub(super) struct ExclusiveAdmission {
    state: Mutex<State>,
    changed: Condvar,
}

// Keep the original guard's thread affinity. A returned operation must clear
// its caller's lock-order state on that same thread.
pub(super) struct ExclusivePermit<'a> {
    admission: &'a ExclusiveAdmission,
    _thread: PhantomData<MutexGuard<'a, ()>>,
}

impl ExclusiveAdmission {
    pub(super) fn enter(&self, cancellation: &CancellationToken) -> Result<ExclusivePermit<'_>> {
        self.acquire(cancellation, false)
    }

    pub(super) fn acquire(
        &self,
        cancellation: &CancellationToken,
        nested: bool,
    ) -> Result<ExclusivePermit<'_>> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        let thread = thread::current().id();
        loop {
            cancellation.check()?;
            if state.poisoned {
                return Err(poisoned());
            }
            let Some(owner) = state.active else {
                return Ok(self.claim(&mut state, thread));
            };
            if owner == thread {
                return Err(resident_error(
                    "recursive calls on the same session are not admitted; borrow the current native context",
                ));
            }
            if nested {
                return Err(resident_error(
                    "a nested operation cannot wait for another busy session; finish the other operation before transferring its columnar data",
                ));
            }
            if state.waiting_for_consumer {
                return Err(resident_error(
                    "another operation is waiting for its incremental consumer; continue or close that stream before starting another operation on this session",
                ));
            }
            state.waiters += 1;
            state = self
                .changed
                .wait_timeout(state, Duration::from_millis(5))
                .map_err(|_| poisoned())?
                .0;
            state.waiters -= 1;
        }
    }

    #[cfg(any(
        all(test, unix, feature = "vortex-write"),
        all(
            unix,
            feature = "vortex-local-primitives",
            feature = "vortex-write",
            feature = "universal-format-io"
        )
    ))]
    pub(super) fn try_enter(&self) -> Result<Option<ExclusivePermit<'_>>> {
        let mut state = match self.state.try_lock() {
            Ok(state) => state,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(None),
            Err(std::sync::TryLockError::Poisoned(_)) => return Err(poisoned()),
        };
        if state.poisoned {
            return Err(poisoned());
        }
        if state.active.is_some() {
            return Ok(None);
        }
        Ok(Some(self.claim(&mut state, thread::current().id())))
    }

    fn claim(&self, state: &mut State, thread: ThreadId) -> ExclusivePermit<'_> {
        state.active = Some(thread);
        state.entered_panicking = thread::panicking();
        ExclusivePermit {
            admission: self,
            _thread: PhantomData,
        }
    }

    pub(super) fn with_consumer_wait<T>(&self, wait: impl FnOnce() -> Result<T>) -> Result<T> {
        let mut state = self.state.lock().map_err(|_| poisoned())?;
        if state.active != Some(thread::current().id()) {
            return Err(resident_error(
                "consumer waiting requires an admitted operation",
            ));
        }
        let previous = std::mem::replace(&mut state.waiting_for_consumer, true);
        if state.waiters != 0 {
            self.changed.notify_all();
        }
        drop(state);
        let _restore = ConsumerWait(self, previous);
        wait()
    }

    #[cfg(test)]
    pub(super) fn waiting(&self) -> usize {
        self.state.lock().unwrap().waiters
    }
}

fn poisoned() -> shardloom_core::ShardLoomError {
    resident_error("session admission poisoned")
}

struct ConsumerWait<'a>(&'a ExclusiveAdmission, bool);

impl Drop for ConsumerWait<'_> {
    fn drop(&mut self) {
        self.0
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .waiting_for_consumer = self.1;
    }
}

impl Drop for ExclusivePermit<'_> {
    fn drop(&mut self) {
        let mut state = self
            .admission
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // A panic in admitted code used to poison the long-held mutex. Keep
        // that refusal even though the state lock is now short-lived.
        state.poisoned |= thread::panicking() && !state.entered_panicking;
        state.active = None;
        if state.waiters != 0 {
            self.admission.changed.notify_all();
        }
    }
}
