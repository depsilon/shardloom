// SPDX-License-Identifier: Apache-2.0
//! A worker that finishes its own range can reduce an owned portion of
//! any live cursor. Helpers never open a cursor or wait on a queued task.
//! The reader owns the one outstanding reply and publishes in source order.
use super::{NativeExecutionContext, Result, failed, guarded};
use crate::local_primitives::native_capacity::ReservedVec;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, SyncSender},
};

struct Job<T, R> {
    input: T,
    reply: SyncSender<Result<R>>,
}

struct Active<T, R> {
    readers: usize,
    waiting: ReservedVec<SyncSender<Job<T, R>>>,
}

pub(in crate::local_primitives::prepared_relational) struct Exchange<T, R> {
    active: Mutex<Active<T, R>>,
    available: AtomicUsize,
}

impl<T, R> Exchange<T, R> {
    pub(in crate::local_primitives::prepared_relational) fn new(
        ctx: &NativeExecutionContext<'_>,
        lanes: usize,
    ) -> Result<Self> {
        Ok(Self {
            active: Mutex::new(Active {
                readers: 0,
                waiting: ReservedVec::with_capacity(ctx.memory(), lanes)?,
            }),
            available: AtomicUsize::new(0),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Active<T, R>> {
        // No work, I/O or blocking channel operation runs under this lock.
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(in crate::local_primitives::prepared_relational) fn reader(&self) -> Reader<'_, T, R> {
        self.lock().readers += 1;
        Reader { exchange: self }
    }

    /// Only a running reader can keep a helper alive. Unstarted jobs and
    /// queued readers cannot cause a cycle, even with a narrower pool.
    pub(in crate::local_primitives::prepared_relational) fn help(
        &self,
        reduce: impl Fn(T) -> Result<R>,
    ) -> Result<bool> {
        let mut worked = false;
        loop {
            let (tx, rx) = mpsc::sync_channel(1);
            {
                let mut active = self.lock();
                if active.readers == 0 {
                    return Ok(worked);
                }
                active.waiting.push(tx)?;
                self.available
                    .store(active.waiting.values.len(), Ordering::Relaxed);
            }
            let Ok(Job { input, reply }) = rx.recv() else {
                return Ok(worked);
            };
            worked = true;
            // Report an operator failure on the cursor that lent this
            // batch. A helper position has no physical source ordinal.
            let _ = reply.send(guarded(|| reduce(input)));
        }
    }
}

pub(in crate::local_primitives::prepared_relational) struct Reader<'a, T, R> {
    exchange: &'a Exchange<T, R>,
}

impl<T, R> Drop for Reader<'_, T, R> {
    fn drop(&mut self) {
        let mut active = self.exchange.lock();
        active.readers -= 1;
        if active.readers == 0 {
            self.exchange.available.store(0, Ordering::Relaxed);
            active.waiting.values.clear();
        }
    }
}

impl<T, R> Reader<'_, T, R> {
    /// A stale availability hint can only keep work local. Ownership
    /// changes under the lock and the one-use mailbox is always empty.
    fn offer(&self, input: T) -> std::result::Result<Receiver<Result<R>>, T> {
        if self.exchange.available.load(Ordering::Relaxed) == 0 {
            return Err(input);
        }
        let helper = {
            let mut active = self.exchange.lock();
            let helper = active.waiting.values.pop();
            self.exchange
                .available
                .store(active.waiting.values.len(), Ordering::Relaxed);
            helper
        };
        let Some(helper) = helper else {
            return Err(input);
        };
        let (reply, rx) = mpsc::sync_channel(1);
        helper.send(Job { input, reply }).map_err(|e| e.0.input)?;
        Ok(rx)
    }

    /// At most one earlier result is in flight. If another portion
    /// arrives meanwhile, reduce it here before waiting. Always commit
    /// the earlier result first, including errors at the reader boundary.
    pub(in crate::local_primitives::prepared_relational) fn run<S>(
        &self,
        read: impl FnOnce(&mut dyn FnMut(T) -> Result<()>) -> Result<S>,
        reduce: impl Fn(T) -> Result<R>,
        mut commit: impl FnMut(R) -> Result<()>,
    ) -> Result<S> {
        let mut pending: Option<Receiver<Result<R>>> = None;
        let publish = |rx: Receiver<Result<R>>| {
            rx.recv()
                .map_err(|_| failed("range helper lost its result"))?
        };
        let report = read(&mut |input| {
            if let Some(earlier) = pending.take() {
                let local = guarded(|| reduce(input));
                commit(publish(earlier)?)?;
                commit(local?)
            } else {
                match self.offer(input) {
                    Ok(result) => pending = Some(result),
                    Err(local) => commit(reduce(local)?)?,
                }
                Ok(())
            }
        });
        if let Some(earlier) = pending {
            commit(publish(earlier)?)?;
        }
        report
    }
}

#[cfg(test)]
#[path = "local_primitive_relational_range_assist_tests.rs"]
mod tests;
