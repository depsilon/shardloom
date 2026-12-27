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

/// The operator proves whether two reductions may overlap. A movable
/// state always has a single owner, including while it is in a mailbox.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::local_primitives::prepared_relational) enum Ownership {
    Move,
    Split,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::local_primitives::prepared_relational) enum Schedule {
    /// Each lane owns its assigned ranges.
    #[default]
    Ranges,
    /// A single physical cursor feeds a bounded window of partials.
    Batches,
    /// Live cursors can exchange work with available lanes.
    Assist { extra: usize, ownership: Ownership },
}

struct Job<T, R> {
    input: (Option<R>, T),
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
        reduce: impl Fn(Option<R>, T) -> Result<R>,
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
            let Ok(Job {
                input: (prior, batch),
                reply,
            }) = rx.recv()
            else {
                return Ok(worked);
            };
            worked = true;
            // Report an operator failure on the cursor that lent this
            // batch. A helper position has no physical source ordinal.
            let _ = reply.send(guarded(|| reduce(prior, batch)));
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
    fn offer(
        &self,
        input: (Option<R>, T),
    ) -> std::result::Result<Receiver<Result<R>>, (Option<R>, T)> {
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

    /// A cursor owns the current state or its pending reply. Independent
    /// summaries can overlap, but a growing state moves between workers
    /// without a second copy. In either case consume replies in input
    /// order, even if a later operation or the decoder has failed.
    pub(in crate::local_primitives::prepared_relational) fn run<S>(
        &self,
        ownership: Ownership,
        read: impl FnOnce(&mut dyn FnMut(T) -> Result<()>) -> Result<S>,
        mut reduce: impl FnMut(Option<R>, T) -> Result<R>,
        mut combine: impl FnMut(&mut R, R) -> Result<()>,
    ) -> Result<(S, Option<R>)> {
        let mut pending: Option<Receiver<Result<R>>> = None;
        let mut state = None;
        let mut publish = |state: &mut Option<R>, result: Result<R>| {
            let value = result?;
            if let Some(current) = state {
                combine(current, value)
            } else {
                *state = Some(value);
                Ok(())
            }
        };
        let receive = |rx: Receiver<Result<R>>| {
            rx.recv()
                .map_err(|_| failed("range helper lost its result"))?
        };
        let report = read(&mut |batch| {
            if let Some(earlier) = pending.take() {
                if ownership == Ownership::Split {
                    let local = guarded(|| reduce(None, batch));
                    publish(&mut state, receive(earlier))?;
                    return publish(&mut state, local);
                }
                debug_assert!(state.is_none());
                state = Some(receive(earlier)?);
            }
            // A late helper is useful even if the first batch ran here.
            // Transfer all earlier contributions with the next portion.
            match self.offer((state.take(), batch)) {
                Ok(result) => pending = Some(result),
                Err((prior, batch)) => state = Some(reduce(prior, batch)?),
            }
            Ok(())
        });
        if let Some(earlier) = pending {
            publish(&mut state, receive(earlier))?;
        }
        Ok((report?, state))
    }
}

#[cfg(test)]
#[path = "local_primitive_relational_range_assist_tests.rs"]
mod tests;
