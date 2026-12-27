//! Ordered range execution for independently readable source units. The
//! reader supplies its unit count and workspace estimate. The same controller
//! owns credits, admission, cancellation and ordered publication for scans,
//! aggregate partials, join output and whole window partitions.

use super::{NativeExecutionContext, Result, failed};
use crate::resident_session::{ResidentVortexSession, WorkerExecutionDelta};
use shardloom_exec::{
    compute_pool::{CancellationToken, ComputePool, ComputePoolGroup, ComputeTask, WorkerContext},
    live_memory::{Budgeted, MemoryLease},
    pulseweave::flow_inventory_capacity,
};
use std::{
    collections::VecDeque,
    ops::Range,
    sync::{
        Arc,
        atomic::AtomicBool,
        mpsc::{self, Receiver},
    },
};

const TASK_RESERVATION_BYTES: u64 = 4096;
const BOUNDED_CHANNEL_DEPTH: usize = 2;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_range_assist.rs"]
pub(super) mod assist;

#[path = "local_primitive_relational_range_claims.rs"]
mod claims;

/// Each ordered reader can have queued handles, one sender waiting for
/// space and one batch at the consuming operator. Buffer allocations
/// themselves remain charged to the shared memory pool until release.
pub(super) const ORDERED_BATCHES_PER_READER: u64 = BOUNDED_CHANNEL_DEPTH as u64 + 2;
pub(in crate::local_primitives) const MIN_PARALLEL_ROWS: u64 = 16_384;

pub(crate) struct Admission {
    pool: Arc<ComputePool>,
    pub(crate) workers: usize,
    // Source population before the admitted scan's filters and projections.
    pub(super) rows: u64,
    // This is a sizing estimate only. Actual units can have unequal lengths.
    pub(super) mean_rows: usize,
    workspace: u64,
    ranges: Vec<Range<usize>>,
    // A reduction may yield owned partials before completing its range.
    // Ordinary streams need the caller free to drain the ordered consumer.
    yield_partials: bool,
    // Only independently mergeable summaries may leave work unassigned.
    claim_tail: bool,
}

pub(in crate::local_primitives) fn worker_capacity(
    units: usize,
    workspace: u64,
    reader_budget: u64,
    context: &NativeExecutionContext<'_>,
) -> usize {
    let budget = context.memory().snapshot();
    let available = budget.limit_bytes.saturating_sub(budget.reserved_bytes);
    flow_inventory_capacity(
        units,
        context.compute_lanes(),
        available.min(reader_budget),
        workspace,
    )
}

pub(crate) fn admit(
    session: &ResidentVortexSession,
    rows: u64,
    units: usize,
    workspace: u64,
    ranges_per_worker: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Admission>> {
    admit_with_budget(
        session,
        rows,
        units,
        workspace,
        u64::MAX,
        ranges_per_worker,
        context,
    )
}

/// A reader may have a tighter budget than the whole request. Keep the
/// source extent intact and reduce the lane count before partitioning.
/// The ceiling is an estimate, not a replacement for live reservations.
pub(in crate::local_primitives) fn admit_with_budget(
    session: &ResidentVortexSession,
    rows: u64,
    units: usize,
    workspace: u64,
    reader_budget: u64,
    ranges_per_worker: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Admission>> {
    if units < 2 || rows < MIN_PARALLEL_ROWS || context.compute_lanes() <= 1 {
        return Ok(None);
    }
    let workers = worker_capacity(units, workspace, reader_budget, context);
    if workers < 2 {
        return Ok(None);
    }
    session.validate_execution_context(context)?;
    let Some(pool) = context.shared_compute_pool(workers)? else {
        return Ok(None);
    };
    // The calling lane drains and merges while the shared pool reads.
    let workers = workers.min(pool.active_worker_limit().saturating_add(1));
    if workers < 2 {
        return Ok(None);
    }
    let count = workers.saturating_mul(ranges_per_worker.max(1)).min(units);
    Ok(Some(Admission {
        pool,
        workers,
        rows,
        mean_rows: usize::try_from(rows.div_ceil(count as u64)).unwrap_or(usize::MAX),
        ranges: split(units, count),
        yield_partials: false,
        claim_tail: false,
        workspace,
    }))
}

fn split(units: usize, count: usize) -> Vec<Range<usize>> {
    let mut start = 0;
    (0..count)
        .map(|i| {
            let end = start + units / count + usize::from(i < units % count);
            let range = start..end;
            start = end;
            range
        })
        .collect()
}

/// Both forms retain the same task credit and ordered completion slot.
/// A caller producing an early partial publishes it directly, in source order.
enum Completion<T> {
    Pool(ComputeTask<T>),
    Caller(Box<Result<Budgeted<T>>>),
}

fn guarded<T>(run: impl FnOnce() -> Result<T>) -> Result<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(run)).unwrap_or_else(|_| {
        // Match the existing ComputePool panic boundary.
        Err(shardloom_core::ShardLoomError::InvalidOperation(
            "compute worker task panicked; fallback execution was not attempted".into(),
        ))
    })
}

impl<T> Completion<T> {
    fn caller(lease: MemoryLease, run: impl FnOnce() -> Result<T>) -> Self {
        let result = guarded(run).map(|value| Budgeted::new(value, lease));
        #[cfg(all(test, debug_assertions))]
        if result.is_ok() {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.caller_range_partials += 1;
            });
        }
        Self::Caller(Box::new(result))
    }

    fn dispatch(
        pool: &ComputePoolGroup,
        cancel: &CancellationToken,
        lease: MemoryLease,
        run: impl FnOnce() -> Result<T> + Send + 'static,
        caller: bool,
    ) -> Result<Self>
    where
        T: Send + 'static,
    {
        if caller {
            return Ok(Self::caller(lease, run));
        }
        Ok(Self::Pool(pool.submit(
            Budgeted::new(move |_: &WorkerContext, _: &mut MemoryLease| run(), lease),
            // A later failure must not cancel an earlier task before publication.
            CancellationToken::from_shared_flag_with_parent(
                Arc::new(AtomicBool::new(false)),
                cancel,
            ),
        )?))
    }

    fn join(self) -> Result<Budgeted<T>> {
        match self {
            Self::Pool(task) => task.join(),
            Self::Caller(result) => *result,
        }
    }
}

struct Task<B, T> {
    output: Option<Receiver<B>>,
    work: Completion<(T, WorkerExecutionDelta)>,
}

struct Pending<B, T> {
    tasks: VecDeque<Task<B, T>>,
    cancel: CancellationToken,
}

impl<B, T> Drop for Pending<B, T> {
    fn drop(&mut self) {
        if self.tasks.is_empty() {
            return;
        }
        self.cancel.cancel();
        // Every sender has to be unblocked before joining even the first
        // worker. A throttled pool may be serving a later range.
        for task in &mut self.tasks {
            task.output.take();
        }
        while let Some(task) = self.tasks.pop_front() {
            let _ = task.work.join();
        }
    }
}

impl<B, T> Pending<B, T> {
    fn finish_next(
        &mut self,
        context: &NativeExecutionContext<'_>,
        consume: &mut Option<&mut dyn FnMut(B) -> Result<()>>,
        merge: &mut dyn FnMut(T) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        // Keep the current task under the cancellation guard while emitting.
        let current = self
            .tasks
            .front()
            .ok_or_else(|| failed("native range task is absent"))?;
        if let Some(rx) = &current.output {
            let consume = consume
                .as_mut()
                .ok_or_else(|| failed("native range has no consumer"))?;
            while let Ok(batch) = rx.recv() {
                context.check_cancelled()?;
                consume(batch)?;
            }
        }
        let task = self.tasks.pop_front().expect("front range checked above");
        let completed = task.work.join()?;
        context.check_cancelled()?;
        // Keep the task slot charged through ordered merge. Bind the summary
        // after the lease so it drops first if delta accounting fails.
        let (result, _task_credit) = completed.into_parts();
        let (summary, delta) = result;
        context.merge_worker_delta(delta)?;
        merge(summary)
    }
}

impl Admission {
    /// A blocking reduction needs a local state per reader, plus one for the
    /// coordinator. Charge their simultaneous working sets before starting
    /// the first range. Never grow a previously narrowed CPU or memory grant.
    pub(super) fn fit_reduction(
        &mut self,
        state_bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        self.fit_retained(state_bytes, state_bytes, context)
    }

    /// Allow an owned reduction to yield early, without queuing extra
    /// copies of its state. The calling lane can only run the first range
    /// when each lane has one range and no earlier consumer to drain.
    pub(super) fn fit_yielding_reduction(
        &mut self,
        bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        if !self.fit_reduction(bytes, context) || self.ranges.len() != self.workers {
            return false;
        }
        self.yield_partials = true;
        true
    }

    /// A transferred table is retained once across all workers. Only
    /// transient pages and the reader workspace grow with lane count.
    pub(super) fn fit_retained(
        &mut self,
        shared_bytes: u64,
        lane_bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        let budget = context.memory().snapshot();
        let available = budget
            .limit_bytes
            .saturating_sub(budget.reserved_bytes)
            .saturating_sub(shared_bytes);
        let per_lane = self
            .workspace
            .saturating_add(lane_bytes)
            .saturating_add(TASK_RESERVATION_BYTES);
        let workers = flow_inventory_capacity(self.ranges.len(), self.workers, available, per_lane);
        if workers < 2 {
            return false;
        }
        if workers < self.workers {
            let units = self
                .ranges
                .last()
                .expect("admitted ranges are nonempty")
                .end;
            self.ranges = split(units, workers);
            self.workers = workers;
            self.mean_rows =
                usize::try_from(self.rows.div_ceil(workers as u64)).unwrap_or(usize::MAX);
        }
        true
    }

    /// Keep a single physical owner per reader. Extra admitted lanes begin
    /// empty, and a reader can join them when its own range has finished.
    /// A full second wave already has enough independent work to schedule.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn assist_readers(
        &mut self,
        target_rows: usize,
        state_bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Option<usize> {
        let units = self.ranges.last()?.end;
        let readers = self.workers;
        if self.yield_partials
            || self.claim_tail
            || self.ranges.len() != readers
            || units < readers
            || units >= readers.saturating_mul(2)
            || target_rows == 0
            || self.rows / (units as u64) < (target_rows as u64).max(MIN_PARALLEL_ROWS * 8)
        {
            return None;
        }
        // Each reader can overlap a local summary with an earlier reply.
        // All payloads remain charged to their original allocation owners.
        let lanes = worker_capacity(
            readers.saturating_mul(2),
            self.workspace
                .saturating_add(TASK_RESERVATION_BYTES)
                .saturating_add(state_bytes.saturating_mul(3)),
            u64::MAX,
            context,
        )
        .min(self.pool.active_worker_limit().saturating_add(1));
        if lanes < readers {
            return None;
        }
        self.workers = lanes;
        self.ranges = split(units, lanes);
        Some(lanes.saturating_sub(units))
    }

    /// A reduction with fewer large physical units than lanes can overlap
    /// its last readers with their consumers. An uneven window gets a full
    /// wave of independent units first. Only the tail needs paired tasks.
    /// Each pair produces exactly one ordered summary.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn pipeline_readers(
        &mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Range<usize> {
        let units = self.ranges.last().map_or(0, |r| r.end);
        if self.yield_partials
            || self.ranges.len() != self.workers
            || units < self.workers
            || units >= self.workers.saturating_mul(2)
            || self.rows / (units as u64) < MIN_PARALLEL_ROWS * 8
        {
            return 0..0;
        }
        let lanes = worker_capacity(
            self.workers.saturating_mul(2),
            self.workspace.saturating_add(TASK_RESERVATION_BYTES),
            u64::MAX,
            context,
        )
        .min(self.pool.active_worker_limit().saturating_add(1));
        let (first, spare) = if units == self.workers {
            (0, lanes.saturating_sub(units))
        } else if lanes >= self.workers {
            (self.workers, 2 * self.workers - units)
        } else {
            return 0..0;
        };
        let pairs = first..first + spare.min(units - first);
        if !pairs.is_empty() {
            self.ranges = (0..units)
                .flat_map(|unit| {
                    std::iter::repeat_n(unit..unit + 1, 1 + usize::from(pairs.contains(&unit)))
                })
                .collect();
            if first == 0 {
                self.workers = lanes;
            }
        }
        pairs
    }

    pub(super) fn task_count(&self) -> usize {
        self.ranges.len()
    }

    /// Run at most one pre-framed unit on each admitted lane. EOF or a
    /// record that needs the cursor can shorten the last window. Keep
    /// the caller as its final lane and publish in original input order.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(crate) fn run_units<U, T>(
        mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        units: Vec<U>,
        worker: impl Fn(U, &NativeExecutionContext<'_>) -> Result<T> + Send + Sync + 'static,
        merge: impl FnMut(T) -> Result<()>,
    ) -> Result<()>
    where
        U: Send + 'static,
        T: Send + 'static,
    {
        if units.is_empty() {
            return Ok(());
        }
        if units.len() > self.workers {
            return Err(failed("input window exceeds its admitted lanes"));
        }
        self.workers = units.len();
        self.ranges.clear();
        self.ranges.extend((0..self.workers).map(|i| i..i + 1));
        // A slot hands over sole ownership once. No work runs under the lock.
        let units = units
            .into_iter()
            .map(|unit| std::sync::Mutex::new(Some(unit)))
            .collect::<Vec<_>>();
        self.run::<(), _, _>(
            session,
            context,
            move |range, ctx, _| {
                let unit = units[range.start]
                    .lock()
                    .map_err(|_| failed("input unit owner poisoned"))?
                    .take()
                    .ok_or_else(|| failed("input unit already consumed"))?;
                worker(unit, ctx)
            },
            None,
            merge,
        )
    }

    /// A single cursor can hand off independent owned batches even when it
    /// cannot be split into ranges. Keep the same lane grant, ordered joins
    /// and cancellation boundary. Never read ahead past the admitted window.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn reduce_stream<U, T, R>(
        self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        read: impl FnOnce(&mut dyn FnMut(U) -> Result<()>) -> Result<R>,
        worker: impl Fn(U, &NativeExecutionContext<'_>) -> Result<T> + Send + Sync + 'static,
        mut merge: impl FnMut(T) -> Result<()>,
    ) -> Result<R>
    where
        U: Send + 'static,
        T: Send + 'static,
    {
        let cancel = CancellationToken::from_shared_flag_with_parent(
            Arc::new(AtomicBool::new(false)),
            context.cancellation(),
        );
        let scope = session.worker_execution_scope(context, cancel.clone())?;
        let background = self.workers.saturating_sub(1);
        let _lanes = context.lease_background(background)?;
        let pool = ComputePoolGroup::new(self.pool, background)?;
        let mut active = Pending::<(), T> {
            tasks: VecDeque::with_capacity(self.workers),
            cancel,
        };
        let worker = Arc::new(worker);
        let mut ordinal = 0usize;
        let mut failed_merge = false;
        let report = read(&mut |unit| {
            context.check_cancelled()?;
            let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
            let scope = scope.clone();
            let worker = Arc::clone(&worker);
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| failed("batch ordinal overflow"))?;
            let work = Completion::dispatch(
                &pool,
                &active.cancel,
                lease,
                move || scope.with_context(|ctx| worker(unit, ctx)),
                ordinal.is_multiple_of(self.workers),
            )?;
            active.tasks.push_back(Task { output: None, work });
            if active.tasks.len() == self.workers {
                let next = active.finish_next(context, &mut None, &mut merge);
                failed_merge = next.is_err();
                next?;
            }
            Ok(())
        });
        // A later reader error must not mask an earlier failed reduction.
        // Once publication itself failed, drop cancels and joins the tail.
        while !failed_merge && !active.tasks.is_empty() {
            active.finish_next(context, &mut None, &mut merge)?;
        }
        report
    }

    /// No output channel is allocated for a worker returning only a partial.
    /// Worker failures travel through the task result, in source order.
    pub(in crate::local_primitives) fn run<B, T, W>(
        mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        worker: W,
        mut consume: Option<&mut dyn FnMut(B) -> Result<()>>,
        mut merge: impl FnMut(T) -> Result<()>,
    ) -> Result<()>
    where
        B: Send + 'static,
        T: Send + 'static,
        W: Fn(
                Range<usize>,
                &NativeExecutionContext<'_>,
                &mut dyn FnMut(B) -> Result<()>,
            ) -> Result<T>
            + Send
            + Sync
            + 'static,
    {
        let cancel = CancellationToken::from_shared_flag_with_parent(
            Arc::new(AtomicBool::new(false)),
            context.cancellation(),
        );
        let scope = session.worker_execution_scope(context, cancel.clone())?;
        // Keep the parent reservation until Pending has drained the channels
        // and joined every job, even on an early consumer error.
        let _lanes = context.lease_background(self.workers.saturating_sub(1))?;
        let mut active = Pending {
            tasks: VecDeque::with_capacity(self.workers),
            cancel,
        };
        // One lane belongs to the caller, whether it drains an ordered
        // stream or runs a reduction. A one-unit tail runs entirely inline
        // and never submits to the pool.
        let background = self.workers.saturating_sub(1).max(1);
        let tail = self.take_tail(context, consume.is_some())?;
        let pool = ComputePoolGroup::new(self.pool, background)?;
        let worker = Arc::new(worker);
        let mut ranges = self.ranges.into_iter().enumerate();
        let first = if self.yield_partials {
            ranges.next()
        } else {
            None
        };
        for (index, range) in ranges {
            if active.tasks.len() == self.workers {
                active.finish_next(context, &mut consume, &mut merge)?;
            }
            context.check_cancelled()?;
            let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
            let (sender, output) = if consume.is_some() {
                // A yielding reduction leaves each oversized partial with
                // its producer until the single coordinator can accept it.
                let depth = if self.yield_partials {
                    0
                } else {
                    BOUNDED_CHANNEL_DEPTH
                };
                let (tx, rx) = mpsc::sync_channel(depth);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            let scope = scope.clone();
            let worker = Arc::clone(&worker);
            let claims = tail.clone();
            #[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
            let observer = tests::HANDOFFS.with_borrow(Clone::clone);
            let run = move || {
                let initial = scope.with_context(|ctx| {
                    worker(range, ctx, &mut |batch| {
                        #[cfg(all(
                            test,
                            feature = "vortex-write",
                            feature = "universal-format-io"
                        ))]
                        if let Some(observer) = &observer {
                            let _ = observer.send(index);
                        }
                        sender
                            .as_ref()
                            .ok_or_else(|| failed("summary range produced a batch"))?
                            .send(batch)
                            .map_err(|_| failed("native range consumer stopped early"))
                    })
                })?;
                if let Some(claims) = claims {
                    claims.run(|unit| {
                        scope.with_context(|ctx| {
                            worker(unit, ctx, &mut |_| {
                                Err(failed("summary range produced a batch"))
                            })
                        })
                    });
                }
                Ok(initial)
            };
            // Start the other lanes before working on the last range of an
            // admitted window. Do not merge it or report a failure until
            // every preceding range and its observations have been accepted.
            let work = Completion::dispatch(
                &pool,
                &active.cancel,
                lease,
                run,
                consume.is_none() && (index + 1).is_multiple_of(self.workers),
            )?;
            active.tasks.push_back(Task { output, work });
        }
        if let Some((_, range)) = first {
            context.check_cancelled()?;
            let send = consume
                .as_mut()
                .ok_or_else(|| failed("yielding reduction has no consumer"))?;
            let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
            // Later ranges are running already. The earliest can publish on
            // the caller without a blocking send or a second retention slot.
            let work = Completion::caller(lease, || {
                scope.with_context(|ctx| worker(range, ctx, *send))
            });
            active.tasks.push_front(Task { output: None, work });
        }
        while !active.tasks.is_empty() {
            active.finish_next(context, &mut consume, &mut merge)?;
        }
        if let Some(tail) = tail {
            tail.publish(context, &mut merge)?;
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
pub(super) use tests::observe_handoffs;
#[cfg(test)]
#[path = "local_primitive_relational_ranges_tests.rs"]
mod tests;
