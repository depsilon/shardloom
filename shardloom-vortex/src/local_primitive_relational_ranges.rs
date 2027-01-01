//! Ordered range execution for independently readable source units. The
//! reader supplies its unit count and workspace estimate. The same controller
//! owns credits, admission, cancellation and ordered publication for scans,
//! aggregate partials, join output and whole window partitions.

use super::{NativeExecutionContext, Result, failed};
use crate::resident_session::{ResidentVortexSession, WorkerContextScope, WorkerExecutionDelta};
use shardloom_exec::{
    compute_pool::{CancellationToken, ComputePool, ComputePoolGroup, ComputeTask, WorkerContext},
    live_memory::{Budgeted, MemoryLease},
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

#[path = "local_primitive_relational_range_rows.rs"]
mod rows;

#[path = "local_primitive_relational_range_budget.rs"]
mod budget;
pub(in crate::local_primitives) use budget::Budget;

/// Each ordered reader can have queued handles, one sender waiting for
/// space and one batch at the consuming operator. Buffer allocations
/// themselves remain charged to the shared memory pool until release.
pub(super) const ORDERED_BATCHES_PER_READER: u64 = BOUNDED_CHANNEL_DEPTH as u64 + 2;
/// A helper can own a complete portion while a reader builds its next
/// one. Price each lane for a portion independently of queue geometry.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) const ASSIST_BATCHES_PER_LANE: u64 = 4;
pub(in crate::local_primitives) const MIN_PARALLEL_ROWS: u64 = 16_384;

/// Each admission chooses one schedule. A cursor, a bounded handoff
/// and a claimable tail require different ownership and cannot combine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Schedule {
    Ranges,
    /// The caller accepts the first partial directly, then drains in order.
    Yielding {
        pages: usize,
        page_bytes: u64,
    },
    /// Mergeable summaries can leave independent tail units unassigned.
    Claims,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Batches {
        depth: usize,
    },
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Assist {
        extra: usize,
        ownership: assist::Ownership,
    },
}

pub(crate) struct Admission {
    pool: Arc<ComputePool>,
    pub(crate) workers: usize,
    // Source population before the admitted scan's filters and projections.
    pub(super) rows: u64,
    // This is a sizing estimate only. Actual units can have unequal lengths.
    pub(super) mean_rows: usize,
    budget: Budget,
    ranges: Vec<Range<usize>>,
    pub(super) schedule: Schedule,
}

pub(crate) fn admit(
    session: &ResidentVortexSession,
    rows: u64,
    units: usize,
    workspace: u64,
    ranges_per_worker: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Admission>> {
    Budget::new(workspace, u64::MAX).admit(session, rows, units, ranges_per_worker, context)
}

fn equal_ranges(units: usize, count: usize) -> impl Iterator<Item = Range<usize>> {
    let mut start = 0;
    (0..count).map(move |i| {
        let end = start + units / count + usize::from(i < units % count);
        let range = start..end;
        start = end;
        range
    })
}

fn split(units: usize, count: usize) -> Vec<Range<usize>> {
    equal_ranges(units, count).collect()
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

/// Both initial units and unassigned work return the same observations.
/// A failed delta must prevent publication of that summary.
fn publish<T>(
    context: &NativeExecutionContext<'_>,
    (summary, delta): (T, WorkerExecutionDelta),
    merge: &mut dyn FnMut(T) -> Result<()>,
) -> Result<()> {
    context.check_cancelled()?;
    context.merge_worker_delta(delta)?;
    merge(summary)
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
        // Keep the task slot charged through ordered merge. Bind the summary
        // after the lease so it drops first if delta accounting fails.
        let (result, _task_credit) = completed.into_parts();
        publish(context, result, merge)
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
        if self.schedule != Schedule::Ranges
            || self.ranges.len() != self.workers
            || !self.fit_reduction(bytes, context)
        {
            return false;
        }
        self.schedule = Schedule::Yielding {
            pages: 0,
            page_bytes: 0,
        };
        true
    }

    /// A page-producing operator can lend a bounded number of already
    /// charged, immutable pages before its turn. A variable-size summary
    /// with no page bound still requires the original rendezvous.
    pub(super) fn buffer_output(&mut self, batch_rows: usize, page_bytes: u64, target_rows: usize) {
        if !matches!(self.schedule, Schedule::Yielding { .. }) {
            return;
        }
        let limit = target_rows.checked_div(batch_rows).unwrap_or(0);
        let pages = self
            .ranges
            .iter()
            .map(Range::len)
            .max()
            .unwrap_or(0)
            .min(limit);
        self.schedule = Schedule::Yielding { pages, page_bytes };
    }

    // Hold the additional channel slots through cancellation and drain.
    // Each page already retains its own backing allocation credit.
    fn output_window<B>(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(usize, Option<MemoryLease>)> {
        let Schedule::Yielding { pages, page_bytes } = self.schedule else {
            return Ok((self.budget.pending, None));
        };
        if page_bytes == 0 || pages == 0 {
            return Ok((0, None));
        }
        let slot = size_of::<B>().saturating_add(2 * size_of::<usize>()) as u64;
        let depth = self.budget.output_depth(
            self.workers,
            pages,
            page_bytes.saturating_add(slot),
            context,
        );
        if depth == 0 {
            return Ok((0, None));
        }
        let bytes = slot
            .saturating_mul(self.workers.saturating_sub(1) as u64)
            .saturating_mul(depth as u64);
        Ok(match context.memory().try_reserve(bytes)? {
            Some(lease) => (depth, Some(lease)),
            None => (0, None),
        })
    }

    /// A transferred table is retained once across all workers. Only
    /// transient pages and the reader workspace grow with lane count.
    pub(super) fn fit_retained(
        &mut self,
        shared_bytes: u64,
        lane_bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        if self.schedule != Schedule::Ranges {
            return false;
        }
        let budget = self.budget.with_state(shared_bytes, lane_bytes);
        let workers = budget.capacity(self.workers, context);
        if workers < 2 {
            return false;
        }
        self.budget = budget.for_lanes(workers, context);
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

    /// Preserve at least one estimated task per lane even when the last
    /// batch is short. Actual EOF and filtering can shorten any portion.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn group_lent_batches(
        &mut self,
        target_rows: usize,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) {
        let Schedule::Batches { depth } = &mut self.schedule else {
            return;
        };
        let units = self.ranges.last().map_or(0, |r| r.end);
        if self.workers < 2 || units <= self.workers || batch_rows == 0 {
            return;
        }
        *depth = self
            .budget
            .portion_depth(self.workers, context)
            .min(target_rows / batch_rows)
            .min(units.div_ceil(self.workers))
            .min((units - 1) / (self.workers - 1))
            .max(1);
    }

    /// Ownership and spare capacity are decided together. A live reader
    /// remains the only owner of its cursor. A leased helper owns either
    /// its operator's current state or one independent partial.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn assist_readers(
        &mut self,
        target_rows: usize,
        fixed: Option<u64>,
        context: &NativeExecutionContext<'_>,
    ) {
        use assist::Ownership;
        if self.schedule != Schedule::Ranges
            || self.ranges.len() != self.workers
            || target_rows == 0
        {
            return;
        }
        let Some(units) = self.ranges.last().map(|r| r.end) else {
            return;
        };
        let readers = self.workers;
        // Moving an open table only needs enough work to overlap decoding.
        // Splitting a summary must also amortize an additional merge.
        let grain = if fixed.is_some() {
            target_rows as u64
        } else {
            0
        };
        // If a full second wave is available, claim real ranges first.
        if units < readers
            || units >= readers.saturating_mul(2)
            || self.rows / (units as u64) < grain.max(MIN_PARALLEL_ROWS * 8)
        {
            return;
        }
        let (ownership, overlap) = match fixed {
            Some(bytes) => {
                // Allow for a pending partial, local summary and merge.
                (Ownership::Split, bytes.saturating_mul(3))
            }
            // Dynamic tables retain their existing allocation credits.
            // No helper builds a private copy, even with a narrow grant.
            None => (Ownership::Move, 0),
        };
        let budget = self
            .budget
            .assisted()
            .with_state(fixed.unwrap_or(0), overlap);
        let lanes = budget
            .capacity(readers.saturating_mul(2), context)
            .min(self.pool.active_worker_limit().saturating_add(1));
        if lanes < readers {
            return;
        }
        self.budget = budget;
        self.workers = lanes;
        self.ranges = split(units, lanes);
        self.schedule = Schedule::Assist {
            extra: lanes.saturating_sub(units),
            ownership,
        };
    }

    /// Helper slots never create additional physical ranges or results.
    pub(super) fn summary_count(&self) -> usize {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let Schedule::Assist { extra, .. } = self.schedule {
            return self.task_count() - extra;
        }
        self.task_count()
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn selection_limit(&self, context: &NativeExecutionContext<'_>) -> (u64, u64) {
        self.budget.selection_limit(self.workers, context)
    }

    pub(super) fn ordered_owners(&self) -> u64 {
        self.budget.pending as u64 + 2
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
        self.reduce_stream(
            session,
            context,
            |send| units.into_iter().try_for_each(send),
            worker,
            merge,
        )
    }

    /// A single cursor hands off independently owned batches. The same
    /// publication window that runs ranges bounds its read-ahead.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn reduce_stream<U, T, R>(
        self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        read: impl FnOnce(&mut dyn FnMut(U) -> Result<()>) -> Result<R>,
        worker: impl Fn(U, &NativeExecutionContext<'_>) -> Result<T> + Send + Sync + 'static,
        merge: impl FnMut(T) -> Result<()>,
    ) -> Result<R>
    where
        U: Send + 'static,
        T: Send + 'static,
    {
        self.drive::<U, (), T, R, _>(
            session,
            context,
            read,
            move |unit, scope, _| scope.with_context(|ctx| worker(unit, ctx)),
            None,
            merge,
        )
    }

    /// A worker can claim independent, already budgeted tail summaries
    /// after its first unit. Only the ordered owner can publish them.
    pub(in crate::local_primitives) fn run<B, T, W>(
        mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        worker: W,
        consume: Option<&mut dyn FnMut(B) -> Result<()>>,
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
        let tail = self.take_tail(context, consume.is_some())?;
        let claims = tail.clone();
        let ranges = std::mem::take(&mut self.ranges);
        self.drive(
            session,
            context,
            |send| ranges.into_iter().try_for_each(send),
            move |range, scope, emit| {
                let initial = scope.with_context(|ctx| worker(range, ctx, emit))?;
                if let Some(claims) = &claims {
                    claims.run(|unit| {
                        scope.with_context(|ctx| {
                            worker(unit, ctx, &mut |_| {
                                Err(failed("summary range produced a batch"))
                            })
                        })
                    });
                }
                Ok(initial)
            },
            consume,
            &mut merge,
        )?;
        if let Some(tail) = tail {
            tail.publish(context, &mut merge)?;
        }
        Ok(())
    }

    /// Every source transfers each unit exactly once. Keep the parent
    /// lanes through the last ordered publication or cancellation drain.
    /// Failed intake follows all earlier submitted work. A publication
    /// error cancels the unconsumed tail. Unwind drains through Pending.
    fn drive<U, B, T, R, W>(
        self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        read: impl FnOnce(&mut dyn FnMut(U) -> Result<()>) -> Result<R>,
        worker: W,
        mut consume: Option<&mut dyn FnMut(B) -> Result<()>>,
        mut merge: impl FnMut(T) -> Result<()>,
    ) -> Result<R>
    where
        U: Send + 'static,
        B: Send + 'static,
        T: Send + 'static,
        W: Fn(
                U,
                &WorkerContextScope,
                &mut dyn FnMut(B) -> Result<()>,
            ) -> Result<(T, WorkerExecutionDelta)>
            + Send
            + Sync
            + 'static,
    {
        let yielding = matches!(self.schedule, Schedule::Yielding { .. });
        if !yielding && consume.is_some() && self.budget.pending == 0 {
            return Err(failed("direct range grant cannot queue output"));
        }
        if yielding && consume.is_none() {
            return Err(failed("yielding reduction has no consumer"));
        }
        let cancel = CancellationToken::from_shared_flag_with_parent(
            Arc::new(AtomicBool::new(false)),
            context.cancellation(),
        );
        let scope = session.worker_execution_scope(context, cancel.clone())?;
        let background = self.workers.saturating_sub(1);
        let _lanes = context.lease_background(background)?;
        let (depth, _queued) = self.output_window::<B>(context)?;
        // A one-unit final window runs entirely on the caller.
        let pool = ComputePoolGroup::new(self.pool, background.max(1))?;
        let mut active = Pending {
            tasks: VecDeque::with_capacity(self.workers),
            cancel,
        };
        let mut first = None;
        let mut ordinal = 0usize;
        let mut failed_publication = false;
        let worker = Arc::new(worker);
        let mut submit = |unit| {
            context.check_cancelled()?;
            let index = ordinal;
            ordinal = ordinal
                .checked_add(1)
                .ok_or_else(|| failed("input unit ordinal overflow"))?;
            let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
            // A yielding reduction has exactly one window. Reserve its
            // first unit before any later task can consume its credit.
            if yielding && index == 0 {
                first = Some((unit, lease));
                return Ok(());
            }
            let (sender, output) = if consume.is_some() {
                let (tx, rx) = mpsc::sync_channel(depth);
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };
            let scope = scope.clone();
            let worker = Arc::clone(&worker);
            #[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
            let observer = tests::HANDOFFS.with_borrow(Clone::clone);
            let run = move || {
                worker(unit, &scope, &mut |batch| {
                    #[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
                    if let Some(observer) = &observer {
                        let _ = observer.send(index);
                    }
                    sender
                        .as_ref()
                        .ok_or_else(|| failed("summary range produced a batch"))?
                        .send(batch)
                        .map_err(|_| failed("native range consumer stopped early"))
                })
            };
            let work = Completion::dispatch(
                &pool,
                &active.cancel,
                lease,
                run,
                consume.is_none() && ordinal.is_multiple_of(self.workers),
            )?;
            active.tasks.push_back(Task { output, work });
            // Release the oldest slot before the producer reads again.
            if active.tasks.len() == self.workers
                && let Err(error) = active.finish_next(context, &mut consume, &mut merge)
            {
                failed_publication = true;
                return Err(error);
            }
            Ok(())
        };
        // A decoder may attach its own error or call us again after a
        // failed send. Close intake on the first error. Earlier submitted
        // work still precedes an intake error, never a failed publication.
        let mut stopped = Ok(());
        let report = read(&mut |unit| {
            if stopped.is_ok() {
                stopped = submit(unit);
            }
            stopped.clone()
        });
        if failed_publication {
            return stopped.and(report);
        }
        if let Some((unit, lease)) = first {
            let send = consume
                .as_mut()
                .ok_or_else(|| failed("yielding reduction has no consumer"))?;
            let work = Completion::caller(lease, || worker(unit, &scope, *send));
            active.tasks.push_front(Task { output: None, work });
        }
        while !active.tasks.is_empty() {
            active.finish_next(context, &mut consume, &mut merge)?;
        }
        stopped.and(report)
    }
}

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
pub(super) use tests::observe_handoffs;
#[cfg(test)]
#[path = "local_primitive_relational_ranges_tests.rs"]
mod tests;
