//! Diagnostics under the existing queue lock. No observation requires a
//! second scheduler, a task log or a timer in an unobserved worker.

use super::{
    ComputePoolWaitObservation, LiveMemoryPool, MemoryLease, Queue, Result, elapsed_nanos,
    pool_error,
};
use std::time::Instant;

#[derive(Default)]
struct Counter {
    count: u64,
    nanos: u64,
}

impl Counter {
    fn record(&mut self, nanos: u64) {
        self.count = self.count.saturating_add(1);
        self.nanos = self.nanos.saturating_add(nanos);
    }
}

/// A bounded summary of one observed pool, including workers with no jobs.
/// Waits describe condition-variable sleeps classified when they began.
/// A limited queue interval instead describes the pool as a whole. It
/// includes work arriving after workers were already asleep. These clocks
/// can overlap and must never be added to engine time or to one another.
/// Only completed jobs, sleeps and intervals contribute elapsed times.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ComputePoolWorkerObservation {
    pub completed_limit_waits: u64,
    pub limit_wait_nanos: u64,
    pub completed_limited_intervals: u64,
    pub limited_queue_nanos: u64,
    pub queued_at_limit: usize,
    pub peak_queued_at_limit: usize,
    pub active_worker_limit: usize,
    pub workers_with_work: usize,
    pub min_worker_jobs: u64,
    pub max_worker_jobs: u64,
    pub min_worker_busy_nanos: u64,
    pub max_worker_busy_nanos: u64,
}

pub(super) struct WaitStats {
    empty: Counter,
    limit: Counter,
    capacity: Counter,
    limited_queue: Counter,
    limited_since: Option<Instant>,
    peak_queued_at_limit: usize,
    workers: Vec<Counter>,
    _lease: MemoryLease,
}

impl WaitStats {
    pub(super) fn bytes(workers: usize) -> Result<u64> {
        size_of::<Counter>()
            .checked_mul(workers)
            .and_then(|bytes| bytes.checked_add(size_of::<Self>()))
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| pool_error("worker observation size overflow"))
    }

    pub(super) fn new(memory: &LiveMemoryPool, count: usize) -> Result<Box<Self>> {
        let mut lease = memory.reserve(Self::bytes(count)?)?;
        let mut workers = Vec::new();
        workers
            .try_reserve_exact(count)
            .map_err(|_| pool_error("worker observation allocation failed"))?;
        lease.resize(Self::bytes(workers.capacity())?)?;
        workers.resize_with(count, Counter::default);
        Ok(Box::new(Self {
            empty: Counter::default(),
            limit: Counter::default(),
            capacity: Counter::default(),
            limited_queue: Counter::default(),
            limited_since: None,
            peak_queued_at_limit: 0,
            workers,
            _lease: lease,
        }))
    }

    pub(super) fn wait_snapshot(&self, waiting_workers: usize) -> ComputePoolWaitObservation {
        ComputePoolWaitObservation {
            completed_empty_queue_waits: self.empty.count,
            empty_queue_wait_nanos: self.empty.nanos,
            completed_capacity_waits: self.capacity.count,
            capacity_wait_nanos: self.capacity.nanos,
            waiting_workers,
        }
    }

    pub(super) fn worker_snapshot(&self, queue: &Queue) -> ComputePoolWorkerObservation {
        let mut snapshot = ComputePoolWorkerObservation {
            completed_limit_waits: self.limit.count,
            limit_wait_nanos: self.limit.nanos,
            completed_limited_intervals: self.limited_queue.count,
            limited_queue_nanos: self.limited_queue.nanos,
            queued_at_limit: self.limited_since.map_or(0, |_| queue.jobs.len()),
            peak_queued_at_limit: self.peak_queued_at_limit,
            active_worker_limit: queue.active_worker_limit,
            workers_with_work: 0,
            min_worker_jobs: u64::MAX,
            max_worker_jobs: 0,
            min_worker_busy_nanos: u64::MAX,
            max_worker_busy_nanos: 0,
        };
        for worker in &self.workers {
            snapshot.workers_with_work += usize::from(worker.count != 0);
            snapshot.min_worker_jobs = snapshot.min_worker_jobs.min(worker.count);
            snapshot.max_worker_jobs = snapshot.max_worker_jobs.max(worker.count);
            snapshot.min_worker_busy_nanos = snapshot.min_worker_busy_nanos.min(worker.nanos);
            snapshot.max_worker_busy_nanos = snapshot.max_worker_busy_nanos.max(worker.nanos);
        }
        snapshot
    }

    pub(super) fn completed_job(&mut self, index: usize, elapsed: u64) {
        self.workers[index].record(elapsed);
    }

    pub(super) fn worker_woke(&mut self, started: Instant, was_empty: bool) {
        let wait = if was_empty {
            &mut self.empty
        } else {
            &mut self.limit
        };
        wait.record(elapsed_nanos(started));
    }

    pub(super) fn producer_woke(&mut self, started: Instant) {
        self.capacity.record(elapsed_nanos(started));
    }
}

impl Queue {
    /// A nonempty queue is grant-limited while there is unused worker
    /// capacity but pool or operation limits block every job. Re-evaluate at
    /// changes to the queue, active count, limit or closure under this lock.
    pub(super) fn observe_limit(&mut self) {
        let Some(waits) = &mut self.waits else { return };
        if !self.closed
            && !self.jobs.is_empty()
            && self.active < waits.workers.len()
            && (self.active >= self.active_worker_limit
                || !self.jobs.iter().any(super::QueuedJob::eligible))
        {
            waits.limited_since.get_or_insert_with(Instant::now);
            waits.peak_queued_at_limit = waits.peak_queued_at_limit.max(self.jobs.len());
        } else if let Some(started) = waits.limited_since.take() {
            waits.limited_queue.record(elapsed_nanos(started));
        }
    }
}
