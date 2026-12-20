//! Operation-local CPU grants on a single persistent queue.

use super::{
    Budgeted, CancellationToken, ComputePool, ComputePoolSnapshot, ComputeTask, MemoryLease, Queue,
    QueuedJob, Result, WorkerContext, pool_error,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// Jobs that share one operation ceiling, including queued work. This
/// owns neither a scheduling loop nor a second set of workers. The caller
/// accounts separately for any CPU lane it uses itself.
pub struct ComputePoolGroup {
    pool: Arc<ComputePool>,
    limit: Option<Arc<GroupLimit>>,
}

// Only the owning queue mutates this counter and always holds the queue
// lock. The atomic allows shared ownership by jobs without a nested lock.
pub(super) struct GroupLimit {
    maximum: usize,
    active: AtomicUsize,
    _lease: MemoryLease,
}

impl ComputePoolGroup {
    /// Reserve one shared counter only if the operation can use fewer
    /// workers than the pool owns. A matching pool needs no group state.
    ///
    /// # Errors
    /// Rejects a zero worker grant or insufficient live memory.
    pub fn new(pool: Arc<ComputePool>, max_workers: usize) -> Result<Self> {
        if max_workers == 0 {
            return Err(pool_error("compute group requires a positive worker limit"));
        }
        let limit = if max_workers < pool.worker_count() {
            let lease = pool.memory().reserve(size_of::<GroupLimit>() as u64)?;
            Some(Arc::new(GroupLimit {
                maximum: max_workers,
                active: AtomicUsize::new(0),
                _lease: lease,
            }))
        } else {
            None
        };
        Ok(Self { pool, limit })
    }

    /// Submit through the owning pool's regular admission and publication.
    ///
    /// # Errors
    /// Reports the same credit, cancellation and queue errors as `ComputePool::submit`.
    pub fn submit<T, F>(
        &self,
        work: Budgeted<F>,
        cancellation: CancellationToken,
    ) -> Result<ComputeTask<T>>
    where
        T: Send + 'static,
        F: FnOnce(&WorkerContext, &mut MemoryLease) -> Result<T> + Send + 'static,
    {
        self.pool.submit_job(work, cancellation, self.limit.clone())
    }

    /// Pool-wide counters, including other operations.
    #[must_use]
    pub fn snapshot(&self) -> ComputePoolSnapshot {
        self.pool.snapshot()
    }

    /// Release the submitter while keeping its pool. Already submitted jobs
    /// carry their own reference to the grant through completion.
    #[must_use]
    pub fn into_pool(self) -> Arc<ComputePool> {
        self.pool
    }
}

impl QueuedJob {
    pub(super) fn eligible(&self) -> bool {
        self.limit
            .as_ref()
            .is_none_or(|state| state.active.load(Ordering::Relaxed) < state.maximum)
    }
}

impl Queue {
    /// Pick the oldest eligible job. A parked group keeps its FIFO
    /// positions and byte credits while other groups can make progress.
    pub(super) fn pop_ready(&mut self) -> Option<QueuedJob> {
        let job = if self.closed || self.jobs.front()?.eligible() {
            self.jobs.pop_front()?
        } else {
            let position = self.jobs.iter().position(QueuedJob::eligible)?;
            self.jobs.remove(position)?
        };
        if let Some(state) = &job.limit {
            let active = state.active.load(Ordering::Relaxed);
            debug_assert!(self.closed || active < state.maximum);
            state.active.store(active + 1, Ordering::Relaxed);
        }
        Some(job)
    }

    pub(super) fn finish_job(&mut self, limit: Option<&GroupLimit>) {
        self.active -= 1;
        if let Some(state) = limit {
            let active = state.active.load(Ordering::Relaxed);
            debug_assert!(active > 0);
            state.active.store(active - 1, Ordering::Relaxed);
        }
    }
}
