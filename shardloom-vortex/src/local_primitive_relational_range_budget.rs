// SPDX-License-Identifier: Apache-2.0
//! Size the live work before opening a range. Source limits constrain
//! reader buffers only. The request must also fit the receiver, state
//! that is private to each lane, and credit for every submitted task.
//! These estimates never replace reservations in the live pool.

use super::{
    Admission, MIN_PARALLEL_ROWS, NativeExecutionContext, ResidentVortexSession, Result, Schedule,
    TASK_RESERVATION_BYTES, split,
};
use crate::native_work_sizing::ReaderCost;
use shardloom_exec::pulseweave::flow_inventory_capacity;

#[derive(Clone, Copy)]
pub(in crate::local_primitives) struct Budget {
    reader: u64,
    reader_limit: u64,
    limit: u64,
    shared: u64,
    private: u64,
    pub(super) pending: usize,
}

impl Budget {
    pub(in crate::local_primitives) fn new(reader: u64, reader_limit: u64) -> Self {
        Self {
            reader,
            reader_limit,
            limit: u64::MAX,
            shared: 0,
            private: 0,
            pending: super::BOUNDED_CHANNEL_DEPTH,
        }
    }

    pub(in crate::local_primitives) fn ordered(cost: ReaderCost, reader_limit: u64) -> Self {
        Self::new(cost.live(super::ORDERED_BATCHES_PER_READER), reader_limit)
    }

    /// Only an ordered receiver can exchange one queued slot for another
    /// independently readable unit. Keep the deeper queue on a tie. Both
    /// grants include the blocked sender and the batch being consumed.
    pub(in crate::local_primitives) fn delivery(
        cost: ReaderCost,
        reader_limit: u64,
        units: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Self {
        let full = Self::ordered(cost, reader_limit);
        let readers = full.capacity(units, context);
        if readers < units.min(context.compute_lanes()) {
            let shallow = Self::one_pending(cost, reader_limit);
            if shallow.capacity(units, context) > readers {
                return shallow;
            }
        }
        full
    }

    fn one_pending(cost: ReaderCost, reader_limit: u64) -> Self {
        Self {
            pending: 1,
            ..Self::new(cost.live(3), reader_limit)
        }
    }

    /// A bounded operator can have a tighter working set than the parent.
    /// Include the task in that limit as well as the live pool check.
    pub(in crate::local_primitives) fn bounded(shared: u64, private: u64, limit: u64) -> Self {
        Self {
            limit,
            shared,
            private,
            ..Self::new(0, u64::MAX)
        }
    }

    // Preserve prior ceilings and simultaneous state when refining a grant.
    pub(in crate::local_primitives) fn with_state(mut self, shared: u64, private: u64) -> Self {
        self.shared = self.shared.max(shared);
        self.private = self.private.max(private);
        self
    }

    fn available(self, context: &NativeExecutionContext<'_>) -> u64 {
        let live = context.memory().snapshot();
        live.limit_bytes
            .saturating_sub(live.reserved_bytes)
            .min(self.limit)
            .saturating_sub(self.shared)
    }

    fn lane(self) -> u64 {
        self.reader
            .saturating_add(self.private)
            .saturating_add(TASK_RESERVATION_BYTES)
    }

    pub(in crate::local_primitives) fn capacity(
        self,
        units: usize,
        context: &NativeExecutionContext<'_>,
    ) -> usize {
        let lanes = context.compute_lanes();
        let readers = if self.reader_limit == u64::MAX {
            lanes
        } else {
            flow_inventory_capacity(units, lanes, self.reader_limit, self.reader)
        };
        flow_inventory_capacity(units, readers, self.available(context), self.lane())
    }

    /// Keep all first-round states live. A completed child retains its
    /// own summary and slot, but no second reader or receiver.
    pub(super) fn tail_slots(
        self,
        lanes: usize,
        tasks: usize,
        slot: u64,
        context: &NativeExecutionContext<'_>,
    ) -> usize {
        let remaining = self
            .available(context)
            .saturating_sub(self.lane().saturating_mul(lanes as u64));
        let cost = self
            .private
            .saturating_add(slot)
            .saturating_add(TASK_RESERVATION_BYTES);
        flow_inventory_capacity(tasks, tasks, remaining, cost)
    }

    /// The first lane publishes directly. Every later producer may own
    /// the same number of extra pages. Protect all active work first,
    /// including the page under construction and the consuming state.
    pub(super) fn output_depth(
        self,
        lanes: usize,
        pages: usize,
        page_bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> usize {
        if lanes < 2 || pages == 0 || page_bytes == 0 {
            return 0;
        }
        let remaining = self
            .available(context)
            .saturating_sub(self.lane().saturating_mul(lanes as u64))
            .min(crate::owned_buffers::optional_headroom(context.memory()));
        let round = page_bytes.saturating_mul((lanes - 1) as u64);
        flow_inventory_capacity(pages, pages, remaining, round)
    }

    /// A lending reader releases the oldest task before advancing after
    /// a full window. Each task can own one batch, with one physical cursor
    /// for the entire window and no ordered output queue. Opaque batches
    /// keep the ordinary conservative owner estimate.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn lending(cost: ReaderCost, summary: Option<u64>) -> Self {
        let state = summary.unwrap_or(0);
        let reader = if cost.cursor == 0 {
            Self::ordered(cost, u64::MAX)
        } else {
            Self::new(cost.batch, u64::MAX)
        };
        reader.with_state(cost.cursor.saturating_add(state), state)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn admit_batches(
        self,
        session: &ResidentVortexSession,
        rows: u64,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Admission>> {
        if rows < MIN_PARALLEL_ROWS * 4 || batch_rows == 0 {
            return Ok(None);
        }
        let batches = usize::try_from(rows.div_ceil(batch_rows as u64)).unwrap_or(usize::MAX);
        let Some(mut plan) = self.admit(session, rows, batches, 1, context)? else {
            return Ok(None);
        };
        plan.schedule = Schedule::Batches;
        Ok(Some(plan))
    }

    /// A single physical region cannot be split. An owned continuation
    /// can still cross to a full-input consumer on the caller. There is
    /// one reader, one task and one pending batch. Leave half the live
    /// grant for the blocking operator and its retained state.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn pipeline(
        session: &ResidentVortexSession,
        rows: u64,
        batch_rows: usize,
        workspace: ReaderCost,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Admission>> {
        if context.compute_lanes() < 2
            || batch_rows == 0
            || rows < (MIN_PARALLEL_ROWS * 4).max((batch_rows as u64).saturating_mul(4))
            || workspace.batch == 0
        {
            return Ok(None);
        }
        let budget = Self::one_pending(workspace, u64::MAX);
        if budget.lane() > budget.available(context) / 2 {
            return Ok(None);
        }
        session.validate_execution_context(context)?;
        let Some(pool) = context.shared_compute_pool(2)? else {
            return Ok(None);
        };
        if pool.active_worker_limit() == 0 {
            return Ok(None);
        }
        Ok(Some(Admission {
            pool,
            workers: 2,
            rows,
            mean_rows: usize::try_from(rows).unwrap_or(usize::MAX),
            ranges: split(1, 1),
            schedule: Schedule::Ranges,
            budget,
        }))
    }

    pub(in crate::local_primitives) fn admit(
        self,
        session: &ResidentVortexSession,
        rows: u64,
        units: usize,
        ranges_per_worker: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Admission>> {
        if units < 2 || rows < MIN_PARALLEL_ROWS || context.compute_lanes() <= 1 {
            return Ok(None);
        }
        let workers = self.capacity(units, context);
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
            schedule: Schedule::Ranges,
            budget: self,
        }))
    }
}
