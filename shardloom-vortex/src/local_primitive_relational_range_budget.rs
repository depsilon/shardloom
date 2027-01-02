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

/// Only explicit ownership proofs can change the live batch inventory.
/// Fixed work, including the single-producer pipeline, cannot switch depth.
#[derive(Clone, Copy)]
enum Inventory {
    Fixed,
    Ordered {
        shallow: u64,
        full: u64,
    },
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Direct {
        assisted: u64,
    },
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Lending {
        extra_batch: u64,
    },
}

#[derive(Clone, Copy)]
pub(in crate::local_primitives) struct Budget {
    inventory: Inventory,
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
            inventory: Inventory::Fixed,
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

    /// A synchronous operator releases each input before advancing.
    /// A combined workspace without a separate lifetime proof retains
    /// the conservative charge. Assistance is a different grant.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn direct(cost: ReaderCost, reader_limit: u64) -> Self {
        let owners = match cost {
            ReaderCost::Separate { .. } => 1,
            ReaderCost::Combined(_) => super::ORDERED_BATCHES_PER_READER,
        };
        Self {
            inventory: Inventory::Direct {
                assisted: cost.live(super::ASSIST_BATCHES_PER_LANE),
            },
            pending: 0,
            ..Self::new(cost.live(owners), reader_limit)
        }
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn assisted(mut self) -> Self {
        if let Inventory::Direct { assisted } = self.inventory {
            self.reader = self.reader.max(assisted);
            self.inventory = Inventory::Fixed;
        }
        self
    }

    /// Bound the possible lane count using one pending batch. Commit the
    /// depth only after pool, source and operator limits have all applied.
    pub(in crate::local_primitives) fn delivery(cost: ReaderCost, reader_limit: u64) -> Self {
        let shallow = Self::one_pending(cost, reader_limit);
        Self {
            inventory: Inventory::Ordered {
                shallow: shallow.reader,
                full: Self::ordered(cost, reader_limit).reader,
            },
            ..shallow
        }
    }

    pub(super) fn for_lanes(self, lanes: usize, context: &NativeExecutionContext<'_>) -> Self {
        if let Inventory::Ordered { full, .. } = self.inventory {
            let deeper = Self {
                reader: full,
                pending: super::BOUNDED_CHANNEL_DEPTH,
                ..self
            };
            if deeper.capacity(lanes, context) == lanes {
                return deeper;
            }
        }
        self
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
        if let Inventory::Ordered { shallow, .. } = self.inventory {
            self.reader = shallow;
            self.pending = 1;
        }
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

    /// Price optional region state against this schedule's actual owner
    /// inventory. A lane cannot borrow another lane's operator or task grant.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn selection_limit(
        self,
        lanes: usize,
        context: &NativeExecutionContext<'_>,
    ) -> (u64, u64) {
        let lanes = lanes.max(1) as u64;
        let bytes = (self.available(context) / lanes)
            .saturating_sub(self.private)
            .saturating_sub(TASK_RESERVATION_BYTES)
            .min(self.reader_limit / lanes);
        let owners = match self.inventory {
            Inventory::Direct { .. } => 1,
            Inventory::Ordered { .. } => self.pending as u64 + 2,
            Inventory::Fixed | Inventory::Lending { .. } => {
                super::ORDERED_BATCHES_PER_READER.max(super::ASSIST_BATCHES_PER_LANE)
            }
        };
        (bytes, owners)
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
    /// a full window. Start with one batch per task and one physical cursor
    /// for the window. The opaque estimate already prices a full portion.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn lending(cost: ReaderCost, summary: Option<u64>) -> Self {
        let state = summary.unwrap_or(0);
        let (mut budget, extra_batch) = match cost {
            ReaderCost::Separate { cursor, batch } => (
                Self::new(batch, u64::MAX).with_state(cursor.saturating_add(state), state),
                batch,
            ),
            ReaderCost::Combined(_) => (Self::ordered(cost, u64::MAX).with_state(state, state), 0),
        };
        budget.inventory = Inventory::Lending { extra_batch };
        budget
    }

    /// Keep the original lane count. A portion needs one handle for every
    /// batch, including the first, and credit for any additional owners.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn portion_depth(self, lanes: usize, context: &NativeExecutionContext<'_>) -> usize {
        use crate::universal_format_io::demanded::OwnedSourceBatch;
        let Inventory::Lending { extra_batch } = self.inventory else {
            return 1;
        };
        let available = self
            .available(context)
            .saturating_sub(self.lane().saturating_mul(lanes as u64))
            .min(crate::owned_buffers::optional_headroom(context.memory()));
        let handle = size_of::<OwnedSourceBatch>() as u64;
        let per_lane = available / lanes.max(1) as u64;
        let extra = per_lane.saturating_sub(handle) / extra_batch.saturating_add(handle);
        usize::try_from((1 + extra).min(super::ORDERED_BATCHES_PER_READER))
            .expect("batch depth fits")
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
        plan.schedule = Schedule::Batches { depth: 1 };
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
            || matches!(
                workspace,
                ReaderCost::Combined(0) | ReaderCost::Separate { batch: 0, .. }
            )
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
            budget: self.for_lanes(workers, context),
        }))
    }
}
