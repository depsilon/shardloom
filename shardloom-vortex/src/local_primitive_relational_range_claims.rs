//! Let admitted lanes claim the unfinished half of an exact reduction.
//! Each child has a fixed source ordinal but no assigned thread. A worker
//! publishes only into its own slot, then claims again without waiting for
//! the caller. The original range owner still drains every job and merges
//! in source order.

use super::{
    Admission, MIN_PARALLEL_ROWS, NativeExecutionContext, Result, TASK_RESERVATION_BYTES,
    WorkerExecutionDelta, failed, flow_inventory_capacity, guarded, split,
};
use crate::local_primitives::native_capacity::ReservedVec;
use std::{
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

impl Admission {
    pub(super) fn take_tail<T>(
        &mut self,
        context: &NativeExecutionContext<'_>,
        streaming: bool,
    ) -> Result<Option<Arc<Tail<T>>>> {
        if !self.claim_tail {
            return Ok(None);
        }
        if streaming || self.yield_partials || self.ranges.len() <= self.workers {
            return Err(failed("unassigned ranges require a blocking summary"));
        }
        let mut slots =
            ReservedVec::with_capacity(context.memory(), self.ranges.len() - self.workers)?;
        for range in self.ranges.drain(self.workers..) {
            slots.values.push(Slot {
                range,
                result: Mutex::new(None),
            });
        }
        Ok(Some(Arc::new(Tail {
            next: AtomicUsize::new(0),
            slots,
        })))
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives) fn fit_ranked_keys(
        &mut self,
        prepared: &super::super::PreparedVortexRelational,
        bytes: u64,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        if !self.fit_reduction(bytes, context) {
            return false;
        }
        self.share_tail(
            prepared.policy.resource_envelope.capillary_unit_target_rows,
            bytes,
            bytes,
            context,
        );
        true
    }

    /// Start with half the input in one round, then offer at most two
    /// smaller rounds to whichever lanes finish first. The first round
    /// needs enough work to amortize another scan and merge. The reader
    /// always supplies whole, independently addressable units.
    pub(in crate::local_primitives) fn share_tail(
        &mut self,
        target_rows: usize,
        state: u64,
        retained: u64,
        context: &NativeExecutionContext<'_>,
    ) {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if self.schedule != super::assist::Schedule::Ranges {
            return;
        }
        let lanes = self.workers;
        let units = self.ranges.last().map_or(0, |r| r.end);
        if self.yield_partials
            || self.ranges.len() != lanes
            || lanes < 2
            || units / 2 < lanes
            || target_rows == 0
        {
            return;
        }
        let grain = ((target_rows as u64) / 2).max(MIN_PARALLEL_ROWS);
        let tail = (units / 2)
            .min(lanes.saturating_mul(2))
            .min(usize::try_from(self.rows / 2 / grain).unwrap_or(usize::MAX));
        if tail < lanes {
            return;
        }
        // The working set belongs to a lane, the completed summary to
        // one ordinal. Price the receiver and every first-round state
        // before asking PulseWeave how many tail slots are affordable.
        let live = context.memory().snapshot();
        let per_lane = self
            .workspace
            .saturating_add(TASK_RESERVATION_BYTES)
            .saturating_add(state);
        let available = live
            .limit_bytes
            .saturating_sub(live.reserved_bytes)
            .saturating_sub(retained)
            .saturating_sub(per_lane.saturating_mul(lanes as u64));
        let per_slot = state
            .saturating_add(size_of::<Slot<()>>() as u64)
            .saturating_add(TASK_RESERVATION_BYTES);
        let slots = flow_inventory_capacity(tail, tail, available, per_slot);
        if slots < lanes {
            return;
        }
        let start = units.div_ceil(2);
        let mut ranges = split(start, lanes);
        ranges.extend(
            split(units - start, slots)
                .into_iter()
                .map(|r| start + r.start..start + r.end),
        );
        self.mean_rows =
            usize::try_from(self.rows.div_ceil(ranges.len() as u64)).unwrap_or(usize::MAX);
        self.ranges = ranges;
        self.claim_tail = true;
    }
}

struct Slot<T> {
    range: Range<usize>,
    result: Mutex<Option<Result<(T, WorkerExecutionDelta)>>>,
}

pub(super) struct Tail<T> {
    next: AtomicUsize,
    slots: ReservedVec<Slot<T>>,
}

impl<T> Tail<T> {
    pub(super) fn run(&self, execute: impl Fn(Range<usize>) -> Result<(T, WorkerExecutionDelta)>) {
        // The counter transfers ownership of an ordinal only. The result
        // becomes visible under the slot lock and after the pool joins.
        while let Some(slot) = self
            .slots
            .values
            .get(self.next.fetch_add(1, Ordering::Relaxed))
        {
            let result = guarded(|| execute(slot.range.clone()));
            if result.is_err() {
                // All earlier ordinals are claimed. They keep their own
                // failures, even if an earlier range has not returned yet.
                self.next
                    .fetch_max(self.slots.values.len(), Ordering::Relaxed);
            }
            *slot
                .result
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(result);
        }
    }

    pub(super) fn publish(
        &self,
        context: &NativeExecutionContext<'_>,
        merge: &mut dyn FnMut(T) -> Result<()>,
    ) -> Result<()> {
        for slot in &self.slots.values {
            context.check_cancelled()?;
            let (summary, delta) = slot
                .result
                .lock()
                .map_err(|_| failed("range completion poisoned"))?
                .take()
                .ok_or_else(|| failed("range completion missing"))??;
            context.merge_worker_delta(delta)?;
            merge(summary)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "local_primitive_relational_range_claims_tests.rs"]
mod tests;
