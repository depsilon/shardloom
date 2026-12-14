//! Bounded held-block access and compact gathering from native window stores.

use super::{NativeExecutionContext, Result, failed};
use crate::local_primitives::{
    native_relational_batch::Batch,
    native_relational_keys::Cell,
    native_relational_spill::{StoredBlock, StoredOrder},
    native_relational_window_frame::Input,
};
use shardloom_exec::live_memory::MemoryLease;
use std::{cmp::Ordering, ops::Range};
#[path = "native_relational_window_gather.rs"]
mod gather;
pub(in crate::local_primitives) use gather::{Permutation, Selection};

struct Held {
    batch: Batch,
    _block: StoredBlock,
    start: usize,
}

/// N is a fixed lookup-block count, not a separate memory grant. Every block,
/// prepared key and descriptor overlaps under the calling query's live pool.
pub(in crate::local_primitives) struct Lookup<'a, 's, const N: usize = 2> {
    source: &'a StoredOrder<'s>,
    names: &'a [String],
    held: [Option<Held>; N],
    next: usize,
    pub(in crate::local_primitives) blocks: u64,
    _metadata: MemoryLease,
}

impl<'a, 's, const N: usize> Lookup<'a, 's, N> {
    pub(in crate::local_primitives) fn new(
        source: &'a StoredOrder<'s>,
        names: &'a [String],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if N == 0 {
            return Err(failed("stored window lookup requires a held-block slot"));
        }
        let metadata = context.memory().reserve(
            u64::try_from(std::mem::size_of::<Self>())
                .map_err(|_| failed("window lookup metadata overflow"))?,
        )?;
        Ok(Self {
            source,
            names,
            held: std::array::from_fn(|_| None),
            next: 0,
            blocks: 0,
            _metadata: metadata,
        })
    }

    pub(in crate::local_primitives) fn rows(&self) -> Result<usize> {
        usize::try_from(self.source.rows()).map_err(|_| failed("window row count overflow"))
    }

    fn load(
        &mut self,
        row: usize,
        keep: Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<usize> {
        context.check_cancelled()?;
        #[cfg(test)]
        if self.held.iter().any(|held| {
            held.as_ref()
                .is_some_and(|held| row >= held.start && row - held.start < held.batch.array.len())
        }) && let Some(path) = self.source.run_path()
        {
            let hook = super::BEFORE_CACHE_HIT.with(|slot| slot.borrow_mut().take());
            if let Some(hook) = hook {
                hook(path);
            }
        }
        self.source.validate()?;
        if row >= self.rows()? {
            return Err(failed("stored window lookup exceeds its row count"));
        }
        let start = row / self.source.block_rows() * self.source.block_rows();
        if let Some(slot) = self
            .held
            .iter()
            .position(|held| held.as_ref().is_some_and(|held| held.start == start))
        {
            return Ok(slot);
        }
        let slot = (0..N)
            .map(|offset| (self.next + offset) % N)
            .find(|slot| Some(*slot) != keep)
            .ok_or_else(|| failed("window key comparison requires two held-block slots"))?;
        // Release all old native views and key owners before the new read.
        self.held[slot] = None;
        let block = self
            .source
            .read_block_at(start as u64, context)?
            .ok_or_else(|| failed("stored window block is absent"))?;
        // Stored lookups compare values or return payload. The stored
        // DISTINCT algorithm orders boundary events, without hashing keys.
        let batch = Batch::for_ordering(block.array().clone(), self.names, context)?;
        self.held[slot] = Some(Held {
            batch,
            _block: block,
            start,
        });
        self.next = (slot + 1) % N;
        self.blocks = self
            .blocks
            .checked_add(1)
            .ok_or_else(|| failed("window lookup count overflow"))?;
        Ok(slot)
    }

    fn held(&self, slot: usize) -> Result<&Held> {
        self.held[slot]
            .as_ref()
            .ok_or_else(|| failed("stored window held block is absent"))
    }

    fn batch_at(
        &mut self,
        row: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(&Batch, usize)> {
        let slot = self.load(row, None, context)?;
        let held = self.held(slot)?;
        Ok((&held.batch, row - held.start))
    }

    /// Borrow one validated native lookup block only for the duration of a
    /// downstream comparison. The same owner serves as-of and window lookup.
    pub(in crate::local_primitives) fn with_batch<T>(
        &mut self,
        row: usize,
        context: &NativeExecutionContext<'_>,
        inspect: impl FnOnce(&Batch, usize) -> Result<T>,
    ) -> Result<T> {
        let (batch, local) = self.batch_at(row, context)?;
        inspect(batch, local)
    }

    pub(super) fn raw(
        &mut self,
        row: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Cell> {
        let (batch, local) = self.batch_at(row, context)?;
        batch.raw_cell(local, key)
    }

    pub(super) fn unsigned(
        &mut self,
        row: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<usize> {
        let Cell::NonnegativeInteger(value) = self.raw(row, key, context)? else {
            return Err(failed(
                "stored window ordinal has the wrong dtype or validity",
            ));
        };
        usize::try_from(value).map_err(|_| failed("stored window ordinal exceeds addressable rows"))
    }

    pub(super) fn nullable_unsigned(
        &mut self,
        row: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        match self.raw(row, key, context)? {
            Cell::Null => Ok(None),
            Cell::NonnegativeInteger(value) => usize::try_from(value)
                .map(Some)
                .map_err(|_| failed("stored window ordinal exceeds addressable rows")),
            _ => Err(failed("stored window ordinal has the wrong dtype")),
        }
    }

    pub(super) fn compare(
        &mut self,
        left: usize,
        right: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Ordering> {
        let left_slot = self.load(left, None, context)?;
        let right_slot = self.load(right, Some(left_slot), context)?;
        let left_held = self.held(left_slot)?;
        let right_held = self.held(right_slot)?;
        left_held.batch.compare_key(
            left - left_held.start,
            &right_held.batch,
            right - right_held.start,
            key,
        )
    }
}

pub(super) struct Partition<'a, 's> {
    pub(super) lookup: Lookup<'a, 's>,
    pub(super) range: Range<usize>,
}

impl Partition<'_, '_> {
    fn row(&self, position: usize) -> Result<usize> {
        if position >= self.range.len() {
            return Err(failed("window position exceeds its stored partition"));
        }
        self.range
            .start
            .checked_add(position)
            .ok_or_else(|| failed("stored window partition position overflow"))
    }
}

impl Input for Partition<'_, '_> {
    fn batch_at(
        &mut self,
        position: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(&Batch, usize)> {
        self.lookup.batch_at(self.row(position)?, context)
    }

    fn compare_key(
        &mut self,
        left: usize,
        right: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Ordering> {
        self.lookup
            .compare(self.row(left)?, self.row(right)?, key, context)
    }
}
