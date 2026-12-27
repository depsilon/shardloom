//! Share a conservative leading-key bound between disjoint ranges of one
//! ordered limit. No array, payload, partial owner or final result crosses here.

use super::{Batch, DType, NativeExecutionContext, ReservedVec, Result, Spec, Table};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_order,
    native_relational_keys::KeyColumn,
};
use shardloom_exec::live_memory::MemoryLease;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering::Relaxed},
};
use vortex::array::{dtype::PType, match_each_integer_ptype};

pub(super) struct Cutoff {
    ptype: PType,
    descending: bool,
    cap: usize,
    // Larger ranks win. Zero excludes nothing, including the worst real key.
    bound: AtomicU64,
    best: Mutex<ReservedVec<u64>>,
    _lease: MemoryLease,
}

impl Cutoff {
    pub(super) fn bind(
        spec: &Spec,
        cap: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Arc<Self>>> {
        if cap == 0 || spec.keys.is_empty() || spec.names.len() != spec.keys.len() {
            return Ok(None);
        }
        let key_type = |name: &String| {
            let (_, dtype) = spec.fields.iter().find(|(n, _)| n == name)?;
            match dtype {
                DType::Primitive(ptype, _) if ptype.is_int() => Some(*ptype),
                _ => None,
            }
        };
        let Some(ptype) = key_type(&spec.names[0]) else {
            return Ok(None);
        };
        if spec.names[1..].iter().any(|key| key_type(key).is_none()) {
            return Ok(None);
        }
        let header = bytes::<Self>(1)? + bytes::<usize>(2)?;
        let memory = context.memory();
        if !has_headroom(memory, header.saturating_add(bytes::<u64>(cap)?)) {
            return Ok(None);
        }
        let Some(lease) = memory.try_reserve(header)? else {
            return Ok(None);
        };
        let Some(best) = ReservedVec::try_with_capacity(memory, cap)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            ptype,
            descending: spec.keys[0].descending,
            cap,
            bound: AtomicU64::new(0),
            best: Mutex::new(best),
            _lease: lease,
        })))
    }

    fn rank(&self, value: i128) -> Option<u64> {
        let offset = if self.ptype.is_signed_int() {
            i128::from(i64::MIN)
        } else {
            0
        };
        let bits = u64::try_from(value - offset).ok()?;
        Some(if self.descending { bits } else { !bits })
    }

    fn at(&self, table: &Table, ordinal: usize) -> Result<Option<u64>> {
        let (batch, row) = table.locate_batch(ordinal)?;
        let Some(KeyColumn::Numeric(key)) = batch.key_column(0) else {
            return Ok(None);
        };
        if key.ptype() != self.ptype || key.len() != batch.array.len() {
            return Ok(None);
        }
        Ok(key.integer_ordinal(row)?.and_then(|n| self.rank(n)))
    }

    /// Only after ordinary payload and key validation. A stale bound can
    /// admit extra work. Equality always needs the full stable comparator.
    pub(super) fn excludes(
        &self,
        page: &Batch,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let bound = self.bound.load(Relaxed);
        let Some(KeyColumn::Numeric(key)) = page.key_column(0) else {
            return Ok(false);
        };
        if bound == 0
            || key.ptype() != self.ptype
            || key.len() != page.array.len()
            || !key.all_valid()
        {
            return Ok(false);
        }
        match_each_integer_ptype!(key.ptype(), |T| {
            for block in key.primitive().as_slice::<T>().chunks(1024) {
                context.check_cancelled()?;
                let best = if self.descending {
                    block.iter().max()
                } else {
                    block.iter().min()
                };
                if best
                    .and_then(|&n| self.rank(i128::from(n)))
                    .is_none_or(|rank| rank >= bound)
                {
                    return Ok(false);
                }
            }
        });
        Ok(true)
    }

    /// Only NEW positions can be offered. Counting a retained winner again
    /// after compaction would let fewer than K rows exclude a real winner.
    /// Missing an offer (including lock contention) only weakens the proof.
    pub(super) fn refine(
        &self,
        table: &Table,
        positions: &mut Vec<usize>,
        first_new: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Ok(mut best) = self.best.try_lock() {
            for (i, &row) in positions.iter().enumerate() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if row < first_new {
                    continue;
                }
                if let Some(rank) = self.at(table, row)? {
                    if best.values.len() == self.cap && rank <= best.values[0] {
                        // Remaining non-null leading keys can only be worse.
                        break;
                    }
                    native_order::offer(&mut best.values, self.cap, rank, |a, b| Ok(b.cmp(&a)))?;
                }
            }
            if best.values.len() == self.cap {
                // The entire proof for a reader is this one scalar. No
                // reader uses it to access the heap or another worker's data.
                self.bound.store(best.values[0], Relaxed);
            }
        }
        let bound = self.bound.load(Relaxed);
        while let Some(&row) = positions.last() {
            if positions.len().is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if bound == 0 || self.at(table, row)?.is_none_or(|rank| rank >= bound) {
                break;
            }
            positions.pop();
        }
        Ok(())
    }
}
