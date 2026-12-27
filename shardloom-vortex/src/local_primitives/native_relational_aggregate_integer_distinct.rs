//! COUNT(DISTINCT integer) observes only membership within each group. The bound
//! integer type makes every original coefficient an exact 64-bit key.
//! Scalar state has one domain. Grouped state carries local ordinals.

use super::{
    DType, KeyColumn, Measure, NativeExecutionContext, NativeNumericOwner, PType, Result, RowSet,
    failed, vortex_error,
};
use crate::local_primitives::{
    aggregate_chunk_jobs::ChunkWorkerContext, native_row_coverage::RowCoverage,
    scalar_distinct_partitions::NumericPartition,
};
use shardloom_exec::live_memory::LiveMemoryPool;

// Keep the measure slot inline. The existing ReservedVec charges the widest
// state before use, including the control structures for both representations.
#[allow(clippy::large_enum_variant)]
pub(super) enum Distinct<'a> {
    Rows(RowSet<'a>),
    Integer(IntegerSet),
    GroupedInteger(super::grouped_integer_distinct::GroupedSet),
    SetCount(super::set_membership::State),
}

impl Distinct<'_> {
    pub(super) fn integer_type(measure: &Measure) -> Option<PType> {
        if !super::distinct_merge::admitted(measure) {
            return None;
        }
        let DType::Primitive(ptype, _) = measure.distinct_fields[1].1 else {
            return None;
        };
        (ptype.is_int() && measure.input_ptype == Some(ptype)).then_some(ptype)
    }

    pub(super) fn for_integer(
        measure: &Measure,
        grouped: bool,
        memory: &LiveMemoryPool,
    ) -> Result<Option<Self>> {
        let Some(ptype) = Self::integer_type(measure) else {
            return Ok(None);
        };
        if grouped {
            return Ok(Some(Self::GroupedInteger(
                super::grouped_integer_distinct::GroupedSet::new(ptype, memory)?,
            )));
        }
        Ok(Some(Self::Integer(IntegerSet {
            ptype,
            dense: None,
            sparse: NumericPartition::new(memory)?,
            count: 0,
        })))
    }
}

// A single immutable interval partitions the key space. No value can be
// represented in both stores, including when a later batch crosses an edge.
struct Domain {
    first: u64,
    len: usize,
    seen: RowCoverage,
}

impl Domain {
    fn admit(
        owner: &NativeNumericOwner,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        // Bound the optional bitmap by one u64 per observed input and
        // 512 KiB total. A very sparse input declines during the range scan.
        let rows = owner.len();
        if rows < 1024 {
            return Ok(None);
        }
        let limit = rows.saturating_mul(u64::BITS as usize).min(1 << 22);
        let Some((lo, span)) = owner.bounded_integer_range(limit, context.cancellation())? else {
            return Ok(None);
        };
        if span == 0 {
            return Ok(None);
        }
        let minimum = key(lo, owner.ptype())?;
        let len = span
            .max(rows.min(1 << 15) * 8)
            .next_power_of_two()
            .min(limit);
        // Round down only if both endpoints remain inside. Intervals on
        // different workers often align even when their extrema differ.
        let aligned = minimum / len as u64 * len as u64;
        let first = if minimum - aligned <= (len - span) as u64 {
            aligned.min(u64::MAX - (len - 1) as u64)
        } else {
            minimum.min(u64::MAX - (len - 1) as u64)
        };
        Ok(RowCoverage::try_for_domain(len, context)?.map(|seen| Self { first, len, seen }))
    }

    #[inline]
    #[allow(clippy::cast_possible_truncation)] // offset is checked against the usize extent.
    fn insert(&mut self, value: u64) -> Option<bool> {
        let offset = value.wrapping_sub(self.first);
        (offset < self.len as u64).then(|| self.seen.insert(offset as usize))
    }
}

#[inline]
pub(super) fn key(value: i128, ptype: PType) -> Result<u64> {
    let offset = if ptype.is_signed_int() {
        i128::from(i64::MIN)
    } else {
        0
    };
    u64::try_from(value - offset).map_err(vortex_error)
}

pub(super) struct IntegerSet {
    ptype: PType,
    dense: Option<Domain>,
    sparse: NumericPartition,
    count: u64,
}

impl IntegerSet {
    #[inline]
    fn insert(
        &mut self,
        value: u64,
        context: &NativeExecutionContext<'_>,
        worker: &ChunkWorkerContext,
    ) -> Result<()> {
        let added = if let Some(new) = self.dense.as_mut().and_then(|domain| domain.insert(value)) {
            new
        } else {
            let before = self.sparse.len();
            self.sparse.insert(value, context.memory(), worker)?;
            self.sparse.len() != before
        };
        super::update_count(&mut self.count, u64::from(added))
    }

    pub(super) fn consume(
        &mut self,
        values: &KeyColumn,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        context.check_cancelled()?;
        let KeyColumn::Numeric(values) = values else {
            return Err(failed("integer distinct requires numeric storage"));
        };
        if values.ptype() != self.ptype || values.len() != rows {
            return Err(failed("integer distinct input type or extent changed"));
        }
        if self.count == 0 && self.dense.is_none() {
            self.dense = Domain::admit(values, context)?;
        }
        let worker = ChunkWorkerContext::Inline(context.cancellation().clone());
        let before = self.count;
        values.visit_integer(|row, value| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(value) = value {
                self.insert(key(value, self.ptype)?, context, &worker)?;
            }
            Ok(())
        })?;
        context.check_cancelled()?;
        Ok(self.count - before)
    }

    pub(super) fn merge(
        &mut self,
        source: &mut Self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        context.check_cancelled()?;
        if self.ptype != source.ptype {
            return Err(failed("integer distinct domains cannot merge"));
        }
        if self.count == 0 {
            std::mem::swap(self, source);
            return Ok(self.count);
        }
        let worker = ChunkWorkerContext::Inline(context.cancellation().clone());
        let before = self.count;
        if let Some(incoming) = &source.dense {
            if let Some(target) = &mut self.dense
                && incoming.first == target.first
                && incoming.len == target.len
            {
                super::update_count(&mut self.count, target.seen.union(&incoming.seen, context)?)?;
            } else {
                incoming
                    .seen
                    .for_each_marked(incoming.len, context, |slot| {
                        self.insert(incoming.first + slot as u64, context, &worker)
                    })?;
            }
        }
        // Outliers on another worker may already be inside this interval.
        source
            .sparse
            .visit(&worker, |value| self.insert(value, context, &worker))?;
        context.check_cancelled()?;
        Ok(self.count - before)
    }
}
