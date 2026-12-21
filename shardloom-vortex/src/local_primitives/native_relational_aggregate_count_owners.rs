//! Merge a terminal pair of integer directories in key space. Source
//! ranges may overlap arbitrarily. Exactly one slot owns the checked total,
//! including groups with no valid measures, before the order can prune it.

use super::{
    Aggregate, Arc, CompletedPrefix, DType, Function, NativeExecutionContext, Nullability, Program,
    ReservedVec, Result, SharedRef, StructArray, Value, failed, output::CompletedCounts,
    result_batch, update_count, vortex_error,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_order,
};
use std::cmp::Ordering;
use vortex::array::{IntoArray as _, memory::HostMemorySessionExt as _};

struct Domain<'a> {
    first: i128,
    slots: &'a [u32],
    counts: CompletedCounts<'a>,
    rows: usize,
}

impl<'a> Domain<'a> {
    fn bind(state: &'a Aggregate<'_>) -> Result<Option<Self>> {
        let Some(groups) = &state.groups else {
            return Ok(None);
        };
        let Some((first, slots)) = groups.complete_integer_slots() else {
            return Ok(None);
        };
        let rows = groups.rows();
        // A very sparse exact directory can still be useful for insertion.
        // Scanning all of its empty slots at completion need not be useful.
        if rows < 1024 || slots.len() > rows.saturating_mul(4) {
            return Ok(None);
        }
        Ok(Some(Self {
            first,
            slots,
            counts: state.completed_counts(0)?,
            rows,
        }))
    }

    fn split_before(&self, key: i128) -> (&'a [u32], &'a [u32]) {
        // Two valid domains can be more than usize::MAX positions apart.
        let cut = usize::try_from(key - self.first).unwrap_or(usize::MAX);
        self.slots.split_at(cut.min(self.slots.len()))
    }
}

/// Visit each occupied key once, in its requested tie order. At most
/// three contiguous pieces exist. Gaps outside both directories cost
/// nothing even when the keys sit at opposite integer extremes.
fn visit_keys(
    a: &Domain<'_>,
    b: &Domain<'_>,
    descending: bool,
    context: &NativeExecutionContext<'_>,
    mut visit: impl FnMut(i128, u32, u32) -> Result<()>,
) -> Result<()> {
    let start = a.first.max(b.first);
    let (a_lead, a_rest) = a.split_before(start);
    let (b_lead, b_rest) = b.split_before(start);
    let shared = a_rest.len().min(b_rest.len());
    let (a_pair, a_tail) = a_rest.split_at(shared);
    let (b_pair, b_tail) = b_rest.split_at(shared);
    let mut spans = [
        (a.first.min(b.first), a_lead, b_lead),
        (start, a_pair, b_pair),
        (start + shared as i128, a_tail, b_tail),
    ];
    if descending {
        spans.reverse();
    }
    for (first, left, right) in spans {
        let len = left.len().max(right.len());
        for offset in 0..len {
            if offset.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let index = if descending { len - 1 - offset } else { offset };
            let left_slot = left.get(index).copied().unwrap_or(0);
            let right_slot = right.get(index).copied().unwrap_or(0);
            if left_slot != 0 || right_slot != 0 {
                visit(first + index as i128, left_slot, right_slot)?;
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Candidate {
    key: i128,
    ordinal: usize,
    count: u64,
}

fn compare(prefix: &CompletedPrefix, a: Candidate, b: Candidate) -> Result<Ordering> {
    for column in &prefix.order.values {
        let order = if column.slot == 0 {
            column.compare(Some(a.key), Some(b.key), |x, y| x.cmp(&y))?
        } else {
            column.compare(Some(a.count), Some(b.count), |x, y| x.cmp(&y))?
        };
        if !order.is_eq() {
            return Ok(order);
        }
    }
    Ok(a.ordinal.cmp(&b.ordinal))
}

impl Program {
    /// Only the scan's final merge may submit this proof. A join can
    /// still add unmatched rows after the workers have finished.
    pub(in crate::local_primitives) fn merge_completed_counts(
        &self,
        left: &Aggregate<'_>,
        right: &Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Option<(Aggregate<'static>, u64)>> {
        context.check_cancelled()?;
        let (Some(prefix), [(_, DType::Primitive(ptype, Nullability::NonNullable))], [measure]) =
            (&self.prefix, &self.groups[..], &self.measures[..])
        else {
            return Ok(None);
        };
        if measure.function != Function::Count
            || !ptype.is_int()
            || !self.mergeable
            || !self.admits_group_prefix()
            || prefix.order.values.iter().any(|column| column.slot > 1)
        {
            return Ok(None);
        }
        for state in [left, right] {
            if !matches!(&state.spec, SharedRef::Shared(binding) if Arc::ptr_eq(&self.spec, binding))
            {
                return Err(failed("completed groups require the same bound aggregate"));
            }
        }
        let (Some(a), Some(b)) = (Domain::bind(left)?, Domain::bind(right)?) else {
            return Ok(None);
        };
        if !prefix.bounded(a.rows.max(b.rows))
            || !has_headroom(context.memory(), bytes::<Candidate>(prefix.limit)?)
        {
            return Ok(None);
        }
        let Some(mut heap) =
            ReservedVec::<Candidate>::try_with_capacity(context.memory(), prefix.limit)?
        else {
            return Ok(None);
        };
        let key_order = prefix.order.values.iter().find(|column| column.slot == 0);
        let descending = key_order.is_some_and(|column| column.descending);
        let primary = &prefix.order.values[0];
        let mut total = 0_u64;
        #[cfg(all(test, debug_assertions))]
        let mut offers = 0_u64;
        visit_keys(&a, &b, descending, context, |key, left_slot, right_slot| {
            // Preserve first-encounter order for the published rows even when
            // the directory traversal runs backwards or keys have gaps.
            let (ordinal, count) = if left_slot == 0 {
                let row = (right_slot - 1) as usize;
                (a.rows + row, b.counts.at(row))
            } else {
                let row = (left_slot - 1) as usize;
                let mut count = a.counts.at(row);
                if right_slot != 0 {
                    update_count(&mut count, b.counts.at((right_slot - 1) as usize))?;
                }
                (row, count)
            };
            total += 1;
            // Check every sum before using the bound. Keys are unique and
            // arrive best first, so no later key wins a tie. With COUNT
            // alone the original ordinal must still settle equal counts.
            if heap.values.len() == prefix.limit {
                let worst = heap.values[0].count;
                if primary.slot == 0
                    || (count == worst && key_order.is_some())
                    || (if primary.descending {
                        count < worst
                    } else {
                        count > worst
                    })
                {
                    return Ok(());
                }
            }
            #[cfg(all(test, debug_assertions))]
            {
                offers += 1;
            }
            native_order::offer(
                &mut heap.values,
                prefix.limit,
                Candidate {
                    key,
                    ordinal,
                    count,
                },
                |x, y| compare(prefix, x, y),
            )?;
            Ok(())
        })?;
        context.check_cancelled()?;
        heap.values.sort_unstable_by_key(|row| row.ordinal);
        let output = self.retain_counts(&heap.values, context, batch_rows)?;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|work| {
            work.aggregate_completed_count_keys += total;
            work.aggregate_completed_count_overlaps += (a.rows + b.rows) as u64 - total;
            work.aggregate_completed_count_winners += heap.values.len() as u64;
            work.aggregate_completed_count_offers += offers;
        });
        Ok(Some((output, total)))
    }

    fn retain_counts(
        &self,
        rows: &[Candidate],
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Aggregate<'static>> {
        let (name, dtype) = &self.groups[0];
        let keys = result_batch::build_column(
            dtype,
            rows.len(),
            &context.native_session().host_allocator(),
            |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let key = rows[row].key;
                Ok(if dtype.is_signed_int() {
                    Value::Int(i64::try_from(key).map_err(vortex_error)?)
                } else {
                    Value::UInt(u64::try_from(key).map_err(vortex_error)?)
                })
            },
        )?;
        let batch = StructArray::from_fields(&[(name.as_str(), keys)])
            .map_err(vortex_error)?
            .into_array();
        let mut output = self.start(context.memory())?;
        let groups = output
            .groups
            .as_mut()
            .ok_or_else(|| failed("completed count groups missing"))?;
        let mapping = groups.intern_batch(batch, context, batch_rows)?;
        if groups.rows() != rows.len() {
            return Err(failed("completed count keys changed identity"));
        }
        output.reserve_states_for_merged(rows.len(), context)?;
        output.add_count_weights(
            &mapping.values,
            rows.iter().map(|row| row.count),
            super::count_weights::Origin::Merge,
            context,
        )?;
        Ok(output)
    }
}
