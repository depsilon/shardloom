//! Fold an exact, bounded integer domain before publishing group identities.
//! Only first occurrences enter the ordinary group index. No input coordinate
//! or interval offset survives this batch.

use super::{
    Aggregate, ArrayRef, Cell, DType, Function, IntegerTotal, KeyColumn, NativeExecutionContext,
    NativeNumericOwner, Nullability, PType, ReservedVec, Result, Spec, State, failed, keys,
    logical_field_from_native_array,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_payload::primitive_leaf,
    native_relational_batch::Batch,
    native_relational_index::Sequence,
    native_relational_set::Axis,
};
use vortex::array::arrays::{Struct, struct_::StructArrayExt as _};

#[cfg(test)]
#[path = "native_relational_aggregate_small_group_tests.rs"]
mod tests;

// Bound both the scratch working set and the number of group lookups.
// At 16 rows per slot even the largest partial costs less than the
// per-row ordinals it replaces. The NULL slot counts against the limit.
const MAX_SLOTS: usize = 257;
const MIN_ROWS: usize = 512;

#[derive(Default)]
struct Slot {
    total: IntegerTotal,
    rows: u64,
    coordinate: usize,
    min: i64,
    max: i64,
}

impl Slot {
    fn state(&self, function: Function, count_all: bool) -> Result<State> {
        let mut state = State::default();
        if count_all {
            state.count = self.rows;
        } else if matches!(function, Function::Min | Function::Max) {
            state.count = self.total.count;
            state.extreme = (state.count != 0).then(|| {
                let value = if function == Function::Min {
                    self.min
                } else {
                    self.max
                };
                match u64::try_from(value) {
                    Ok(n) => Cell::NonnegativeInteger(n),
                    Err(_) => Cell::NegativeInteger(value),
                }
            });
        } else {
            state.apply_match_total(function, self.total)?;
        }
        Ok(state)
    }
}

// One materialized value column, one validity domain. Inspecting a later
// binding here must never evaluate a provider or select a CASE branch.
fn inputs<'a>(spec: &'a Spec, array: &ArrayRef) -> Option<(&'a str, bool)> {
    let [(key, DType::Primitive(PType::I64, _))] = &*spec.groups else {
        return None;
    };
    if !matches!(&*spec.group_names, [name] if name == key)
        || array.dtype().is_nullable()
        || !spec.admits_parallel_range_merge()
    {
        return None;
    }
    let mut extrema = false;
    let mut additive = false;
    let mut input = None;
    for m in &spec.measures {
        if m.filter_column.is_some() || m.decimal_source.is_some() || m.decimal_output.is_some() {
            return None;
        }
        if m.function == Function::Count && m.column.is_none() {
            continue;
        }
        let column = m.column.as_deref()?;
        if input.is_some_and(|prior| prior != column) {
            return None;
        }
        input = Some(column);
        match m.function {
            Function::Count => {}
            Function::Sum | Function::Avg
                if m.input_ptype == Some(PType::I64)
                    && m.dtype == DType::Primitive(PType::F64, Nullability::Nullable) =>
            {
                additive = true;
            }
            Function::Min | Function::Max
                if m.input_ptype == Some(PType::I64)
                    && m.dtype == DType::Primitive(PType::I64, Nullability::Nullable) =>
            {
                extrema = true;
            }
            _ => return None,
        }
    }
    // A count-only or extrema-only input has no subtotal to share.
    if !additive {
        return None;
    }
    let input = input?;
    let fields = array.as_opt::<Struct>()?;
    for name in [key.as_str(), input] {
        let field = fields.unmasked_field_by_name(name).ok()?;
        let leaf = primitive_leaf(field)?;
        if leaf.len() != array.len()
            || leaf.dtype() != field.dtype()
            || !matches!(leaf.dtype(), DType::Primitive(PType::I64, _))
        {
            return None;
        }
    }
    Some((input, extrema))
}

struct Partial {
    axis: Axis,
    slots: ReservedVec<Slot>,
    order: ReservedVec<usize>,
}

impl Partial {
    fn admit(
        key: &NativeNumericOwner,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        // Keep monotone and constant prefixes available to the ordered
        // index. Hashing just their representatives would discard the
        // evidence needed to combine adjacent range boundaries. A late
        // reversal remains the ordered index's decision.
        if let Some(values) = key.i64_values() {
            let mut prefix = Sequence::default();
            if values
                .iter()
                .take(128)
                .all(|&k| prefix.observe(k).is_some())
            {
                return Ok(None);
            }
        }
        let limit = MAX_SLOTS.min(key.len() / 16);
        let Some(axis) = Axis::bounded(key, limit, context)? else {
            return Ok(None);
        };
        let memory = context.memory();
        if !has_headroom(
            memory,
            bytes::<Slot>(axis.slots)? + bytes::<usize>(axis.slots)?,
        ) {
            return Ok(None);
        }
        let Some(mut slots) = ReservedVec::try_with_capacity(memory, axis.slots)? else {
            return Ok(None);
        };
        let Some(order) = ReservedVec::try_with_capacity(memory, axis.slots)? else {
            return Ok(None);
        };
        slots.values.resize_with(axis.slots, Slot::default);
        Ok(Some(Self { axis, slots, order }))
    }

    fn update<const EXTREMA: bool>(
        &mut self,
        key: &NativeNumericOwner,
        input: &NativeNumericOwner,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let (keys, key_valid) = key
            .i64_values_with_validity()
            .ok_or_else(|| failed("group key type changed"))?;
        let (values, valid) = input
            .i64_values_with_validity()
            .ok_or_else(|| failed("group value type changed"))?;
        let all_keys = key_valid.all_true();
        let all_values = valid.all_true();
        for row in 0..keys.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let value = (all_keys || key_valid.value(row)).then(|| i128::from(keys[row]));
            let position = self
                .axis
                .position(value)
                .ok_or_else(|| failed("group key left its checked interval"))?;
            let slot = &mut self.slots.values[position];
            if slot.rows == 0 {
                slot.coordinate = row;
                self.order.values.push(position);
            }
            // Both counts are bounded by the length of this one source.
            // All i64 prefixes of that length fit the exact i128 total.
            slot.rows += 1;
            if all_values || valid.value(row) {
                let value = values[row];
                if EXTREMA {
                    if slot.total.count == 0 {
                        slot.min = value;
                        slot.max = value;
                    } else {
                        slot.min = slot.min.min(value);
                        slot.max = slot.max.max(value);
                    }
                }
                slot.total.push(value);
            }
        }
        context.check_cancelled()
    }

    fn publish(
        mut self,
        aggregate: &mut Aggregate<'_>,
        batch: &Batch,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let groups = aggregate
            .groups
            .as_mut()
            .ok_or_else(|| failed("missing integer group state"))?;
        groups.resolve_first_rows(
            batch,
            self.order.values.len(),
            context,
            batch_rows,
            |resolve| {
                for &index in &self.order.values {
                    let slot = &mut self.slots.values[index];
                    slot.coordinate = resolve(slot.coordinate)?;
                }
                Ok(())
            },
        )?;
        aggregate.reserve_states(array, context)?;
        // Preserve the ordinary measure order, including canonical followers.
        // Only checked merges can affect persistent counts and sums.
        let spec = aggregate.spec.clone();
        for (index, measure) in spec.measures.iter().enumerate() {
            context.check_cancelled()?;
            if aggregate.is_canonical_follower(index) {
                continue;
            }
            for &position in &self.order.values {
                let slot = &self.slots.values[position];
                let state = slot.state(measure.function, measure.column.is_none())?;
                aggregate.merge_group_state(index, measure, slot.coordinate, &state, context)?;
            }
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|c| {
            c.small_group_input_rows += array.len() as u64;
            c.small_group_representatives += self.order.values.len() as u64;
        });
        context.check_cancelled()
    }
}

pub(super) fn try_consume(
    aggregate: &mut Aggregate<'_>,
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
) -> Result<bool> {
    if array.len() < MIN_ROWS
        || batch_rows == 0
        || aggregate
            .groups
            .as_ref()
            .is_none_or(|groups| groups.rows() > MAX_SLOTS)
    {
        return Ok(false);
    }
    let Some((column, extrema)) = inputs(&aggregate.spec, array) else {
        return Ok(false);
    };
    let batch = Batch::for_membership(array.clone(), &aggregate.spec.group_names, context)?;
    let KeyColumn::Numeric(key) = batch.key(0)? else {
        return Ok(false);
    };
    let Some(mut partial) = Partial::admit(key, context)? else {
        return Ok(false);
    };
    let owner = keys(&logical_field_from_native_array(array, column)?, context)?;
    let KeyColumn::Numeric(input) = &owner else {
        return Err(failed("grouped integer input type changed"));
    };
    if input.len() != array.len() || key.len() != array.len() {
        return Err(failed("grouped integer input length changed"));
    }
    if extrema {
        partial.update::<true>(key, input, context)?;
    } else {
        partial.update::<false>(key, input, context)?;
    }
    drop(owner);
    partial.publish(aggregate, &batch, array, context, batch_rows)?;
    Ok(true)
}
