//! Exact union of range-local COUNT(DISTINCT) state. Group remapping precedes
//! membership probes; partial cardinalities are never added together.

use super::{
    Aggregate, Cell, DType, Distinct, Function, Measure, NativeExecutionContext, Nullability,
    PType, Result, add_count, failed, logical_field_from_native_array, native_payload,
    vortex_error,
};
use crate::local_primitives::native_relational_rows::DistinctMeasureRows;

pub(super) fn admitted(measure: &Measure) -> bool {
    measure.function == Function::CountDistinct
        && measure.column.is_some()
        && measure.decimal_source.is_none()
        && measure.decimal_output.is_none()
        && matches!(
            measure.distinct_fields.as_ref(),
            [(group, DType::Primitive(PType::U64, Nullability::NonNullable)), (value, dtype)]
                if group == "group" && value == "value" && !native_payload::is_nested(dtype)
        )
}

pub(super) fn merge_scalar(
    target: &mut Distinct<'_>,
    source: &mut Distinct<'_>,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
) -> Result<u64> {
    context.check_cancelled()?;
    let (target, source) = match (target, source) {
        (Distinct::Integer(target), Distinct::Integer(source)) => {
            return target.merge(source, context);
        }
        (Distinct::Rows(target), Distinct::Rows(source)) => (target, source),
        _ => return Err(failed("distinct states have different representations")),
    };
    target.release_transient_caches();
    let prior_rows = target.rows();
    // The scalar group ordinal remains zero, so the stored native key hash is
    // still valid. Reuse the ordinary set merge and copy only new payloads.
    for batch in source.indexed_batches()? {
        target.intern_merged_batch(batch, context, batch_rows, None)?;
    }
    context.check_cancelled()?;
    u64::try_from(target.rows() - prior_rows).map_err(vortex_error)
}

pub(super) fn record(
    states: &mut [super::State],
    width: usize,
    measure_index: usize,
    group: usize,
    added: u64,
) -> Result<()> {
    let index = group
        .checked_mul(width)
        .and_then(|index| index.checked_add(measure_index))
        .ok_or_else(|| failed("distinct merged accumulator index overflow"))?;
    let state = states
        .get_mut(index)
        .ok_or_else(|| failed("distinct merged group has no accumulator"))?;
    add_count(state, added)
}

pub(super) fn merge_grouped(
    target: &mut Aggregate<'_>,
    source: &Aggregate<'_>,
    group_mapping: &[usize],
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
) -> Result<()> {
    let width = target.spec.measures.len();
    for measure_index in 0..width {
        if target.spec.measures[measure_index].function != Function::CountDistinct
            || target.is_canonical_follower(measure_index)
        {
            continue;
        }
        context.check_cancelled()?;
        let source_set = source.distinct.values[measure_index]
            .as_ref()
            .ok_or_else(|| failed("distinct source set absent during merge"))?;
        let target_set = target.distinct.values[measure_index]
            .as_mut()
            .ok_or_else(|| failed("distinct target set absent during merge"))?;
        let states = &mut target.states.values;
        let group_count = states.len() / width;
        let mut add = |group, added| record(states, width, measure_index, group, added);
        let (target_set, source_set) = match (target_set, source_set) {
            (Distinct::GroupedInteger(target), Distinct::GroupedInteger(source)) => {
                target.merge(source, group_mapping, context, add)?;
                continue;
            }
            (Distinct::Rows(target), Distinct::Rows(source)) => (target, source),
            _ => return Err(failed("grouped DISTINCT requires group ordinals")),
        };
        target_set.release_transient_caches();
        for partial in source_set.indexed_batches()? {
            context.check_cancelled()?;
            let batch = partial.batch();
            let groups = batch.key(0)?;
            let values = batch.key(1)?;
            let column = logical_field_from_native_array(&batch.array, "value")?;
            let distinct_rows = DistinctMeasureRows {
                measure_column: &column,
                measure_values: values,
                group_count,
                group_at: |row| {
                    let Cell::NonnegativeInteger(group) = groups.cell(row)? else {
                        return Err(failed("distinct source group ordinal is invalid"));
                    };
                    let group = usize::try_from(group).map_err(vortex_error)?;
                    let mapped = *group_mapping
                        .get(group)
                        .ok_or_else(|| failed("distinct source group ordinal exceeds merge map"))?;
                    Ok((mapped, (group == mapped).then_some(partial)))
                },
            };
            super::insert_distinct_rows(
                target_set,
                &distinct_rows,
                false,
                context,
                batch_rows,
                &mut |group, _| add(group, 1),
            )?;
        }
    }
    context.check_cancelled()
}
