//! A single exact signed or unsigned total with one or more equal count
//! domains. The existing typed pages remain independently mergeable. Use
//! the original ordered measure loop if even one operation can fail.
use super::{
    super::super::{extrema_pair, ordinals::CountRun},
    ArrayRef, CompactI128, Function, GroupOrdinals, Integer, KeyColumn, Kind,
    NativeExecutionContext, Result, Spec, Table,
};
use vortex::array::arrays::{Struct, struct_::StructArrayExt as _};

pub(super) fn consume(
    table: &mut Table,
    spec: &Spec,
    array: &ArrayRef,
    ordinals: &GroupOrdinals<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let count_width = table.widths[Kind::Count as usize];
    if count_width == 0
        || count_width + 1 != spec.measures.len()
        || table.widths[Kind::Integer as usize] != 1
        || ordinals.len() != array.len()
        || array.is_empty()
        || array.dtype().is_nullable()
        || table.policy != context.float_policy()
        || table.groups > array.len()
    {
        return Ok(false);
    }
    let Some(fields) = array.as_opt::<Struct>() else {
        return Ok(false);
    };
    let Some(additive) = spec
        .measures
        .iter()
        .find(|m| matches!(m.function, Function::Sum | Function::Avg))
    else {
        return Ok(false);
    };
    let Some(name) = additive.column.as_deref() else {
        return Ok(false);
    };
    let mut named = None;
    for measure in &spec.measures {
        if measure.filter_column.is_some() {
            return Ok(false);
        }
        if measure.function == Function::Count
            && (measure.column.as_deref().is_some_and(|field| field != name)
                || *named.get_or_insert(measure.column.is_some()) != measure.column.is_some())
        {
            return Ok(false);
        }
    }
    let Ok(source) = fields.unmasked_field_by_name(name) else {
        return Ok(false);
    };
    if !extrema_pair::count_ready(source) || source.len() != array.len() {
        return Ok(false);
    }
    if !headroom(table, count_width, array.len(), context)? {
        return Ok(false);
    }
    let Some(KeyColumn::Numeric(owner)) = KeyColumn::try_borrow(source, context)? else {
        return Ok(false);
    };
    if !owner.is_integer()
        || Some(owner.ptype()) != additive.input_ptype
        || owner.len() != ordinals.len()
    {
        return Ok(false);
    }
    observe_computation!(also_debug; aggregate_value_preparations += 1);
    observe_computation!(aggregate_column_resolutions += 1);
    ordinals.bind_numeric(&owner, None)?;
    let count_nulls = named == Some(false);
    bind_states!(table.integers, totals, {
        bind_states!(table.counts, counts, {
            // Keep the weighted COUNT behavior on consecutive equal
            // ordinals. No update is made for an empty validity interval.
            let mut flush = |group: usize, weight: u64| -> Result<()> {
                if weight != 0 {
                    let start = group * count_width;
                    for offset in 0..count_width {
                        CountRun::scalar(weight).apply(&mut counts[start + offset])?;
                    }
                }
                Ok(())
            };
            let mut previous = 0;
            let mut run = 0;
            owner.visit_integer(|row, value| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let group = ordinals.at(row);
                if let Some(value) = value {
                    let sum: &mut Integer = &mut totals[group];
                    sum.count += 1;
                    sum.sum = CompactI128::from_i128(sum.sum.into_i128() + value);
                }
                if previous != group {
                    flush(previous, run)?;
                    previous = group;
                    run = 0;
                }
                run += u64::from(count_nulls || value.is_some());
                Ok(())
            })?;
            flush(previous, run)?;
        });
    });
    context.check_cancelled()?;
    observe_computation!(also_debug; grouped_additive_blocks += 1, grouped_additive_rows += array.len() as u64,
        grouped_count_traversals_saved += count_width as u64);
    Ok(true)
}

// Every integer coefficient is in [i64::MIN, u64::MAX]. Check the widest
// possible prefix before changing any slot, even if the first measure is a
// COUNT. A failed proof leaves the exact measure-first error in charge.
fn headroom(
    table: &Table,
    width: usize,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let Some(bound) = i128::from(u64::MAX).checked_mul(i128::from(rows as u64)) else {
        return Ok(false);
    };
    let high = u64::MAX - rows as u64;
    for group in 0..table.groups {
        if group.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let saved = table.integers[group];
        let value = saved.sum.into_i128();
        if saved.count > high
            || value < i128::MIN + bound
            || value > i128::MAX - bound
            || (0..width).any(|slot| table.counts[group * width + slot] > high)
        {
            return Ok(false);
        }
    }
    Ok(true)
}
