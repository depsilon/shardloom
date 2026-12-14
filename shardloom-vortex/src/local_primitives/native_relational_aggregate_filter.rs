//! Select a measure's Boolean domain before preparing any of its value owners.

use super::{GroupOrdinals, Measure};
use crate::{
    local_primitives::{
        logical_field_from_native_array, native_local_selection::LocalSelection,
        native_relational_expression::true_mask,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use shardloom_exec::live_memory::MemoryLease;
use vortex::array::ArrayRef;

#[cfg(test)]
#[path = "native_relational_aggregate_filter_tests.rs"]
mod tests;

pub(super) struct Selected<'a> {
    pub(super) array: ArrayRef,
    pub(super) groups: GroupOrdinals<'a>,
    _metadata: MemoryLease,
}

pub(in crate::local_primitives) fn rows(
    array: &ArrayRef,
    filter: Option<&str>,
    context: &NativeExecutionContext<'_>,
) -> Result<LocalSelection> {
    context.check_cancelled()?;
    let Some(filter) = filter else {
        return Ok(LocalSelection::all(array.len()));
    };
    let predicate = logical_field_from_native_array(array, filter)?;
    let mask = true_mask(&predicate, context)?;
    LocalSelection::from_mask(&mask, context)
}

pub(super) fn select<'a>(
    array: &ArrayRef,
    groups: &'a GroupOrdinals<'_>,
    measure: &Measure,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Selected<'a>>> {
    if measure.filter_column.is_none() {
        return Ok(None);
    }
    let rows = rows(array, measure.filter_column.as_deref(), context)?;
    #[cfg(all(test, debug_assertions))]
    super::super::native_relational_observation::record(|counts| {
        counts.aggregate_filter_selections += 1;
    });
    if rows.len() == array.len() {
        return Ok(None);
    }
    let metadata = context.memory().reserve(2048)?;
    Ok(Some(Selected {
        array: rows.select(array, context)?,
        groups: groups.select(rows),
        _metadata: metadata,
    }))
}
