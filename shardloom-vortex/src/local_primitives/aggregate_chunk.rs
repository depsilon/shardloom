//! A source chunk can feed a scalar or grouped state. The encoded update
//! gets first use. If it declines, its accessors remain valid for this chunk.

use super::{
    GroupedAggregateStates, NativeExecutionContext, NativeNumericAccessorWork, Result,
    ShardLoomError, SimpleAggregateStates, aggregate_timing::AggregateFirstPassTiming,
};
use vortex::array::{ArrayRef, ExecutionCtx};

/// Returns true if a residual selection needed general row access.
#[allow(clippy::too_many_arguments)]
pub(super) fn consume(
    chunk: &ArrayRef,
    columns: &[String],
    selected: Option<&[usize]>,
    scalar: Option<&mut SimpleAggregateStates>,
    grouped: Option<&mut GroupedAggregateStates<'_>>,
    numeric: &mut NativeNumericAccessorWork,
    ctx: &mut ExecutionCtx,
    timing: Option<&mut AggregateFirstPassTiming>,
    context: Option<&NativeExecutionContext<'_>>,
) -> Result<bool> {
    let positions = selected.filter(|rows| rows.len() < chunk.len());
    match (scalar, grouped) {
        (Some(states), None) => {
            let Some(accessors) =
                states.try_update_chunk(chunk, columns, positions, numeric, ctx)?
            else {
                return Ok(false);
            };
            if selected.is_some_and(<[usize]>::is_empty) {
                return Ok(false);
            }
            states.update_general_from_accessors(
                &accessors.values,
                selected,
                chunk.len(),
                context,
            )?;
        }
        (None, Some(states)) => {
            let Some(accessors) = states.try_update_chunk(chunk, columns, positions, timing)?
            else {
                return Ok(false);
            };
            if selected.is_some_and(<[usize]>::is_empty) {
                return Ok(false);
            }
            states.update_general_fallback_from_accessors(
                &accessors.values,
                selected,
                chunk.len(),
                selected.is_some(),
                context,
            )?;
        }
        _ => {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex aggregate chunk requires one state owner".into(),
            ));
        }
    }
    Ok(selected.is_some())
}
