//! Copy a selected Vortex leaf into independent result storage. Selection,
//! casts, parent masks and raw unobserved values belong to the caller.

use super::{
    ArrayRef, DType, HostAllocatorRef, NativeExecutionContext, NativeNumericOwner, Result, check,
    result_batch, vortex_error,
};
use vortex::array::{ExecutionCtx, arrays::PrimitiveArray};

/// Prepare storage and validity once, after the owner has resolved its rows.
pub(in crate::local_primitives) fn selected_numeric(
    column: &ArrayRef,
    dtype: &DType,
    execution: &mut ExecutionCtx,
) -> Result<Option<NativeNumericOwner>> {
    if !matches!(dtype, DType::Primitive(..))
        && crate::native_payload_schema::temporal_storage(dtype).is_none()
    {
        return Ok(None);
    }
    let primitive = result_batch::scalar_storage(column, execution)?
        .execute::<PrimitiveArray>(execution)
        .map_err(vortex_error)?;
    NativeNumericOwner::new(primitive, execution).map(Some)
}

/// Return the output and the number of adapter scalar constructions. A
/// retained record supplies its schema-owning allocator. A standalone field
/// uses its execution allocator. Both visit the same selected values.
pub(in crate::local_primitives) fn copy_selected(
    column: &ArrayRef,
    dtype: &DType,
    execution: &mut ExecutionCtx,
    context: &NativeExecutionContext<'_>,
    owner: Option<&HostAllocatorRef>,
) -> Result<(ArrayRef, usize)> {
    let rows = column.len();
    let allocator = owner.cloned().unwrap_or_else(|| execution.host_allocator());
    if let Some(numeric) = selected_numeric(column, dtype, execution)? {
        let output = result_batch::copy_numeric_column(
            dtype,
            numeric.primitive(),
            numeric.validity(),
            &allocator,
            context.float_policy(),
            || context.check_cancelled(),
        )?;
        return Ok((output, 0));
    }
    let variable = result_batch::VariableValues::try_new(column, execution)?;
    #[cfg(test)]
    super::super::native_relational_join_cost::leaf_copy(rows, variable.is_some());
    let output = if let Some(variable) = variable {
        // Keep the selected column's provider context for input evaluation.
        // The output buffers alone hold the record's independent schema credit.
        let mut writer = owner.map(crate::owned_buffers::construction_context);
        let output =
            variable.copy_column(dtype, rows, writer.as_mut().unwrap_or(execution), || {
                context.check_cancelled()
            })?;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.variable_output_copy_rows += rows as u64;
        });
        output
    } else {
        result_batch::build_column_with_float_policy(
            dtype,
            rows,
            &allocator,
            context.float_policy(),
            |row| {
                check(row, context)?;
                result_batch::scalar_value(column, row, execution)
            },
        )?
    };
    // Text and binary construct one scalar during sizing. The second visit
    // uses immutable bytes directly. Other scalar leaves have one pass.
    Ok((output, rows))
}
