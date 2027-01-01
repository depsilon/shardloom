//! Preserve streaming payload validation without retaining a copied population.

use super::{
    CopyPolicy, CopyState, NativeNumericOwner, Rows, Value, check, copy_rows, result_batch,
    vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use vortex::array::{
    ArrayRef, Columnar, ExecutionCtx, IntoArray, VortexSessionExecute as _, arrays::Dict,
    dtype::DType, memory::HostMemorySessionExt as _,
};

#[path = "native_payload_validation_typed.rs"]
mod typed;
pub(super) use typed::dictionary::{checked_selection, expose_codes};
pub(in crate::local_primitives) use typed::dictionary::{
    expose_dictionary_codes, integer_dictionary_scratch, visit_required_codes,
};
pub(in crate::local_primitives) use typed::{
    carried_key_workspace, covers_narrow_decimals, covers_packed_integers, covers_values,
    prove_resident_record,
};
pub(super) use typed::{prove_decimal, prove_nested, prove_selection};

/// A complete source or slice has already resolved its row domain. Never
/// widen this proof across a parent mask or an earlier dictionary owner.
pub(super) fn prove_complete_dictionary(
    column: &ArrayRef,
    dtype: &DType,
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if !matches!(rows, Rows::All(n) if n == column.len()) || column.dtype() != dtype {
        return Ok(false);
    }
    typed::dictionary::prove(column, rows, context)
}

/// Visit the same complete field domains as `detach`, keeping no payload rows.
/// Rich and nullable records share the copier's parent masks and field order;
/// flat nonnullable records retain their existing direct field resolution.
pub(in crate::local_primitives) fn validate_record(
    array: &ArrayRef,
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    context.check_cancelled()?;
    if array.dtype().is_nullable()
        || fields
            .iter()
            .any(|(_, dtype)| super::is_nested(dtype) || matches!(dtype, DType::Decimal(..)))
    {
        let metadata = crate::native_payload_schema::reserve_schema(array.dtype(), context)?;
        let allocator =
            crate::owned_buffers::with_credit(context.native_session().host_allocator(), metadata);
        drop(copy_rows::<false>(
            Some(array),
            Rows::All(array.len()),
            array.dtype(),
            CopyState::unmeasured(CopyPolicy::ValidateValues),
            context,
            &allocator,
        )?);
        return context.check_cancelled();
    }
    let mut execution = context.native_session().create_execution_ctx();
    for (name, dtype) in fields {
        context.check_cancelled()?;
        let column = super::super::logical_field_from_native_array(array, name)?;
        if column.dtype() == dtype
            && column.len() == array.len()
            && typed::prove_visible(&column, array.len(), context)?
        {
            continue;
        }
        let column = expose_codes(&column, context)?.unwrap_or(column);
        let column = if column.is::<Dict>() {
            let rows = Rows::All(array.len());
            if prove_complete_dictionary(&column, dtype, rows, context)? {
                continue;
            }
            checked_selection(
                &column,
                rows,
                &context.native_session().host_allocator(),
                &mut execution,
                context,
            )?
        } else {
            column
        };
        let column = column
            .execute::<Columnar>(&mut execution)
            .map(IntoArray::into_array)
            .map_err(vortex_error)?;
        let numeric = super::selected_numeric(&column, dtype, &mut execution)?;
        if validate_typed_column(
            &column,
            dtype,
            array.len(),
            numeric.as_ref(),
            &mut execution,
            context,
        )? {
            continue;
        }
        drop(result_batch::build_column_prefix_with_float_policy(
            dtype,
            array.len(),
            0,
            &context.native_session().host_allocator(),
            context.float_policy(),
            |row| {
                check(row, context)?;
                #[cfg(all(test, debug_assertions))]
                super::super::native_relational_observation::record(|counts| {
                    counts.payload_validation_scalar_calls += 1;
                });
                if let Some(numeric) = &numeric {
                    numeric.stat_value(row).map(Value::from)
                } else {
                    result_batch::scalar_value(&column, row, &mut execution)
                }
            },
        )?);
    }
    context.check_cancelled()
}

/// Reuse the same complete leaf validator after an owner has resolved its
/// observed selection. False leaves unsupported or changed domains with the
/// caller's original scalar path; it never certifies a partial column.
pub(in crate::local_primitives) fn validate_typed_column(
    column: &ArrayRef,
    dtype: &DType,
    rows: usize,
    numeric: Option<&NativeNumericOwner>,
    execution: &mut ExecutionCtx,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if column.dtype() != dtype || column.len() != rows {
        return Ok(false);
    }
    if let Some(numeric) = numeric {
        result_batch::validate_numeric_column(
            dtype,
            numeric.primitive(),
            numeric.validity(),
            &context.native_session().host_allocator(),
            context.float_policy(),
            || context.check_cancelled(),
        )?;
        return Ok(true);
    }
    typed::validate(column, execution, context)
}
