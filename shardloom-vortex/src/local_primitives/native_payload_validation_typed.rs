//! Native-view validation after the caller proves dtype and coordinates.

use super::super::{CHECK_INTERVAL, native_list, resident_validity};
use super::{NativeExecutionContext, Result, Rows, check, result_batch, vortex_error};
use vortex::array::{
    ArrayRef, ExecutionCtx, VortexSessionExecute as _,
    arrays::{
        Bool, ListView, Primitive, Struct, VarBinView, bool::BoolArrayExt,
        listview::ListViewArrayExt as _, struct_::StructArrayExt as _,
        varbinview::VarBinViewArrayExt as _,
    },
    dtype::DType,
    validity::Validity,
};

/// Each Vortex view length fits a u32. Prove both limits used by the
/// ordinary variable-width accumulator, including repeated coordinates.
fn bounded_bytes(rows: usize) -> bool {
    rows.checked_mul(u32::MAX as usize)
        .is_some_and(|bytes| u64::try_from(bytes).is_ok())
}

/// A host mask can be consulted at one checked ordinal without executing
/// the provider for any other value. Leave contradictory masks to the
/// ordinary validator, which owns the diagnostic.
fn admitted(column: &ArrayRef, validity: &Validity) -> bool {
    resident_validity(validity)
        && (column.dtype().is_nullable() || validity.definitely_no_nulls())
        && !matches!(validity, Validity::Array(mask)
            if mask.len() != column.len() || mask.dtype().is_nullable())
}

/// A complete leaf proof is independent of which valid positions a parent
/// exposes. No float, temporal, decimal, dictionary or pending value can be
/// certified from its logical type alone.
fn complete_leaf(column: &ArrayRef, rows: usize) -> Result<bool> {
    let storage = if let Some(values) = column.as_opt::<Primitive>() {
        let ptype = values.ptype();
        column.dtype().as_ptype() == ptype
            && ptype.is_int()
            && rows.checked_mul(ptype.byte_width()).is_some()
            && values.buffer_handle().as_host_opt().is_some_and(|bytes| {
                column.len().checked_mul(ptype.byte_width()) == Some(bytes.len())
            })
    } else if let Some(views) = column.as_opt::<VarBinView>() {
        bounded_bytes(rows)
            && (matches!(column.dtype(), DType::Binary(_)) || views.has_validated_utf8())
            && column.is_host()
    } else {
        column.is::<Bool>() && column.is_host()
    };
    Ok(storage && admitted(column, &column.validity().map_err(vortex_error)?))
}

/// Inspect at most the immediate physical children. Deeper, deferred or
/// value-dependent inputs stay with the ordered payload traversal. No
/// selected child vector is needed when every reachable leaf is total.
fn prove_nested(
    column: &ArrayRef,
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if let Some(record) = column.as_opt::<Struct>() {
        if !admitted(column, &record.struct_validity()) {
            return Ok(false);
        }
        let fields = column.dtype().as_struct_fields();
        let children = record.iter_unmasked_fields();
        if children.len() != fields.nfields() {
            return Ok(false);
        }
        for (i, child) in children.enumerate() {
            check(i, context)?;
            if child.len() != column.len()
                || fields.field_by_index(i).as_ref() != Some(child.dtype())
                || !complete_leaf(child, rows.len())?
            {
                return Ok(false);
            }
        }
        check_blocks(rows.len(), context)?;
    } else if let Some(list) = column.as_opt::<ListView>() {
        if !admitted(column, &list.listview_validity()) {
            return Ok(false);
        }
        let mut execution = context.native_session().create_execution_ctx();
        let lists = native_list::Column::new(column.clone(), &mut execution)?;
        // A list view can overlap or reorder every interval. The product is
        // only an upper bound for byte arithmetic. Check the selected extents
        // themselves in order, with no assumption of monotonic offsets.
        let Some(bound) = rows.len().checked_mul(lists.elements.len()) else {
            return Ok(false);
        };
        let DType::List(element, _) = column.dtype() else {
            return Ok(false);
        };
        if element.as_ref() != lists.elements.dtype()
            || !lists.has_resident_coordinates()
            || !complete_leaf(&lists.elements, bound)?
        {
            return Ok(false);
        }
        for (i, row) in rows.iter().enumerate() {
            check(i, context)?;
            lists.coordinates(row.expect("all coordinates are present"), &mut execution)?;
        }
    } else {
        return Ok(false);
    }
    #[cfg(all(test, debug_assertions))]
    super::super::super::native_relational_observation::record(|counts| {
        counts.payload_validation_nested_proved_rows += rows.len() as u64;
    });
    Ok(true)
}

/// Only called after the position owner checked the entire input extent.
/// Never replace a missing parent, change nullability or observe a hidden
/// value. On invalid UTF-8, leave error coordinates to the selected array.
pub(in super::super) fn prove_selection(
    column: &ArrayRef,
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if !matches!(rows, Rows::Native(_)) || !rows.all_present() {
        return Ok(false);
    }
    if matches!(column.dtype(), DType::List(..) | DType::Struct(..)) {
        return prove_nested(column, rows, context);
    }
    if !(column.is::<Bool>() || column.is::<VarBinView>()) || !column.is_host() {
        return Ok(false);
    }
    let validity = column.validity().map_err(vortex_error)?;
    if !admitted(column, &validity) {
        return Ok(false);
    }
    let views = column.as_opt::<VarBinView>();
    if views.is_some() && !bounded_bytes(rows.len()) {
        return Ok(false);
    }
    if let Some(values) = views
        && matches!(column.dtype(), DType::Utf8(_))
        && !values.has_validated_utf8()
        && !matches!(validity, Validity::AllInvalid)
    {
        let mask = match &validity {
            Validity::Array(mask) => Some(mask.as_::<Bool>()),
            _ => None,
        };
        let bits = mask.as_ref().map(BoolArrayExt::bit_buffer_view);
        for (row, index) in rows.iter().enumerate() {
            check(row, context)?;
            let index = index.expect("all coordinates are present");
            if bits.as_ref().is_none_or(|mask| mask.value(index))
                && values.utf8_slice_at(index).is_err()
            {
                return Ok(false);
            }
        }
    } else {
        check_blocks(rows.len(), context)?;
    }
    #[cfg(all(test, debug_assertions))]
    {
        record(column, rows.len());
        super::super::super::native_relational_observation::record(|counts| {
            counts.payload_validation_view_proved_rows += rows.len() as u64;
        });
    }
    Ok(true)
}

fn check_blocks(rows: usize, context: &NativeExecutionContext<'_>) -> Result<()> {
    for _ in (0..rows).step_by(CHECK_INTERVAL) {
        context.check_cancelled()?;
    }
    Ok(())
}

#[cfg(all(test, debug_assertions))]
fn record(column: &ArrayRef, rows: usize) {
    super::super::super::native_relational_observation::record(|counts| {
        if column.is::<Bool>() {
            counts.payload_boolean_validation_columns += 1;
            counts.payload_boolean_validation_rows += rows as u64;
        } else {
            counts.payload_variable_validation_columns += 1;
            counts.payload_variable_validation_rows += rows as u64;
        }
    });
}

pub(super) fn validate(
    column: &ArrayRef,
    execution: &mut ExecutionCtx,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if !(column.is::<Bool>() || column.is::<VarBinView>()) || !column.is_host() {
        return Ok(false);
    }
    let validity = column.validity().map_err(vortex_error)?;
    let views = column.as_opt::<VarBinView>();
    // Resident Boolean values and checked views carry their domain proof.
    // Deferred validity and unchecked UTF-8 retain ordered evaluation.
    if admitted(column, &validity)
        && views.as_ref().is_none_or(|values| {
            bounded_bytes(column.len())
                && (matches!(column.dtype(), DType::Binary(_)) || values.has_validated_utf8())
        })
    {
        check_blocks(column.len(), context)?;
    } else {
        let valid = validity
            .execute_mask(column.len(), execution)
            .map_err(vortex_error)?;
        if !column.dtype().is_nullable() && !valid.all_true() {
            return Ok(false);
        }
        if let Some(values) = views {
            let text = matches!(column.dtype(), DType::Utf8(_));
            let mut bytes = 0;
            for (row, view) in values.views().iter().enumerate() {
                check(row, context)?;
                if valid.value(row) {
                    let len = if text {
                        values.utf8_slice_at(row).map_err(vortex_error)?.len()
                    } else {
                        view.len() as usize
                    };
                    bytes = result_batch::add(bytes, len)?;
                    u64::try_from(bytes).map_err(vortex_error)?;
                }
            }
        } else {
            check_blocks(column.len(), context)?;
        }
    }
    #[cfg(all(test, debug_assertions))]
    record(column, column.len());
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::{CHECK_INTERVAL, bounded_bytes, check_blocks};
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;

    #[test]
    fn selected_views_prove_only_representable_totals_and_keep_cancellation() {
        let limit = usize::MAX / u32::MAX as usize;
        assert!(bounded_bytes(0));
        assert!(bounded_bytes(limit));
        assert!(!bounded_bytes(limit + 1));
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let token = CancellationToken::default();
        let error = session
            .with_native_execution_context(&token, |context| {
                token.cancel();
                let result = check_blocks(CHECK_INTERVAL + 1, context);
                assert!(result.is_err());
                result
            })
            .unwrap_err();
        assert!(error.to_string().contains("cancel"), "{error}");
        drop(session);
    }
}
