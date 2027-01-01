//! Native-view validation after the caller proves dtype and coordinates.

use super::super::{
    CHECK_INTERVAL, bounded_view_bytes as bounded_bytes, native_list, resident_leaf,
    resident_validity,
};
use super::{NativeExecutionContext, Result, Rows, check, result_batch, vortex_error};
use crate::local_primitives::{
    native_relational_keys::KeyColumn, native_row_coverage::RowCoverage,
};
use vortex::array::{
    ArrayRef, ExecutionCtx, VortexSessionExecute as _,
    arrays::{
        Bool, Chunked, Dict, Filter, Primitive, Slice, Struct, VarBin, VarBinView,
        bool::BoolArrayExt,
        filter::FilterArraySlotsExt as _,
        struct_::StructArrayExt as _,
        varbin::{VarBinArrayExt as _, VarBinArraySlotsExt as _},
        varbinview::VarBinViewArrayExt as _,
    },
    dtype::DType,
    validity::Validity,
};

#[path = "native_payload_validation_dictionary.rs"]
pub(super) mod dictionary;

/// A host mask can be consulted at one checked ordinal without executing
/// the provider for any other value. Leave contradictory masks to the
/// ordinary validator, which owns the diagnostic.
fn admitted(column: &ArrayRef, validity: &Validity) -> bool {
    resident_validity(validity)
        && (column.dtype().is_nullable() || validity.definitely_no_nulls())
        && !matches!(validity, Validity::Array(mask)
            if mask.len() != column.len() || mask.dtype().is_nullable())
}

fn resident_decimal(
    column: &ArrayRef,
    leaf: &crate::native_provider_memory::decimal::Leaf,
) -> Result<bool> {
    Ok(leaf.buffer_handle().as_host_opt().is_some_and(|bytes| {
        column.len().checked_mul(leaf.values_type().byte_width()) == Some(bytes.len())
    }) && admitted(column, &column.validity().map_err(vortex_error)?))
}

/// Once Vortex has resolved the observed domain, a strictly narrower
/// signed buffer cannot contain an out-of-precision coefficient. At each
/// admitted width transition even the previous signed minimum fits (e.g.
/// `i32::MIN` has ten digits). Equal widths have no such guarantee.
pub(in super::super) fn prove_decimal(
    column: &ArrayRef,
    rows: Rows<'_>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let (Rows::All(len), DType::Decimal(decimal, _), Some(values)) = (
        rows,
        dtype,
        crate::native_provider_memory::decimal::Leaf::bind(column),
    ) else {
        return Ok(false);
    };
    if column.dtype() != dtype
        || column.len() != len
        || values.values_type() >= decimal.canonical_values_type()
        || !resident_decimal(column, &values)?
    {
        return Ok(false);
    }
    check_blocks(len, context)?;
    #[cfg(all(test, debug_assertions))]
    super::super::super::native_relational_observation::record(|counts| {
        counts.decimal_width_proved_rows += len as u64;
    });
    Ok(true)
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

/// Every unpatched integer block with a checked mask represents valid
/// values at all its visible positions. A single frame-of-reference
/// base is the provider's wrapping integer offset. No decoded array or
/// per-row validity bitmap is needed to prove the value domain.
fn frame_storage(column: &ArrayRef) -> Option<ArrayRef> {
    use vortex::encodings::fastlanes::{
        FoR, FoRArrayExt as _, FoRArraySlotsExt as _, FoRReferences,
    };
    let frame = column.as_opt::<FoR>()?;
    if !matches!(frame.references(), FoRReferences::Global(base)
        if !base.is_null() && base.dtype() == &column.dtype().as_nonnullable())
        || frame.encoded().len() != column.len()
        || frame.encoded().dtype() != column.dtype()
    {
        return None;
    }
    Some(frame.encoded().clone())
}

fn packed_leaf(column: &ArrayRef) -> Result<bool> {
    if column.is::<vortex::encodings::fastlanes::FoR>() {
        return match frame_storage(column) {
            Some(storage) => packed_storage(&storage),
            None => Ok(false),
        };
    }
    packed_storage(column)
}

fn packed_storage(storage: &ArrayRef) -> Result<bool> {
    use vortex::encodings::fastlanes::BitPacked;
    let Some(bits) = storage.as_opt::<BitPacked>() else {
        return Ok(false);
    };
    Ok(
        crate::local_primitives::native_bitpacked::resident_blocks(&bits)
            && admitted(storage, &storage.validity().map_err(vortex_error)?),
    )
}

/// Follow only coordinate-preserving views and one checked filter into
/// an infallible integer domain. Price the complete input extent so a
/// small selection cannot hide an arbitrarily large decoder workspace.
pub(in crate::local_primitives) fn carried_key_workspace(
    column: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<usize>> {
    use vortex::array::arrays::{Constant, Extension, extension::ExtensionArrayExt as _};
    use vortex::encodings::fastlanes::FoR;
    if let DType::Decimal(dtype, _) = column.dtype() {
        // A resident coefficient buffer and host mask already have owners.
        // A separate value proof is still needed at the declared precision.
        if !crate::native_payload_schema::admitted_decimal(*dtype) {
            return Ok(None);
        }
        let Some(leaf) = crate::native_provider_memory::decimal::Leaf::bind(column) else {
            return Ok(None);
        };
        return Ok(resident_decimal(column, &leaf)?.then_some(0));
    }
    let mut current = column.clone();
    if let DType::Extension(dtype) = column.dtype() {
        let Some(ext) = column.as_opt::<Extension>() else {
            return Ok(None);
        };
        let storage = ext.storage_array();
        if !crate::native_temporal::accepts_all_storage_values(column.dtype())
            || storage.dtype() != dtype.storage_dtype()
            || storage.len() != column.len()
        {
            return Ok(None);
        }
        current = storage.clone();
    }
    if !current.dtype().is_int() || current.is_empty() {
        return Ok(None);
    }
    let mut filtered = false;
    let mut frame = false;
    let mut extent = current.len();
    let width = current.dtype().as_ptype().byte_width();
    // While assembling a selected view, both the original decoded domain
    // and an intermediate value plus validity may be live.
    let transient = |n: usize| n.checked_mul(2 * (width + 1));
    // Each step consumes a distinct filter or frame. A slice must resolve
    // within one owner and cannot change either the type or the extent.
    for _ in 0..3 {
        let Some((leaf, range)) = resident_leaf(&current) else {
            return Ok(None);
        };
        if range.len() != current.len() || leaf.dtype() != current.dtype() {
            return Ok(None);
        }
        extent = extent.max(leaf.len());
        if let Some(view) = leaf.as_opt::<Filter>() {
            if filtered
                || view.child().dtype() != leaf.dtype()
                || view.filter_mask().len() != view.child().len()
                || view.filter_mask().true_count() != leaf.len()
            {
                return Ok(None);
            }
            filtered = true;
            current = view.child().clone();
        } else if leaf.is::<FoR>() {
            let Some(child) = frame_storage(&leaf) else {
                return Ok(None);
            };
            if frame {
                return Ok(None);
            }
            frame = true;
            current = child;
        } else if leaf.is::<Dict>() {
            // Code validation is bounded and never executes a label. Retain
            // the complete leaf population even for a one-row outer slice.
            let operands = dictionary::integer_dictionary_scratch(&leaf, context)?;
            return Ok(operands.and_then(|extra| transient(extent)?.checked_add(extra)));
        } else if leaf.is::<Constant>() {
            return Ok(admitted(&leaf, &leaf.validity().map_err(vortex_error)?)
                .then(|| transient(extent))
                .flatten());
        } else {
            return Ok(
                (packed_storage(&leaf)? || complete_leaf(&leaf, leaf.len())?)
                    .then(|| transient(extent))
                    .flatten(),
            );
        }
    }
    Ok(None)
}

/// The consumer owns the immutable column and must still prove its
/// selected coordinates. Bounded metadata work also covers a sealed
/// build formed from multiple pages, including sliced page leaves.
pub(in crate::local_primitives) fn covers_packed_integers(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if !array.dtype().is_int() || array.is_empty() {
        return Ok(false);
    }
    covers_segments(array, context, |child| {
        if child.dtype() != array.dtype() || child.is_empty() {
            return Ok(false);
        }
        let Some((leaf, range)) = resident_leaf(child) else {
            return Ok(false);
        };
        if leaf.dtype() != array.dtype() || range.len() != child.len() {
            return Ok(false);
        }
        packed_leaf(&leaf)
    })
}

/// A sealed build may keep the original coefficients for a later gather.
/// This proves access to every segment, never the validity of a match frame.
pub(in crate::local_primitives) fn covers_narrow_decimals(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if !matches!(array.dtype(), DType::Decimal(..)) || array.is_empty() {
        return Ok(false);
    }
    covers_segments(array, context, |child| {
        Ok(child.dtype() == array.dtype()
            && !child.is_empty()
            && super::super::narrow_coefficients(child))
    })
}

fn covers_segments(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    part: impl Fn(&ArrayRef) -> Result<bool>,
) -> Result<bool> {
    use vortex::array::arrays::chunked::ChunkedArrayExt as _;
    let Some(chunks) = array.as_opt::<Chunked>() else {
        return part(array);
    };
    if !(1..=4096).contains(&chunks.nchunks()) {
        return Ok(false);
    }
    let offsets = chunks.chunk_offset_values();
    if offsets.len() != chunks.nchunks() + 1
        || offsets.first() != Some(&0)
        || offsets.last() != Some(&array.len())
    {
        return Ok(false);
    }
    for (child, pair) in chunks.iter_chunks().zip(offsets.windows(2)) {
        context.check_cancelled()?;
        if pair[0].checked_add(child.len()) != Some(pair[1]) || !part(child)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// A range or a mask can only remove positions from an immutable, fully
/// checked domain. Follow native views without executing a provider, taking
/// new values, or detaching ownership. A span crossing chunks, an opaque
/// expression or an unproved value still needs ordinary ordered evaluation.
/// `rows` bounds the caller's output, including a repeated selection.
pub(in crate::local_primitives) fn covers_values(column: &ArrayRef, rows: usize) -> Result<bool> {
    if !matches!(column.dtype(), DType::Primitive(p, _) if p.is_int())
        && !matches!(
            column.dtype(),
            DType::Bool(_) | DType::Utf8(_) | DType::Binary(_)
        )
    {
        return Ok(false);
    }
    if !column.is::<Slice>() && !column.is::<Chunked>() && !column.is::<Filter>() {
        return complete_leaf(column, rows);
    }
    let Some((source, span)) = resident_leaf(column) else {
        return Ok(false);
    };
    if source.dtype() != column.dtype() || span.len() != column.len() {
        return Ok(false);
    }
    let Some(filter) = source.as_opt::<Filter>() else {
        return complete_leaf(&source, rows);
    };
    let child = filter.child();
    if child.dtype() != column.dtype()
        || filter.filter_mask().len() != child.len()
        || filter.filter_mask().true_count() != source.len()
    {
        return Ok(false);
    }
    let Some((leaf, selected)) = resident_leaf(child) else {
        return Ok(false);
    };
    Ok(leaf.dtype() == column.dtype()
        && selected.len() == child.len()
        && complete_leaf(&leaf, rows)?)
}

/// Check only metadata before the ordinary columnar execution boundary.
/// The source retains its own payload and validity for the whole check.
pub(super) fn prove_visible(
    column: &ArrayRef,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if !(covers_values(column, rows)?
        || (column.dtype().is_int()
            && rows
                .checked_mul(column.dtype().as_ptype().byte_width())
                .is_some()
            && covers_packed_integers(column, context)?))
    {
        return Ok(false);
    }
    check_blocks(rows, context)?;
    #[cfg(all(test, debug_assertions))]
    super::super::super::native_relational_observation::record(|counts| {
        counts.payload_validation_resident_rows += rows as u64;
    });
    Ok(true)
}

/// A fully resident record has no fallible payload conversions.
/// Reuse the same leaf and validity proof as nested selection. Requiring an
/// exact physical projection keeps masks, aliases and lazy providers with
/// the caller's ordered traversal whenever the record does not match.
pub(in crate::local_primitives) fn prove_resident_record(
    array: &ArrayRef,
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    context.check_cancelled()?;
    let Some(record) = array.as_opt::<Struct>() else {
        return Ok(false);
    };
    let schema = array.dtype().as_struct_fields();
    let children = record.iter_unmasked_fields();
    if array.dtype().is_nullable()
        || !matches!(record.struct_validity(), Validity::NonNullable)
        || schema.nfields() != fields.len()
        || children.len() != fields.len()
    {
        return Ok(false);
    }
    for (i, ((name, dtype), child)) in fields.iter().zip(children).enumerate() {
        check(i, context)?;
        if schema.names()[i].as_ref() != name.as_str()
            || schema.field_by_index(i).as_ref() != Some(dtype)
            || child.dtype() != dtype
            || child.len() != array.len()
            || !covers_values(child, array.len())?
        {
            return Ok(false);
        }
    }
    check_blocks(array.len(), context)?;
    Ok(true)
}

/// Visit only valid selected values. An optional bitmap remembers a proved
/// source ordinal for this immutable domain only. Keep the first failing
/// value with the ordinary traversal and its selected output coordinates.
fn check_selected(
    column: &ArrayRef,
    validity: &Validity,
    count: usize,
    context: &NativeExecutionContext<'_>,
    mut position: impl FnMut(usize) -> Result<Option<usize>>,
    valid: impl Fn(usize) -> bool,
) -> Result<bool> {
    if matches!(validity, Validity::AllInvalid) {
        check_blocks(count, context)?;
        return Ok(true);
    }
    let mask = match validity {
        Validity::Array(mask) => Some(mask.as_::<Bool>()),
        _ => None,
    };
    let bits = mask.as_ref().map(BoolArrayExt::bit_buffer_view);
    let covered = if column.len() < count {
        RowCoverage::try_for_domain(column.len(), context)?
    } else {
        None
    };
    for row in 0..count {
        check(row, context)?;
        let Some(index) = position(row)? else {
            continue;
        };
        if bits.as_ref().is_some_and(|mask| !mask.value(index))
            || covered.as_ref().is_some_and(|seen| seen.contains(index))
        {
            continue;
        }
        #[cfg(all(test, debug_assertions))]
        if matches!(column.dtype(), DType::Utf8(_)) {
            super::super::super::native_relational_observation::record(|counts| {
                counts.payload_validation_utf8_checks += 1;
            });
        }
        if !valid(index) {
            return Ok(false);
        }
        if let Some(seen) = &covered {
            seen.mark(index);
        }
    }
    Ok(true)
}

/// Adjacent offsets do not carry a complete UTF-8 proof. Borrow the same
/// checked byte domain as a key and bound the length of every selected view.
fn prove_offsets(
    column: &ArrayRef,
    rows: Rows<'_>,
    parent: &Validity,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let Some(values) = column.as_opt::<VarBin>() else {
        return Ok(false);
    };
    let validity = values.varbin_validity();
    if !admitted(column, &validity)
        || !bounded_bytes(rows.len())
        || column.len().checked_add(1) != Some(values.offsets().len())
        || values
            .bytes_handle()
            .as_host_opt()
            .is_none_or(|bytes| u32::try_from(bytes.len()).is_err())
    {
        return Ok(false);
    }
    let Some(domain) = KeyColumn::try_borrow(column, context)? else {
        return Ok(false);
    };
    let parent_bits = match parent {
        Validity::Array(mask) => Some(mask.as_::<Bool>()),
        Validity::AllInvalid => {
            check_blocks(rows.len(), context)?;
            return Ok(true);
        }
        _ => None,
    };
    let bits = parent_bits.as_ref().map(BoolArrayExt::bit_buffer_view);
    check_selected(
        column,
        &validity,
        rows.len(),
        context,
        |row| {
            Ok(rows
                .at(row)
                .filter(|&at| bits.as_ref().is_none_or(|mask| mask.value(at))))
        },
        |at| domain.validate_at(at).is_ok(),
    )
}

/// Inspect at most the immediate physical children. Deeper, deferred or
/// value-dependent inputs stay with the ordered payload traversal. No
/// selected child vector is needed when every reachable leaf is total.
pub(in super::super) fn prove_nested(
    column: &ArrayRef,
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if let Some(record) = column.as_opt::<Struct>() {
        let parent = record.struct_validity();
        if !admitted(column, &parent) {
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
                || !(complete_leaf(child, rows.len())?
                    || prove_offsets(child, rows, &parent, context)?)
            {
                return Ok(false);
            }
        }
        check_blocks(rows.len(), context)?;
    } else if let Some(lists) = native_list::Column::resident(column) {
        if !admitted(column, lists.validity()) {
            return Ok(false);
        }
        let mut execution = context.native_session().create_execution_ctx();
        // A list view can overlap or reorder every interval. The product is
        // only an upper bound for byte arithmetic. Check the selected extents
        // themselves in order, with no assumption of monotonic offsets.
        let Some(bound) = rows.len().checked_mul(lists.elements.len()) else {
            return Ok(false);
        };
        let DType::List(element, _) = column.dtype() else {
            return Ok(false);
        };
        if element.as_ref() != lists.elements.dtype() || !complete_leaf(&lists.elements, bound)? {
            return Ok(false);
        }
        // Resident checks above exclude deferred coordinates and masks.
        // Bind the provider's existing integer buffers once per domain.
        let (_, coordinates) = lists.into_indexed(&mut execution)?;
        for (i, row) in rows.iter().enumerate() {
            check(i, context)?;
            coordinates.at(row.expect("all coordinates are present"))?;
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
    // A checked identity selection is represented by Rows::All, even
    // when the caller originally supplied a vector of match positions.
    let complete = matches!(rows, Rows::All(len) if len == column.len());
    let present = matches!(rows, Rows::Native(_)) && rows.all_present();
    if !(complete || present) {
        return Ok(false);
    }
    if matches!(column.dtype(), DType::Decimal(..)) {
        if !super::super::decimal::selected_coefficients(column, rows, context)? {
            return Ok(false);
        }
        check_blocks(rows.len(), context)?;
        #[cfg(all(test, debug_assertions))]
        super::super::super::native_relational_observation::record(|counts| {
            counts.decimal_width_proved_rows += rows.len() as u64;
        });
        return Ok(true);
    }
    // Positions::payload already checked the exact source extent and all
    // indices. A missing parent still needs the ordinary placeholder rules.
    if complete || column.dtype().is_int() {
        return prove_visible(column, rows.len(), context);
    }
    if matches!(column.dtype(), DType::List(..) | DType::Struct(..)) {
        return prove_nested(column, rows, context);
    }
    if column.is::<VarBin>() {
        let proved = prove_offsets(column, rows, &Validity::NonNullable, context)?;
        #[cfg(all(test, debug_assertions))]
        if proved {
            record_selection(column, rows.len());
        }
        return Ok(proved);
    }
    if column.is::<Dict>() || column.is::<vortex::array::arrays::Slice>() {
        let resolved = dictionary::expose_codes(column, context)?;
        let physical = resolved.as_ref().unwrap_or(column);
        if physical.is::<Dict>() {
            return dictionary::prove(physical, rows, context);
        }
    }
    if column.is::<Filter>() || column.is::<Slice>() || column.is::<Chunked>() {
        return prove_visible(column, rows.len(), context);
    }
    prove_views(column, rows.len(), rows.len(), context, |i| Ok(rows.at(i)))
}

/// Both raw positions and dictionary codes must be in bounds before this
/// call. Null codes do not observe a value. Positions can repeat, but no
/// proof survives its immutable view or moves to a later selection.
fn prove_views(
    column: &ArrayRef,
    count: usize,
    positions: usize,
    context: &NativeExecutionContext<'_>,
    position: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<bool> {
    if !(column.is::<Bool>() || column.is::<VarBinView>()) || !column.is_host() {
        return Ok(false);
    }
    let validity = column.validity().map_err(vortex_error)?;
    if !admitted(column, &validity) {
        return Ok(false);
    }
    let views = column.as_opt::<VarBinView>();
    if views.is_some() && !bounded_bytes(count) {
        return Ok(false);
    }
    if let Some(values) = views
        && matches!(column.dtype(), DType::Utf8(_))
        && !values.has_validated_utf8()
    {
        // An exact dictionary reference set can cover many logical rows.
        // Keep the original row count for view limits and proof accounting.
        if !check_selected(column, &validity, positions, context, position, |at| {
            values.utf8_slice_at(at).is_ok()
        })? {
            return Ok(false);
        }
    } else {
        check_blocks(count, context)?;
    }
    #[cfg(all(test, debug_assertions))]
    record_selection(column, count);
    Ok(true)
}

#[cfg(all(test, debug_assertions))]
fn record_selection(column: &ArrayRef, count: usize) {
    record(column, count);
    super::super::super::native_relational_observation::record(|counts| {
        counts.payload_validation_view_proved_rows += count as u64;
    });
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
    fn nested_decimal_proofs_check_visible_codes_only_and_stop_at_opaque_layers() {
        use super::super::super::{Rows, decimal::selected_coefficients};
        use vortex::array::{
            ArrayRef, IntoArray as _,
            arrays::{DictArray, PrimitiveArray},
            dtype::DecimalDType,
        };
        let layer = |values: ArrayRef| {
            DictArray::try_new(
                PrimitiveArray::from_iter([1_u16, 0, 0]).into_array(),
                values,
            )
            .unwrap()
            .into_array()
        };
        let as_decimal = |array, precision| {
            crate::native_provider_memory::decimal::parts_fixture(
                array,
                DecimalDType::new(precision, 0),
            )
        };
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let token = CancellationToken::default();
        session
            .with_native_execution_context(&token, |context| {
                let nested = layer(layer(PrimitiveArray::from_iter([3_i32, 4]).into_array()));
                let values = as_decimal(nested.clone(), 15);
                let picked = Rows::Indexed(&[Some(2), Some(2), Some(0)]);
                assert!(selected_coefficients(&values, picked, context)?);
                let outer = layer(layer(as_decimal(
                    PrimitiveArray::from_iter([3_i32, 4]).into_array(),
                    15,
                )));
                assert!(selected_coefficients(&outer, picked, context)?);
                assert!(!selected_coefficients(&layer(outer), picked, context)?);
                let wide = layer(layer(as_decimal(
                    PrimitiveArray::from_iter([3_i32, 4]).into_array(),
                    9,
                )));
                assert!(!selected_coefficients(&wide, picked, context)?);
                assert!(!selected_coefficients(
                    &as_decimal(nested.clone(), 9),
                    picked,
                    context
                )?);
                assert!(!selected_coefficients(
                    &as_decimal(layer(nested), 15),
                    picked,
                    context
                )?);
                assert!(!selected_coefficients(
                    &values,
                    Rows::Indexed(&[None]),
                    context
                )?);
                assert!(!selected_coefficients(
                    &values,
                    Rows::Indexed(&[Some(3)]),
                    context
                )?);
                token.cancel();
                selected_coefficients(&values, picked, context).map(drop)
            })
            .unwrap_err();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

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
