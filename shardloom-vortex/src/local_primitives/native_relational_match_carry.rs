//! Prepare only infallible group keys that must survive an intervening
//! join. Reuse the original batch coordinate system, including filters,
//! nulls and constant runs. Never publish a partial set of segments.

use super::{
    Access, ArrayRef, DType, KeyColumn, NativeExecutionContext, Result, SegmentedKeys, Source,
    failed, native_payload, vortex_error,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_local_selection::LocalSelection,
};
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{Chunked, Constant, chunked::ChunkedArrayExt},
};

#[cfg(test)]
#[path = "native_relational_match_carry_tests.rs"]
mod tests;

impl Source {
    /// Reuse the sealed build behind successive checked frames. Keep selected
    /// access so each frame still validates its exact match coordinates, and
    /// only the terminal frame prepares coefficients in aggregate order.
    pub(in crate::local_primitives) fn select_build_group(
        &self,
        column: usize,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        context.check_cancelled()?;
        let Some(array) = self.columns.values.get(column).and_then(|c| c.selected()) else {
            return Ok(false);
        };
        if array.len() != rows || !native_payload::covers_narrow_decimals(array, context)? {
            return Ok(false);
        }
        #[cfg(feature = "native-plan-observation")]
        {
            let layout = crate::native_physical_observation::describe(array, context.memory());
            context.observe_physical(|work| {
                work.carried.merge(layout);
                work.counts.carried_selected = work.counts.carried_selected.saturating_add(1);
            })?;
        }
        Ok(true)
    }

    pub(in crate::local_primitives) fn carry_key(
        &mut self,
        column: usize,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        context.check_cancelled()?;
        if self.validated(column, rows).is_some() {
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| {
                work.counts.carried_reused = work.counts.carried_reused.saturating_add(1);
            })?;
            return Ok(true);
        }
        let Some(owner) = self.columns.values.get_mut(column) else {
            return Ok(false);
        };
        let Access::Selected { array, .. } = &owner.access else {
            return Ok(owner.text_rows == rows && rows > 0 && self.prove_text(column, context)?);
        };
        if array.len() != rows || rows == 0 {
            return Ok(false);
        }
        #[cfg(feature = "native-plan-observation")]
        let shape = crate::native_physical_observation::describe(array, context.memory());
        let Some(segments) = prepare(array, context)? else {
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| work.carried(shape, false))?;
            return Ok(false);
        };
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| work.carried(shape, true))?;
        context.check_cancelled()?;
        owner.access = Access::Borrowed(segments);
        owner.validated_rows = Some(rows);
        Ok(true)
    }
}

const MAX_CARRIED_ROWS: usize = 8 * vortex::encodings::fastlanes::FL_CHUNK_SIZE;

fn prepare(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    if array.is::<vortex::array::arrays::Dict>()
        && matches!(
            array.dtype(),
            DType::Decimal(..) | DType::Utf8(_) | DType::Binary(_)
        )
    {
        return carry_selection(array, context);
    }
    // A small visible symbol or token domain can be its own selection.
    // Prepare these labels once while carrying the group key, before a
    // later match repeats its positions. Never visit an enclosing slice's
    // omitted values or install a proof for an invalid visible label.
    if matches!(array.dtype(), DType::Utf8(_))
        && array.len() <= MAX_CARRIED_ROWS
        && let Some((values, span)) = native_payload::resident_leaf(array)
        && values.dtype() == array.dtype()
        && span.len() == array.len()
        && span.end <= values.len()
    {
        return carry_text(&values, span, context);
    }
    let width = match array.dtype() {
        DType::Primitive(ptype, _) if ptype.is_int() => Some(ptype.byte_width()),
        // Retain the original buffer. Only a complete resident leaf is legal.
        DType::Decimal(..) => None,
        DType::Extension(_) => {
            let Some(width) = crate::native_temporal::temporal_dtype(array.dtype())
                .and_then(|dtype| crate::native_temporal::unrestricted_storage(&dtype))
            else {
                return Ok(None);
            };
            Some(width.byte_width())
        }
        _ => return Ok(None),
    };
    let chunks = array.as_opt::<Chunked>();
    let count = chunks.as_ref().map_or(1, ChunkedArrayExt::nchunks);
    if !(1..=4096).contains(&count) {
        return Ok(None);
    }
    let part = |i| chunks.as_ref().map_or(array, |c| c.chunk(i));
    let offsets = chunks.as_ref().map(ChunkedArrayExt::chunk_offset_values);
    if offsets.is_some_and(|starts| starts.len() != count + 1 || starts.first() != Some(&0)) {
        return Ok(None);
    }
    // Prove the entire immutable domain before executing a single segment.
    // Price the retained values, metadata and largest transient child.
    let mut rows = 0_usize;
    let mut kept = 0_usize;
    let mut largest = 0_usize;
    for i in 0..count {
        context.check_cancelled()?;
        let child = part(i);
        if child.dtype() != array.dtype() || child.len() > array.len() - rows {
            return Ok(None);
        }
        rows += child.len();
        if offsets.is_some_and(|starts| starts[i + 1] != rows) {
            return Ok(None);
        }
        if child.is_empty() {
            continue;
        }
        let Some(workspace) = native_payload::carried_key_workspace(child, context)? else {
            let Some(width) = width else {
                return Ok(None);
            };
            if !(child.is::<Chunked>()
                || child.is::<vortex::array::arrays::Slice>()
                || child.is::<vortex::array::arrays::Filter>()
                || child.is::<vortex::array::arrays::Extension>())
            {
                return Ok(None);
            }
            return prepare_intervals(array, width, context);
        };
        if width.is_none() {
            continue;
        }
        if child.is::<Constant>() {
            kept += 1;
        } else {
            kept += child.len();
            largest = largest.max(workspace);
        }
    }
    if rows != array.len() {
        return Ok(None);
    }
    let Some(segments) = admit(kept, largest, width.unwrap_or(0), count, context)? else {
        return Ok(None);
    };
    bind_children(array.dtype(), (0..count).map(part), segments, context)
}

/// Map a window of selected label ranks back to the symbol array. A
/// slice above the filter counts selected rows, a slice below it counts
/// source rows. Keep the temporary coordinates funded through preparation.
fn carry_text(
    values: &ArrayRef,
    span: std::ops::Range<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    use crate::native_provider_memory::selected_text::Prepared;
    use vortex::{
        array::arrays::{Filter, filter::FilterArraySlotsExt as _},
        mask::AllOr,
    };

    let (labels, positions) = if let Some(filter) = values.as_opt::<Filter>() {
        let child = filter.child();
        let mask = filter.filter_mask();
        let Some((labels, base)) = native_payload::resident_leaf(child) else {
            return Ok(None);
        };
        if child.len() > MAX_CARRIED_ROWS
            || mask.len() != child.len()
            || mask.true_count() != values.len()
            || base.len() != child.len()
            || base.end > labels.len()
            || labels.dtype() != values.dtype()
            || !Prepared::supports(&labels)
        {
            return Ok(None);
        }
        let positions = match mask.bit_buffer() {
            AllOr::None => return Ok(None),
            AllOr::All => {
                LocalSelection::run(labels.len(), base.start + span.start..base.start + span.end)
            }
            AllOr::Some(bits) => {
                let Some(mut positions) =
                    LocalSelection::try_gather(labels.len(), span.len(), context)?
                else {
                    return Ok(None);
                };
                for (i, row) in bits
                    .set_indices()
                    .skip(span.start)
                    .take(span.len())
                    .enumerate()
                {
                    if i.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    positions.push(base.start + row)?;
                }
                if positions.len() != span.len() {
                    return Ok(None);
                }
                positions
            }
        };
        (labels, positions)
    } else if Prepared::supports(values) {
        (values.clone(), LocalSelection::run(values.len(), span))
    } else {
        return Ok(None);
    };
    let Some(mut segments) = admit(0, 0, 0, 1, context)? else {
        return Ok(None);
    };
    let Some(key) = selected_text(&labels, &positions, context)? else {
        return Ok(None);
    };
    segments.push(0, key)?;
    Ok(Some(segments))
}

/// A take can select values from an already resident, larger dictionary.
/// Preserve the outer selection. A successful check of those positions
/// proves only the visible key, never the original unselected labels.
fn carry_selection(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    use crate::native_provider_memory::selected_text::Prepared;
    use vortex::array::arrays::{Dict, dict::DictArraySlotsExt as _};

    let Some(dict) = array.as_opt::<Dict>() else {
        return Ok(None);
    };
    let Some((values, span)) = native_payload::resident_leaf(dict.values()) else {
        return Ok(None);
    };
    if dict.values().dtype() != array.dtype()
        || values.dtype() != array.dtype()
        || span.len() != dict.values().len()
        || span.end > values.len()
        || values.is_empty()
        || array.len() > MAX_CARRIED_ROWS
    {
        return Ok(None);
    }
    if values.is::<vortex::encodings::decimal_byte_parts::DecimalByteParts>() {
        if span != (0..values.len()) {
            return Ok(None);
        }
        return carry_parts(&values, dict.codes(), array.len(), context);
    }
    let cost = LocalSelection::initial_bytes(values.len(), array.len())?;
    let Some(mut segments) = admit(
        0,
        usize::try_from(cost).map_err(vortex_error)?,
        0,
        1,
        context,
    )?
    else {
        return Ok(None);
    };
    let Some(mut positions) = LocalSelection::try_gather(values.len(), array.len(), context)?
    else {
        return Ok(None);
    };
    if !native_payload::visit_required_codes(
        dict.codes(),
        array.len(),
        span.len(),
        context,
        |index| positions.push(span.start + index),
    )? {
        return Ok(None);
    }
    if Prepared::supports(&values) {
        let Some(key) = selected_text(&values, &positions, context)? else {
            return Ok(None);
        };
        segments.push(0, key)?;
    } else {
        let key = if matches!(values.dtype(), DType::Decimal(..)) {
            if native_payload::carried_key_workspace(&values, context)? != Some(0) {
                return Ok(None);
            }
            KeyColumn::values_with_float_policy(
                &values,
                &mut context.native_session().create_execution_ctx(),
                context.memory(),
                context.cancellation(),
                context.float_policy(),
            )?
        } else if let Some(key) = KeyColumn::try_borrow(&values, context)? {
            key
        } else {
            return Ok(None);
        };
        for (i, at) in positions.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if key.validate_at(at).is_err() {
                return Ok(None);
            }
        }
        segments.push_selected(0, key, Some(positions))?;
    }
    Ok(Some(segments))
}

/// A complete label domain can forward the original checked codes to
/// Vortex without retaining a second gather of those same positions.
fn carry_parts(
    values: &ArrayRef,
    codes: &ArrayRef,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    if !native_payload::visit_required_codes(codes, rows, values.len(), context, |_| Ok(()))? {
        return Ok(None);
    }
    let Some(mut segments) = admit(0, 0, 0, 1, context)? else {
        return Ok(None);
    };
    let Some(taken) = native_payload::selected_decimal_parts(values, codes, context)? else {
        return Ok(None);
    };
    let key = KeyColumn::values_with_float_policy(
        &taken,
        &mut context.native_session().create_execution_ctx(),
        context.memory(),
        context.cancellation(),
        context.float_policy(),
    )?;
    if key.len() != rows || !super::complete_values(&key, context)? {
        return Ok(None);
    }
    segments.push(0, key)?;
    Ok(Some(segments))
}

/// Token and symbol dictionaries do not provide stable byte slices. Reuse
/// the selected string decoder to prepare just the visible keys, once.
/// No failed speculative proof can raise a later match's value error early.
fn selected_text(
    values: &ArrayRef,
    positions: &LocalSelection,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<KeyColumn>> {
    use crate::{
        local_primitives::result_batch, native_provider_memory::selected_text::Prepared,
        owned_buffers::allocation_capacity,
    };
    use vortex::buffer::Alignment;

    let mut execution = context.native_session().create_execution_ctx();
    let Some(prepared) = Prepared::bind(values, &mut execution, context, 1)? else {
        return Ok(None);
    };
    let mut total = 0usize;
    for (i, at) in positions.iter().enumerate() {
        if i.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let Some(next) = prepared.length(at).ok().and_then(|n| total.checked_add(n)) else {
            return Ok(None);
        };
        total = next;
    }
    // The gather bound above limits the offsets. The non-null decoder and
    // offsets retain both allocations through the last borrowed key.
    let offsets =
        allocation_capacity((positions.len() + 1) * 8, Alignment::new(8)).map_err(vortex_error)?;
    let Ok(payload) = allocation_capacity(total, Alignment::none()) else {
        return Ok(None);
    };
    if !has_headroom(context.memory(), offsets.saturating_add(payload)) {
        return Ok(None);
    }
    let at = |i: usize| {
        if i.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        positions
            .get(i)
            .ok_or_else(|| failed("missing carried text position"))
    };
    let mut invalid = false;
    let output = result_batch::build_selected_utf8(
        values.dtype(),
        positions.len(),
        &mut execution,
        |i| prepared.length(at(i)?).map(Some).map_err(vortex_error),
        |i, target| {
            prepared.write(at(i)?, target).map_err(|error| {
                invalid = true;
                vortex_error(error)
            })
        },
    );
    match output {
        Err(shardloom_core::ShardLoomError::MemoryReservationDenied(_)) => Ok(None),
        Err(_) if invalid => Ok(None),
        Err(error) => Err(error),
        Ok(array) => KeyColumn::try_borrow(&array, context),
    }
}

fn bind_children<'a>(
    dtype: &DType,
    children: impl Iterator<Item = &'a ArrayRef>,
    mut segments: SegmentedKeys,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0_usize;
    for child in children {
        context.check_cancelled()?;
        if child.is_empty() {
            continue;
        }
        let constant = child.is::<Constant>();
        let scalar;
        let visible = if constant {
            scalar = child.slice(0..1).map_err(vortex_error)?;
            &scalar
        } else {
            child
        };
        let key = KeyColumn::values_with_float_policy(
            visible,
            &mut execution,
            context.memory(),
            context.cancellation(),
            context.float_policy(),
        )?;
        if visible.dtype() != dtype {
            return Err(failed("carried group key changed its type"));
        }
        if !append(
            &mut segments,
            &mut start,
            child.len(),
            key,
            constant,
            context,
        )? {
            return Ok(None);
        }
    }
    Ok(Some(segments))
}

fn admit(
    kept: usize,
    largest: usize,
    width: usize,
    count: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let required = kept
        .saturating_mul(width + 1)
        .saturating_add(largest)
        .saturating_add(count.saturating_mul(std::mem::size_of::<KeyColumn>() + 256));
    if !has_headroom(context.memory(), bytes::<u8>(required)?) {
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            work.counts.carried_credit = work.counts.carried_credit.saturating_add(1);
        })?;
        return Ok(None);
    }
    SegmentedKeys::try_with_capacity(context.memory(), count)
}

/// Both bindings retain the same checked coordinates in the sealed source.
fn append(
    segments: &mut SegmentedKeys,
    start: &mut usize,
    rows: usize,
    key: KeyColumn,
    constant: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if key.len() != if constant { 1 } else { rows } {
        return Err(failed("carried group key changed cardinality"));
    }
    if matches!(key, KeyColumn::Decimal(_)) {
        if !super::complete_values(&key, context)? {
            return Ok(false);
        }
    } else if !key.validated_storage() {
        return Err(failed("carried group key changed storage or cardinality"));
    }
    if constant {
        segments.push_constant(*start, rows, key)?;
    } else {
        segments.push(*start, key)?;
    }
    *start = start
        .checked_add(rows)
        .ok_or_else(|| failed("carried key coordinate overflow"))?;
    Ok(true)
}

// A non-contiguous view must not pay for a dense copy of the whole build.
// Price visible retained keys, descriptor credit and the largest simultaneous
// decoder. In particular a tiny visible range can pin a complete packed page.
fn prepare_intervals(
    array: &ArrayRef,
    width: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let Some(parts) = native_payload::resident_segments(array, context)? else {
        return Ok(None);
    };
    let mut kept = 0usize;
    let mut largest = 0usize;
    for span in &parts.values {
        context.check_cancelled()?;
        let Some(workspace) = native_payload::carried_key_workspace(span.owner(), context)? else {
            return Ok(None);
        };
        if span.owner().is::<Constant>() {
            kept = kept.saturating_add(1);
        } else if !span.borrowable() {
            kept = kept.saturating_add(span.rows());
            largest = largest.max(workspace);
        }
    }
    let count = parts.values.len();
    let Some(mut segments) = admit(kept, largest, width, count, context)? else {
        return Ok(None);
    };
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0usize;
    for span in &parts.values {
        context.check_cancelled()?;
        let visible = span.values(array.dtype())?;
        let key = if span.borrowable() {
            KeyColumn::try_borrow(&visible, context)?
                .ok_or_else(|| failed("proved primitive key lost its owner"))?
        } else {
            KeyColumn::values_with_float_policy(
                &visible,
                &mut execution,
                context.memory(),
                context.cancellation(),
                context.float_policy(),
            )?
        };
        let constant = span.owner().is::<Constant>();
        if visible.dtype() != array.dtype() {
            return Err(failed("carried group key changed its type"));
        }
        if !append(
            &mut segments,
            &mut start,
            span.rows(),
            key,
            constant,
            context,
        )? {
            return Ok(None);
        }
    }
    if start != array.len() {
        return Err(failed("carried key domain changed after admission"));
    }
    Ok(Some(segments))
}
