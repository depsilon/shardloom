//! Validate discarded native dictionary values in the selected code domain.
//! The caller has already admitted every outer coordinate. A failed value
//! proof leaves the ordinary selected array responsible for error positions.

use super::{
    NativeExecutionContext, Result, Rows, bounded_bytes, prove_views, resident_validity,
    vortex_error,
};
use crate::local_primitives::{native_bitpacked, native_numeric_owner::NativeNumericOwner};
use vortex::{
    array::{
        ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute as _,
        arrays::{
            Dict, DictArray, Primitive, PrimitiveArray, Slice, VarBinView, VarBinViewArray,
            dict::DictArraySlotsExt as _, slice::SliceArraySlotsExt as _,
        },
        dtype::DType,
        memory::{HostAllocatorRef, HostMemorySessionExt as _},
        optimizer::ArrayOptimizer as _,
    },
    encodings::fastlanes::BitPacked,
    layout::arrays::shared::Shared,
};

#[path = "native_payload_dictionary_codes.rs"]
mod codes;

#[cfg(all(test, debug_assertions))]
use crate::local_primitives::native_relational_observation::record;

/// Resolve only the integer positions of a sliced dictionary. A generic
/// columnar execution could dereference malformed, masked-out labels before
/// the selected codes have passed the domain check.
pub(in super::super::super) fn expose_codes(
    column: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    expose_dictionary_codes(column, context.native_session(), context.cancellation())
}

/// Key preparation and payload validation must see the same code window.
pub(in crate::local_primitives) fn expose_dictionary_codes(
    column: &ArrayRef,
    kernels: &impl vortex::array::optimizer::AsOptimizerKernels,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
) -> Result<Option<ArrayRef>> {
    if !matches!(column.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        return Ok(None);
    }
    if !column.is::<Slice>()
        && !column
            .as_opt::<Dict>()
            .is_some_and(|dict| dict.codes().is::<Slice>())
    {
        return Ok(None);
    }
    let mut source = column.clone();
    let mut start = 0_usize;
    while let Some(slice) = source.as_opt::<Slice>() {
        cancellation.check()?;
        start = start
            .checked_add(slice.slice_range().start)
            .ok_or_else(|| {
                crate::local_primitives::native_relational_batch::failed(
                    "dictionary slice offset overflow",
                )
            })?;
        source = slice.child().clone();
    }
    let Some(dict) = source.as_opt::<Dict>() else {
        return Ok(None);
    };
    let end = start
        .checked_add(column.len())
        .filter(|&end| end <= dict.codes().len())
        .ok_or_else(|| {
            crate::local_primitives::native_relational_batch::failed(
                "dictionary slice exceeds codes",
            )
        })?;
    let codes = dict
        .codes()
        .slice(start..end)
        .map_err(vortex_error)?
        .optimize_ctx(kernels)
        .map_err(vortex_error)?;
    DictArray::try_new(codes, dict.values().clone())
        .map(|dict| Some(dict.into_array()))
        .map_err(vortex_error)
}

/// A checked sequence describes every label without decoding the label
/// array or inferring anything about which labels are referenced.
fn integer_labels(values: &ArrayRef) -> Result<bool> {
    use vortex::array::arrays::{Chunked, chunked::ChunkedArrayExt as _};
    use vortex::encodings::sequence::{Sequence, SequenceData};

    // Vortex forwards a take on one complete chunk to that child. A
    // multi-child take can build sort and scatter state outside this bound.
    let chunks = values.as_opt::<Chunked>();
    let values = if let Some(chunks) = &chunks {
        if chunks.nchunks() != 1
            || chunks.chunk_offset_values() != [0, values.len()]
            || chunks.chunk(0).len() != values.len()
            || chunks.chunk(0).dtype() != values.dtype()
        {
            return Ok(false);
        }
        chunks.chunk(0)
    } else {
        values
    };
    if let Some(sequence) = values.as_opt::<Sequence>() {
        return Ok(sequence.data().ptype() == values.dtype().as_ptype()
            && SequenceData::validate(
                sequence.data().base(),
                sequence.data().multiplier(),
                values.dtype(),
                values.len(),
            )
            .is_ok());
    }
    Ok(values.is::<Primitive>() && super::complete_leaf(values, values.len())?)
}

/// A required primitive code stream can lend every ordinal in order,
/// including repeats. A partial visit cannot publish a selected key.
pub(in crate::local_primitives) fn visit_required_codes(
    codes: &ArrayRef,
    rows: usize,
    domain: usize,
    context: &NativeExecutionContext<'_>,
    visit: impl FnMut(usize) -> Result<()>,
) -> Result<bool> {
    if super::super::super::resident_codes(codes, rows).is_none() {
        return Ok(false);
    }
    match codes::visit(
        codes,
        &vortex::array::validity::Validity::NonNullable,
        Rows::All(rows),
        domain,
        context,
        visit,
    ) {
        // Speculative validation may encounter an unreferenced bad code.
        // Leave the original selected path in charge of any diagnostic.
        Err(shardloom_core::ShardLoomError::InvalidOperation(_)) => Ok(false),
        result => result,
    }
}

/// A repeated match can use one numeric owner when a small dictionary
/// has no latent operand or code errors. A bad unused code only declines
/// the proof. The ordinary selected path owns the first observable error.
pub(in crate::local_primitives) fn integer_dictionary_scratch(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<usize>> {
    let Some(dict) = array.as_opt::<Dict>() else {
        return Ok(None);
    };
    let values = dict.values();
    let codes = dict.codes();
    if !array.dtype().is_int()
        || !codes.dtype().is_int()
        || codes.len() != array.len()
        || codes.len() > 8 * vortex::encodings::fastlanes::FL_CHUNK_SIZE
        || values.is_empty()
        || values.len() > 8 * vortex::encodings::fastlanes::FL_CHUNK_SIZE
        || values
            .dtype()
            .union_nullability(codes.dtype().nullability())
            != *array.dtype()
        || !integer_labels(values)?
        || !(codes.is::<Primitive>() || codes.is::<BitPacked>())
    {
        return Ok(None);
    }
    let validity = codes.validity().map_err(vortex_error)?;
    match codes::in_bounds(codes, &validity, values.len(), context) {
        Ok(true) => {}
        Ok(false) | Err(shardloom_core::ShardLoomError::InvalidOperation(_)) => return Ok(None),
        Err(error) => return Err(error),
    }
    // Host primitives are already retained. Other approved operands can
    // coexist at their own widths while the dictionary take is assembled.
    let scratch = |array: &ArrayRef| {
        if array.is::<Primitive>() {
            Some(0)
        } else {
            array
                .len()
                .checked_mul(array.dtype().as_ptype().byte_width() + 1)
        }
    };
    Ok(scratch(codes).and_then(|bytes| bytes.checked_add(scratch(values)?)))
}

enum Selection {
    Referenced(codes::References),
    Gathered(NativeNumericOwner),
}

impl Selection {
    fn prove(
        &self,
        domain: &ArrayRef,
        row_count: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        match self {
            Self::Referenced(references) => {
                let count = references.len();
                #[cfg(all(test, debug_assertions))]
                record(|counts| {
                    counts.payload_validation_referenced_codes += count as u64;
                });
                let mut ordinals = references.ordinals();
                prove_views(domain, row_count, count, context, |_| Ok(ordinals.next()))
            }
            Self::Gathered(gathered) => prove_views(domain, row_count, row_count, context, |row| {
                gathered
                    .integer_ordinal(row)?
                    .map(|code| usize::try_from(code).map_err(vortex_error))
                    .transpose()
            }),
        }
    }
}

/// The ordered selection belongs to the caller. Check only its live codes
/// before Vortex can use them as indices, even when the label proof declines
/// or the consumer needs real values. Retain the resolved codes for the take.
pub(in super::super::super) fn checked_selection(
    column: &ArrayRef,
    rows: Rows<'_>,
    allocator: &HostAllocatorRef,
    execution: &mut ExecutionCtx,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let Some(dict) = column.as_opt::<Dict>() else {
        return rows.select(column, context, allocator);
    };
    if !matches!(column.dtype(), DType::Utf8(_) | DType::Binary(_)) {
        return rows.select(column, context, allocator);
    }
    let codes = rows
        .select(dict.codes(), context, allocator)?
        .execute::<PrimitiveArray>(execution)
        .map_err(vortex_error)?;
    let owner = checked_codes(codes, dict.values().len(), execution, context)?;
    DictArray::try_new(
        owner.primitive().clone().into_array(),
        dict.values().clone(),
    )
    .map(IntoArray::into_array)
    .map_err(vortex_error)
}

fn checked_codes(
    codes: PrimitiveArray,
    domain: usize,
    execution: &mut ExecutionCtx,
    context: &NativeExecutionContext<'_>,
) -> Result<NativeNumericOwner> {
    let owner = NativeNumericOwner::new(codes, execution)?;
    if !owner.valid_ordinals(domain, context.cancellation())? {
        return Err(crate::local_primitives::native_relational_batch::failed(
            "dictionary code exceeds its value domain",
        ));
    }
    Ok(owner)
}

pub(in super::super) fn prove(
    column: &ArrayRef,
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let Some(dictionary) = column.as_opt::<Dict>() else {
        return Ok(false);
    };
    let values = dictionary.values();
    let codes = dictionary.codes();
    // Never expand a large value domain merely to check a sparse take.
    // Vortex owns shared dictionary canonicalization and its allocation.
    if !matches!(column.dtype(), DType::Utf8(_) | DType::Binary(_))
        || !bounded_bytes(rows.len())
        || values.len() >= rows.len()
        || values.is_empty()
        || !(values.is::<VarBinView>() || values.is::<Shared>())
        || !codes.dtype().is_int()
        || codes.len() != column.len()
        || !column.is_host()
        || values
            .dtype()
            .union_nullability(codes.dtype().nullability())
            != *column.dtype()
    {
        return Ok(false);
    }
    let validity = codes.validity().map_err(vortex_error)?;
    if !(codes.is::<Primitive>()
        || codes
            .as_opt::<BitPacked>()
            .is_some_and(|bits| native_bitpacked::global_width(&bits).is_some()))
        || !resident_validity(&validity)
    {
        return Ok(false);
    }

    let mut execution = context.native_session().create_execution_ctx();
    let selected = if let Some(references) =
        codes::collect(codes, &validity, rows, values.len(), context)?
    {
        Selection::Referenced(references)
    } else {
        #[cfg(all(test, debug_assertions))]
        record(|counts| {
            counts.payload_validation_gathered_codes += rows.len() as u64;
        });
        let gathered = rows
            .select(codes, context, &context.native_session().host_allocator())?
            .execute::<PrimitiveArray>(&mut execution)
            .map_err(vortex_error)?;
        if gathered.len() != rows.len() || gathered.dtype().as_ptype() != codes.dtype().as_ptype() {
            return Ok(false);
        }
        // Match Dict::execute exactly. A computed all-false mask alone
        // does not authorize skipping a deferred values provider.
        if gathered
            .as_ref()
            .validity()
            .map_err(vortex_error)?
            .definitely_all_null()
        {
            return Ok(column.dtype().is_nullable());
        }
        // Vortex may express the selected mask as a take over the admitted
        // resident mask. Resolve that mask on the same native owner as the
        // codes. The original mask must still be directly readable above.
        let gathered = checked_codes(gathered, values.len(), &mut execution, context)?;
        if !column.dtype().is_nullable() && !gathered.all_valid() {
            return Ok(false);
        }
        Selection::Gathered(gathered)
    };
    context.check_cancelled()?;
    let domain = values
        .clone()
        .execute::<VarBinViewArray>(&mut execution)
        .map_err(vortex_error)?
        .into_array();
    if domain.len() != values.len() || domain.dtype() != values.dtype() {
        return Ok(false);
    }
    let proved = selected.prove(&domain, rows.len(), context)?;
    #[cfg(all(test, debug_assertions))]
    if proved {
        record(|counts| {
            counts.payload_validation_dictionary_rows += rows.len() as u64;
        });
    }
    Ok(proved)
}
