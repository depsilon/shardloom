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
        ArrayRef, IntoArray as _, VortexSessionExecute as _,
        arrays::{
            Dict, Primitive, PrimitiveArray, VarBinView, VarBinViewArray,
            dict::DictArraySlotsExt as _,
        },
        dtype::DType,
        memory::HostMemorySessionExt as _,
    },
    encodings::fastlanes::BitPacked,
    layout::arrays::shared::Shared,
};

pub(super) fn prove(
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
    let plain = codes.is::<Primitive>();
    if !(plain
        || codes
            .as_opt::<BitPacked>()
            .is_some_and(|bits| native_bitpacked::global_width(&bits).is_some()))
        || !resident_validity(&codes.validity().map_err(vortex_error)?)
    {
        return Ok(false);
    }

    // Taking codes first keeps unmatched positions out of the proof. The
    // same bounds check used by native dictionary keys covers signed and
    // unsigned codes and ignores the data bits of nulls.
    let mut execution = context.native_session().create_execution_ctx();
    let selected = rows
        .select(codes, context, &context.native_session().host_allocator())?
        .execute::<PrimitiveArray>(&mut execution)
        .map_err(vortex_error)?;
    if selected.len() != rows.len() || selected.dtype().as_ptype() != codes.dtype().as_ptype() {
        return Ok(false);
    }
    // Match Dict::execute exactly. A computed all-false mask alone
    // does not authorize skipping a deferred values provider.
    if selected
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
    let selected = NativeNumericOwner::new(selected, &mut execution)?;
    if !selected.valid_ordinals(values.len(), context.cancellation())? {
        // A physical take assumes valid ordinals. Never pass a known
        // out-of-domain code to the provider to recover a diagnostic.
        return Err(crate::local_primitives::native_relational_batch::failed(
            "dictionary code exceeds its value domain",
        ));
    }
    if !column.dtype().is_nullable() && !selected.all_valid() {
        return Ok(false);
    }
    context.check_cancelled()?;
    let domain = values
        .clone()
        .execute::<VarBinViewArray>(&mut execution)
        .map_err(vortex_error)?
        .into_array();
    if domain.len() != values.len() || domain.dtype() != values.dtype() {
        return Ok(false);
    }
    let proved = prove_views(&domain, rows.len(), context, |row| {
        selected
            .integer_ordinal(row)?
            .map(|code| usize::try_from(code).map_err(vortex_error))
            .transpose()
    })?;
    #[cfg(all(test, debug_assertions))]
    if proved {
        super::super::super::super::native_relational_observation::record(|counts| {
            counts.payload_validation_dictionary_rows += rows.len() as u64;
        });
    }
    Ok(proved)
}
