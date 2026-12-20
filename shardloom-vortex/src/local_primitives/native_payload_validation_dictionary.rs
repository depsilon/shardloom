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

#[path = "native_payload_dictionary_codes.rs"]
mod codes;

#[cfg(all(test, debug_assertions))]
use crate::local_primitives::native_relational_observation::record;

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
        let gathered = NativeNumericOwner::new(gathered, &mut execution)?;
        if !gathered.valid_ordinals(values.len(), context.cancellation())? {
            // A physical take assumes valid ordinals. Never pass a known
            // out-of-domain code to the provider to recover a diagnostic.
            return Err(crate::local_primitives::native_relational_batch::failed(
                "dictionary code exceeds its value domain",
            ));
        }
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
