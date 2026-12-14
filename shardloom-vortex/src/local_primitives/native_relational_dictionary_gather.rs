//! Keep selected text dictionaries in independently credited receiving buffers.

use crate::{
    local_primitives::{
        AggregateDistinctValue, NativeNumericOwner,
        native_capacity::ReservedVec,
        native_payload::{Positions, index_leaf, primitive_leaf},
        native_relational_batch::failed,
        result_batch, vortex_error,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::{
    Result,
    native_io_decisions::{
        NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
    },
};
use vortex::array::{
    ArrayRef, IntoArray as _, VortexSessionExecute as _,
    arrays::{Dict, DictArray, PrimitiveArray, VarBinViewArray, dict::DictArraySlotsExt as _},
    dtype::{DType, PType},
    memory::{HostAllocatorRef, HostMemorySessionExt as _},
};

#[cfg(test)]
#[path = "native_relational_dictionary_gather_tests.rs"]
mod tests;

const UNSEEN: usize = usize::MAX;
const METADATA_BYTES: u64 = 2048;

fn record(
    context: &NativeExecutionContext<'_>,
    rows: usize,
    outcome: NativeIoDecisionOutcome,
    reason: NativeIoDecisionReason,
) -> Result<()> {
    context.record_capability_decision(
        NativeIoCapability::RepresentationRetention,
        outcome,
        reason,
        NativeIoObservedWork {
            input_rows: Some(rows as u64),
            output_rows: (outcome == NativeIoDecisionOutcome::Executed).then_some(rows as u64),
            ..NativeIoObservedWork::default()
        },
    )
}

pub(super) fn try_copy<'a>(
    array: &ArrayRef,
    indices: impl Into<Option<&'a ArrayRef>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let indices = indices.into();
    let count = indices.map_or(array.len(), ArrayRef::len);
    if !matches!(dtype, DType::Utf8(_)) || count == 0 {
        return Ok(None);
    }
    let Some(dictionary) = array.as_opt::<Dict>() else {
        return Ok(None);
    };
    let decline = |reason| {
        record(context, count, NativeIoDecisionOutcome::Declined, reason)?;
        Ok(None)
    };
    if array.dtype().as_nonnullable() != dtype.as_nonnullable()
        || (!dtype.is_nullable()
            && (array.dtype().is_nullable() || indices.is_some_and(|i| i.dtype().is_nullable())))
    {
        return decline(NativeIoDecisionReason::RequiredValueEvaluation);
    }
    let indices = match indices {
        Some(array) => {
            let Some(leaf) = index_leaf(array) else {
                return decline(NativeIoDecisionReason::RequiredValueEvaluation);
            };
            Some(leaf)
        }
        None => None,
    };
    let domain = dictionary.values();
    let sparse = crate::local_primitives::dictionary_handoff::sparse_domain(domain.len(), count);
    // Never execute a deferred code array merely to decide whether the new
    // sparse representation is worthwhile.
    if domain.len() >= count
        && (!sparse || count < 2 || primitive_leaf(dictionary.codes()).is_none())
    {
        return decline(NativeIoDecisionReason::RequiredRepresentationCopy);
    }
    let Some(metadata) = context.memory().try_reserve(METADATA_BYTES)? else {
        return decline(NativeIoDecisionReason::InsufficientHeadroom);
    };
    let Some(mut mapping) = Mapping::try_new(domain.len(), count, sparse, context)? else {
        return decline(NativeIoDecisionReason::InsufficientHeadroom);
    };
    let selected = Selection::new(dictionary.codes(), indices, domain.len(), context)?;
    if !mapping.bind(&selected, context)? {
        return decline(NativeIoDecisionReason::RequiredRepresentationCopy);
    }
    let referenced = &mapping.referenced;
    // Select before canonicalization, exactly as the existing row copy does.
    // Executing the whole domain first could validate unused malformed text.
    // First-reference order preserves the selected-value error order.
    let domain_indices = super::take_indices(
        domain.len(),
        referenced.values.len(),
        false,
        context,
        |slot| Ok(Some(referenced.values[slot])),
    )?;
    let mut execution = context.native_session().create_execution_ctx();
    let domain_values = super::select_column(domain, Some(&domain_indices), dtype, &mut execution)?;
    let values = result_batch::VariableValues::try_new(&domain_values, &mut execution)?
        .ok_or_else(|| failed("dictionary gather requires selected native text values"))?;
    let allocator =
        crate::owned_buffers::with_credit(context.native_session().host_allocator(), metadata);
    let output_values = result_batch::build_column_with_float_policy(
        dtype,
        referenced.values.len(),
        &allocator,
        context.float_policy(),
        |slot| {
            if slot.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            values.value(slot)
        },
    )?;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.dictionary_selected_values += output_values.len() as u64;
        counts.dictionary_value_bytes += output_values
            .as_::<vortex::array::arrays::VarBin>()
            .bytes()
            .len() as u64;
        counts.dictionary_mapping_bytes += mapping.capacity_bytes();
    });
    // These are exactly the already observed, independently copied values.
    // Keep their checked native views so a later selection can compose codes
    // without re-expanding a row-sized text domain. No unused source value is
    // canonicalized here; the original source domain was selected above.
    let output_values = output_values
        .execute::<VarBinViewArray>(&mut crate::owned_buffers::construction_context(&allocator))
        .map_err(vortex_error)?
        .into_array();
    let output_codes = selected.copy_codes(dtype, &mapping, &allocator, context)?;
    let output = DictArray::try_new(output_codes, output_values)
        .map_err(vortex_error)?
        .into_array();
    #[cfg(test)]
    crate::local_primitives::native_relational_join_cost::dictionary_copy(
        count,
        referenced.values.len(),
    );
    context.check_cancelled()?;
    record(
        context,
        count,
        NativeIoDecisionOutcome::Executed,
        NativeIoDecisionReason::OwnedRepresentation,
    )?;
    Ok(Some(output))
}

/// The lookup may be sorted, the receiving domain never is. Assign ordinal
/// zero to the first referenced value, even when its physical code is large.
struct Mapping {
    keys: Option<ReservedVec<usize>>,
    slots: ReservedVec<usize>,
    referenced: ReservedVec<usize>,
}

impl Mapping {
    fn try_new(
        domain: usize,
        rows: usize,
        sparse: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let reserve = || ReservedVec::try_with_capacity(context.memory(), domain.min(rows));
        let Some(mut slots) = reserve()? else {
            return Ok(None);
        };
        let Some(referenced) = reserve()? else {
            return Ok(None);
        };
        let keys = if sparse {
            let Some(keys) = reserve()? else {
                return Ok(None);
            };
            Some(keys)
        } else {
            None
        };
        slots.values.resize(domain.min(rows), UNSEEN);
        Ok(Some(Self {
            keys,
            slots,
            referenced,
        }))
    }

    fn address(&self, code: usize) -> Result<usize> {
        match &self.keys {
            None => Ok(code),
            Some(keys) => keys
                .values
                .binary_search(&code)
                .map_err(|_| failed("selected dictionary code is missing from its mapping")),
        }
    }

    fn bind(&mut self, selected: &Selection, context: &NativeExecutionContext<'_>) -> Result<bool> {
        if let Some(keys) = &mut self.keys {
            selected.visit(context, |code| keys.push(code))?;
            let non_null = keys.values.len();
            keys.values.sort_unstable();
            keys.values.dedup();
            context.check_cancelled()?;
            if keys.values.len() == non_null {
                return Ok(false);
            }
        }
        selected.visit(context, |code| {
            let slot = self.address(code)?;
            if self.slots.values[slot] == UNSEEN {
                self.slots.values[slot] = self.referenced.values.len();
                self.referenced.values.push(code);
            }
            Ok(())
        })?;
        Ok(true)
    }

    #[cfg(all(test, debug_assertions))]
    fn capacity_bytes(&self) -> u64 {
        let words = self.slots.values.capacity()
            + self.referenced.values.capacity()
            + self.keys.as_ref().map_or(0, |keys| keys.values.capacity());
        (words * size_of::<usize>()) as u64
    }
}

struct Selection {
    indices: Positions,
    codes: NativeNumericOwner,
    domain: usize,
}

impl Selection {
    fn new(
        source_codes: &ArrayRef,
        indices: Option<&ArrayRef>,
        domain: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let mut execution = context.native_session().create_execution_ctx();
        let indices = Positions::gather(indices, source_codes.len(), context)?;
        let codes = source_codes
            .clone()
            .execute::<PrimitiveArray>(&mut execution)
            .map_err(vortex_error)?;
        if codes.dtype() != source_codes.dtype() || codes.len() != source_codes.len() {
            return Err(failed(
                "dictionary code execution changed dtype or row count",
            ));
        }
        Ok(Self {
            indices,
            codes: NativeNumericOwner::new(codes, &mut execution)?,
            domain,
        })
    }

    fn code(&self, row: usize) -> Result<Option<usize>> {
        let Some(source) = self.indices.rows().at(row) else {
            return Ok(None);
        };
        let code = match self.codes.distinct_value(source)? {
            AggregateDistinctValue::Null => return Ok(None),
            AggregateDistinctValue::UInt64(code) => usize::try_from(code).map_err(vortex_error)?,
            AggregateDistinctValue::Int64(code) => usize::try_from(code).map_err(vortex_error)?,
            _ => return Err(failed("dictionary codes must be integers")),
        };
        if code >= self.domain {
            return Err(failed("dictionary code exceeds its value domain"));
        }
        Ok(Some(code))
    }

    fn visit(
        &self,
        context: &NativeExecutionContext<'_>,
        mut visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        for row in 0..self.indices.rows().len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(code) = self.code(row)? {
                visit(code)?;
            }
        }
        Ok(())
    }

    fn copy_codes(
        &self,
        dtype: &DType,
        mapping: &Mapping,
        allocator: &HostAllocatorRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let code_type = self.codes.primitive().ptype();
        let code_dtype = DType::Primitive(code_type, dtype.nullability());
        macro_rules! copy {
            ($type:ty) => {
                result_batch::build_numeric_column::<$type>(
                    &code_dtype,
                    self.indices.rows().len(),
                    allocator,
                    |row| {
                        if row.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        self.code(row)?
                            .map(|code| mapping.address(code))
                            .transpose()?
                            .map(|slot| mapping.slots.values[slot])
                            .map(<$type>::try_from)
                            .transpose()
                            .map_err(vortex_error)
                    },
                )
            };
        }
        match code_type {
            PType::U8 => copy!(u8),
            PType::U16 => copy!(u16),
            PType::U32 => copy!(u32),
            PType::U64 => copy!(u64),
            PType::I8 => copy!(i8),
            PType::I16 => copy!(i16),
            PType::I32 => copy!(i32),
            PType::I64 => copy!(i64),
            _ => Err(failed("dictionary codes must be integers")),
        }
    }
}
