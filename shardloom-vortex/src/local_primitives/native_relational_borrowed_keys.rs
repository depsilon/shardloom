//! Borrow already resident flat values without executing or validating an
//! unselected domain. Join validation still observes each selected value at
//! its original stage. Unknown encodings retain the ordinary native producer.

#[cfg(test)]
#[path = "native_relational_borrowed_keys_tests.rs"]
mod tests;

use super::{
    KeyColumn, NativeNumericOwner, VariableColumn, VariableDomain, VariableHashing, failed,
    vortex_error,
};
use crate::{
    local_primitives::{native_payload::resident_validity, result_batch::Value},
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::borrow::Cow;
use std::ops::Range;
use vortex::array::{
    ArrayRef, VortexSessionExecute as _,
    arrays::{
        Bool, Chunked, Dict, Primitive, Slice, VarBin, VarBinView,
        chunked::ChunkedArrayExt as _,
        dict::DictArraySlotsExt as _,
        slice::{SliceArraySlotsExt as _, SliceReduce},
        varbin::{VarBinArrayExt as _, VarBinArraySlotsExt as _},
        varbinview::VarBinViewArrayExt as _,
    },
    dtype::{DType, PType},
};

/// Native memory scans retain metadata with single-chunk wrappers and bounded
/// slices. Resolve those coordinates without invoking an unknown provider.
fn resident_leaf(array: &ArrayRef) -> Option<(ArrayRef, Range<usize>)> {
    let mut leaf = array.clone();
    let mut range = 0..array.len();
    for _ in 0..16 {
        if range.end > leaf.len() {
            return None;
        }
        if let Some(slice) = leaf.as_opt::<Slice>() {
            range = range.start.checked_add(slice.slice_range().start)?
                ..range.end.checked_add(slice.slice_range().start)?;
            leaf = slice.child().clone();
        } else if let Some(chunks) = leaf.as_opt::<Chunked>() {
            if chunks.nchunks() == 0 || chunks.nchunks() > 4096 {
                return None;
            }
            if range.is_empty() {
                leaf = chunks.chunk(0).clone();
                range = 0..0;
            } else {
                let mut offset = 0usize;
                let mut target = None;
                for idx in 0..chunks.nchunks() {
                    let c = chunks.chunk(idx);
                    let next = offset.checked_add(c.len())?;
                    if range.start < next {
                        if range.end <= next {
                            target =
                                Some((c.clone(), (range.start - offset)..(range.end - offset)));
                        }
                        break;
                    }
                    offset = next;
                }
                let (child, sub) = target?;
                leaf = child;
                range = sub;
            }
        } else {
            return Some((leaf, range));
        }
    }
    None
}

impl KeyColumn {
    /// Equal positions in one immutable dictionary always name equal values.
    /// The caller still needs its own exact equality on every new position:
    /// different positions (including null codes and null values) can alias.
    pub(super) fn try_identity(
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        context.check_cancelled()?;
        if !(array.dtype().is_int()
            || matches!(
                array.dtype(),
                DType::Null | DType::Bool(_) | DType::Utf8(_) | DType::Binary(_)
            ))
        {
            return Ok(None);
        }
        if let Some((leaf, range)) = resident_leaf(array)
            && let Some(dictionary) = leaf.as_opt::<Dict>()
        {
            if !dictionary.codes().dtype().is_int() {
                return Ok(None);
            }
            let codes = dictionary.codes().slice(range).map_err(vortex_error)?;
            return compact_identity(&codes, context);
        }
        compact_identity(array, context)
    }

    /// Repeated match frames can share a compact code buffer, never
    /// the identity of a code across two different value domains.
    pub(in crate::local_primitives) fn try_repeated_dictionary(
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        use vortex::{
            array::{arrays::VarBinViewArray, memory::HostMemorySessionExt as _},
            encodings::fastlanes::BitPacked,
            layout::arrays::shared::{Shared, SharedArrayExt as _, SharedArraySlotsExt as _},
        };
        context.check_cancelled()?;
        let Some((leaf, _)) = resident_leaf(array) else {
            return Ok(None);
        };
        let Some(dict) = leaf.as_opt::<Dict>() else {
            return Ok(None);
        };
        let codes = dict.codes();
        let labels = dict.values();
        let Some(bits) = codes.as_opt::<BitPacked>() else {
            return Ok(None);
        };
        // A compact identity is exact only for an unsigned domain that
        // includes every representable code. No ordinal validation or
        // provider error may disappear at the selection boundary.
        let Some(width @ 1..=8) = super::super::native_bitpacked::global_width(&bits) else {
            return Ok(None);
        };
        if !codes.dtype().is_unsigned_int()
            || leaf.dtype() != array.dtype()
            || codes.len() != leaf.len()
            || labels.len() > 256
            || labels.len() < (1_usize << width)
            || labels
                .dtype()
                .union_nullability(codes.dtype().nullability())
                != *array.dtype()
            || !resident_validity(&codes.validity().map_err(vortex_error)?)
        {
            return Ok(None);
        }
        let shared = labels.as_opt::<Shared>();
        let current = if let Some(source) = &shared {
            let ready = source.current_array_ref();
            // An unexecuted source or cached error also exposes the source
            // pointer. Leave both to the original selection.
            if ArrayRef::ptr_eq(ready, source.source()) {
                return Ok(None);
            }
            ready
        } else {
            labels
        };
        let Some(views) = current.as_opt::<VarBinView>() else {
            return Ok(None);
        };
        if !current.is_host()
            || current.len() != labels.len()
            || current.dtype() != labels.dtype()
            || !resident_validity(&views.varbinview_validity())
            || views.data_buffers().len() > 256
            || views.views().iter().any(|v| v.len() > 256)
        {
            return Ok(None);
        }
        // Validate the exact resident handles. A failed optional proof
        // leaves the selected provider responsible for diagnostics.
        let Ok(checked) = VarBinViewArray::try_new_handle_in(
            views.views_handle().clone(),
            views.data_buffers().iter().cloned(),
            current.dtype().clone(),
            views.varbinview_validity(),
            &context.native_session().host_allocator(),
        ) else {
            return Ok(None);
        };
        let binary = matches!(array.dtype(), DType::Binary(_));
        if !binary && !checked.has_validated_utf8() {
            return Ok(None);
        }
        let Some(Self::Numeric(codes)) = Self::try_identity(array, context)? else {
            return Ok(None);
        };
        if codes.len() != array.len() || codes.ptype() != PType::U8 {
            return Ok(None);
        }
        let valid = checked
            .varbinview_validity()
            .execute_mask(
                checked.len(),
                &mut context.native_session().create_execution_ctx(),
            )
            .map_err(vortex_error)?;
        Ok(Some(Self::Variable(VariableColumn {
            values: VariableDomain::Views(checked),
            valid,
            codes: Some(codes),
            hashes: VariableHashing::OnDemand,
            rows: array.len(),
            binary,
        })))
    }

    /// This admission performs no value scan, dictionary-code scan, decode or
    /// deferred provider evaluation. A NULL parent cannot be silently ignored:
    /// callers pass the logical field, including its mask, to this method.
    pub(in crate::local_primitives) fn try_borrow(
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        context.check_cancelled()?;
        let Some((leaf, range)) = resident_leaf(array) else {
            return Ok(None);
        };
        if !leaf.is_host() {
            return Ok(None);
        }
        let mut execution = context.native_session().create_execution_ctx();
        let column = match array.dtype() {
            DType::Null => Self::Null(array.len()),
            DType::Primitive(..) => {
                let Some(values) = leaf.as_opt::<Primitive>() else {
                    return Ok(None);
                };
                if values.ptype() == PType::F16
                    || !resident_validity(&values.validity().map_err(vortex_error)?)
                {
                    return Ok(None);
                }
                let selected = <Primitive as SliceReduce>::slice(values, range)
                    .map_err(vortex_error)?
                    .ok_or_else(|| failed("resident primitive slice declined"))?;
                Self::Numeric(NativeNumericOwner::new_with_float_policy(
                    selected
                        .as_opt::<Primitive>()
                        .ok_or_else(|| failed("resident primitive slice changed encoding"))?
                        .into_owned(),
                    &mut execution,
                    context.float_policy(),
                )?)
            }
            DType::Bool(_) => {
                let Some(values) = leaf.as_opt::<Bool>() else {
                    return Ok(None);
                };
                let validity = values.validity().map_err(vortex_error)?;
                if !resident_validity(&validity) {
                    return Ok(None);
                }
                let selected = <Bool as SliceReduce>::slice(values, range)
                    .map_err(vortex_error)?
                    .ok_or_else(|| failed("resident boolean slice declined"))?;
                let values = selected
                    .as_opt::<Bool>()
                    .ok_or_else(|| failed("resident boolean slice changed encoding"))?;
                let valid = values
                    .validity()
                    .map_err(vortex_error)?
                    .execute_mask(values.len(), &mut execution)
                    .map_err(vortex_error)?;
                Self::Boolean {
                    values: values.into_owned(),
                    valid,
                }
            }
            DType::Utf8(_) | DType::Binary(_) => {
                let dictionary = leaf.as_opt::<Dict>();
                let (domain, domain_range) = match &dictionary {
                    Some(dict) => match resident_leaf(dict.values()) {
                        Some(values) => values,
                        None => return Ok(None),
                    },
                    None => (leaf.clone(), range.clone()),
                };
                let binary = matches!(array.dtype(), DType::Binary(_));
                let Some((values, valid)) =
                    variable_domain(&domain, domain_range, binary, context)?
                else {
                    return Ok(None);
                };
                let codes = if let Some(dictionary) = dictionary {
                    let source = dictionary.codes().slice(range).map_err(vortex_error)?;
                    let Some(Self::Numeric(codes)) = Self::try_borrow(&source, context)? else {
                        return Ok(None);
                    };
                    if !codes.is_integer() {
                        return Ok(None);
                    }
                    Some(codes)
                } else {
                    None
                };
                Self::Variable(VariableColumn {
                    values,
                    valid,
                    codes,
                    hashes: VariableHashing::OnDemand,
                    rows: array.len(),
                    binary,
                })
            }
            _ => return Ok(None),
        };
        Ok(Some(column))
    }

    /// Only observed, first-occurrence group payloads are copied. Variable
    /// values borrow their original domain during the existing output builder.
    pub(in crate::local_primitives) fn borrowed_value(&self, row: usize) -> Result<Value<'_>> {
        if let Self::Numeric(values) = self {
            // Key identity normalizes positive signed integers to unsigned.
            // Retained group payloads must keep their original declared type.
            return Ok(match values.distinct_value(row)? {
                crate::local_primitives::AggregateDistinctValue::Null => Value::Null,
                crate::local_primitives::AggregateDistinctValue::Int64(value) => Value::Int(value),
                crate::local_primitives::AggregateDistinctValue::UInt64(value) => {
                    Value::UInt(value)
                }
                crate::local_primitives::AggregateDistinctValue::Float64Bits(bits) => {
                    Value::Float(f64::from_bits(bits))
                }
                _ => return Err(failed("borrowed numeric group changed value domain")),
            });
        }
        if let Self::Variable(values) = self {
            return match values.index(row)? {
                None => Ok(Value::Null),
                Some(index) if values.binary => Ok(Value::Binary(Cow::Borrowed(
                    values.values.borrowed_bytes(index)?,
                ))),
                Some(index) => Ok(Value::Text(Cow::Borrowed(values.values.utf8_at(index)?))),
            };
        }
        Ok(match self.raw_cell(row)? {
            super::Cell::Null => Value::Null,
            super::Cell::NegativeInteger(value) => Value::Int(value),
            super::Cell::NonnegativeInteger(value) => Value::UInt(value),
            super::Cell::Float(bits) => Value::Float(f64::from_bits(bits)),
            super::Cell::Boolean(value) => Value::Bool(value),
            _ => return Err(failed("borrowed group value has an unadmitted domain")),
        })
    }
}

fn variable_domain(
    domain: &ArrayRef,
    range: Range<usize>,
    binary: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<(VariableDomain, vortex::mask::Mask)>> {
    if !domain.is_host() {
        return Ok(None);
    }
    let mut execution = context.native_session().create_execution_ctx();
    if let Some(values) = domain.as_opt::<VarBinView>() {
        if (!binary && !values.has_validated_utf8())
            || !resident_validity(&values.varbinview_validity())
        {
            return Ok(None);
        }
        let selected = <VarBinView as SliceReduce>::slice(values, range)
            .map_err(vortex_error)?
            .ok_or_else(|| failed("resident variable slice declined"))?;
        let values = selected
            .as_opt::<VarBinView>()
            .ok_or_else(|| failed("resident variable slice changed encoding"))?;
        let valid = values
            .varbinview_validity()
            .execute_mask(values.len(), &mut execution)
            .map_err(vortex_error)?;
        return Ok(Some((VariableDomain::Views(values.into_owned()), valid)));
    }
    let Some(values) = domain.as_opt::<VarBin>() else {
        return Ok(None);
    };
    let validity = values.varbin_validity();
    if !resident_validity(&validity)
        || !values.bytes_handle().is_on_host()
        || !values.offsets().dtype().is_int()
        || values.offsets().dtype().is_nullable()
    {
        return Ok(None);
    }
    let source = values
        .offsets()
        .slice(
            range.start
                ..range
                    .end
                    .checked_add(1)
                    .ok_or_else(|| failed("variable offset range overflow"))?,
        )
        .map_err(vortex_error)?;
    let Some(KeyColumn::Numeric(offsets)) = KeyColumn::try_borrow(&source, context)? else {
        return Ok(None);
    };
    let valid = validity
        .slice(range.clone())
        .map_err(vortex_error)?
        .execute_mask(range.len(), &mut execution)
        .map_err(vortex_error)?;
    Ok(VariableDomain::try_offsets(
        offsets,
        values.bytes().clone(),
        range.len(),
        context.memory(),
    )?
    .map(|values| (values, valid)))
}

/// Keep only the narrow code, never a canonical integer column or expanded
/// dictionary values. Equal codes identify equal values within this batch.
/// The Vortex iterator accounts for a sliced first block and a short tail.
fn compact_identity(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<KeyColumn>> {
    use super::super::native_bitpacked;
    use crate::owned_buffers::{ReservedHostAllocator, allocation_capacity};
    use vortex::{
        array::{arrays::PrimitiveArray, match_each_integer_ptype},
        buffer::Alignment,
        encodings::fastlanes::BitPacked,
    };
    let Some((leaf, range)) = resident_leaf(array) else {
        return Ok(None);
    };
    let Some(bits) = leaf.as_opt::<BitPacked>() else {
        return KeyColumn::try_borrow(array, context);
    };
    if !matches!(native_bitpacked::global_width(&bits), Some(1..=8))
        || !resident_validity(&leaf.validity().map_err(vortex_error)?)
    {
        return Ok(None);
    }
    let alignment = Alignment::none();
    let size = allocation_capacity(array.len(), alignment).map_err(vortex_error)?;
    if !crate::local_primitives::native_capacity::has_headroom(context.memory(), size) {
        return Ok(None);
    }
    let Some(selected) = <BitPacked as SliceReduce>::slice(bits, range).map_err(vortex_error)?
    else {
        return Ok(None);
    };
    let Some(packed) = selected.as_opt::<BitPacked>() else {
        return Ok(None);
    };
    let Some(mut buffer) = ReservedHostAllocator::new(context.memory().clone())
        .try_allocate(array.len(), alignment)
        .map_err(vortex_error)?
    else {
        return Ok(None);
    };
    let mut cursor = 0_usize;
    match_each_integer_ptype!(selected.dtype().as_ptype(), |T| {
        native_bitpacked::visit::<T>(&packed, |chunk| {
            context.check_cancelled()?;
            let end = cursor
                .checked_add(chunk.len())
                .ok_or_else(|| failed("packed identity extent overflow"))?;
            let target = buffer
                .as_mut_slice()
                .get_mut(cursor..end)
                .ok_or_else(|| failed("packed identity exceeds its source"))?;
            for (out, &value) in target.iter_mut().zip(chunk) {
                // The width proof admits one byte, including signed i8 bits.
                *out = value.to_le_bytes()[0];
            }
            cursor = end;
            Ok(())
        })
    })?;
    if cursor != array.len() {
        return Err(failed("packed identity length changed"));
    }
    let primitive =
        PrimitiveArray::new(buffer.freeze(), selected.validity().map_err(vortex_error)?);
    Ok(Some(KeyColumn::Numeric(
        NativeNumericOwner::new_with_float_policy(
            primitive,
            &mut context.native_session().create_execution_ctx(),
            context.float_policy(),
        )?,
    )))
}
