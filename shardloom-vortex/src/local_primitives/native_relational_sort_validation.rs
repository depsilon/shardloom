//! Establish when retained payloads need no further value validation.
//! This check inspects metadata only, after all input has been evaluated.

use super::{DType, NativeExecutionContext, Result, Sort};
use crate::local_primitives::native_payload;
use vortex::array::arrays::{
    Slice, Struct, slice::SliceArraySlotsExt as _, struct_::StructArrayExt as _,
};

impl Sort<'_> {
    /// `build` checked each key in input order. An exact integer leaf also
    /// needs no conversion, finite-value check or deferred provider work.
    /// Never infer this from the expression, scan format or output alias.
    pub(super) fn covered_payloads(&self, context: &NativeExecutionContext<'_>) -> Result<bool> {
        context.check_cancelled()?;
        if !self.spec.names.iter().map(String::as_str).eq(self
            .spec
            .keys
            .iter()
            .map(|key| key.column.as_str()))
        {
            return Ok(false);
        }
        for (index, (name, dtype)) in self.spec.fields.iter().enumerate() {
            if index.is_multiple_of(64) {
                context.check_cancelled()?;
            }
            let key = self.spec.names.contains(name);
            let integer = matches!(dtype, DType::Primitive(ptype, _) if ptype.is_int());
            if !(integer || key && covered_key(dtype)) {
                return Ok(false);
            }
            for (batch_index, (_, batch)) in self.table.batches().enumerate() {
                if batch_index.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                // A deferred range cannot introduce an invalid value into
                // a proven integer leaf. Inspect its owner without executing
                // the range or relaxing the key and nullability checks.
                let mut storage = &batch.array;
                while let Some(slice) = storage.as_opt::<Slice>() {
                    context.check_cancelled()?;
                    storage = slice.child();
                }
                let Some(fields) = storage.as_opt::<Struct>() else {
                    return Ok(false);
                };
                if batch.array.dtype().is_nullable() {
                    return Ok(false);
                }
                let Ok(column) = fields.unmasked_field_by_name(name) else {
                    return Ok(false);
                };
                if column.dtype() != dtype
                    || column.len() != storage.len()
                    || (!key && native_payload::primitive_leaf(column).is_none())
                {
                    return Ok(false);
                }
            }
        }
        self.table
            .has_uniform_order_domain(self.spec.keys.len(), context)
    }
}

fn covered_key(dtype: &DType) -> bool {
    match dtype {
        DType::Bool(_) | DType::Utf8(_) | DType::Binary(_) => true,
        DType::Extension(_) => crate::native_temporal::accepts_all_storage_values(dtype),
        _ => false,
    }
}
