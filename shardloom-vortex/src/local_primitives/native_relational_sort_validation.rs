//! Establish when retained payloads need no further value validation.
//! This check inspects metadata only, after all input has been evaluated.

use super::{DType, NativeExecutionContext, Result, Sort};
use crate::local_primitives::native_payload;
use vortex::array::arrays::{
    Slice, Struct, slice::SliceArraySlotsExt as _, struct_::StructArrayExt as _,
};

impl Sort<'_> {
    /// `build` checked each key in input order. Other fields require a
    /// complete storage proof before the sorter may skip losing rows.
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
            if key && !covered_key(dtype) {
                return Ok(false);
            }
            for (batch_index, (_, batch)) in self.table.batches().enumerate() {
                if batch_index.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                // Keep the record alive while inspecting the owner behind
                // its row range. Never unwrap a nullable parent.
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
                    || (!key && !native_payload::covers_values(column, batch.array.len())?)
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
        DType::Primitive(ptype, _) => ptype.is_int(),
        DType::Bool(_) | DType::Utf8(_) | DType::Binary(_) => true,
        DType::Extension(_) => crate::native_temporal::accepts_all_storage_values(dtype),
        _ => false,
    }
}
