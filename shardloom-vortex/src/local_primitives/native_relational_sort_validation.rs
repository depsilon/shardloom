//! Establish when retained payloads need no further value validation.
//! This check inspects metadata only, after all input has been evaluated.

use super::{DType, NativeExecutionContext, Result, Sort};
use crate::local_primitives::native_payload;
use vortex::array::{
    arrays::{Struct, struct_::StructArrayExt as _},
    extension::datetime::Timestamp,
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
                let Some(fields) = batch.array.as_opt::<Struct>() else {
                    return Ok(false);
                };
                if batch.array.dtype().is_nullable() {
                    return Ok(false);
                }
                let Ok(column) = fields.unmasked_field_by_name(name) else {
                    return Ok(false);
                };
                if column.dtype() != dtype
                    || column.len() != batch.array.len()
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
        DType::Extension(ext) => {
            ext.metadata_opt::<Timestamp>().is_some()
                && crate::native_payload_schema::temporal_storage(dtype).is_some()
        }
        _ => false,
    }
}
