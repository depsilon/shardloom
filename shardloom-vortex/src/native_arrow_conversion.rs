//! Native type and byte admission at the explicit Arrow output boundary.

use crate::local_primitives::{usize_to_u64, vortex_error};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use shardloom_core::{Result, ShardLoomError};
use std::sync::Arc;
use vortex::array::{
    ArrayRef, Columnar, ExecutionCtx, IntoArray,
    arrays::struct_::StructArrayExt as _,
    arrays::{Struct, VarBin, VarBinView, VarBinViewArray},
    dtype::{DType, PType},
};

#[path = "native_arrow_preparation.rs"]
mod walk;

#[cfg(test)]
#[path = "native_arrow_preparation_reference.rs"]
mod reference;

#[cfg(test)]
#[path = "native_arrow_conversion_tests.rs"]
mod conversion_tests;

#[cfg(test)]
pub(crate) fn field(name: &str, dtype: &DType) -> Option<Field> {
    convert_root(
        dtype,
        Some((FieldNameRef::Borrowed(name), dtype.is_nullable())),
        None,
    )
    .expect("unadmitted field conversion checks no memory budget")
    .map(Converted::into_field)
}

pub(crate) fn field_admitted<'a>(
    name: &str,
    dtype: &DType,
    scope: impl Into<crate::native_payload_schema::Scope<'a>>,
) -> Result<Option<Field>> {
    let scope = scope.into();
    Ok(convert_root(
        dtype,
        Some((FieldNameRef::Borrowed(name), dtype.is_nullable())),
        Some(scope),
    )?
    .map(Converted::into_field))
}

/// Fixed Arrow facade allowance per visited array, separate from the values
/// and validity bitmap. A synchronous writer can release it after the call.
pub(crate) const ARRAY_HEADER_BYTES: u64 = 128;

/// Callers choose representation/work admission and supply their cancellation
/// check. Native result export uses its shared grant; compatibility writers keep
/// their separately admitted per-batch constraints.
pub(crate) struct ConversionLimits<'a> {
    pub memory: &'a shardloom_exec::live_memory::LiveMemoryPool,
    pub string_bytes: usize,
    pub arrow_batch_bytes: u64,
    pub check: &'a dyn Fn() -> Result<()>,
}

impl ConversionLimits<'_> {
    fn check(&self) -> Result<()> {
        (self.check)()
    }
}

#[cfg(test)]
pub(crate) fn data_type(dtype: &DType) -> Option<DataType> {
    convert_root(dtype, None, None)
        .expect("unadmitted data_type conversion checks no memory budget")
        .map(Converted::into_data_type)
}

#[cfg(test)]
pub(crate) fn data_type_admitted<'a>(
    dtype: &DType,
    scope: impl Into<crate::native_payload_schema::Scope<'a>>,
) -> Result<Option<DataType>> {
    let scope = scope.into();
    Ok(convert_root(dtype, None, Some(scope))?.map(Converted::into_data_type))
}

#[cfg(test)]
fn field_count(dtype: &DType) -> usize {
    field_count_inner(dtype, None).expect("unadmitted field_count checks no memory budget")
}

pub(crate) fn field_count_admitted<'a>(
    dtype: &DType,
    scope: impl Into<crate::native_payload_schema::Scope<'a>>,
) -> Result<usize> {
    let scope = scope.into();
    field_count_inner(dtype, Some(scope))
}

#[derive(Clone)]
enum FieldNameRef<'a> {
    Borrowed(&'a str),
    Shared(vortex::array::dtype::FieldName),
}

impl FieldNameRef<'_> {
    fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(name) => name,
            Self::Shared(name) => name.as_ref(),
        }
    }
}

enum DTypeCursor<'d> {
    Borrowed(&'d DType),
    Owned(DType),
}

impl DTypeCursor<'_> {
    fn as_ref(&self) -> &DType {
        match self {
            Self::Borrowed(dtype) => dtype,
            Self::Owned(dtype) => dtype,
        }
    }
}

enum Converted {
    Field(Field),
    #[cfg(test)]
    DataType(DataType),
}

impl Converted {
    fn into_field(self) -> Field {
        match self {
            Self::Field(field) => field,
            #[cfg(test)]
            Self::DataType(_) => unreachable!("field root produces a Field"),
        }
    }

    #[cfg(test)]
    fn into_data_type(self) -> DataType {
        match self {
            Self::DataType(dtype) => dtype,
            Self::Field(_) => unreachable!("data_type root produces a DataType"),
        }
    }
}

enum PendingVec<T> {
    Plain(Vec<T>),
    Reserved(crate::local_primitives::native_capacity::ReservedVec<T>),
}

impl<T> PendingVec<T> {
    fn new(scope: Option<crate::native_payload_schema::Scope<'_>>) -> Result<Self> {
        match scope {
            Some(scope) => Ok(Self::Reserved(
                crate::local_primitives::native_capacity::ReservedVec::new(scope.memory())?,
            )),
            None => Ok(Self::Plain(Vec::new())),
        }
    }

    fn reserve(&mut self, additional: usize) -> Result<()> {
        match self {
            Self::Plain(values) => values.try_reserve(additional).map_err(vortex_error),
            Self::Reserved(values) => values.reserve(additional),
        }
    }

    fn push(&mut self, value: T) -> Result<()> {
        match self {
            Self::Plain(values) => {
                values.try_reserve(1).map_err(vortex_error)?;
                values.push(value);
                Ok(())
            }
            Self::Reserved(values) => values.push(value),
        }
    }

    fn pop(&mut self) -> Option<T> {
        match self {
            Self::Plain(values) => values.pop(),
            Self::Reserved(values) => values.values.pop(),
        }
    }

    fn take_vec(&mut self) -> Vec<T> {
        match self {
            Self::Plain(values) => std::mem::take(values),
            Self::Reserved(values) => std::mem::take(&mut values.values),
        }
    }
}

impl<T> Drop for PendingVec<T> {
    fn drop(&mut self) {
        while self.pop().is_some() {}
    }
}

enum TypeFrame<'a> {
    List {
        wrap: Option<(FieldNameRef<'a>, bool)>,
    },
    FixedSizeList {
        size: i32,
        wrap: Option<(FieldNameRef<'a>, bool)>,
    },
    Struct {
        fields: vortex::array::dtype::StructFields,
        next: usize,
        collected: PendingVec<Field>,
        wrap: Option<(FieldNameRef<'a>, bool)>,
    },
}

enum ExtensionField {
    Matched(Field),
    Invalid,
    None,
}

fn extension_field(name: &str, dtype: &DType) -> ExtensionField {
    if crate::native_uuid::storage(dtype).is_some() {
        return ExtensionField::Matched(crate::native_uuid::arrow::field(
            name,
            dtype.is_nullable(),
        ));
    }
    if matches!(dtype, DType::Variant(_)) {
        return ExtensionField::Matched(crate::native_variant::arrow::field(
            name,
            dtype.is_nullable(),
        ));
    }
    #[cfg(feature = "native-binary-objects")]
    if crate::native_binary_type::storage(dtype).is_some() {
        return match crate::native_binary_type::arrow::field(name, dtype) {
            Ok(field) => ExtensionField::Matched(field),
            Err(_) => ExtensionField::Invalid,
        };
    }
    if crate::native_embedding::storage(dtype).is_some() {
        return match crate::native_embedding::arrow::field(name, dtype) {
            Ok(field) => ExtensionField::Matched(field),
            Err(_) => ExtensionField::Invalid,
        };
    }
    if crate::native_tensor::storage(dtype).is_some() {
        return match crate::native_tensor::arrow::field(name, dtype) {
            Ok(field) => ExtensionField::Matched(field),
            Err(_) => ExtensionField::Invalid,
        };
    }
    if crate::native_variable_tensor::storage(dtype).is_some() {
        return match crate::native_variable_tensor::arrow::field(name, dtype) {
            Ok(field) => ExtensionField::Matched(field),
            Err(_) => ExtensionField::Invalid,
        };
    }
    if crate::native_vector::storage(dtype).is_some() {
        return match crate::native_vector::arrow::field(name, dtype) {
            Ok(field) => ExtensionField::Matched(field),
            Err(_) => ExtensionField::Invalid,
        };
    }
    if crate::native_spatial::storage(dtype).is_some() {
        return match crate::native_spatial::arrow::field(name, dtype) {
            Ok(field) => ExtensionField::Matched(field),
            Err(_) => ExtensionField::Invalid,
        };
    }
    ExtensionField::None
}

fn finish_data_type(dtype: DataType, wrap: Option<(FieldNameRef<'_>, bool)>) -> Option<Converted> {
    match wrap {
        Some((name, nullable)) => Some(Converted::Field(
            crate::native_temporal::arrow::annotate_node(Field::new(
                name.as_str(),
                dtype,
                nullable,
            ))
            .ok()?,
        )),
        #[cfg(test)]
        None => Some(Converted::DataType(dtype)),
        #[cfg(not(test))]
        None => None,
    }
}

fn leaf_data_type(dtype: &DType) -> Option<DataType> {
    Some(match dtype {
        DType::Bool(_) => DataType::Boolean,
        DType::Utf8(_) => DataType::Utf8,
        DType::Binary(_) => DataType::Binary,
        DType::Variant(_) => crate::native_variant::arrow::data_type(),
        DType::Extension(_) if crate::native_uuid::storage(dtype).is_some() => {
            DataType::FixedSizeBinary(16)
        }
        #[cfg(feature = "native-binary-objects")]
        DType::Extension(_) if crate::native_binary_type::storage(dtype).is_some() => {
            DataType::Binary
        }
        DType::Decimal(decimal, _) if crate::native_payload_schema::admitted_decimal(*decimal) => {
            DataType::Decimal128(decimal.precision(), decimal.scale())
        }
        DType::Extension(_) => {
            crate::native_temporal::arrow_dtype(&crate::native_temporal::temporal_dtype(dtype)?)
        }
        DType::Primitive(ptype, _) => match ptype {
            PType::I8 => DataType::Int8,
            PType::I16 => DataType::Int16,
            PType::I32 => DataType::Int32,
            PType::I64 => DataType::Int64,
            PType::U8 => DataType::UInt8,
            PType::U16 => DataType::UInt16,
            PType::U32 => DataType::UInt32,
            PType::U64 => DataType::UInt64,
            PType::F32 => DataType::Float32,
            PType::F64 => DataType::Float64,
            PType::F16 => DataType::Float16,
        },
        _ => return None,
    })
}

enum EnterStep<'a> {
    Done(Option<Converted>),
    Descend {
        frame: TypeFrame<'a>,
        next_dtype: DType,
        next_wrap: Option<(FieldNameRef<'a>, bool)>,
    },
}

fn enter_convert_node<'a>(
    current_dtype: &DType,
    current_wrap: Option<(FieldNameRef<'a>, bool)>,
    scope: Option<crate::native_payload_schema::Scope<'_>>,
) -> Result<EnterStep<'a>> {
    if let Some((ref name, _)) = current_wrap {
        match extension_field(name.as_str(), current_dtype) {
            ExtensionField::Matched(field) => {
                return Ok(EnterStep::Done(Some(Converted::Field(field))));
            }
            ExtensionField::Invalid => return Ok(EnterStep::Done(None)),
            ExtensionField::None => {}
        }
    }

    let mut active_borrow = current_dtype;
    if current_wrap.is_none() {
        while let DType::Extension(_) = active_borrow {
            if let Some(storage) =
                crate::native_extensions::structured_payload_storage(active_borrow)
            {
                active_borrow = storage;
            } else {
                break;
            }
        }
    }
    match active_borrow {
        DType::List(element, _) => {
            let child_nullable = element.is_nullable();
            let next_dtype = element.as_ref().clone();
            Ok(EnterStep::Descend {
                frame: TypeFrame::List { wrap: current_wrap },
                next_dtype,
                next_wrap: Some((FieldNameRef::Borrowed("item"), child_nullable)),
            })
        }
        DType::FixedSizeList(element, size, _) => {
            let Ok(size) = i32::try_from(*size) else {
                return Ok(EnterStep::Done(None));
            };
            let child_nullable = element.is_nullable();
            let next_dtype = element.as_ref().clone();
            Ok(EnterStep::Descend {
                frame: TypeFrame::FixedSizeList {
                    size,
                    wrap: current_wrap,
                },
                next_dtype,
                next_wrap: Some((FieldNameRef::Borrowed("item"), child_nullable)),
            })
        }
        DType::Struct(fields, _) => {
            if fields.nfields() == 0 {
                return Ok(EnterStep::Done(finish_data_type(
                    DataType::Struct(arrow_schema::Fields::empty()),
                    current_wrap,
                )));
            }
            let mut collected = PendingVec::new(scope)?;
            collected.reserve(fields.nfields())?;
            let first_name = FieldNameRef::Shared(fields.names()[0].clone());
            let first_dtype = fields
                .field_by_index(0)
                .expect("non-empty struct always has field 0");
            let first_nullable = first_dtype.is_nullable();
            Ok(EnterStep::Descend {
                frame: TypeFrame::Struct {
                    fields: fields.clone(),
                    next: 1,
                    collected,
                    wrap: current_wrap,
                },
                next_dtype: first_dtype,
                next_wrap: Some((first_name, first_nullable)),
            })
        }
        leaf => Ok(EnterStep::Done(
            leaf_data_type(leaf).and_then(|dt| finish_data_type(dt, current_wrap)),
        )),
    }
}

enum PopStep<'a> {
    Complete(Option<Converted>),
    Descend {
        next_dtype: DType,
        next_wrap: Option<(FieldNameRef<'a>, bool)>,
    },
}

fn pop_convert_frames<'a>(
    stack: &mut PendingVec<TypeFrame<'a>>,
    mut value: Converted,
    scope: Option<crate::native_payload_schema::Scope<'_>>,
) -> Result<PopStep<'a>> {
    loop {
        if let Some(scope) = scope {
            scope.check_cancelled()?;
        }
        let Some(frame) = stack.pop() else {
            return Ok(PopStep::Complete(Some(value)));
        };
        match frame {
            TypeFrame::List { wrap } => {
                let dt = DataType::List(Arc::new(value.into_field()));
                let Some(done) = finish_data_type(dt, wrap) else {
                    return Ok(PopStep::Complete(None));
                };
                value = done;
            }
            TypeFrame::FixedSizeList { size, wrap } => {
                let dt = DataType::FixedSizeList(Arc::new(value.into_field()), size);
                let Some(done) = finish_data_type(dt, wrap) else {
                    return Ok(PopStep::Complete(None));
                };
                value = done;
            }
            TypeFrame::Struct {
                fields,
                next,
                mut collected,
                wrap,
            } => {
                collected.push(value.into_field())?;
                if next < fields.nfields() {
                    let next_name = FieldNameRef::Shared(fields.names()[next].clone());
                    let next_dtype = fields
                        .field_by_index(next)
                        .expect("struct field index checked above");
                    let next_nullable = next_dtype.is_nullable();
                    stack.push(TypeFrame::Struct {
                        fields,
                        next: next + 1,
                        collected,
                        wrap,
                    })?;
                    return Ok(PopStep::Descend {
                        next_dtype,
                        next_wrap: Some((next_name, next_nullable)),
                    });
                }
                let finished = collected.take_vec();
                let dt = DataType::Struct(finished.into());
                let Some(done) = finish_data_type(dt, wrap) else {
                    return Ok(PopStep::Complete(None));
                };
                value = done;
            }
        }
    }
}

fn convert_root<'a>(
    root: &DType,
    root_wrap: Option<(FieldNameRef<'a>, bool)>,
    scope: Option<crate::native_payload_schema::Scope<'_>>,
) -> Result<Option<Converted>> {
    if let Some(scope) = scope {
        scope.check_cancelled()?;
    }
    let mut stack = PendingVec::<TypeFrame<'a>>::new(scope)?;
    let mut current_dtype = DTypeCursor::Borrowed(root);
    let mut current_wrap = root_wrap;
    loop {
        if let Some(scope) = scope {
            scope.check_cancelled()?;
        }
        let produced = match enter_convert_node(current_dtype.as_ref(), current_wrap, scope)? {
            EnterStep::Descend {
                frame,
                next_dtype,
                next_wrap,
            } => {
                stack.push(frame)?;
                current_dtype = DTypeCursor::Owned(next_dtype);
                current_wrap = next_wrap;
                continue;
            }
            EnterStep::Done(Some(done)) => done,
            EnterStep::Done(None) => return Ok(None),
        };
        match pop_convert_frames(&mut stack, produced, scope)? {
            PopStep::Complete(result) => return Ok(result),
            PopStep::Descend {
                next_dtype,
                next_wrap,
            } => {
                current_dtype = DTypeCursor::Owned(next_dtype);
                current_wrap = next_wrap;
            }
        }
    }
}

fn field_count_inner(
    root: &DType,
    scope: Option<crate::native_payload_schema::Scope<'_>>,
) -> Result<usize> {
    if let Some(scope) = scope {
        scope.check_cancelled()?;
    }
    let mut total = 0_usize;
    let mut stack = PendingVec::<DType>::new(scope)?;
    stack.push(root.clone())?;
    while let Some(dtype) = stack.pop() {
        if let Some(scope) = scope {
            scope.check_cancelled()?;
        }
        total = total
            .checked_add(1)
            .ok_or_else(|| error("native field count overflow"))?;
        match &dtype {
            DType::Extension(extension) => {
                stack.push(extension.storage_dtype().clone())?;
            }
            DType::List(element, _) | DType::FixedSizeList(element, _, _) => {
                stack.push(element.as_ref().clone())?;
            }
            DType::Struct(fields, _) => {
                stack.reserve(fields.nfields())?;
                for child in fields.fields() {
                    stack.push(child)?;
                }
            }
            _ => {}
        }
    }
    Ok(total)
}

/// A private immediate-consumer representation. Parquet accepts view and offset
/// text as the same logical column and persists the writer's declared schema.
/// Only already-canonical top-level views are eligible; nested fields and
/// contiguous `VarBin` columns keep their existing representation.
///
/// Native owners remain alive for the batch's synchronous write/flush. Their
/// allocations are still charged by the source owner; this bound covers the
/// Arrow-visible regions and table overhead, not unique allocation capacity.
/// Sparse views that would retain disproportionate payload keep compact export.
pub(crate) fn immediate_parquet_target(
    array: &ArrayRef,
    schema: &SchemaRef,
    expanded: u64,
    byte_limit: u64,
) -> Result<Option<(SchemaRef, u64)>> {
    let Some(structure) = array.as_opt::<Struct>() else {
        return Ok(None);
    };
    let mut fields = schema.fields().to_vec();
    let mut admitted = expanded;
    let mut changed = false;
    for (field, child) in fields.iter_mut().zip(structure.iter_unmasked_fields()) {
        let Some(text) = child.as_opt::<VarBinView>() else {
            continue;
        };
        let dtype = match field.data_type() {
            DataType::Utf8 => DataType::Utf8View,
            DataType::Binary => DataType::BinaryView,
            _ => continue,
        };
        // Count every table entry even when buffers alias. Include views,
        // validity and a conservative fixed allowance per Arrow buffer entry.
        let mut retained = usize_to_u64(text.views_handle().len())?
            .checked_add(usize_to_u64(child.len().div_ceil(8))?)
            .and_then(|n| n.checked_add(512))
            .ok_or_else(|| error("Arrow view size overflow"))?;
        for buffer in text.data_buffers().iter() {
            retained = retained
                .checked_add(usize_to_u64(buffer.len())?)
                .and_then(|n| n.checked_add(256))
                .ok_or_else(|| error("Arrow view buffer size overflow"))?;
        }
        let Some(next) = admitted.checked_add(retained) else {
            continue;
        };
        if retained > expanded.saturating_mul(2) || next > byte_limit {
            continue;
        }
        *field = Arc::new(field.as_ref().clone().with_data_type(dtype));
        admitted = next;
        changed = true;
    }
    Ok(changed.then(|| {
        (
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            admitted,
        )
    }))
}

/// The pinned Avro reader attaches record names to nested Arrow fields. They
/// identify Avro records, not different logical payload types. Decimal fields
/// also repeat precision/scale as metadata, and nanosecond timestamps repeat
/// their unit as a JSON string. Require exact agreement with the translated
/// dtype. Keep names, nullability and every leaf exact.
pub(crate) fn avro_field_matches(actual: &Field, expected: &Field) -> bool {
    let mut stack = vec![(actual, expected)];
    while let Some((actual, expected)) = stack.pop() {
        if actual.name() != expected.name()
            || actual.is_nullable() != expected.is_nullable()
            || !expected.metadata().is_empty()
            || actual.metadata().iter().any(|(name, value)| {
                match (name.as_str(), expected.data_type()) {
                    ("avro.name" | "avro.namespace", _) => false,
                    ("precision", DataType::Decimal128(precision, _)) => {
                        value != &precision.to_string()
                    }
                    ("scale", DataType::Decimal128(_, scale)) => value != &scale.to_string(),
                    (
                        "arrowTimeUnit",
                        DataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, _),
                    ) => value != "\"nanosecond\"",
                    _ => true,
                }
            })
        {
            return false;
        }
        match (actual.data_type(), expected.data_type()) {
            (DataType::List(actual), DataType::List(expected)) => {
                stack.push((actual.as_ref(), expected.as_ref()));
            }
            (DataType::Struct(actual), DataType::Struct(expected)) => {
                if actual.len() != expected.len() {
                    return false;
                }
                for (actual_field, expected_field) in actual.iter().zip(expected).rev() {
                    stack.push((actual_field.as_ref(), expected_field.as_ref()));
                }
            }
            (actual, expected) => {
                if actual != expected {
                    return false;
                }
            }
        }
    }
    true
}

fn charge(expanded: &mut u64, bytes: u64, limits: &ConversionLimits<'_>) -> Result<()> {
    *expanded = expanded
        .checked_add(bytes)
        .ok_or_else(|| error("byte or row counter overflow"))?;
    if *expanded > limits.arrow_batch_bytes {
        return Err(error(
            "native fields exceed Arrow batch expansion admission",
        ));
    }
    Ok(())
}

/// Preserve native structural validity and canonicalize only at the terminal
/// adapter. A retained view's entire child domain is counted conservatively.
/// Completed relational payloads already own compact selected child domains.
pub(crate) fn canonical(
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
    limits: &ConversionLimits<'_>,
    expanded: &mut u64,
) -> Result<ArrayRef> {
    walk::prepare(array, ctx, limits, expanded, walk::Mode::Canonical, 64)
}

fn canonical_fixed(
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
    limits: &ConversionLimits<'_>,
    expanded: &mut u64,
) -> Result<ArrayRef> {
    let width = match array.dtype() {
        DType::Bool(_) => 1,
        DType::Primitive(ptype, _) => ptype.byte_width() as u64,
        DType::Decimal(decimal, _) if crate::native_payload_schema::admitted_decimal(*decimal) => {
            16
        }
        DType::Extension(_) => crate::native_payload_schema::temporal_storage(array.dtype())
            .ok_or_else(|| error("unsupported temporal Arrow output dtype"))?
            .byte_width() as u64,
        _ => return Err(error("unsupported fixed-width Arrow output dtype")),
    };
    charge(
        expanded,
        usize_to_u64(array.len())?
            .checked_mul(width)
            .ok_or_else(|| error("Arrow expansion overflow"))?,
        limits,
    )?;
    array
        .clone()
        .execute::<Columnar>(ctx)
        .map(IntoArray::into_array)
        .map_err(vortex_error)
}

fn canonical_text(
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
    limits: &ConversionLimits<'_>,
    expanded: &mut u64,
) -> Result<ArrayRef> {
    charge(
        expanded,
        usize_to_u64(array.len())?
            .checked_add(1)
            .and_then(|n| n.checked_mul(4))
            .ok_or_else(|| error("string offset overflow"))?,
        limits,
    )?;
    let text = array
        .clone()
        .execute::<VarBinViewArray>(ctx)
        .map_err(vortex_error)?;
    let before_values = *expanded;
    for (index, view) in text.views().iter().enumerate() {
        if index.is_multiple_of(1024) {
            limits.check()?;
        }
        let len = usize::try_from(view.len()).map_err(vortex_error)?;
        if len > limits.string_bytes {
            return Err(error("native string exceeds Arrow expansion admission"));
        }
        charge(expanded, usize_to_u64(len)?, limits)?;
    }
    // A complete contiguous byte array can share its offsets and payload with
    // Arrow. Vortex slices retain the entire bytes buffer, though, and the
    // provider's offset-array export keeps that buffer even with CompactBuffers.
    // In that case use the already validated views so its native builder copies
    // only the selected values. This keeps a small conversion slice from holding
    // unrelated large rows without increasing its resource admission.
    if let Some(contiguous) = array.as_opt::<VarBin>()
        && usize_to_u64(contiguous.bytes_handle().len())? <= *expanded - before_values
    {
        Ok(array.clone())
    } else {
        Ok(text.into_array())
    }
}

fn error(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native columnar compatibility sink: {message}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
#[path = "native_arrow_immediate_tests.rs"]
mod immediate_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_typed_payload_avro_decimal_metadata_must_match_its_exact_dtype() {
        let expected = Field::new("amount", DataType::Decimal128(38, 6), true);
        let actual = expected
            .clone()
            .with_metadata([("precision", "38"), ("scale", "6")]);
        assert!(avro_field_matches(&actual, &expected));
        for (key, value) in [("precision", "37"), ("scale", "5"), ("unknown", "x")] {
            let mut metadata = actual.metadata().clone();
            metadata.insert(key, value);
            assert!(!avro_field_matches(
                &expected.clone().with_metadata(metadata),
                &expected
            ));
        }
        let integer = Field::new("amount", DataType::Int64, true);
        assert!(!avro_field_matches(
            &integer.clone().with_metadata(actual.metadata().clone()),
            &integer
        ));
        let list = |field| Field::new("items", DataType::List(Arc::new(field)), true);
        assert!(avro_field_matches(&list(actual), &list(expected)));
    }
}
