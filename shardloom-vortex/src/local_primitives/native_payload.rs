//! Compact ownership of admitted Vortex payloads without a decoded row tree.

use super::{
    NativeNumericOwner,
    native_capacity::ReservedVec,
    native_list,
    native_relational_batch::{IndexInput, failed},
    result_batch::{self, Value},
    vortex_error,
};
pub(super) use crate::native_payload_schema::metadata_bytes;
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use shardloom_exec::live_memory::MemoryLease;
use std::cell::Cell;
use vortex::array::{
    ArrayRef, Columnar, IntoArray,
    arrays::ChunkedArray,
    builtins::ArrayBuiltins as _,
    dtype::{DType, Nullability, PType},
    memory::{HostAllocatorRef, HostMemorySessionExt as _},
    validity::Validity,
};

#[cfg(all(test, feature = "vortex-write"))]
use vortex::array::{
    VortexSessionExecute as _,
    arrays::struct_::StructArrayExt as _,
    arrays::{ExtensionArray, FixedSizeListArray, ListArray, PrimitiveArray, StructArray},
};

/// Each Vortex view length fits a u32. Prove both limits used by the
/// ordinary variable-width accumulator, including repeated coordinates.
pub(super) fn bounded_view_bytes(rows: usize) -> bool {
    rows.checked_mul(u32::MAX as usize)
        .is_some_and(|bytes| u64::try_from(bytes).is_ok())
}

#[path = "native_payload_coordinates.rs"]
mod coordinates;
use coordinates::Coordinates;

#[path = "native_payload_copy.rs"]
mod copying;
use copying::copy_rows;

#[path = "native_payload_leaf.rs"]
mod leaf;
pub(super) use leaf::{copy_selected, selected_numeric};

#[path = "native_payload_segments.rs"]
mod segments;
pub(super) use segments::resident_segments;

#[path = "native_payload_rows.rs"]
mod rows;
pub(super) use rows::{
    Positions, Rows, primitive_leaf, resident_codes, resident_leaf, resident_slice,
    resident_validity, scalar_position,
};

#[path = "native_payload_decimal.rs"]
mod decimal;
pub(super) use decimal::{narrow_coefficients, selected_parts as selected_decimal_parts};
#[path = "native_payload_storage.rs"]
mod storage;
pub(super) use storage::decimal_key;
pub(super) use storage::whole_integer;

#[path = "native_payload_tensor.rs"]
mod tensor;
#[path = "native_payload_variant.rs"]
mod variant;
#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_variant_tests.rs"]
mod variant_tests;
#[path = "native_payload_vector.rs"]
mod vector;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_tensor_tests.rs"]
mod tensor_tests;

#[path = "native_payload_sizing.rs"]
mod sizing;
pub(super) use sizing::gather_scratch_per_row;

#[path = "native_payload_validation.rs"]
mod validation;
pub(super) use validation::{
    carried_key_workspace, covers_narrow_decimals, covers_packed_integers, covers_values,
    expose_dictionary_codes, integer_dictionary_scratch, prove_resident_record, validate_record,
    validate_typed_column, visit_required_codes,
};

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_decimal_tests.rs"]
mod decimal_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_storage_tests.rs"]
mod storage_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_integer_tests.rs"]
mod integer_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_numeric_tests.rs"]
mod numeric_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_missing_tests.rs"]
mod missing_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_variable_tests.rs"]
mod variable_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_nested_selection_tests.rs"]
mod nested_selection_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_validation_tests.rs"]
mod validation_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_validation_dictionary_tests.rs"]
mod dictionary_validation_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_validation_typed_tests.rs"]
mod typed_validation_tests;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "native_payload_validation_text_tests.rs"]
mod text_validation_tests;

/// Raw selection and private window movement do not numerically observe carried
/// components. Intake and arithmetic retain their own value-validation rules.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CopyPolicy {
    ValidateValues,
    PreserveUnobserved,
}

#[derive(Clone, Copy)]
struct CopyState<'a> {
    policy: CopyPolicy,
    scalars: Option<&'a Cell<u64>>,
    // Only the outer record consumes this positional policy. A selected field
    // then carries one ordinary policy through its own nested value tree.
    unobserved_fields: &'a [usize],
}

impl CopyState<'_> {
    fn unmeasured(policy: CopyPolicy) -> Self {
        Self {
            policy,
            scalars: None,
            unobserved_fields: &[],
        }
    }

    fn field(self, index: usize) -> Self {
        Self {
            policy: if self.unobserved_fields.contains(&index) {
                CopyPolicy::PreserveUnobserved
            } else {
                self.policy
            },
            unobserved_fields: &[],
            ..self
        }
    }

    fn record_scalars(self, count: usize) -> Result<()> {
        if let Some(scalars) = self.scalars {
            scalars.set(
                scalars
                    .get()
                    .checked_add(count as u64)
                    .ok_or_else(|| failed("native payload scalar counter overflow"))?,
            );
        }
        Ok(())
    }
}

pub(super) fn is_nested(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::List(..) | DType::FixedSizeList(..) | DType::Struct(..) | DType::Variant(..)
    ) || crate::native_extensions::payload_storage(dtype).is_some()
}

/// A Flat record can store all fields in one segment. Borrowing just one
/// projected buffer then pins every unselected column until the operator
/// finishes. Compare the cost of one proven owner to twice the projected
/// fixed-width payload, allowing for validity and small record overhead.
/// Unknown owners and nonnumeric shapes continue to share native storage.
pub(super) fn compact_retained_record(
    array: ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if array.is_empty() || !pins_oversized_segment(&array, context) {
        return Ok(array);
    }
    detach_with_policy(&array, CopyPolicy::PreserveUnobserved, context)
}

fn pins_oversized_segment(array: &ArrayRef, context: &NativeExecutionContext<'_>) -> bool {
    use vortex::array::arrays::Primitive;
    let Some(fields) = array.dtype().as_struct_fields_opt() else {
        return false;
    };
    let mut width = 0_u64;
    for dtype in fields.field_dtypes() {
        let DType::Primitive(ptype, _) = dtype else {
            return false;
        };
        width = width.saturating_add(ptype.byte_width() as u64 + u64::from(dtype.is_nullable()));
    }
    let threshold = (array.len() as u64)
        .saturating_mul(width)
        .saturating_mul(2)
        .max(4096);
    array.depth_first_traversal().any(|node| {
        node.as_opt::<Primitive>()
            .and_then(|leaf| {
                let buffer = leaf.buffer_handle().as_host_opt()?;
                crate::owned_buffers::backing_allocation_bytes(buffer, context.memory())
            })
            .is_some_and(|bytes| bytes > threshold)
    })
}

/// Copy one bounded native payload, retaining schema credits on every child.
pub(crate) fn detach(array: &ArrayRef, context: &NativeExecutionContext<'_>) -> Result<ArrayRef> {
    take_record(array, None, array.dtype(), context)
}

pub(super) fn detach_with_policy(
    array: &ArrayRef,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    take_record_with_policy(array, None, array.dtype(), policy, context)
}

/// Carry explicitly unobserved output fields without exempting their siblings
/// from the established validation, masking and allocator ownership contract.
pub(super) fn detach_with_unobserved_fields(
    array: &ArrayRef,
    unobserved_fields: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if unobserved_fields.is_empty() {
        return detach(array, context);
    }
    let DType::Struct(fields, _) = array.dtype() else {
        return Err(failed("field copy policy requires a record"));
    };
    if unobserved_fields
        .iter()
        .any(|index| *index >= fields.nfields())
    {
        return Err(failed("field copy policy exceeds its record"));
    }
    let metadata = crate::native_payload_schema::reserve_schema(array.dtype(), context)?;
    take_admitted(
        array,
        None.into(),
        array.dtype(),
        CopyState {
            policy: CopyPolicy::ValidateValues,
            scalars: None,
            unobserved_fields,
        },
        context,
        metadata,
    )
}

/// Count actual adapter leaf-value construction, including repeated sizing
/// passes and null/default leaves. Indices, offsets, validity and provider
/// internals are excluded; typed buffer copies construct no scalars.
#[cfg(all(test, feature = "vortex-write"))]
pub(super) fn detach_with_scalar_count(
    array: &ArrayRef,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<(ArrayRef, u64)> {
    take_record_with_scalar_count(array, None, array.dtype(), policy, context)
}

pub(super) fn take_record_with_scalar_count<'a>(
    array: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<(ArrayRef, u64)> {
    let metadata = crate::native_payload_schema::reserve_schema(dtype, context)?;
    let scalars = Cell::new(0);
    let output = take_admitted(
        array,
        indices.into(),
        dtype,
        CopyState {
            policy,
            scalars: Some(&scalars),
            unobserved_fields: &[],
        },
        context,
        metadata,
    )?;
    Ok((output, scalars.get()))
}

pub(super) fn take<'a>(
    source: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    take_with_policy(source, indices, dtype, CopyPolicy::ValidateValues, context)
}

/// Compact just the selected domain. The Vortex slice borrows the input
/// until the payload copier has produced a separately credited column.
pub(super) fn take_range(
    source: &ArrayRef,
    range: std::ops::Range<usize>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    let view = source.slice(range).map_err(vortex_error)?;
    take(&view, None, dtype, context)
}

pub(super) fn take_with_policy<'a>(
    source: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    // A struct-valued column is one nested value, not a table schema. In
    // particular, sparse state may retain many independent one-row values.
    let metadata = crate::native_payload_schema::reserve_metadata(dtype, context)?;
    take_admitted(
        source,
        indices.into(),
        dtype,
        CopyState::unmeasured(policy),
        context,
        metadata,
    )
}

/// Gather a whole row record whose top-level width uses shared admission.
pub(super) fn take_record<'a>(
    source: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    take_record_with_policy(source, indices, dtype, CopyPolicy::ValidateValues, context)
}

pub(super) fn take_record_with_policy<'a>(
    source: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let metadata = crate::native_payload_schema::reserve_schema(dtype, context)?;
    take_admitted(
        source,
        indices.into(),
        dtype,
        CopyState::unmeasured(policy),
        context,
        metadata,
    )
}

/// Check exactly the selected payload in its existing visitation order while
/// retaining no values. The source and selection keep their native owners.
pub(super) fn validate_selection<'a>(
    source: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let metadata = crate::native_payload_schema::reserve_metadata(dtype, context)?;
    let (positions, allocator) = admit_positions(source, indices.into(), dtype, context, metadata)?;
    let rows = positions.rows();
    if source.dtype() == dtype && validation::prove_selection(source, rows, context)? {
        return Ok(());
    }
    copy_rows::<false>(
        Some(source),
        rows,
        dtype,
        CopyState::unmeasured(CopyPolicy::ValidateValues),
        context,
        &allocator,
    )
    .map(drop)
}

fn take_admitted(
    source: &ArrayRef,
    indices: IndexInput<'_>,
    dtype: &DType,
    copy: CopyState<'_>,
    context: &NativeExecutionContext<'_>,
    metadata: MemoryLease,
) -> Result<ArrayRef> {
    let (positions, allocator) = admit_positions(source, indices, dtype, context, metadata)?;
    copy_rows::<true>(
        Some(source),
        positions.rows(),
        dtype,
        copy,
        context,
        &allocator,
    )
}

/// Every caller checks the same type, grant and entire ordered selection
/// before reading storage or relying on an intrinsic value domain.
fn admit_positions<'a>(
    source: &ArrayRef,
    indices: IndexInput<'a>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    metadata: MemoryLease,
) -> Result<(Positions<'a>, HostAllocatorRef)> {
    if source.dtype().as_nonnullable() != dtype.as_nonnullable() {
        return Err(failed(
            "nested payload gathering requires the same declared child types",
        ));
    }
    let allocator =
        crate::owned_buffers::with_credit(context.native_session().host_allocator(), metadata);
    context.check_cancelled()?;
    let positions = Positions::payload(indices, source.len(), dtype.is_nullable(), context)?;
    Ok((positions, allocator))
}

/// Typed empty/null output, including a missing outer-join side. Nonnullable
/// children under a null parent receive unobservable, type-correct placeholders.
pub(super) fn defaults(
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let metadata = crate::native_payload_schema::reserve_metadata(dtype, context)?;
    defaults_admitted(dtype, rows, context, metadata)
}

/// A typed empty row record keeps the same width policy as nonempty delivery.
pub(crate) fn empty_record(
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let metadata = crate::native_payload_schema::reserve_schema(dtype, context)?;
    defaults_admitted(dtype, 0, context, metadata)
}

fn defaults_admitted(
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
    metadata: MemoryLease,
) -> Result<ArrayRef> {
    let allocator =
        crate::owned_buffers::with_credit(context.native_session().host_allocator(), metadata);
    copy_rows::<true>(
        None,
        Rows::Missing(rows),
        dtype,
        CopyState::unmeasured(CopyPolicy::ValidateValues),
        context,
        &allocator,
    )
}

/// Coalesce retained one-row native values into one compact, bounded column.
/// Missing values denote NULL parents; transient chunk metadata is reserved.
pub(super) fn retained_column(
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
    mut value: impl FnMut(usize) -> Result<Option<ArrayRef>>,
) -> Result<ArrayRef> {
    let mut arrays = ReservedVec::new(context.memory())?;
    let mut positions = Coordinates::Missing(0);
    for row in 0..rows {
        check(row, context)?;
        if let Some(array) = value(row)? {
            if array.len() != 1 || array.dtype().as_nonnullable() != dtype.as_nonnullable() {
                return Err(failed(
                    "retained native value changed its bound dtype or row count",
                ));
            }
            if arrays.values.is_empty() {
                arrays.reserve(rows - row)?;
            }
            positions.append(Some(arrays.values.len()), 1, rows, context)?;
            arrays
                .values
                .push(array.cast(dtype.clone()).map_err(vortex_error)?);
        } else {
            if !dtype.is_nullable() {
                return Err(failed("missing retained value requires a nullable output"));
            }
            positions.append(None, 1, rows, context)?;
        }
    }
    if arrays.values.is_empty() {
        return defaults(dtype, rows, context);
    }
    let (arrays, _ownership) = arrays.into_parts();
    let array = ChunkedArray::try_new(arrays, dtype.clone())
        .map_err(vortex_error)?
        .into_array();
    let indices = match positions {
        Coordinates::Explicit(positions) => Some(super::native_relational_batch::take_indices(
            array.len(),
            rows,
            dtype.is_nullable(),
            context,
            |row| Ok(positions.values[row]),
        )?),
        Coordinates::Range(range) if range == (0..rows) => None,
        _ => {
            return Err(failed(
                "retained payload positions lost their source extent",
            ));
        }
    };
    take(
        &array,
        IndexInput::optional(indices.as_ref()),
        dtype,
        context,
    )
}

const CHECK_INTERVAL: usize = 1024;

fn check(row: usize, context: &NativeExecutionContext<'_>) -> Result<()> {
    if row.is_multiple_of(CHECK_INTERVAL) {
        context.check_cancelled()?;
    }
    Ok(())
}

pub(super) fn default_value(dtype: &DType) -> Result<Value<'static>> {
    if dtype.is_nullable() {
        return Ok(Value::Null);
    }
    Ok(match dtype {
        DType::Bool(_) => Value::Bool(false),
        DType::Utf8(_) => Value::Text("".into()),
        DType::Binary(_) => Value::Binary((&[][..]).into()),
        DType::Decimal(dtype, _) if crate::native_payload_schema::admitted_decimal(*dtype) => {
            Value::Decimal(0, *dtype)
        }
        DType::Extension(_) if crate::native_payload_schema::temporal_storage(dtype).is_some() => {
            Value::Int(0)
        }
        DType::Primitive(ptype, _) if ptype.is_signed_int() => Value::Int(0),
        DType::Primitive(ptype, _) if ptype.is_unsigned_int() => Value::UInt(0),
        DType::Primitive(PType::F16 | PType::F32 | PType::F64, _) => Value::Float(0.0),
        _ => return Err(failed("payload default requires a scalar leaf")),
    })
}

/// Output validity is distinct from the masks that govern input traversal.
/// Finish the nullability check after the same children and in the same
/// order as the retained copy, even when no output rows will escape.
enum OutputValidity {
    Required { all_present: bool },
    Retained(ReservedVec<bool>),
    Discarded,
}

impl OutputValidity {
    fn new<const RETAIN: bool>(
        dtype: &DType,
        len: usize,
        memory: &shardloom_exec::live_memory::LiveMemoryPool,
    ) -> Result<Self> {
        if !dtype.is_nullable() {
            return Ok(Self::Required { all_present: true });
        }
        if !RETAIN {
            return Ok(Self::Discarded);
        }
        let mut mask = ReservedVec::new(memory)?;
        mask.reserve(len)?;
        Ok(Self::Retained(mask))
    }

    fn push(&mut self, present: bool) {
        match self {
            Self::Required { all_present } => *all_present &= present,
            Self::Retained(mask) => mask.values.push(present),
            Self::Discarded => {}
        }
    }

    fn finish(&self, allocator: &HostAllocatorRef) -> Result<Validity> {
        let bits = match self {
            Self::Required { all_present: false } => {
                return Err(failed("null in a nonnullable nested payload"));
            }
            Self::Required { all_present: true } => return Ok(Validity::NonNullable),
            Self::Retained(mask) => mask.values.as_slice(),
            Self::Discarded => &[],
        };
        Ok(Validity::Array(result_batch::build_column(
            &DType::Bool(Nullability::NonNullable),
            bits.len(),
            allocator,
            |row| Ok(Value::Bool(bits[row])),
        )?))
    }
}

// The frozen recursive copier remains an independent test oracle.
#[cfg(all(test, feature = "vortex-write"))]
fn validity<const RETAIN: bool>(
    dtype: &DType,
    valid: &[bool],
    allocator: &HostAllocatorRef,
) -> Result<Validity> {
    if !dtype.is_nullable() {
        if valid.iter().any(|valid| !valid) {
            return Err(failed("null in a nonnullable nested payload"));
        }
        return Ok(Validity::NonNullable);
    }
    Ok(Validity::Array(result_batch::build_column(
        &DType::Bool(Nullability::NonNullable),
        if RETAIN { valid.len() } else { 0 },
        allocator,
        |row| Ok(Value::Bool(valid[row])),
    )?))
}

fn validated_leaf(dtype: &DType, allocator: &HostAllocatorRef) -> Result<ArrayRef> {
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| {
        counts.payload_recursive_typed_validation_columns += 1;
    });
    result_batch::build_column(dtype, 0, allocator, |_| default_value(dtype))
}

#[allow(clippy::too_many_arguments)] // One existing selected leaf and its admitted owners.
fn copy_leaf<const RETAIN: bool>(
    selected: Option<ArrayRef>,
    rows: Rows<'_>,
    dtype: &DType,
    copy: CopyState<'_>,
    context: &NativeExecutionContext<'_>,
    allocator: &HostAllocatorRef,
    execution: &mut vortex::array::ExecutionCtx,
) -> Result<ArrayRef> {
    // A complete eligible integer domain may share the source allocation.
    // A source with extra lifetime obligations, a slice, a mask or a foreign
    // allocation must still cross the ordinary checked copy boundary.
    if RETAIN
        && let Rows::All(len) = rows
        && let Some(source) = &selected
        && len == source.len()
        && let Some((integer, _)) = whole_integer(source, dtype, context, Some(allocator))
    {
        context.check_cancelled()?;
        return Ok(integer);
    }
    // Selection precedes leaf canonicalization: hidden or unselected
    // strings never become an owned part of the returned payload.
    let selected = selected
        .map(|array| {
            array
                .execute::<Columnar>(execution)
                .map(IntoArray::into_array)
                .map_err(vortex_error)
        })
        .transpose()?;
    if RETAIN
        && (copy.policy == CopyPolicy::PreserveUnobserved
            || context.float_policy() == shardloom_core::FloatPolicy::Extended)
        && matches!(
            dtype,
            DType::Primitive(PType::F16 | PType::F32 | PType::F64, _)
        )
        && let Some(selected) = &selected
    {
        return storage::copy(selected, rows, dtype, context, allocator);
    }
    // A complete observed leaf has the same copy obligations as any
    // other selected output field. Missing parents still require defaults.
    if RETAIN
        && let Some(column) = &selected
        && column.dtype() == dtype
        && column.len() == rows.len()
        && rows.all_present()
    {
        let (output, scalars) = copy_selected(column, dtype, execution, context, Some(allocator))?;
        copy.record_scalars(scalars)?;
        return Ok(output);
    }
    let numeric = selected
        .as_ref()
        .map(|column| selected_numeric(column, dtype, execution))
        .transpose()?
        .flatten();
    if !RETAIN
        && copy.policy == CopyPolicy::ValidateValues
        && rows.all_present()
        && let Some(selected) = &selected
        && validation::validate_typed_column(
            selected,
            dtype,
            rows.len(),
            numeric.as_ref(),
            execution,
            context,
        )?
    {
        // Selection, parent masks and field order belong to this
        // recursive owner. Reuse typed validation only after those
        // obligations have produced a complete observed leaf domain.
        // Missing coordinates still use the existing placeholder path.
        return validated_leaf(dtype, allocator);
    }
    let variable = selected
        .as_ref()
        .map(|array| result_batch::VariableValues::try_new(array, execution))
        .transpose()?
        .flatten();
    let value = |row: usize| {
        check(row, context)?;
        #[cfg(all(test, debug_assertions))]
        if !RETAIN {
            super::native_relational_observation::record(|counts| {
                counts.payload_validation_scalar_calls += 1;
            });
        }
        let value = if rows.at(row).is_none() {
            default_value(dtype)
        } else if let Some(numeric) = &numeric {
            numeric.stat_value(row).map(Value::from)
        } else if let Some(variable) = &variable {
            variable.value(row)
        } else {
            result_batch::scalar_value(selected.as_ref().expect("selected leaf"), row, execution)
        }?;
        copy.record_scalars(1)?;
        Ok(value)
    };
    if RETAIN {
        result_batch::build_column(dtype, rows.len(), allocator, value)
    } else {
        result_batch::build_column_prefix_with_float_policy(
            dtype,
            rows.len(),
            0,
            allocator,
            context.float_policy(),
            value,
        )
    }
}
