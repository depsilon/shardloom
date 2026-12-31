//! Native key owners shared by relational matching. Numeric execution reuses
//! the existing original-width owner; variable bytes keep native dictionary domains.
//! Equality normalizes floating identity under the immutable session policy.

#[cfg(test)]
#[path = "native_relational_demand_hash_tests.rs"]
mod demand_hash_tests;
#[cfg(test)]
#[path = "native_relational_nested_keys_tests.rs"]
mod nested_tests;
#[cfg(test)]
#[path = "native_relational_order_domain_tests.rs"]
mod order_domain_tests;
#[cfg(test)]
#[path = "native_relational_typed_keys_tests.rs"]
mod typed_tests;
#[cfg(test)]
#[path = "native_relational_value_preparation_tests.rs"]
mod value_preparation_tests;

#[cfg(test)]
#[path = "native_relational_uuid_keys_tests.rs"]
mod uuid_tests;

#[path = "native_relational_nested_keys.rs"]
mod nested;

#[path = "native_relational_key_cache.rs"]
mod cache;
pub(super) use cache::{BatchIdentities, IntegerGroups, KeyLookupCache};

#[path = "native_relational_key_view.rs"]
mod key_view;
pub(super) use key_view::{KeyView, SegmentedKeys};

#[path = "native_relational_selected_dictionary.rs"]
mod selected_dictionary;

#[path = "native_relational_chunked_dictionary.rs"]
mod chunked_dictionary;

#[path = "native_relational_borrowed_keys.rs"]
mod borrowed;

#[path = "native_relational_variable_domain.rs"]
mod variable_domain;
pub(super) use variable_domain::VariableDomain;

use super::{
    AggregateDistinctValue, NativeNumericOwner, compound_count_partial,
    native_numeric_owner::{BoundNumericCell, BoundNumericColumn},
    vortex_error,
};
use shardloom_core::{FloatPolicy, Result, ShardLoomError, float_policy::float_key_bits};
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::{cmp::Ordering, hash::Hasher as _};
use vortex::{
    array::{
        ArrayRef, ExecutionCtx,
        arrays::{
            BoolArray, Chunked, Dict, PrimitiveArray, VarBinViewArray, bool::BoolArrayExt as _,
            dict::DictArraySlotsExt as _, varbinview::VarBinViewArrayExt as _,
        },
        dtype::{DType, DecimalDType, NativeDecimalType, PType},
        scalar::DecimalValue,
    },
    buffer::ByteBuffer,
    mask::Mask,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Cell {
    Null,
    NegativeInteger(i64),
    NonnegativeInteger(u64),
    Float(u64),
    Boolean(bool),
    Utf8(ByteBuffer),
    Binary(ByteBuffer),
    Decimal(i128, DecimalDType),
    Date(i32),
    Timestamp(i64),
    Temporal(i64),
    Uuid([u8; 16]),
}

pub(super) enum KeyColumn {
    Null(usize),
    Numeric(NativeNumericOwner),
    Boolean {
        values: BoolArray,
        valid: Mask,
    },
    Variable(VariableColumn),
    Decimal(DecimalColumn),
    Uuid(crate::native_uuid::Values),
    Date(NativeNumericOwner),
    Timestamp(NativeNumericOwner),
    Temporal {
        values: NativeNumericOwner,
        dtype: shardloom_core::temporal::TemporalDType,
    },
    Nested(Box<nested::Column>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Preparation {
    Values,
    Hash,
    HashOnDemand,
}

/// Use one original-width binding for a complete directory probe batch.
#[inline]
pub(super) fn ordinal(column: BoundNumericColumn<'_>, row: usize) -> Result<Option<i128>> {
    match column.exact_at(row)? {
        Some(BoundNumericCell::Integer(n)) => Ok(Some(n)),
        None => Ok(None),
        Some(BoundNumericCell::Float(_)) => Err(super::native_relational_batch::failed(
            "integer membership changed key type",
        )),
    }
}

/// A NULL code and a code pointing at a NULL label share a slot. Check
/// only the current row so a preceding key can still short-circuit it.
#[inline]
pub(super) fn dictionary_position(
    value: Option<i128>,
    domain: usize,
    valid: &Mask,
) -> Result<Option<usize>> {
    checked_position(value, domain.min(valid.len()), Some(valid))
}

/// Bind the extent and validity once for an entire code stream. Validate
/// positions on arrival so the first bad code cannot overtake a consumer
/// error, and a NULL code never reads the corresponding physical value.
pub(super) fn visit_dictionary_positions(
    codes: &NativeNumericOwner,
    domain: usize,
    valid: &Mask,
    cancellation: &CancellationToken,
    mut visit: impl FnMut(usize, Option<usize>) -> Result<()>,
) -> Result<()> {
    let limit = domain.min(valid.len());
    let validity = (!valid.all_true()).then_some(valid);
    codes.visit_integer(|row, value| {
        if row.is_multiple_of(1024) {
            cancellation.check()?;
        }
        visit(row, checked_position(value, limit, validity)?)
    })
}

#[inline]
fn checked_position(
    value: Option<i128>,
    limit: usize,
    valid: Option<&Mask>,
) -> Result<Option<usize>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let code = usize::try_from(value).map_err(vortex_error)?;
    if code >= limit {
        return Err(failed("dictionary code exceeds its value domain"));
    }
    Ok(valid.is_none_or(|mask| mask.value(code)).then_some(code))
}

pub(super) struct VariableColumn {
    values: VariableDomain,
    valid: Mask,
    codes: Option<NativeNumericOwner>,
    hashes: VariableHashing,
    rows: usize,
    binary: bool,
}

struct VariableHashes {
    values: Vec<u64>,
    _ownership: MemoryLease,
}

enum VariableHashing {
    Unavailable {
        // Values-only preparation may compose a selection into its children.
        // Keep the opaque parent in the existing non-hashing state rather than
        // enlarge every key owner, including unrelated numeric/window keys.
        _selected_source: Option<ArrayRef>,
    },
    Prepared(VariableHashes),
    OnDemand,
}

impl VariableHashes {
    fn new(domain_len: usize, memory: &LiveMemoryPool) -> Result<Self> {
        let bytes = domain_len
            .checked_mul(size_of::<u64>())
            .and_then(|bytes| u64::try_from(bytes).ok())
            .ok_or_else(|| failed("text hash capacity overflow"))?;
        let ownership = memory.reserve(bytes)?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.variable_hash_slot_bytes += bytes;
        });
        Ok(Self {
            values: Vec::new(),
            _ownership: ownership,
        })
    }
}

pub(super) struct DecimalColumn {
    values: crate::native_provider_memory::decimal::Leaf,
    valid: Mask,
    dtype: DecimalDType,
}

impl KeyColumn {
    #[cfg(test)]
    pub(super) fn new(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        Self::new_with_float_policy(array, context, memory, cancellation, FloatPolicy::Strict)
    }

    pub(super) fn new_with_float_policy(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        Self::prepare(
            array,
            context,
            memory,
            cancellation,
            Preparation::Hash,
            float_policy,
        )
    }

    #[cfg(test)]
    pub(super) fn values(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        Self::values_with_float_policy(array, context, memory, cancellation, FloatPolicy::Strict)
    }

    pub(super) fn values_with_float_policy(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        Self::prepare(
            array,
            context,
            memory,
            cancellation,
            Preparation::Values,
            float_policy,
        )
    }

    /// Membership consults its exact identity cache before requesting a hash.
    /// Flat text/binary domains still validate completely during preparation;
    /// other key families keep their established eager preparation.
    #[cfg(test)]
    pub(super) fn for_membership(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        Self::for_membership_with_float_policy(
            array,
            context,
            memory,
            cancellation,
            FloatPolicy::Strict,
        )
    }

    pub(super) fn for_membership_with_float_policy(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        Self::prepare(
            array,
            context,
            memory,
            cancellation,
            Preparation::HashOnDemand,
            float_policy,
        )
    }

    pub(super) fn prepare(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        purpose: Preparation,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        // A demand hash still validates the complete text or binary domain.
        // Non-flat key owners retain their original preparation contract.
        let purpose = match purpose {
            Preparation::HashOnDemand
                if !matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_)) =>
            {
                Preparation::Hash
            }
            other => other,
        };
        let schema = if super::native_payload::is_nested(array.dtype()) {
            Some(crate::native_payload_schema::reserve_metadata(
                array.dtype(),
                (memory, cancellation),
            )?)
        } else {
            None
        };
        Self::new_inner(
            array,
            context,
            memory,
            cancellation,
            schema,
            purpose,
            float_policy,
        )
    }

    fn new_inner(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        schema: Option<MemoryLease>,
        purpose: Preparation,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        Self::begin_preparation(cancellation)?;
        if nested::is_container(array.dtype()) {
            let column = Self::Nested(Box::new(nested::Column::new(
                array,
                context,
                memory,
                cancellation,
                schema,
                purpose,
                float_policy,
            )?));
            cancellation.check()?;
            return Ok(column);
        }
        Self::bind_leaf(array, context, memory, cancellation, purpose, float_policy)
    }

    fn begin_preparation(cancellation: &CancellationToken) -> Result<()> {
        cancellation.check()?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.key_columns += 1);
        Ok(())
    }

    fn bind_leaf(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        purpose: Preparation,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        let column = match array.dtype() {
            DType::Null => Self::Null(array.len()),
            DType::Primitive(..) => Self::Numeric(numeric_owner(array, context, float_policy)?),
            DType::Bool(_) => {
                let values = array
                    .clone()
                    .execute::<BoolArray>(context)
                    .map_err(vortex_error)?;
                if values.dtype() != array.dtype() || values.len() != array.len() {
                    return Err(failed("boolean execution changed dtype or row count"));
                }
                let valid = values
                    .validity()
                    .map_err(vortex_error)?
                    .execute_mask(values.len(), context)
                    .map_err(vortex_error)?;
                Self::Boolean { values, valid }
            }
            DType::Utf8(_) | DType::Binary(_) => Self::Variable(VariableColumn::new(
                array,
                context,
                memory,
                cancellation,
                purpose,
            )?),
            DType::Decimal(dtype, _) if crate::native_payload_schema::admitted_decimal(*dtype) => {
                Self::Decimal(DecimalColumn::new(
                    array,
                    *dtype,
                    context,
                    memory,
                    cancellation,
                )?)
            }
            DType::Extension(_) if crate::native_uuid::is_uuid(array.dtype()) => {
                Self::Uuid(crate::native_uuid::Values::new(array, context)?)
            }
            DType::Extension(_) => {
                let dtype =
                    crate::native_temporal::temporal_dtype(array.dtype()).ok_or_else(|| {
                        failed("temporal key requires admitted logical unit and timezone metadata")
                    })?;
                let storage = super::result_batch::scalar_storage(array, context)?;
                if storage.len() != array.len() {
                    return Err(failed("temporal execution changed row count"));
                }
                let values = numeric_owner(&storage, context, float_policy)?;
                Self::temporal(values, dtype)
            }
            _ => {
                return Err(failed(
                    "key requires integer, finite float, boolean, UTF8, binary, admitted Decimal128, Date32 or timezone-free TimestampMicros dtype",
                ));
            }
        };
        cancellation.check()?;
        Ok(column)
    }

    fn temporal(
        values: NativeNumericOwner,
        dtype: shardloom_core::temporal::TemporalDType,
    ) -> Self {
        match dtype.kind() {
            shardloom_core::temporal::TemporalKind::Date32 => Self::Date(values),
            shardloom_core::temporal::TemporalKind::Timestamp {
                unit: shardloom_core::temporal::TemporalUnit::Microseconds,
                timezone: None,
            } => Self::Timestamp(values),
            _ => Self::Temporal { values, dtype },
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Null(rows) => *rows,
            Self::Numeric(values)
            | Self::Date(values)
            | Self::Timestamp(values)
            | Self::Temporal { values, .. } => values.len(),
            Self::Boolean { values, .. } => values.len(),
            Self::Variable(values) => values.rows,
            Self::Decimal(values) => values.values.len(),
            Self::Uuid(values) => values.len(),
            Self::Nested(values) => values.len(),
        }
    }

    /// The array's bound type and physical storage admit every value after
    /// checking row bounds. Codes, raw offsets, floats and nested children
    /// retain their ordered checks, as do time-of-day and date64 values.
    pub(super) fn validated_storage(&self) -> bool {
        match self {
            Self::Null(_) => true,
            Self::Boolean { values, valid } => values.len() == valid.len(),
            Self::Numeric(values) => values.is_integer(),
            Self::Date(values) => values.ptype() == PType::I32,
            Self::Timestamp(values) => values.ptype() == PType::I64,
            Self::Temporal { values, dtype } => {
                crate::native_temporal::unrestricted_storage(dtype) == Some(values.ptype())
            }
            Self::Variable(column) if column.codes.is_none() => {
                column.values.views().is_some_and(|values| {
                    values.len() == column.rows
                        && VariableColumn::resident_domain(values, &column.valid, column.binary)
                })
            }
            _ => false,
        }
    }

    /// A complete physical mask establishes presence. It says nothing about
    /// value validity. In particular, it cannot validate a float or code.
    pub(super) fn all_present(&self) -> bool {
        match self {
            Self::Numeric(values)
            | Self::Date(values)
            | Self::Timestamp(values)
            | Self::Temporal { values, .. } => values.all_valid(),
            Self::Boolean { values, valid } => values.len() == valid.len() && valid.all_true(),
            Self::Variable(column) if column.codes.is_none() => {
                column.valid.len() == column.rows
                    && column.values.len() == column.rows
                    && column.valid.all_true()
            }
            Self::Decimal(column) => column.valid.len() == self.len() && column.valid.all_true(),
            _ => false,
        }
    }

    /// Metadata proof only: after complete value validation, matching flat
    /// domains cannot introduce a comparison error for in-bounds rows. Nested
    /// and mixed domains retain their original fallible comparison sequence.
    pub(super) fn same_flat_order_domain(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null(_), Self::Null(_))
            | (Self::Boolean { .. }, Self::Boolean { .. })
            | (Self::Uuid(_), Self::Uuid(_)) => true,
            (Self::Numeric(left), Self::Numeric(right))
            | (Self::Date(left), Self::Date(right))
            | (Self::Timestamp(left), Self::Timestamp(right)) => {
                left.ptype() == right.ptype() && left.float_policy() == right.float_policy()
            }
            (Self::Variable(left), Self::Variable(right)) => left.binary == right.binary,
            (Self::Decimal(left), Self::Decimal(right)) => left.dtype == right.dtype,
            (
                Self::Temporal {
                    values: left,
                    dtype: left_dtype,
                },
                Self::Temporal {
                    values: right,
                    dtype: right_dtype,
                },
            ) => {
                left_dtype == right_dtype
                    && left.ptype() == right.ptype()
                    && left.float_policy() == right.float_policy()
            }
            _ => false,
        }
    }

    pub(super) fn is_nested(&self) -> bool {
        matches!(self, Self::Nested(_))
    }

    pub(super) fn prefers_unsigned_predicate(&self) -> bool {
        matches!(
            self,
            Self::Numeric(values)
                if matches!(
                    values.ptype(),
                    PType::U8 | PType::U16 | PType::U32 | PType::U64
                )
        )
    }

    /// Match the same integer domains as the numeric hash and comparison.
    /// In particular, never round a float toward a nearby sequence entry.
    pub(super) fn exact_i64(&self, row: usize) -> Result<Option<i64>> {
        if !matches!(self, Self::Numeric(_)) {
            return Ok(None);
        }
        Ok(match self.cell(row)? {
            Cell::NegativeInteger(value) => Some(value),
            Cell::NonnegativeInteger(value) => i64::try_from(value).ok(),
            Cell::Float(bits) => exact_float_integer(f64::from_bits(bits))
                .and_then(|value| i64::try_from(value).ok()),
            _ => None,
        })
    }

    pub(super) fn cell(&self, row: usize) -> Result<Cell> {
        if row >= self.len() {
            return Err(failed("row index exceeds key owner"));
        }
        match self {
            Self::Null(_) => Ok(Cell::Null),
            Self::Numeric(values) => {
                #[cfg(all(test, debug_assertions))]
                if values.is_integer() {
                    super::native_relational_observation::record(|counts| {
                        counts.integer_key_cells += 1;
                    });
                }
                normalize_numeric(&values.distinct_value(row)?, values.float_policy())
            }
            Self::Boolean { values, valid } => Ok(if valid.value(row) {
                Cell::Boolean(values.bit_buffer_view().value(row))
            } else {
                Cell::Null
            }),
            Self::Variable(values) => values.index(row)?.map_or(Ok(Cell::Null), |index| {
                let bytes = values.values.bytes_at(index)?;
                Ok(if values.binary {
                    Cell::Binary(bytes)
                } else {
                    Cell::Utf8(bytes)
                })
            }),
            Self::Decimal(values) => values.cell(row),
            Self::Uuid(values) => Ok(values.value(row)?.map_or(Cell::Null, Cell::Uuid)),
            Self::Date(values) => Ok(match temporal_value(values, row)? {
                None => Cell::Null,
                Some(value) => Cell::Date(i32::try_from(value).map_err(vortex_error)?),
            }),
            Self::Timestamp(values) => {
                Ok(temporal_value(values, row)?.map_or(Cell::Null, Cell::Timestamp))
            }
            Self::Temporal { values, dtype } => {
                if let Some(value) = temporal_value(values, row)? {
                    dtype.validate_value(value)?;
                    Ok(Cell::Temporal(value))
                } else {
                    Ok(Cell::Null)
                }
            }
            Self::Nested(_) => Err(failed(
                "nested keys require native comparison or selection, not a scalar cell",
            )),
        }
    }

    /// Scalar arithmetic and selected values preserve the sign of floating
    /// zero. Hash/equality keys use the normalized representation in `cell`.
    pub(super) fn raw_cell(&self, row: usize) -> Result<Cell> {
        if row >= self.len() {
            return Err(failed("row index exceeds scalar owner"));
        }
        if let Self::Numeric(values) = self {
            let value = values.distinct_value(row)?;
            if let AggregateDistinctValue::Float64Bits(bits) = value {
                validate_float_scalar(f64::from_bits(bits), values.float_policy())?;
                return Ok(Cell::Float(bits));
            }
            return normalize_numeric(&value, values.float_policy());
        }
        self.cell(row)
    }

    /// Classification precedes strict arithmetic/key admission. Bounds and NULL
    /// validity still come from the same owner; absent payload bits stay unread.
    pub(super) fn classification_value(&self, row: usize) -> Result<Option<f64>> {
        match self {
            Self::Numeric(values)
                if matches!(values.ptype(), PType::F16 | PType::F32 | PType::F64) =>
            {
                values.numeric_value(row)
            }
            Self::Null(rows) if row < *rows => Ok(None),
            _ => Err(failed(
                "floating classification requires an in-bounds Float16, Float32 or Float64 value",
            )),
        }
    }

    /// Native text comparisons borrow their domain bytes. Numeric keys widen
    /// only in registers, with exact integer signedness and normalized zero.
    /// Nulls sort first here; the bound operator owns its requested null order.
    pub(super) fn compare_at(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
    ) -> Result<Ordering> {
        if row >= self.len() || other_row >= other.len() {
            return Err(failed("comparison row index exceeds key owner"));
        }
        if let (Self::Nested(left), Self::Nested(right)) = (self, other) {
            return left.compare_at(row, right, other_row);
        }
        if let (Self::Variable(left), Self::Variable(right)) = (self, other)
            && left.binary == right.binary
        {
            return Ok(match (left.index(row)?, right.index(other_row)?) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Less,
                (Some(_), None) => Ordering::Greater,
                (Some(left_row), Some(right_row)) => left
                    .values
                    .borrowed_bytes(left_row)?
                    .cmp(right.values.borrowed_bytes(right_row)?),
            });
        }
        compare_cells(&self.cell(row)?, &other.cell(other_row)?)
    }

    fn check_null_row(&self, row: usize) -> Result<()> {
        if row >= self.len() {
            return Err(failed("null-check row index exceeds key owner"));
        }
        Ok(())
    }

    pub(super) fn is_null(&self, row: usize) -> Result<bool> {
        self.check_null_row(row)?;
        Ok(match self {
            Self::Null(_) => true,
            Self::Numeric(values)
            | Self::Date(values)
            | Self::Timestamp(values)
            | Self::Temporal { values, .. } => values.is_null(row)?,
            Self::Boolean { valid, .. } => !valid.value(row),
            Self::Variable(values) => values.index(row)?.is_none(),
            Self::Decimal(values) => !values.valid.value(row),
            Self::Uuid(values) => values.value(row)?.is_none(),
            Self::Nested(values) => values.is_null(row)?,
        })
    }

    pub(super) fn equals_at(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        // In both domains the resolved position/value already carries
        // validity. Do not read the code or native scalar again to compare.
        match (self, other) {
            (Self::Variable(left), Self::Variable(right)) if left.binary == right.binary => {
                self.check_null_row(row)?;
                let a = left.index(row)?;
                other.check_null_row(other_row)?;
                return Ok(match (a, right.index(other_row)?) {
                    (Some(a), Some(b)) => {
                        left.values.borrowed_bytes(a)? == right.values.borrowed_bytes(b)?
                    }
                    (None, None) => nulls_equal,
                    _ => false,
                });
            }
            (Self::Numeric(left), Self::Numeric(right))
                if left.is_integer() && right.is_integer() =>
            {
                self.check_null_row(row)?;
                other.check_null_row(other_row)?;
                let a = left.integer_ordinal(row)?;
                let b = right.integer_ordinal(other_row)?;
                return Ok((nulls_equal || a.is_some()) && a == b);
            }
            _ => {}
        }
        let nulls = (self.is_null(row)?, other.is_null(other_row)?);
        if nulls.0 || nulls.1 {
            return Ok(nulls_equal && nulls.0 && nulls.1);
        }
        Ok(self.compare_at(row, other, other_row)? == Ordering::Equal)
    }

    /// Validate every observed key value without constructing a discarded hash.
    /// Unlike comparison with itself, nested validation visits all non-null
    /// children, including children after an earlier unequal sort component.
    pub(super) fn validate_at(&self, row: usize) -> Result<()> {
        self.validate_non_null_at(row).map(|_| ())
    }

    /// Validate the complete observed key and return whether it is non-null.
    /// Selectors need admission and validity, never the discarded hash.
    pub(super) fn validate_non_null_at(&self, row: usize) -> Result<bool> {
        if row >= self.len() {
            return Err(failed("hash row index exceeds key owner"));
        }
        match self {
            Self::Nested(values) => {
                values.validate_at(row)?;
                Ok(!values.is_null(row)?)
            }
            Self::Variable(values) => {
                let Some(index) = values.index(row)? else {
                    return Ok(false);
                };
                values.values.validate_at(index, values.binary)?;
                Ok(true)
            }
            _ => Ok(!matches!(self.cell(row)?, Cell::Null)),
        }
    }

    /// A hash is only a candidate lookup. Callers must compare complete cells.
    /// Equal numeric values hash identically without rounding integer domains.
    pub(super) fn hash_into(&self, row: usize, hash: &mut rustc_hash::FxHasher) -> Result<bool> {
        if row >= self.len() {
            return Err(failed("hash row index exceeds key owner"));
        }
        if let Self::Nested(values) = self {
            return values.hash_into(row, hash);
        }
        if let Self::Variable(values) = self {
            if let Some(index) = values.index(row)? {
                let value_hash = match &values.hashes {
                    VariableHashing::Prepared(hashes) => hashes.values[index],
                    VariableHashing::OnDemand => {
                        let bytes = values.values.borrowed_bytes(index)?;
                        #[cfg(all(test, debug_assertions))]
                        super::native_relational_observation::record(|counts| {
                            counts.variable_hash_values += 1;
                            counts.variable_hash_bytes += bytes.len() as u64;
                            counts.variable_hash_on_demand_values += 1;
                        });
                        compound_count_partial::string_hash(bytes)
                    }
                    VariableHashing::Unavailable { .. } => {
                        return Err(failed("value-only text owner has no admitted hash state"));
                    }
                };
                hash.write_u8(if values.binary { 6 } else { 5 });
                hash.write_u64(value_hash);
                return Ok(true);
            }
            hash.write_u8(0);
            return Ok(false);
        }
        if let Self::Numeric(values) = self
            && values.is_integer()
        {
            let Some(integer) = values.integer_ordinal(row)? else {
                hash.write_u8(0);
                return Ok(false);
            };
            hash_integer(integer, hash);
            return Ok(true);
        }
        match self.cell(row)? {
            Cell::Null => {
                hash.write_u8(0);
                return Ok(false);
            }
            Cell::NegativeInteger(_) | Cell::NonnegativeInteger(_) => {
                unreachable!("integer owners handled above")
            }
            Cell::Float(bits) => {
                if let Some(integer) = exact_float_integer(f64::from_bits(bits)) {
                    hash_integer(integer, hash);
                } else {
                    hash.write_u8(3);
                    hash.write_u64(bits);
                }
            }
            Cell::Boolean(value) => {
                hash.write_u8(4);
                hash.write_u8(u8::from(value));
            }
            Cell::Utf8(_) | Cell::Binary(_) => unreachable!("variable owner handled above"),
            Cell::Decimal(value, dtype) => {
                hash.write_u8(7);
                hash.write_u8(dtype.precision());
                hash.write_i8(dtype.scale());
                hash.write_i128(value);
            }
            Cell::Date(value) => {
                hash.write_u8(8);
                hash.write_i32(value);
            }
            Cell::Timestamp(value) => {
                hash.write_u8(9);
                hash.write_i64(value);
            }
            Cell::Temporal(value) => {
                hash.write_u8(10);
                hash.write_i64(value);
            }
            Cell::Uuid(value) => {
                hash.write_u8(11);
                hash.write(&value);
            }
        }
        Ok(true)
    }

    /// Unary identity inside a nested key. Strict sessions retain their existing
    /// bit identity; extended sessions use the same floating equivalence as
    /// relational keys. Self-delimiting leaves avoid repeated subtree sizing.
    pub(super) fn write_exact_key(
        &self,
        row: usize,
        output: &mut impl std::fmt::Write,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        if let Self::Nested(values) = self {
            return values.write_exact_key(row, output);
        }
        self.write_leaf_key(self.raw_cell(row)?, output, cancellation)
    }

    /// Flat GROUP BY identity. Use relational floating equality for both
    /// signed zeros without changing strict nested equality.
    pub(super) fn write_group_key(
        &self,
        row: usize,
        output: &mut impl std::fmt::Write,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        self.write_leaf_key(self.cell(row)?, output, cancellation)
    }

    fn write_leaf_key(
        &self,
        cell: Cell,
        output: &mut impl std::fmt::Write,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        match cell {
            Cell::Null => output.write_str("n;"),
            Cell::NegativeInteger(value) => write!(output, "i{value};"),
            Cell::NonnegativeInteger(value) => {
                let signed = matches!(self, Self::Numeric(owner) if owner.ptype().is_signed_int());
                write!(output, "{}{value};", if signed { 'i' } else { 'u' })
            }
            Cell::Float(bits) => {
                let bits = if matches!(self, Self::Numeric(owner) if owner.float_policy() == FloatPolicy::Extended) {
                    float_key_bits(f64::from_bits(bits))
                } else {
                    bits
                };
                write!(output, "f{bits:016x};")
            }
            Cell::Boolean(value) => write!(output, "b{};", u8::from(value)),
            Cell::Utf8(value) => {
                let value = std::str::from_utf8(value.as_slice()).map_err(vortex_error)?;
                write!(output, "s{}:", value.len()).map_err(vortex_error)?;
                let mut start = 0;
                while start < value.len() {
                    cancellation.check()?;
                    let mut end = start.saturating_add(4096).min(value.len());
                    while !value.is_char_boundary(end) {
                        end -= 1;
                    }
                    output.write_str(&value[start..end]).map_err(vortex_error)?;
                    start = end;
                }
                Ok(())
            }
            Cell::Binary(value) => {
                write!(output, "x{}:", value.len()).map_err(vortex_error)?;
                for (index, byte) in value.as_slice().iter().enumerate() {
                    if index.is_multiple_of(1024) {
                        cancellation.check()?;
                    }
                    write!(output, "{byte:02x}").map_err(vortex_error)?;
                }
                Ok(())
            }
            Cell::Decimal(value, dtype) => {
                write!(output, "d{},{}:{value};", dtype.precision(), dtype.scale())
            }
            Cell::Date(value) => write!(output, "D{value};"),
            Cell::Timestamp(value) => write!(output, "T{value};"),
            Cell::Temporal(value) => write!(output, "t{value};"),
            Cell::Uuid(value) => write!(output, "U{:032x};", u128::from_be_bytes(value)),
        }
        .map_err(vortex_error)
    }
}

/// Ordered native keys share one policy for signed zero and NaNs.
pub(super) fn compare_float_keys(left: f64, right: f64) -> Ordering {
    let left = f64::from_bits(float_key_bits(left));
    let right = f64::from_bits(float_key_bits(right));
    left.total_cmp(&right)
}

/// Numeric predicates can compare different decimal scales. Hash keys
/// retain their declared dtype and therefore require a stricter comparison.
pub(super) fn compare_numeric_cells(left: &Cell, right: &Cell) -> Result<Ordering> {
    use Cell::{Decimal, NegativeInteger, NonnegativeInteger};
    let decimal_order = |a, sa: i8, b, sb: i8| {
        shardloom_core::expression::decimal_order(a, i32::from(sa), b, i32::from(sb))
    };
    Ok(match (left, right) {
        (Decimal(a, ad), Decimal(b, bd)) => decimal_order(*a, ad.scale(), *b, bd.scale()),
        (Decimal(a, ad), NegativeInteger(b)) => decimal_order(*a, ad.scale(), i128::from(*b), 0),
        (Decimal(a, ad), NonnegativeInteger(b)) => decimal_order(*a, ad.scale(), i128::from(*b), 0),
        (NegativeInteger(a), Decimal(b, bd)) => decimal_order(i128::from(*a), 0, *b, bd.scale()),
        (NonnegativeInteger(a), Decimal(b, bd)) => decimal_order(i128::from(*a), 0, *b, bd.scale()),
        _ => return compare_cells(left, right),
    })
}

pub(super) fn compare_cells(left: &Cell, right: &Cell) -> Result<Ordering> {
    use Cell::{
        Binary, Boolean, Date, Decimal, Float, NegativeInteger, NonnegativeInteger, Null, Temporal,
        Timestamp, Utf8, Uuid,
    };
    Ok(match (left, right) {
        (Null, Null) => Ordering::Equal,
        (Null, _) | (NegativeInteger(_), NonnegativeInteger(_)) => Ordering::Less,
        (_, Null) | (NonnegativeInteger(_), NegativeInteger(_)) => Ordering::Greater,
        (NegativeInteger(left), NegativeInteger(right))
        | (Timestamp(left), Timestamp(right))
        | (Temporal(left), Temporal(right)) => left.cmp(right),
        (NonnegativeInteger(left), NonnegativeInteger(right)) => left.cmp(right),
        (NegativeInteger(left), Float(right)) => {
            integer_float_order(i128::from(*left), f64::from_bits(*right))
        }
        (NonnegativeInteger(left), Float(right)) => {
            integer_float_order(i128::from(*left), f64::from_bits(*right))
        }
        (Float(left), NegativeInteger(right)) => {
            integer_float_order(i128::from(*right), f64::from_bits(*left)).reverse()
        }
        (Float(left), NonnegativeInteger(right)) => {
            integer_float_order(i128::from(*right), f64::from_bits(*left)).reverse()
        }
        (Float(left), Float(right)) => {
            compare_float_keys(f64::from_bits(*left), f64::from_bits(*right))
        }
        (Boolean(left), Boolean(right)) => left.cmp(right),
        (Utf8(left), Utf8(right)) | (Binary(left), Binary(right)) => {
            left.as_slice().cmp(right.as_slice())
        }
        (Decimal(left, left_dtype), Decimal(right, right_dtype)) if left_dtype == right_dtype => {
            left.cmp(right)
        }
        (Date(left), Date(right)) => left.cmp(right),
        (Uuid(left), Uuid(right)) => left.cmp(right),
        _ => {
            return Err(failed(
                "incompatible relational key types require an explicit cast",
            ));
        }
    })
}

/// Reuse the exact value when a probe also needs its integer payload.
/// Keep the same tagged hash as the ordinary one-column key.
pub(super) fn signed_key_hash(key: i64) -> u64 {
    let mut hash = rustc_hash::FxHasher::default();
    hash_integer(i128::from(key), &mut hash);
    hash.finish()
}

// Both native integer widths and exactly integral floats share this
// encoding. In particular, -1 and u64::MAX must retain different tags.
fn hash_integer(integer: i128, hash: &mut rustc_hash::FxHasher) {
    if integer < 0 {
        hash.write_u8(1);
        hash.write_i64(i64::try_from(integer).expect("bounded negative integer"));
    } else {
        hash.write_u8(2);
        hash.write_u64(u64::try_from(integer).expect("bounded nonnegative integer"));
    }
}

const MIN_INTEGER_FLOAT: f64 = -9_223_372_036_854_775_808.0;
const PAST_MAX_INTEGER_FLOAT: f64 = 18_446_744_073_709_551_616.0;

#[allow(clippy::cast_possible_truncation)] // Integral and within the complete i64/u64 domain.
fn exact_float_integer(value: f64) -> Option<i128> {
    if !(MIN_INTEGER_FLOAT..PAST_MAX_INTEGER_FLOAT).contains(&value) || value.fract() != 0.0 {
        return None;
    }
    Some(value as i128)
}

#[allow(clippy::cast_possible_truncation)] // Compare the bounded integer part, then the exact fractional sign.
fn integer_float_order(integer: i128, value: f64) -> Ordering {
    // Values have already passed the owner's admission. Never cast a special
    // value into an integer endpoint; all NaNs sort above positive infinity.
    if value.is_nan() {
        return Ordering::Less;
    }
    if value < MIN_INTEGER_FLOAT {
        return Ordering::Greater;
    }
    if value >= PAST_MAX_INTEGER_FLOAT {
        return Ordering::Less;
    }
    let order = integer.cmp(&(value as i128));
    if order != Ordering::Equal || value.fract() == 0.0 {
        order
    } else if value > 0.0 {
        Ordering::Less
    } else {
        Ordering::Greater
    }
}

fn numeric_owner(
    array: &ArrayRef,
    context: &mut ExecutionCtx,
    float_policy: FloatPolicy,
) -> Result<NativeNumericOwner> {
    let values = array
        .clone()
        .execute::<PrimitiveArray>(context)
        .map_err(vortex_error)?;
    if values.dtype() != array.dtype() || values.len() != array.len() {
        return Err(failed("numeric execution changed dtype or row count"));
    }
    NativeNumericOwner::new_with_float_policy(values, context, float_policy)
}

fn temporal_value(values: &NativeNumericOwner, row: usize) -> Result<Option<i64>> {
    match values.distinct_value(row)? {
        AggregateDistinctValue::Null => Ok(None),
        AggregateDistinctValue::Int64(value) => Ok(Some(value)),
        _ => Err(failed("temporal storage returned a non-signed integer key")),
    }
}

impl DecimalColumn {
    fn new(
        array: &ArrayRef,
        dtype: DecimalDType,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let values = super::native_payload::decimal_key(array, context, memory, cancellation)?;
        if values.dtype() != array.dtype() || values.len() != array.len() {
            return Err(failed("decimal execution changed dtype or row count"));
        }
        let valid = values
            .validity()
            .map_err(vortex_error)?
            .execute_mask(values.len(), context)
            .map_err(vortex_error)?;
        Ok(Self {
            values,
            valid,
            dtype,
        })
    }

    pub(super) fn validity(&self) -> &Mask {
        &self.valid
    }

    #[inline]
    fn max_magnitude(&self) -> u128 {
        // Decimal keys are admitted only through precision 38. Reuse the
        // provider's exact inclusive bound for scalar and predicate reads.
        i128::MAX_BY_PRECISION[usize::from(self.dtype.precision())].unsigned_abs()
    }

    #[inline]
    pub(super) fn coefficient(value: DecimalValue, max_magnitude: u128) -> Result<i128> {
        let value = value
            .cast::<i128>()
            .ok_or_else(|| failed("decimal key exceeds signed 128-bit storage"))?;
        if value.unsigned_abs() > max_magnitude {
            return Err(failed("decimal key exceeds its declared precision"));
        }
        Ok(value)
    }

    fn cell(&self, row: usize) -> Result<Cell> {
        if !self.valid.value(row) {
            return Ok(Cell::Null);
        }
        let value = self.values.coefficient_at(row).map_err(vortex_error)?;
        let max_magnitude = self.max_magnitude();
        Ok(Cell::Decimal(
            Self::coefficient(value, max_magnitude)?,
            self.dtype,
        ))
    }

    /// A consumer may borrow a typed view for the lifetime of this key.
    /// It still owns ordered precision and validity checks on visited rows.
    pub(super) fn storage(&self) -> &crate::native_provider_memory::decimal::Leaf {
        &self.values
    }

    pub(super) fn maximum_coefficient(&self, source: DecimalDType) -> Option<u128> {
        (self.dtype == source).then(|| self.max_magnitude())
    }

    /// Preserve the scalar accessor's first error and skip null storage.
    /// A stricter caller bound can end a run early. Return the first
    /// unconsumed, validated coefficient for the ordered accumulator.
    pub(super) fn visit_coefficients(
        &self,
        rows: std::ops::Range<usize>,
        limit: u128,
        mut visit: impl FnMut(usize, i128),
    ) -> Result<Option<(usize, i128)>> {
        let max_magnitude = self.max_magnitude();
        debug_assert!(limit <= max_magnitude);
        let all_valid = self.valid.all_true();
        vortex::array::match_each_decimal_value_type!(self.values.values_type(), |D| {
            let values = self.values.buffer::<D>();
            for row in rows {
                if all_valid || self.valid.value(row) {
                    let stored = DecimalValue::from(values[row]);
                    if let Some(value) = stored.cast::<i128>()
                        && value.unsigned_abs() <= limit
                    {
                        visit(row, value);
                    } else {
                        return Ok(Some((row, Self::coefficient(stored, max_magnitude)?)));
                    }
                }
            }
        });
        Ok(None)
    }

    /// Dispatch once per predicate word and check only live coefficients. A
    /// null slot can contain arbitrary physical bytes, including a wide value.
    pub(super) fn matching_word(
        &self,
        start: usize,
        end: usize,
        valid: u64,
        accepts: impl Fn(i128) -> bool,
    ) -> Result<u64> {
        debug_assert!(start <= end && end - start <= 64 && end <= self.valid.len());
        let max_magnitude = self.max_magnitude();
        vortex::array::match_each_decimal_value_type!(self.values.values_type(), |D| {
            let values = self.values.buffer::<D>();
            Self::matching_slice(
                &values.as_slice()[start..end],
                valid,
                max_magnitude,
                &accepts,
            )
        })
    }

    /// A whole-column predicate can dispatch and borrow the buffer once.
    /// Keep the exact same conversion and precision checks as a single word.
    pub(super) fn matching_words(
        &self,
        accepts: impl Fn(i128) -> bool,
        mut write: impl FnMut(usize, usize, u64) -> Result<()>,
    ) -> Result<()> {
        let max_magnitude = self.max_magnitude();
        vortex::array::match_each_decimal_value_type!(self.values.values_type(), |D| {
            let values = self.values.buffer::<D>();
            let live = values
                .as_slice()
                .get(..self.valid.len())
                .ok_or_else(|| failed("decimal execution changed dtype or row count"))?;
            for (word, slice) in live.chunks(64).enumerate() {
                let start = word * 64;
                let end = start + slice.len();
                let valid = crate::native_mask::mask_bit_word(&self.valid, start, end);
                let truth = Self::matching_slice(slice, valid, max_magnitude, &accepts)?;
                write(start, end, truth)?;
            }
        });
        Ok(())
    }

    #[inline]
    fn matching_slice<T: Copy>(
        values: &[T],
        valid: u64,
        max_magnitude: u128,
        accepts: &impl Fn(i128) -> bool,
    ) -> Result<u64>
    where
        DecimalValue: From<T>,
    {
        let mut matches = 0;
        for (offset, &value) in values.iter().enumerate() {
            let bit = 1_u64 << offset;
            if valid & bit != 0 {
                let coefficient = Self::coefficient(DecimalValue::from(value), max_magnitude)?;
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.predicate_decimal_visits += 1;
                });
                if accepts(coefficient) {
                    matches |= bit;
                }
            }
        }
        Ok(matches)
    }
}

/// Locate an empty or exactly matching slot in a bounded directory of
/// one-based label positions. A collision never proves equality. The caller
/// owns the label bytes, whether borrowed for sorting or retained by a set.
pub(super) fn label_slot(
    table: &[u32],
    value: &[u8],
    matches: impl Fn(u32) -> bool,
) -> Option<usize> {
    use super::compound_count_partial::{bucket, string_hash};
    debug_assert!(table.len().is_power_of_two());
    let mut slot = bucket(string_hash(value), table.len());
    for _ in 0..32 {
        let position = table[slot];
        if position == 0 || matches(position) {
            return Some(slot);
        }
        slot = (slot + 1) & (table.len() - 1);
    }
    None
}

impl VariableColumn {
    fn new(
        array: &ArrayRef,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        purpose: Preparation,
    ) -> Result<Self> {
        let binary = matches!(array.dtype(), DType::Binary(_));
        let normalized = if array.is::<Chunked>() {
            chunked_dictionary::concatenate(array, context, memory, cancellation)?
        } else if array.is::<vortex::array::arrays::Slice>() {
            // The provider now defers slices. Expose the requested positions
            // without selecting, expanding or rebuilding their label domain.
            super::native_payload::expose_dictionary_codes(array, &*context, cancellation)?
        } else if purpose == Preparation::Values && !binary {
            selected_dictionary::compose(array, context, cancellation)?
        } else {
            None
        };
        let selected_source = normalized
            .as_ref()
            .filter(|_| array.is::<Dict>())
            .map(|_| array.clone());
        let slice_owner = normalized
            .as_ref()
            .filter(|_| array.is::<vortex::array::arrays::Slice>())
            .map(|_| array);
        let array = normalized.as_ref().unwrap_or(array);
        let dictionary = array.as_opt::<Dict>();
        let domain = dictionary
            .as_ref()
            .map_or_else(|| array.clone(), |dict| dict.values().clone());
        let mut hashes = if purpose == Preparation::Hash {
            Some(VariableHashes::new(domain.len(), memory)?)
        } else {
            None
        };
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::variable_domain(
            domain.len(),
            domain.is::<vortex::encodings::fsst::FSST>(),
        );
        let values = domain
            .clone()
            .execute::<VarBinViewArray>(context)
            .map_err(vortex_error)?;
        if values.dtype() != domain.dtype() || values.len() != domain.len() {
            return Err(failed(
                "text execution changed dtype or value-domain length",
            ));
        }
        let valid = values
            .varbinview_validity()
            .execute_mask(values.len(), context)
            .map_err(vortex_error)?;
        let codes = dictionary
            .map(|dict| Self::prepare_codes(dict.codes(), array.len(), slice_owner, context))
            .transpose()?;
        Self::validate_and_hash(&values, &valid, binary, cancellation, hashes.as_mut())?;
        Ok(Self {
            values: VariableDomain::Views(values),
            valid,
            codes,
            hashes: match hashes {
                Some(hashes) => VariableHashing::Prepared(hashes),
                None if purpose == Preparation::HashOnDemand => VariableHashing::OnDemand,
                None => VariableHashing::Unavailable {
                    _selected_source: selected_source,
                },
            },
            rows: array.len(),
            binary,
        })
    }

    /// A view proof covers every physical value, including unused labels.
    /// It does not prove validity, a dictionary code or a selected position.
    fn resident_domain(values: &VarBinViewArray, valid: &Mask, binary: bool) -> bool {
        values.len() == valid.len()
            && (binary || values.has_validated_utf8())
            && values.as_ref().is_host()
    }

    fn validate_and_hash(
        values: &VarBinViewArray,
        valid: &Mask,
        binary: bool,
        cancellation: &CancellationToken,
        mut hashes: Option<&mut VariableHashes>,
    ) -> Result<()> {
        if values.len() != valid.len() {
            return Err(failed("text validity changed value-domain length"));
        }
        if let Some(hashes) = &mut hashes {
            hashes
                .values
                .try_reserve_exact(values.len())
                .map_err(vortex_error)?;
            if hashes.values.capacity() > values.len() {
                return Err(failed("text hash allocation exceeded its reservation"));
            }
        }
        // Only the provider's immutable UTF-8 receipt covers every physical
        // label. Binary values keep their existing structural traversal.
        let verified = !binary && Self::resident_domain(values, valid, binary);
        if verified && hashes.is_none() {
            cancellation.check()?;
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.variable_domain_reused += values.len() as u64;
            });
            return Ok(());
        }
        for index in 0..values.len() {
            if index.is_multiple_of(4096) {
                cancellation.check()?;
            }
            // The admitted view is also the hash input. It never leaves
            // this iteration, so keep the validation and borrow together.
            let bytes = if valid.value(index) {
                Some(if binary || verified {
                    super::native_utf8::borrowed_bytes(values, index)
                } else {
                    #[cfg(all(test, debug_assertions))]
                    super::native_relational_observation::record(|counts| {
                        counts.variable_utf8_validations += 1;
                    });
                    values
                        .utf8_slice_at(index)
                        .map_err(vortex_error)?
                        .as_bytes()
                })
            } else {
                None
            };
            if let Some(hashes) = &mut hashes {
                let hash = bytes.map_or(0, |bytes| {
                    #[cfg(all(test, debug_assertions))]
                    super::native_relational_observation::record(|counts| {
                        counts.variable_hash_values += 1;
                        counts.variable_hash_bytes += bytes.len() as u64;
                    });
                    compound_count_partial::string_hash(bytes)
                });
                hashes.values.push(hash);
            }
        }
        Ok(())
    }

    fn prepare_codes(
        source: &ArrayRef,
        rows: usize,
        slice_owner: Option<&ArrayRef>,
        context: &mut ExecutionCtx,
    ) -> Result<NativeNumericOwner> {
        let codes = source
            .clone()
            .execute::<PrimitiveArray>(context)
            .map_err(vortex_error)?;
        if codes.dtype() != source.dtype() || codes.len() != rows {
            return Err(failed(
                "dictionary code execution changed dtype or row count",
            ));
        }
        // Executing the codes can detach the outer slice. Preserve its
        // opaque owner on a fresh header for value and hash consumers alike.
        let codes = if let Some(parent) = slice_owner {
            chunked_dictionary::retain_codes(parent, &codes)?
        } else {
            codes
        };
        let owner = NativeNumericOwner::new(codes, context)?;
        if !owner.is_integer() {
            return Err(failed("dictionary codes must be integers"));
        }
        Ok(owner)
    }

    pub(super) fn is_utf8(&self) -> bool {
        !self.binary
    }

    /// The existing prepared codes and value-domain length; no row expansion.
    pub(super) fn dictionary_parts(&self) -> Option<(&NativeNumericOwner, usize)> {
        self.codes.as_ref().map(|codes| (codes, self.values.len()))
    }

    pub(super) fn membership_domain(
        &self,
    ) -> (&VariableDomain, &Mask, Option<&NativeNumericOwner>, bool) {
        (&self.values, &self.valid, self.codes.as_ref(), self.binary)
    }

    pub(super) fn dict_epoch(&self) -> Option<(&VariableDomain, &Mask, &NativeNumericOwner, bool)> {
        let (values, valid, codes, binary) = self.membership_domain();
        Some((values, valid, codes?, binary))
    }

    /// Borrow only within the prepared native owner. The expression result
    /// builder copies any returned text into its independently credited output.
    pub(super) fn utf8_at(&self, row: usize) -> Result<Option<&str>> {
        if self.binary || row >= self.rows {
            return Err(failed("UTF8 value access exceeds its prepared text domain"));
        }
        self.index(row)?
            .map(|index| self.values.utf8_at(index))
            .transpose()
    }

    /// Text equality and byte ordering use the same validated bytes as
    /// hashing. Offset-backed owners still check UTF-8 on each observed slot.
    pub(super) fn utf8_bytes_at(&self, row: usize) -> Result<Option<&[u8]>> {
        if self.binary || row >= self.rows {
            return Err(failed("UTF8 value access exceeds its prepared text domain"));
        }
        self.index(row)?
            .map(|index| self.values.text_bytes(index))
            .transpose()
    }

    pub(super) fn byte_length_at(&self, row: usize) -> Result<Option<usize>> {
        if row >= self.rows {
            return Err(failed("byte length exceeds its prepared value domain"));
        }
        self.index(row)?
            .map(|index| self.values.borrowed_bytes(index).map(<[u8]>::len))
            .transpose()
    }

    pub(super) fn index(&self, row: usize) -> Result<Option<usize>> {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.variable_key_indices += 1);
        if let Some(codes) = &self.codes {
            return dictionary_position(
                codes.integer_ordinal(row)?,
                self.values.len(),
                &self.valid,
            );
        }
        if row >= self.values.len() {
            return Err(failed("dictionary code exceeds its value domain"));
        }
        Ok(self.valid.value(row).then_some(row))
    }
}

fn normalize_numeric(value: &AggregateDistinctValue, float_policy: FloatPolicy) -> Result<Cell> {
    Ok(match value {
        AggregateDistinctValue::Null => Cell::Null,
        AggregateDistinctValue::Int64(value) if *value < 0 => Cell::NegativeInteger(*value),
        AggregateDistinctValue::Int64(value) => Cell::NonnegativeInteger(value.cast_unsigned()),
        AggregateDistinctValue::UInt64(value) => Cell::NonnegativeInteger(*value),
        AggregateDistinctValue::Float64Bits(bits) => {
            let value = f64::from_bits(*bits);
            if !float_policy.admits(value) {
                return Err(failed("nonfinite floating join keys are not admitted"));
            }
            Cell::Float(float_key_bits(value))
        }
        _ => return Err(failed("numeric owner returned a nonnumeric key")),
    })
}

pub(super) fn validate_finite_scalar(value: f64) -> Result<()> {
    validate_float_scalar(value, FloatPolicy::Strict)
}

pub(super) fn validate_float_scalar(value: f64, float_policy: FloatPolicy) -> Result<()> {
    if !float_policy.admits(value) {
        return Err(failed("nonfinite scalar values are not admitted"));
    }
    Ok(())
}

pub(super) fn failed(detail: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native relational key: {detail}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex::array::{
        IntoArray as _, VortexSessionExecute as _, arrays::DictArray, validity::Validity,
    };

    #[allow(clippy::needless_pass_by_value)] // Test factory relinquishes its temporary owner.
    fn column(array: ArrayRef, memory: &LiveMemoryPool) -> KeyColumn {
        KeyColumn::new(
            &array,
            &mut vortex::session::VortexSession::empty().create_execution_ctx(),
            memory,
            &CancellationToken::default(),
        )
        .unwrap()
    }

    fn hash(column: &KeyColumn, row: usize) -> (bool, u64) {
        let mut hash = rustc_hash::FxHasher::default();
        let present = column.hash_into(row, &mut hash).unwrap();
        (present, hash.finish())
    }

    #[test]
    fn native_decimal_keys_and_words_share_inclusive_precision_bounds() {
        use vortex::{array::arrays::BoolArray, buffer::buffer};

        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        for precision in 1_u8..=38 {
            let dtype = DecimalDType::new(precision, 0);
            let bound = 10_i128.pow(u32::from(precision));
            let validity = BoolArray::new(
                [false, true, true, true, true].into_iter().collect(),
                Validity::NonNullable,
            )
            .into_array();
            let source = crate::native_provider_memory::decimal::fixture(
                buffer![i128::MIN, 1 - bound, bound - 1, -bound, bound],
                dtype,
                Validity::Array(validity),
            );
            let key = column(source, &memory);
            assert_eq!(key.cell(0).unwrap(), Cell::Null);
            assert_eq!(key.cell(1).unwrap(), Cell::Decimal(1 - bound, dtype));
            assert_eq!(key.cell(2).unwrap(), Cell::Decimal(bound - 1, dtype));
            let KeyColumn::Decimal(owner) = &key else {
                panic!("expected decimal keys")
            };
            assert_eq!(owner.matching_word(0, 5, 0b110, |x| x < 0).unwrap(), 0b010);
            for row in 3..=4 {
                let error = key.cell(row).unwrap_err();
                assert!(error.to_string().contains("declared precision"), "{error}");
                let word_error = owner.matching_word(0, 5, 1 << row, |_| true).unwrap_err();
                assert_eq!(error.to_string(), word_error.to_string());
            }
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn native_integer_equality_is_exact_across_widths_and_signedness() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let signed = column(
            PrimitiveArray::new(vec![-1_i64, 0, i64::MAX], Validity::NonNullable).into_array(),
            &memory,
        );
        let unsigned = column(
            PrimitiveArray::new(
                vec![u64::MAX, 0, i64::MAX.cast_unsigned()],
                Validity::NonNullable,
            )
            .into_array(),
            &memory,
        );
        let narrow = column(
            PrimitiveArray::new(vec![0_u8], Validity::NonNullable).into_array(),
            &memory,
        );
        assert_ne!(signed.cell(0).unwrap(), unsigned.cell(0).unwrap());
        for row in 1..3 {
            assert_eq!(signed.cell(row).unwrap(), unsigned.cell(row).unwrap());
            assert_eq!(hash(&signed, row), hash(&unsigned, row));
        }
        assert_eq!(hash(&narrow, 0), hash(&signed, 1));
        assert!(signed.cell(3).is_err());
    }

    #[test]
    fn float_zero_is_canonical_without_coercing_integer_keys_or_accepting_nonfinite() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let floats = column(
            PrimitiveArray::new(
                vec![-0.0_f64, 0.0, f64::NAN, f64::INFINITY],
                Validity::NonNullable,
            )
            .into_array(),
            &memory,
        );
        let integers = column(
            PrimitiveArray::new(vec![0_i32], Validity::NonNullable).into_array(),
            &memory,
        );
        assert_eq!(floats.cell(0).unwrap(), floats.cell(1).unwrap());
        assert_eq!(hash(&floats, 0), hash(&floats, 1));
        assert_ne!(floats.cell(0).unwrap(), integers.cell(0).unwrap());
        assert!(floats.equals_at(0, &integers, 0, false).unwrap());
        assert_eq!(hash(&floats, 0), hash(&integers, 0));
        assert!(floats.cell(2).is_err());
        assert!(floats.cell(3).is_err());
        let boolean = column(BoolArray::from_iter([false, true]).into_array(), &memory);
        assert_eq!(boolean.cell(1).unwrap(), Cell::Boolean(true));
        assert_ne!(boolean.cell(0).unwrap(), integers.cell(0).unwrap());
    }

    #[test]
    fn native_numeric_keys_compare_and_hash_exactly_at_integer_float_boundaries() {
        let memory = LiveMemoryPool::new(16384).unwrap();
        let signed = column(
            PrimitiveArray::from_iter([
                i64::MIN,
                -9_007_199_254_740_993,
                -1,
                0,
                1,
                9_007_199_254_740_993,
                i64::MAX,
            ])
            .into_array(),
            &memory,
        );
        let unsigned = column(
            PrimitiveArray::from_iter([0_u64, 1, 9_007_199_254_740_993, u64::MAX]).into_array(),
            &memory,
        );
        let floats = column(
            PrimitiveArray::from_iter([
                MIN_INTEGER_FLOAT,
                -9_007_199_254_740_992.0,
                -1.25,
                -1.0,
                -0.5,
                -0.0,
                0.5,
                1.0,
                1.25,
                9_007_199_254_740_992.0,
                9_223_372_036_854_775_808.0,
                PAST_MAX_INTEGER_FLOAT,
                f64::MAX,
                -f64::MAX,
            ])
            .into_array(),
            &memory,
        );
        for (row, float, expected) in [
            (0, 0, Ordering::Equal),
            (0, 13, Ordering::Greater),
            (1, 1, Ordering::Less),
            (2, 2, Ordering::Greater),
            (2, 3, Ordering::Equal),
            (3, 4, Ordering::Greater),
            (3, 5, Ordering::Equal),
            (3, 6, Ordering::Less),
            (4, 7, Ordering::Equal),
            (4, 8, Ordering::Less),
            (5, 9, Ordering::Greater),
            (6, 10, Ordering::Less),
            (6, 12, Ordering::Less),
        ] {
            assert_eq!(signed.compare_at(row, &floats, float).unwrap(), expected);
            assert_eq!(
                floats.compare_at(float, &signed, row).unwrap(),
                expected.reverse()
            );
            if expected == Ordering::Equal {
                assert_eq!(hash(&signed, row), hash(&floats, float));
            }
        }
        for (row, float, expected) in [
            (0, 5, Ordering::Equal),
            (1, 7, Ordering::Equal),
            (2, 9, Ordering::Greater),
            (3, 10, Ordering::Greater),
            (3, 11, Ordering::Less),
        ] {
            assert_eq!(unsigned.compare_at(row, &floats, float).unwrap(), expected);
            assert_eq!(
                floats.compare_at(float, &unsigned, row).unwrap(),
                expected.reverse()
            );
            if expected == Ordering::Equal {
                assert_eq!(hash(&unsigned, row), hash(&floats, float));
            }
        }
        let single = column(
            PrimitiveArray::from_iter([1.0_f32, -0.0]).into_array(),
            &memory,
        );
        assert_eq!(hash(&single, 0), hash(&unsigned, 1));
        assert_eq!(hash(&single, 1), hash(&signed, 3));
        for (nonfinite, expected) in [
            (f64::NAN, Ordering::Less),
            (f64::INFINITY, Ordering::Less),
            (f64::NEG_INFINITY, Ordering::Greater),
        ] {
            assert_eq!(integer_float_order(0, nonfinite), expected);
            assert!(validate_float_scalar(nonfinite, FloatPolicy::Strict).is_err());
        }
    }

    #[test]
    fn dictionaries_compare_values_across_domains_and_preserve_nulls_and_owners() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let first = DictArray::try_new(
            PrimitiveArray::new(vec![0_u8, 1, 0, 2], Validity::NonNullable).into_array(),
            VarBinViewArray::from_iter_nullable_str([Some("東京\0"), Some(""), None]).into_array(),
        )
        .unwrap()
        .into_array();
        let second = DictArray::try_new(
            PrimitiveArray::new(vec![1_u16, 0, 1, 2], Validity::NonNullable).into_array(),
            VarBinViewArray::from_iter_nullable_str([Some(""), Some("東京\0"), None]).into_array(),
        )
        .unwrap()
        .into_array();
        let left = column(first.clone(), &memory);
        let right = column(second.clone(), &memory);
        drop((first, second));
        for row in 0..4 {
            assert_eq!(left.cell(row).unwrap(), right.cell(row).unwrap());
            assert_eq!(hash(&left, row), hash(&right, row));
        }
        assert_eq!(left.cell(3).unwrap(), Cell::Null);
        assert!(!hash(&left, 3).0);
        assert_eq!(memory.snapshot().reserved_bytes, 6 * 8);
        drop((left, right));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn hash_capacity_and_cancellation_are_admitted_before_native_text_work() {
        let source = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
        let memory = LiveMemoryPool::new(15).unwrap();
        let token = CancellationToken::default();
        let mut context = vortex::session::VortexSession::empty().create_execution_ctx();
        assert!(KeyColumn::new(&source, &mut context, &memory, &token).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        token.cancel();
        let memory = LiveMemoryPool::new(4096).unwrap();
        assert!(KeyColumn::new(&source, &mut context, &memory, &token).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn matching_and_ordering_distinguish_null_policy_and_lossless_numeric_domains() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let left = column(
            PrimitiveArray::from_option_iter([None, Some(-1_i64), Some(0), Some(i64::MAX)])
                .into_array(),
            &memory,
        );
        let right = column(
            PrimitiveArray::from_option_iter([
                None,
                Some(u64::MAX),
                Some(0),
                Some(i64::MAX.cast_unsigned()),
            ])
            .into_array(),
            &memory,
        );
        assert!(!left.equals_at(0, &right, 0, false).unwrap());
        assert!(left.equals_at(0, &right, 0, true).unwrap());
        assert_eq!(left.compare_at(1, &right, 1).unwrap(), Ordering::Less);
        assert!(left.equals_at(2, &right, 2, false).unwrap());
        assert!(left.equals_at(3, &right, 3, false).unwrap());
        assert_eq!(right.compare_at(1, &left, 3).unwrap(), Ordering::Greater);
        let floats = column(
            PrimitiveArray::new(vec![-0.0_f64, 0.0, 1.0], Validity::NonNullable).into_array(),
            &memory,
        );
        assert!(floats.equals_at(0, &floats, 1, false).unwrap());
        assert_eq!(floats.compare_at(1, &floats, 2).unwrap(), Ordering::Less);
        assert_eq!(left.compare_at(2, &floats, 1).unwrap(), Ordering::Equal);
        assert!(left.compare_at(4, &right, 0).is_err());
        let text = column(
            VarBinViewArray::from_iter_nullable_str([None, Some(""), Some("東京\0"), Some("é")])
                .into_array(),
            &memory,
        );
        assert!(text.equals_at(0, &text, 0, true).unwrap());
        assert!(!text.equals_at(0, &text, 1, true).unwrap());
        assert_eq!(text.compare_at(1, &text, 2).unwrap(), Ordering::Less);
        assert_eq!(text.compare_at(2, &text, 3).unwrap(), Ordering::Greater);
    }
}
