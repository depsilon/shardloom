//! Native owners with original-width numeric loops. Borrows never outlive the
//! `PrimitiveArray`, and native validity retains its own buffer owners. Filtering
//! and encoded validity may allocate in the admitted execution context; this
//! adapter does not copy or widen a column-sized numeric payload.

use shardloom_core::{FloatPolicy, Result, float_policy::float_key_bits};
use std::cmp::Ordering;
use vortex::array::{
    ExecutionCtx,
    arrays::{PrimitiveArray, primitive::PrimitiveArrayExt as _},
    dtype::{NativePType, PType, half::f16},
};
use vortex::mask::Mask;

use super::{
    AGGREGATE_DIRECT_DISTINCT_DENSE_RANGE_LIMIT, AggregateDirectCountDistinctUpdate,
    AggregateDirectIntegerKeySlice, AggregateDistinctSet, AggregateDistinctValue,
    AggregateIntegerKeyPart, AggregateValueTransform, ComparisonOp, NumericAggregateSum, StatValue,
    TypedFloatInList, TypedHashInList, coerce_compare_rhs_f64, coerce_compare_rhs_i64,
    coerce_compare_rhs_u64, coerce_in_list_rhs_f64, coerce_in_list_rhs_i64, coerce_in_list_rhs_u64,
    comparison_op_matches_ordering, float_in_list_contains, native_numeric_accessor::failed,
    reserve_hash_set_capacity, vortex_error,
};

pub(super) struct NativeNumericOwner {
    primitive: PrimitiveArray,
    valid: Mask,
    float_policy: FloatPolicy,
}

#[derive(Clone, Copy)]
enum BoundNumericValues<'a> {
    U8(&'a [u8]),
    U16(&'a [u16]),
    U32(&'a [u32]),
    U64(&'a [u64]),
    I8(&'a [i8]),
    I16(&'a [i16]),
    I32(&'a [i32]),
    I64(&'a [i64]),
    F32(&'a [f32]),
    F64(&'a [f64]),
    F16(&'a [f16]),
}

/// Exact single-row numeric cell preserving 128-bit integer precision across
/// native bindings until final floating-point conversion.
#[derive(Clone, Copy)]
pub(super) enum BoundNumericCell {
    Integer(i128),
    Float(f64),
}

/// Borrowed slice + optional validity mask for static, zero-allocation row dispatch.
#[derive(Clone, Copy)]
pub(super) struct BoundNumericColumn<'a> {
    values: BoundNumericValues<'a>,
    valid: Option<&'a Mask>,
}

impl BoundNumericColumn<'_> {
    pub(super) fn len(self) -> usize {
        match self.values {
            BoundNumericValues::U8(values) => values.len(),
            BoundNumericValues::U16(values) => values.len(),
            BoundNumericValues::U32(values) => values.len(),
            BoundNumericValues::U64(values) => values.len(),
            BoundNumericValues::I8(values) => values.len(),
            BoundNumericValues::I16(values) => values.len(),
            BoundNumericValues::I32(values) => values.len(),
            BoundNumericValues::I64(values) => values.len(),
            BoundNumericValues::F32(values) => values.len(),
            BoundNumericValues::F64(values) => values.len(),
            BoundNumericValues::F16(values) => values.len(),
        }
    }

    pub(super) fn is_valid_row(self, row: usize) -> Result<bool> {
        if row >= self.len() {
            return Err(failed("native typed row index was out of bounds"));
        }
        Ok(!self.is_null_at(row))
    }

    pub(super) fn exact_at(self, row: usize) -> Result<Option<BoundNumericCell>> {
        if !self.is_valid_row(row)? {
            return Ok(None);
        }
        Ok(Some(match self.values {
            BoundNumericValues::U8(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::U16(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::U32(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::U64(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::I8(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::I16(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::I32(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::I64(values) => BoundNumericCell::Integer(i128::from(values[row])),
            BoundNumericValues::F32(values) => {
                BoundNumericCell::Float(shardloom_core::float_policy::widen_f32(values[row]))
            }
            BoundNumericValues::F64(values) => BoundNumericCell::Float(values[row]),
            BoundNumericValues::F16(values) => BoundNumericCell::Float(
                shardloom_core::float_policy::widen_f16_bits(values[row].to_bits()),
            ),
        }))
    }

    /// Sorting has already validated each array length and position.
    pub(super) fn is_null_at(self, row: usize) -> bool {
        self.valid.is_some_and(|valid| !valid.value(row))
    }

    pub(super) fn compare_same_width(
        self,
        row: usize,
        other: Self,
        other_row: usize,
    ) -> Option<Ordering> {
        Some(match (self.values, other.values) {
            (BoundNumericValues::I8(left), BoundNumericValues::I8(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::I16(left), BoundNumericValues::I16(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::I32(left), BoundNumericValues::I32(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::I64(left), BoundNumericValues::I64(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::U8(left), BoundNumericValues::U8(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::U16(left), BoundNumericValues::U16(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::U32(left), BoundNumericValues::U32(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::U64(left), BoundNumericValues::U64(right)) => {
                left[row].cmp(&right[other_row])
            }
            (BoundNumericValues::F16(left), BoundNumericValues::F16(right)) => float_order(
                shardloom_core::float_policy::widen_f16_bits(left[row].to_bits()),
                shardloom_core::float_policy::widen_f16_bits(right[other_row].to_bits()),
            ),
            (BoundNumericValues::F32(left), BoundNumericValues::F32(right)) => {
                float_order(f64::from(left[row]), f64::from(right[other_row]))
            }
            (BoundNumericValues::F64(left), BoundNumericValues::F64(right)) => {
                float_order(left[row], right[other_row])
            }
            _ => return None,
        })
    }
}

fn float_order(left: f64, right: f64) -> Ordering {
    f64::from_bits(float_key_bits(left)).total_cmp(&f64::from_bits(float_key_bits(right)))
}

// Physical type dispatch occurs once around each typed loop. Narrow values are
// widened in registers only, with exact signedness and floating representation
// as the previous Vec conversion.
macro_rules! numeric_dispatch_type {
    ($owner:expr, $method:ident $(::<$state:ty>)?, $all:literal $(, $arg:expr)*) => {
        match $owner.primitive.ptype() {
            PType::U8 => $owner.$method::<u8, $all $(, $state)?>($($arg),*),
            PType::U16 => $owner.$method::<u16, $all $(, $state)?>($($arg),*),
            PType::U32 => $owner.$method::<u32, $all $(, $state)?>($($arg),*),
            PType::U64 => $owner.$method::<u64, $all $(, $state)?>($($arg),*),
            PType::I8 => $owner.$method::<i8, $all $(, $state)?>($($arg),*),
            PType::I16 => $owner.$method::<i16, $all $(, $state)?>($($arg),*),
            PType::I32 => $owner.$method::<i32, $all $(, $state)?>($($arg),*),
            PType::I64 => $owner.$method::<i64, $all $(, $state)?>($($arg),*),
            PType::F32 => $owner.$method::<f32, $all $(, $state)?>($($arg),*),
            PType::F64 => $owner.$method::<f64, $all $(, $state)?>($($arg),*),
            PType::F16 => $owner.$method::<f16, $all $(, $state)?>($($arg),*),
        }
    };
}

macro_rules! numeric_dispatch {
    ($owner:expr, $method:ident $(::<$state:ty>)? $(, $arg:expr)*) => {
        if $owner.all_valid() {
            numeric_dispatch_type!($owner, $method $(::<$state>)?, true $(, $arg)*)
        } else {
            numeric_dispatch_type!($owner, $method $(::<$state>)?, false $(, $arg)*)
        }
    };
}

impl NativeNumericOwner {
    pub(super) fn new(primitive: PrimitiveArray, ctx: &mut ExecutionCtx) -> Result<Self> {
        Self::new_with_float_policy(primitive, ctx, FloatPolicy::Strict)
    }

    pub(super) fn new_with_float_policy(
        primitive: PrimitiveArray,
        ctx: &mut ExecutionCtx,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        if !primitive.as_ref().is_host() {
            return Err(failed("owner requires a host primitive"));
        }
        let valid = primitive
            .validity()
            .map_err(vortex_error)?
            .execute_mask(primitive.len(), ctx)
            .map_err(vortex_error)?;
        if valid.len() != primitive.len() {
            return Err(failed("validity mask changed row count"));
        }
        Ok(Self {
            primitive,
            valid,
            float_policy,
        })
    }

    pub(super) fn float_policy(&self) -> FloatPolicy {
        self.float_policy
    }

    pub(super) fn len(&self) -> usize {
        self.primitive.len()
    }
    pub(super) fn all_valid(&self) -> bool {
        self.valid.all_true()
    }
    pub(super) fn is_null(&self, row: usize) -> Result<bool> {
        if row >= self.len() {
            return Err(failed("native typed row index was out of bounds"));
        }
        Ok(!self.valid.value(row))
    }
    pub(super) fn is_integer(&self) -> bool {
        self.primitive.ptype().is_int()
    }
    fn signed(&self) -> bool {
        self.primitive.ptype().is_signed_int()
    }
    pub(super) fn ptype(&self) -> PType {
        self.primitive.ptype()
    }
    /// Logical native buffer estimate for a transferred owner, not unique
    /// allocation/RSS accounting. Provider buffers may already own credits.
    pub(super) fn nbytes_estimate(&self) -> u64 {
        self.primitive.nbytes()
    }
    pub(super) fn primitive(&self) -> &PrimitiveArray {
        &self.primitive
    }
    pub(super) fn validity(&self) -> &Mask {
        &self.valid
    }
    pub(super) fn u64_values(&self) -> Option<&[u64]> {
        (self.all_valid() && self.ptype() == PType::U64).then(|| self.primitive.as_slice::<u64>())
    }
    pub(super) fn i64_values(&self) -> Option<&[i64]> {
        (self.all_valid() && self.ptype() == PType::I64).then(|| self.primitive.as_slice::<i64>())
    }
    pub(super) fn i64_values_with_validity(&self) -> Option<(&[i64], &Mask)> {
        (self.ptype() == PType::I64).then(|| (self.primitive.as_slice::<i64>(), &self.valid))
    }
    pub(super) fn f64_values(&self) -> Option<&[f64]> {
        (self.all_valid() && self.ptype() == PType::F64).then(|| self.primitive.as_slice::<f64>())
    }
    pub(super) fn integer_key_slice(&self) -> Option<AggregateDirectIntegerKeySlice<'_>> {
        if !self.all_valid() {
            return None;
        }
        Some(match self.ptype() {
            PType::U8 => AggregateDirectIntegerKeySlice::UInt8(self.primitive.as_slice::<u8>()),
            PType::U16 => AggregateDirectIntegerKeySlice::UInt16(self.primitive.as_slice::<u16>()),
            PType::U32 => AggregateDirectIntegerKeySlice::UInt32(self.primitive.as_slice::<u32>()),
            PType::U64 => AggregateDirectIntegerKeySlice::UInt64(self.primitive.as_slice::<u64>()),
            PType::I8 => AggregateDirectIntegerKeySlice::Int8(self.primitive.as_slice::<i8>()),
            PType::I16 => AggregateDirectIntegerKeySlice::Int16(self.primitive.as_slice::<i16>()),
            PType::I32 => AggregateDirectIntegerKeySlice::Int32(self.primitive.as_slice::<i32>()),
            PType::I64 => AggregateDirectIntegerKeySlice::Int64(self.primitive.as_slice::<i64>()),
            _ => return None,
        })
    }
    pub(super) fn evidence_kind(&self) -> &'static str {
        match (self.ptype(), self.all_valid()) {
            (PType::U8 | PType::U16 | PType::U32 | PType::U64, true) => "direct_u64",
            (PType::U8 | PType::U16 | PType::U32 | PType::U64, false) => "direct_u64_nullable",
            (PType::I8 | PType::I16 | PType::I32 | PType::I64, true) => "direct_i64",
            (PType::I8 | PType::I16 | PType::I32 | PType::I64, false) => "direct_i64_nullable",
            (_, true) => "direct_f64",
            (_, false) => "direct_f64_nullable",
        }
    }
    fn value<T: Numeric, const ALL_VALID: bool>(&self, row: usize) -> Result<Option<T::Wide>> {
        let value = self
            .primitive
            .as_slice::<T>()
            .get(row)
            .ok_or_else(|| failed("native typed row index was out of bounds"))?;
        Ok((ALL_VALID || self.valid.value(row)).then(|| value.widen()))
    }
    fn stat_typed<T: Numeric, const ALL_VALID: bool>(&self, row: usize) -> Result<StatValue> {
        Ok(self
            .value::<T, ALL_VALID>(row)?
            .map_or(StatValue::Null, Wide::stat))
    }
    pub(super) fn stat_value(&self, row: usize) -> Result<StatValue> {
        numeric_dispatch!(self, stat_typed, row)
    }
    fn exact_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        row: usize,
    ) -> Result<Option<BoundNumericCell>> {
        Ok(self.value::<T, ALL_VALID>(row)?.map(|value| {
            value.ordinal().map_or_else(
                || BoundNumericCell::Float(value.numeric()),
                BoundNumericCell::Integer,
            )
        }))
    }
    pub(super) fn exact_value(&self, row: usize) -> Result<Option<BoundNumericCell>> {
        numeric_dispatch!(self, exact_typed, row)
    }
    fn distinct_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        row: usize,
    ) -> Result<AggregateDistinctValue> {
        Ok(self
            .value::<T, ALL_VALID>(row)?
            .map_or(AggregateDistinctValue::Null, Wide::distinct))
    }
    pub(super) fn distinct_value(&self, row: usize) -> Result<AggregateDistinctValue> {
        numeric_dispatch!(self, distinct_typed, row)
    }
    fn numeric_typed<T: Numeric, const ALL_VALID: bool>(&self, row: usize) -> Result<Option<f64>> {
        Ok(self.value::<T, ALL_VALID>(row)?.map(Wide::numeric))
    }
    pub(super) fn numeric_value(&self, row: usize) -> Result<Option<f64>> {
        numeric_dispatch!(self, numeric_typed, row)
    }

    /// Inspect an integer domain without rounding or materializing its values.
    /// A range that already exceeds the bound cannot become dense later.
    pub(super) fn bounded_integer_range(
        &self,
        max_span: usize,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<Option<(i128, usize)>> {
        if !self.is_integer() {
            return Ok(None);
        }
        numeric_dispatch!(self, bounded_integer_range_typed, max_span, cancellation)
    }

    /// Exact integer bounds for a dictionary or selection. Null storage
    /// never contributes to the range. An empty domain admits only nulls.
    pub(super) fn valid_ordinals(
        &self,
        domain: usize,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<bool> {
        let Some((first, span)) = self.bounded_integer_range(domain, cancellation)? else {
            return Ok(false);
        };
        Ok(first >= 0 && first + span as i128 <= domain as i128)
    }

    fn bounded_integer_range_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        max_span: usize,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<Option<(i128, usize)>> {
        let mut range: Option<(i128, i128)> = None;
        for (row, value) in self.primitive.as_slice::<T>().iter().enumerate() {
            if row.is_multiple_of(1024) {
                cancellation.check()?;
            }
            if ALL_VALID || self.valid.value(row) {
                let value = value
                    .widen()
                    .ordinal()
                    .ok_or_else(|| failed("integer range requires integer storage"))?;
                let (min, max) = range.get_or_insert((value, value));
                *min = (*min).min(value);
                *max = (*max).max(value);
                if *max - *min >= max_span as i128 {
                    return Ok(None);
                }
            }
        }
        cancellation.check()?;
        Ok(Some(range.map_or((0, 0), |(min, max)| {
            (
                min,
                usize::try_from(max - min + 1).expect("bounded integer range"),
            )
        })))
    }

    pub(super) fn integer_ordinal(&self, row: usize) -> Result<Option<i128>> {
        numeric_dispatch!(self, integer_ordinal_typed, row)
    }

    fn integer_ordinal_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        row: usize,
    ) -> Result<Option<i128>> {
        self.value::<T, ALL_VALID>(row)?
            .map(|value| {
                value
                    .ordinal()
                    .ok_or_else(|| failed("integer ordinal requires integer storage"))
            })
            .transpose()
    }

    /// Dispatch physical type and validity around the whole borrowed batch.
    /// The visitor also sees NULL rows so it can preserve cancellation and
    /// row-order contracts without a boxed call or another value buffer.
    pub(super) fn visit_numeric(
        &self,
        visit: impl FnMut(usize, Option<f64>, bool) -> Result<()>,
    ) -> Result<()> {
        numeric_dispatch!(self, visit_numeric_typed, visit)
    }

    #[cfg(unix)]
    pub(super) fn visit_selected_numeric(
        &self,
        rows: &[usize],
        visit: impl FnMut(usize, Option<f64>, bool) -> Result<()>,
    ) -> Result<()> {
        numeric_dispatch!(self, visit_selected_numeric_typed, rows, visit)
    }

    #[cfg(unix)]
    fn visit_selected_numeric_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        rows: &[usize],
        mut visit: impl FnMut(usize, Option<f64>, bool) -> Result<()>,
    ) -> Result<()> {
        for (position, &row) in rows.iter().enumerate() {
            visit(
                position,
                self.value::<T, ALL_VALID>(row)?.map(Wide::numeric),
                T::Wide::INTEGER,
            )?;
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) fn visit_selected_values(
        &self,
        rows: &[usize],
        visit: impl FnMut(usize, StatValue) -> Result<()>,
    ) -> Result<()> {
        numeric_dispatch!(self, visit_selected_values_typed, rows, visit)
    }

    #[cfg(unix)]
    fn visit_selected_values_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        rows: &[usize],
        mut visit: impl FnMut(usize, StatValue) -> Result<()>,
    ) -> Result<()> {
        for (position, &row) in rows.iter().enumerate() {
            visit(
                position,
                self.value::<T, ALL_VALID>(row)?
                    .map_or(StatValue::Null, Wide::stat),
            )?;
        }
        Ok(())
    }

    fn visit_numeric_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        mut visit: impl FnMut(usize, Option<f64>, bool) -> Result<()>,
    ) -> Result<()> {
        for (row, value) in self.primitive.as_slice::<T>().iter().enumerate() {
            let value = (ALL_VALID || self.valid.value(row)).then(|| value.widen().numeric());
            visit(row, value, T::Wide::INTEGER)?;
        }
        Ok(())
    }

    pub(super) fn visit_integer(
        &self,
        visit: impl FnMut(usize, Option<i128>) -> Result<()>,
    ) -> Result<()> {
        numeric_dispatch!(self, visit_integer_typed, visit)
    }

    #[cfg(unix)]
    pub(super) fn visit_selected_integer(
        &self,
        rows: &[usize],
        visit: impl FnMut(usize, Option<i128>) -> Result<()>,
    ) -> Result<()> {
        numeric_dispatch!(self, visit_selected_integer_typed, rows, visit)
    }

    #[cfg(unix)]
    fn visit_selected_integer_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        rows: &[usize],
        mut visit: impl FnMut(usize, Option<i128>) -> Result<()>,
    ) -> Result<()> {
        if !T::Wide::INTEGER {
            return Err(failed("native integer selection requires integer dtype"));
        }
        for (position, &row) in rows.iter().enumerate() {
            let value = self
                .value::<T, ALL_VALID>(row)?
                .map(|value| value.ordinal().expect("integer dtype provides i128"));
            visit(position, value)?;
        }
        Ok(())
    }

    fn visit_integer_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        mut visit: impl FnMut(usize, Option<i128>) -> Result<()>,
    ) -> Result<()> {
        if !T::Wide::INTEGER {
            return Err(failed("native integer traversal requires integer dtype"));
        }
        for (row, value) in self.primitive.as_slice::<T>().iter().enumerate() {
            let value = (ALL_VALID || self.valid.value(row)).then(|| {
                value
                    .widen()
                    .ordinal()
                    .expect("integer dtype provides i128")
            });
            visit(row, value)?;
        }
        Ok(())
    }

    /// Visit original-width storage with exact integer values and floating bits.
    /// Type/validity dispatch surrounds the loop; no scalar array calls, key
    /// owners or column-sized widened values are constructed. NULL rows remain
    /// visible to the consumer's ordered cancellation and validation boundary.
    #[cfg(unix)]
    pub(super) fn visit_values(
        &self,
        visit: impl FnMut(usize, StatValue) -> Result<()>,
    ) -> Result<()> {
        numeric_dispatch!(self, visit_values_typed, visit)
    }

    #[cfg(unix)]
    fn visit_values_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        mut visit: impl FnMut(usize, StatValue) -> Result<()>,
    ) -> Result<()> {
        for (row, value) in self.primitive.as_slice::<T>().iter().enumerate() {
            visit(
                row,
                if ALL_VALID || self.valid.value(row) {
                    value.widen().stat()
                } else {
                    StatValue::Null
                },
            )?;
        }
        Ok(())
    }

    pub(super) fn bind_column(&self) -> BoundNumericColumn<'_> {
        let values = match self.primitive.ptype() {
            PType::U8 => BoundNumericValues::U8(self.primitive.as_slice::<u8>()),
            PType::U16 => BoundNumericValues::U16(self.primitive.as_slice::<u16>()),
            PType::U32 => BoundNumericValues::U32(self.primitive.as_slice::<u32>()),
            PType::U64 => BoundNumericValues::U64(self.primitive.as_slice::<u64>()),
            PType::I8 => BoundNumericValues::I8(self.primitive.as_slice::<i8>()),
            PType::I16 => BoundNumericValues::I16(self.primitive.as_slice::<i16>()),
            PType::I32 => BoundNumericValues::I32(self.primitive.as_slice::<i32>()),
            PType::I64 => BoundNumericValues::I64(self.primitive.as_slice::<i64>()),
            PType::F32 => BoundNumericValues::F32(self.primitive.as_slice::<f32>()),
            PType::F64 => BoundNumericValues::F64(self.primitive.as_slice::<f64>()),
            PType::F16 => BoundNumericValues::F16(self.primitive.as_slice::<f16>()),
        };
        BoundNumericColumn {
            values,
            valid: (!self.all_valid()).then_some(&self.valid),
        }
    }

    pub(super) fn update_compact_avg_count_block(
        &self,
        states: &mut super::GroupedAggregateStates<'_>,
        accessors: &[super::AggregateDirectColumnAccessor],
        rows: Option<&[usize]>,
        average_index: usize,
    ) -> Result<()> {
        numeric_dispatch!(
            self,
            compact_avg_count_typed,
            states,
            accessors,
            rows,
            average_index
        )
    }

    fn compact_avg_count_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        states: &mut super::GroupedAggregateStates<'_>,
        accessors: &[super::AggregateDirectColumnAccessor],
        rows: Option<&[usize]>,
        average_index: usize,
    ) -> Result<()> {
        if states
            .compact_measure_specs
            .as_ref()
            .is_some_and(|specs| specs.len() > 2)
        {
            self.compact_avg_repeated_counts_rows::<T, ALL_VALID>(
                states,
                accessors,
                rows,
                average_index,
            )
        } else if average_index == 1 {
            self.compact_avg_count_rows::<T, ALL_VALID, true>(states, accessors, rows)
        } else {
            self.compact_avg_count_rows::<T, ALL_VALID, false>(states, accessors, rows)
        }
    }

    fn compact_avg_repeated_counts_rows<T: Numeric, const ALL_VALID: bool>(
        &self,
        states: &mut super::GroupedAggregateStates<'_>,
        accessors: &[super::AggregateDirectColumnAccessor],
        rows: Option<&[usize]>,
        average_index: usize,
    ) -> Result<()> {
        let values = self.primitive.as_slice::<T>();
        let valid = &self.valid;
        let mut update_row = |row| {
            states.update_compact_measure_direct_row_with(accessors, row, |group, _specs| {
                let measures = group.compact_measures_mut()?.values_mut();
                // Do not deduplicate counts or move AVG across them: an earlier
                // overflow must preserve the ordinary updater's partial state.
                for count in &mut measures[..average_index] {
                    count.increment_count()?;
                }
                let value = values
                    .get(row)
                    .ok_or_else(|| failed("native typed row index was out of bounds"))?;
                if ALL_VALID || valid.value(row) {
                    let wide = value.widen();
                    if let Some(ordinal) = wide.ordinal() {
                        measures[average_index].add_i128(ordinal)?;
                    } else {
                        measures[average_index].add_numeric(wide.numeric(), false)?;
                    }
                }
                for count in &mut measures[average_index + 1..] {
                    count.increment_count()?;
                }
                Ok(())
            })
        };
        if let Some(rows) = rows {
            for &row in rows {
                update_row(row)?;
            }
        } else {
            for row in 0..values.len() {
                update_row(row)?;
            }
        }
        Ok(())
    }

    fn compact_avg_count_rows<T: Numeric, const ALL_VALID: bool, const COUNT_FIRST: bool>(
        &self,
        states: &mut super::GroupedAggregateStates<'_>,
        accessors: &[super::AggregateDirectColumnAccessor],
        rows: Option<&[usize]>,
    ) -> Result<()> {
        let values = self.primitive.as_slice::<T>();
        let valid = &self.valid;
        let mut update_row = |row| {
            states.update_compact_measure_direct_row_with(accessors, row, |group, _specs| {
                let measures = group.compact_measures_mut()?.values_mut();
                // Admission fixes both positions before dispatch. Do not load
                // or validate AVG before COUNT when COUNT is the first measure:
                // failures must retain exactly the original partial state.
                if COUNT_FIRST {
                    measures[0].increment_count()?;
                }
                let value = values
                    .get(row)
                    .ok_or_else(|| failed("native typed row index was out of bounds"))?;
                if ALL_VALID || valid.value(row) {
                    let wide = value.widen();
                    if let Some(ordinal) = wide.ordinal() {
                        measures[usize::from(COUNT_FIRST)].add_i128(ordinal)?;
                    } else {
                        measures[usize::from(COUNT_FIRST)].add_numeric(wide.numeric(), false)?;
                    }
                }
                if !COUNT_FIRST {
                    measures[1].increment_count()?;
                }
                Ok(())
            })
        };
        if let Some(rows) = rows {
            for &row in rows {
                update_row(row)?;
            }
        } else {
            for row in 0..values.len() {
                update_row(row)?;
            }
        }
        Ok(())
    }
    fn integer_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        row: usize,
    ) -> Result<AggregateIntegerKeyPart> {
        self.value::<T, ALL_VALID>(row)?
            .and_then(Wide::integer)
            .ok_or_else(|| failed("native integer key requires a non-null integer"))
    }
    pub(super) fn integer_key(&self, row: usize) -> Result<AggregateIntegerKeyPart> {
        numeric_dispatch!(self, integer_typed, row)
    }
    pub(super) fn transform_integer(
        &self,
        row: usize,
        transform: AggregateValueTransform,
    ) -> Result<AggregateDistinctValue> {
        let value = self.distinct_value(row)?;
        if matches!(transform, AggregateValueTransform::DateTruncMinute) && !self.is_integer() {
            return Err(super::aggregate_temporal_type_error(
                "date-trunc-minute",
                "float64",
            ));
        }
        match (value, transform) {
            (AggregateDistinctValue::Null, AggregateValueTransform::DateTruncMinute)
                if self.is_integer() =>
            {
                Ok(AggregateDistinctValue::Null)
            }
            (AggregateDistinctValue::Null, transform) => Ok(AggregateDistinctValue::from(
                &transform.apply(&StatValue::Null)?,
            )),
            (AggregateDistinctValue::UInt64(value), AggregateValueTransform::ExtractMinute) => {
                Ok(AggregateDistinctValue::UInt64((value % 3600) / 60))
            }
            (AggregateDistinctValue::Int64(value), AggregateValueTransform::ExtractMinute) => {
                Ok(AggregateDistinctValue::Int64(value.rem_euclid(3600) / 60))
            }
            (AggregateDistinctValue::UInt64(value), AggregateValueTransform::DateTruncMinute) => {
                Ok(AggregateDistinctValue::UInt64((value / 60) * 60))
            }
            (AggregateDistinctValue::Int64(value), AggregateValueTransform::DateTruncMinute) => {
                super::aggregate_date_trunc_minute(&StatValue::Int64(value))
                    .map(|value| AggregateDistinctValue::from(&value))
            }
            (
                AggregateDistinctValue::Int64(value),
                AggregateValueTransform::SignedAddOffset(offset),
            ) => super::aggregate_add_signed_offset(&StatValue::Int64(value), offset)
                .map(|value| AggregateDistinctValue::from(&value)),
            (
                AggregateDistinctValue::UInt64(value),
                AggregateValueTransform::SignedAddOffset(offset),
            ) => super::aggregate_add_signed_offset(&StatValue::UInt64(value), offset)
                .map(|value| AggregateDistinctValue::from(&value)),
            (AggregateDistinctValue::UInt64(value), AggregateValueTransform::AddOffset(offset)) => {
                if offset >= 0 {
                    value
                        .checked_add(offset.cast_unsigned())
                        .map(AggregateDistinctValue::UInt64)
                        .ok_or_else(|| failed("direct uint64 offset key overflowed"))
                } else {
                    value
                        .checked_sub(offset.unsigned_abs())
                        .map(AggregateDistinctValue::UInt64)
                        .ok_or_else(|| failed("direct uint64 offset key underflowed"))
                }
            }
            (AggregateDistinctValue::Int64(value), AggregateValueTransform::AddOffset(offset)) => {
                value
                    .checked_add(offset)
                    .map(AggregateDistinctValue::Int64)
                    .ok_or_else(|| failed("direct int64 offset key overflowed"))
            }
            // The existing scalar transform contract also admits float offsets.
            (value, transform) => {
                let scalar = match value {
                    AggregateDistinctValue::Float64Bits(bits) => {
                        StatValue::Float64(f64::from_bits(bits))
                    }
                    _ => return Err(failed("unsupported native numeric transform")),
                };
                Ok(AggregateDistinctValue::from(&transform.apply(&scalar)?))
            }
        }
    }
    pub(super) fn non_null_count(&self, rows: Option<&[usize]>) -> Result<u64> {
        let count = if let Some(rows) = rows {
            let mut count = 0usize;
            for &row in rows {
                if row >= self.len() {
                    return Err(failed("native validity row index was out of bounds"));
                }
                count += usize::from(self.valid.value(row));
            }
            count
        } else {
            self.valid.true_count()
        };
        u64::try_from(count).map_err(|_| failed("native count overflow"))
    }
    pub(super) fn null_count(&self, want_null: bool) -> usize {
        if want_null {
            self.len() - self.valid.true_count()
        } else {
            self.valid.true_count()
        }
    }
    pub(super) fn null_rows(&self, want_null: bool) -> Vec<usize> {
        (0..self.len())
            .filter(|&row| self.valid.value(row) != want_null)
            .collect()
    }
    pub(super) fn sum_count(&self, rows: Option<&[usize]>) -> Result<(u64, NumericAggregateSum)> {
        numeric_dispatch!(self, sum_count_typed, rows)
    }
    pub(super) fn update_distinct(
        &self,
        rows: Option<&[usize]>,
        distinct: &mut AggregateDistinctSet,
    ) -> Result<AggregateDirectCountDistinctUpdate> {
        numeric_dispatch!(self, update_distinct_typed, rows, distinct)
    }
    fn update_distinct_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        rows: Option<&[usize]>,
        distinct: &mut AggregateDistinctSet,
    ) -> Result<AggregateDirectCountDistinctUpdate> {
        // Preserve dense integer preunion for narrow physical inputs too. This
        // scans borrowed typed values; it does not widen or copy the payload.
        let non_null_rows = self.non_null_count(rows)?;
        let dense_integer_preunion_used =
            self.is_integer() && self.update_dense_typed::<T, ALL_VALID>(rows, distinct)?;
        if !dense_integer_preunion_used {
            let values = self.primitive.as_slice::<T>();
            visit_rows(values.len(), rows, |row| {
                if ALL_VALID || self.valid.value(row) {
                    distinct.insert(values[row].widen().distinct());
                }
                Ok(true)
            })?;
        }
        Ok(AggregateDirectCountDistinctUpdate {
            non_null_rows,
            dense_integer_preunion_used,
        })
    }
    fn update_dense_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        rows: Option<&[usize]>,
        distinct: &mut AggregateDistinctSet,
    ) -> Result<bool> {
        let values = self.primitive.as_slice::<T>();
        let mut range = None::<(i128, i128)>;
        let bounded = visit_rows(values.len(), rows, |row| {
            if !(ALL_VALID || self.valid.value(row)) {
                return Ok(true);
            }
            let value = values[row]
                .widen()
                .ordinal()
                .ok_or_else(|| failed("dense native key is not an integer"))?;
            let (min, max) = range.map_or((value, value), |(min, max)| {
                (min.min(value), max.max(value))
            });
            range = Some((min, max));
            Ok(max - min < i128::from(AGGREGATE_DIRECT_DISTINCT_DENSE_RANGE_LIMIT))
        })?;
        let Some((min, max)) = range else {
            return Ok(false);
        };
        if !bounded {
            return Ok(false);
        }
        let len =
            usize::try_from(max - min + 1).map_err(|_| failed("dense native range overflow"))?;
        let mut used = vec![false; len];
        visit_rows(values.len(), rows, |row| {
            if ALL_VALID || self.valid.value(row) {
                let value = values[row]
                    .widen()
                    .ordinal()
                    .ok_or_else(|| failed("dense native key is not an integer"))?;
                let offset = usize::try_from(value - min)
                    .map_err(|_| failed("dense native offset overflow"))?;
                *used
                    .get_mut(offset)
                    .ok_or_else(|| failed("dense native offset outside range"))? = true;
            }
            Ok(true)
        })?;
        reserve_hash_set_capacity(
            distinct,
            used.iter().filter(|&&used| used).count(),
            "dense native numeric distinct",
        )?;
        for (offset, used) in used.into_iter().enumerate() {
            if used {
                let ordinal = min
                    + i128::try_from(offset).map_err(|_| failed("dense native index overflow"))?;
                distinct.insert(if self.signed() {
                    AggregateDistinctValue::Int64(
                        i64::try_from(ordinal)
                            .map_err(|_| failed("dense native signed value overflow"))?,
                    )
                } else {
                    AggregateDistinctValue::UInt64(
                        u64::try_from(ordinal)
                            .map_err(|_| failed("dense native unsigned value overflow"))?,
                    )
                });
            }
        }
        Ok(true)
    }
    fn sum_count_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        rows: Option<&[usize]>,
    ) -> Result<(u64, NumericAggregateSum)> {
        let values = self.primitive.as_slice::<T>();
        let mut count = 0u64;
        let mut sum = NumericAggregateSum::default();
        let mut add = |row: usize| -> Result<()> {
            let value = values
                .get(row)
                .ok_or_else(|| failed("native sum row index was out of bounds"))?;
            if !(ALL_VALID || self.valid.value(row)) {
                return Ok(());
            }
            let wide = value.widen();
            if let Some(ordinal) = wide.ordinal() {
                count = count
                    .checked_add(1)
                    .ok_or_else(|| failed("direct fused numeric count overflowed"))?;
                sum.add_i128(ordinal);
                return Ok(());
            }
            let value = wide.numeric();
            if !value.is_finite() {
                return Err(failed(
                    "direct fused numeric update encountered non-finite value",
                ));
            }
            count = count
                .checked_add(1)
                .ok_or_else(|| failed("direct fused numeric count overflowed"))?;
            sum.add(value, false);
            if !sum.is_finite() {
                return Err(failed("direct fused numeric sum became non-finite"));
            }
            Ok(())
        };
        if let Some(rows) = rows {
            for &row in rows {
                add(row)?;
            }
        } else {
            for row in 0..values.len() {
                add(row)?;
            }
        }
        Ok((count, sum))
    }
    pub(super) fn compare_count(
        &self,
        column: &str,
        op: ComparisonOp,
        rhs: &StatValue,
    ) -> Result<usize> {
        numeric_dispatch!(self, compare_typed, column, op, rhs, None)
    }
    pub(super) fn compare_rows(
        &self,
        column: &str,
        op: ComparisonOp,
        rhs: &StatValue,
    ) -> Result<Vec<usize>> {
        let mut rows = Vec::new();
        numeric_dispatch!(self, compare_typed, column, op, rhs, Some(&mut rows))?;
        Ok(rows)
    }
    fn compare_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        column: &str,
        op: ComparisonOp,
        rhs: &StatValue,
        mut rows: Option<&mut Vec<usize>>,
    ) -> Result<usize> {
        let Some(rhs) = T::Wide::compare_rhs(self.valid.true_count(), column, rhs)? else {
            return Ok(0);
        };
        let mut count = 0;
        for (row, &value) in self.primitive.as_slice::<T>().iter().enumerate() {
            if !(ALL_VALID || self.valid.value(row)) {
                continue;
            }
            let order = value
                .widen()
                .partial_cmp(&rhs)
                .ok_or_else(|| failed("numeric comparison encountered unordered values"))?;
            if comparison_op_matches_ordering(op, order) {
                count += 1;
                if let Some(rows) = rows.as_deref_mut() {
                    rows.push(row);
                }
            }
        }
        Ok(count)
    }
    pub(super) fn in_count(&self, column: &str, rhs: &[StatValue], negated: bool) -> Result<usize> {
        numeric_dispatch!(self, in_typed, column, rhs, negated, None)
    }
    pub(super) fn in_rows(
        &self,
        column: &str,
        rhs: &[StatValue],
        negated: bool,
    ) -> Result<Vec<usize>> {
        let mut rows = Vec::new();
        numeric_dispatch!(self, in_typed, column, rhs, negated, Some(&mut rows))?;
        Ok(rows)
    }
    fn in_typed<T: Numeric, const ALL_VALID: bool>(
        &self,
        column: &str,
        rhs: &[StatValue],
        negated: bool,
        mut rows: Option<&mut Vec<usize>>,
    ) -> Result<usize> {
        let rhs = T::Wide::in_rhs(column, rhs)?;
        let mut count = 0;
        for (row, &value) in self.primitive.as_slice::<T>().iter().enumerate() {
            let matched = T::Wide::contains(
                &rhs,
                (ALL_VALID || self.valid.value(row)).then(|| value.widen()),
            );
            if matched != negated {
                count += 1;
                if let Some(rows) = rows.as_deref_mut() {
                    rows.push(row);
                }
            }
        }
        Ok(count)
    }
}

trait Numeric: NativePType {
    type Wide: Wide;
    fn widen(self) -> Self::Wide;
}
macro_rules! numeric_types {
    ($wide:ty; $($ty:ty),+) => { $(impl Numeric for $ty {
        type Wide = $wide;
        fn widen(self) -> Self::Wide { <$wide>::from(self) }
    })+ };
}
numeric_types!(u64; u8, u16, u32, u64);
numeric_types!(i64; i8, i16, i32, i64);
numeric_types!(f64; f64);
impl Numeric for f16 {
    type Wide = f64;
    fn widen(self) -> f64 {
        shardloom_core::float_policy::widen_f16_bits(self.to_bits())
    }
}
impl Numeric for f32 {
    type Wide = f64;
    fn widen(self) -> f64 {
        shardloom_core::float_policy::widen_f32(self)
    }
}

trait Wide: Copy + PartialOrd {
    const INTEGER: bool;
    type List;
    fn stat(self) -> StatValue;
    fn distinct(self) -> AggregateDistinctValue;
    fn numeric(self) -> f64;
    fn integer(self) -> Option<AggregateIntegerKeyPart>;
    fn ordinal(self) -> Option<i128>;
    fn compare_rhs(len: usize, column: &str, rhs: &StatValue) -> Result<Option<Self>>;
    fn in_rhs(column: &str, rhs: &[StatValue]) -> Result<Self::List>;
    fn contains(list: &Self::List, value: Option<Self>) -> bool;
}
macro_rules! integer_wide {
    ($ty:ty, $variant:ident, $signed:expr, $bits:expr, $compare:ident, $list:ident) => {
        impl Wide for $ty {
            const INTEGER: bool = true;
            type List = TypedHashInList<Self>;
            fn stat(self) -> StatValue {
                StatValue::$variant(self)
            }
            fn distinct(self) -> AggregateDistinctValue {
                AggregateDistinctValue::$variant(self)
            }
            #[allow(clippy::cast_precision_loss)]
            fn numeric(self) -> f64 {
                self as f64
            }
            fn integer(self) -> Option<AggregateIntegerKeyPart> {
                Some(AggregateIntegerKeyPart {
                    bits: ($bits)(self),
                    signed: $signed,
                })
            }
            fn ordinal(self) -> Option<i128> {
                Some(i128::from(self))
            }
            fn compare_rhs(len: usize, column: &str, rhs: &StatValue) -> Result<Option<Self>> {
                $compare(len, None, column, rhs)
            }
            fn in_rhs(column: &str, rhs: &[StatValue]) -> Result<Self::List> {
                $list(column, rhs)
            }
            fn contains(list: &Self::List, value: Option<Self>) -> bool {
                value.map_or(list.null_matches, |value| list.values.contains(&value))
            }
        }
    };
}
integer_wide!(
    u64,
    UInt64,
    false,
    |value| value,
    coerce_compare_rhs_u64,
    coerce_in_list_rhs_u64
);
integer_wide!(
    i64,
    Int64,
    true,
    i64::cast_unsigned,
    coerce_compare_rhs_i64,
    coerce_in_list_rhs_i64
);
impl Wide for f64 {
    const INTEGER: bool = false;
    type List = TypedFloatInList;
    fn stat(self) -> StatValue {
        StatValue::Float64(self)
    }
    fn distinct(self) -> AggregateDistinctValue {
        AggregateDistinctValue::float(self)
    }
    fn numeric(self) -> f64 {
        self
    }
    fn integer(self) -> Option<AggregateIntegerKeyPart> {
        None
    }
    fn ordinal(self) -> Option<i128> {
        None
    }
    fn compare_rhs(len: usize, column: &str, rhs: &StatValue) -> Result<Option<Self>> {
        coerce_compare_rhs_f64(len, None, column, rhs)
    }
    fn in_rhs(column: &str, rhs: &[StatValue]) -> Result<Self::List> {
        coerce_in_list_rhs_f64(column, rhs)
    }
    fn contains(list: &Self::List, value: Option<Self>) -> bool {
        value.map_or(list.null_matches, |value| {
            float_in_list_contains(&list.values, value)
        })
    }
}

fn visit_rows(
    len: usize,
    rows: Option<&[usize]>,
    mut visit: impl FnMut(usize) -> Result<bool>,
) -> Result<bool> {
    if let Some(rows) = rows {
        for &row in rows {
            if row >= len {
                return Err(failed("native selected row index was out of bounds"));
            }
            if !visit(row)? {
                return Ok(false);
            }
        }
    } else {
        for row in 0..len {
            if !visit(row)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}
