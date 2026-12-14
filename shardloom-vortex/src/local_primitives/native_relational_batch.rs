//! Native row owners and bounded late payload gathering shared by operators.

use super::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_numeric_owner::NativeNumericOwner,
    native_payload,
    native_relational_keys::{Cell, KeyColumn, KeyLookupCache, Preparation},
    result_batch, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::live_memory::LiveMemoryPool;
use std::hash::Hasher as _;
use vortex::array::{
    ArrayRef, Columnar, IntoArray as _, VortexSessionExecute as _,
    arrays::{PrimitiveArray, StructArray},
    builtins::ArrayBuiltins as _,
    dtype::{DType, FieldNames, Nullability, PType},
    memory::HostMemorySessionExt as _,
    validity::Validity,
};

#[cfg(test)]
#[path = "native_relational_position_tests.rs"]
mod position_tests;

#[path = "native_relational_numeric_gather.rs"]
mod numeric_gather;

#[path = "native_relational_dictionary_gather.rs"]
mod dictionary_gather;

#[path = "native_relational_gather.rs"]
mod gather;
pub(super) use gather::{Gather, SourceRow};

pub(super) fn failed(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native relational execution: {reason}; no fallback execution was attempted"
    ))
}

pub(super) struct Batch {
    pub(super) array: ArrayRef,
    keys: ReservedVec<KeyColumn>,
}

impl Batch {
    pub(super) fn from_prepared_keys(array: ArrayRef, keys: ReservedVec<KeyColumn>) -> Self {
        Self { array, keys }
    }

    pub(super) fn new(
        array: ArrayRef,
        key_names: &[String],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::from_names(
            array,
            key_names.iter().map(String::as_str),
            context,
            Preparation::Hash,
        )
    }

    pub(super) fn from_key_names<'a>(
        array: ArrayRef,
        names: impl ExactSizeIterator<Item = &'a str>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::from_names(array, names, context, Preparation::Hash)
    }

    pub(super) fn for_ordering(
        array: ArrayRef,
        key_names: &[String],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::from_names(
            array,
            key_names.iter().map(String::as_str),
            context,
            Preparation::Values,
        )
    }

    pub(super) fn for_membership(
        array: ArrayRef,
        key_names: &[String],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::from_names(
            array,
            key_names.iter().map(String::as_str),
            context,
            Preparation::HashOnDemand,
        )
    }

    pub(super) fn with_names<const N: usize>(
        array: ArrayRef,
        key_names: [&str; N],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::from_names(array, key_names.into_iter(), context, Preparation::Hash)
    }

    fn from_names<'a>(
        array: ArrayRef,
        key_names: impl ExactSizeIterator<Item = &'a str>,
        context: &NativeExecutionContext<'_>,
        purpose: Preparation,
    ) -> Result<Self> {
        #[cfg(test)]
        let _join_cost = super::native_relational_join_cost::key_preparation();
        let mut keys = ReservedVec::new(context.memory())?;
        keys.reserve(key_names.len())?;
        let mut execution = context.native_session().create_execution_ctx();
        for name in key_names {
            context.check_cancelled()?;
            let column = logical_field_from_native_array(&array, name)?;
            keys.values.push(KeyColumn::prepare(
                &column,
                &mut execution,
                context.memory(),
                context.cancellation(),
                purpose,
                context.float_policy(),
            )?);
        }
        Ok(Self { array, keys })
    }

    /// Input observations exclude gathered keys retained for equality checks.
    #[cfg(all(test, debug_assertions))]
    pub(super) fn observe_membership_input(&self, names: &[String]) {
        use super::native_relational_observation::{MembershipKeyPreparation, record};
        record(|counts| {
            for (name, key) in names.iter().zip(&self.keys.values) {
                let column = logical_field_from_native_array(&self.array, name)
                    .expect("membership key was just bound");
                counts
                    .membership_key_preparations
                    .push(MembershipKeyPreparation {
                        name: name.clone(),
                        rows: column.len(),
                        input_encoding: column.encoding_id().to_string(),
                        dtype: column.dtype().to_string(),
                        numeric: matches!(key, KeyColumn::Numeric(_)),
                    });
            }
        });
    }

    pub(super) fn validate_keys(&self, row: usize) -> Result<()> {
        self.validate_key_prefix(row, self.keys.values.len())
    }

    pub(super) fn validate_key_prefix(&self, row: usize, keys: usize) -> Result<()> {
        let columns = self
            .keys
            .values
            .get(..keys)
            .ok_or_else(|| failed("key prefix exceeds bound arity"))?;
        for column in columns {
            column.validate_at(row)?;
        }
        Ok(())
    }

    pub(super) fn key(&self, key: usize) -> Result<&KeyColumn> {
        self.keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound scalar key is absent"))
    }

    pub(super) fn key_cache(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        KeyLookupCache::for_columns(&self.keys.values, context.memory(), context.cancellation())
    }

    /// Cache identities for just the grouping columns, excluding ordering
    /// and payload keys even when those occur between the two group keys.
    pub(super) fn projected_key_cache(
        &self,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        let memory = context.memory();
        let cancellation = context.cancellation();
        match *projection {
            [key] => KeyLookupCache::for_columns([self.key(key)?], memory, cancellation),
            [first, second] => KeyLookupCache::for_columns(
                [self.key(first)?, self.key(second)?],
                memory,
                cancellation,
            ),
            _ => Ok(None),
        }
    }

    pub(super) fn hash(&self, row: usize, nulls_equal: bool) -> Result<Option<u64>> {
        self.hash_prefix(row, self.keys.values.len(), nulls_equal)
    }

    pub(super) fn hash_prefix(
        &self,
        row: usize,
        keys: usize,
        nulls_equal: bool,
    ) -> Result<Option<u64>> {
        let mut hash = rustc_hash::FxHasher::default();
        let columns = self
            .keys
            .values
            .get(..keys)
            .ok_or_else(|| failed("key prefix exceeds bound arity"))?;
        for column in columns {
            if !column.hash_into(row, &mut hash)? && !nulls_equal {
                return Ok(None);
            }
        }
        Ok(Some(hash.finish()))
    }

    pub(super) fn equal(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        if self.keys.values.len() != other.keys.values.len() {
            return Err(failed("key arity changed after binding"));
        }
        self.equal_prefix(row, other, other_row, self.keys.values.len(), nulls_equal)
    }

    pub(super) fn equal_prefix(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
        keys: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        let left = self
            .keys
            .values
            .get(..keys)
            .ok_or_else(|| failed("key prefix exceeds bound arity"))?;
        let right = other
            .keys
            .values
            .get(..keys)
            .ok_or_else(|| failed("key prefix exceeds bound arity"))?;
        for (left, right) in left.iter().zip(right) {
            if !left.equals_at(row, right, other_row, nulls_equal)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn key_is_null(&self, row: usize, key: usize) -> Result<bool> {
        self.keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound key is absent"))?
            .is_null(row)
    }

    pub(super) fn key_column(&self, index: usize) -> Option<&KeyColumn> {
        self.keys.values.get(index)
    }

    pub(super) fn raw_cell(&self, row: usize, key: usize) -> Result<Cell> {
        self.keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound scalar key is absent"))?
            .raw_cell(row)
    }

    pub(super) fn hash_key(&self, row: usize, key: usize) -> Result<Option<u64>> {
        let column = self
            .keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound scalar key is absent"))?;
        let mut hash = rustc_hash::FxHasher::default();
        Ok(column.hash_into(row, &mut hash)?.then(|| hash.finish()))
    }

    pub(super) fn compare_key(
        &self,
        row: usize,
        other: &Self,
        other_row: usize,
        key: usize,
    ) -> Result<std::cmp::Ordering> {
        self.keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound order key is absent"))?
            .compare_at(
                row,
                other
                    .keys
                    .values
                    .get(key)
                    .ok_or_else(|| failed("bound order key is absent"))?,
                other_row,
            )
    }

    pub(super) fn variable_dict_epoch(
        &self,
    ) -> Option<(
        &super::native_relational_keys::VariableDomain,
        &vortex::mask::Mask,
        &super::native_numeric_owner::NativeNumericOwner,
        bool,
    )> {
        if self.keys.values.len() != 1 {
            return None;
        }
        let KeyColumn::Variable(values) = &self.keys.values[0] else {
            return None;
        };
        values.dict_epoch()
    }
}

/// One borrow of two rows for the entire lexicographic comparison. Every
/// compared field shares the same batch coordinates, including NULL checks.
pub(super) struct RowPair<'a> {
    left: &'a Batch,
    a: usize,
    right: &'a Batch,
    b: usize,
}

impl<'a> RowPair<'a> {
    pub(super) fn new(left: &'a Batch, a: usize, right: &'a Batch, b: usize) -> Self {
        Self { left, a, right, b }
    }

    pub(super) fn compare(&self, key: usize) -> Result<std::cmp::Ordering> {
        self.left.compare_key(self.a, self.right, self.b, key)
    }

    pub(super) fn ordered(
        &self,
        key: usize,
        descending: bool,
        nulls: Option<crate::relational_query::VortexRelationalNullOrder>,
    ) -> Result<std::cmp::Ordering> {
        super::native_relational_order::compare_key(
            descending,
            nulls,
            self.left.key_is_null(self.a, key)?,
            self.right.key_is_null(self.b, key)?,
            || self.compare(key),
        )
    }
}

struct Segment {
    start: usize,
    batch: Batch,
}

pub(super) struct Table {
    segments: ReservedVec<Segment>,
    rows: usize,
    // Nonzero only when every segment but the last has exactly this width
    // and the last is at most this wide. No per-row location array.
    stride: usize,
}

impl Table {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            segments: ReservedVec::new(memory)?,
            rows: 0,
            stride: 0,
        })
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    /// Borrow retained batches in source order without resolving row ordinals.
    pub(super) fn batches(
        &self,
    ) -> impl ExactSizeIterator<Item = (usize, &Batch)> + DoubleEndedIterator + Clone {
        self.segments
            .values
            .iter()
            .map(|segment| (segment.start, &segment.batch))
    }

    /// Establish only the metadata half of an ordered-input proof. Owners must
    /// already have validated every compared value in their original order.
    /// No new key preparation, row lookup, allocation or payload visit occurs.
    pub(super) fn has_uniform_order_domain(
        &self,
        keys: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.order_domain_checks += 1);
        let Some(first) = self.segments.values.first() else {
            return Ok(true);
        };
        let Some(reference) = first.batch.keys.values.get(..keys) else {
            return Ok(false);
        };
        for (batch_index, (_, batch)) in self.batches().enumerate() {
            if batch_index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(columns) = batch.keys.values.get(..keys) else {
                return Ok(false);
            };
            for (key_index, (column, first)) in columns.iter().zip(reference).enumerate() {
                if key_index.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if column.len() != batch.array.len() || !column.same_flat_order_domain(first) {
                    return Ok(false);
                }
            }
        }
        context.check_cancelled()?;
        Ok(true)
    }

    pub(super) fn push(&mut self, batch: Batch) -> Result<std::ops::Range<usize>> {
        let start = self.rows;
        let end = start
            .checked_add(batch.array.len())
            .ok_or_else(|| failed("row count overflow"))?;
        if end != start {
            let length = end - start;
            self.segments.push(Segment { start, batch })?;
            // Update only after admission. Appending after a short tail makes
            // it an interior segment, invalidating the arithmetic proof.
            if start == 0 {
                self.stride = length;
            } else if self.stride != 0
                && (length > self.stride || !start.is_multiple_of(self.stride))
            {
                self.stride = 0;
            }
            self.rows = end;
        }
        Ok(start..end)
    }

    /// An owned batch followed by one temporary input can keep its exact
    /// prefix without gathering. Compare source positions, never key values.
    pub(super) fn retain_first_if_unchanged(&mut self, selected: &[usize]) -> bool {
        let [_, incoming] = self.segments.values.as_slice() else {
            return false;
        };
        if incoming.start != selected.len() || selected.iter().copied().ne(0..incoming.start) {
            return false;
        }
        self.rows = incoming.start;
        self.stride = self.rows;
        self.segments.values.pop();
        true
    }

    fn locate(&self, row: usize) -> Result<(usize, usize)> {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.row_location_searches += 1);
        if row >= self.rows {
            return Err(failed("row ordinal exceeds retained native input"));
        }
        if row < self.stride {
            return Ok((0, row));
        }
        if let Some(segment) = row.checked_div(self.stride) {
            return Ok((segment, row % self.stride));
        }
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.row_location_binary_searches += 1;
        });
        let segment = self
            .segments
            .values
            .partition_point(|segment| segment.start <= row)
            - 1;
        Ok((segment, row - self.segments.values[segment].start))
    }

    /// Resolve once when a comparator visits several keys of the same row.
    pub(super) fn locate_batch(&self, row: usize) -> Result<(&Batch, usize)> {
        let (segment, local) = self.locate(row)?;
        Ok((&self.segments.values[segment].batch, local))
    }

    pub(super) fn pair(&self, left: usize, right: usize) -> Result<RowPair<'_>> {
        let (a, arow) = self.locate_batch(left)?;
        let (b, brow) = self.locate_batch(right)?;
        Ok(RowPair::new(a, arow, b, brow))
    }

    pub(super) fn hash(&self, row: usize, nulls_equal: bool) -> Result<Option<u64>> {
        let (segment, local) = self.locate(row)?;
        self.segments.values[segment].batch.hash(local, nulls_equal)
    }

    pub(super) fn hash_prefix(
        &self,
        row: usize,
        keys: usize,
        nulls_equal: bool,
    ) -> Result<Option<u64>> {
        let (segment, local) = self.locate(row)?;
        self.segments.values[segment]
            .batch
            .hash_prefix(local, keys, nulls_equal)
    }

    pub(super) fn equal_prefix(
        &self,
        row: usize,
        other: usize,
        keys: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        let (segment, local) = self.locate(row)?;
        let (other_segment, other_local) = self.locate(other)?;
        self.segments.values[segment].batch.equal_prefix(
            local,
            &self.segments.values[other_segment].batch,
            other_local,
            keys,
            nulls_equal,
        )
    }

    pub(super) fn equal_prefix_batch(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        keys: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        let (segment, local) = self.locate(row)?;
        self.segments.values[segment]
            .batch
            .equal_prefix(local, batch, other, keys, nulls_equal)
    }

    /// Compare a retained right key to the corresponding left-batch key.
    pub(super) fn compare_batch_key(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        key: usize,
    ) -> Result<std::cmp::Ordering> {
        let (segment, local) = self.locate(row)?;
        let right = self.segments.values[segment]
            .batch
            .keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound right key is absent"))?;
        let left = batch
            .keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound left key is absent"))?;
        right.compare_at(local, left, other)
    }

    pub(super) fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool> {
        let (segment, local) = self.locate(row)?;
        let (other_segment, other_local) = self.locate(other)?;
        self.segments.values[segment].batch.equal(
            local,
            &self.segments.values[other_segment].batch,
            other_local,
            nulls_equal,
        )
    }

    pub(super) fn equal_batch(
        &self,
        row: usize,
        batch: &Batch,
        batch_row: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        let (segment, local) = self.locate(row)?;
        self.segments.values[segment]
            .batch
            .equal(local, batch, batch_row, nulls_equal)
    }

    pub(super) fn compare_key(
        &self,
        left: usize,
        right: usize,
        key: usize,
    ) -> Result<std::cmp::Ordering> {
        self.pair(left, right)?.compare(key)
    }

    pub(super) fn key_is_null(&self, row: usize, key: usize) -> Result<bool> {
        let (segment, row) = self.locate(row)?;
        self.segments.values[segment]
            .batch
            .keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound order key is absent"))?
            .is_null(row)
    }

    /// Borrow one retained native key owner without reconstructing row payload.
    pub(super) fn key(&self, row: usize, key: usize) -> Result<(&KeyColumn, usize)> {
        let (segment, row) = self.locate(row)?;
        let column = self.segments.values[segment]
            .batch
            .keys
            .values
            .get(key)
            .ok_or_else(|| failed("bound scalar key is absent"))?;
        Ok((column, row))
    }

    pub(super) fn hash_key(&self, row: usize, key: usize) -> Result<Option<u64>> {
        let (batch, row) = self.locate_batch(row)?;
        batch.hash_key(row, key)
    }
}

/// The whole source extent bounds a position. Output cardinality alone
/// cannot prove that an address fits. Semantic ordinal fields stay U64.
pub(super) fn index_type(source_len: usize) -> PType {
    if source_len <= usize::from(u16::MAX) + 1 {
        PType::U16
    } else {
        PType::U64
    }
}

pub(crate) fn take_indices(
    source_len: usize,
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
    value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    take_indices_in(
        source_len,
        rows,
        nullable,
        context,
        &context.native_session().host_allocator(),
        value,
    )
}

/// Nested copies use the same coordinate validation under their own allocator.
pub(super) fn take_indices_in(
    source_len: usize,
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
    allocator: &vortex::array::memory::HostAllocatorRef,
    mut value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    index_column(
        index_type(source_len),
        rows,
        nullable,
        context,
        allocator,
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let coordinate = value(row)?;
            if coordinate.is_some_and(|c| c >= source_len) {
                return Err(failed("gather index exceeds native input"));
            }
            Ok(coordinate)
        },
    )
}

/// Ordinal values and list offsets are part of the logical output.
pub(crate) fn index_array(
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
    value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    index_column(
        PType::U64,
        rows,
        nullable,
        context,
        &context.native_session().host_allocator(),
        value,
    )
}

fn index_column(
    ptype: PType,
    rows: usize,
    nullable: bool,
    context: &NativeExecutionContext<'_>,
    allocator: &vortex::array::memory::HostAllocatorRef,
    mut value: impl FnMut(usize) -> Result<Option<usize>>,
) -> Result<ArrayRef> {
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| {
        counts.take_index_bytes = counts
            .take_index_bytes
            .saturating_add((rows as u64).saturating_mul(ptype.byte_width() as u64));
    });
    let dtype = DType::Primitive(
        ptype,
        if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        },
    );
    result_batch::build_column_with_float_policy(
        &dtype,
        rows,
        allocator,
        context.float_policy(),
        |row| {
            Ok(match value(row)? {
                Some(row) => result_batch::Value::UInt(u64::try_from(row).map_err(vortex_error)?),
                None => result_batch::Value::Null,
            })
        },
    )
}

/// Copy selected values into independent native storage. An absent index
/// means the complete source in its original order. An explicit gather is
/// never assumed to be identity, even if it has the same cardinality.
pub(crate) fn take_column<'a>(
    array: &ArrayRef,
    indices: impl Into<Option<&'a ArrayRef>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    take_column_with_policy(
        array,
        indices.into(),
        dtype,
        native_payload::CopyPolicy::ValidateValues,
        context,
    )
}

fn take_column_with_policy(
    array: &ArrayRef,
    indices: Option<&ArrayRef>,
    dtype: &DType,
    policy: native_payload::CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    if float16_promotion(array.dtype(), dtype) {
        let selected = select_rows(array, indices)?;
        let float_policy = if policy == native_payload::CopyPolicy::PreserveUnobserved {
            shardloom_core::FloatPolicy::Extended
        } else {
            context.float_policy()
        };
        return promote_float16(&selected, dtype, float_policy, context);
    }
    if matches!(dtype, DType::Decimal(..))
        || native_payload::is_nested(dtype)
        || (policy == native_payload::CopyPolicy::PreserveUnobserved
            && matches!(
                dtype,
                DType::Primitive(PType::F16 | PType::F32 | PType::F64, _)
            ))
    {
        return native_payload::take_with_policy(array, indices, dtype, policy, context);
    }
    if let Some(output) = numeric_gather::try_copy(array, indices, dtype, context)? {
        return Ok(output);
    }
    if let Some(output) = dictionary_gather::try_copy(array, indices, dtype, context)? {
        return Ok(output);
    }
    let mut execution = context.native_session().create_execution_ctx();
    let selected = select_column(array, indices, dtype, &mut execution)?;
    if dtype == &DType::Null {
        // The provider has checked selection and cardinality. Untyped NULL
        // intermediates have no value buffers to compact; projection gives
        // them a typed carrier before they become result columns.
        context.check_cancelled()?;
        return Ok(selected);
    }
    // Compact final selected values into allocator-owned native buffers. This
    // explicit copy prevents small string views retaining whole source domains;
    // buffer credits then survive output clones, slices and the producer.
    // As at the native payload-copy boundary, prepare selected numeric storage
    // and validity once. Selection, casts and finite-value validation retain
    // their existing boundaries; unsupported leaves keep scalar diagnostics.
    let numeric = if matches!(dtype, DType::Primitive(..))
        || crate::native_payload_schema::temporal_storage(dtype).is_some()
    {
        let primitive = result_batch::scalar_storage(&selected, &mut execution)?
            .execute::<PrimitiveArray>(&mut execution)
            .map_err(vortex_error)?;
        Some(NativeNumericOwner::new(primitive, &mut execution)?)
    } else {
        None
    };
    let output = if let Some(numeric) = &numeric {
        result_batch::copy_numeric_column(
            dtype,
            numeric.primitive(),
            numeric.validity(),
            &execution.host_allocator(),
            context.float_policy(),
            || context.check_cancelled(),
        )?
    } else {
        let variable = result_batch::VariableValues::try_new(&selected, &mut execution)?;
        #[cfg(test)]
        super::native_relational_join_cost::leaf_copy(selected.len(), variable.is_some());
        if let Some(variable) = variable {
            variable.copy_column(dtype, selected.len(), &mut execution, || {
                context.check_cancelled()
            })?
        } else {
            result_batch::build_column_with_float_policy(
                dtype,
                selected.len(),
                &execution.host_allocator(),
                context.float_policy(),
                |row| {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    result_batch::scalar_value(&selected, row, &mut execution)
                },
            )?
        }
    };
    context.check_cancelled()?;
    Ok(output)
}

pub(super) fn float16_promotion(source: &DType, target: &DType) -> bool {
    matches!(
        (source, target),
        (
            DType::Primitive(PType::F16, _),
            DType::Primitive(PType::F64, _)
        )
    )
}

/// Common-type promotion writes the final Float64 output directly from selected
/// Float16 storage. Ordinary provider casts may quiet signaling NaNs; the shared
/// numeric owner uses the exact bit bridge and observes only valid selected rows.
pub(super) fn promote_float16(
    selected: &ArrayRef,
    dtype: &DType,
    float_policy: shardloom_core::FloatPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if !float16_promotion(selected.dtype(), dtype) {
        return Err(failed("Float16 promotion requires a Float64 result"));
    }
    let mut execution = context.native_session().create_execution_ctx();
    let primitive = selected
        .clone()
        .execute::<PrimitiveArray>(&mut execution)
        .map_err(vortex_error)?;
    let values =
        NativeNumericOwner::new_with_float_policy(primitive, &mut execution, float_policy)?;
    let output = result_batch::build_numeric_column::<f64>(
        dtype,
        selected.len(),
        &context.native_session().host_allocator(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let value = values.numeric_value(row)?;
            if let Some(value) = value {
                result_batch::validate_numeric_output(value, float_policy)?;
            }
            Ok(value)
        },
    )?;
    context.check_cancelled()?;
    Ok(output)
}

/// A selection from an explicit permutation can still be consecutive in
/// one output batch. Check every position: equal endpoints and cardinality
/// alone do not exclude interior duplicates, missing rows or reordering.
pub(super) fn consecutive_start(
    count: usize,
    context: &NativeExecutionContext<'_>,
    at: impl Fn(usize) -> Option<usize>,
) -> Result<Option<usize>> {
    context.check_cancelled()?;
    if count == 0 {
        return Ok(Some(0));
    }
    let Some(first) = at(0) else {
        return Ok(None);
    };
    for row in 1..count {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let Some(expected) = first.checked_add(row) else {
            return Ok(None);
        };
        if at(row) != Some(expected) {
            return Ok(None);
        }
    }
    Ok(Some(first))
}

/// Masks select unique rows in source order. Only matching endpoints and
/// cardinality prove a single nonempty run. Neither a bare count nor an
/// arbitrary gather has this property.
pub(crate) fn mask_run(mask: &vortex::mask::Mask) -> Option<std::ops::Range<usize>> {
    let start = mask.first()?;
    let end = mask.last()?.checked_add(1)?;
    (end.checked_sub(start)? == mask.true_count()).then_some(start..end)
}

fn select_rows(array: &ArrayRef, indices: Option<&ArrayRef>) -> Result<ArrayRef> {
    match indices {
        Some(indices) => array.take(indices.clone()).map_err(vortex_error),
        None => Ok(array.clone()),
    }
}

fn select_column(
    array: &ArrayRef,
    indices: Option<&ArrayRef>,
    dtype: &DType,
    execution: &mut vortex::array::ExecutionCtx,
) -> Result<ArrayRef> {
    Ok(select_rows(array, indices)?
        .cast(dtype.clone())
        .map_err(vortex_error)?
        .execute::<Columnar>(execution)
        .map_err(vortex_error)?
        .into_array())
}

pub(super) fn take_batch(
    array: &ArrayRef,
    fields: &[(String, DType)],
    rows: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    take_batch_with_policy(
        array,
        fields,
        rows,
        native_payload::CopyPolicy::ValidateValues,
        context,
    )
}

pub(super) fn take_batch_with_policy(
    array: &ArrayRef,
    fields: &[(String, DType)],
    rows: &[usize],
    policy: native_payload::CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let selection = super::native_local_selection::Take::bind(
        array.len(),
        super::native_relational_order::Rows::Positions(rows),
        context,
    )?;
    let (array, indices) = selection.parts(array, context)?;
    copy_batch(&array, fields, indices, policy, &[], context)
}

/// A full input or an already bounded native slice needs no row index.
/// An explicit take retains its original order, multiplicity and nulls.
pub(super) fn copy_batch(
    array: &ArrayRef,
    fields: &[(String, DType)],
    indices: Option<&ArrayRef>,
    policy: native_payload::CopyPolicy,
    unobserved_fields: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let mut columns = ReservedVec::new(context.memory())?;
    copy_columns(
        array,
        fields,
        indices,
        policy,
        unobserved_fields,
        &mut columns,
        context,
    )?;
    let (columns, _ownership) = columns.into_parts();
    StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        indices.map_or(array.len(), ArrayRef::len),
        Validity::NonNullable,
    )
    .map_err(vortex_error)
    .map(vortex::array::IntoArray::into_array)
}

pub(super) fn copy_columns(
    array: &ArrayRef,
    fields: &[(String, DType)],
    indices: Option<&ArrayRef>,
    policy: native_payload::CopyPolicy,
    unobserved_fields: &[usize],
    columns: &mut ReservedVec<ArrayRef>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    context.check_cancelled()?;
    columns.reserve(fields.len())?;
    for (index, (name, dtype)) in fields.iter().enumerate() {
        columns.values.push(take_column_with_policy(
            &logical_field_from_native_array(array, name)?,
            indices,
            dtype,
            if unobserved_fields.contains(&index) {
                native_payload::CopyPolicy::PreserveUnobserved
            } else {
                policy
            },
            context,
        )?);
    }
    Ok(())
}
