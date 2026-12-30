//! The exact grouping owner accepts either an ordinary batch or bounded
//! references to matched source values. Only new group payloads escape.

use super::{
    native_local_selection::view_rows,
    native_payload::CopyPolicy,
    native_relational_batch::{Batch, copy_batch, failed, index_array, take_column},
    native_relational_keys::{Cell, IntegerGroups, KeyColumn, KeyLookupCache},
    native_relational_order::Rows as Positions,
    native_relational_set::{Contributions, IndexedBatch},
    vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::hash::Hasher as _;
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames},
    validity::Validity,
};

pub(super) trait Rows {
    /// Exactly one physical key row per logical row, in the same order.
    /// Derived measures and match frames cannot lend this identity.
    fn key_batch(&self) -> Option<&Batch> {
        None
    }

    /// Only a DISTINCT measure can prove the integer axis and resolved
    /// group ordinal for a pair. A decline must not visit any input.
    fn visit_contributions(
        &self,
        _previous: Option<Contributions>,
        _context: &NativeExecutionContext<'_>,
        _resolve: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Option<Contributions>> {
        Ok(None)
    }
    fn len(&self) -> usize;
    fn hash(&self, row: usize, nulls_equal: bool) -> Result<Option<u64>>;
    fn equal_batch(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        nulls_equal: bool,
    ) -> Result<bool>;
    fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool>;
    // Only a validated match frame can reuse logical integer axes.
    fn key_cache(
        &self,
        context: &NativeExecutionContext<'_>,
        previous: Option<IntegerGroups>,
    ) -> Result<Option<KeyLookupCache<'_>>>;
    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: Positions<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef>;
    /// Only fresh input owns a dictionary whose codes may recur in a later
    /// batch. A merged partial already carries unique rows and retained hashes.
    fn dictionary_input(&self) -> Option<&Batch> {
        None
    }
}

impl Rows for Batch {
    fn key_batch(&self) -> Option<&Batch> {
        Some(self)
    }

    fn len(&self) -> usize {
        self.array.len()
    }
    fn hash(&self, row: usize, nulls_equal: bool) -> Result<Option<u64>> {
        self.hash(row, nulls_equal)
    }
    fn equal_batch(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        batch.equal(other, self, row, nulls_equal)
    }
    fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool> {
        self.equal(row, self, other, nulls_equal)
    }
    fn key_cache(
        &self,
        context: &NativeExecutionContext<'_>,
        previous: Option<IntegerGroups>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        drop(previous);
        self.key_cache(context)
    }
    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: Positions<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        copy_batch(
            &view_rows(&self.array, rows, context)?,
            fields,
            None,
            CopyPolicy::ValidateValues,
            &[],
            context,
        )
    }
    fn dictionary_input(&self) -> Option<&Batch> {
        Some(self)
    }
}

// A partial can lend its hash when it owns one. Membership, equality and
// publication still use the same loop as newly read batches.
impl Rows for IndexedBatch<'_> {
    fn key_batch(&self) -> Option<&Batch> {
        Some(self.batch())
    }

    fn len(&self) -> usize {
        self.batch().len()
    }

    fn hash(&self, row: usize, _nulls_equal: bool) -> Result<Option<u64>> {
        self.retained_hash(row).map(Some)
    }

    fn equal_batch(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        self.batch().equal(row, batch, other, nulls_equal)
    }

    fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool> {
        self.batch().equal(row, self.batch(), other, nulls_equal)
    }

    fn key_cache(
        &self,
        _context: &NativeExecutionContext<'_>,
        _previous: Option<IntegerGroups>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        // Each input position is already unique in this partial.
        Ok(None)
    }

    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: Positions<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        self.batch().gather(fields, rows, context)
    }
}

/// Both input batches and retained partials use their own row coordinates.
/// Resolve the group lazily, and reuse a stored pair hash only if its ordinal
/// survives translation. Only published group and value columns are retained.
pub(super) struct DistinctMeasureRows<'a, G> {
    pub(super) measure_column: &'a ArrayRef,
    pub(super) measure_values: &'a KeyColumn,
    pub(super) group_count: usize,
    pub(super) group_at: G,
}

impl<'a, G> Rows for DistinctMeasureRows<'a, G>
where
    G: Fn(usize) -> Result<(usize, Option<IndexedBatch<'a>>)>,
{
    fn len(&self) -> usize {
        self.measure_values.len()
    }

    fn visit_contributions(
        &self,
        previous: Option<Contributions>,
        context: &NativeExecutionContext<'_>,
        resolve: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Option<Contributions>> {
        let KeyColumn::Numeric(values) = self.measure_values else {
            return Ok(None);
        };
        Contributions::visit(
            previous,
            values,
            self.group_count,
            context,
            |row| (self.group_at)(row).map(|(group, _)| group),
            resolve,
        )
    }

    fn hash(&self, row: usize, _nulls_equal: bool) -> Result<Option<u64>> {
        let (group, retained) = (self.group_at)(row)?;
        if let Some(batch) = retained {
            return batch.retained_hash(row).map(Some);
        }
        let mut hash = rustc_hash::FxHasher::default();
        hash.write_u8(2);
        hash.write_u64(u64::try_from(group).map_err(vortex_error)?);
        // DISTINCT measures omit null inputs even for a null-equal group set.
        // The value hash already checks top-level validity.
        if !self.measure_values.hash_into(row, &mut hash)? {
            return Ok(None);
        }
        Ok(Some(hash.finish()))
    }

    fn equal_batch(
        &self,
        row: usize,
        batch: &Batch,
        other: usize,
        nulls_equal: bool,
    ) -> Result<bool> {
        let group = u64::try_from((self.group_at)(row)?.0).map_err(vortex_error)?;
        let other_group = batch
            .key_column(0)
            .ok_or_else(|| failed("distinct group key column is absent"))?
            .cell(other)?;
        if other_group != Cell::NonnegativeInteger(group) {
            return Ok(false);
        }
        let other_value = batch
            .key_column(1)
            .ok_or_else(|| failed("distinct value key column is absent"))?;
        self.measure_values
            .equals_at(row, other_value, other, nulls_equal)
    }

    fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool> {
        if (self.group_at)(row)?.0 != (self.group_at)(other)?.0 {
            return Ok(false);
        }
        self.measure_values
            .equals_at(row, self.measure_values, other, nulls_equal)
    }

    fn key_cache(
        &self,
        _context: &NativeExecutionContext<'_>,
        _previous: Option<IntegerGroups>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        Ok(None)
    }

    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: Positions<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let ordinals = index_array(rows.len(), false, context, |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            Ok(Some((self.group_at)(rows.at(row))?.0))
        })?;
        let values = view_rows(self.measure_column, rows, context)?;
        let value_dtype = fields
            .get(1)
            .map(|(_, dtype)| dtype)
            .ok_or_else(|| failed("distinct measure output schema is incomplete"))?;
        let column = take_column(&values, None, value_dtype, context)?;
        StructArray::try_new(
            FieldNames::from(["group", "value"]),
            vec![ordinals, column],
            rows.len(),
            Validity::NonNullable,
        )
        .map_err(vortex_error)
        .map(vortex::array::IntoArray::into_array)
    }
}
