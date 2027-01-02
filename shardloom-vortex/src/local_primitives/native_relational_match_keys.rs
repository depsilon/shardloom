//! Hold one view of each common probe or grouping key for the lifetime of
//! its validated match frame. The views borrow original positions or an
//! already selected value. They never escape to a later frame or range.

use super::{
    ArrayRef, Batch, DType, Input, IntoArray, KeyView, NativeExecutionContext, Origin, Positions,
    ProbeRows, ReservedVec, Result, Rows, failed, result_batch, vortex_error,
};
use crate::local_primitives::native_relational_keys::{IntegerGroups, KeyLookupCache};
use std::hash::Hasher as _;
use vortex::array::{
    arrays::StructArray, dtype::FieldNames, memory::HostMemorySessionExt as _, validity::Validity,
};

pub(in crate::local_primitives) struct BoundKeys<'a> {
    input: &'a Input<'a>,
    // These are the same two positions admitted by KeyLookupCache. Wider
    // keys keep their original tail without an extra allocation per flush.
    first: Option<KeyView<'a>>,
    second: Option<KeyView<'a>>,
}

impl Input<'_> {
    pub(in crate::local_primitives) fn bind_keys(&self) -> Result<BoundKeys<'_>> {
        let mut views = self.keys.iter().map(|&origin| self.view(origin));
        Ok(BoundKeys {
            input: self,
            first: views.next().transpose()?,
            second: views.next().transpose()?,
        })
    }
}

impl<'a> BoundKeys<'a> {
    fn views(&self) -> impl Iterator<Item = Result<KeyView<'a>>> + '_ {
        let tail = self.input.keys.get(2..).unwrap_or_default();
        self.first
            .into_iter()
            .chain(self.second)
            .map(Ok)
            .chain(tail.iter().map(|&origin| self.input.view(origin)))
    }

    /// Only the two cached views can be replaced without extending the
    /// lifetime or allocation of a wider key. Keep every other coordinate.
    pub(in crate::local_primitives) fn group(&self, index: usize) -> Result<KeyView<'a>> {
        match index {
            0 => self.first,
            1 => self.second,
            _ => None,
        }
        .ok_or_else(|| failed("projected group has no bound match coordinate"))
    }

    pub(in crate::local_primitives) fn with_projected_group<'b>(
        &'b self,
        index: usize,
        values: &'b super::KeyColumn,
    ) -> Result<BoundKeys<'b>> {
        if values.len() != self.len() {
            return Err(failed("projected group changed match cardinality"));
        }
        let mut keys = BoundKeys {
            input: self.input,
            first: self.first,
            second: self.second,
        };
        let slot = match index {
            0 => &mut keys.first,
            1 => &mut keys.second,
            _ => return Err(failed("projected group is outside the bound keys")),
        };
        *slot
            .as_mut()
            .ok_or_else(|| failed("projected group key is absent"))? = KeyView::Direct(values);
        Ok(keys)
    }

    pub(in crate::local_primitives) fn matched_decimal(&self, origin: Origin) -> Result<ArrayRef> {
        let KeyView::Direct(super::KeyColumn::Decimal(column)) = self.measure(origin)? else {
            return Err(failed("matched decimal is missing its selected owner"));
        };
        Ok(column.storage().as_ref().clone())
    }

    pub(in crate::local_primitives) fn measure(&self, origin: Origin) -> Result<KeyView<'a>> {
        self.input.view(origin)
    }
}

impl ProbeRows for BoundKeys<'_> {
    fn checked_input(&self, proof: super::Checked<'_>) -> Result<&Input<'_>> {
        if !std::ptr::eq(self.input.frame, proof.frame)
            || !std::ptr::eq(self.input.fact, proof.fact)
            || !std::ptr::eq(self.input.dimensions, proof.dimensions)
        {
            return Err(failed(
                "probe validation belongs to a different match or source",
            ));
        }
        Ok(self.input)
    }

    fn first_key(&self) -> Result<KeyView<'_>> {
        self.first.ok_or_else(|| failed("probe key is absent"))
    }

    fn probe_pair(&self) -> Option<(KeyView<'_>, Option<KeyView<'_>>)> {
        (self.input.keys.len() <= 2).then_some((self.first?, self.second))
    }
}

impl Rows for BoundKeys<'_> {
    fn len(&self) -> usize {
        self.input.frame.len()
    }

    fn hash(&self, row: usize, nulls_equal: bool) -> Result<Option<u64>> {
        let mut hash = rustc_hash::FxHasher::default();
        for view in self.views() {
            let (key, row) = view?.at(row)?;
            if !key.hash_into(row, &mut hash)? && !nulls_equal {
                return Ok(None);
            }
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
        for (index, view) in self.views().enumerate() {
            let (key, row) = view?.at(row)?;
            if !batch.key(index)?.equals_at(other, key, row, nulls_equal)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn equal(&self, row: usize, other: usize, nulls_equal: bool) -> Result<bool> {
        for view in self.views() {
            let view = view?;
            let (key, row) = view.at(row)?;
            let (right, other) = view.at(other)?;
            if !key.equals_at(row, right, other, nulls_equal)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn key_cache(
        &self,
        context: &NativeExecutionContext<'_>,
        previous: Option<IntegerGroups>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        // Only the validated match domain reaches aggregation. Each key may
        // already be selected, or address a different borrowed source.
        let Some(first) = self.first else {
            return Ok(None);
        };
        if self.input.keys.len() > 2 {
            return Ok(None);
        }
        if let (Some(slots), Some(second)) = (previous, self.second)
            && let Some(cache) = slots.bind(first, second, context)?
        {
            return Ok(Some(cache));
        }
        KeyLookupCache::for_validated_matches(
            first,
            self.second,
            context.memory(),
            context.cancellation(),
        )
    }

    fn gather(
        &self,
        fields: &[(String, DType)],
        rows: Positions<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if fields.len() != self.input.keys.len() {
            return Err(failed("matched group field arity changed"));
        }
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(fields.len())?;
        for ((_, dtype), view) in fields.iter().zip(self.views()) {
            context.check_cancelled()?;
            let view = view?;
            columns
                .values
                .push(result_batch::build_column_with_float_policy(
                    dtype,
                    rows.len(),
                    &context.native_session().host_allocator(),
                    context.float_policy(),
                    |position| {
                        let (key, row) = view.at(rows.at(position))?;
                        key.borrowed_value(row)
                    },
                )?);
        }
        let (columns, _ownership) = columns.into_parts();
        StructArray::try_new(
            fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<FieldNames>(),
            columns,
            rows.len(),
            Validity::NonNullable,
        )
        .map(IntoArray::into_array)
        .map_err(vortex_error)
    }
}
