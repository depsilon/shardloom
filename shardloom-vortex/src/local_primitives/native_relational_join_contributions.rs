//! Count qualifying occurrences only after both witnesses are complete.
//! A non-null key with no non-null identity has no entry. Once a second
//! qualifying identity appears, no possible detail row can survive.

use super::super::{
    native_relational_aggregate::Aggregate,
    result_batch::{self, Value},
};
use super::{
    ArrayRef, Batch, DType, Join, NativeExecutionContext, ReservedVec, Result, Summary, failed,
    logical_field_from_native_array, vortex_error,
    witnesses::{Witnesses, signed_values},
};
use vortex::array::{
    IntoArray as _, arrays::StructArray, dtype::FieldNames, memory::HostMemorySessionExt as _,
    validity::Validity,
};

#[derive(Clone, Copy, Debug)]
pub(super) struct Population {
    first: i64,
    selected: i64,
    count: u64,
    several: bool,
    excluded: bool,
}

impl Population {
    pub(super) fn row(identity: i64, qualifies: bool) -> Self {
        Self {
            first: identity,
            selected: identity,
            count: u64::from(qualifies),
            several: false,
            excluded: false,
        }
    }

    pub(super) fn merge(&mut self, other: Self) {
        self.several |= other.several || self.first != other.first;
        if other.count != 0 {
            self.excluded |= other.excluded || self.count != 0 && self.selected != other.selected;
            self.selected = other.selected;
            // The directory checks its total input population before
            // adding any batch or range. Each count is a subset of it.
            self.count += other.count;
        }
    }

    fn contribution(self) -> Option<(i64, u64)> {
        (self.several && self.count != 0 && !self.excluded).then_some((self.selected, self.count))
    }
}

pub(in crate::local_primitives) struct Contributions<'a> {
    keys: &'a Witnesses<Population>,
    index: &'a super::RowIndex,
}

impl Join<'_> {
    pub(in crate::local_primitives) fn contributions(&self) -> Result<Contributions<'_>> {
        let Some(Summary::Ordered(bounds)) = &self.summary else {
            return Err(failed("paired COUNT requires ordered witnesses"));
        };
        if !self.build_finished {
            return Err(failed("paired COUNT requires complete witnesses"));
        }
        Ok(Contributions {
            keys: bounds.populations()?,
            index: &self.index,
        })
    }
}

impl Contributions<'_> {
    /// Probe dimensions with at most one pair of signed identities per
    /// eligible key. No source payload or predicate operands are retained.
    pub(in crate::local_primitives) fn produce(
        &self,
        fields: &[(String, DType); 2],
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let capacity = batch_rows.min(self.keys.len());
        if capacity == 0 {
            return context.check_cancelled();
        }
        let _names =
            crate::native_payload_schema::reserve_names(context.memory(), 2, |i| &fields[i].0)?;
        let mut candidates = ReservedVec::with_capacity(context.memory(), capacity)?;
        let mut publish = |pairs: &[[i64; 2]]| {
            context.check_cancelled()?;
            let page = result_batch::build(
                fields,
                pairs.len(),
                pairs.len().saturating_mul(2 * (size_of::<i64>() + 1)),
                &context.native_session().host_allocator(),
                context.memory(),
                context.float_policy(),
                |row, column| Ok(Value::Int(pairs[row][column])),
            )?;
            consume(page)
        };
        for (position, (key, state)) in self.keys.entries().enumerate() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some((identity, _)) = state.contribution() {
                candidates.values.push([key, identity]);
                if candidates.values.len() == capacity {
                    publish(&candidates.values)?;
                    candidates.values.clear();
                }
            }
        }
        if !candidates.values.is_empty() {
            publish(&candidates.values)?;
        }
        context.check_cancelled()
    }

    /// These are the same checked keys the positive witness would have
    /// probed. A duplicated dimension match receives the weight again.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::local_primitives) fn consume(
        &self,
        page: ArrayRef,
        key: &str,
        group: &str,
        dtype: &DType,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let values = logical_field_from_native_array(&page, group)?;
        let name = aggregate.count_key_name(values.dtype())?;
        let _names = crate::native_payload_schema::reserve_names(context.memory(), 1, |_| name)?;
        let array = StructArray::try_new(
            [name].into_iter().collect::<FieldNames>(),
            vec![values],
            page.len(),
            Validity::NonNullable,
        )
        .map_err(vortex_error)?
        .into_array();
        let groups = Batch::with_names(array, [name], context)?;
        let mut weights = ReservedVec::with_capacity(context.memory(), page.len())?;
        let keys = Batch::with_names(page, [key], context)?;
        let at = signed_values(keys.key(0)?);
        for row in 0..keys.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let k = at(row)?.ok_or_else(|| failed("paired COUNT lost a non-null key"))?;
            let (_, weight) = self
                .keys
                .lookup(self.index, k, context)?
                .and_then(|i| self.keys.value(i).contribution())
                .ok_or_else(|| failed("paired COUNT lost a complete key"))?;
            weights.values.push(weight);
        }
        aggregate.consume_join_counts(&groups, &weights.values, dtype, context, batch_rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Row = (Option<i64>, bool);

    fn summarize(rows: &[Row]) -> Option<Population> {
        rows.iter()
            .filter_map(|(v, hit)| v.map(|id| Population::row(id, *hit)))
            .reduce(|mut a, b| {
                a.merge(b);
                a
            })
    }

    fn literal(rows: &[Row]) -> Option<(i64, u64)> {
        let mut result = None;
        for &(id, selected) in rows {
            let (Some(id), true) = (id, selected) else {
                continue;
            };
            let different = |(other, _): &Row| other.is_some_and(|other| other != id);
            if rows.iter().any(different) && !rows.iter().any(|r| r.1 && different(r)) {
                let (_, n) = result.get_or_insert((id, 0));
                *n += 1;
            }
        }
        result
    }

    #[test]
    fn counted_witnesses_match_both_literal_tests_on_every_partition() {
        let mut cases = 0;
        let mut splits = 0;
        let ids = [None, Some(i64::MIN), Some(1), Some(i64::MAX)];
        for len in 0..=5 {
            for mut pattern in 0..8_usize.pow(len) {
                let rows = (0..len)
                    .map(|_| {
                        let v = pattern % 8;
                        pattern /= 8;
                        (ids[v / 2], v % 2 == 0)
                    })
                    .collect::<Vec<_>>();
                let expected = literal(&rows);
                assert_eq!(
                    summarize(&rows).and_then(Population::contribution),
                    expected
                );
                cases += 1;
                for i in 0..=rows.len() {
                    let merged = [summarize(&rows[..i]), summarize(&rows[i..])]
                        .into_iter()
                        .flatten()
                        .reduce(|mut a, b| {
                            a.merge(b);
                            a
                        });
                    assert_eq!(
                        merged.and_then(Population::contribution),
                        expected,
                        "{rows:?} at {i}"
                    );
                    splits += 1;
                }
            }
        }
        assert_eq!((cases, splits), (37_449, 219_345));
    }
}
