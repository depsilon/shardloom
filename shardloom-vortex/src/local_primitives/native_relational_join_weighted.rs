//! A completed detail filter can reverse the direction of exact lookup.
//! Each distinct detail (key, group) carries its frequency. A signed
//! witness owns the number of build matches and true results per key.
//! Only matched detail representatives enter the ordinary group owner.

use super::{
    ArrayRef, Batch, DType, Expression, FieldNames, Join, NativeExecutionContext, ReservedVec,
    Result, RowIndex, RowSet, StructArray, Validity, failed, logical_field_from_native_array,
    vortex_error,
    witnesses::{Witnesses, signed_values},
};
use crate::local_primitives::{
    native_local_selection::view_rows, native_relational_aggregate::Aggregate,
    native_relational_order::Rows,
};
use shardloom_core::native_join_work::NativeJoinAggregateWork;

pub(in crate::local_primitives) struct Conditions<'a> {
    pub(in crate::local_primitives) key_field: &'a (String, DType),
    pub(in crate::local_primitives) group_field: &'a (String, DType),
    pub(in crate::local_primitives) group_name: &'a str,
    pub(in crate::local_primitives) value: &'a (String, DType),
    pub(in crate::local_primitives) output: &'a str,
    pub(in crate::local_primitives) predicates: [Option<&'a Expression>; 2],
}

#[derive(Clone, Copy, Default)]
pub(in crate::local_primitives) struct Matches {
    pub(in crate::local_primitives) rows: u64,
    pub(in crate::local_primitives) positive: [u64; 2],
}

impl Matches {
    fn repeated(self, weight: u64) -> Result<Self> {
        // Each true count is bounded by the number of matching build rows.
        let rows = self
            .rows
            .checked_mul(weight)
            .ok_or_else(|| failed("aggregate count overflow"))?;
        Ok(Self {
            rows,
            positive: self.positive.map(|value| value * weight),
        })
    }
}

struct Domain {
    keys: Witnesses<Matches>,
    index: RowIndex,
    cursor: Option<(usize, i64)>,
}

impl Domain {
    fn new(pairs: &RowSet<'_>, context: &NativeExecutionContext<'_>) -> Result<Self> {
        let mut keys = Witnesses::new(context.memory())?;
        let mut index = RowIndex::for_set(context.memory())?;
        for (_, batch) in pairs.table().batches() {
            keys.build_rows(
                &mut index,
                batch,
                0..batch.array.len(),
                Matches::default(),
                |_, _| {},
                context,
            )?;
        }
        let order = keys.finish(&mut index, None, context)?;
        index.seal_join(order, context.cancellation())?;
        let cursor = keys.ascending_keys().is_some().then_some((0, i64::MIN));
        Ok(Self {
            keys,
            index,
            cursor,
        })
    }

    fn collect(
        &mut self,
        batch: &Batch,
        conditions: &Conditions<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let direct = super::IntegerKey::bind(batch)?;
        let exact = signed_values(batch.key(0)?);
        let key = |row| match &direct {
            Some(input) => Ok(input.value(row)),
            None => exact(row),
        };
        let capacity = batch_rows.min(batch.array.len());
        let mut rows = ReservedVec::<usize>::with_capacity(context.memory(), capacity)?;
        let mut slots = ReservedVec::<usize>::with_capacity(context.memory(), capacity)?;
        for start in (0..batch.array.len()).step_by(batch_rows) {
            context.check_cancelled()?;
            rows.values.clear();
            slots.values.clear();
            for row in start..start.saturating_add(batch_rows).min(batch.array.len()) {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let Some(value) = key(row)? else { continue };
                let slot = if let Some((position, last)) = &mut self.cursor
                    && value >= *last
                    && let Some(at) = self.keys.ascending_keys()
                {
                    *last = value;
                    while at(*position).is_some_and(|key| key < value) {
                        *position += 1;
                        if (*position).is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                    }
                    (at(*position) == Some(value)).then_some(*position)
                } else {
                    self.cursor = None;
                    self.keys.lookup(&self.index, value, context)?
                };
                if let Some(slot) = slot {
                    rows.values.push(row);
                    slots.values.push(slot);
                }
            }
            if rows.values.is_empty() {
                continue;
            }
            let selected = column(
                &batch.array,
                &conditions.value.0,
                conditions.output,
                &rows.values,
                context,
            )?;
            // A comparison against NULL is not TRUE. Neither conditional
            // contribution is inferred from the complement of the other.
            for (m, check) in conditions.predicates.iter().flatten().enumerate() {
                let mask = check.filter_mask(&selected, context)?;
                for (i, &slot) in slots.values.iter().enumerate() {
                    if i.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    let counts = self.keys.value_mut(slot);
                    if m == 0 {
                        counts.rows += 1;
                    }
                    counts.positive[m] += u64::from(mask.value(i));
                }
            }
        }
        Ok(())
    }
}

fn column(
    array: &ArrayRef,
    source: &str,
    name: &str,
    rows: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let original = logical_field_from_native_array(array, source)?;
    let selected = view_rows(&original, Rows::Positions(rows), context)?;
    StructArray::try_new(
        [name].into_iter().collect::<FieldNames>(),
        vec![selected],
        rows.len(),
        Validity::NonNullable,
    )
    .map_err(vortex_error)
    .map(vortex::array::IntoArray::into_array)
}

impl Join<'_> {
    pub(in crate::local_primitives) fn consume_weighted(
        self,
        conditions: &Conditions<'_>,
        records: &[ArrayRef],
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        context.check_cancelled()?;
        let _names = crate::native_payload_schema::reserve_names(context.memory(), 2, |i| {
            [&conditions.key_field.0, &conditions.group_field.0][i]
        })?;
        let fields = [conditions.key_field.clone(), conditions.group_field.clone()];
        let _fields = crate::native_payload_schema::reserve_fields(&fields, context)?;
        let names = [fields[0].0.clone(), fields[1].0.clone()];
        let mut pairs = RowSet::new(&fields, &names, context.memory())?;
        let mut weights = ReservedVec::<u64>::new(context.memory())?;
        for page in records {
            let ordinals = pairs.intern_batch(page.clone(), context, batch_rows)?;
            weights.reserve(pairs.rows() - weights.values.len())?;
            weights.values.resize(pairs.rows(), 0);
            for (i, &slot) in ordinals.values.iter().enumerate() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                weights.values[slot] = weights.values[slot]
                    .checked_add(1)
                    .ok_or_else(|| failed("aggregate count overflow"))?;
            }
        }
        let mut domain = Domain::new(&pairs, context)?;
        let _payload = crate::native_payload_schema::reserve_names(context.memory(), 1, |_| {
            conditions.output
        })?;
        if domain.keys.len() != 0 {
            for (_, batch) in self.right.batches() {
                domain.collect(batch, conditions, context, batch_rows)?;
            }
        }
        let width = self.spec.columns.len() as u64;
        drop(self);
        let mut work = domain.index.join_work()?;
        work.direct_aggregate = NativeJoinAggregateWork {
            chains_considered: 1,
            source_batches_direct: records.len() as u64,
            ..Default::default()
        };
        let mut selected = ReservedVec::new(context.memory())?;
        let mut contributions = ReservedVec::new(context.memory())?;
        // Publish in first *matched* order. An earlier detail with no
        // matching key must not choose its group's output position.
        for (start, batch) in pairs.table().batches() {
            selected.values.clear();
            contributions.values.clear();
            let key = signed_values(batch.key(0)?);
            let mut n = 0_u64;
            for row in 0..batch.array.len() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let Some(key) = key(row)? else { continue };
                let slot = domain
                    .keys
                    .lookup(&domain.index, key, context)?
                    .ok_or_else(|| failed("missing conditional join key"))?;
                let counts = *domain.keys.value(slot);
                if counts.rows != 0 {
                    let weighted = counts.repeated(weights.values[start + row])?;
                    n = n
                        .checked_add(weighted.rows)
                        .ok_or_else(|| failed("direct join row count overflow"))?;
                    selected.push(row)?;
                    contributions.push(weighted)?;
                }
            }
            if n == 0 {
                continue;
            }
            let name = conditions.group_name;
            let _alias =
                crate::native_payload_schema::reserve_names(context.memory(), 1, |_| name)?;
            let array = column(
                &batch.array,
                &conditions.group_field.0,
                name,
                &selected.values,
                context,
            )?;
            aggregate.consume_weighted_group(array, &contributions.values, context, batch_rows)?;
            work.direct_aggregate.merge(NativeJoinAggregateWork {
                match_batches: 1,
                match_rows: n,
                aggregate_rows: n,
                validated_cells: n
                    .checked_mul(width)
                    .ok_or_else(|| failed("direct join validation count overflow"))?,
                ..Default::default()
            })?;
        }
        context.record_native_join_work(&work)
    }
}

#[cfg(test)]
mod tests {
    use super::Matches;

    #[test]
    fn conditional_multiplicity_checks_the_complete_pair_count() {
        let counts = Matches {
            rows: u64::MAX,
            positive: [u64::MAX, 0],
        };
        assert_eq!(counts.repeated(0).unwrap().rows, 0);
        assert_eq!(counts.repeated(1).unwrap().positive, [u64::MAX, 0]);
        assert!(counts.repeated(2).is_err());
    }
}
