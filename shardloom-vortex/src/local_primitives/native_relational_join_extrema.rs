//! An existence join with a single ordered comparison only needs the
//! smallest and largest non-null witnesses for each non-null key. For <>
//! either endpoint differs unless the whole group equals the probe value.
//! Equality can require an interior value and stays on the ordinary path.

use super::super::{
    native_relational_expression::{Kind as Expr, compare},
    native_relational_keys::{Cell, KeyColumn, ordinal, signed_key_hash},
    native_relational_probe_filter::BuildKeys,
};
use super::{
    ArrayRef, Batch, DType, JoinKeys, LiveMemoryPool, NativeExecutionContext, ReservedVec, Result,
    RowIndex, Sequence, Side, Spec, failed,
};
use shardloom_core::ComparisonOp;

struct Entry {
    key: i64,
    min: i64,
    max: i64,
}

impl Entry {
    fn update(&mut self, value: i64) {
        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }
}

pub(super) struct Extrema {
    sequence: Option<Sequence>,
    entries: ReservedVec<Entry>,
    probe: usize,
    build: usize,
    op: ComparisonOp,
    reversed: bool,
}

fn signed(dtype: &DType) -> bool {
    matches!(dtype, DType::Primitive(p, _) if p.is_signed_int())
}

// Bind original-width integer buffers once per page. A changed physical
// type must retain the ordinary exact conversion (including float policy).
fn signed_values(key: &KeyColumn) -> impl Fn(usize) -> Result<Option<i64>> + '_ {
    let column = match key {
        KeyColumn::Numeric(owner) if owner.is_integer() => Some(owner.bind_column()),
        _ => None,
    };
    move |row| match column {
        Some(column) => Ok(ordinal(column, row)?.and_then(|value| i64::try_from(value).ok())),
        None => key.exact_i64(row),
    }
}

impl Spec {
    /// The planner and builder must agree on the same bound operands. This
    /// proof admits only a single signed key and an ordered, two-sided test.
    pub(in crate::local_primitives) fn ordered_witnesses(
        &self,
        left: &[(String, DType)],
    ) -> Option<(usize, usize, ComparisonOp, bool)> {
        let condition = self.condition.as_ref()?;
        let Expr::Compare(lhs, op, rhs) = &condition.expression.kind else {
            return None;
        };
        let (Expr::Column(first), Expr::Column(second)) = (&lhs.kind, &rhs.kind) else {
            return None;
        };
        let ([probe], [build], [(name, dtype)]) = (
            self.left_keys.as_slice(),
            self.right_keys.as_slice(),
            self.right_key_fields.as_slice(),
        ) else {
            return None;
        };
        if !self.short_circuit()
            || self.asof.is_some()
            || self.needs_build_columns()
            || name != build
            || !signed(dtype)
            || !left.iter().any(|(n, t)| n == probe && signed(t))
            || *op == ComparisonOp::Eq
            || !signed(&lhs.dtype)
            || !signed(&rhs.dtype)
        {
            return None;
        }
        let position = |name: &str| condition.fields.iter().position(|(n, _)| n == name);
        let (i, j) = (position(first)?, position(second)?);
        let (probe, build) = match (condition.columns[i].0, condition.columns[j].0) {
            (Side::Left, Side::Right) => (i, j),
            (Side::Right, Side::Left) => (j, i),
            _ => return None,
        };
        Some((probe, build, *op, probe == j))
    }
}

impl Extrema {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.values.len()
    }

    pub(super) fn bind(
        spec: &Spec,
        left: &[(String, DType)],
        memory: &LiveMemoryPool,
    ) -> Result<Option<Self>> {
        let Some((probe, build, op, reversed)) = spec.ordered_witnesses(left) else {
            return Ok(None);
        };
        Ok(Some(Self {
            entries: ReservedVec::new(memory)?,
            sequence: Some(Sequence::default()),
            probe,
            build,
            op,
            reversed,
        }))
    }

    fn index_prefix(
        &mut self,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // The prefix contains one entry per non-null key in encounter
        // order. Its min and max are final for every row seen so far.
        for (position, entry) in self.entries.values.iter().enumerate() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let insert = index.prepare_insert(
                signed_key_hash(entry.key),
                context.cancellation(),
                |prior| Ok(self.entries.values[prior].key == entry.key),
            )?;
            if insert.insert_unique(position, |_| Ok(()))? != (position, true) {
                return Err(failed("ordered existence keys changed before hashing"));
            }
        }
        self.sequence = None;
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<JoinKeys> {
        if let Some(sequence) = &self.sequence {
            if let Some(keys) = sequence
                .completed_unique(self.entries.values.iter().map(|entry| entry.key), context)?
            {
                return Ok(keys);
            }
            self.index_prefix(index, context)?;
        }
        Ok(JoinKeys::Membership(None))
    }

    fn observe(
        &mut self,
        index: &mut RowIndex,
        k: i64,
        value: i64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(sequence) = &mut self.sequence {
            match sequence.observe(k) {
                Some(true) => {
                    return self.entries.push(Entry {
                        key: k,
                        min: value,
                        max: value,
                    });
                }
                Some(false) => {
                    let entry = self
                        .entries
                        .values
                        .last_mut()
                        .ok_or_else(|| failed("ordered witness is absent"))?;
                    entry.update(value);
                    return Ok(());
                }
                None => self.index_prefix(index, context)?,
            }
        }
        let entries = &mut self.entries;
        let insert = index.prepare_insert(signed_key_hash(k), context.cancellation(), |prior| {
            Ok(entries.values[prior].key == k)
        })?;
        let (position, fresh) = insert.insert_unique(entries.values.len(), |_| {
            entries.push(Entry {
                key: k,
                min: value,
                max: value,
            })
        })?;
        if !fresh {
            entries.values[position].update(value);
        }
        Ok(())
    }

    fn lookup(
        &self,
        index: &RowIndex,
        key: i64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        if let Some(order) = index.consecutive() {
            return Ok(order.entry(key));
        }
        if let Some(runs) = index.runs() {
            return Ok(runs.entry(key));
        }
        index.find(signed_key_hash(key), context.cancellation(), |prior| {
            Ok(self.entries.values[prior].key == key)
        })
    }

    pub(super) fn build(
        &mut self,
        spec: &Spec,
        index: &mut RowIndex,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let condition = spec
            .condition
            .as_ref()
            .ok_or_else(|| failed("missing existence condition"))?;
        let batch = Batch::with_names(
            array,
            [&spec.right_keys[0], &condition.columns[self.build].1],
            context,
        )?;
        let key = signed_values(batch.key(0)?);
        let column = signed_values(batch.key(1)?);
        for row in 0..batch.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(k) = key(row)? else {
                continue;
            };
            let Some(value) = column(row)? else {
                continue;
            };
            self.observe(index, k, value, context)?;
        }
        context.check_cancelled()
    }

    pub(super) fn probe(
        &self,
        spec: &Spec,
        index: &RowIndex,
        left: &Batch,
        context: &NativeExecutionContext<'_>,
        emit: &mut impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        let condition = spec
            .condition
            .as_ref()
            .ok_or_else(|| failed("missing existence condition"))?;
        let values = Batch::with_names(
            left.array.clone(),
            [&condition.columns[self.probe].1],
            context,
        )?;
        let key = signed_values(left.key(0)?);
        let column = signed_values(values.key(0)?);
        for row in 0..left.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let mut matched = false;
            if let Some(k) = key(row)?
                && let Some(value) = column(row)?
                && let Some(pos) = self.lookup(index, k, context)?
            {
                let entry = &self.entries.values[pos];
                let accepts = |witness: i64| {
                    let order = value.cmp(&witness);
                    compare(
                        if self.reversed {
                            order.reverse()
                        } else {
                            order
                        },
                        self.op,
                    )
                };
                matched = accepts(entry.min) || accepts(entry.max);
            }
            if spec.keep_unpaired_left(matched) {
                emit(row, None)?;
            }
        }
        context.check_cancelled()
    }
}

impl BuildKeys for Extrema {
    fn representative(&self, row: usize) -> Result<Option<(Cell, bool)>> {
        let key = self.entries.values[row].key;
        let cell = if key < 0 {
            Cell::NegativeInteger(key)
        } else {
            Cell::NonnegativeInteger(key.cast_unsigned())
        };
        Ok(Some((cell, false)))
    }
}
