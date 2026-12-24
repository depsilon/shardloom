//! An existence join with a single ordered comparison only needs the
//! smallest and largest non-null witnesses for each non-null key. For <>
//! either endpoint differs unless the whole group equals the probe value.
//! Equality can require an interior value and stays on the ordinary path.

use super::super::{
    native_relational_expression::{Kind as Expr, compare},
    native_relational_keys::{Cell, signed_key_hash},
    native_relational_probe_filter::BuildKeys,
};
use super::{
    ArrayRef, Batch, DType, LiveMemoryPool, NativeExecutionContext, ReservedVec, Result, RowIndex,
    Side, Spec, failed,
};
use shardloom_core::ComparisonOp;

struct Entry {
    key: i64,
    min: i64,
    max: i64,
}

pub(super) struct Extrema {
    entries: ReservedVec<Entry>,
    probe: usize,
    build: usize,
    op: ComparisonOp,
    reversed: bool,
}

fn signed(dtype: &DType) -> bool {
    matches!(dtype, DType::Primitive(p, _) if p.is_signed_int())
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
            probe,
            build,
            op,
            reversed,
        }))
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
        let key = batch.key(0)?;
        let column = batch.key(1)?;
        for row in 0..batch.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(k) = key.exact_i64(row)? else {
                continue;
            };
            let Some(value) = column.exact_i64(row)? else {
                continue;
            };
            let hash = signed_key_hash(k);
            let entries = &mut self.entries;
            let insert = index.prepare_insert(hash, context.cancellation(), |prior| {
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
                let entry = &mut entries.values[position];
                entry.min = entry.min.min(value);
                entry.max = entry.max.max(value);
            }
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
        let key = left.key(0)?;
        let column = values.key(0)?;
        for row in 0..left.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let mut matched = false;
            if let Some(k) = key.exact_i64(row)?
                && let Some(value) = column.exact_i64(row)?
                && let Some(pos) =
                    index.find(signed_key_hash(k), context.cancellation(), |prior| {
                        Ok(self.entries.values[prior].key == k)
                    })?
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
