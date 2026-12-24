//! An existence join with a single ordered comparison only needs the
//! smallest and largest non-null witnesses for each non-null key. For <>
//! either endpoint differs unless the whole group equals the probe value.
//! Equality can require an interior value and stays on the ordinary path.

use super::super::native_relational_expression::{Kind as Expr, compare};
use super::witnesses::{Witnesses, dense_signed, signed, signed_values};
use super::{
    ArrayRef, Batch, DType, LiveMemoryPool, NativeExecutionContext, Result, RowIndex, Side, Spec,
    failed,
};
use shardloom_core::ComparisonOp;

#[derive(Clone, Copy)]
pub(super) struct Bounds {
    min: i64,
    max: i64,
}

impl Bounds {
    fn single(value: i64) -> Self {
        Self {
            min: value,
            max: value,
        }
    }

    fn merge(&mut self, value: Self) {
        self.min = self.min.min(value.min);
        self.max = self.max.max(value.max);
    }
}

pub(super) struct Extrema {
    pub(super) witnesses: Witnesses<Bounds>,
    probe: usize,
    build: usize,
    op: ComparisonOp,
    reversed: bool,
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
        if !self.signed_existence(left)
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
            witnesses: Witnesses::new(memory)?,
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
        if let (Some(keys), Some(values)) = (dense_signed(key), dense_signed(column)) {
            return self.witnesses.observe_runs(
                index,
                keys,
                |row| Bounds::single(values[row]),
                Bounds::merge,
                context,
            );
        }
        let key = signed_values(key);
        let column = signed_values(column);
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
            self.witnesses
                .observe(index, k, Bounds::single(value), Bounds::merge, context)?;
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
                && let Some(position) = self.witnesses.lookup(index, k, context)?
            {
                let entry = self.witnesses.value(position);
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
