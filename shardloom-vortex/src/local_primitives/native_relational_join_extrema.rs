//! An existence join with a single ordered comparison only needs the
//! smallest and largest non-null witnesses for each non-null key. For <>
//! either endpoint differs unless the whole group equals the probe value.
//! Equality can require an interior value and stays on the ordinary path.

use super::super::native_relational_expression::{Kind as Expr, compare};
use super::super::native_relational_index::UniqueMarks;
use super::super::native_relational_probe_filter::BuildKeys;
use super::ReservedVec;
use super::contributions::Population;
use super::witnesses::{Witnesses, signed, signed_values};
use super::{
    ArrayRef, Batch, DType, LiveMemoryPool, NativeExecutionContext, Result, RowIndex, Side, Spec,
    failed,
};
use super::{Expression, JoinKeys};
use shardloom_core::ComparisonOp;
use std::sync::Arc;

#[derive(Clone, Copy)]
pub(super) struct Bounds {
    min: i64,
    max: i64,
}

impl Bounds {
    // min > max is empty, including when the only real value is i64::MIN or MAX.
    const EMPTY: Self = Self {
        min: i64::MAX,
        max: i64::MIN,
    };

    fn accepts(self, value: i64, op: ComparisonOp, reversed: bool) -> bool {
        let test = |witness: i64| {
            let order = value.cmp(&witness);
            compare(if reversed { order.reverse() } else { order }, op)
        };
        self.min <= self.max && (test(self.min) || test(self.max))
    }

    fn merge(&mut self, value: Self) {
        self.min = self.min.min(value.min);
        self.max = self.max.max(value.max);
    }
}

fn merge_pair(state: &mut [Bounds; 2], value: [Bounds; 2]) {
    state[0].merge(value[0]);
    state[1].merge(value[1]);
}

// Keep both sets of bounds inline at one ordinal. A single condition
// still stores just two endpoints per key.
enum Directory {
    Single(Witnesses<Bounds>),
    Counted {
        witnesses: Witnesses<Population>,
        predicate: Arc<Expression>,
        rows: u64,
    },
    Paired {
        witnesses: Witnesses<[Bounds; 2]>,
        predicate: Arc<Expression>,
        op: ComparisonOp,
        reversed: bool,
    },
}

pub(super) struct Extrema {
    directory: Directory,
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
            directory: Directory::Single(Witnesses::new(memory)?),
            probe,
            build,
            op,
            reversed,
        }))
    }

    pub(super) fn exclude(
        &mut self,
        predicate: Arc<Expression>,
        op: ComparisonOp,
        reversed: bool,
        memory: &LiveMemoryPool,
    ) -> Result<()> {
        if !matches!(&self.directory, Directory::Single(keys) if keys.len() == 0) {
            return Err(failed("ordered exclusion requires an empty witness index"));
        }
        self.directory = Directory::Paired {
            witnesses: Witnesses::new(memory)?,
            predicate,
            op,
            reversed,
        };
        Ok(())
    }

    pub(super) fn count_selected(
        &mut self,
        predicate: Arc<Expression>,
        memory: &LiveMemoryPool,
    ) -> Result<()> {
        if self.op != ComparisonOp::NotEq
            || !matches!(&self.directory, Directory::Single(keys) if keys.len() == 0)
        {
            return Err(failed("paired COUNT requires new inequality witnesses"));
        }
        self.directory = Directory::Counted {
            witnesses: Witnesses::new(memory)?,
            predicate,
            rows: 0,
        };
        Ok(())
    }

    pub(super) fn populations(&self) -> Result<&Witnesses<Population>> {
        match &self.directory {
            Directory::Counted { witnesses, .. } => Ok(witnesses),
            _ => Err(failed("paired COUNT has no qualifying population")),
        }
    }

    pub(super) fn len(&self) -> usize {
        match &self.directory {
            Directory::Single(witnesses) => witnesses.len(),
            Directory::Paired { witnesses, .. } => witnesses.len(),
            Directory::Counted { witnesses, .. } => witnesses.len(),
        }
    }

    pub(super) fn keys(&self) -> &dyn BuildKeys {
        match &self.directory {
            Directory::Single(witnesses) => witnesses,
            Directory::Paired { witnesses, .. } => witnesses,
            Directory::Counted { witnesses, .. } => witnesses,
        }
    }

    pub(super) fn mark(&self, context: &NativeExecutionContext<'_>) -> Result<Option<UniqueMarks>> {
        match &self.directory {
            Directory::Single(keys) => keys.mark(context),
            Directory::Paired { witnesses, .. } => witnesses.mark(context),
            Directory::Counted { witnesses, .. } => witnesses.mark(context),
        }
    }

    pub(super) fn finish(
        &mut self,
        index: &mut RowIndex,
        pages: Option<ReservedVec<UniqueMarks>>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<JoinKeys> {
        match &mut self.directory {
            Directory::Single(witnesses) => witnesses.finish(index, pages, context),
            Directory::Paired { witnesses, .. } => witnesses.finish(index, pages, context),
            Directory::Counted { witnesses, .. } => witnesses.finish(index, pages, context),
        }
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
        match &mut self.directory {
            Directory::Single(witnesses) => accumulate(
                witnesses,
                index,
                &batch,
                context,
                |_, bounds| bounds,
                Bounds::merge,
            ),
            Directory::Counted {
                witnesses,
                predicate,
                rows,
            } => {
                *rows = rows
                    .checked_add(batch.array.len() as u64)
                    .ok_or_else(|| failed("paired COUNT batch size overflow"))?;
                let mask = predicate.filter_mask(&batch.array, context)?;
                accumulate(
                    witnesses,
                    index,
                    &batch,
                    context,
                    |row, bounds| Population::row(bounds.min, mask.value(row)),
                    Population::merge,
                )
            }
            Directory::Paired {
                witnesses,
                predicate,
                ..
            } => {
                // The mask uses the original row coordinates, even across
                // NULL keys, NULL values or a late switch to hashing.
                let mask = predicate.filter_mask(&batch.array, context)?;
                accumulate(
                    witnesses,
                    index,
                    &batch,
                    context,
                    |row, bounds| {
                        [
                            bounds,
                            if mask.value(row) {
                                bounds
                            } else {
                                Bounds::EMPTY
                            },
                        ]
                    },
                    merge_pair,
                )
            }
        }
    }

    fn matches(
        &self,
        key: i64,
        value: i64,
        index: &RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        match &self.directory {
            Directory::Single(witnesses) => {
                Ok(witnesses
                    .lookup(index, key, context)?
                    .is_some_and(|position| {
                        witnesses
                            .value(position)
                            .accepts(value, self.op, self.reversed)
                    }))
            }
            Directory::Counted { .. } => Err(failed("paired COUNT cannot probe detail rows")),
            Directory::Paired {
                witnesses,
                op,
                reversed,
                ..
            } => Ok(witnesses
                .lookup(index, key, context)?
                .is_some_and(|position| {
                    let [all, filtered] = witnesses.value(position);
                    all.accepts(value, self.op, self.reversed)
                        && !filtered.accepts(value, *op, *reversed)
                })),
        }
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
            {
                matched = self.matches(k, value, index, context)?;
            }
            if spec.keep_unpaired_left(matched) {
                emit(row, None)?;
            }
        }
        context.check_cancelled()
    }
}

/// The bound columns and comparison senses are identical on each range.
pub(super) struct Layout {
    positions: (usize, usize, ComparisonOp, bool),
    reduction: Reduction,
}

enum Reduction {
    Single,
    Paired(Arc<Expression>, ComparisonOp, bool),
    Counted(Arc<Expression>),
}

impl Extrema {
    pub(super) fn layout(&self) -> Layout {
        let reduction = match &self.directory {
            Directory::Single(_) => Reduction::Single,
            Directory::Counted { predicate, .. } => Reduction::Counted(Arc::clone(predicate)),
            Directory::Paired {
                predicate,
                op,
                reversed,
                ..
            } => Reduction::Paired(Arc::clone(predicate), *op, *reversed),
        };
        Layout {
            positions: (self.probe, self.build, self.op, self.reversed),
            reduction,
        }
    }

    pub(super) fn merge(
        &mut self,
        index: &mut RowIndex,
        other: &Self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        match (&mut self.directory, &other.directory) {
            (Directory::Single(target), Directory::Single(other)) => {
                target.merge(index, other, Bounds::merge, context)
            }
            (
                Directory::Paired {
                    witnesses: target, ..
                },
                Directory::Paired {
                    witnesses: other, ..
                },
            ) => target.merge(index, other, merge_pair, context),
            (
                Directory::Counted {
                    witnesses: target,
                    rows,
                    ..
                },
                Directory::Counted {
                    witnesses: incoming,
                    rows: n,
                    ..
                },
            ) => {
                *rows = rows
                    .checked_add(*n)
                    .ok_or_else(|| failed("paired COUNT range size overflow"))?;
                target.merge(index, incoming, Population::merge, context)
            }
            _ => Err(failed("ordered join witness arity changed")),
        }
    }
}

impl Layout {
    pub(super) fn value_bytes(&self) -> usize {
        match &self.reduction {
            Reduction::Single => size_of::<Bounds>(),
            Reduction::Paired(..) => size_of::<[Bounds; 2]>(),
            Reduction::Counted(_) => size_of::<Population>(),
        }
    }

    pub(super) fn begin(&self, memory: &LiveMemoryPool) -> Result<Extrema> {
        let (probe, build, op, reversed) = self.positions;
        let mut bounds = Extrema {
            directory: Directory::Single(Witnesses::new(memory)?),
            probe,
            build,
            op,
            reversed,
        };
        match &self.reduction {
            Reduction::Single => {}
            Reduction::Paired(predicate, op, reversed) => {
                bounds.exclude(Arc::clone(predicate), *op, *reversed, memory)?;
            }
            Reduction::Counted(predicate) => {
                bounds.count_selected(Arc::clone(predicate), memory)?;
            }
        }
        Ok(bounds)
    }
}

fn accumulate<T: Copy>(
    witnesses: &mut Witnesses<T>,
    index: &mut RowIndex,
    batch: &Batch,
    context: &NativeExecutionContext<'_>,
    bounds: impl Fn(usize, Bounds) -> T,
    merge: fn(&mut T, T),
) -> Result<()> {
    witnesses.prepare(index, batch.key(0)?, context)?;
    let key = signed_values(batch.key(0)?);
    let column = signed_values(batch.key(1)?);
    for row in 0..batch.array.len() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        if let Some(k) = key(row)?
            && let Some(value) = column(row)?
        {
            witnesses.observe(
                index,
                k,
                bounds(
                    row,
                    Bounds {
                        min: value,
                        max: value,
                    },
                ),
                merge,
                context,
            )?;
        }
    }
    context.check_cancelled()
}
