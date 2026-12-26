//! Execute one declared set of field bindings on serial or range-owned
//! batches. The probe borrows a source only until the flush returns.

use super::{
    Aggregate, ArrayRef, DType, Join, Measures, NativeExecutionContext, NativeJoinAggregateWork,
    Origin, ReservedVec, Result, Source, Stage, failed,
};
use super::{Node, NodeKind, source_path::WorkerSteps};
use crate::local_primitives::{
    native_relational_batch::Batch,
    native_relational_join::BuildRows,
    native_relational_matches::{Frame, Input, ProbeRows},
};

pub(super) struct Reduction {
    pub(super) dimensions: ReservedVec<Source>,
    pub(super) groups: ReservedVec<Origin>,
    pub(super) measures: Measures,
    pub(super) dtype: DType,
}

struct BoundStage {
    join: Join<'static>,
    before: WorkerSteps,
    keys: ReservedVec<Origin>,
    validation: ReservedVec<Origin>,
}

pub(super) struct Execution {
    stages: ReservedVec<BoundStage>,
    after: WorkerSteps,
    fields: Vec<(String, DType)>,
    reduction: Option<Reduction>,
    count_partial: bool,
}

impl Execution {
    pub(super) fn new<'p>(
        stages: ReservedVec<Stage<'p>>,
        joins: ReservedVec<Join<'p>>,
        (fact, input): (&Node, &Node),
        reduction: Option<Reduction>,
        count_partial: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if stages.values.is_empty() || joins.values.len() != stages.values.len() {
            return Err(failed(
                "join reduction requires a sealed index for every stage",
            ));
        }
        let mut shared = ReservedVec::with_capacity(context.memory(), stages.values.len())?;
        let mut producer = fact;
        for (stage, join) in stages.values.into_iter().zip(joins.values) {
            let NodeKind::Join { left, .. } = &stage.node.kind else {
                return Err(failed("join stage requires its bound probe input"));
            };
            shared.values.push(BoundStage {
                join: join.into_shared(&left.fields, context)?,
                before: WorkerSteps::projections(left, producer)?,
                keys: stage.probe,
                validation: stage.validation,
            });
            producer = stage.node;
        }
        Ok(Self {
            stages: shared,
            after: WorkerSteps::projections(input, producer)?,
            fields: fact.fields.clone(),
            reduction,
            count_partial,
        })
    }

    // Every probe through a repeating index produces at most the build
    // length in positions. That length is at least two for duplicates,
    // so it also covers a single missing position. Unmatched build rows
    // are added once by the coordinator after all checked partial merges.
    pub(super) fn bounded_matches(&self, rows: u64) -> bool {
        self.stages
            .values
            .iter()
            .try_fold(rows, |bound, stage| {
                if let Some(limit) = stage.join.count_bound() {
                    bound.checked_mul(limit)
                } else if stage.join.at_most_one_position() {
                    Some(bound)
                } else {
                    bound.checked_mul(u64::try_from(stage.join.right_table().rows()).ok()?)
                }
            })
            .is_some()
    }

    pub(super) fn consume(
        &self,
        aggregate: &mut Aggregate<'static>,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<()> {
        let array = if let Some(reduction) = &self.reduction {
            let Some(array) = reduction.consume(
                (&self.fields, array),
                &self.stages.values,
                aggregate,
                context,
                batch_rows,
                work,
            )?
            else {
                return Ok(());
            };
            array
        } else {
            array
        };
        work.merge(NativeJoinAggregateWork {
            source_batches_declined: 1,
            ..Default::default()
        })?;
        ordinary_pages(array, &self.fields, batch_rows, context, &mut |array| {
            Self::ordinary(
                &self.stages.values,
                array,
                context,
                batch_rows,
                &mut |array| self.output(aggregate, array, context, batch_rows),
            )
        })
    }

    /// On a representation decline replay the bound projections at their
    /// original boundaries using the same immutable indexes as the workers.
    fn ordinary(
        stages: &[BoundStage],
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let Some((stage, rest)) = stages.split_first() else {
            return consume(array);
        };
        stage.before.apply(array, context, &mut |array| {
            stage
                .join
                .consume_shared(array, context, batch_rows, &mut |array| {
                    Self::ordinary(rest, array, context, batch_rows, consume)
                })
                .map(|_| ())
        })
    }

    fn output(
        &self,
        aggregate: &mut Aggregate<'static>,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        self.after.apply(array, context, &mut |array| {
            aggregate.consume_batch(&array, context, batch_rows, self.count_partial)
        })
    }

    pub(super) fn finish(
        &self,
        aggregate: &mut Aggregate<'static>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        // Only the terminal stage may preserve unmatched build rows. All
        // ranges publish their matched bits before this single traversal.
        if let Some(last) = self.stages.values.last() {
            last.join.finish(context, batch_rows, &mut |array| {
                self.output(aggregate, array, context, batch_rows)
            })?;
        }
        for stage in &self.stages.values {
            context.record_native_join_work(&stage.join.join_work()?)?;
        }
        Ok(())
    }
}

/// A declined position owner gives the ordinary operator its original
/// bounded input pages, without another file scan or another build.
fn ordinary_pages(
    array: ArrayRef,
    fields: &[(String, DType)],
    batch_rows: usize,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    if array.len() <= batch_rows {
        return consume(array);
    }
    super::super::LocalSelection::all(array.len())
        .for_each_batch(&array, fields, batch_rows, context, consume)
}

impl Reduction {
    /// A representation decline returns the original probe to its completed
    /// join without starting another scan or preparing any key twice.
    fn consume(
        &self,
        (fields, array): (&[(String, DType)], ArrayRef),
        stages: &[BoundStage],
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<Option<ArrayRef>> {
        if let [stage] = stages
            && stage.join.count_bound().is_some()
        {
            stage.join.consume_counts(
                &array,
                &fields[stage.keys.values[0].column].0,
                aggregate,
                &self.dtype,
                context,
                batch_rows,
                work,
            )?;
            return Ok(None);
        }
        let Some(fact) = Source::try_new(fields, &std::iter::once(&array), context, |_| false)?
        else {
            return Ok(Some(array));
        };
        work.merge(NativeJoinAggregateWork {
            source_batches_direct: 1,
            ..Default::default()
        })?;
        // Only the first probe owes complete key preparation. Later keys
        // are bound by the preceding match barrier.
        let names = stages[0]
            .keys
            .values
            .iter()
            .map(|origin| fields[origin.column].0.as_str());
        let keys = Batch::from_key_names(array, names, context)?;
        self.matches(
            0, stages, &keys, None, &fact, aggregate, context, batch_rows, work,
        )?;
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn matches(
        &self,
        index: usize,
        stages: &[BoundStage],
        keys: &impl ProbeRows,
        parent: Option<&Frame<'_>>,
        fact: &Source,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<()> {
        let (stage, rest) = stages
            .split_first()
            .ok_or_else(|| failed("direct join stage is absent"))?;
        let terminal = rest.is_empty();
        let validation = &stage.validation.values;
        stage
            .join
            .match_positions(keys, context, batch_rows, &mut |parents, right| {
                let (right, nullable) = match right {
                    BuildRows::Borrowed(rows) => (rows, None),
                    BuildRows::Nullable(rows) => (None, Some((index + 1, rows))),
                };
                let frame = Frame::extend(parent, parents, right, context)?;
                let mut input = Input::new(
                    fact,
                    &self.dimensions.values,
                    &frame,
                    rest.first()
                        .map_or(&self.groups.values[..], |next| &next.keys.values),
                    context,
                )?;
                input.validate(
                    validation,
                    if terminal {
                        &self.measures.required.values
                    } else {
                        &[]
                    },
                    nullable,
                    context,
                )?;
                let rows = u64::try_from(frame.len())
                    .map_err(|_| failed("direct join row count overflow"))?;
                let columns = u64::try_from(validation.len())
                    .map_err(|_| failed("direct join column count overflow"))?;
                work.merge(NativeJoinAggregateWork {
                    match_batches: 1,
                    match_rows: rows,
                    validated_cells: rows
                        .checked_mul(columns)
                        .ok_or_else(|| failed("direct join validation count overflow"))?,
                    aggregate_rows: if terminal { rows } else { 0 },
                    ..Default::default()
                })?;
                let input = input.bind_keys()?;
                if terminal {
                    aggregate.consume_matches(
                        &input,
                        &self.measures,
                        &self.dtype,
                        context,
                        batch_rows,
                    )
                } else {
                    self.matches(
                        index + 1,
                        rest,
                        &input,
                        Some(&frame),
                        fact,
                        aggregate,
                        context,
                        batch_rows,
                        work,
                    )
                }
            })
    }
}
