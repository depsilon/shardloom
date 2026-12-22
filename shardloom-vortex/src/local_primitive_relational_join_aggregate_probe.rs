//! Execute one declared set of field bindings on serial or range-owned
//! batches. The probe borrows a source only until the flush returns.

use super::{
    Aggregate, ArrayRef, DType, Join, NativeExecutionContext, NativeJoinAggregateWork, Origin,
    ReservedVec, Result, Source, Stage, failed, record_work,
};
use super::{Node, NodeKind, source_path::WorkerSteps};
use crate::local_primitives::{
    native_relational_batch::Batch,
    native_relational_join::{BuildRows, PositionProbe},
    native_relational_matches::{Frame, Input, ProbeRows},
};

/// A serial chain lends each join in order. A range can borrow a single
/// sealed terminal join. Coordinates, validation and updates are identical.
pub(super) struct Probe<'a, 'p> {
    join: PositionProbe<'a, 'p>,
    keys: &'a [Origin],
    validation: &'a [Origin],
    stages: &'a [Stage<'p>],
    joins: &'a mut [Join<'p>],
}

impl<'a, 'p> Probe<'a, 'p> {
    pub(super) fn local(stages: &'a [Stage<'p>], joins: &'a mut [Join<'p>]) -> Result<Self> {
        let (stage, stages) = stages
            .split_first()
            .ok_or_else(|| failed("direct join stage is absent"))?;
        let (join, joins) = joins
            .split_first_mut()
            .ok_or_else(|| failed("direct join index is absent"))?;
        Ok(Self {
            join: PositionProbe::Local(join),
            keys: &stage.probe.values,
            validation: &stage.validation.values,
            stages,
            joins,
        })
    }
}

pub(super) struct Reduction {
    pub(super) dimensions: ReservedVec<Source>,
    pub(super) groups: ReservedVec<Origin>,
    pub(super) measures: ReservedVec<Option<Origin>>,
    pub(super) dtype: DType,
}

pub(super) struct Shared {
    join: Join<'static>,
    before: WorkerSteps,
    after: WorkerSteps,
    fields: Vec<(String, DType)>,
    keys: ReservedVec<Origin>,
    validation: ReservedVec<Origin>,
    reduction: Reduction,
    count_partial: bool,
}

impl Shared {
    pub(super) fn new(
        mut stages: ReservedVec<Stage<'_>>,
        mut joins: ReservedVec<Join<'_>>,
        (fact, input): (&Node, &Node),
        reduction: Reduction,
        count_partial: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if stages.values.len() != 1 || joins.values.len() != 1 {
            return Err(failed("shared position reduction requires one sealed join"));
        }
        let stage = stages.values.pop().expect("one stage");
        let join = joins.values.pop().expect("one join");
        let NodeKind::Join { left, .. } = &stage.node.kind else {
            return Err(failed("join stage requires its bound probe input"));
        };
        Ok(Self {
            join: join.into_shared(&left.fields, context)?,
            before: WorkerSteps::columns(left, fact)?,
            after: WorkerSteps::columns(input, stage.node)?,
            fields: fact.fields.clone(),
            keys: stage.probe,
            validation: stage.validation,
            reduction,
            count_partial,
        })
    }

    pub(super) fn consume(
        &self,
        aggregate: &mut Aggregate<'static>,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let mut work = NativeJoinAggregateWork::default();
        let probe = Probe {
            join: PositionProbe::Shared(&self.join),
            keys: &self.keys.values,
            validation: &self.validation.values,
            stages: &[],
            joins: &mut [],
        };
        if let Some(array) = self.reduction.consume(
            (&self.fields, array),
            probe,
            aggregate,
            context,
            batch_rows,
            &mut work,
        )? {
            work.source_batches_declined = 1;
            ordinary_pages(array, &self.fields, batch_rows, context, &mut |array| {
                self.before.apply(array, context, &mut |array| {
                    self.join
                        .consume_shared(array, context, batch_rows, &mut |array| {
                            self.output(aggregate, array, context, batch_rows)
                        })
                        .map(|_| ())
                })
            })?;
        }
        record_work(context, work)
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
        self.join.finish(context, batch_rows, &mut |array| {
            self.output(aggregate, array, context, batch_rows)
        })?;
        context.record_native_join_work(&self.join.join_work()?)
    }
}

/// A declined position owner gives the ordinary operator its original
/// bounded input pages, without another file scan or another build.
pub(super) fn ordinary_pages(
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
    pub(super) fn consume(
        &self,
        (fields, array): (&[(String, DType)], ArrayRef),
        probe: Probe<'_, '_>,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<Option<ArrayRef>> {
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
        let names = probe
            .keys
            .iter()
            .map(|origin| fields[origin.column].0.as_str());
        let keys = Batch::from_key_names(array, names, context)?;
        self.matches(
            0, probe, &keys, None, &fact, aggregate, context, batch_rows, work,
        )?;
        Ok(None)
    }

    #[allow(clippy::too_many_arguments)]
    fn matches(
        &self,
        index: usize,
        probe: Probe<'_, '_>,
        keys: &impl ProbeRows,
        parent: Option<&Frame<'_>>,
        fact: &Source,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<()> {
        let Probe {
            join,
            validation,
            stages,
            joins,
            ..
        } = probe;
        let terminal = stages.is_empty();
        join.match_positions(keys, context, batch_rows, &mut |parents, right| {
            let (right, nullable) = match right {
                BuildRows::Borrowed(rows) => (rows, None),
                BuildRows::Nullable(rows) => (None, Some((index + 1, rows))),
            };
            let frame = Frame::extend(parent, parents, right, context)?;
            let mut input = Input::new(
                fact,
                &self.dimensions.values,
                &frame,
                stages
                    .first()
                    .map_or(&self.groups.values[..], |next| &next.probe.values),
                context,
            )?;
            input.validate(
                validation,
                if terminal { &self.measures.values } else { &[] },
                nullable,
                context,
            )?;
            let rows =
                u64::try_from(frame.len()).map_err(|_| failed("direct join row count overflow"))?;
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
                    &self.measures.values,
                    &self.dtype,
                    context,
                    batch_rows,
                )
            } else {
                self.matches(
                    index + 1,
                    Probe::local(stages, joins)?,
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
