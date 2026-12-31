//! Execute one declared set of field bindings on serial or range-owned
//! batches. The probe borrows a source only until the flush returns.

use super::{
    Aggregate, ArrayRef, DType, Join, Measures, NativeExecutionContext, NativeJoinAggregateWork,
    Origin, ReservedVec, Result, Source, Stage, failed,
};
use super::{Node, NodeKind, source_path::WorkerSteps};
use crate::local_primitives::{
    native_relational_aggregate::{ProbeGroups, ProductDomain},
    native_relational_batch::Batch,
    native_relational_join::{BuildRows, NullableBuild},
    native_relational_matches::{BoundKeys, Checked, Frame, Input, ProbeRows, RepeatVisits},
};

#[path = "local_primitive_relational_join_measure_page.rs"]
mod page;

#[path = "local_primitive_relational_join_dimension.rs"]
mod dimension;

pub(super) struct Reduction {
    pub(super) products: Option<std::sync::Arc<ProductDomain>>,
    pub(super) page: Option<page::Page>,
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
    mapping: dimension::Mapping,
}

pub(in super::super) struct Execution {
    pub(super) position_plan: bool,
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
        mut reduction: Option<Reduction>,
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
                mapping: dimension::Mapping::default(),
            });
            producer = stage.node;
        }
        if let Some(reduction) = &mut reduction {
            reduction.products = reduction.product_domain(&shared.values, context)?;
        }
        Ok(Self {
            position_plan: true,
            stages: shared,
            after: WorkerSteps::projections(input, producer)?,
            fields: fact.fields.clone(),
            reduction,
            count_partial,
        })
    }

    /// Joins that require assembled rows still use the same stages, bound
    /// predicates, worker consumer and unmatched-build barrier. They have
    /// no position keys and never claim a declined direct reduction.
    pub(in super::super) fn from_values(
        mut joins: ReservedVec<Join<'static>>,
        fact: &Node,
        after: WorkerSteps,
        count_partial: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        let mut stages = ReservedVec::with_capacity(context.memory(), joins.values.len())?;
        for join in joins.values.drain(..).rev() {
            stages.values.push(BoundStage {
                join,
                before: WorkerSteps::default(),
                keys: ReservedVec::new(context.memory())?,
                validation: ReservedVec::new(context.memory())?,
                mapping: dimension::Mapping::default(),
            });
        }
        Ok(Self {
            position_plan: false,
            stages,
            after,
            fields: fact.fields.clone(),
            reduction: None,
            count_partial,
        })
    }

    /// A downstream page can be live while every preceding join is
    /// still in its callback. Count the fields before projection, including
    /// the checked payload that the consumer will never retain.
    pub(in super::super) fn page_cost(
        &self,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Option<u64> {
        self.stages.values.iter().try_fold(0_u64, |bytes, stage| {
            let cost =
                crate::native_work_sizing::fields_cost(stage.join.output_fields(), 2, context)
                    .ok()?;
            bytes
                .checked_add(cost.fixed_bytes)?
                .checked_add(cost.bytes_per_unit.checked_mul(batch_rows as u64)?)
        })
    }

    pub(in super::super) fn bounded_matches(&self, rows: u64) -> bool {
        self.stages
            .values
            .iter()
            .try_fold(rows, |bound, stage| stage.join.match_bound(bound))
            .is_some()
    }

    pub(in super::super) fn consume(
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
        aggregate.complete_products(context)?;
        if self.position_plan {
            work.merge(NativeJoinAggregateWork {
                source_batches_declined: 1,
                ..Default::default()
            })?;
        }
        self.consume_values(array, context, batch_rows, &mut |array| {
            aggregate.consume_batch(&array, context, batch_rows, self.count_partial)
        })
    }

    /// One sealed chain can supply a reduction or an ordered consumer.
    /// Keep each post-join step inside the live probe page, including
    /// predicates around an already completed membership index.
    pub(in super::super) fn consume_values(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        ordinary_pages(array, &self.fields, batch_rows, context, &mut |array| {
            Self::ordinary(
                &self.stages.values,
                array,
                context,
                batch_rows,
                &mut |array| self.after.apply(array, context, consume),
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

    pub(in super::super) fn finish(
        &self,
        aggregate: &mut Aggregate<'static>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        aggregate.complete_products(context)?;
        self.finish_values(context, batch_rows, &mut |array| {
            aggregate.consume_batch(&array, context, batch_rows, self.count_partial)
        })
    }

    pub(in super::super) fn finish_values(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        // Only the terminal stage may preserve unmatched build rows. All
        // ranges publish their matched bits before this single traversal.
        if let Some(last) = self.stages.values.last() {
            last.join.finish(context, batch_rows, &mut |array| {
                self.after.apply(array, context, consume)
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

fn record_matches(
    work: &mut NativeJoinAggregateWork,
    batches: u64,
    rows: u64,
    columns: usize,
    terminal: bool,
) -> Result<()> {
    let columns =
        u64::try_from(columns).map_err(|_| failed("direct join column count overflow"))?;
    work.merge(NativeJoinAggregateWork {
        match_batches: batches,
        match_rows: rows,
        validated_cells: rows
            .checked_mul(columns)
            .ok_or_else(|| failed("direct join validation count overflow"))?,
        aggregate_rows: if terminal { rows } else { 0 },
        ..Default::default()
    })
}

impl Reduction {
    /// Subsequent keys depend only on previous unique builds. By induction
    /// one first-build row determines every terminal group field. Missing
    /// matches have already been removed by the original joins.
    fn product_domain(
        &self,
        stages: &[BoundStage],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<std::sync::Arc<ProductDomain>>> {
        if self.page.is_some()
            || self.measures.calculations.values.len() != 1
            || self.groups.values.is_empty()
            || self.groups.values.iter().any(|key| key.source == 0)
            || !stages
                .iter()
                .all(|stage| stage.join.unique_inner_positions())
            || stages
                .iter()
                .skip(1)
                .any(|stage| stage.keys.values.iter().any(|key| key.source == 0))
        {
            return Ok(None);
        }
        ProductDomain::bind(&self.measures, stages[0].join.right_table().rows(), context)
    }

    /// A physical probe row can lend a group ordinal across fanout only
    /// if every additional group source is single-valued on that row.
    /// The projected page has already excluded residuals and outer joins.
    fn probe_determines_groups(&self, stages: &[BoundStage]) -> bool {
        let fields = &self.groups.values;
        fields.len() > 1
            && fields.iter().any(|field| field.source == 0)
            && stages
                .iter()
                .any(|stage| !stage.join.at_most_one_position())
            && fields.iter().all(|field| {
                field.source == 0
                    || stages.get(field.source - 1).is_some_and(|stage| {
                        stage.join.unique_inner_positions()
                            && stage.keys.values.iter().all(|key| key.source == 0)
                    })
            })
    }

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
        let Some(fact) = Source::try_new(fields, &std::iter::once(&array), context, |column| {
            self.page.is_some()
                && self
                    .measures
                    .required
                    .values
                    .contains(&Origin { source: 0, column })
        })?
        else {
            return Ok(Some(array));
        };
        let mut probe_groups = None;
        if self.page.is_some() && !page::lendable_groups(&self.groups.values, 0, &fact, array.len())
        {
            if !self.probe_determines_groups(stages) {
                return Ok(Some(array));
            }
            probe_groups = ProbeGroups::try_new(&self.groups.values, array.len(), context)?;
            if probe_groups.is_none() {
                return Ok(Some(array));
            }
        }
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
        if let ([stage], [build]) = (stages, self.dimensions.values.as_slice())
            && let Some((batches, rows)) = aggregate.try_fold_matches(
                &stage.join,
                &keys,
                (&fact, build),
                &stage.validation.values,
                &self.measures,
                context,
                batch_rows,
            )?
        {
            record_matches(work, batches, rows, stage.validation.values.len(), true)?;
            return Ok(None);
        }
        self.matches(
            0,
            stages,
            &keys,
            None,
            &fact,
            probe_groups.as_mut(),
            aggregate,
            context,
            batch_rows,
            work,
        )?;
        Ok(None)
    }

    fn reduce_frame(
        &self,
        input: &BoundKeys<'_>,
        checked: Checked<'_>,
        probe_groups: Option<&mut ProbeGroups<'_>>,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        if let Some(page) = &self.page {
            let values = page.evaluate(input, context)?;
            return if let Some(groups) = probe_groups {
                groups.consume(
                    aggregate,
                    checked,
                    &values,
                    &self.dtype,
                    context,
                    batch_rows,
                )
            } else {
                aggregate.consume_projected_matches(
                    input,
                    &values,
                    &self.dtype,
                    context,
                    batch_rows,
                )
            };
        }
        if let Some(domain) = &self.products
            && aggregate.try_group_products(
                domain,
                checked.frame().source_rows(1)?,
                input,
                &self.measures,
                &self.dtype,
                context,
                batch_rows,
            )?
        {
            return Ok(());
        }
        aggregate.consume_matches(input, &self.measures, &self.dtype, context, batch_rows)
    }

    #[allow(clippy::too_many_arguments)]
    fn matches(
        &self,
        index: usize,
        stages: &[BoundStage],
        keys: &impl ProbeRows,
        parent: Option<Checked<'_>>,
        fact: &Source,
        mut probe_groups: Option<&mut ProbeGroups<'_>>,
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
        // A recursive step follows a successful check of the entire parent
        // match, with the same immutable fact and sealed build owners. Both
        // append and select prove that earlier source rows are a subset of
        // that exact frame, including repetitions. Nothing crosses batches.
        let parent_frame = parent.map(Checked::frame);
        let mut accept = |frame: Frame<'_>, nullable: Option<(usize, NullableBuild<'_>)>| {
            let mut input = Input::new(
                fact,
                &self.dimensions.values,
                &frame,
                match rest.first() {
                    Some(next) => &next.keys.values,
                    None if probe_groups.is_some() => &[],
                    None => &self.groups.values,
                },
                context,
            )?;
            let checked = input.validate_after(
                parent,
                validation,
                if terminal {
                    &self.measures.required.values
                } else {
                    &[]
                },
                nullable,
                context,
            )?;
            let rows =
                u64::try_from(frame.len()).map_err(|_| failed("direct join row count overflow"))?;
            record_matches(work, 1, rows, validation.len(), terminal)?;
            let input = input.bind_keys()?;
            if terminal {
                self.reduce_frame(
                    &input,
                    checked,
                    probe_groups.as_deref_mut(),
                    aggregate,
                    context,
                    batch_rows,
                )
            } else {
                self.matches(
                    index + 1,
                    rest,
                    &input,
                    Some(checked),
                    fact,
                    probe_groups.as_deref_mut(),
                    aggregate,
                    context,
                    batch_rows,
                    work,
                )
            }
        };
        let needed = |source| {
            // A field from an earlier source remains addressable only
            // for a later key or the terminal reduction. Newly bound
            // and unproved fields always keep their original checks.
            let from_source = |origin: &Origin| origin.source == source;
            self.groups.values.iter().any(from_source)
                || self.measures.required.values.iter().any(from_source)
                || rest
                    .iter()
                    .any(|next| next.keys.values.iter().any(from_source))
                || validation.iter().any(|field| {
                    from_source(field) && !parent.is_some_and(|proof| proof.covers(field))
                })
        };
        if let Some(parent) = parent_frame
            && parent.len() <= batch_rows
            && let Some(mapped) =
                stage.mapped_rows(keys, parent, &self.dimensions.values, context)?
        {
            if let Some(frame) = mapped.frame(parent, context, needed)? {
                accept(frame, None)?;
            }
            return context.check_cancelled();
        }
        stage
            .join
            .match_positions(keys, context, batch_rows, &mut |parents, right| {
                let (right, nullable) = match right {
                    BuildRows::Borrowed(rows) => (rows, None),
                    BuildRows::Nullable(rows) => (None, Some((index + 1, rows))),
                };
                let frame = Frame::select(parent_frame, parents, right, context, needed)?;
                accept(frame, nullable)
            })
    }
}
