//! Aggregate an ordered file sequence without opening a retained input again.
//! Preload all footers only for an admitted metadata answer. A declined
//! proof returns the already opened files to the ordinary scan in order.

#[cfg(unix)]
use super::native_file_scan_evidence;
use super::{
    DatasetUri, GroupedAggregateStates, LocalVortexAggregateScan, LocalVortexScan,
    NativeNumericAccessorWork, ResidualPredicateMaterialization, Result, ShardLoomError,
    SimpleAggregateStates, UniversalInputSource, VortexLocalPrimitiveEmbeddedLayoutReport,
    VortexLocalPrimitiveExecutionPolicy, VortexLocalPrimitivePhysicalPolicyReport,
    VortexQueryPrimitiveRequest, VortexReaderBackedSplitEvidence, aggregate_chunk,
    aggregate_lowering, aggregate_owned, aggregate_scan_source,
    annotate_embedded_derived_column_rewrite_summary,
    annotate_simple_aggregate_layout_correlation_summary, check_local_vortex_context,
    finish_aggregate_states, footer_aggregate, local_vortex_runtime_in_context,
    local_vortex_session_in_context, native_numeric_execution_ctx,
    partition_file::{Input, Source},
    plan_vortex_reader_generated_prepared_batch_envelopes, required_simple_aggregate, vortex_error,
};

use crate::resident_session::NativeExecutionContext;
#[cfg(unix)]
use crate::resident_session::PreparedVortexSource;
use vortex::array::dtype::DType;

pub(super) fn read<'a>(
    sources: impl ExactSizeIterator<Item = Input<'a>>,
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: Option<&NativeExecutionContext<'_>>,
    output: Option<&mut aggregate_owned::AggregateOutput<'_>>,
) -> Result<LocalVortexAggregateScan> {
    required_simple_aggregate(request)?;
    check_local_vortex_context(context)?;
    let runtime = local_vortex_runtime_in_context(policy, context);
    let (session, control_memory) = local_vortex_session_in_context(policy, &runtime, context)?;
    let mut inputs = sources.enumerate().map(|(index, input)| {
        check_local_vortex_context(context)?;
        input.open(&session, &runtime, context).map_err(|error| {
            let first = if index == 0 { "first " } else { "" };
            ShardLoomError::InvalidOperation(format!(
                "failed to open {first}partitioned local Vortex target for {}: {error}",
                request.kind.as_str()
            ))
        })
    });
    let first = inputs.next().transpose()?.ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "missing aggregate source partition; no fallback execution was attempted".into(),
        )
    })?;
    let scope = context.map_or_else(|| control_memory.pool().into(), Into::into);
    let plan = Bound::new(request, first.uri, policy, first.file.dtype(), scope)?;
    #[cfg(unix)]
    if plan.can_answer_from_metadata() {
        let count = inputs.len() + 1;
        let _credit = control_memory
            .pool()
            .reserve((count as u64).saturating_mul(std::mem::size_of::<Source<'_>>() as u64))?;
        let mut opened = Vec::with_capacity(count);
        opened.push(first);
        for input in inputs {
            opened.push(input?);
        }
        let mut output = output;
        if let Some(answer) = plan.try_footer(
            opened.iter().map(Footer::Opened),
            context,
            output.as_deref_mut(),
        )? {
            return Ok(answer);
        }
        return plan.scan(
            opened.into_iter().map(Ok),
            &session,
            &runtime,
            context,
            output,
        );
    }
    plan.scan(
        std::iter::once(Ok(first)).chain(inputs),
        &session,
        &runtime,
        context,
        output,
    )
}

/// A relational UNION ALL proof admits only an exact metadata answer. A
/// partitioned file declaration also admits scanning its bound file views.
#[cfg(unix)]
#[derive(Clone, Copy)]
pub(super) enum Demand<'a> {
    ExactFooter,
    Partitions(&'a [DatasetUri]),
}

#[cfg(unix)]
pub(super) fn read_held(
    sources: &[PreparedVortexSource],
    demand: Demand<'_>,
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: &NativeExecutionContext<'_>,
    output: &mut aggregate_owned::AggregateOutput<'_>,
) -> Result<LocalVortexAggregateScan> {
    context.check_cancelled()?;
    let first = sources
        .first()
        .ok_or_else(|| unavailable("sources are absent"))?;
    let uri = match demand {
        Demand::ExactFooter => request.source_uri.as_ref(),
        Demand::Partitions(uris) if uris.len() == sources.len() => uris.first(),
        Demand::Partitions(_) => return Err(unavailable("source declarations and owners differ")),
    }
    .ok_or_else(|| unavailable("aggregate URI is absent"))?;
    let plan = Bound::new(request, uri, policy, first.dtype(), context.into())?;
    if plan.can_answer_from_metadata()
        && let Some(answer) = plan.try_footer(
            sources.iter().map(Footer::Held),
            Some(context),
            Some(output),
        )?
    {
        return Ok(answer);
    }
    let Demand::Partitions(uris) = demand else {
        return Err(unavailable(
            "admitted partition statistics are no longer exact",
        ));
    };
    first
        .retained_session()
        .with_partition_file_views(sources, context, |views| {
            let inputs = uris
                .iter()
                .zip(views)
                .map(|(uri, &view)| Ok(Source::held(uri, view)));
            plan.scan(
                inputs,
                context.native_session(),
                context.runtime(),
                Some(context),
                Some(output),
            )
        })
}

#[cfg(unix)]
fn unavailable(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "partitioned local Vortex aggregate: {reason}; no fallback execution was attempted"
    ))
}

#[cfg(unix)]
#[derive(Clone, Copy)]
enum Footer<'a> {
    Opened(&'a Source<'a>),
    Held(&'a PreparedVortexSource),
}

#[cfg(unix)]
impl<'a> Footer<'a> {
    fn file(self) -> &'a vortex::file::VortexFile {
        match self {
            Self::Opened(source) => source.file.as_ref(),
            Self::Held(source) => source.file(),
        }
    }
}

struct Bound<'a> {
    request: &'a VortexQueryPrimitiveRequest,
    first_uri: &'a DatasetUri,
    first_schema: DType,
    scope: crate::native_payload_schema::Scope<'a>,
    lowering: aggregate_lowering::AggregateLowering,
    policy: VortexLocalPrimitiveExecutionPolicy,
    physical_policy: VortexLocalPrimitivePhysicalPolicyReport,
}

impl<'a> Bound<'a> {
    fn new(
        request: &'a VortexQueryPrimitiveRequest,
        first_uri: &'a DatasetUri,
        policy: VortexLocalPrimitiveExecutionPolicy,
        dtype: &DType,
        scope: crate::native_payload_schema::Scope<'a>,
    ) -> Result<Self> {
        let (policy, physical_policy) =
            policy.with_physical_policy_for_request_and_dtype(request, Some(dtype));
        let lowering = aggregate_lowering::AggregateLowering::bind(
            request,
            dtype,
            policy.resource_envelope(),
            scope,
        )?;
        Ok(Self {
            request,
            first_uri,
            first_schema: dtype.clone(),
            scope,
            lowering,
            policy,
            physical_policy,
        })
    }

    #[cfg(unix)]
    fn can_answer_from_metadata(&self) -> bool {
        self.lowering
            .plan
            .embedded_derived_column_rewrites
            .is_empty()
            && footer_aggregate::admitted_shape(self.request)
    }

    #[cfg(unix)]
    fn try_footer<'b>(
        &self,
        files: impl ExactSizeIterator<Item = Footer<'b>> + Clone,
        context: Option<&NativeExecutionContext<'_>>,
        output: Option<&mut aggregate_owned::AggregateOutput<'_>>,
    ) -> Result<Option<LocalVortexAggregateScan>> {
        let mut states = SimpleAggregateStates::new(
            &self.lowering.aggregate,
            &self.lowering.plan.projected_columns,
        )?;
        // Even a successful footer answer must bind all dependencies.
        for input in files.clone() {
            check_local_vortex_context(context)?;
            let _ = self.lowering.partition_plan(
                &self.first_schema,
                input.file().dtype(),
                self.request.kind,
            )?;
        }
        let Some(completion) = footer_aggregate::complete_partitioned(
            files.clone().map(Footer::file),
            self.request,
            &mut states,
        )?
        else {
            return Ok(None);
        };
        let mut layout = VortexLocalPrimitiveEmbeddedLayoutReport::partitioned();
        for input in files {
            check_local_vortex_context(context)?;
            let file = input.file();
            layout.merge_partition(&VortexLocalPrimitiveEmbeddedLayoutReport::from_file(
                file,
                self.request.kind,
                false,
                false,
            ))?;
            if let Some(context) = context {
                let plan = self.lowering.partition_plan(
                    &self.first_schema,
                    file.dtype(),
                    self.request.kind,
                )?;
                let expressions = match &plan {
                    std::borrow::Cow::Borrowed(_) => &self.lowering.expressions,
                    std::borrow::Cow::Owned(other) => {
                        &super::scan_plan::BoundScanExpressions::bind(
                            file.dtype(),
                            other,
                            self.scope,
                        )?
                    }
                };
                let observation = native_file_scan_evidence::Observation::file_bound_plan(
                    file,
                    &plan,
                    expressions,
                    shardloom_core::native_file_scan::NativeFileScanRoute::Aggregate,
                    context,
                )?;
                match input {
                    Footer::Opened(source) => {
                        observation.complete_path(source.path, context, 0, 0, 0, 0)?;
                    }
                    Footer::Held(source) => observation.complete(source, context, 0, 0, 0, 0)?,
                }
            }
        }
        let work = PartitionResults {
            input_rows: usize::try_from(layout.footer_row_count).map_err(vortex_error)?,
            scalar_states: Some(states),
            metadata_completion: Some(completion),
            ..Default::default()
        };
        self.finish(layout, work, output).map(Some)
    }

    #[allow(clippy::too_many_lines)]
    fn scan<'b>(
        &self,
        inputs: impl Iterator<Item = Result<Source<'b>>>,
        session: &vortex::session::VortexSession,
        runtime: &impl vortex::io::runtime::BlockingRuntime,
        context: Option<&NativeExecutionContext<'_>>,
        output: Option<&mut aggregate_owned::AggregateOutput<'_>>,
    ) -> Result<LocalVortexAggregateScan> {
        let lowering = &self.lowering;
        let request = self.request;
        let policy = self.policy;
        let first_schema = &self.first_schema;
        let aggregate = &lowering.aggregate;
        let declared_plan = &lowering.plan;
        let declared_columns = &declared_plan.projected_columns;
        let aggregate_has_grouping =
            !aggregate.group_by.is_empty() || !aggregate.group_expressions.is_empty();
        let mut scalar_states = if aggregate_has_grouping {
            None
        } else {
            Some(SimpleAggregateStates::new(aggregate, declared_columns)?)
        };
        let mut scalar_numeric_accessor_work = NativeNumericAccessorWork::default();
        let mut scalar_execution_ctx = native_numeric_execution_ctx(session);
        let mut grouped_states = if aggregate_has_grouping {
            Some(GroupedAggregateStates::new_with_resource_envelope(
                aggregate,
                request.source_order_limit,
                declared_columns,
                false,
                false,
                policy.resource_envelope(),
                Some(session),
            )?)
        } else {
            None
        };
        let mut source_row_count = 0_u64;
        let mut pre_limit_result_row_count = 0_usize;
        let mut arrays_read_count = 0_usize;
        let mut reader_splits = Vec::new();
        let mut max_chunk_rows = 0_usize;
        let mut filter_pushdown_applied = false;
        let mut projection_pushdown_applied = false;
        let mut embedded_layout = VortexLocalPrimitiveEmbeddedLayoutReport::partitioned();
        for input in inputs {
            check_local_vortex_context(context)?;
            let source = input?;
            let file = source.file.as_ref();
            source_row_count = source_row_count
                    .checked_add(file.row_count())
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "partitioned local Vortex aggregate source row count overflowed u64; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
            let plan = lowering.partition_plan(first_schema, file.dtype(), request.kind)?;
            let expressions = match &plan {
                std::borrow::Cow::Borrowed(_) => &lowering.expressions,
                std::borrow::Cow::Owned(other) => {
                    &super::scan_plan::BoundScanExpressions::bind(file.dtype(), other, self.scope)?
                }
            };
            let input = aggregate_scan_source::AggregateScanSource::File(file);
            filter_pushdown_applied |= plan.filter.is_some();
            projection_pushdown_applied |= plan.projection.is_some();
            let partition_layout = input.plan_layout(request.kind, &plan, expressions)?;
            #[cfg(unix)]
            let scan_observation = context
                .map(|context| {
                    native_file_scan_evidence::Observation::file_bound_plan(
                        file,
                        &plan,
                        expressions,
                        shardloom_core::native_file_scan::NativeFileScanRoute::Aggregate,
                        context,
                    )
                })
                .transpose()?;
            #[cfg(unix)]
            let previous_delivered = pre_limit_result_row_count;
            embedded_layout.merge_partition(&partition_layout)?;
            if partition_layout.metadata_pruned_entire_input {
                #[cfg(unix)]
                if let (Some(observation), Some(context)) = (scan_observation, context) {
                    observation.complete_path(source.path, context, 0, 0, 1, 1)?;
                }
                continue;
            }
            let scan = aggregate_scan_source::AggregateScanSource::configure_scan(
                input.scan(session).map_err(vortex_error)?,
                &plan,
                expressions,
                None,
                policy.scan_concurrency_per_worker(),
            );
            for chunk in scan.into_array_iter(runtime).map_err(vortex_error)? {
                check_local_vortex_context(context)?;
                let chunk = chunk.map_err(vortex_error)?;
                let rows = chunk.len();
                let split = VortexReaderBackedSplitEvidence::local_scan_chunk(
                    source.uri.clone(),
                    arrays_read_count,
                    rows,
                    chunk.dtype().to_string(),
                    chunk.encoding_id().to_string(),
                    chunk.nchildren(),
                    chunk.nbuffers(),
                )?;
                reader_splits.push(split);
                aggregate_chunk::consume(
                    &chunk,
                    declared_columns,
                    None,
                    scalar_states.as_mut(),
                    grouped_states.as_mut(),
                    &mut scalar_numeric_accessor_work,
                    &mut scalar_execution_ctx,
                    None,
                    context,
                )?;
                pre_limit_result_row_count = pre_limit_result_row_count
                    .checked_add(rows)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "partitioned local Vortex aggregate input row count overflowed usize"
                                .to_string(),
                        )
                    })?;
                max_chunk_rows = max_chunk_rows.max(rows);
                arrays_read_count += 1;
            }
            #[cfg(unix)]
            if let (Some(observation), Some(context)) = (scan_observation, context) {
                observation.complete_path(
                    source.path,
                    context,
                    (pre_limit_result_row_count - previous_delivered) as u64,
                    1,
                    u64::from(partition_layout.metadata_first_pruning_consulted),
                    0,
                )?;
            }
        }
        debug_assert_eq!(source_row_count, embedded_layout.footer_row_count);
        self.finish(
            embedded_layout,
            PartitionResults {
                input_rows: pre_limit_result_row_count,
                reader_splits,
                arrays_read_count,
                max_chunk_rows,
                filter_pushdown_applied,
                projection_pushdown_applied,
                grouped_states,
                scalar_states,
                scalar_numeric_accessor_work,
                metadata_completion: None,
            },
            output,
        )
    }
    fn finish(
        &self,
        embedded_layout: VortexLocalPrimitiveEmbeddedLayoutReport,
        scan: PartitionResults<'_>,
        output: Option<&mut aggregate_owned::AggregateOutput<'_>>,
    ) -> Result<LocalVortexAggregateScan> {
        let lowering = &self.lowering;
        let request = self.request;
        let policy = self.policy;
        let source_uri = self.first_uri;
        let aggregate = &lowering.aggregate;
        let PartitionResults {
            reader_splits,
            grouped_states,
            scalar_states,
            scalar_numeric_accessor_work,
            metadata_completion,
            ..
        } = scan;
        let source_row_count = embedded_layout.footer_row_count;
        let pre_limit_result_row_count = scan.input_rows;
        let result_limit = request.source_order_limit;
        let numeric_accessor_work = grouped_states
            .as_ref()
            .map_or(&scalar_numeric_accessor_work, |states| {
                &states.native_numeric_accessor_work
            })
            .clone();
        let (result_row_count, mut result_summary, state_budget) = finish_aggregate_states(
            aggregate,
            result_limit,
            pre_limit_result_row_count,
            grouped_states,
            scalar_states,
            output,
        )?;
        if let Some(completion) = &metadata_completion {
            completion.annotate(&mut result_summary)?;
        }
        numeric_accessor_work.annotate(&mut result_summary)?;
        annotate_embedded_derived_column_rewrite_summary(
            &mut result_summary,
            &lowering.plan.embedded_derived_column_rewrites,
        )?;
        annotate_simple_aggregate_layout_correlation_summary(
            &mut result_summary,
            &embedded_layout,
        )?;
        let source = UniversalInputSource::from_dataset_uri(source_uri.clone())?;
        // Native operators consume the original provider arrays. Preserve reader/source
        // certificates without retaining a second, unused set of executable values.
        let reader_generated_prepared_batch_report =
            plan_vortex_reader_generated_prepared_batch_envelopes(&source, &reader_splits);
        let mut result = LocalVortexAggregateScan {
            metadata_completed: metadata_completion.is_some(),
            auxiliary_metadata_arrays: 0,
            scan_columns: None,
            physical_policy: Some(self.physical_policy.clone()),
            scan: LocalVortexScan {
                source_row_count,
                result_row_count,
                pre_limit_result_row_count,
                arrays_read_count: scan.arrays_read_count,
                reader_splits,
                reader_generated_prepared_batch_report,
                control_plane_micros: 0,
                evidence_collection_micros: 0,
                max_chunk_rows: scan.max_chunk_rows,
                resource_envelope: policy.resource_envelope(),
                max_parallelism_requested: policy.max_parallelism,
                scan_concurrency_per_worker: policy.scan_concurrency_per_worker(),
                projected_columns: aggregate.output_columns(),
                filter_pushdown_applied: scan.filter_pushdown_applied,
                projection_pushdown_applied: scan.projection_pushdown_applied,
                residual_predicate_materialization: ResidualPredicateMaterialization::None,
                source_order_limit: result_limit,
                embedded_layout,
                embedded_derived_column_rewrites: lowering
                    .plan
                    .embedded_derived_column_rewrites
                    .clone(),
            },
            result_summary,
            state_budget,
            restored_provider_background_workers: 0,
        };
        lowering.annotate_scan(&mut result);
        Ok(result)
    }
}

#[derive(Default)]
struct PartitionResults<'a> {
    grouped_states: Option<GroupedAggregateStates<'a>>,
    scalar_states: Option<SimpleAggregateStates>,
    scalar_numeric_accessor_work: NativeNumericAccessorWork,
    metadata_completion: Option<footer_aggregate::Completion>,
    input_rows: usize,
    reader_splits: Vec<VortexReaderBackedSplitEvidence>,
    arrays_read_count: usize,
    max_chunk_rows: usize,
    filter_pushdown_applied: bool,
    projection_pushdown_applied: bool,
}
