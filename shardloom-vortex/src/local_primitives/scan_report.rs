//! One count, filter and projection loop for a prepared file, a single
//! immediate read or an ordered sequence of physical file occurrences.
//! The caller owns the generation check, provider view and worker grant.

use super::{
    DatasetUri, Instant, LocalVortexPartitionSource, LocalVortexScan, LocalVortexScanPlan,
    MaterializedPredicateEvaluator, ResidualPredicateMaterialization, Result, ShardLoomError,
    UniversalInputSource, VortexLocalPrimitiveEmbeddedLayoutReport as Layout,
    VortexLocalPrimitiveExecutionPolicy as Policy, VortexQueryPrimitiveKind as Kind,
    VortexReaderBackedSplitEvidence, local_vortex_runtime_in_context,
    local_vortex_session_in_context, native_numeric_execution_ctx, partition_file,
    plan_vortex_reader_generated_prepared_batch_envelopes, push_unique_string,
    row_export_columns_from_chunk, row_export_materialized_row_count,
    scan_plan::BoundScanExpressions, vortex_error,
};
use crate::{native_payload_schema::Scope, resident_session::NativeExecutionContext};
use vortex::{
    array::{ArrayRef, ExecutionCtx, dtype::DType},
    file::VortexFile,
    io::runtime::BlockingRuntime,
    session::VortexSession,
};

pub(super) struct Binding {
    pub(super) plan: LocalVortexScanPlan,
    pub(super) expressions: BoundScanExpressions,
}

impl Binding {
    pub(super) fn new(
        file: &VortexFile,
        mut plan: LocalVortexScanPlan,
        scope: Scope<'_>,
    ) -> Result<Self> {
        if plan.source_order_limit == Some(0) {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex source-order limit must be >= 1".to_string(),
            ));
        }
        let expressions = BoundScanExpressions::bind(file.dtype(), &plan, scope)?;
        // The expressions carry the original proof tree and the physical scan.
        plan.projection = None;
        plan.filter = None;
        Ok(Self { plan, expressions })
    }

    pub(super) fn exclusion(&self, file: &VortexFile) -> Result<Option<bool>> {
        self.expressions.exclusion(file, &self.plan)
    }
}

/// Only the current schema's declaration is retained. Layout, statistics and
/// pruning are per file, including for two files with identical field types.
pub(super) fn partitioned(
    sources: &[LocalVortexPartitionSource],
    kind: Kind,
    policy: Policy,
    context: Option<&NativeExecutionContext<'_>>,
    configure: impl Fn(&DType) -> Result<LocalVortexScanPlan>,
) -> Result<LocalVortexScan> {
    super::check_local_vortex_context(context)?;
    let first = sources.first().ok_or_else(|| {
        ShardLoomError::InvalidOperation("missing local Vortex scan partition".into())
    })?;
    let runtime = local_vortex_runtime_in_context(policy, context);
    let (session, control) = local_vortex_session_in_context(policy, &runtime, context)?;
    let scope = context.map_or_else(|| control.pool().into(), Into::into);
    let mut scan = Scan::new(kind, policy, scope, &session);
    scan.layout = Some(Layout::partitioned());
    let mut files = partition_file::opened(
        sources.iter().map(partition_file::Input::from),
        &session,
        &runtime,
        context,
        |_, error| {
            ShardLoomError::InvalidOperation(format!(
                "failed to open partitioned local Vortex target for {}: {error}",
                kind.as_str()
            ))
        },
    );
    let mut current: Option<(DType, Binding)> = None;
    while !scan.full() {
        let started = Instant::now();
        let Some(source) = files.next().transpose()? else {
            break;
        };
        let file = source.file.as_ref();
        let binding = match &current {
            Some((dtype, binding)) if dtype == file.dtype() => binding,
            _ => {
                drop(current.take());
                let binding = Binding::new(file, configure(file.dtype())?, scope)?;
                &current.insert((file.dtype().clone(), binding)).1
            }
        };
        let exclusion = binding.exclusion(file)?;
        scan.consume(source.uri, file, binding, &runtime, exclusion, started)?;
    }
    scan.finish(&first.uri)
}

#[derive(Default)]
struct Fields {
    projected: Option<Vec<String>>,
    output: Option<Vec<String>>,
    limit: Option<usize>,
    rewrites: Vec<String>,
    pushed_filter: bool,
    pushed_projection: bool,
    residual: bool,
}

impl Fields {
    fn include(&mut self, binding: &Binding) -> Result<()> {
        let plan = &binding.plan;
        if let (Some(existing), Some(value)) = (self.limit, plan.source_order_limit)
            && existing != value
        {
            return Err(ShardLoomError::InvalidOperation(format!(
                "partitioned local Vortex scan saw inconsistent source-order limits {existing} and {value}; no fallback execution was attempted"
            )));
        }
        self.limit = self.limit.or(plan.source_order_limit);
        if let Some(projected) = &self.projected {
            if projected != &plan.projected_columns {
                return Err(ShardLoomError::InvalidOperation(
                    "partitioned local Vortex scan saw inconsistent projected columns; no fallback execution was attempted".into(),
                ));
            }
            if self.output.as_ref().unwrap_or(projected)
                != plan
                    .output_columns
                    .as_ref()
                    .unwrap_or(&plan.projected_columns)
            {
                return Err(ShardLoomError::InvalidOperation(
                    "partitioned local Vortex scan saw inconsistent output columns; no fallback execution was attempted".into(),
                ));
            }
        } else {
            self.projected = Some(plan.projected_columns.clone());
            self.output.clone_from(&plan.output_columns);
        }
        for column in &plan.embedded_derived_column_rewrites {
            push_unique_string(&mut self.rewrites, column.clone());
        }
        self.pushed_filter |= binding.expressions.filter.is_some();
        self.pushed_projection |= binding.expressions.projection.is_some();
        self.residual |= plan.residual_predicate.is_some();
        Ok(())
    }
}

#[derive(Default)]
struct Rows {
    source: u64,
    selected: usize,
    before_limit: usize,
    max_chunk: usize,
    materialized: bool,
    splits: Vec<VortexReaderBackedSplitEvidence>,
}

pub(super) struct Scan<'a> {
    kind: Kind,
    policy: Policy,
    scope: Scope<'a>,
    ctx: ExecutionCtx,
    layout: Option<Layout>,
    fields: Fields,
    rows: Rows,
    control_micros: u128,
    evidence_micros: u128,
}

impl<'a> Scan<'a> {
    pub(super) fn new(
        kind: Kind,
        policy: Policy,
        scope: Scope<'a>,
        session: &VortexSession,
    ) -> Self {
        Self {
            kind,
            policy,
            scope,
            ctx: native_numeric_execution_ctx(session),
            layout: None,
            fields: Fields::default(),
            rows: Rows::default(),
            control_micros: 0,
            evidence_micros: 0,
        }
    }

    pub(super) fn single(
        mut self,
        uri: &DatasetUri,
        file: &VortexFile,
        binding: &Binding,
        runtime: &impl BlockingRuntime,
        exclusion: Option<bool>,
        preparation_micros: u128,
    ) -> Result<LocalVortexScan> {
        self.control_micros = preparation_micros;
        self.consume(uri, file, binding, runtime, exclusion, Instant::now())?;
        self.finish(uri)
    }

    fn full(&self) -> bool {
        self.fields
            .limit
            .is_some_and(|limit| self.rows.selected >= limit)
    }

    fn consume(
        &mut self,
        uri: &DatasetUri,
        file: &VortexFile,
        binding: &Binding,
        runtime: &impl BlockingRuntime,
        exclusion: Option<bool>,
        started: Instant,
    ) -> Result<()> {
        self.scope.check_cancelled()?;
        self.rows.source = self.rows.source.checked_add(file.row_count()).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "partitioned local Vortex source row count overflowed u64; no fallback execution was attempted".into(),
            )
        })?;
        self.fields.include(binding)?;
        let mut layout = Layout::from_file(
            file,
            self.kind,
            binding.expressions.filter.is_some(),
            binding.expressions.projection.is_some(),
        );
        if let Some(pruned) = exclusion {
            layout.mark_pruning_consulted(pruned)?;
        }
        match &mut self.layout {
            Some(total) => total.merge_partition(&layout)?,
            None => self.layout = Some(layout),
        }
        if exclusion == Some(true) {
            self.control_micros = self
                .control_micros
                .saturating_add(started.elapsed().as_micros());
            return Ok(());
        }
        let scan = binding
            .expressions
            .apply(file.scan().map_err(vortex_error)?)
            .with_concurrency(self.policy.scan_concurrency_per_worker());
        let fields = &binding.plan.projected_columns;
        let residual = binding
            .plan
            .residual_predicate
            .as_ref()
            .map(|predicate| MaterializedPredicateEvaluator::compile(predicate, fields))
            .transpose()?;
        self.control_micros = self
            .control_micros
            .saturating_add(started.elapsed().as_micros());
        let mut chunks = scan.into_array_iter(runtime).map_err(vortex_error)?;
        // Stop before polling another array or opening a later partition.
        while !self.full() {
            self.scope.check_cancelled()?;
            let Some(chunk) = chunks.next() else { break };
            self.scope.check_cancelled()?;
            let chunk = chunk.map_err(vortex_error)?;
            self.record(uri, &chunk, fields, residual.as_ref())?;
        }
        Ok(())
    }

    fn record(
        &mut self,
        uri: &DatasetUri,
        chunk: &ArrayRef,
        fields: &[String],
        residual: Option<&MaterializedPredicateEvaluator>,
    ) -> Result<()> {
        self.scope.check_cancelled()?;
        let rows = chunk.len();
        let started = Instant::now();
        let split = VortexReaderBackedSplitEvidence::local_scan_chunk(
            uri.clone(),
            self.rows.splits.len(),
            rows,
            chunk.dtype().to_string(),
            chunk.encoding_id().to_string(),
            chunk.nchildren(),
            chunk.nbuffers(),
        )?;
        self.rows.splits.push(split);
        self.evidence_micros = self
            .evidence_micros
            .saturating_add(started.elapsed().as_micros());
        let selected = if let Some(predicate) = residual {
            if let Some(count) =
                predicate.fast_count_matches_in_chunk(chunk, fields, &mut self.ctx)?
            {
                count
            } else {
                self.rows.materialized = true;
                let columns = row_export_columns_from_chunk(chunk, fields, &mut self.ctx)?;
                let count = row_export_materialized_row_count(&columns, rows)?;
                let mut selected = 0usize;
                for index in 0..count {
                    if index.is_multiple_of(4096) {
                        self.scope.check_cancelled()?;
                    }
                    if predicate.matches(&columns, index)? {
                        selected = selected.checked_add(1).ok_or_else(|| {
                            ShardLoomError::InvalidOperation(
                                "local Vortex primitive residual selected row count overflowed usize".into(),
                            )
                        })?;
                    }
                }
                selected
            }
        } else {
            rows
        };
        self.rows.before_limit = self
            .rows
            .before_limit
            .checked_add(selected)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex primitive pre-limit result row count overflowed usize".into(),
                )
            })?;
        self.rows.selected = self.fields.limit.map_or(self.rows.before_limit, |limit| {
            limit.min(self.rows.before_limit)
        });
        self.rows.max_chunk = self.rows.max_chunk.max(rows);
        Ok(())
    }

    fn finish(self, uri: &DatasetUri) -> Result<LocalVortexScan> {
        self.scope.check_cancelled()?;
        let source = UniversalInputSource::from_dataset_uri(uri.clone())?;
        let started = Instant::now();
        let reader_generated_prepared_batch_report =
            plan_vortex_reader_generated_prepared_batch_envelopes(&source, &self.rows.splits);
        self.scope.check_cancelled()?;
        let evidence_collection_micros = self
            .evidence_micros
            .saturating_add(started.elapsed().as_micros());
        Ok(LocalVortexScan {
            source_row_count: self.rows.source,
            result_row_count: self.rows.selected,
            pre_limit_result_row_count: self.rows.before_limit,
            arrays_read_count: self.rows.splits.len(),
            reader_splits: self.rows.splits,
            reader_generated_prepared_batch_report,
            control_plane_micros: self.control_micros,
            evidence_collection_micros,
            max_chunk_rows: self.rows.max_chunk,
            resource_envelope: self.policy.resource_envelope(),
            max_parallelism_requested: self.policy.max_parallelism,
            scan_concurrency_per_worker: self.policy.scan_concurrency_per_worker(),
            projected_columns: self
                .fields
                .output
                .or(self.fields.projected)
                .unwrap_or_default(),
            filter_pushdown_applied: self.fields.pushed_filter,
            projection_pushdown_applied: self.fields.pushed_projection,
            residual_predicate_materialization: ResidualPredicateMaterialization::from_flags(
                self.fields.residual,
                self.rows.materialized,
            ),
            source_order_limit: self.fields.limit,
            embedded_layout: self.layout.ok_or_else(|| {
                ShardLoomError::InvalidOperation("local Vortex scan opened no input".into())
            })?,
            embedded_derived_column_rewrites: self.fields.rewrites,
        })
    }
}
