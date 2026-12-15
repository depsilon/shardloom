//! Admit a local or prepared sort under one query context. Every source
//! participates in the order proof before the first candidate can be dropped.

use super::{
    DatasetUri, LocalVortexPartitionSource, LocalVortexRowsScan, LocalVortexScanPlan, Result,
    SHARDLOOM_SOURCE_ROW_ID_COLUMN, ShardLoomError, SortRowsLateMaterializationPolicy,
    VortexLocalPrimitiveExecutionPolicy, VortexQueryPrimitiveRequest, VortexSortRowsRequest,
    completed_result::CompletedRows, parallel_sort_topk::Keys, projected_column_names,
    required_sort_rows, scan_plan, sort_payload::Source,
    sort_retention_flush_threshold_for_envelope, sort_row_candidate_value_column_indices,
    sort_row_column_index, sort_row_order_column_indices, sort_row_output_column_indices,
    sort_rows_late_materialization_policy, sort_scan, sort_spill, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use std::{borrow::Cow, path::Path, sync::Arc};
use vortex::{array::dtype::DType, io::runtime::BlockingRuntime};

pub(super) fn failed(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "local Vortex sort: {reason}; no fallback execution was attempted"
    ))
}

fn with_sort_context(
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: Option<&NativeExecutionContext<'_>>,
    run: impl FnOnce(&NativeExecutionContext<'_>) -> Result<LocalVortexRowsScan>,
) -> Result<LocalVortexRowsScan> {
    if let Some(context) = context {
        context.check_cancelled()?;
        return run(context);
    }
    #[cfg(unix)]
    {
        let envelope = policy.resource_envelope();
        let session = crate::resident_session::ResidentVortexSession::new(
            envelope.memory_budget_bytes,
            envelope.max_parallelism,
        )?;
        session.with_native_execution_context(
            &shardloom_exec::compute_pool::CancellationToken::default(),
            run,
        )
    }
    #[cfg(not(unix))]
    {
        let _ = policy;
        Err(ShardLoomError::InvalidOperation(
            "native sort requires a supported resource owner; no fallback execution was attempted"
                .into(),
        ))
    }
}

pub(super) fn single(
    uri: &DatasetUri,
    path: &Path,
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: Option<&NativeExecutionContext<'_>>,
) -> Result<LocalVortexRowsScan> {
    read_paths(std::iter::once((uri, path)), request, policy, context, None)
}

pub(super) fn partitioned(
    sources: &[LocalVortexPartitionSource],
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: Option<&NativeExecutionContext<'_>>,
    output: Option<&mut CompletedRows<'_>>,
) -> Result<LocalVortexRowsScan> {
    read_paths(
        sources
            .iter()
            .map(|source| (&source.uri, source.path.as_path())),
        request,
        policy,
        context,
        output,
    )
}

fn read_paths<'a>(
    paths: impl ExactSizeIterator<Item = (&'a DatasetUri, &'a Path)>,
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: Option<&NativeExecutionContext<'_>>,
    output: Option<&mut CompletedRows<'_>>,
) -> Result<LocalVortexRowsScan> {
    let bounds = Bounds::new(request)?;
    with_sort_context(policy, context, |context| {
        let _ownership = context.memory().reserve(
            (paths.len() as u64)
                .saturating_mul(512)
                .saturating_add(4096),
        )?;
        let opened = paths
            .map(|(uri, path)| {
                context.check_cancelled()?;
                let file = context
                    .runtime()
                    .block_on(context.open_local_file(path))
                    .map_err(vortex_error)?;
                Ok((uri, path, file))
            })
            .collect::<Result<Vec<_>>>()?;
        let sources = opened
            .iter()
            .map(|(uri, path, file)| Source { uri, path, file })
            .collect::<Vec<_>>();
        let first = sources
            .first()
            .ok_or_else(|| failed("missing source partition"))?;
        let outputs =
            projected_column_names(first.file.dtype(), &request.projection, request.kind)?;
        read(
            &sources,
            request,
            policy,
            context,
            outputs,
            output,
            bounds,
            context.cpu_lanes(),
        )
    })
}

pub(super) struct Bounds {
    pub(super) limit: usize,
    pub(super) retained: usize,
}

impl Bounds {
    pub(super) fn new(request: &VortexQueryPrimitiveRequest) -> Result<Self> {
        let sort = required_sort_rows(request)?;
        let limit = request
            .source_order_limit
            .filter(|&limit| limit > 0)
            .ok_or_else(|| failed("requires a positive bounded row count"))?;
        let retained = limit
            .checked_add(sort.offset)
            .ok_or_else(|| failed("limit plus offset overflowed"))?;
        Ok(Self { limit, retained })
    }
}

pub(super) struct Plan<'a> {
    pub(super) request: &'a VortexQueryPrimitiveRequest,
    pub(super) sort: &'a VortexSortRowsRequest,
    pub(super) policy: VortexLocalPrimitiveExecutionPolicy,
    pub(super) bounds: Bounds,
    pub(super) late: SortRowsLateMaterializationPolicy,
    pub(super) source_rows: u64,
    pub(super) keys: Arc<Keys>,
    pub(super) outputs: Vec<String>,
    pub(super) output_indices: Option<Vec<usize>>,
    pub(super) streaming: bool,
    pub(super) workers: usize,
    first: LocalVortexScanPlan,
    dtype: &'a DType,
}

impl Plan<'_> {
    /// Equal physical schemas borrow the binding. A different dictionary of
    /// fields or literal type requires its own rewrite and compatibility check.
    pub(super) fn bind(&self, dtype: &DType) -> Result<Cow<'_, LocalVortexScanPlan>> {
        if dtype == self.dtype {
            return Ok(Cow::Borrowed(&self.first));
        }
        super::native_sort_block::validate_partition_dtype(
            self.keys.uniform,
            Some(self.dtype),
            dtype,
        )?;
        let outputs = projected_column_names(dtype, &self.request.projection, self.request.kind)?;
        if outputs != self.outputs {
            return Err(failed("output columns differ across source partitions"));
        }
        let plan = scan_plan::sort_keys(dtype, self.request, &outputs, self.late.enabled)?;
        if plan.projected_columns != self.first.projected_columns
            || plan.filter.is_some() != self.first.filter.is_some()
        {
            return Err(failed(
                "ordering fields or row identity differ across source partitions",
            ));
        }
        Ok(Cow::Owned(plan))
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn read(
    sources: &[Source<'_>],
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: &NativeExecutionContext<'_>,
    outputs: Vec<String>,
    output: Option<&mut CompletedRows<'_>>,
    bounds: Bounds,
    lanes: usize,
) -> Result<LocalVortexRowsScan> {
    context.check_cancelled()?;
    let sort = required_sort_rows(request)?;
    let dtype = sources
        .first()
        .ok_or_else(|| failed("missing physical source"))?
        .file
        .dtype();
    let source_rows = sources.iter().try_fold(0_u64, |rows, source| {
        rows.checked_add(source.file.row_count())
            .ok_or_else(|| failed("source row count overflowed"))
    })?;
    // The scalar order of unlike numeric families need not be transitive.
    // Disable all local reductions before inspecting an incompatible input.
    let uniform = sources.iter().all(|source| source.file.dtype() == dtype);
    if sources.len() != 1 && sort.spill.is_some() {
        return Err(failed(
            "native sort spill is not admitted for partitioned sources",
        ));
    }
    let _spill_grant = sort
        .spill
        .as_ref()
        .map(|spill| context.memory().reserve(spill.memory_bytes))
        .transpose()?;
    let mut spill = sort_spill::admit(
        request,
        dtype,
        policy.resource_envelope().memory_budget_bytes,
        bounds.limit,
    )?;
    let streaming = output.as_ref().is_some_and(|output| output.is_streaming());
    let mut late =
        sort_rows_late_materialization_policy(source_rows, &outputs, sort, bounds.retained);
    if let Some(spill) = &mut spill {
        spill.set_parent_cancellation(context.cancellation());
        late.enabled = true;
        late.reason = "explicit_native_sort_spill_row_refs";
    }
    if streaming {
        late.enabled = true;
        late.reason = "bounded_native_result_payload_batches";
    }
    let first = scan_plan::sort_keys(dtype, request, &outputs, late.enabled)?;
    let columns = &first.projected_columns;
    let output_indices = (!late.enabled)
        .then(|| sort_row_output_column_indices(columns, &outputs))
        .transpose()?;
    let order = sort_row_order_column_indices(columns, &sort.order_by)?;
    let (value_indices, order_indices) =
        sort_row_candidate_value_column_indices(columns.len(), &order, late.enabled);
    let source_id = (late.enabled && first.filter.is_some())
        .then(|| sort_row_column_index(columns, SHARDLOOM_SOURCE_ROW_ID_COLUMN))
        .transpose()?;
    let keys = Arc::new(Keys {
        columns: columns.clone(),
        value_indices,
        order_indices,
        order_by: sort.order_by.clone(),
        tie_policy: sort.tie_policy,
        retained_cap: bounds.retained,
        flush_threshold: sort_retention_flush_threshold_for_envelope(
            bounds.retained,
            policy.resource_envelope(),
        ),
        source_id,
        uniform,
        spill: spill.is_some(),
    });
    let workers = if spill.is_some() || context.provider_background_workers() != 0 {
        1
    } else {
        shardloom_exec::compute_pool::bounded_cpu_parallelism(
            policy.resource_envelope.max_parallelism,
        )
        .min(lanes)
    };
    let plan = Plan {
        request,
        sort,
        policy,
        bounds,
        late,
        source_rows,
        keys,
        outputs,
        output_indices,
        streaming,
        workers,
        first,
        dtype,
    };
    sort_scan::execute(plan, sources, context, spill, output)
}
