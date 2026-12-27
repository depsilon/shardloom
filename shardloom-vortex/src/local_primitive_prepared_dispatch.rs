//! Metadata-based native strategy admission over one retained source generation.

use super::{
    Result, ShardLoomError, VortexLocalPrimitiveExecutionPolicy, VortexQueryPrimitiveRequest,
};
use crate::resident_session::{
    NativeExecutionContext, PreparedVortexSource, ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::dtype::{DType, PType};

#[path = "local_primitive_structured_plan.rs"]
mod structured;

pub(super) fn annotate_projection_output(
    request: &VortexQueryPrimitiveRequest,
    source_rows: u64,
    report: &mut super::VortexLocalPrimitiveRowExportReport,
) {
    structured::annotate_report(request, source_rows, report);
}

/// Lower the structured primitive over an already declared native input. Its
/// predicate and projection belong to that input; the source-order limit applies
/// once to the complete input, including when it contains several file scans.
/// # Errors
/// Rejects the same invalid structured payload as single-source preparation.
pub fn structured_projection_plan(
    request: &VortexQueryPrimitiveRequest,
    input: crate::relational_query::VortexRelationalPlan,
) -> Result<crate::relational_query::VortexRelationalPlan> {
    structured::plan(request, input)
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_native_results_tests.rs"]
mod native_results_tests;

/// Construct the scan once from explicit primitive semantics. A sort,
/// aggregate or rewrite can depend on fields absent from its final projection.
/// # Errors
/// Rejects absent source references and noncanonical count declarations.
pub fn primitive_scan(
    request: &VortexQueryPrimitiveRequest,
) -> Result<crate::relational_query::VortexRelationalPlan> {
    use super::VortexQueryPrimitiveKind as Kind;
    use crate::relational_query::{VortexRelationalPlan, VortexRelationalScan};

    #[cfg(not(feature = "vortex-write"))]
    if request
        .sort_rows
        .as_ref()
        .is_some_and(|sort| sort.spill.is_some())
        || request
            .simple_aggregate
            .as_ref()
            .is_some_and(|agg| agg.spill.is_some())
    {
        return Err(failed("native primitive spill requires vortex-write"));
    }
    let projection = match request.kind {
        Kind::ProjectColumns | Kind::FilterPredicate | Kind::FilterAndProject => {
            request.projection.clone()
        }
        Kind::CountAll => {
            super::collect::validate_count_request(request)?;
            shardloom_plan::ProjectionRequest::All
        }
        Kind::CountWhere => {
            super::prepared_count::validate_request(request)?;
            shardloom_plan::ProjectionRequest::All
        }
        _ => shardloom_plan::ProjectionRequest::All,
    };
    Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: request
            .source_uri
            .clone()
            .ok_or_else(|| failed("primitive source is absent"))?,
        projection,
        predicate: match request.kind {
            Kind::FilterPredicate | Kind::FilterAndProject => {
                Some(super::scan_plan::required_filter(request)?.clone())
            }
            _ => request.predicate.clone(),
        },
    }))
}

/// Prepare an explicit file primitive using the same scan, bound operators
/// and result owner as a relation with registered inputs. The returned
/// operation supports retained results, streaming and output without rebinding.
/// # Errors
/// Rejects cancellation, changed sources, invalid requests and resource denial.
pub fn prepare_primitive_from_source(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<super::prepared_relational::PreparedVortexRelational> {
    use super::VortexQueryPrimitiveKind as Kind;
    cancellation.check()?;
    let (session, source) = bind_source(source, request, Some(policy))?;
    let scan = primitive_scan(request)?;
    if super::prepared_unary::supports(request.kind) && request.structured_projection.is_none() {
        super::prepared_unary::canonical(request, true)?;
    }
    if request.kind == Kind::PivotRows {
        // A pivot's output names are values. Retain the declaration and
        // source, then discover and drain one native population per action.
        let uri = request
            .source_uri
            .as_ref()
            .ok_or_else(|| failed("pivot source is absent"))?;
        let bytes = super::prepared_unary::declaration_bytes(request)?;
        let declaration =
            super::prepared_relational::request_plan::lower(request, scan, source.dtype())?;
        return super::prepared_relational::prepare_relational_with_dynamic_inputs_in_session_controlled(
            std::slice::from_ref(uri), policy, &session, bytes,
            |schemas| schemas.register_prepared_source(uri, source),
            move |_| Ok(declaration.clone()),
            cancellation,
        );
    }
    super::prepared_relational::prepare_relational_with_owner(
        policy,
        session,
        Some(request),
        |schemas| {
            let uri = request
                .source_uri
                .as_ref()
                .ok_or_else(|| failed("primitive source is absent"))?;
            schemas.register_prepared_source(uri, source)?;
            schemas.primitive_plan(request, scan)
        },
        cancellation,
    )
}

/// Prepare only the projection family using the common primitive binder.
/// # Errors
/// Rejects nonprojections and propagates primitive admission failures.
#[cfg(feature = "vortex-write")]
pub fn prepare_projection_from_source(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<super::prepared_relational::PreparedVortexRelational> {
    use super::VortexQueryPrimitiveKind as Kind;
    if !(matches!(
        request.kind,
        Kind::ProjectColumns | Kind::FilterPredicate | Kind::FilterAndProject
    ) || request.kind == Kind::ExpressionProjectRows
        && request.structured_projection.is_some())
    {
        return Err(failed("requires an admitted native projection or filter"));
    }
    prepare_primitive_from_source(request, policy, source, cancellation)
}

/// Prepare the source with the same CPU ownership as the optimized operation.
/// No query rows are read and no alternative operation is executed here.
/// # Errors
/// Rejects nonlocal sources, invalid resource grants and source-open failures.
pub fn prepare_source(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<PreparedVortexSource> {
    let session = super::prepared_aggregate::aggregate_session(request, policy)?;
    prepare_source_in_session(request, policy, &session, &CancellationToken::default())
}

/// Prepare a source in a caller-owned resident session under its parent
/// cancellation/deadline token. This validates the same operation policy without
/// creating another session or changing native strategy selection.
///
/// # Errors
/// Rejects cancellation, invalid session grants, nonlocal sources and source-open
/// failures.
pub fn prepare_source_in_session(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexSource> {
    cancellation.check()?;
    super::prepared_relational::validate_session_policy(policy, session)?;
    let uri = request
        .source_uri
        .as_ref()
        .ok_or_else(|| failed("source URI is absent"))?;
    let path = super::local_vortex_path(uri, request.kind)?
        .ok_or_else(|| failed("requires one local native source"))?;
    let source = session.prepare_file_with_cancellation(path, cancellation)?;
    cancellation.check()?;
    Ok(source)
}

/// Select extended native semantics from authoritative referenced field types.
/// This reads retained metadata only; unsupported metadata is rejected at bind.
/// # Errors
/// Rejects changed generations, nonstruct schemas and unknown referenced fields.
pub fn requires_relational(
    source: &PreparedVortexSource,
    columns: Option<&[String]>,
) -> Result<bool> {
    requires_relational_names(
        source,
        columns.map(|names| names.iter().map(String::as_str)),
    )
}

fn requires_relational_names<'a>(
    source: &PreparedVortexSource,
    columns: Option<impl Iterator<Item = &'a str>>,
) -> Result<bool> {
    source.validate_generation()?;
    let fields = source
        .dtype()
        .as_struct_fields_opt()
        .ok_or_else(|| failed("requires a struct source schema"))?;
    let extended = |dtype: &DType| {
        super::native_payload::is_nested(dtype)
            || matches!(
                dtype,
                DType::Binary(_)
                    | DType::Decimal(..)
                    | DType::Extension(_)
                    | DType::Primitive(PType::F16, _)
            )
    };
    if let Some(columns) = columns {
        for column in columns {
            let dtype = fields
                .try_field(column)
                .map_err(super::vortex_error)?
                .ok_or_else(|| failed("referenced source column is absent"))?;
            if extended(&dtype) {
                return Ok(true);
            }
        }
        Ok(false)
    } else {
        Ok(fields.fields().any(|dtype| extended(&dtype)))
    }
}

/// Inspect only source fields referenced by the already-lowered native request.
/// Output aliases and SQL spelling do not participate in schema selection.
/// # Errors
/// Rejects incomplete requests, changed sources and absent referenced fields.
pub fn request_requires_relational(
    source: &PreparedVortexSource,
    request: &VortexQueryPrimitiveRequest,
) -> Result<bool> {
    use super::VortexQueryPrimitiveKind as Kind;
    let projected;
    let columns: &[shardloom_core::ColumnRef] = match request.kind {
        Kind::CountAll => return Ok(false),
        Kind::SimpleAggregate => {
            projected = super::required_simple_aggregate(request)?.projected_columns();
            &projected
        }
        Kind::CountWhere => &[],
        Kind::ProjectColumns | Kind::FilterPredicate | Kind::FilterAndProject | Kind::SortRows => {
            match &request.projection {
                shardloom_plan::ProjectionRequest::All => return requires_relational(source, None),
                shardloom_plan::ProjectionRequest::Columns(columns) => columns,
            }
        }
        _ => {
            return Err(failed(
                "source strategy selection is not admitted for this operation",
            ));
        }
    };
    let mut hidden = Vec::new();
    if let Some(predicate) = &request.predicate {
        super::append_predicate_columns(predicate, &mut hidden);
    }
    if request.kind == Kind::SortRows {
        hidden.extend(super::required_sort_rows(request)?.order_columns());
    }
    let names = columns
        .iter()
        .chain(hidden.iter().filter(|name| !columns.contains(name)))
        .map(shardloom_core::ColumnRef::as_str);
    requires_relational_names(source, Some(names))
}

/// Resolve the caller's name before invoking an external loader. A source
/// already owned by this session may still name a different file. Retain the
/// exact alias as well as the open descriptor for later generation checks.
pub(super) fn load_requested_file(
    request: &VortexQueryPrimitiveRequest,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
    open_source: impl FnOnce(&std::path::Path) -> Result<PreparedVortexSource>,
    error: fn(&str) -> ShardLoomError,
) -> Result<PreparedVortexSource> {
    cancellation.check()?;
    let uri = request
        .source_uri
        .as_ref()
        .ok_or_else(|| error("source URI is required"))?;
    let path = super::local_vortex_path(uri, request.kind)?
        .ok_or_else(|| error("requires one local Vortex file"))?;
    let absolute = std::path::absolute(&path).map_err(super::vortex_error)?;
    let source = open_source(&path)?;
    if !source.retained_session().same_owner(session) {
        return Err(error(
            "retained source belongs to a different session owner",
        ));
    }
    cancellation.check()?;
    let source = source.bind_loaded_path(&absolute, cancellation)?;
    cancellation.check()?;
    Ok(source)
}

pub(super) fn bind_source(
    source: PreparedVortexSource,
    request: &VortexQueryPrimitiveRequest,
    policy: Option<VortexLocalPrimitiveExecutionPolicy>,
) -> Result<(ResidentVortexSession, PreparedVortexSource)> {
    bind_source_with_context(source, request, policy, None)
}

pub(super) fn bind_source_with_context(
    source: PreparedVortexSource,
    request: &VortexQueryPrimitiveRequest,
    policy: Option<VortexLocalPrimitiveExecutionPolicy>,
    context: Option<&crate::resident_session::NativeExecutionContext<'_>>,
) -> Result<(ResidentVortexSession, PreparedVortexSource)> {
    let uri = request
        .source_uri
        .as_ref()
        .ok_or_else(|| failed("source URI is absent"))?;
    let path = super::local_vortex_path(uri, request.kind)?
        .ok_or_else(|| failed("requires one local native source"))?;
    let path = std::path::absolute(path).map_err(super::vortex_error)?;
    let source = source.bind_file_path(&path, context)?;
    let session = source.retained_session();
    if let Some(policy) = policy {
        let snapshot = session.snapshot();
        if policy.max_parallelism == 0
            || policy.max_parallelism != policy.resource_envelope.max_parallelism
            || session.parallelism() > policy.max_parallelism
            || snapshot.memory.limit_bytes > policy.resource_envelope.memory_budget_bytes
        {
            return Err(failed(
                "retained source exceeds the requested resource grant",
            ));
        }
    }
    Ok((session, source))
}

/// Run the existing optimized order strategy on an already admitted source.
/// # Errors
/// Rejects mismatched generations, resource grants and unsupported sort requests.
pub fn execute_sort(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
) -> Result<super::VortexLocalPrimitiveExecutionReport> {
    execute_sort_controlled(request, policy, source, &CancellationToken::default())
}

/// Run the existing optimized order strategy under the caller's operation token.
/// Source selection, sort strategy and output semantics are unchanged.
/// # Errors
/// Rejects cancellation, mismatched generations, resource grants and unsupported
/// sort requests.
pub fn execute_sort_controlled(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<super::VortexLocalPrimitiveExecutionReport> {
    let action = SortAction::bind(request, policy, source, cancellation)?;
    let report = action.run(None, |report, _, context| {
        context.take_native_file_scan_evidence()?;
        Ok(report)
    })?;
    action.cancellation.check()?;
    if !report.has_errors() {
        action.complete()?;
    }
    Ok(report)
}

/// Complete sort output through the shared bounded JSON sink. The same native
/// sort producer owns selection, spill, ordering and cleanup; no rows are read
/// from a diagnostic report and the source is not replayed.
pub struct CollectedVortexSort {
    pub timing: super::query_timing::QueryTiming,
    pub report: super::VortexLocalPrimitiveExecutionReport,
    pub native_io_certificate: shardloom_core::NativeIoCertificate,
    pub result_jsonl: shardloom_exec::live_memory::Budgeted<String>,
    pub result_schema_json: shardloom_exec::live_memory::Budgeted<String>,
    file_scan_metadata: Option<shardloom_exec::live_memory::MemoryLease>,
}

impl CollectedVortexSort {
    /// Result strings and native scan evidence retained by this result owner.
    #[must_use]
    pub fn reserved_bytes(&self) -> u64 {
        self.result_jsonl.reserved_bytes()
            + self.result_schema_json.reserved_bytes()
            + self
                .file_scan_metadata
                .as_ref()
                .map_or(0, shardloom_exec::live_memory::MemoryLease::bytes)
    }
}

/// Native sort evidence from the same producer that delivered the result.
pub struct ExecutedVortexSort {
    pub report: super::VortexLocalPrimitiveExecutionReport,
    pub native_io_certificate: shardloom_core::NativeIoCertificate,
    pub runtime: crate::resident_session::ResidentSessionSnapshot,
    _file_scan_metadata: Option<shardloom_exec::live_memory::MemoryLease>,
}

/// Complete native sort output retaining the original shared buffer owners.
pub struct ExecutedOwnedVortexSort {
    pub execution: ExecutedVortexSort,
    pub result: crate::resident_session::OwnedVortexResultBatch,
}

/// Deliver complete native sort batches using the existing ordering and spill
/// provider. The consumer borrows its operation context and controls backpressure.
/// Empty results deliver their declared schema once. Batches remain provisional
/// until final source validation and this method's successful return.
/// # Errors
/// Rejects invalid requests, source changes, pressure, cancellation or consumer
/// errors. No JSON/row representation or fixed collection ceiling is introduced.
pub fn for_each_sort_batch(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
    cancellation: &CancellationToken,
    mut consume: impl FnMut(
        vortex::array::ArrayRef,
        &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<()>,
) -> Result<ExecutedVortexSort> {
    let action = SortAction::bind(request, policy, source, cancellation)?;
    let delivery = action.deliver(&mut consume)?;
    action.complete_native(delivery)
}

/// Retain every native sort batch under the source's existing shared allocation.
/// The producer retains ordering, tie and spill semantics; collection adds only
/// an accounted array container and does not impose a row or text-byte limit.
/// # Errors
/// Rejects invalid requests, pressure, source changes or cancellation. Partial
/// buffers and container credits are released if any stage fails.
pub fn execute_sort_native_result(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<ExecutedOwnedVortexSort> {
    let action = SortAction::bind(request, policy, source, cancellation)?;
    let mut arrays = super::native_capacity::ReservedVec::new(action.session.memory())?;
    let delivery = action.deliver(&mut |array, context| {
        context.check_cancelled()?;
        arrays.push(array)
    })?;
    action.cancellation.check()?;
    let (arrays, ownership) = arrays.into_parts();
    let result = action.session.own_completed_arrays(arrays, ownership)?;
    let execution = action.complete_native(delivery)?;
    Ok(ExecutedOwnedVortexSort { execution, result })
}

/// # Errors
/// Rejects invalid sources, resource pressure, changed generations, cancellation
/// and complete results exceeding 65,536 rows or the 8-MiB JSON bound.
pub fn collect_sort(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
) -> Result<CollectedVortexSort> {
    collect_sort_controlled(request, policy, source, &CancellationToken::default())
}

/// Collect the optimized native sort result under the caller's operation token.
/// JSON output remains bounded and owned by the retained source's session.
/// # Errors
/// Rejects cancellation, invalid sources, resource pressure, changed generations,
/// and results exceeding the existing row/JSON bounds.
pub fn collect_sort_controlled(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<CollectedVortexSort> {
    let started = std::time::Instant::now();
    let action = SortAction::bind(request, policy, source, cancellation)?;
    let mut sink = super::collect::JsonRows::new(action.session.memory(), 8 * 1024 * 1024, true)?;
    let SortDelivery {
        report,
        certificate: mut native_io_certificate,
        metadata: file_scan_metadata,
        ..
    } = action.deliver(&mut |array, context| sink.append_native(&array, context))?;
    action.cancellation.check()?;
    let (result_jsonl, result_schema_json, mut timing) =
        sink.finish_with_timing(&mut native_io_certificate, started)?;
    action.complete()?;
    timing.execution = started
        .elapsed()
        .saturating_sub(timing.result_serialization);
    Ok(CollectedVortexSort {
        timing,
        report,
        native_io_certificate,
        result_jsonl,
        result_schema_json,
        file_scan_metadata,
    })
}

type SortConsumer<'a> =
    dyn FnMut(vortex::array::ArrayRef, &NativeExecutionContext<'_>) -> Result<()> + 'a;

struct SortDelivery {
    report: super::VortexLocalPrimitiveExecutionReport,
    certificate: shardloom_core::NativeIoCertificate,
    metadata: Option<shardloom_exec::live_memory::MemoryLease>,
    drivers: usize,
}

// Only the terminal action admits the request name. Keep that exact binding
// through collection and the final generation check, including symlink aliases.
struct SortAction<'a> {
    request: &'a VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: ResidentVortexSession,
    source: PreparedVortexSource,
    cancellation: CancellationToken,
}

impl<'a> SortAction<'a> {
    fn bind(
        request: &'a VortexQueryPrimitiveRequest,
        policy: VortexLocalPrimitiveExecutionPolicy,
        source: &PreparedVortexSource,
        parent: &CancellationToken,
    ) -> Result<Self> {
        parent.check()?;
        if request.kind != super::VortexQueryPrimitiveKind::SortRows {
            return Err(failed("requires a sort request"));
        }
        let (session, source) = bind_source(source.clone(), request, Some(policy))?;
        let sort = super::required_sort_rows(request)?;
        let cancellation = sort.spill.as_ref().map_or_else(
            || parent.clone(),
            |spill| {
                CancellationToken::from_shared_flag_with_parent(
                    std::sync::Arc::clone(&spill.cancellation),
                    parent,
                )
            },
        );
        cancellation.check()?;
        Ok(Self {
            request,
            policy,
            session,
            source,
            cancellation,
        })
    }

    fn run<T>(
        &self,
        consumer: Option<&mut SortConsumer<'_>>,
        finish: impl FnOnce(
            super::VortexLocalPrimitiveExecutionReport,
            usize,
            &NativeExecutionContext<'_>,
        ) -> Result<T>,
    ) -> Result<T> {
        self.session
            .with_native_execution_context(&self.cancellation, |context| {
                // Report-only calls have no terminal certificate to own reuse.
                if consumer.is_some() {
                    context.enable_fsst_matcher_reuse();
                }
                let (report, drivers, _) = execute_sort_in_context(
                    self.request,
                    self.policy,
                    &self.source,
                    consumer,
                    context,
                )?;
                finish(report, drivers, context)
            })
    }

    fn deliver(&self, consumer: &mut SortConsumer<'_>) -> Result<SortDelivery> {
        self.run(Some(consumer), |report, drivers, context| {
            let mut certificate =
                super::local_primitive_native_io_certificate(self.request, &report)?;
            let metadata = context.finish_file_certificate(&mut certificate)?;
            if report.has_errors() || !certificate.is_certified() {
                return Err(failed(
                    "sort execution did not produce a certified native report",
                ));
            }
            Ok(SortDelivery {
                report,
                certificate,
                metadata,
                drivers,
            })
        })
    }

    fn complete(&self) -> Result<()> {
        self.cancellation.check()?;
        self.source.validate_generation()?;
        self.cancellation.check()?;
        self.session.record_completed_execution();
        Ok(())
    }

    fn complete_native(&self, delivery: SortDelivery) -> Result<ExecutedVortexSort> {
        self.complete()?;
        let mut runtime = self.session.snapshot();
        runtime.provider_background_workers =
            runtime.provider_background_workers.max(delivery.drivers);
        Ok(ExecutedVortexSort {
            report: delivery.report,
            native_io_certificate: delivery.certificate,
            runtime,
            _file_scan_metadata: delivery.metadata,
        })
    }
}

pub(crate) fn execute_sort_in_context(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: &PreparedVortexSource,
    mut consumer: Option<&mut SortConsumer<'_>>,
    context: &crate::resident_session::NativeExecutionContext<'_>,
) -> Result<(super::VortexLocalPrimitiveExecutionReport, usize, usize)> {
    // Request/source identity is admitted before this borrowed call. Do not
    // reacquire metadata admission while the enclosing execution holds it.
    let session = source.retained_session();
    session.validate_execution_context(context)?;
    super::prepared_relational::validate_session_policy(policy, &session)?;
    context.register_native_file_scan_source(source)?;
    let (policy, physical) = policy.with_physical_policy_for_request(request);
    let bounds = super::sort_input::Bounds::new(request)?;
    let uri = request
        .source_uri
        .as_ref()
        .ok_or_else(|| failed("sort source is absent"))?;
    let path = source.held_file_path()?;
    let grant = super::sort_input::Grant::prepared(
        request,
        policy,
        context,
        source,
        &bounds,
        consumer.is_some(),
    )?;
    let lanes = grant.lanes;
    let read = |file: &vortex::file::VortexFile| {
        let collect = consumer.is_some();
        let columns =
            super::projected_column_names(source.dtype(), &request.projection, request.kind)?;
        let mut consume = |array| {
            consumer
                .as_mut()
                .ok_or_else(|| failed("sort sink is absent"))?(array, context)
        };
        let mut output = if collect {
            let fields = columns
                .iter()
                .map(|name| {
                    Ok((
                        name.clone(),
                        super::completed_result::source_field(source.dtype(), name)?,
                    ))
                })
                .collect::<Result<Vec<_>>>()?;
            Some(super::completed_result::CompletedRows::streaming_native(
                fields,
                context.memory(),
                2048,
                context.cancellation().clone(),
                context.float_policy(),
                &mut consume,
            )?)
        } else {
            None
        };
        super::sort_input::read(
            &[super::partition_file::Source {
                uri,
                path,
                file: std::borrow::Cow::Borrowed(file),
                payload_partition: None,
            }],
            request,
            policy,
            context,
            columns,
            output.as_mut(),
            bounds,
            grant,
        )
    };
    let (mut scan, drivers) = if lanes > 1 {
        // The same source view stays admitted across both phases. Key jobs
        // retire before the payload reader can acquire background drivers.
        let scan = source.with_admitted_native_execution(context, |file, _| read(file))?;
        (scan, context.compute_lanes().saturating_sub(1))
    } else {
        source.with_admitted_native_execution_temporary_drivers(context, |file, _, _| read(file))?
    };
    let mut summary: serde_json::Value =
        serde_json::from_str(&scan.result_summary).map_err(|error| failed(&error.to_string()))?;
    let work = summary
        .as_object_mut()
        .ok_or_else(|| failed("sort work report is not an object"))?;
    work.insert("sort_provider_background_workers".into(), drivers.into());
    work.insert(
            "sort_provider_cpu_scope".into(),
            if lanes > 1 {
                "same_prepared_source;admitted_grant;key_workers_joined_before_payload_drivers;temporary_drivers_joined_before_return;not_measured_utilization_or_io_threads"
            } else {
                "same_prepared_source;admitted_grant;temporary_drivers_joined_before_return;no_concurrent_sort_worker_pool;not_measured_utilization_or_io_threads"
            }.into(),
        );
    scan.result_summary = summary.to_string();
    super::sort_rows_report(request, &scan).map(|report| {
        (
            report.with_physical_policy(physical),
            drivers,
            lanes.min(scan.scan.arrays_read_count.max(1)),
        )
    })
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native source dispatch: {message}; no fallback execution was attempted"
    ))
}

/// Write one output from the shared bound primitive. The optional return
/// shape is retained for compatibility. Successful writes return `Some`.
/// # Errors
/// Rejects changed sources, unsupported requests, resource pressure and failed
/// output. Aggregate and order writers retain their existing spill contracts.
#[cfg(feature = "vortex-write")]
pub fn try_write_source(
    request: &VortexQueryPrimitiveRequest,
    output: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: PreparedVortexSource,
) -> Result<Option<super::VortexLocalPrimitiveRowExportReport>> {
    try_write_source_controlled(
        request,
        output,
        format,
        overwrite,
        policy,
        source,
        &CancellationToken::default(),
    )
}

/// Write under the operation's parent cancellation/deadline token.
/// Successful writes return `Some`. All failures are terminal.
/// # Errors
/// Rejects cancellation, changed sources, unsupported requests, resource pressure
/// and failed output.
#[cfg(feature = "vortex-write")]
pub fn try_write_source_controlled(
    request: &VortexQueryPrimitiveRequest,
    output: &std::path::Path,
    format: super::VortexLocalPrimitiveRowExportFormat,
    overwrite: bool,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<Option<super::VortexLocalPrimitiveRowExportReport>> {
    let written = super::output_fanout::write_primitive_with_source(
        request,
        &[(output.to_path_buf(), format)],
        overwrite,
        policy,
        source,
        cancellation,
    )?;
    written
        .outputs
        .into_iter()
        .next()
        .map(Some)
        .ok_or_else(|| failed("primitive writer did not return its completed output"))
}
