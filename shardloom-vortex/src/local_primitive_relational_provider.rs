//! Native file strategies shared by typed and SQL relational declarations.
//! Selection is metadata-only, after the ordinary complete-tree type binder.

use super::native_pipeline::FileKernels;
use super::{
    Metrics, NativeExecutionContext, Node, Result, VortexLocalPrimitiveExecutionPolicy, add, failed,
};
use crate::{
    local_primitives::{
        self as native, VortexLocalPrimitiveExecutionReport as Report,
        VortexQueryPrimitiveKind as Kind, VortexQueryPrimitiveRequest as Request,
    },
    resident_session::{PreparedVortexProjection, PreparedVortexSource},
};
use shardloom_core::NativeIoCertificate;
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use vortex::array::{
    ArrayRef, IntoArray as _,
    arrays::{ConstantArray, StructArray},
    dtype::{DType, FieldNames, Nullability, PType},
    validity::Validity,
};

#[path = "local_primitive_relational_provider_memory.rs"]
mod memory;
#[path = "local_primitive_relational_provider_output.rs"]
mod output;
#[path = "local_primitive_relational_provider_partitions.rs"]
mod partitions;
#[path = "local_primitive_relational_provider_plan.rs"]
mod plan;
#[path = "local_primitive_relational_source_facts.rs"]
mod source_facts;
#[path = "local_primitive_relational_provider_view.rs"]
mod view;
pub(super) use plan::{conjoin, predicate_preserves_typed_semantics, scan_predicate};
pub(super) use source_facts::validated_payload;

pub(super) fn single_file(node: &Node) -> Option<usize> {
    view::View::Node(node)
        .target()
        .filter(|target| target.partitions.is_none())
        .map(|target| target.index)
}

pub(super) struct Prepared {
    strategy: Strategy,
    // Provider field -> public result name. This is an encoded-column view.
    output: Vec<(String, String)>,
    _metadata: MemoryLease,
}

pub(super) struct Selection {
    pub(super) provider: Option<Prepared>,
    pub(super) reason: &'static str,
}

impl Selection {
    pub(super) const fn declined(reason: &'static str) -> Self {
        Self {
            provider: None,
            reason,
        }
    }
}

struct FileOperation {
    request: Request,
    sources: partitions::Files,
    policy: VortexLocalPrimitiveExecutionPolicy,
}

struct Projection {
    operation: PreparedVortexProjection,
    // Only an exact match in physical field order and predicate may
    // supply the declaration's expressions to range and probe scans.
    matches_scan: bool,
}

enum Strategy {
    Files(Box<FileOperation>),
    CountWhere(Box<native::prepared_count::PreparedVortexCountWhere>),
    Aggregate(Box<native::prepared_aggregate::PreparedVortexAggregate>),
    Projection(Box<Projection>),
}

pub(super) struct Executed {
    pub(super) report: Option<Report>,
    pub(super) certificate: Option<NativeIoCertificate>,
}

// The uncredited general file map cannot own grouped column counts. Preserve
// groups with only NULL values in the bound operator's credited count pages.
fn needs_group_state(request: &Request) -> bool {
    request.simple_aggregate.as_ref().is_some_and(|aggregate| {
        !(aggregate.group_by.is_empty() && aggregate.group_expressions.is_empty())
            && aggregate.measures.iter().all(|measure| {
                measure.function.eq_ignore_ascii_case("count") && measure.column.is_some()
            })
    })
}

/// Transfer only the caller's run permission. Expressions, names and
/// ordering come from the checked bound declaration, including in a spill.
fn admit_file_kernel(
    bound: &mut Request,
    admitted: FileKernels<'_>,
) -> Result<Option<&'static str>> {
    let original = match admitted {
        FileKernels::Disabled => return Ok(Some("file_kernels_disabled")),
        #[cfg(feature = "vortex-write")]
        FileKernels::MetadataOnly => {
            return Ok(
                (bound.kind != Kind::CountAll).then_some("spill_requires_shared_relational_state")
            );
        }
        FileKernels::Equivalent(None) => return Ok(None),
        FileKernels::Equivalent(Some(original)) => original,
    };
    match (bound.kind, original.kind) {
        (Kind::SortRows, Kind::SortRows) => {
            let sort = bound
                .sort_rows
                .as_mut()
                .ok_or_else(|| failed("missing bound sort"))?;
            sort.spill
                .clone_from(&native::required_sort_rows(original)?.spill);
        }
        (Kind::SimpleAggregate, Kind::SimpleAggregate) => {
            let aggregate = bound
                .simple_aggregate
                .as_mut()
                .ok_or_else(|| failed("missing bound aggregate"))?;
            aggregate
                .spill
                .clone_from(&native::required_simple_aggregate(original)?.spill);
        }
        _ => return Ok(Some("spill_requires_complete_bound_operator")),
    }
    Ok(None)
}

fn typed_execution_requirement(
    root: &Node,
    request: &Request,
    float_policy: shardloom_core::FloatPolicy,
) -> Option<&'static str> {
    if float_policy == shardloom_core::FloatPolicy::Extended && request.kind != Kind::CountAll {
        return Some("extended_float_policy_requires_shared_relational_execution");
    }
    if request.kind == Kind::SortRows && plan::sort_requires_payload_validation(root) {
        return Some("sort_payload_validation_requires_shared_relational_execution");
    }
    if needs_group_state(request) {
        return Some("grouped_column_counts_require_shared_relational_state");
    }
    None
}

impl view::Target<'_> {
    // A single addressable scan can feed the ordinary reduction grant.
    // Partitions already have their own cross-file work and validation.
    fn permits_shared_ranges(
        &self,
        source: &PreparedVortexSource,
        policy: VortexLocalPrimitiveExecutionPolicy,
    ) -> bool {
        policy.max_parallelism > 1
            && self.partitions.is_none()
            && source.file().row_count() >= super::ranges::MIN_PARALLEL_ROWS
    }
}

pub(super) fn prepare(
    root: &Node,
    sources: &[PreparedVortexSource],
    policy: VortexLocalPrimitiveExecutionPolicy,
    memory: &LiveMemoryPool,
    float_policy: shardloom_core::FloatPolicy,
    context: Option<&NativeExecutionContext<'_>>,
    admitted: FileKernels<'_>,
) -> Result<Selection> {
    let Some(target) = view::View::Node(root).target() else {
        return Ok(Selection::declined(
            "bound_operation_requires_relational_execution",
        ));
    };
    let source = sources
        .get(target.index)
        .ok_or_else(|| failed("native pipeline file source is not admitted"))?;
    let Some(bytes) = memory::scratch(root)? else {
        return Ok(Selection::declined(
            "bound_operation_requires_relational_execution",
        ));
    };
    if bytes > memory::available(memory) {
        return Ok(Selection::declined(
            "provider_scratch_exceeds_available_credit",
        ));
    }
    let mut metadata = memory.reserve(bytes)?;
    let names: Vec<_> = root.fields.iter().map(|(name, _)| name.clone()).collect();
    // A caller-supplied spill grant must stay on the complete bound
    // operation. Ordinary groups can use the same credited state as any
    // other batch source before we construct a file-specific aggregate.
    let resident = matches!(admitted, FileKernels::Equivalent(None)).then_some(float_policy);
    let parallel = target.permits_shared_ranges(source, policy);
    let Some(mut lowered) = plan::lower(root, source.dtype(), &names, resident, parallel) else {
        return Ok(Selection::declined(
            "bound_semantics_have_no_equivalent_file_provider",
        ));
    };
    if let Some(reason) = typed_execution_requirement(root, &lowered.request, float_policy) {
        return Ok(Selection::declined(reason));
    }
    if let Some(reason) = admit_file_kernel(&mut lowered.request, admitted)? {
        return Ok(Selection::declined(reason));
    }
    let bytes = memory::retained(&lowered.request, &lowered.output, &names)?;
    if bytes > memory::available(memory).saturating_add(metadata.bytes()) {
        return Ok(Selection::declined(
            "provider_retained_metadata_exceeds_available_credit",
        ));
    }
    metadata.resize(bytes)?;
    let request = lowered.request;
    let (_, source) = native::prepared_dispatch::bind_source_with_context(
        source.clone(),
        &request,
        Some(policy),
        context,
    )?;
    if let Some(reason) = source_requirement(&source, &request)? {
        return Ok(Selection::declined(reason));
    }
    let projection = match target.projection(&request, source.dtype())? {
        Some(plan) if plan.residual_predicate.is_some() => {
            return Ok(Selection::declined(
                "projection_residual_requires_relational_execution",
            ));
        }
        Some(plan) => Some(Box::new(Projection {
            operation: prepare_projection(&source, &request, &plan)?,
            matches_scan: matches!(plan, std::borrow::Cow::Borrowed(_)),
        })),
        None => None,
    };
    if let Some(reason) = result_requirement(
        &source,
        &request,
        projection.as_deref().map(|prepared| &prepared.operation),
        &lowered.output,
        &root.fields,
    )? {
        return Ok(Selection::declined(reason));
    }
    let strategy = if let Some(parts) = target.partitions {
        let scope = context.map_or_else(|| memory.into(), Into::into);
        let Some(files) = partitions::admit(parts, &request, source.dtype(), sources, scope)?
        else {
            return Ok(Selection::declined(
                "partitioned_inputs_require_shared_relational_execution",
            ));
        };
        Strategy::Files(Box::new(FileOperation {
            request,
            sources: files,
            policy,
        }))
    } else {
        if !source_facts::aggregate_inputs_are_safe(source.file(), &request) {
            return Ok(Selection::declined(
                "aggregate_requires_typed_float_validation",
            ));
        }
        prepare_strategy(request, &source, policy, context, projection)?
    };
    Ok(Selection {
        provider: Some(Prepared {
            strategy,
            output: lowered.output.into_iter().zip(names).collect(),
            _metadata: metadata,
        }),
        reason: "equivalent_bound_native_file_provider_selected",
    })
}

fn source_requirement(
    source: &PreparedVortexSource,
    request: &Request,
) -> Result<Option<&'static str>> {
    // A scalar root has no named fields. A parent such as an offset, order
    // or HAVING above COUNT(*) must let its child own the exact footer count
    // before trying to read any source columns for a wider file operation.
    if request.kind != Kind::CountAll && source.dtype().as_struct_fields_opt().is_none() {
        return Ok(Some("scalar_source_only_supplies_cardinality"));
    }
    if native::prepared_dispatch::request_requires_relational(source, request)? {
        return Ok(Some("source_types_require_relational_execution"));
    }
    Ok(None)
}

fn prepare_projection(
    source: &PreparedVortexSource,
    request: &Request,
    plan: &native::LocalVortexScanPlan,
) -> Result<PreparedVortexProjection> {
    let selection = plan
        .projection
        .as_ref()
        .ok_or_else(|| failed("missing bound field selection"))?;
    let max_rows = request.source_order_limit.map_or_else(
        || source.file().row_count().max(1),
        |count| u64::try_from(count).unwrap_or(u64::MAX),
    );
    source.prepare_projection_expr(|| selection, &plan.filter, max_rows, u64::MAX)
}

fn result_requirement(
    source: &PreparedVortexSource,
    request: &Request,
    projection: Option<&PreparedVortexProjection>,
    output: &[String],
    declared: &[(String, DType)],
) -> Result<Option<&'static str>> {
    let mismatch = Some("provider_result_schema_is_not_equivalent");
    if output.len() != declared.len() {
        return Ok(mismatch);
    }
    if let Some(operation) = projection {
        // Vortex already bound this exact selection. Consult its indexed
        // result schema, including parent validity, for every declared alias.
        // Never reconstruct a parallel field list from the whole source.
        let dtype = operation.output_dtype();
        for (name, (_, expected)) in output.iter().zip(declared) {
            if native::completed_result::optional_source_field(dtype, name)?.as_ref()
                != Some(expected)
            {
                return Ok(mismatch);
            }
        }
        return Ok(None);
    }
    let fields = provider_fields(request, source.dtype())?;
    if having_requires_typed_filter(request, source.dtype(), &fields)? {
        return Ok(Some(
            "having_requires_typed_null_or_exact_numeric_semantics",
        ));
    }
    if ordering_requires_typed_execution(request, source.dtype(), &fields)? {
        return Ok(Some("ordering_requires_explicit_typed_null_semantics"));
    }
    if !output.iter().zip(declared).all(|(name, (_, dtype))| {
        fields
            .iter()
            .find(|(field, _)| field == name)
            .is_some_and(|(_, candidate)| candidate == dtype)
    }) {
        return Ok(mismatch);
    }
    Ok(None)
}

fn prepare_strategy(
    request: Request,
    source: &PreparedVortexSource,
    policy: VortexLocalPrimitiveExecutionPolicy,
    context: Option<&NativeExecutionContext<'_>>,
    projection: Option<Box<Projection>>,
) -> Result<Strategy> {
    Ok(match request.kind {
        Kind::CountAll | Kind::SortRows => Strategy::Files(Box::new(FileOperation {
            request,
            sources: partitions::Files::One(source.clone()),
            policy,
        })),
        Kind::CountWhere => Strategy::CountWhere(Box::new(match context {
            Some(context) => native::prepared_count::prepare_count_where_from_source_in_context(
                &request,
                policy,
                source.clone(),
                context,
            )?,
            None => native::prepared_count::prepare_count_where_from_source(
                &request,
                policy,
                source.clone(),
            )?,
        })),
        Kind::SimpleAggregate => Strategy::Aggregate(Box::new(
            native::prepared_aggregate::prepare_aggregate_from_source_with_context(
                &request,
                policy,
                source.clone(),
                context,
            )?,
        )),
        Kind::ProjectColumns | Kind::FilterAndProject => Strategy::Projection(
            projection.ok_or_else(|| failed("missing checked projection operation"))?,
        ),
        _ => return Err(failed("unrecognized admitted provider")),
    })
}

fn having_requires_typed_filter(
    request: &Request,
    source: &DType,
    fields: &[(String, DType)],
) -> Result<bool> {
    let Some(aggregate) = &request.simple_aggregate else {
        return Ok(false);
    };
    for expression in &aggregate.having {
        let dtype = fields
            .iter()
            .find(|(name, _)| name == &expression.column)
            .map(|(_, dtype)| dtype)
            .ok_or_else(|| failed("HAVING field is absent"))?;
        // Primitive HAVING uses total value ordering. The typed filter instead
        // rejects unknown comparisons, including fields hidden by projection.
        if (dtype.is_nullable()
            && !grouped_measure_is_nonnull(request, source, &expression.column)?)
            || having_has_lossy_numeric_comparison(dtype, &expression.value)
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn having_has_lossy_numeric_comparison(dtype: &DType, literal: &str) -> bool {
    let serde_json::Value::Number(value) = native::aggregate_having_value_json(literal) else {
        return false;
    };
    match dtype {
        DType::Primitive(PType::F16 | PType::F32 | PType::F64, _) => {
            // Every integer through +/-2^53 is exactly representable as f64.
            // Outside that consecutive range retain the typed exact comparator.
            value.as_i64().is_some_and(|value| {
                !(-9_007_199_254_740_992..=9_007_199_254_740_992).contains(&value)
            }) || value
                .as_u64()
                .is_some_and(|value| value > 9_007_199_254_740_992)
        }
        DType::Primitive(ptype, _) if ptype.is_int() => {
            // At +/-2^53 itself, an adjacent integer can round onto the
            // floating threshold. Strictly interior thresholds are safe.
            value.is_f64()
                && value
                    .as_f64()
                    .is_some_and(|value| value.abs() >= 9_007_199_254_740_992.0)
        }
        _ => false,
    }
}

fn ordering_requires_typed_execution(
    request: &Request,
    source: &DType,
    fields: &[(String, DType)],
) -> Result<bool> {
    let ordering = match request.kind {
        Kind::SimpleAggregate => request
            .simple_aggregate
            .as_ref()
            .expect("lowered aggregate")
            .order_by
            .as_slice(),
        Kind::SortRows => request
            .sort_rows
            .as_ref()
            .expect("lowered sort")
            .order_by
            .as_slice(),
        _ => &[],
    };
    for key in ordering {
        let dtype = if request.kind == Kind::SortRows {
            native::completed_result::source_field(source, &key.column)?
        } else {
            fields
                .iter()
                .find(|(name, _)| name == &key.column)
                .map(|(_, dtype)| dtype.clone())
                .ok_or_else(|| failed("ordering field is absent"))?
        };
        if key.nulls.is_none()
            && dtype.is_nullable()
            && !grouped_measure_is_nonnull(request, source, &key.column)?
        {
            return Ok(true); // Retain the relational runtime's explicit NULL ordering check.
        }
    }
    Ok(false)
}

fn grouped_measure_is_nonnull(request: &Request, source: &DType, name: &str) -> Result<bool> {
    let Some(aggregate) = request.simple_aggregate.as_ref() else {
        return Ok(false);
    };
    // Every emitted group has at least one input row. A scalar reduction can
    // instead emit NULL on empty input. Keep the public nullable output schema;
    // this proof only admits consumers that cannot encounter a NULL value.
    if aggregate.group_by.is_empty() && aggregate.group_expressions.is_empty() {
        return Ok(false);
    }
    let Some(measure) = aggregate
        .measures
        .iter()
        .find(|measure| measure.alias == name)
    else {
        return Ok(false);
    };
    if !matches!(
        measure.function.to_ascii_lowercase().as_str(),
        "sum" | "avg" | "min" | "max"
    ) || !matches!(
        measure.value_transform.as_deref(),
        None | Some(
            "length" | "extract_minute" | "date_trunc_minute" | "url_domain" | "regex_domain"
        )
    ) {
        return Ok(false);
    }
    let Some(column) = &measure.column else {
        return Ok(false);
    };
    Ok(!native::completed_result::source_field(source, column.as_str())?.is_nullable())
}

fn provider_fields(request: &Request, source: &DType) -> Result<Vec<(String, DType)>> {
    match request.kind {
        Kind::CountAll | Kind::CountWhere => Ok(vec![(
            "count".into(),
            DType::Primitive(PType::U64, Nullability::NonNullable),
        )]),
        Kind::SimpleAggregate => native::completed_result::aggregate_stream_fields(request, source),
        Kind::SortRows => {
            native::projected_column_names(source, &request.projection, request.kind)?
                .into_iter()
                .map(|name| {
                    native::completed_result::source_field(source, &name).map(|dtype| (name, dtype))
                })
                .collect()
        }
        _ => Err(failed("unrecognized lowered provider")),
    }
}

impl Prepared {
    #[cfg(feature = "native-plan-observation")]
    pub(super) fn observed_kind(&self) -> &'static str {
        match self.strategy {
            Strategy::Files(ref op) if op.request.kind == Kind::CountAll => "file_count",
            Strategy::Files(ref op) if op.request.kind == Kind::SortRows => "file_sort",
            Strategy::Files(ref op) if op.sources.scans_files() => "file_aggregate",
            Strategy::Files(_) => "file_footer_aggregate",
            Strategy::CountWhere(_) => "file_count_where",
            Strategy::Aggregate(_) => "file_aggregate",
            Strategy::Projection(_) => "file_projection",
        }
    }

    pub(super) fn is_metadata_count(&self) -> bool {
        matches!(&self.strategy, Strategy::Files(op) if op.request.kind == Kind::CountAll)
    }

    pub(super) fn shared_projection(
        &self,
    ) -> Option<&std::sync::Arc<native::BoundScanExpressions>> {
        match &self.strategy {
            Strategy::Projection(prepared) if prepared.matches_scan => {
                Some(prepared.operation.expressions())
            }
            _ => None,
        }
    }

    pub(super) fn is_projection(&self) -> bool {
        matches!(self.strategy, Strategy::Projection(_))
    }

    pub(super) fn consume(
        &self,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<Executed> {
        let mut emit = |array| output::emit(array, &self.output, context, batch_rows, consume);
        let observe_workers = |source, operators| {
            metrics
                .source_workers
                .set(metrics.source_workers.get().max(source));
            metrics
                .operator_workers
                .set(metrics.operator_workers.get().max(operators));
        };
        let (report, mut certificate) = match &self.strategy {
            Strategy::Projection(prepared) => {
                let operation = &prepared.operation;
                add(&metrics.scans_started, 1)?;
                let (_, _, pruned) = operation.consume_in_context(context, &mut |array| {
                    add(&metrics.scan_rows, array.len() as u64)?;
                    add(&metrics.scan_batches, 1)?;
                    emit(array)
                })?;
                if pruned {
                    add(&metrics.scans_pruned, 1)?;
                } else if operation.source_row_count() > 0 {
                    add(&metrics.data_scans, 1)?;
                }
                observe_workers(1, 1);
                // The ordinary relational certificate describes the actual native
                // batches and sink. Do not fabricate aggregate/decode measurements
                // or label this native producer as a JSON collection.
                return Ok(Executed {
                    report: None,
                    certificate: None,
                });
            }
            Strategy::Files(operation) => {
                let FileOperation {
                    request,
                    sources,
                    policy,
                } = operation.as_ref();
                let (report, certificate, operators) =
                    sources.consume(request, *policy, context, batch_rows, &mut emit)?;
                let readers = if report.data_read {
                    report
                        .scan_concurrency_per_worker
                        .max(1)
                        .min(context.cpu_lanes()) as u64
                } else {
                    1
                };
                observe_workers(readers, operators);
                (report, certificate)
            }
            Strategy::CountWhere(operation) => {
                let execution = operation.execute_in_context(context)?;
                emit_count(execution.count, context, &mut emit)?;
                // The temporary drivers are granted only for an actual scan.
                // A pruned predicate uses the calling lane alone.
                let src_w = 1 + execution.runtime.provider_background_workers as u64;
                observe_workers(src_w, 1);
                (execution.report, execution.native_io_certificate)
            }
            Strategy::Aggregate(operation) => {
                let execution =
                    operation.consume_native_in_context(context, batch_rows, &mut emit)?;
                let report = &execution.report;
                let (source, operators) = if !report.data_read {
                    (1, 1)
                } else if operation.uses_worker_pool() {
                    let workers = report.physical_policy.selected_max_parallelism.max(1) as u64;
                    (workers, workers)
                } else {
                    let readers = report
                        .physical_policy
                        .selected_scan_concurrency_per_worker
                        .max(report.scan_concurrency_per_worker)
                        .max(1);
                    (readers as u64, 1)
                };
                observe_workers(source, operators);
                (execution.report, execution.native_io_certificate)
            }
        };
        certificate.source_pushdown_report.proof_basis.push_str(
            ";complete_typed_plan_validated_before_provider_selection;shared_native_provider;encoded_output_alias_view;single_operation_resource_owner;source_generation_validated_after_final_consumer",
        );
        Ok(Executed {
            report: Some(report),
            certificate: Some(certificate),
        })
    }
}

fn emit_count(
    count: u64,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let _ownership = crate::native_payload_schema::reserve_names(context.memory(), 1, |_| "count")?;
    consume(
        StructArray::try_new(
            FieldNames::from(vec!["count"]),
            vec![ConstantArray::new(count, 1).into_array()],
            1,
            Validity::NonNullable,
        )
        .map_err(native::vortex_error)?
        .into_array(),
    )
}
