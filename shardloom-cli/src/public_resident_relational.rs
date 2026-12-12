//! Public SQL uses the same retained native relational plan for collect and sinks.

use super::{
    CommandStatus, Diagnostic, DiagnosticCode, ExitCode, OutputFormat, PublicExecutionSession,
    PublicSourcePreparations, PublicWorkflowRoutePlan, PublicWorkflowRouteRequest, ShardLoomError,
    admitted_route, append_native_result_schema_fields, blocked_route, emit, emit_error,
    execution_attachment_fields, is_write_request, native_vortex_materializing_policy,
    native_vortex_row_export_format_for_output_request, output_required_route,
    sql_local_source_runtime::native_relational, vortex_primitive_execution,
};
#[cfg(feature = "vortex-write")]
use super::{
    append_native_vortex_primitive_row_export_fields,
    append_native_vortex_primitive_row_export_target_fields,
    native_vortex_primitive_row_export_targets,
};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_vortex::local_primitives::prepared_relational::{
    ExecutedVortexBatchInput, ExecutedVortexRelational, PreparedVortexRelational,
};

#[path = "public_relational_batches.rs"]
mod batches;
#[path = "public_relational_sources.rs"]
mod sources;
pub(super) use batches::run as run_batches;
pub(super) use sources::{
    has_file_collection, prepare_in_session, prepare_native_in_session, source_kinds,
};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) use sources::{prepare_in_session_with_reuse, prepare_workflow_in_session};

pub(super) struct PreparedPublicRelational {
    pub(super) request: PublicWorkflowRouteRequest,
    pub(super) operation: PreparedVortexRelational,
    /// An explicit primitive can carry advisory SQL in the same request.
    /// Preserve which declaration produced this handle when checking reuse.
    pub(super) primitive_source: Option<shardloom_core::DatasetUri>,
    prepared_sources: usize,
    preparations: PublicSourcePreparations,
}

impl PreparedPublicRelational {
    pub(super) fn primitive(
        request: &PublicWorkflowRouteRequest,
        uri: shardloom_core::DatasetUri,
        operation: PreparedVortexRelational,
        preparations: PublicSourcePreparations,
    ) -> Self {
        Self {
            request: request.clone(),
            operation,
            primitive_source: Some(uri),
            prepared_sources: 1,
            preparations,
        }
    }

    pub(super) fn matches(
        &self,
        request: &PublicWorkflowRouteRequest,
        preparations: &PublicSourcePreparations,
    ) -> bool {
        self.request == *request && self.preparations.same_generations(preparations)
    }
}

pub(super) fn route(request: &PublicWorkflowRouteRequest) -> Option<PublicWorkflowRoutePlan> {
    let statement = request.sql_statement.as_deref()?;
    match native_relational::is_relational(statement) {
        Ok(false) => return None,
        Ok(true) => {}
        Err(error) => return Some(denied(&error.to_string())),
    }
    route_admitted_statement(request)
}

pub(super) fn route_admitted_statement(
    request: &PublicWorkflowRouteRequest,
) -> Option<PublicWorkflowRoutePlan> {
    if super::uses_primitive_source_demand(request)
        && let Some(primitive) = super::normalized_vortex_primitive(request)
        && let Some(blocked) = super::native_vortex_primitive_payload_blocker(request, primitive)
    {
        return Some(blocked);
    }
    if request.sql_statement.is_none() && !super::uses_primitive_source_demand(request) {
        return None;
    }
    let statement = match sources::source_statement(request) {
        Ok(statement) => statement,
        Err(error) => return Some(denied(&error.to_string())),
    };
    let statement = statement.as_ref();
    let normalization_required = match sources::normalization_required(statement, request) {
        Ok(required) => required,
        Err(error) => return Some(denied(&error.to_string())),
    };
    Some(route_for_sources(request, normalization_required))
}

// A bound relation already owns its source identities. Inspect those same leaves
// without reconstructing SQL, resolving schema, or advancing a producer.
pub(super) fn bound_route(
    sources: super::native::BoundSourceKinds,
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    if request.requested_output == "collect" && !request.bounded {
        return super::unbounded_collect_blocked_route();
    }
    if request.materialization_policy != "bounded"
        || !(request.execution_policy == "vortex_middle"
            || request.execution_policy == "native_vortex"
                && sources.vortex
                && !sources.memory
                && !sources.compatibility)
    {
        return denied("connected plans require the native bounded execution policy");
    }
    route_for_sources(request, sources.compatibility)
}

fn route_for_sources(
    request: &PublicWorkflowRouteRequest,
    normalization_required: bool,
) -> PublicWorkflowRoutePlan {
    if normalization_required
        && !cfg!(all(
            feature = "vortex-write",
            feature = "universal-format-io"
        ))
    {
        return denied(
            "relational compatibility normalization requires vortex-write and universal-format-io",
        );
    }
    // A native file already satisfies the direct policy. A compatibility
    // input or a registered relation still needs ordinary source admission.
    if request.execution_policy == "direct"
        && (normalization_required
            || request.input_format.as_deref() != Some("vortex")
            || request
                .source_bindings
                .values()
                .any(|binding| binding.input_format != "vortex"))
    {
        return denied("relational execution requires native Vortex normalization");
    }
    if request.materialization_policy == "zero_decode"
        && super::normalized_vortex_primitive(request) != Some(super::PublicVortexPrimitive::Count)
    {
        return denied(
            "relational keys, computed columns and result delivery require explicit materialization; choose bounded materialization",
        );
    }
    let write = is_write_request(request);
    if write {
        if !cfg!(feature = "vortex-write") {
            return denied("native relational writers require vortex-write");
        }
        if let Err(blocked) = native_vortex_row_export_format_for_output_request(request) {
            return *blocked;
        }
        if request
            .output_ref
            .as_deref()
            .is_none_or(|path| path.trim().is_empty())
        {
            return output_required_route("route", "native relational write");
        }
    } else if request.requested_output != "collect" || request.output_ref.is_some() {
        return denied("native relational execution requires collect or an explicit write request");
    }
    admitted_route(
        if write {
            "native_vortex_relational_write"
        } else {
            "native_vortex_relational_collect"
        },
        "native-vortex-relational",
        "declared_local_sources",
        "source_schemas_bound_before_native_demand;compatibility_conversion_is_an_admitted_source_boundary",
        "native_vortex",
        normalization_required,
        true,
    )
}

fn denied(reason: &str) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.native_relational_not_admitted",
        "native relational SQL is not admitted",
        Diagnostic::unsupported(
            DiagnosticCode::UnsupportedSql,
            "public_workflow_route.sql_statement",
            reason.to_owned(),
            Some("use an admitted local native SQL shape and materialization policy; no fallback execution is available".into()),
        ),
    )
}

pub(super) fn run(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    session: &mut PublicExecutionSession,
    admission: &crate::command_context::CommandAdmission<'_>,
) -> ExitCode {
    run_with_preparations(
        request,
        plan,
        format,
        session,
        Vec::new(),
        PublicSourcePreparations::default(),
        admission,
    )
}

pub(super) fn run_with_preparations(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    session: &mut PublicExecutionSession,
    extra_fields: Vec<(String, String)>,
    preparations: PublicSourcePreparations,
    admission: &crate::command_context::CommandAdmission<'_>,
) -> ExitCode {
    match execute(
        request,
        plan,
        format,
        session,
        extra_fields,
        preparations,
        admission,
    ) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            session.clear_operation_slots();
            sources::evict_statement_sources(request, session);
            emit_error("run", format, "native relational execution failed", &error)
        }
    }
}

fn execute(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    session: &mut PublicExecutionSession,
    extra_fields: Vec<(String, String)>,
    preparations: PublicSourcePreparations,
    admission: &crate::command_context::CommandAdmission<'_>,
) -> Result<(), ShardLoomError> {
    admission.check()?;
    let reused = session.relational.as_ref().is_some_and(|entry| {
        entry.primitive_source.is_none() && entry.matches(request, &preparations)
    }) && !sources::has_file_collection(
        &sources::source_statement(request)?,
        request,
        admission,
        &admission.cancellation(),
    )?;
    let opens_before = admission.native_session()?.snapshot().prepared_source_opens;
    if !reused {
        session.clear_operation_slots();
        let native_session = admission.native_session()?.clone();
        let cancellation = admission.cancellation();
        let cache_enabled = preparations.is_empty() && request.execution_policy != "prepare_once";
        let mut cache_lookup = |uri: &shardloom_core::DatasetUri| {
            if !cache_enabled {
                return Ok(None);
            }
            session
                .get_or_prepare_uri_source(uri, &native_session, &cancellation)
                .map(|opt| opt.map(|(cached, _)| cached))
        };
        let (operation, _, prepared_sources) = sources::prepare_workflow_in_session(
            request,
            preparations.clone(),
            &native_session,
            &cancellation,
            Some(&mut cache_lookup),
        )?;
        session.relational = Some(PreparedPublicRelational {
            primitive_source: None,
            request: request.clone(),
            operation,
            prepared_sources,
            preparations,
        });
    }
    let footer_opened_this_call =
        !reused && admission.native_session()?.snapshot().prepared_source_opens > opens_before;
    let prepared = session.relational.as_ref().ok_or_else(|| {
        ShardLoomError::InvalidOperation("native relational preparation did not complete".into())
    })?;
    let operation = &prepared.operation;
    let mut fields = execution_attachment_fields("run", request, plan);
    fields.extend(extra_fields);
    fields.extend([
        (
            "relational_normalized_source_count".into(),
            prepared.prepared_sources.to_string(),
        ),
        (
            "relational_source_normalization".into(),
            "all_source_leaves_resolved_during_native_binding".into(),
        ),
    ]);
    fields.retain(|(key, _)| key != "public_workflow_preparation_included");
    fields.push((
        "public_workflow_preparation_included".into(),
        (plan.preparation_included && !reused).to_string(),
    ));
    if is_write_request(request) {
        #[cfg(feature = "vortex-write")]
        return execute_write_controlled_with_footer_open(
            request,
            format,
            operation,
            fields,
            reused,
            Some(footer_opened_this_call),
            &admission.cancellation(),
        );
        #[cfg(not(feature = "vortex-write"))]
        return Err(ShardLoomError::InvalidOperation(
            "native relational writers require vortex-write".into(),
        ));
    }
    execute_collect_with_footer_open(
        format,
        operation,
        fields,
        reused,
        Some(footer_opened_this_call),
        &admission.cancellation(),
    )
}

fn execute_collect(
    format: OutputFormat,
    operation: &PreparedVortexRelational,
    fields: Vec<(String, String)>,
    reused: bool,
    cancellation: &CancellationToken,
) -> Result<(), ShardLoomError> {
    execute_collect_with_footer_open(format, operation, fields, reused, None, cancellation)
}

fn execute_collect_with_footer_open(
    format: OutputFormat,
    operation: &PreparedVortexRelational,
    fields: Vec<(String, String)>,
    reused: bool,
    footer_opened_this_call: Option<bool>,
    cancellation: &CancellationToken,
) -> Result<(), ShardLoomError> {
    let collected = operation.collect_jsonl(cancellation)?;
    emit_collected_with_footer_open(format, collected, fields, reused, footer_opened_this_call);
    Ok(())
}

fn emit_collected(
    format: OutputFormat,
    collected: shardloom_vortex::local_primitives::prepared_relational::CollectedVortexRelational,
    fields: Vec<(String, String)>,
    reused: bool,
) {
    emit_collected_with_footer_open(format, collected, fields, reused, None);
}

fn emit_collected_with_footer_open(
    format: OutputFormat,
    collected: shardloom_vortex::local_primitives::prepared_relational::CollectedVortexRelational,
    mut fields: Vec<(String, String)>,
    reused: bool,
    footer_opened_this_call: Option<bool>,
) {
    append_execution_with_footer_open(
        &mut fields,
        &collected.execution,
        reused,
        footer_opened_this_call,
    );
    crate::execution_resources::append_query_timing_fields(&mut fields, Some(collected.timing));
    let (jsonl, _ownership) = collected.result_jsonl.into_parts();
    let (schema, _schema_ownership) = collected.result_schema_json.into_parts();
    append_native_result_schema_fields(&mut fields, schema);
    fields.extend([
        ("result_jsonl".into(), jsonl),
        ("result_payload_complete".into(), "true".into()),
        (
            "result_materialization_boundary".into(),
            "bounded_native_batches_to_jsonl".into(),
        ),
        ("output_io_performed".into(), "false".into()),
    ]);
    emit(
        "run",
        format,
        CommandStatus::Success,
        "native relational collection".into(),
        format!("collected {} rows", collected.execution.output_rows),
        vec![],
        fields,
    );
}

#[cfg(feature = "vortex-write")]
fn execute_write_controlled(
    request: &PublicWorkflowRouteRequest,
    format: OutputFormat,
    operation: &PreparedVortexRelational,
    fields: Vec<(String, String)>,
    reused: bool,
    cancellation: &CancellationToken,
) -> Result<(), ShardLoomError> {
    execute_write_controlled_with_footer_open(
        request,
        format,
        operation,
        fields,
        reused,
        None,
        cancellation,
    )
}

#[cfg(feature = "vortex-write")]
fn execute_write_controlled_with_footer_open(
    request: &PublicWorkflowRouteRequest,
    format: OutputFormat,
    operation: &PreparedVortexRelational,
    fields: Vec<(String, String)>,
    reused: bool,
    footer_opened_this_call: Option<bool>,
    cancellation: &CancellationToken,
) -> Result<(), ShardLoomError> {
    let targets =
        native_vortex_primitive_row_export_targets(request, "run").map_err(|blocked| {
            ShardLoomError::InvalidOperation(format!(
                "{}: {:?}",
                blocked.blocker_reason, blocked.diagnostics
            ))
        })?;
    let written = operation.write_many_shared_controlled(
        &targets
            .iter()
            .map(|target| (target.path.clone(), target.format))
            .collect::<Vec<_>>(),
        request.allow_overwrite,
        cancellation,
    )?;
    let mut fields = fields;
    let primary = append_written_fanout_with_footer_open(
        &mut fields,
        &targets,
        written,
        reused,
        footer_opened_this_call,
    );
    emit(
        "run",
        format,
        CommandStatus::Success,
        "native relational write".into(),
        format!(
            "wrote {} rows to {}",
            primary.rows_written, primary.output_path
        ),
        primary.diagnostics,
        fields,
    );
    Ok(())
}

#[cfg(feature = "vortex-write")]
pub(super) fn append_written(
    fields: &mut Vec<(String, String)>,
    targets: &[super::NativeVortexPrimitiveRowExportTarget],
    mut written: Vec<
        shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelational,
    >,
    reused: bool,
) -> shardloom_vortex::VortexLocalPrimitiveRowExportReport {
    let final_write = written.pop().expect("at least one target");
    let mut reports = written
        .into_iter()
        .map(|written| written.output)
        .chain([final_write.output])
        .collect::<Vec<_>>();
    let primary = &reports[0];
    append_native_vortex_primitive_row_export_fields(fields, primary);
    append_native_vortex_primitive_row_export_target_fields(fields, targets, &reports);
    append_execution(fields, &final_write.execution, reused);
    reports.remove(0)
}

#[cfg(feature = "vortex-write")]
pub(super) fn append_written_fanout(
    fields: &mut Vec<(String, String)>,
    targets: &[super::NativeVortexPrimitiveRowExportTarget],
    written: shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelationalFanout,
    reused: bool,
) -> shardloom_vortex::VortexLocalPrimitiveRowExportReport {
    append_written_fanout_with_footer_open(fields, targets, written, reused, None)
}

#[cfg(feature = "vortex-write")]
fn append_written_fanout_with_footer_open(
    fields: &mut Vec<(String, String)>,
    targets: &[super::NativeVortexPrimitiveRowExportTarget],
    mut written: shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelationalFanout,
    reused: bool,
    footer_opened_this_call: Option<bool>,
) -> shardloom_vortex::VortexLocalPrimitiveRowExportReport {
    append_native_vortex_primitive_row_export_fields(fields, &written.outputs[0]);
    super::append_native_vortex_primitive_row_export_target_fields_with_execution(
        fields,
        targets,
        &written.outputs,
        1,
        if written.replay.is_some() {
            "native_query_once_with_credited_result_replay"
        } else {
            "native_query_once_direct_output"
        },
    );
    append_execution_with_footer_open(fields, &written.execution, reused, footer_opened_this_call);
    append_output_replay_fields(fields, written.replay.as_ref());
    written.outputs.remove(0)
}

#[cfg(feature = "vortex-write")]
pub(super) fn append_output_replay_fields(
    fields: &mut Vec<(String, String)>,
    replay: Option<
        &shardloom_vortex::local_primitives::prepared_relational::VortexRelationalOutputReplay,
    >,
) {
    if let Some(replay) = replay {
        crate::vortex_primitive_execution::append_native_output_decisions(
            fields,
            &replay.capability_decisions,
        );
    }
    fields.extend([
        (
            "native_vortex_result_export_replay_performed".into(),
            replay.is_some().to_string(),
        ),
        (
            "native_vortex_result_export_replay_batches_detached".into(),
            replay.map_or(0, |r| r.batches_detached).to_string(),
        ),
        (
            "native_vortex_result_export_replay_rows_detached".into(),
            replay.map_or(0, |r| r.rows_detached).to_string(),
        ),
        (
            "native_vortex_result_export_replay_buffer_bytes_copied".into(),
            replay.map_or(0, |r| r.buffer_bytes_copied).to_string(),
        ),
        (
            "native_vortex_result_export_replay_spilled".into(),
            replay.is_some_and(|r| r.spilled).to_string(),
        ),
        (
            "native_vortex_result_export_replay_count".into(),
            replay.map_or(0, |r| r.replays).to_string(),
        ),
        (
            "native_vortex_result_export_replay_spill_admitted".into(),
            replay.is_some_and(|r| r.spill.is_some()).to_string(),
        ),
    ]);
    if let Some(replay) = replay
        && let Some(spill) = &replay.spill
    {
        fields.extend([
            (
                "native_vortex_result_export_replay_spill_quota_bytes".into(),
                spill.quota_bytes.to_string(),
            ),
            (
                "native_vortex_result_export_replay_spill_owner_peak_disk_bytes".into(),
                spill.peak_disk_bytes.to_string(),
            ),
            (
                "native_vortex_result_export_replay_spill_owner_runs_written".into(),
                spill.runs_written.to_string(),
            ),
            (
                "native_vortex_result_export_replay_spill_owner_runs_validated".into(),
                spill.runs_validated.to_string(),
            ),
            (
                "native_vortex_result_export_replay_spill_owned_cleanup_completed".into(),
                spill.owned_cleanup_completed.to_string(),
            ),
        ]);
        if let Some(peak) = replay.shared_spill_peak_disk_bytes {
            fields.push((
                "native_vortex_result_export_replay_shared_spill_peak_disk_bytes".into(),
                peak.to_string(),
            ));
        }
    }
}

fn append_spill(fields: &mut Vec<(String, String)>, result: &ExecutedVortexRelational) {
    fields.push((
        "relational_spill_requested".into(),
        result.spill.is_some().to_string(),
    ));
    if let Some(spill) = &result.spill {
        fields.extend([
            (
                "relational_spill_strategy".into(),
                if result.spilled_pivot_stages == 0 {
                    "stable_native_full_row_two_run_merge"
                } else {
                    "native_latest_pivot_state_and_stable_full_row_runs"
                }
                .into(),
            ),
            (
                "relational_spill_workspace".into(),
                spill.workspace.display().to_string(),
            ),
            (
                "relational_spill_quota_bytes".into(),
                spill.quota_bytes.to_string(),
            ),
            (
                "relational_spill_buffer_bytes".into(),
                spill.buffer_bytes.to_string(),
            ),
            (
                "relational_spill_peak_disk_bytes".into(),
                spill.peak_disk_bytes.to_string(),
            ),
            (
                "relational_spill_runs_written".into(),
                spill.runs_written.to_string(),
            ),
            (
                "relational_spill_runs_validated".into(),
                spill.runs_validated.to_string(),
            ),
            (
                "relational_spill_merge_passes".into(),
                spill.merge_passes.to_string(),
            ),
            (
                "relational_spill_max_open_runs".into(),
                spill.max_open_runs.to_string(),
            ),
            (
                "relational_spill_run_block_rows".into(),
                spill.run_block_rows.to_string(),
            ),
            (
                "relational_spill_owned_cleanup_completed".into(),
                spill.owned_cleanup_completed.to_string(),
            ),
        ]);
    }
}

#[allow(clippy::too_many_lines)]
pub(super) fn append_execution(
    fields: &mut Vec<(String, String)>,
    result: &ExecutedVortexRelational,
    reused: bool,
) {
    append_execution_with_footer_open(fields, result, reused, None);
}

#[allow(clippy::too_many_lines)]
pub(super) fn append_execution_with_footer_open(
    fields: &mut Vec<(String, String)>,
    result: &ExecutedVortexRelational,
    reused: bool,
    footer_opened_this_call: Option<bool>,
) {
    if !result.observations.is_empty() {
        fields.push((
            "relational_observation_count".into(),
            result.observations.len().to_string(),
        ));
        fields.push((
            "relational_observation_data_completed".into(),
            "true".into(),
        ));
        for (index, observation) in result.observations.iter().enumerate() {
            fields.extend([
                (
                    format!("relational_observation_{index}_name"),
                    observation.name.clone(),
                ),
                (
                    format!("relational_observation_{index}_schema_json"),
                    observation.result_schema_json.value().clone(),
                ),
                (
                    format!("relational_observation_{index}_result_jsonl"),
                    observation.result_jsonl.value().clone(),
                ),
            ]);
        }
    }
    fields.push((
        "relational_provider_selection_reason".into(),
        result.provider_selection_reason.into(),
    ));
    fields.push(("float_policy".into(), result.float_policy.as_str().into()));
    fields.push((
        "native_result_serialized_json_round_trip".into(),
        "false".into(),
    ));
    fields.push((
        "recursion_limit".into(),
        result.recursion_limit.get().to_string(),
    ));
    fields.extend(
        result
            .composition
            .counters()
            .map(|(key, value)| (key.into(), value.to_string())),
    );
    if let Some(report) = &result.primitive_execution {
        let mut primitive_fields = Vec::new();
        vortex_primitive_execution::append_vortex_local_primitive_execution_report_fields(
            &mut primitive_fields,
            Some(report),
        );
        // A writer has already emitted its resource and state policy. The
        // completed shared primitive supplies the execution observations for
        // those same keys, just as the relational fields below replace effects.
        for (key, value) in primitive_fields {
            fields.retain(|(existing, _)| existing != &key);
            fields.push((key, value));
        }
    }
    crate::execution_resources::append_declaration_fields(fields, result.resources);
    crate::execution_resources::append_resident_snapshot_fields(fields, &result.runtime);
    crate::execution_resources::append_spill_observation_fields(
        fields,
        result.native_io_certificate.side_effects.spill_io_performed,
        None,
    );
    append_spill(fields, result);
    fields.extend([
        (
            "relational_spilled_pivot_stages".into(),
            result.spilled_pivot_stages.to_string(),
        ),
        (
            "relational_spilled_pivot_input_rows".into(),
            result.spilled_pivot_input_rows.to_string(),
        ),
        (
            "relational_spilled_pivot_index_rows".into(),
            result.spilled_pivot_index_rows.to_string(),
        ),
        (
            "relational_spilled_pivot_domains".into(),
            result.spilled_pivot_domains.to_string(),
        ),
        (
            "relational_spilled_pivot_cells".into(),
            result.spilled_pivot_cells.to_string(),
        ),
        (
            "relational_spilled_pivot_lookup_blocks".into(),
            result.spilled_pivot_lookup_blocks.to_string(),
        ),
        (
            "relational_spilled_pivot_reader_opens".into(),
            result.spilled_pivot_reader_opens.to_string(),
        ),
    ]);
    vortex_primitive_execution::append_vortex_local_primitive_native_io_certificate_fields(
        fields,
        Some(&result.native_io_certificate),
    );
    let effects = &result.native_io_certificate.side_effects;
    let write_io = effects.write_io
        || fields
            .iter()
            .any(|(key, value)| key == "write_io_performed" && value == "true");
    let execution_fields = [
        ("runtime_execution".into(), "true".into()),
        (
            "execution".into(),
            if fields
                .iter()
                .any(|(key, value)| key == "mode" && value == "native_vortex_primitive_row_export")
            {
                "native_vortex_primitive_row_export_performed"
            } else {
                "native_vortex_relational_performed"
            }
            .into(),
        ),
        (
            "source_io_performed".into(),
            (result.prepared_file_sources > 0).to_string(),
        ),
        ("fallback_attempted".into(), "false".into()),
        ("external_engine_invoked".into(), "false".into()),
        (
            "spill_io_performed".into(),
            effects.spill_io_performed.to_string(),
        ),
        ("write_io_performed".into(), write_io.to_string()),
        ("data_read".into(), effects.data_read.to_string()),
        ("data_decoded".into(), effects.data_decoded.to_string()),
        (
            "data_materialized".into(),
            effects.data_materialized.to_string(),
        ),
        ("output_row_count".into(), result.output_rows.to_string()),
        ("output_columns".into(), result.output_columns.join(",")),
        (
            "relational_output_batches".into(),
            result.output_batches.to_string(),
        ),
        (
            "relational_max_output_batch_rows".into(),
            result.max_output_batch_rows.to_string(),
        ),
        (
            "relational_output_buffer_bytes".into(),
            result.output_buffer_bytes.to_string(),
        ),
        (
            "relational_scan_rows_delivered".into(),
            result.scan_rows_delivered.to_string(),
        ),
        (
            "relational_ordered_aggregate_stages".into(),
            result.ordered_aggregate_stages.to_string(),
        ),
        (
            "relational_ordered_aggregate_input_rows".into(),
            result.ordered_aggregate_input_rows.to_string(),
        ),
        (
            "relational_ordered_aggregate_distinct_rows".into(),
            result.ordered_aggregate_distinct_rows.to_string(),
        ),
        (
            "relational_ordered_aggregate_quantile_rows".into(),
            result.ordered_aggregate_quantile_rows.to_string(),
        ),
        (
            "relational_ordered_join_stages".into(),
            result.ordered_join_stages.to_string(),
        ),
        (
            "relational_ordered_set_stages".into(),
            result.ordered_set_stages.to_string(),
        ),
        (
            "relational_ordered_set_input_rows".into(),
            result.ordered_set_input_rows.to_string(),
        ),
        (
            "relational_ordered_set_groups".into(),
            result.ordered_set_groups.to_string(),
        ),
        (
            "relational_ordered_set_output_rows".into(),
            result.ordered_set_output_rows.to_string(),
        ),
        (
            "relational_spillable_unary_membership_stages".into(),
            result.spillable_unary_membership_stages.to_string(),
        ),
        (
            "relational_spillable_unary_input_rows".into(),
            result.spillable_unary_input_rows.to_string(),
        ),
        (
            "relational_spillable_unary_observed_rows".into(),
            result.spillable_unary_observed_rows.to_string(),
        ),
        (
            "relational_spillable_unary_groups".into(),
            result.spillable_unary_groups.to_string(),
        ),
        (
            "relational_spillable_unary_identity_rows".into(),
            result.spillable_unary_identity_rows.to_string(),
        ),
        (
            "relational_spillable_unary_output_rows".into(),
            result.spillable_unary_output_rows.to_string(),
        ),
        (
            "relational_spillable_unary_lookup_blocks".into(),
            result.spillable_unary_lookup_blocks.to_string(),
        ),
        (
            "relational_spillable_unary_reader_opens".into(),
            result.spillable_unary_reader_opens.to_string(),
        ),
        (
            "relational_spillable_sampling_stages".into(),
            result.spillable_sampling_stages.to_string(),
        ),
        (
            "relational_spillable_sampling_input_rows".into(),
            result.spillable_sampling_input_rows.to_string(),
        ),
        (
            "relational_spillable_sampling_population_rows".into(),
            result.spillable_sampling_population_rows.to_string(),
        ),
        (
            "relational_spillable_sampling_output_rows".into(),
            result.spillable_sampling_output_rows.to_string(),
        ),
        (
            "relational_spillable_sampling_replacement_draws".into(),
            result.spillable_sampling_replacement_draws.to_string(),
        ),
        (
            "relational_spillable_sampling_lookup_blocks".into(),
            result.spillable_sampling_lookup_blocks.to_string(),
        ),
        (
            "relational_spillable_subquery_stages".into(),
            result.spillable_subquery_stages.to_string(),
        ),
        (
            "relational_spilled_subquery_stages".into(),
            result.spilled_subquery_stages.to_string(),
        ),
        (
            "relational_spillable_subquery_input_rows".into(),
            result.spillable_subquery_input_rows.to_string(),
        ),
        (
            "relational_spillable_subquery_indexed_rows".into(),
            result.spillable_subquery_indexed_rows.to_string(),
        ),
        (
            "relational_spillable_subquery_probe_rows".into(),
            result.spillable_subquery_probe_rows.to_string(),
        ),
        (
            "relational_spillable_subquery_candidate_rows".into(),
            result.spillable_subquery_candidate_rows.to_string(),
        ),
        (
            "relational_spillable_subquery_lookup_blocks".into(),
            result.spillable_subquery_lookup_blocks.to_string(),
        ),
        (
            "relational_ordered_join_build_rows".into(),
            result.ordered_join_build_rows.to_string(),
        ),
        (
            "relational_ordered_join_probe_rows".into(),
            result.ordered_join_probe_rows.to_string(),
        ),
        (
            "relational_ordered_join_candidate_rows".into(),
            result.ordered_join_candidate_rows.to_string(),
        ),
        (
            "relational_ordered_join_match_records".into(),
            result.ordered_join_match_records.to_string(),
        ),
        (
            "relational_ordered_join_lookup_blocks".into(),
            result.ordered_join_lookup_blocks.to_string(),
        ),
        (
            "relational_ordered_window_stages".into(),
            result.ordered_window_stages.to_string(),
        ),
        (
            "relational_ordered_window_input_rows".into(),
            result.ordered_window_input_rows.to_string(),
        ),
        (
            "relational_ordered_window_groups".into(),
            result.ordered_window_groups.to_string(),
        ),
        (
            "relational_ordered_window_partitions".into(),
            result.ordered_window_partitions.to_string(),
        ),
        (
            "relational_ordered_window_peer_records".into(),
            result.ordered_window_peer_records.to_string(),
        ),
        (
            "relational_ordered_window_bounds_rows".into(),
            result.ordered_window_bounds_rows.to_string(),
        ),
        (
            "relational_ordered_window_distinct_intervals".into(),
            result.ordered_window_distinct_intervals.to_string(),
        ),
        (
            "relational_ordered_window_distinct_events".into(),
            result.ordered_window_distinct_events.to_string(),
        ),
        (
            "relational_ordered_window_extrema_summary_rows".into(),
            result.ordered_window_extrema_summary_rows.to_string(),
        ),
        (
            "relational_ordered_window_lookup_blocks".into(),
            result.ordered_window_lookup_blocks.to_string(),
        ),
        (
            "resident_source_opens".into(),
            result.runtime.prepared_source_opens.to_string(),
        ),
        (
            "resident_counter_scope".into(),
            "shared_session_lifetime".into(),
        ),
        (
            "relational_prepared_file_source_count".into(),
            result.prepared_file_sources.to_string(),
        ),
        (
            "public_workflow_native_vortex_plan_source_count".into(),
            result.prepared_sources.to_string(),
        ),
        (
            "resident_completed_executions".into(),
            result.runtime.completed_executions.to_string(),
        ),
        (
            "resident_provider_background_workers".into(),
            result.runtime.provider_background_workers.to_string(),
        ),
        (
            "resident_peak_reserved_buffer_bytes".into(),
            result.runtime.memory.peak_reserved_bytes.to_string(),
        ),
        (
            "resident_memory_limit_bytes".into(),
            result.runtime.memory.limit_bytes.to_string(),
        ),
        (
            "resident_footer_open_performed_this_call".into(),
            footer_opened_this_call
                .unwrap_or(!reused && result.prepared_file_sources > 0)
                .to_string(),
        ),
        ("resident_relational_handle_retained".into(), "true".into()),
        (
            "resident_source_generation_validation".into(),
            "all_sources_before_and_after_native_execution_and_final_consumer".into(),
        ),
        (
            "resident_decoded_byte_accounting".into(),
            "not_instrumented".into(),
        ),
        ("resident_provider_crate".into(), "vortex".into()),
        (
            "resident_provider_version".into(),
            shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION.into(),
        ),
        (
            "native_relational_source_workers".into(),
            result.source_workers.to_string(),
        ),
        (
            "native_relational_operator_workers".into(),
            result.operator_workers.to_string(),
        ),
    ];
    // Shared sink helpers also report effects; retain one unambiguous value per key.
    for (key, value) in execution_fields
        .into_iter()
        .chain(schema_binding_fields(result, reused))
    {
        fields.retain(|(existing, _)| existing != &key);
        fields.push((key, value));
    }
    append_batch_input(fields, result);
    append_structured_batch_fields(fields, result);
}

fn append_structured_batch_fields(
    fields: &mut Vec<(String, String)>,
    result: &ExecutedVortexRelational,
) {
    if let Some(input) = &result.input {
        const SNAPSHOTS: &str = "native_source_table_snapshots";
        const REASONS: &str = "native_input_columnar_copy_reasons";
        const SCOPE: &str = "native_input_columnar_copy_reason_scope";
        fields.retain(|(key, _)| !matches!(key.as_str(), SNAPSHOTS | REASONS | SCOPE));
        fields.push((
            SNAPSHOTS.into(),
            serde_json::to_string(&input.table_snapshots)
                .expect("table snapshot evidence is serializable"),
        ));
        if input.intake_columnar_buffer_regions_transferred > 0
            || !input.intake_columnar_copy_reasons.is_empty()
        {
            fields.push((
                REASONS.into(),
                input.intake_columnar_copy_reasons.evidence_json(),
            ));
            fields.push((
                SCOPE.into(),
                shardloom_vortex::vortex_ingest::ArrowCopyReasons::SCOPE.into(),
            ));
        }
    }
}

fn append_batch_input(fields: &mut Vec<(String, String)>, result: &ExecutedVortexRelational) {
    let Some(input) = &result.input else {
        return;
    };
    append_columnar_input_fields(fields, input);
    // These values come from the completed native operation, after explicit end
    // and owner release, rather than a transport snapshot taken during binding.
    let completed = [
        ("native_source_demand_sources", input.columnar_sources.to_string()),
        ("native_source_demand_formats", input.columnar_source_formats.join(",")),
        ("native_source_demand_parquet_sources", input.columnar_parquet_sources.to_string()),
        ("native_source_demand_schema_discovery_read_bytes", input.columnar_schema_discovery_read_bytes.to_string()),
        ("native_source_demand_files", input.columnar_files.to_string()),
        ("native_source_demand_projected_columns", input.columnar_projected_columns.to_string()),
        ("native_source_demand_available_columns", input.columnar_available_columns.to_string()),
        ("native_source_demand_physical_leaf_columns", input.columnar_physical_leaf_columns.to_string()),
        ("native_source_demand_row_groups_total", input.columnar_row_groups_total.to_string()),
        ("native_source_demand_row_groups_read", input.columnar_row_groups_read.to_string()),
        ("native_source_demand_rows_decoded", input.columnar_rows_decoded.to_string()),
        ("native_source_demand_prefix_sources", input.columnar_prefix_sources.to_string()),
        ("native_source_demand_requested_prefix_rows", input.columnar_requested_prefix_rows.to_string()),
        ("native_source_demand_metadata_read_bytes", input.columnar_metadata_read_bytes.to_string()),
        ("native_source_demand_fingerprint_read_bytes", input.columnar_fingerprint_read_bytes.to_string()),
        ("native_source_demand_content_fingerprints", input.columnar_content_fingerprints.join(";")),
        ("native_source_demand_data_read_bytes", input.columnar_data_read_bytes.to_string()),
        ("native_source_demand_data_read_requests", input.columnar_data_read_requests.to_string()),
        ("native_source_metadata_count_sources", input.metadata_count_sources.to_string()),
        ("native_source_metadata_count_rows", input.metadata_count_rows.to_string()),
        ("native_source_metadata_count_validation_scope", "when_active:exact_nonnegative_file_and_row_group_counts;checked_u64_accumulation;complete_held_inventory;generation_before_completion_and_after_final_consumer;metadata_only;no_data_page_or_value_validation".into()),
        ("native_source_ranked_sources", input.ranked_sources.to_string()),
        ("native_source_ranked_rank_columns", input.ranked_rank_columns.to_string()),
        ("native_source_ranked_rank_rows", input.ranked_rank_rows.to_string()),
        ("native_source_ranked_payload_rows", input.ranked_payload_rows.to_string()),
        ("native_source_ranked_rank_group_visits", input.ranked_rank_groups.to_string()),
        ("native_source_ranked_payload_group_visits", input.ranked_payload_groups.to_string()),
        ("native_source_ranked_rank_read_bytes", input.ranked_rank_read_bytes.to_string()),
        ("native_source_ranked_payload_read_bytes", input.ranked_payload_read_bytes.to_string()),
        ("native_source_ranked_selected_rows", input.ranked_selected_rows.to_string()),
        ("native_source_ranked_validation_scope", "when_active:complete_rank_dependencies_then_complete_decoded_payload_in_winning_groups;other_payload_groups_unread;rank_failure_precedes_payload_failure;zero_prefix_completes_rank_only;held_generation_through_final_consumer".into()),
        ("native_source_ranked_read_scope", "same_source_generation;distinct_source_and_metadata_once;existing_row_groups_read_distinct;phase_group_counts_are_visits;actual_read_bytes_requests_and_decoded_rows_include_both_phases;whole_winning_group_chunks_before_native_selected_row_gather".into()),
        ("native_source_ranked_admission", "optional_owned_source_positions_and_selected_reads;single_use_direct_column_scan;exact_native_predicates;bounded_prefix;strict_worst_case_compressed_byte_saving;no_replay_or_spill;other_sources_and_shapes_keep_existing_native_route".into()),
        ("native_input_batches", input.payload_batches.to_string()),
        ("native_input_batch_sources", input.sources.to_string()),
        ("native_input_batch_rows", input.rows.to_string()),
        ("native_input_logical_bytes", input.input_logical_bytes.to_string()),
        ("native_input_payload_bytes_copied", input.intake_payload_bytes_copied.to_string()),
        ("native_input_columnar_buffer_bytes_copied", input.intake_columnar_buffer_bytes_copied.to_string()),
        ("native_input_columnar_buffer_bytes_transferred", input.intake_columnar_buffer_bytes_transferred.to_string()),
        ("native_input_columnar_buffer_regions_transferred", input.intake_columnar_buffer_regions_transferred.to_string()),
        ("native_input_columnar_allocation_bytes_transferred", input.intake_columnar_allocation_bytes_transferred.to_string()),
        ("native_input_columnar_ownership_scope", "actual_intake_decisions;copied_and_transferred_visible_buffer_bytes;transferred_complete_allocation_capacity_reserved_until_last_owner;private_reader_provenance_and_per_buffer_uniqueness_alignment_offset_capacity_proof;reused_native_coverage_is_not_fresh_intake;public_producers_copy;decoder_internals_and_later_operator_copies_excluded;not_rss_or_whole_query_zero_copy".into()),
        ("native_input_max_batch_rows", input.max_batch_rows.to_string()),
        ("native_input_max_retained_batches", input.max_retained_input_batches.to_string()),
        ("native_input_max_retained_logical_bytes", input.max_retained_input_logical_bytes.to_string()),
        ("native_input_end_observed", input.end_of_input_observed.to_string()),
        ("native_input_output_ownership_detached", input.output_ownership_detached.to_string()),
        ("native_input_ordering_batches_detached", input.ordering_batches_detached.to_string()),
        ("native_input_ordering_rows_detached", input.ordering_rows_detached.to_string()),
        ("native_input_ordering_payload_buffer_bytes_copied", input.ordering_payload_buffer_bytes_copied.to_string()),
        ("native_input_ordering_prefix_batches", input.ordering_prefix_batches.to_string()),
        ("native_input_ordering_prefix_rows_validated", input.ordering_prefix_rows_validated.to_string()),
        ("native_input_ordering_prefix_peak_retained_buffer_bytes", input.ordering_prefix_peak_retained_buffer_bytes.to_string()),
        ("native_input_join_build_batches_detached", input.join_build_batches_detached.to_string()),
        ("native_input_join_build_rows_detached", input.join_build_rows_detached.to_string()),
        ("native_input_window_batches_detached", input.window_batches_detached.to_string()),
        ("native_input_window_rows_detached", input.window_rows_detached.to_string()),
        ("native_input_subquery_outer_batches_detached", input.subquery_outer_batches_detached.to_string()),
        ("native_input_subquery_outer_rows_detached", input.subquery_outer_rows_detached.to_string()),
        ("native_input_subquery_build_batches_detached", input.subquery_build_batches_detached.to_string()),
        ("native_input_subquery_build_rows_detached", input.subquery_build_rows_detached.to_string()),
        ("native_input_subquery_validation_sources", input.subquery_validation_sources.to_string()),
        ("native_input_subquery_validation_batches", input.subquery_validation_batches.to_string()),
        ("native_input_subquery_validation_rows", input.subquery_validation_rows.to_string()),
        ("native_input_replay_sources", input.replay_sources.to_string()),
        ("native_input_replay_passes", input.replay_passes.to_string()),
        ("native_input_replay_rows", input.replay_rows.to_string()),
        ("native_input_replay_batches_detached", input.replay_batches_detached.to_string()),
        ("native_input_replay_rows_detached", input.replay_rows_detached.to_string()),
        ("native_input_replay_buffer_bytes_copied", input.replay_buffer_bytes_copied.to_string()),
        ("native_input_replay_spilled_sources", input.replay_spilled_sources.to_string()),
        ("native_input_replay_prefilled_sources", input.replay_prefilled_sources.to_string()),
        ("native_input_replay_pass_accounting", "completed_replay_scans;includes_first_query_read_after_prefill;excludes_direct_consumption_while_recording".into()),
        ("native_batch_input_storage", if input.metadata_count_sources == input.sources as u64 {
            "held_source_metadata;no_payload_reader_or_input_batch;independent_native_scalar_output"
        } else if input.replay_sources > 0 {
            "single_current_producer_delivery;released_before_next_demand;bounded_optional_native_source_coverage_may_retain_credited_backing;declared_replay_retained_as_credited_native_arrays_or_policy_admitted_query_runs;replay_and_operator_state_reported_separately"
        } else {
            "single_current_native_delivery;released_before_next_demand;bounded_optional_native_source_coverage_may_retain_credited_backing;operator_state_spill_reported_separately"
        }.into()),
        ("native_input_replay_byte_accounting", "initial_compact_native_array_buffers;excludes_later_operator_and_spill_copy_traffic;not_allocated_capacity_or_rss".into()),
        ("native_input_byte_accounting", "logical_values_offsets_validity_and_names;not_allocated_capacity_or_rss".into()),
        ("resident_source_generation_validation", "declared_schema_checked_each_batch;explicit_source_end;input_delivery_owners_released;bounded_optional_source_coverage_reported_separately;bound_file_generations_checked_before_and_after_final_consumer;final_consumer_completed".into()),
    ];
    for (key, value) in completed {
        fields.retain(|(existing, _)| existing != key);
        fields.push((key.into(), value));
    }
    if input.columnar_parquet_sources > 0 {
        append_parquet_input_fields(fields, input);
    }
}

fn append_parquet_input_fields(
    fields: &mut Vec<(String, String)>,
    input: &ExecutedVortexBatchInput,
) {
    for (key, value) in [
        (
            "native_input_parquet_parallel_workers",
            input.parallel_range_workers.to_string(),
        ),
        (
            "native_input_parquet_parallel_range_tasks",
            input.parallel_range_tasks.to_string(),
        ),
        (
            "native_input_parquet_parallel_declined_sources",
            input.parallel_range_declined_sources.to_string(),
        ),
        (
            "native_input_parquet_persistent_aggregate_states",
            input.persistent_aggregate_states.to_string(),
        ),
        (
            "native_input_parquet_aggregate_batches_consumed",
            input.aggregate_batches_consumed.to_string(),
        ),
        (
            "native_input_parquet_aggregate_partial_groups_emitted",
            input.aggregate_partial_groups_emitted.to_string(),
        ),
        (
            "native_input_parquet_aggregate_partial_groups_merged",
            input.aggregate_partial_groups_merged.to_string(),
        ),
        (
            "native_input_parquet_aggregate_final_groups",
            input.aggregate_final_groups.to_string(),
        ),
        (
            "native_input_parquet_key_filter_rows_decoded",
            input.columnar_key_filter_rows_decoded.to_string(),
        ),
        (
            "native_input_parquet_key_filter_rows_selected",
            input.columnar_key_filter_rows_selected.to_string(),
        ),
        (
            "native_input_parquet_payload_rows_decoded",
            input.columnar_payload_rows_decoded.to_string(),
        ),
        (
            "native_input_parquet_row_groups_pruned",
            input.columnar_row_groups_pruned.to_string(),
        ),
        (
            "native_input_parquet_payload_skipped_row_groups",
            input
                .columnar_payload_columns_skipped_row_groups
                .to_string(),
        ),
        (
            "native_input_parquet_selected_chunk_bytes_read",
            input.columnar_selected_chunk_bytes_read.to_string(),
        ),
    ] {
        fields.retain(|(existing, _)| existing != key);
        fields.push((key.into(), value));
    }
}

fn append_columnar_input_fields(
    fields: &mut Vec<(String, String)>,
    input: &ExecutedVortexBatchInput,
) {
    for (key, value) in [
        ("native_source_coverage_field_rows", input.columnar_native_coverage_field_rows.to_string()),
        ("native_source_coverage_regions", input.columnar_native_coverage_regions.to_string()),
        ("native_source_coverage_retained_bytes", input.columnar_native_coverage_retained_bytes.to_string()),
        ("native_source_coverage_scope", "optional_session_local_completed_native_columns;exact_held_file_generation_and_original_row_group_coordinates;prior_successful_operation_only;maximum_observed_map_and_backing_capacity_including_pending_regions;not_final_residency_or_rss;no_durable_fragment;first_realization_reads_and_decodes_reported_separately".into()),
    ] {
        fields.retain(|(existing, _)| existing != key);
        fields.push((key.into(), value));
    }
    if input.columnar_sources > 0 {
        append_columnar_input_scope(
            fields,
            input.metadata_count_sources == input.columnar_sources,
            input.columnar_parquet_sources == input.columnar_sources,
        );
    }
}

fn append_columnar_input_scope(
    fields: &mut Vec<(String, String)>,
    metadata_only: bool,
    parquet_only: bool,
) {
    for (key, value) in [
        (
            "native_source_demand_validation_scope",
            if metadata_only {
                "exact_file_and_row_group_cardinality;complete_held_inventory;held_generation_before_completion_and_after_final_consumer;metadata_only;no_data_page_or_value_validation;not_full_ingest_certification"
            } else {
                "metadata;demanded_columns_and_regions;metadata_count_sources_validate_cardinality_only;held_generation_before_reads_and_after_final_consumer;not_full_ingest_certification"
            },
        ),
        (
            "native_source_demand_decoder_memory_scope",
            if parquet_only {
                "selected_chunk_uncompressed_workspace_admitted_before_decode;read_buffers_and_native_copied_or_transferred_buffers_credited;upstream_decoder_allocations_not_allocator_limited;not_rss_bound"
            } else {
                "format_metadata_and_batch_shape_workspace;retained_arrow_and_native_copies_credited;incremental_text_records_and_batches_credited;upstream_binary_decoder_allocations_not_allocator_limited;not_rss_bound"
            },
        ),
        ("native_source_demand_prepared_input_bytes_written", "0"),
        (
            "native_source_demand_byte_scope",
            if parquet_only {
                "owned_demand_reader_sources_only;excludes_other_inputs_and_output_writes;actual_execution_positional_read_bytes;metadata_bytes_are_initial_admission_measurements_repeated_with_cached_descriptors;not_unique_bytes_or_decoded_bytes;source_counts_summed"
            } else {
                "owned_demand_reader_sources_only;actual_execution_read_bytes_including_provider_metadata_rereads_and_readahead;initial_metadata_and_complete_text_schema_discovery_reported_separately;projection_does_not_imply_byte_pruning;row_group_counts_only_for_parquet;not_unique_or_decoded_bytes"
            },
        ),
    ] {
        fields.retain(|(existing, _)| existing != key);
        fields.push((key.into(), value.into()));
    }
}

fn schema_binding_fields(result: &ExecutedVortexRelational, reused: bool) -> [(String, String); 6] {
    [
        // Historical field: preparation here is the retained query declaration,
        // never a claim that a persisted source was created or reused.
        (
            "resident_native_preparation_reused".into(),
            reused.to_string(),
        ),
        (
            "resident_native_preparation_scope".into(),
            "native_query_declaration;persisted_source_preparation_is_independent".into(),
        ),
        (
            "resident_relational_declaration_reused".into(),
            reused.to_string(),
        ),
        (
            "resident_relational_lowering_reused".into(),
            (reused && !result.schema_binding_deferred).to_string(),
        ),
        (
            "relational_schema_binding".into(),
            if result.schema_binding_deferred {
                "during_execution"
            } else {
                "during_preparation"
            }
            .into(),
        ),
        (
            "relational_dynamic_schema_stages".into(),
            result.dynamic_schema_stages.to_string(),
        ),
    ]
}
