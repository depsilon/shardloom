//! Present a completed native operation through the explicit primitive API.
//! Binding and source generation checks belong to the shared command.

use super::{
    CommandStatus, ExitCode, NativeVortexInputBinding, OutputFormat, PublicVortexPrimitive as Kind,
    PublicWorkflowRouteRequest, ShardLoomError, append_native_result_schema_fields,
    append_native_vortex_materializing_primitive_fields, emit, emit_owned_collect,
    native_vortex_materializing_policy, resident_count, resident_count_where, resident_relational,
};
use shardloom_vortex::local_primitives::prepared_relational::{self, CollectedVortexRelational};

/// The renderer only needs the original argument and two bound facts. Keep
/// those beside the operation instead of reparsing JSON on every cache hit.
pub(super) struct Presentation {
    argument: String,
    limit: Option<u64>,
    aggregate_spill: bool,
    _metadata: shardloom_exec::live_memory::MemoryLease,
}

impl Presentation {
    pub(super) fn new(
        argument: String,
        request: &shardloom_vortex::VortexQueryPrimitiveRequest,
        owner: &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<Self, ShardLoomError> {
        let metadata = owner.reserve_input_scratch(argument.capacity() as u64)?;
        Ok(Self {
            argument,
            limit: request.source_order_limit.map(|n| n as u64),
            aggregate_spill: request
                .simple_aggregate
                .as_ref()
                .is_some_and(|a| a.spill.is_some()),
            _metadata: metadata,
        })
    }
}

pub(super) struct Delivery<'a> {
    pub(super) request: &'a PublicWorkflowRouteRequest,
    pub(super) binding: &'a NativeVortexInputBinding,
    pub(super) kind: Kind,
    pub(super) format: OutputFormat,
    pub(super) fields: super::DeliveryFields,
}

impl Delivery<'_> {
    pub(super) fn execute(
        mut self,
        operation: &prepared_relational::PreparedVortexRelational,
        presentation: &Presentation,
        handle: resident_relational::HandleUse,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<ExitCode, ShardLoomError> {
        let opened = handle.footer_opened_this_call.unwrap_or(false);
        let collected = match self.kind {
            Kind::Count if self.binding.mode != "single_file" => {
                let (count, rows) = operation.collect_count_rows(cancellation)?;
                self.fields.values.extend([
                    ("count".into(), count.to_string()),
                    ("result_known".into(), "true".into()),
                ]);
                rows
            }
            Kind::Count | Kind::CountWhere => {
                let (count, rows) = operation.collect_count_rows(cancellation)?;
                if self.kind == Kind::Count {
                    return resident_count::render(
                        self.format,
                        self.fields.completed(&rows.execution),
                        self.binding,
                        count,
                        rows,
                        opened,
                    );
                }
                if rows.execution.primitive_execution.is_some() {
                    return resident_count_where::render(
                        self.format,
                        self.fields.completed(&rows.execution),
                        self.request,
                        count,
                        rows,
                        opened,
                    );
                }
                // A typed filter can require the shared operator pipeline.
                // Retain its actual work even when no file kernel is equivalent.
                self.fields.values.extend([
                    ("count".into(), count.to_string()),
                    ("result_known".into(), "true".into()),
                    (
                        "predicate".into(),
                        self.request.vortex_predicate.clone().unwrap_or_default(),
                    ),
                ]);
                rows
            }
            Kind::Project | Kind::Filter | Kind::FilterProject => {
                let rows = operation.collect_bounded_rows(cancellation)?;
                return Ok(emit_owned_collect(
                    self.format,
                    self.fields
                        .scanned(&rows.native_io_certificate.file_scans, false),
                    self.kind,
                    rows,
                ));
            }
            _ => operation.collect_jsonl(cancellation)?,
        };
        let policy = native_vortex_materializing_policy(self.request)?;
        Ok(self.render(collected, presentation, handle, policy))
    }

    fn render(
        self,
        collected: CollectedVortexRelational,
        presentation: &Presentation,
        handle: resident_relational::HandleUse,
        policy: shardloom_vortex::VortexLocalPrimitiveExecutionPolicy,
    ) -> ExitCode {
        let mut fields = self.fields.completed(&collected.execution);
        let result = &collected.execution;
        append_evidence(&mut fields, result, presentation, handle, policy);
        // COUNT(*) can supply the native kernel for an aliased aggregate.
        // Keep the public declaration and output shape independent of the
        // underlying provider's input cardinality and physical column names.
        fields.retain(|(key, _)| {
            !matches!(
                key.as_str(),
                "execution" | "primitive" | "output_row_count" | "output_columns"
            )
        });
        fields.extend([
            ("primitive".into(), self.kind.as_str().into()),
            (
                "execution".into(),
                format!("local_vortex_{}_primitive_performed", self.kind.as_str()),
            ),
            ("output_row_count".into(), result.output_rows.to_string()),
            ("output_columns".into(), result.output_columns.join(",")),
        ]);
        match self.kind {
            Kind::Aggregate => fields.extend([
                (
                    "resident_aggregate_handle_retained".into(),
                    handle.retained.to_string(),
                ),
                (
                    "resident_aggregate_lowering_reused".into(),
                    (handle.reused
                        && (result.primitive_execution.is_none() || !presentation.aggregate_spill))
                        .to_string(),
                ),
            ]),
            Kind::SortRows | Kind::Count | Kind::CountWhere => {}
            _ => fields.extend([
                (
                    "resident_unary_handle_retained".into(),
                    handle.retained.to_string(),
                ),
                // The primitive declaration, including pivot, is lowered once.
                // The relational fields separately disclose any schema discovery.
                (
                    "resident_unary_lowering_reused".into(),
                    handle.reused.to_string(),
                ),
            ]),
        }
        crate::execution_resources::append_query_timing_fields(&mut fields, Some(collected.timing));
        let (jsonl, _json_ownership) = collected.result_jsonl.into_parts();
        let (schema, _schema_ownership) = collected.result_schema_json.into_parts();
        append_native_result_schema_fields(&mut fields, schema);
        fields.extend([
            ("result_jsonl".into(), jsonl),
            ("result_payload_complete".into(), "true".into()),
            (
                "result_materialization_boundary".into(),
                "bounded_native_batches_to_jsonl".into(),
            ),
        ]);
        emit(
            "run",
            self.format,
            CommandStatus::Success,
            format!("native Vortex {} collection", self.kind.as_str()),
            format!("collected {} rows", result.output_rows),
            Vec::new(),
            fields,
        );
        ExitCode::SUCCESS
    }
}

fn append_evidence(
    fields: &mut Vec<(String, String)>,
    result: &prepared_relational::ExecutedVortexRelational,
    presentation: &Presentation,
    handle: resident_relational::HandleUse,
    policy: shardloom_vortex::VortexLocalPrimitiveExecutionPolicy,
) {
    if let Some(report) = &result.primitive_execution {
        append_native_vortex_materializing_primitive_fields(
            fields,
            report,
            &presentation.argument,
            Some(&result.native_io_certificate),
            None,
        );
        crate::execution_resources::append_resident_snapshot_fields(fields, &result.runtime);
        fields.extend([
            ("resident_provider_crate".into(), "vortex".into()),
            (
                "resident_provider_version".into(),
                shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION.into(),
            ),
            (
                "resident_source_opens".into(),
                result.runtime.prepared_source_opens.to_string(),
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
                "resident_footer_open_performed_this_call".into(),
                handle.footer_opened_this_call.unwrap_or(false).to_string(),
            ),
            (
                "resident_source_generation_validation".into(),
                "before_and_after_native_scan_including_metadata_pruned_result".into(),
            ),
        ]);
    } else {
        let envelope = policy.resource_envelope();
        super::append_local_primitive_resource_envelope_fields(fields, &envelope);
        resident_relational::append_execution(fields, result, handle);
        // A typed pipeline completed the declared primitive. Keep its
        // actual operator evidence and the explicit absence of a separate
        // file-kernel report or independent correctness certificate.
        let limit = presentation.limit;
        super::append_primitive_limit_fields(
            fields,
            limit,
            limit.is_some(),
            limit.map(|_| result.output_rows),
        );
        super::vortex_primitive_execution::append_vortex_local_primitive_execution_certificate_fields(fields,None);
        fields.extend([
            ("mode".into(), "native_vortex_primitive".into()),
            ("local_primitive_report_present".into(), "false".into()),
            ("vortex_primitive_arg".into(), presentation.argument.clone()),
            (
                "local_primitive_no_query_answer_cache".into(),
                "true".into(),
            ),
        ]);
        if let Some(state) = result.unary_state_budget() {
            super::append_local_primitive_state_budget_fields(fields, state);
            super::append_local_primitive_memory_admission_fields(fields, &envelope, state);
        }
    }
}
