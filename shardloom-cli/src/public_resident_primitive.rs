//! Retain one generation-bound native plan. The CLI chooses only the public
//! representation of its completed result and the associated evidence fields.

use super::{
    CommandAdmission, CommandStatus, ExitCode, NativeVortexInputBinding, OutputFormat,
    PublicExecutionSession, PublicSourcePreparations, PublicVortexPrimitive as Kind,
    PublicWorkflowRoutePlan, PublicWorkflowRouteRequest, ShardLoomError,
    append_native_result_schema_fields, append_native_vortex_materializing_primitive_fields, emit,
    emit_owned_collect, execution_attachment_fields, native_vortex_materializing_error,
    native_vortex_materializing_policy, native_vortex_request_and_arg, normalized_vortex_primitive,
    resident_count, resident_count_where, resident_relational,
};
use shardloom_vortex::local_primitives::prepared_relational::{self, CollectedVortexRelational};

struct Delivery<'a> {
    request: &'a PublicWorkflowRouteRequest,
    binding: &'a NativeVortexInputBinding,
    kind: Kind,
    format: OutputFormat,
    fields: Vec<(String, String)>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    extra: Vec<(String, String)>,
    binding: &NativeVortexInputBinding,
    session: &mut PublicExecutionSession,
    preparations: &PublicSourcePreparations,
    admission: &CommandAdmission<'_>,
) -> ExitCode {
    let Some(kind) = normalized_vortex_primitive(request) else {
        return super::emit_error(
            "run",
            format,
            "native operation is absent",
            &ShardLoomError::InvalidOperation("primitive declaration is absent".into()),
        );
    };
    let mut fields = execution_attachment_fields("run", request, plan);
    fields.extend(extra);
    fields.extend(binding.evidence_fields());
    let delivery = Delivery {
        request,
        binding,
        kind,
        format,
        fields,
    };
    match delivery.execute(session, preparations, admission) {
        Ok(exit) if exit == ExitCode::SUCCESS => {
            if binding.mode != "single_file" {
                session.clear_operation_slots();
            }
            exit
        }
        result => {
            // A failure is terminal. Never replace a source and retry mid-call.
            session.clear_operation_slots();
            session.evict_prepared_request_inputs(request);
            session.evict_prepared_binding(binding);
            result.unwrap_or_else(|error| native_vortex_materializing_error(format, kind, &error))
        }
    }
}

impl Delivery<'_> {
    fn validate(&self) -> Result<(), ShardLoomError> {
        let request = self.request;
        if self.kind == Kind::Count
            && (request.vortex_predicate.is_some()
                || request.vortex_columns.is_some()
                || request.vortex_source_order_limit.is_some())
        {
            return Err(ShardLoomError::InvalidOperation(
                "native count-all does not admit predicate, projection, or limit payloads; select an explicit matching primitive; no fallback execution was attempted".into()));
        }
        if self.kind == Kind::CountWhere
            && (request.vortex_columns.is_some() || request.vortex_source_order_limit.is_some())
        {
            return Err(ShardLoomError::InvalidOperation(
                "native filtered count does not admit projection or limit payloads; select an explicit matching primitive; no fallback execution was attempted".into()));
        }
        if request.materialization_policy == "zero_decode"
            && !matches!(self.kind, Kind::Count | Kind::CountWhere)
        {
            return Err(ShardLoomError::InvalidOperation(
                "JSON collect requires scalar decoding at its sink; use --materialization-policy bounded or the native Rust array result API; no fallback execution was attempted".into()));
        }
        Ok(())
    }

    fn execute(
        mut self,
        session: &mut PublicExecutionSession,
        preparations: &PublicSourcePreparations,
        admission: &CommandAdmission<'_>,
    ) -> Result<ExitCode, ShardLoomError> {
        admission.check()?;
        self.validate()?;
        let uri = shardloom_core::DatasetUri::new(self.request.input_uri.as_deref().ok_or_else(
            || ShardLoomError::InvalidOperation("primitive source is absent".into()),
        )?)?;
        let (request, argument) =
            native_vortex_request_and_arg(self.request, self.kind, uri.clone())?;
        let policy = native_vortex_materializing_policy(self.request)?;
        let owner = admission.native_session()?;
        let cancellation = admission.cancellation();
        let reused = self.binding.mode == "single_file"
            && session.relational.as_ref().is_some_and(|entry| {
                entry.matches(self.request, preparations)
                    && entry.primitive_source.as_ref() == Some(&uri)
            });
        let opens_before = owner.snapshot().prepared_source_opens;
        if !reused {
            session.clear_operation_slots();
            if self.binding.mode != "single_file" {
                session.evict_prepared_request_inputs(self.request);
                session.evict_prepared_binding(self.binding);
            }
            let mut cache = |uri: &shardloom_core::DatasetUri| {
                session
                    .get_or_prepare_uri_source(uri, owner, &cancellation)
                    .map(|entry| entry.map(|(source, _)| source))
            };
            let (operation, _, _) = resident_relational::prepare_declared_primitive(
                self.request,
                &request,
                Some(self.binding),
                preparations.clone(),
                owner,
                &cancellation,
                Some(&mut cache),
            )?;
            session.relational = Some(resident_relational::PreparedPublicRelational::primitive(
                self.request,
                uri,
                operation,
                preparations.clone(),
            ));
        }
        let opened = !reused && owner.snapshot().prepared_source_opens > opens_before;
        let prepared = session.relational.as_ref().ok_or_else(|| {
            ShardLoomError::InvalidOperation("primitive preparation did not complete".into())
        })?;
        let operation = &prepared.operation;
        let collected = match self.kind {
            Kind::Count if self.binding.mode != "single_file" => {
                let (count, rows) = operation.collect_count_rows(&cancellation)?;
                self.fields.extend([
                    ("count".into(), count.to_string()),
                    ("result_known".into(), "true".into()),
                ]);
                rows
            }
            Kind::Count | Kind::CountWhere => {
                let (count, rows) = operation.collect_count_rows(&cancellation)?;
                if self.kind == Kind::Count {
                    return resident_count::render(
                        self.format,
                        self.fields,
                        self.binding,
                        count,
                        rows,
                        opened,
                    );
                }
                if rows.execution.primitive_execution.is_some() {
                    return resident_count_where::render(
                        self.format,
                        self.fields,
                        self.request,
                        count,
                        rows,
                        opened,
                    );
                }
                // A typed filter can require the shared operator pipeline.
                // Retain its actual work even when no file kernel is equivalent.
                self.fields.extend([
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
                return Ok(emit_owned_collect(
                    self.format,
                    self.fields,
                    self.kind,
                    operation.collect_bounded_rows(&cancellation)?,
                ));
            }
            _ => operation.collect_jsonl(&cancellation)?,
        };
        Ok(self.render(collected, &argument, opened, reused, &request, policy))
    }

    fn render(
        self,
        collected: CollectedVortexRelational,
        argument: &str,
        opened: bool,
        reused: bool,
        request: &shardloom_vortex::VortexQueryPrimitiveRequest,
        policy: shardloom_vortex::VortexLocalPrimitiveExecutionPolicy,
    ) -> ExitCode {
        let mut fields = self.fields;
        let result = &collected.execution;
        append_evidence(
            &mut fields,
            result,
            argument,
            resident_relational::HandleUse {
                reused,
                retained: self.binding.mode == "single_file",
                footer_opened_this_call: Some(opened),
            },
            request,
            policy,
        );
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
                    (self.binding.mode == "single_file").to_string(),
                ),
                (
                    "resident_aggregate_lowering_reused".into(),
                    (reused
                        && (result.primitive_execution.is_none()
                            || request
                                .simple_aggregate
                                .as_ref()
                                .is_none_or(|aggregate| aggregate.spill.is_none())))
                    .to_string(),
                ),
            ]),
            Kind::SortRows | Kind::Count | Kind::CountWhere => {}
            _ => fields.extend([
                (
                    "resident_unary_handle_retained".into(),
                    (self.binding.mode == "single_file").to_string(),
                ),
                // The primitive declaration, including pivot, is lowered once.
                // The relational fields separately disclose any schema discovery.
                ("resident_unary_lowering_reused".into(), reused.to_string()),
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
    argument: &str,
    handle: resident_relational::HandleUse,
    request: &shardloom_vortex::VortexQueryPrimitiveRequest,
    policy: shardloom_vortex::VortexLocalPrimitiveExecutionPolicy,
) {
    if let Some(report) = &result.primitive_execution {
        append_native_vortex_materializing_primitive_fields(
            fields,
            report,
            argument,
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
        let limit = request.source_order_limit.map(|n| n as u64);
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
            ("vortex_primitive_arg".into(), argument.into()),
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
