//! One preparation and retention decision for SQL and explicit native actions.
//! A command may keep a checked operation and its presentation details, never
//! completed rows. Writers still preflight each invocation and publish once.

use super::{
    CommandAdmission, DatasetUri, ExitCode, NativeVortexInputBinding, OutputFormat,
    PreparedDelivery, PublicExecutionSession, PublicSourcePreparations, PublicWorkflowRoutePlan,
    PublicWorkflowRouteRequest, ShardLoomError, WorkflowAction, WorkflowSql,
    bind_native_vortex_request, emit_error, emit_native_vortex_primitive_row_export,
    execution_attachment_fields, native_vortex_input_binding_for_request,
    native_vortex_materializing_error, resident_primitive,
    resident_relational::{self, HandleUse},
    workflow_outputs,
};
use shardloom_vortex::local_primitives::prepared_relational::PreparedVortexRelational;

type Result<T> = std::result::Result<T, ShardLoomError>;

pub(super) struct RetainedCommand {
    pub(super) request: PublicWorkflowRouteRequest,
    preparations: PublicSourcePreparations,
    bound: BoundCommand,
}

pub(super) struct BoundCommand {
    pub(super) operation: PreparedVortexRelational,
    pub(super) prepared_sources: usize,
    primitive: Option<resident_primitive::Presentation>,
}

impl RetainedCommand {
    fn new(
        request: &PublicWorkflowRouteRequest,
        preparations: PublicSourcePreparations,
        bound: BoundCommand,
    ) -> Self {
        // The operation owns its bound plan. Drop the transient parse tree.
        let mut identity = request.clone();
        identity.sql_statement = request.sql_statement.as_ref().map(WorkflowSql::identity);
        identity.advisory_sql = request.advisory_sql.as_ref().map(WorkflowSql::identity);
        Self {
            request: identity,
            preparations,
            bound,
        }
    }
}

struct Command<'a> {
    request: &'a PublicWorkflowRouteRequest,
    plan: &'a PublicWorkflowRoutePlan,
    format: OutputFormat,
    extra: super::DeliveryFields,
    binding: Option<&'a NativeVortexInputBinding>,
}

pub(super) fn run(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    delivery: PreparedDelivery,
    session: &mut PublicExecutionSession,
    admission: &CommandAdmission<'_>,
) -> ExitCode {
    let binding = if matches!(
        plan.action,
        WorkflowAction::Primitive(_) | WorkflowAction::Export(..)
    ) {
        match native_vortex_input_binding_for_request(request, admission) {
            Ok(binding) => Some(binding),
            Err(error) => {
                session.clear_operation_slots();
                session.evict_prepared_request_inputs(request);
                return emit_error(
                    "run",
                    format,
                    "public native Vortex input binding failed",
                    &error,
                );
            }
        }
    } else {
        None
    };
    let command = Command {
        request,
        plan,
        format,
        extra: delivery.extra_fields,
        binding: binding.as_ref(),
    };
    let result = command.execute(session, delivery.preparations, admission);
    if matches!(result, Ok(exit) if exit == ExitCode::SUCCESS) {
        return ExitCode::SUCCESS;
    }
    // Failure is terminal. No source refresh or retry after any partial work.
    session.clear_operation_slots();
    session.evict_prepared_request_inputs(request);
    if let Some(binding) = binding.as_ref() {
        session.evict_prepared_binding(binding);
    }
    result.unwrap_or_else(|error| match plan.action {
        WorkflowAction::Primitive(kind) => native_vortex_materializing_error(format, kind, &error),
        WorkflowAction::Export(..) => emit_error(
            "run",
            format,
            "native Vortex primitive row export failed",
            &error,
        ),
        _ => emit_error("run", format, "native relational execution failed", &error),
    })
}

impl Command<'_> {
    fn can_reuse(
        &self,
        entry: &RetainedCommand,
        preparations: &PublicSourcePreparations,
        admission: &CommandAdmission<'_>,
    ) -> Result<bool> {
        if entry.request != *self.request || !entry.preparations.same_generations(preparations) {
            return Ok(false);
        }
        // Collections must consume a fresh listing. A writer with a primitive
        // payload also needs its typed publication metadata on every call.
        match (&self.plan.action, self.binding) {
            (WorkflowAction::Primitive(_), Some(binding)) => {
                Ok(binding.mode == "single_file" && entry.bound.primitive.is_some())
            }
            (WorkflowAction::RelationalCollect | WorkflowAction::RelationalWrite(_), None) => {
                Ok(entry.bound.primitive.is_none()
                    && !resident_relational::has_file_collection(
                        self.request,
                        admission,
                        &admission.cancellation(),
                    )?)
            }
            _ => Ok(false),
        }
    }

    fn execute(
        self,
        session: &mut PublicExecutionSession,
        preparations: PublicSourcePreparations,
        admission: &CommandAdmission<'_>,
    ) -> Result<ExitCode> {
        admission.check()?;
        if let Some(entry) = session.relational.as_ref()
            && self.can_reuse(entry, &preparations, admission)?
        {
            return self.deliver(
                &entry.bound,
                HandleUse {
                    reused: true,
                    retained: true,
                    footer_opened_this_call: Some(false),
                },
                admission,
            );
        }
        session.clear_operation_slots();
        if let Some(binding) = self.binding
            && binding.mode != "single_file"
        {
            session.evict_prepared_request_inputs(self.request);
            session.evict_prepared_binding(binding);
        }
        let owner = admission.native_session()?;
        let cancellation = admission.cancellation();
        let opens_before = owner.snapshot().prepared_source_opens;
        // The source resolver alone decides whether a reader can be seeded.
        let mut cache = |uri: &DatasetUri| session.get_or_prepare_uri_source(uri, &cancellation);
        let (bound, reusable) = match &self.plan.action {
            WorkflowAction::Primitive(kind) | WorkflowAction::Export(kind, _) => {
                let uri = DatasetUri::new(self.request.input_uri.as_deref().ok_or_else(|| {
                    ShardLoomError::InvalidOperation("primitive source is absent".into())
                })?)?;
                let (payload, input) = bind_native_vortex_request(self.request, *kind, uri)?;
                let (operation, reusable, prepared_sources) =
                    resident_relational::prepare_declared_primitive(
                        self.request,
                        &payload,
                        self.binding,
                        preparations.clone(),
                        owner,
                        &cancellation,
                        Some(&mut cache),
                    )?;
                if let WorkflowAction::Export(_, targets) = &self.plan.action {
                    let opened = owner.snapshot().prepared_source_opens > opens_before;
                    return self.publish(&operation, &payload, targets, opened, &cancellation);
                }
                let primitive = Some(resident_primitive::Presentation::new(
                    input.report_argument()?,
                    &payload,
                    owner,
                )?);
                (
                    BoundCommand {
                        operation,
                        prepared_sources,
                        primitive,
                    },
                    reusable,
                )
            }
            WorkflowAction::RelationalCollect | WorkflowAction::RelationalWrite(_) => {
                let (operation, reusable, prepared_sources) =
                    resident_relational::prepare_workflow_in_session(
                        self.request,
                        preparations.clone(),
                        owner,
                        &cancellation,
                        Some(&mut cache),
                    )?;
                (
                    BoundCommand {
                        operation,
                        prepared_sources,
                        primitive: None,
                    },
                    reusable,
                )
            }
            _ => {
                return Err(ShardLoomError::InvalidOperation(
                    "a native query action is required".into(),
                ));
            }
        };
        let handle = HandleUse {
            reused: false,
            retained: reusable,
            footer_opened_this_call: Some(owner.snapshot().prepared_source_opens > opens_before),
        };
        let ready = if reusable {
            &session
                .relational
                .insert(RetainedCommand::new(self.request, preparations, bound))
                .bound
        } else {
            &bound
        };
        self.deliver(ready, handle, admission)
    }

    fn publish(
        self,
        operation: &PreparedVortexRelational,
        payload: &shardloom_vortex::VortexQueryPrimitiveRequest,
        targets: &[super::NativeVortexPrimitiveRowExportTarget],
        opened: bool,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<ExitCode> {
        let written = shardloom_vortex::local_primitives::output_fanout::write_prepared_primitive(
            operation,
            payload,
            &workflow_outputs::writer_targets(targets),
            self.request.allow_overwrite,
            cancellation,
        )?;
        Ok(emit_native_vortex_primitive_row_export(
            self.request,
            self.plan,
            self.format,
            self.extra,
            targets,
            &written,
            opened,
        ))
    }

    fn deliver(
        self,
        bound: &BoundCommand,
        handle: HandleUse,
        admission: &CommandAdmission<'_>,
    ) -> Result<ExitCode> {
        let mut fields =
            self.extra
                .with_prefix(execution_attachment_fields("run", self.request, self.plan));
        if let (WorkflowAction::Primitive(kind), Some(binding), Some(presentation)) =
            (&self.plan.action, self.binding, &bound.primitive)
        {
            fields.values.extend(binding.evidence_fields());
            return resident_primitive::Delivery {
                request: self.request,
                binding,
                kind: *kind,
                format: self.format,
                fields,
            }
            .execute(
                &bound.operation,
                presentation,
                handle,
                &admission.cancellation(),
            );
        }
        if !self.plan.action.is_relational() {
            return Err(ShardLoomError::InvalidOperation(
                "native result presentation does not match the admitted action".into(),
            ));
        }
        resident_relational::deliver(
            self.request,
            self.plan,
            self.format,
            bound,
            fields,
            handle,
            &admission.cancellation(),
        )?;
        Ok(ExitCode::SUCCESS)
    }
}
