//! Callable SQL preparation over the CLI's shared parser, source normalization
//! and native executor. This module does not emit stdout or start a worker process.

use super::{
    PublicSourceBinding, PublicWorkflowRouteRequest,
    resident_relational::{self, HandleUse},
};
use shardloom_core::input::LocalTableSelection;
use shardloom_core::{DatasetUri, ExecutionResources, Result, ShardLoomError};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_vortex::{
    local_primitives::prepared_relational::PreparedVortexRelational,
    resident_memory_source::ResidentMemorySource, resident_session::ResidentVortexSession,
};

#[path = "native_runtime_owner.rs"]
mod owner;
pub use owner::EmbeddedExecutionOwner;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "native_source_generations.rs"]
mod generations;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub use generations::LocalSourceSet;

#[path = "native_runtime_plan.rs"]
mod declaration;
pub use declaration::NativeRelationDeclaration;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "native_runtime_operation.rs"]
mod operation;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub use operation::{
    ExecutedArrowNativeOperation, ExecutedNativeOperation, ExecutedOwnedNativeOperation,
    NativeArrowInput, NativeWorkflowDeclaration, PreparedNativeOperation,
};

#[cfg(all(
    feature = "vortex-local-primitives",
    feature = "vortex-write",
    feature = "universal-format-io",
    unix
))]
#[path = "portable_worker.rs"]
pub mod portable_worker;
#[cfg(all(
    feature = "vortex-local-primitives",
    feature = "vortex-write",
    feature = "universal-format-io",
    unix
))]
#[path = "portable_worker_store.rs"]
pub mod portable_worker_store;

#[cfg(test)]
#[path = "native_command_admission_tests.rs"]
mod command_admission_tests;

/// An explicitly declared source at the shared SQL boundary.
#[derive(Clone)]
pub struct SqlSourceBinding {
    /// The same URI/path or source identifier referenced by SQL.
    pub reference: String,
    pub source: SqlSource,
}

/// Native data stays owned. Compatibility files bind source generations before
/// entering admitted native batches or an explicitly prepared Vortex artifact.
#[derive(Clone)]
pub enum SqlSource {
    File {
        format: String,
        schema: Option<String>,
    },
    Table {
        format: String,
        selection: LocalTableSelection,
    },
    Memory(ResidentMemorySource),
    /// Inert generated input; its compact native owner is admitted at action time.
    Range {
        column: String,
        start: i64,
        step: i64,
        rows: usize,
    },
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    ColumnarStream(arrow_schema::SchemaRef),
}

impl SqlSource {
    /// Declare a compact integer input without opening a session or allocating values.
    ///
    /// # Errors
    /// Refuses invalid fields, zero steps and row counts outside the platform index.
    pub fn range(column: String, start: i64, end: i64, step: i64, inclusive: bool) -> Result<Self> {
        let rows = crate::native_memory_input::range_len(&column, start, end, step, inclusive)?;
        Ok(Self::Range {
            column,
            start,
            step,
            rows,
        })
    }
}

/// Invoke the existing command interface without launching a CLI process.
/// Native data operations use retained plan/result APIs instead; this callable
/// boundary preserves diagnostic, discovery and explicit command envelopes.
/// # Errors
/// Refuses process-owning worker/server commands and malformed response output.
pub fn command_json(args: Vec<String>) -> Result<String> {
    command_json_in_context(args, &crate::command_context::CommandContext::default())
}

/// Invoke a command under the same owner as this caller's retained native data.
/// Resource-free discovery keeps an unconfigured owner inert. Data handlers
/// resolve their existing argument grammar and admit one complete operation.
/// # Errors
/// Rejects cancellation, process-owning commands and malformed response output.
pub fn command_json_in_owner(
    args: Vec<String>,
    owner: &EmbeddedExecutionOwner,
    cancellation: &CancellationToken,
) -> Result<String> {
    command_json_in_context(
        args,
        &crate::command_context::CommandContext::embedded(owner, cancellation),
    )
}

fn command_json_in_context(
    mut args: Vec<String>,
    context: &crate::command_context::CommandContext<'_>,
) -> Result<String> {
    if matches!(
        args.first().map(String::as_str),
        Some("python-worker" | "serve")
    ) {
        return Err(failed(
            "process-owning commands require the explicit subprocess interface",
        ));
    }
    args.extend(["--format".into(), "json".into()]);
    // Legacy command reports retain deeply nested planning evidence. Give this
    // synchronous, joined call the same stack used by CLI command validation;
    // an embedding thread (including a Python thread) may have a smaller stack.
    // Capture inside the thread because command output scopes are thread-local.
    let dependency = shardloom_vortex::resident_session::ResidentOperationDependency::capture();
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("shardloom-command".into())
            .stack_size(crate::CLI_STACK_SIZE)
            .spawn_scoped(scope, || {
                dependency.run(|| {
                    crate::cli_output::capture_json(|| {
                        // The captured envelope carries the command outcome back to
                        // the embedding caller. An exit status is only used by main.
                        let _ = crate::run_with_session_and_context(
                            args,
                            &mut super::PublicExecutionSession::default(),
                            context,
                        );
                    })
                })
            })
            .map_err(|error| failed(&format!("command thread could not start: {error}")))?
            .join()
            .map_err(|_| failed("command thread panicked"))?
    })
}

/// The same resource, provider, source, spill and execution evidence emitted by
/// the public CLI. This contains metadata only; native values stay in their
/// result owner until an explicit data conversion is requested.
#[must_use]
pub fn execution_fields(
    execution: &shardloom_vortex::local_primitives::prepared_relational::ExecutedVortexRelational,
    reused: bool,
) -> Vec<(String, String)> {
    execution_fields_for_handle(execution, HandleUse::new(reused, true))
}

fn execution_fields_for_handle(
    execution: &shardloom_vortex::local_primitives::prepared_relational::ExecutedVortexRelational,
    handle: HandleUse,
) -> Vec<(String, String)> {
    let mut fields = Vec::new();
    resident_relational::append_execution(&mut fields, execution, handle);
    fields
}

/// Shared resource evidence for an operation that failed. An observed snapshot
/// must be captured while that operation still holds its admission guard. A
/// declaration without a snapshot does not claim admission or reuse another
/// operation's memory observations. No result values or provider work are read.
#[must_use]
pub fn failure_resource_fields(
    resources: ExecutionResources,
    admitted: Option<&shardloom_vortex::resident_session::ResidentSessionSnapshot>,
) -> Vec<(String, String)> {
    let mut fields = Vec::new();
    crate::execution_resources::append_declaration_fields(&mut fields, resources);
    if let Some(snapshot) = admitted {
        crate::execution_resources::append_resident_snapshot_fields(&mut fields, snapshot);
    }
    fields
}

/// Resolve the existing public local writer format vocabulary without executing
/// a query or inspecting a destination.
/// # Errors
/// Returns the same unsupported-format reason as the public workflow router.
#[cfg(feature = "vortex-write")]
pub fn output_format(name: &str) -> Result<shardloom_vortex::VortexLocalPrimitiveRowExportFormat> {
    super::requested_writer(name)
        .ok_or_else(|| failed(super::native_vortex_sink_format_blocked_route(name).blocker_reason))
}

/// Shared execution and output-adapter evidence for a completed native writer.
#[must_use]
#[cfg(feature = "vortex-write")]
pub fn written_fields(
    written: &shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelational,
    reused: bool,
) -> Vec<(String, String)> {
    written_fields_for_handle(written, HandleUse::new(reused, true))
}

#[cfg(feature = "vortex-write")]
fn written_fields_for_handle(
    written: &shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelational,
    handle: HandleUse,
) -> Vec<(String, String)> {
    let mut fields = Vec::new();
    super::append_native_vortex_primitive_row_export_fields(&mut fields, &written.output);
    resident_relational::append_execution(&mut fields, &written.execution, handle);
    fields
}

/// Shared per-target commit, adapter and execution fields for a completed fanout.
/// # Errors
/// Rejects a mismatched or empty completion before constructing success evidence.
#[cfg(feature = "vortex-write")]
pub fn written_many_fields(
    targets: &[(
        std::path::PathBuf,
        shardloom_vortex::VortexLocalPrimitiveRowExportFormat,
    )],
    written: Vec<shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelational>,
    reused: bool,
) -> Result<Vec<(String, String)>> {
    if targets.is_empty() || targets.len() != written.len() {
        return Err(failed(
            "fanout completion does not match its declared targets",
        ));
    }
    let targets = targets
        .iter()
        .enumerate()
        .map(
            |(index, (path, format))| super::NativeVortexPrimitiveRowExportTarget {
                role: if index == 0 { "primary" } else { "fanout" },
                format: *format,
                path: path.clone(),
            },
        )
        .collect::<Vec<_>>();
    let mut fields = Vec::new();
    resident_relational::append_written(&mut fields, &targets, written, reused);
    Ok(fields)
}

/// Complete input execution is reported once, independently of output adapters.
/// # Errors
/// Rejects an empty or mismatched output set before constructing success evidence.
#[cfg(feature = "vortex-write")]
pub fn written_stream_fanout_fields(
    targets: &[(
        std::path::PathBuf,
        shardloom_vortex::VortexLocalPrimitiveRowExportFormat,
    )],
    written: shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelationalFanout,
    reused: bool,
) -> Result<Vec<(String, String)>> {
    written_stream_fanout_fields_for_handle(targets, written, HandleUse::new(reused, true))
}

#[cfg(feature = "vortex-write")]
fn written_stream_fanout_fields_for_handle(
    targets: &[(
        std::path::PathBuf,
        shardloom_vortex::VortexLocalPrimitiveRowExportFormat,
    )],
    written: shardloom_vortex::local_primitives::prepared_relational::WrittenVortexRelationalFanout,
    handle: HandleUse,
) -> Result<Vec<(String, String)>> {
    if targets.is_empty() || targets.len() != written.outputs.len() {
        return Err(failed(
            "fanout completion does not match its declared targets",
        ));
    }
    let targets = targets
        .iter()
        .enumerate()
        .map(
            |(index, (path, format))| super::NativeVortexPrimitiveRowExportTarget {
                role: if index == 0 { "primary" } else { "fanout" },
                format: *format,
                path: path.clone(),
            },
        )
        .collect::<Vec<_>>();
    let mut fields = Vec::new();
    resident_relational::append_written_fanout(&mut fields, &targets, written, handle);
    Ok(fields)
}

/// Prepare a complete SQL operation in the caller's already configured session.
/// All admitted SQL operators share the CLI implementation, including dynamic
/// schemas. File preparation and retained memory inputs use the same grant.
/// Cancellation is checked before source inspection and after preparation.
/// Execution/export/writers take their own explicit cancellation owner.
/// # Errors
/// Rejects unsupported syntax/types, invalid or conflicting declarations, foreign
/// native owners, source changes and shared-resource admission failures.
pub fn prepare_sql(
    statement: &str,
    resources: ExecutionResources,
    session: &ResidentVortexSession,
    bindings: &[SqlSourceBinding],
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational> {
    prepare_sql_with_spill(statement, resources, session, bindings, None, cancellation)
}

/// Validate the existing public spill declaration without opening its workspace.
/// Embedded batch callers use this before demanding any producer input.
/// # Errors
/// Rejects malformed options, unsupported builds and a buffer beyond the grant.
pub fn validate_sql_spill(spill: Option<&str>, resources: ExecutionResources) -> Result<()> {
    let Some(spill) = spill else {
        return Ok(());
    };
    if !cfg!(feature = "vortex-write") {
        return Err(failed("native spill requires vortex-write"));
    }
    let policy = super::spill::Options::parse(spill)?.relational()?;
    if policy.buffer_bytes > resources.memory_bytes() {
        return Err(failed(
            "spill buffer_bytes exceeds the declared query memory budget",
        ));
    }
    Ok(())
}

/// Prepare SQL with the same explicit native spill policy as the CLI.
/// Validation precedes source access; the resulting plan retains the caller's
/// session for state, spill buffers and output. No workspace is opened here.
/// # Errors
/// Returns the preparation errors of `prepare_sql` and invalid spill declarations.
pub fn prepare_sql_with_spill(
    statement: &str,
    resources: ExecutionResources,
    session: &ResidentVortexSession,
    bindings: &[SqlSourceBinding],
    spill: Option<&str>,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational> {
    cancellation.check()?;
    validate_sql_spill(spill, resources)?;
    shardloom_vortex::local_primitives::prepared_relational::validate_session_policy(
        shardloom_vortex::VortexLocalPrimitiveExecutionPolicy::from_resources(resources)?,
        session,
    )?;
    let request = sql_request(statement, resources, bindings, spill)?;
    let operation = resident_relational::prepare_in_session(
        &request,
        session,
        |schemas| register_sources(schemas, bindings, cancellation),
        cancellation,
    )?;
    cancellation.check()?;
    Ok(operation)
}

/// Prepare complete SQL through the shared native operator pipeline for every
/// source. File kernels are admitted inside that plan after complete binding.
/// # Errors
/// Returns the shared resource, SQL, source, spill and provider admission errors.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub fn prepare_sql_operation(
    statement: &str,
    resources: ExecutionResources,
    session: &ResidentVortexSession,
    bindings: &[SqlSourceBinding],
    spill: Option<&str>,
    cancellation: &CancellationToken,
) -> Result<PreparedNativeOperation> {
    cancellation.check()?;
    validate_sql_spill(spill, resources)?;
    shardloom_vortex::local_primitives::prepared_relational::validate_session_policy(
        shardloom_vortex::VortexLocalPrimitiveExecutionPolicy::from_resources(resources)?,
        session,
    )?;
    let request = sql_request(statement, resources, bindings, spill)?;
    let (operation, reusable) = resident_relational::prepare_in_session_with_reuse(
        &request,
        session,
        |schemas| register_sources(schemas, bindings, cancellation),
        cancellation,
    )?;
    cancellation.check()?;
    Ok(PreparedNativeOperation::relational(operation, resources).with_reuse(reusable))
}

fn register_sources(
    schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
    bindings: &[SqlSourceBinding],
    cancellation: &CancellationToken,
) -> Result<()> {
    for binding in bindings {
        cancellation.check()?;
        if let SqlSource::Memory(source) = &binding.source {
            schemas.register_memory_source(DatasetUri::new(&binding.reference)?, |_| {
                Ok(source.clone())
            })?;
        }
        if let SqlSource::Range {
            column,
            start,
            step,
            rows,
        } = &binding.source
        {
            schemas.register_memory_source(DatasetUri::new(&binding.reference)?, |session| {
                ResidentMemorySource::from_int64_range(session, column, *start, *step, *rows)
            })?;
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let SqlSource::ColumnarStream(schema) = &binding.source {
            schemas.register_arrow_batch_source(
                DatasetUri::new(&binding.reference)?,
                std::sync::Arc::clone(schema),
                cancellation,
            )?;
        }
    }
    Ok(())
}

/// Check the ordinary SQL source declarations for changing collection membership.
/// This performs only admitted source metadata inspection, never query execution.
/// # Errors
/// Rejects malformed declarations, insufficient memory and cancellation.
pub fn sql_has_file_collection(
    statement: &str,
    resources: ExecutionResources,
    session: &ResidentVortexSession,
    bindings: &[SqlSourceBinding],
    cancellation: &CancellationToken,
) -> Result<bool> {
    cancellation.check()?;
    let request = sql_request(statement, resources, bindings, None)?;
    resident_relational::has_file_collection(&request, &session.shared_memory_pool(), cancellation)
}

fn sql_request(
    statement: &str,
    resources: ExecutionResources,
    bindings: &[SqlSourceBinding],
    spill: Option<&str>,
) -> Result<PublicWorkflowRouteRequest> {
    let mut request = PublicWorkflowRouteRequest::new("python".into());
    request.resources = crate::execution_resources::ResourceArguments::from_resources(resources);
    request.sql_statement = Some(statement.into());
    request.bounded = true;
    request.spill = spill.map(super::spill::Options::parse).transpose()?;
    add_source_bindings(&mut request, bindings)?;
    Ok(request)
}

fn add_source_bindings<'a>(
    request: &mut PublicWorkflowRouteRequest,
    bindings: impl IntoIterator<Item = &'a SqlSourceBinding>,
) -> Result<()> {
    for binding in bindings {
        let (format, schema, table_snapshot) = match &binding.source {
            SqlSource::File { format, schema } => {
                let format = super::normalize_input_format(format)?;
                if matches!(format.as_str(), "iceberg" | "delta" | "hudi") {
                    if schema.is_some() {
                        return Err(failed("table sources cannot declare source_schema"));
                    }
                    let selection = LocalTableSelection::default();
                    selection.validate_for(&format)?;
                    (
                        format,
                        None,
                        Some(
                            crate::public_workflow_route::PublicTableSnapshot::from_selection(
                                &selection,
                            ),
                        ),
                    )
                } else {
                    (format, schema.clone(), None)
                }
            }
            SqlSource::Table { format, selection } => {
                let format = super::normalize_input_format(format)?;
                selection.validate_for(&format)?;
                (
                    format,
                    None,
                    Some(
                        crate::public_workflow_route::PublicTableSnapshot::from_selection(
                            selection,
                        ),
                    ),
                )
            }
            SqlSource::Memory(_) | SqlSource::Range { .. } => ("memory".into(), None, None),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            SqlSource::ColumnarStream(_) => {
                // The inert binding below retains the format, not a reader.
                // Preserve the stream diagnostic before erasing its kind.
                shardloom_vortex::local_primitives::prepared_relational::validate_memory_source_uri(
                    &binding.reference,
                    true,
                )?;
                ("memory".into(), None, None)
            }
        };
        if request
            .source_bindings_mut()
            .insert(
                binding.reference.clone(),
                PublicSourceBinding {
                    input_format: format,
                    source_schema: schema,
                    memory_input: None,
                    table_snapshot,
                },
            )
            .is_some()
        {
            return Err(failed("source reference is declared more than once"));
        }
    }
    Ok(())
}

fn bound_request<'a>(
    bindings: impl IntoIterator<Item = &'a SqlSourceBinding>,
    batches: impl IntoIterator<Item = &'a str>,
) -> Result<PublicWorkflowRouteRequest> {
    let mut request = PublicWorkflowRouteRequest::new(String::new());
    add_source_bindings(&mut request, bindings)?;
    for name in batches {
        if request
            .source_bindings_mut()
            .insert(
                name.into(),
                PublicSourceBinding {
                    input_format: "memory".into(),
                    source_schema: None,
                    memory_input: None,
                    table_snapshot: None,
                },
            )
            .is_some()
        {
            return Err(failed("source reference is declared more than once"));
        }
    }
    Ok(request)
}

/// Immutable source facts for static admission. Contains no handles, paths,
/// source metadata or grants. A plan can retain this across actions.
#[derive(Clone, Copy, Debug, Default)]
pub struct BoundSourceKinds {
    pub(super) vortex: bool,
    pub(super) memory: bool,
    pub(super) compatibility: bool,
}

impl BoundSourceKinds {
    /// Classify the declared source leaves without opening them.
    /// # Errors
    /// Rejects conflicting declarations and unknown formats.
    pub fn bind<'a>(
        relation: &NativeRelationDeclaration,
        bindings: impl IntoIterator<Item = &'a SqlSourceBinding>,
        batches: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self> {
        let request = bound_request(bindings, batches)?;
        resident_relational::source_kinds(relation, &request)
    }
}

/// Normalized policy options for a connected action.
pub struct BoundActionPolicy {
    execution: String,
    materialization: String,
}

impl BoundActionPolicy {
    /// Parse the same option spellings as the command surface.
    /// # Errors
    /// Rejects malformed policies before admission.
    pub fn parse(execution: &str, materialization: &str) -> Result<Self> {
        Ok(Self {
            execution: super::request::normalize_execution_policy(execution)?,
            materialization: super::request::normalize_materialization_policy(materialization)?,
        })
    }
}

/// The requested action on an already bound native relation. Inspection and
/// execution use the same policy, target and resource declaration. No input or
/// output is opened here. Live owners remain in the caller's session.
pub struct BoundAction<'a> {
    pub surface: &'a str,
    pub output: &'a str,
    pub target: Option<&'a str>,
    pub policy: BoundActionPolicy,
    pub evidence_level: &'a str,
    pub bounded: bool,
    pub resources: Option<ExecutionResources>,
    pub spill: Option<&'a str>,
}

impl BoundAction<'_> {
    /// Decide static action eligibility. Grant availability and data-dependent
    /// checks are authoritative only when the admitted action actually runs.
    /// # Errors
    /// Rejects malformed options and unsupported output or resource policies.
    pub fn check(
        self,
        relation: &NativeRelationDeclaration,
        sources: BoundSourceKinds,
        inspect: bool,
    ) -> Result<Option<Vec<(String, String)>>> {
        let mut request = PublicWorkflowRouteRequest::new(self.surface.to_owned());
        request.bounded = self.bounded;
        request.requested_output = super::request::normalize_requested_output(self.output)?;
        request.output_ref = self.target.map(str::to_owned);
        request.execution_policy = self.policy.execution;
        request.materialization_policy = self.policy.materialization;
        request.evidence_level = super::request::normalize_evidence_level(self.evidence_level)?;
        if let Some(resources) = self.resources {
            request.resources =
                crate::execution_resources::ResourceArguments::from_resources(resources);
            validate_sql_spill(self.spill, resources)?;
        }
        request.spill = self.spill.map(super::spill::Options::parse).transpose()?;
        let plan = resident_relational::bound_route(sources, &request);
        if !inspect {
            if plan.status != super::CommandStatus::Success {
                return Err(failed(
                    plan.diagnostics
                        .first()
                        .map_or(plan.blocker_reason, |d| &d.message),
                ));
            }
            return Ok(None);
        }
        // Omit paths, SQL, values, and producer identifiers from the report.
        request.output_ref = None;
        let mut fields = super::route_fields(&request, &plan);
        fields.retain(|(name, _)| name != "public_workflow_spill_workspace");
        fields.extend(
            relation
                .declaration_fields()
                .into_iter()
                .map(|(k, v)| (k.into(), v)),
        );
        fields.push(("route_scope".into(), "bound_action".into()));
        fields.push(("physical_plan_status".into(), "pending".into()));
        fields.push(("resource_admission_status".into(), "pending".into()));
        if let Some(diagnostic) = plan.diagnostics.first() {
            fields.push(("action_diagnostic".into(), diagnostic.message.clone()));
        }
        Ok(Some(fields))
    }
}

/// Retain native input errors across command and embedded SQL admission.
/// An unavailable SQL feature is distinct from an invalid value or binding.
#[must_use]
pub fn sql_admission_diagnostic(error: &ShardLoomError) -> shardloom_core::Diagnostic {
    if let ShardLoomError::NotImplemented(reason) = error {
        return shardloom_core::Diagnostic::unsupported(
            shardloom_core::DiagnosticCode::UnsupportedSql,
            "public_workflow_route.sql_statement",
            reason.clone(),
            Some("use an admitted local native SQL shape and materialization policy; no fallback execution is available".into()),
        );
    }
    error.to_diagnostic()
}

pub(super) fn resolve_sql_identifier<'a>(
    name: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Result<&'a str> {
    let mut matches = candidates
        .into_iter()
        .filter(|uri| super::declared_sql_source_matches(name, true, uri));
    let Some(first) = matches.next() else {
        return Err(failed(&format!(
            "unknown relation {name:?}; register a plan or supply an explicit relation binding"
        )));
    };
    // The primary URI may also be present in the explicit source map.
    if matches.any(|other| other != first) {
        return Err(failed(
            "declared SQL source identifier is ambiguous; use an exact quoted source path",
        ));
    }
    Ok(first)
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native SQL preparation: {message}; no fallback execution was attempted"
    ))
}

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io"))]
#[path = "native_runtime_tests.rs"]
mod tests;
