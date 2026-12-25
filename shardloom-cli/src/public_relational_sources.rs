//! Every parsed source leaf normalizes once; strings in SQL values are untouched.

use super::super::{NativeVortexInputBinding, PublicSourcePreparations};
use super::super::{infer_input_format_from_ref, native_vortex_input_binding_for_uri};
use super::{
    PreparedVortexRelational, PublicWorkflowRouteRequest, ShardLoomError, native_relational,
    native_vortex_materializing_policy,
};
use crate::native::NativeRelationDeclaration;
use shardloom_core::DatasetUri;
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_vortex::local_primitives::prepared_relational::validate_memory_source_uri;
use shardloom_vortex::relational_query::{NATIVE_SOURCE_LIMIT, NATIVE_SOURCE_URI_BYTES};
use std::{collections::BTreeMap, path::Path};

#[path = "public_relational_native_declaration.rs"]
mod typed;
pub(super) use typed::SourceCacheFn;
pub(in crate::public_workflow_route) use typed::prepare_declared_primitive;
pub(crate) use typed::prepare_native_in_session;

/// Visit local names from the declaration, without opening anything. Execution
/// separately checks physical identities, collection members and hard links.
pub(in crate::public_workflow_route) fn visit_declared_files(
    request: &PublicWorkflowRouteRequest,
    mut visit: impl FnMut(&Path),
) -> Result<(), ShardLoomError> {
    let mut local = |uri: &str| {
        if let Some(path) = uri.strip_prefix("file://") {
            visit(Path::new(path));
        } else if !uri.contains("://") {
            visit(Path::new(uri));
        }
    };
    if let Some(input) = request.input_uri.as_deref() {
        local(input);
    }
    for key in request.source_bindings.keys() {
        local(key);
    }
    if let Some(statement) = &request.sql_statement {
        for leaf in statement.declaration()?.sources.keys() {
            if leaf.memory_input.is_none() {
                let raw = declared_reference(leaf, request)?;
                if Some(raw) != request.input_uri.as_deref()
                    && !request.source_bindings.contains_key(raw)
                {
                    local(raw);
                }
            }
        }
    }
    Ok(())
}

/// SQL declarations keep their source identities through admission. An
/// explicit primitive carries a typed scan and never needs synthetic SQL.
fn source_declaration(
    request: &PublicWorkflowRouteRequest,
) -> Result<std::borrow::Cow<'_, NativeRelationDeclaration>, ShardLoomError> {
    if super::super::uses_primitive_source_demand(request) {
        let source = request
            .input_uri
            .as_deref()
            .ok_or_else(|| failed("primitive source is absent"))?;
        return NativeRelationDeclaration::scan(source).map(std::borrow::Cow::Owned);
    }
    request
        .sql_statement
        .as_ref()
        .ok_or_else(|| failed("native relational SQL is absent"))?
        .declaration()
        .map(std::borrow::Cow::Borrowed)
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::super::{
    PreparationFacadeError, auto_prepared_vortex_target_path_with_schema,
    prepare_local_source_for_public_workflow_with_float_policy,
    public_workflow_effective_resource_envelope,
};

#[cfg(test)]
fn prepare_workflow(
    statement: &str,
    request: &PublicWorkflowRouteRequest,
    preparations: PublicSourcePreparations,
) -> Result<(PreparedVortexRelational, usize), ShardLoomError> {
    let policy = native_vortex_materializing_policy(request)?;
    let session = shardloom_vortex::resident_session::ResidentVortexSession::new(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
    )?;
    let mut request = request.clone();
    request.sql_statement = Some(statement.into());
    prepare_workflow_in_session(
        &request,
        preparations,
        &session,
        &CancellationToken::default(),
        None,
    )
    .map(|(operation, _, normalized)| (operation, normalized))
}

/// Embedded callers use the same source resolver and SQL lowerer while retaining
/// their existing session. Native input handles never pass through JSON cells.
pub(crate) fn prepare_in_session(
    request: &PublicWorkflowRouteRequest,
    session: &shardloom_vortex::resident_session::ResidentVortexSession,
    inputs: impl FnOnce(
        &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<
            '_,
        >,
    ) -> Result<(), ShardLoomError>,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational, ShardLoomError> {
    prepare_in_session_with_reuse(request, session, inputs, cancellation)
        .map(|(operation, _)| operation)
}

/// Resolve reuse from the source admission that prepared the operation. A second
/// frontend parse must not decide which already-admitted provider can execute.
pub(crate) fn prepare_in_session_with_reuse(
    request: &PublicWorkflowRouteRequest,
    session: &shardloom_vortex::resident_session::ResidentVortexSession,
    inputs: impl FnOnce(
        &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<
            '_,
        >,
    ) -> Result<(), ShardLoomError>,
    cancellation: &CancellationToken,
) -> Result<(PreparedVortexRelational, bool), ShardLoomError> {
    prepare_sql_in_session(
        request,
        session,
        |_| Ok(()),
        inputs,
        cancellation,
        typed::BindingOptions::default(),
    )
    .map(|(operation, reusable, _)| (operation, reusable))
}

/// SQL fixtures may replace the source URI provider, never the declaration,
/// budgeting, dynamic binding, pruning, or preparation code under test.
#[cfg(test)]
pub(crate) fn prepare_sql_fixture(
    raw: &str,
    policy: shardloom_vortex::VortexLocalPrimitiveExecutionPolicy,
    session: &shardloom_vortex::resident_session::ResidentVortexSession,
    inputs: impl FnOnce(
        &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<
            '_,
        >,
    ) -> Result<(), ShardLoomError>,
    mut resolve_source: impl FnMut(
        &native_relational::ParsedRelationLeaf,
        Option<&shardloom_exec::live_memory::LiveMemoryPool>,
    ) -> Result<Vec<DatasetUri>, ShardLoomError>,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational, ShardLoomError> {
    let mut request = PublicWorkflowRouteRequest::new("sql".into());
    request.sql_statement = Some(raw.into());
    request.resources.memory_bytes = Some(policy.resource_envelope.memory_budget_bytes.to_string());
    request.resources.max_parallelism = Some(policy.max_parallelism.to_string());
    prepare_sql_in_session(
        &request,
        session,
        |_| Ok(()),
        inputs,
        cancellation,
        typed::BindingOptions {
            fixture: Some(&mut resolve_source),
            ..typed::BindingOptions::default()
        },
    )
    .map(|(operation, _, _)| operation)
}

pub(in crate::public_workflow_route) fn reserve_sql_parser(
    len: usize,
    session: &shardloom_vortex::resident_session::ResidentVortexSession,
) -> Result<shardloom_exec::live_memory::MemoryLease, ShardLoomError> {
    let bytes = len
        .checked_mul(1024)
        .and_then(|n| n.checked_add(65_536))
        .ok_or_else(|| failed("SQL parser metadata size overflow"))?;
    session.reserve_input_scratch(bytes as u64)
}

fn prepare_sql_in_session(
    request: &PublicWorkflowRouteRequest,
    session: &shardloom_vortex::resident_session::ResidentVortexSession,
    initialize: impl FnOnce(
        &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<(), ShardLoomError>,
    inputs: impl FnOnce(
        &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<
            '_,
        >,
    ) -> Result<(), ShardLoomError>,
    cancellation: &CancellationToken,
    options: typed::BindingOptions<'_, '_>,
) -> Result<(PreparedVortexRelational, bool, usize), ShardLoomError> {
    cancellation.check()?;
    let statement = request
        .sql_statement
        .as_ref()
        .ok_or_else(|| failed("complete SQL declaration is absent"))?;
    let mut metadata = reserve_sql_parser(statement.len(), session)?;
    let bytes = metadata.bytes();
    let declaration = statement.declaration()?;
    metadata.resize(bytes.max(declaration.metadata_bytes as u64))?;
    typed::prepare_native_with_sources_and_cache(
        declaration,
        request,
        session,
        (initialize, inputs),
        cancellation,
        metadata,
        options,
    )
}

/// Both command transports resolve the same registered memory inputs, file
/// cache and explicit primitive payloads under the admitted session.
pub(in crate::public_workflow_route) fn prepare_workflow_in_session(
    request: &PublicWorkflowRouteRequest,
    preparations: PublicSourcePreparations,
    session: &shardloom_vortex::resident_session::ResidentVortexSession,
    cancellation: &CancellationToken,
    cache: Option<SourceCacheFn<'_>>,
) -> Result<(PreparedVortexRelational, bool, usize), ShardLoomError> {
    cancellation.check()?;
    if super::super::uses_primitive_source_demand(request) {
        return typed::prepare_primitive_in_session_with_cache(
            request,
            preparations,
            session,
            cancellation,
            cache,
        );
    }
    prepare_sql_in_session(
        request,
        session,
        |_| Ok(()),
        |schemas| {
            register_memory_inputs(schemas, request, &mut |_, input, owner| {
                cancellation.check()?;
                let result = input.build(owner)?;
                cancellation.check()?;
                Ok(result)
            })
        },
        cancellation,
        typed::BindingOptions {
            preparations,
            cache,
            ..typed::BindingOptions::default()
        },
    )
}

/// Establish the input control owner before any source resolution. Dynamic SQL
/// resolves its source declarations before registering inputs, so initialization
/// inside the registration closure would miss compatibility preparation.
#[cfg(test)]
fn prepare_with_input_adapter(
    statement: &str,
    request: &PublicWorkflowRouteRequest,
    initialize: impl FnOnce(
        &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<(), ShardLoomError>,
    build: impl FnMut(
        &str,
        &crate::native_memory_input::MemoryInput,
        &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<
        shardloom_vortex::resident_memory_source::ResidentMemorySource,
        ShardLoomError,
    >,
    cancellation: &CancellationToken,
) -> Result<(PreparedVortexRelational, usize), ShardLoomError> {
    let mut request = request.clone();
    request.sql_statement = Some(statement.into());
    prepare_with_input_adapter_and_policies(
        &request,
        initialize,
        build,
        cancellation,
        shardloom_core::FloatPolicy::Strict,
        shardloom_core::RecursionLimit::default(),
    )
}

pub(super) fn prepare_with_input_adapter_and_policies(
    request: &PublicWorkflowRouteRequest,
    initialize: impl FnOnce(
        &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<(), ShardLoomError>,
    mut build: impl FnMut(
        &str,
        &crate::native_memory_input::MemoryInput,
        &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<
        shardloom_vortex::resident_memory_source::ResidentMemorySource,
        ShardLoomError,
    >,
    cancellation: &CancellationToken,
    float_policy: shardloom_core::FloatPolicy,
    recursion_limit: shardloom_core::RecursionLimit,
) -> Result<(PreparedVortexRelational, usize), ShardLoomError> {
    cancellation.check()?;
    let policy = native_vortex_materializing_policy(request)?;
    let session = shardloom_vortex::resident_session::ResidentVortexSession::new_with_policies(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
        float_policy,
        recursion_limit,
    )?;
    let (operation, _, normalized) = prepare_sql_in_session(
        request,
        &session,
        initialize,
        |schemas| {
            register_memory_inputs(schemas, request, &mut |uri, input, owner| {
                cancellation.check()?;
                let result = build(uri, input, owner)?;
                cancellation.check()?;
                Ok(result)
            })
        },
        cancellation,
        typed::BindingOptions::default(),
    )?;
    Ok((operation, normalized))
}

fn register_memory_inputs(
    schemas: &mut shardloom_vortex::local_primitives::prepared_relational::VortexRelationalPreparation<'_>,
    request: &PublicWorkflowRouteRequest,
    build: &mut impl FnMut(
        &str,
        &crate::native_memory_input::MemoryInput,
        &shardloom_vortex::resident_session::ResidentVortexSession,
    ) -> Result<
        shardloom_vortex::resident_memory_source::ResidentMemorySource,
        ShardLoomError,
    >,
) -> Result<(), ShardLoomError> {
    for (uri, binding) in request.source_bindings.iter() {
        if let Some(input) = &binding.memory_input {
            if binding.streams_batches() {
                schemas.register_batch_source(DatasetUri::new(uri)?, |session| {
                    build(uri, input, session)
                })?;
            } else {
                schemas.register_memory_source(DatasetUri::new(uri)?, |session| {
                    build(uri, input, session)
                })?;
            }
        }
    }
    Ok(())
}

fn validate_bound_sources(
    declaration: &NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
) -> Result<(), ShardLoomError> {
    if request.source_bindings.is_empty() {
        return Ok(());
    }
    let mut references = std::collections::BTreeSet::new();
    let mut memory_sources = 0;
    for leaf in declaration.sources.keys() {
        if leaf.memory_input.is_some() {
            memory_sources += 1;
            if request.source_bindings.contains_key(&leaf.reference) {
                return Err(failed(
                    "source declaration conflicts with an inline SQL input",
                ));
            }
        } else {
            let reference = declared_reference(leaf, request)?;
            if reference.len() > NATIVE_SOURCE_URI_BYTES {
                return Err(failed("source URI exceeds 16384 bytes"));
            }
            references.insert(reference);
            if references.len() > NATIVE_SOURCE_LIMIT {
                return Err(failed("SQL exceeds 128 source leaves"));
            }
        }
    }
    for (uri, binding) in request.source_bindings.iter() {
        if !references.contains(uri.as_str()) {
            return Err(failed(if declaration.standalone_sql {
                "source declaration is not referenced by the SQL statement"
            } else {
                "source declaration is not referenced by the native plan"
            }));
        }
        if binding.input_format == "memory" {
            validate_memory_source_uri(uri, binding.streams_batches())?;
            memory_sources += 1;
            if memory_sources > NATIVE_SOURCE_LIMIT {
                return Err(failed("memory inputs exceed 128 declared sources"));
            }
        }
        if request.input_uri.as_deref() == Some(uri.as_str())
            && (request
                .input_format
                .as_ref()
                .is_some_and(|format| format != &binding.input_format)
                || request
                    .source_schema
                    .as_ref()
                    .is_some_and(|schema| binding.source_schema.as_ref() != Some(schema)))
        {
            return Err(failed(
                "source declaration conflicts with the primary input format or schema",
            ));
        }
    }
    Ok(())
}

pub(super) fn declared_source_kinds(
    request: &PublicWorkflowRouteRequest,
) -> Result<crate::native::BoundSourceKinds, ShardLoomError> {
    let declaration = source_declaration(request)?;
    source_kinds(&declaration, request)
}

pub(in crate::public_workflow_route) fn source_kinds(
    declaration: &NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
) -> Result<crate::native::BoundSourceKinds, ShardLoomError> {
    validate_bound_sources(declaration, request)?;
    let mut kinds = crate::native::BoundSourceKinds::default();
    for leaf in declaration.sources.keys() {
        if leaf.memory_input.is_some() {
            kinds.memory = true;
            continue;
        }
        let raw = declared_reference(leaf, request)?;
        let format = declared_format(raw, request)
            .ok_or_else(|| failed("source format is not declared or recognized"))?;
        super::super::validate_source_materialization(request, format)?;
        match format {
            "memory" => kinds.memory = true,
            "vortex" => kinds.vortex = true,
            _ => kinds.compatibility = true,
        }
    }
    Ok(kinds)
}

/// Resolve only parsed, unquoted identifiers against explicit input contracts.
/// Quoted source paths and SQL values are never rewritten or rebound.
pub(in crate::public_workflow_route) fn declared_reference<'a>(
    leaf: &'a native_relational::ParsedRelationLeaf,
    request: &'a PublicWorkflowRouteRequest,
) -> Result<&'a str, ShardLoomError> {
    if !leaf.declared_identifier {
        return Ok(&leaf.reference);
    }
    let candidates = request
        .input_uri
        .as_deref()
        .into_iter()
        .chain(request.source_bindings.keys().map(String::as_str));
    crate::native::resolve_sql_identifier(&leaf.reference, candidates)
}

pub(in crate::public_workflow_route) fn declared_format<'a>(
    source: &str,
    request: &'a PublicWorkflowRouteRequest,
) -> Option<&'a str> {
    request
        .source_bindings
        .get(source)
        .map(|binding| binding.input_format.as_str())
        .or_else(|| {
            (request.input_uri.as_deref() == Some(source))
                .then_some(request.input_format.as_deref())
                .flatten()
        })
        .or_else(|| infer_input_format_from_ref(source))
}

/// File collections are rebound on each execution so adding, removing or
/// reordering a manifest entry cannot silently reuse an earlier declaration.
pub(crate) fn has_file_collection(
    request: &PublicWorkflowRouteRequest,
    memory: &shardloom_exec::live_memory::LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<bool, ShardLoomError> {
    cancellation.check()?;
    let declaration = source_declaration(request)?;
    validate_bound_sources(&declaration, request)?;
    for leaf in declaration.sources.keys() {
        if leaf.memory_input.is_some() {
            continue;
        }
        let raw = declared_reference(leaf, request)?;
        if declared_format(raw, request) == Some("vortex")
            && super::super::input_binding::is_collection(raw, memory, cancellation)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Default)]
struct Sources {
    bound: BTreeMap<String, native_relational::ResolvedSource>,
    metadata: Option<shardloom_exec::live_memory::MemoryLease>,
    normalized: usize,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    text_projection: Option<(
        shardloom_vortex::resident_session::ResidentVortexSession,
        Option<std::collections::BTreeSet<String>>,
    )>,
    has_collections: bool,
    cancellation: CancellationToken,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    float_policy: shardloom_core::FloatPolicy,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    local: Vec<(
        DatasetUri,
        std::sync::Arc<shardloom_vortex::universal_format_io::demanded::LocalColumnarSource>,
    )>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    preparations:
        Vec<std::sync::Arc<shardloom_vortex::prepared_source_binding::LocalPreparationIdentity>>,
}

impl Sources {
    fn resolve(
        &mut self,
        leaf: &native_relational::ParsedRelationLeaf,
        request: &PublicWorkflowRouteRequest,
        memory: &shardloom_exec::live_memory::LiveMemoryPool,
        binding: Option<&NativeVortexInputBinding>,
    ) -> Result<native_relational::ResolvedSource, ShardLoomError> {
        self.cancellation.check()?;
        let raw = declared_reference(leaf, request)?;
        if let Some(source) = self.bound.get(raw) {
            return Ok(source.clone());
        }
        if self.bound.len() >= NATIVE_SOURCE_LIMIT {
            return Err(failed("SQL exceeds 128 source leaves"));
        }
        let format = declared_format(raw, request)
            .ok_or_else(|| failed("source format is not declared or recognized"))?;
        super::super::validate_source_materialization(request, format)?;
        let source = if format == "vortex" {
            // A facade may already own the listing used for its evidence.
            // Consume that same snapshot exactly once, under the same grant.
            let listing;
            let binding = if let Some(binding) = binding {
                if Some(raw) != request.input_uri.as_deref() {
                    return Err(failed("primitive binding belongs to another source"));
                }
                binding
            } else {
                listing = native_vortex_input_binding_for_uri(raw, memory, &self.cancellation)?;
                &listing
            };
            self.has_collections |= binding.mode != "single_file";
            self.reserve_metadata(
                memory,
                source_metadata_bytes(raw, binding.sources.iter().map(String::as_str))?,
            )?;
            let parsed = binding
                .sources
                .iter()
                .cloned()
                .map(DatasetUri::new)
                .collect::<Result<Vec<_>, _>>()?;
            native_relational::ResolvedSource::new(parsed, binding.mode == "single_file")
        } else if format == "memory" {
            self.reserve_metadata(memory, source_metadata_bytes(raw, std::iter::once(raw))?)?;
            native_relational::ResolvedSource::new(vec![DatasetUri::new(raw)?], false)
        } else {
            let uri = self.prepare_compatibility(raw, format, request, Some(memory))?;
            self.reserve_metadata(
                memory,
                source_metadata_bytes(raw, std::iter::once(uri.as_str()))?,
            )?;
            native_relational::ResolvedSource::new(vec![uri], false)
        };
        self.cancellation.check()?;
        // The declaration limit above counts logical leaves. One native
        // collection can own more files, each admitted under the same pool.
        self.bound.insert(raw.to_owned(), source.clone());
        Ok(source)
    }

    fn reserve_metadata(
        &mut self,
        memory: &shardloom_exec::live_memory::LiveMemoryPool,
        bytes: u64,
    ) -> Result<(), ShardLoomError> {
        if self.metadata.is_none() {
            self.metadata = Some(memory.reserve(0)?);
        }
        let lease = self.metadata.as_mut().expect("metadata owner initialized");
        lease.resize(
            lease
                .bytes()
                .checked_add(bytes)
                .ok_or_else(|| failed("source metadata overflow"))?,
        )
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn prepare_compatibility(
        &mut self,
        source: &str,
        format: &str,
        request: &PublicWorkflowRouteRequest,
        memory: Option<&shardloom_exec::live_memory::LiveMemoryPool>,
    ) -> Result<DatasetUri, ShardLoomError> {
        let schema = request
            .source_bindings
            .get(source)
            .and_then(|binding| binding.source_schema.as_deref())
            .or_else(|| {
                (request.input_uri.as_deref() == Some(source))
                    .then_some(request.source_schema.as_deref())
                    .flatten()
            });
        if matches!(format, "iceberg" | "delta" | "hudi") {
            if schema.is_some() || request.execution_policy == "prepare_once" {
                return Err(failed(
                    "local tables use authoritative snapshot schemas and direct read-only queries; schema hints and prepare_once are not admitted",
                ));
            }
            return self.prepare_table(source, format, request, memory);
        }
        validate_file_schema(format, schema.is_some())?;
        if super::super::is_local_file_format(format) && request.execution_policy != "prepare_once"
        {
            let memory =
                memory.ok_or_else(|| failed("source metadata requires the native owner"))?;
            let fingerprint =
                super::super::sql_local_source_runtime::source_content_fingerprint_requested(
                    request.source_fingerprint_policy.as_deref(),
                )?;
            let uri = DatasetUri::new(source)?;
            let descriptor = if matches!(format, "csv" | "tsv" | "json" | "jsonl" | "ndjson") {
                super::super::sql_local_source_runtime::direct_text::admit(
                    Path::new(source),
                    format,
                    schema,
                    fingerprint,
                    memory,
                    &self.cancellation,
                    self.text_projection.take().as_ref(),
                )?
            } else {
                shardloom_vortex::universal_format_io::demanded::LocalColumnarSource::admit_with_content_fingerprint(
                    Path::new(source),
                    format,
                    fingerprint,
                    memory,
                    &self.cancellation,
                )?
            };
            self.local.push((uri.clone(), descriptor));
            self.normalized += 1;
            return Ok(uri);
        }
        if request.execution_policy != "prepare_once" {
            return Err(failed(
                "ordinary queries require an admitted direct source format",
            ));
        }
        let mut target = auto_prepared_vortex_target_path_with_schema(source, format, schema);
        if self.float_policy != shardloom_core::FloatPolicy::Strict {
            target.set_extension("extended.vortex");
        }
        let resources = public_workflow_effective_resource_envelope(request)?;
        let preparation = prepare_local_source_for_public_workflow_with_float_policy(
            source,
            format,
            &target,
            false,
            resources,
            memory,
            request.source_fingerprint_policy.as_deref(),
            schema,
            &self.cancellation,
            self.float_policy,
        )
        .map_err(|error| match error {
            PreparationFacadeError::Runtime(error) => error,
            PreparationFacadeError::FeatureGated => {
                failed("compatibility preparation is feature gated")
            }
        })?;
        self.preparations.push(
            preparation
                .identity
                .ok_or_else(|| failed("preparation source generation proof is absent"))?,
        );
        self.normalized += 1;
        DatasetUri::new(preparation.target_path.to_string_lossy().into_owned())
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn prepare_table(
        &mut self,
        source: &str,
        format: &str,
        request: &PublicWorkflowRouteRequest,
        memory: Option<&shardloom_exec::live_memory::LiveMemoryPool>,
    ) -> Result<DatasetUri, ShardLoomError> {
        let selection = request
            .source_bindings
            .get(source)
            .and_then(|binding| binding.table_snapshot.as_ref())
            .map(crate::public_workflow_route::PublicTableSnapshot::to_selection)
            .unwrap_or_default();
        let memory =
            memory.ok_or_else(|| failed("table source metadata requires the native owner"))?;
        let fingerprint =
            super::super::sql_local_source_runtime::source_content_fingerprint_requested(
                request.source_fingerprint_policy.as_deref(),
            )?;
        let descriptor =
            shardloom_vortex::universal_format_io::demanded::LocalColumnarSource::admit_table(
                Path::new(source),
                format,
                &selection,
                fingerprint,
                memory,
                &self.cancellation,
            )?;
        let uri = DatasetUri::new(source)?;
        self.local.push((uri.clone(), descriptor));
        self.normalized += 1;
        Ok(uri)
    }

    #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
    #[allow(clippy::unused_self)]
    fn prepare_compatibility(
        &mut self,
        _source: &str,
        _format: &str,
        _request: &PublicWorkflowRouteRequest,
        _memory: Option<&shardloom_exec::live_memory::LiveMemoryPool>,
    ) -> Result<DatasetUri, ShardLoomError> {
        Err(failed(
            "compatibility normalization requires vortex-write and universal-format-io",
        ))
    }
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(in crate::public_workflow_route) fn validate_file_schema(
    format: &str,
    supplied: bool,
) -> Result<(), ShardLoomError> {
    if supplied && matches!(format, "vortex" | "parquet" | "arrow-ipc" | "avro" | "orc") {
        return Err(failed(
            "columnar sources use their embedded schema evidence; source schema hints apply only to local text adapters",
        ));
    }
    Ok(())
}

// Cover the resolver's cache, returned URI copies and the temporary lowering
// declaration until the prepared plan retains its own metadata reservation.
pub(in crate::public_workflow_route) fn source_metadata_bytes<'a>(
    reference: &str,
    mut sources: impl Iterator<Item = &'a str>,
) -> Result<u64, ShardLoomError> {
    let bytes = sources
        .try_fold(reference.len(), |sum, source| {
            sum.checked_add(source.len())
                .and_then(|n| n.checked_add(std::mem::size_of::<DatasetUri>()))
        })
        .and_then(|n| n.checked_mul(8))
        .and_then(|n| n.checked_add(4096))
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| failed("source metadata overflow"))?;
    Ok(bytes)
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native SQL source preparation: {message}; no fallback execution was attempted"
    ))
}

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io", unix))]
#[path = "public_relational_source_demand_tests.rs"]
mod source_demand_tests;

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io", unix))]
#[path = "public_relational_format_demand_tests.rs"]
mod format_demand_tests;

#[cfg(all(test, feature = "vortex-write", feature = "universal-format-io", unix))]
#[path = "public_relational_dataset_tests.rs"]
mod dataset_tests;

#[cfg(test)]
mod tests {
    use super::super::super::PublicSourceBinding;
    use super::*;

    #[test]
    fn declared_source_shorthand_binds_once_and_preserves_the_original_statement() {
        use super::super::super::{CommandStatus, plan_public_workflow_route, route_fields};
        use native_relational::SQL_BIND_COUNT;
        for extension in ["vortex", "parquet", "csv"] {
            let file = format!("missing/file-with-a-different-name.{extension}");
            let sql = "SELECT COUNT(*) FROM events WHERE label = 'events'";
            let before = SQL_BIND_COUNT.get();
            let request = PublicWorkflowRouteRequest::parse(
                [
                    "sql",
                    "--sql",
                    sql,
                    "--input",
                    &file,
                    "--request",
                    "collect",
                    "--bounded",
                    "true",
                ]
                .into_iter()
                .map(str::to_owned),
            )
            .unwrap();
            let plan = plan_public_workflow_route(&request);
            assert_eq!(plan.status, CommandStatus::Success, "{extension}");
            let _ = route_fields(&request, &plan);
            let statement = request.sql_statement.as_ref().unwrap();
            let declaration = statement.declaration().unwrap();
            assert_eq!(SQL_BIND_COUNT.get() - before, 1, "{extension}");
            assert_eq!(request.sql_statement.as_deref(), Some(sql));
            assert_eq!(declaration.source_references().collect::<Vec<_>>(), [file]);
        }
    }

    #[test]
    fn explicit_identifiers_share_physical_keys_without_merging_literals_or_ctes() {
        use native_relational::SQL_BIND_COUNT;
        let file = "missing/events.csv";
        let inputs = serde_json::json!({file: {"input_format":"csv"}}).to_string();
        for sql in [
            "SELECT id FROM Events",
            "SELECT id FROM events WHERE id IN (SELECT id FROM EVENTS)",
            "SELECT id FROM events UNION ALL SELECT id FROM 'missing/events.csv'",
            "SELECT id FROM (SELECT id FROM Events) AS nested",
        ] {
            let before = SQL_BIND_COUNT.get();
            let request = PublicWorkflowRouteRequest::parse(
                [
                    "sql",
                    "--source-bindings",
                    &inputs,
                    "--sql",
                    sql,
                    "--bounded",
                    "true",
                ]
                .into_iter()
                .map(str::to_owned),
            )
            .unwrap();
            let declaration = request
                .sql_statement
                .as_ref()
                .unwrap()
                .declaration()
                .unwrap();
            assert_eq!(
                declaration.source_references().collect::<Vec<_>>(),
                [file],
                "{sql}"
            );
            let repeated = sql.contains(" IN ") || sql.contains(" UNION ");
            assert_eq!(
                declaration.declaration_fields()["repeated_source_count"],
                if repeated { "1" } else { "0" }
            );
            assert!(declared_source_kinds(&request).unwrap().compatibility);
            assert_eq!(SQL_BIND_COUNT.get() - before, 1);
        }
        for sql in [
            "SELECT id FROM 'events'",
            "WITH events AS (SELECT 7 AS id) SELECT id FROM events",
        ] {
            let request = PublicWorkflowRouteRequest::parse(
                [
                    "sql",
                    "--source-bindings",
                    &inputs,
                    "--sql",
                    sql,
                    "--bounded",
                    "true",
                ]
                .into_iter()
                .map(str::to_owned),
            );
            assert!(
                request.is_err() || declared_source_kinds(&request.unwrap()).is_err(),
                "{sql}"
            );
        }
    }

    #[test]
    fn exact_source_names_survive_route_evidence_and_resolution() {
        use super::super::super::{native_vortex_plan_source_count, plan_public_workflow_route};
        let inputs = r#"{
            "memory://rows":{"input_format":"memory","memory_input":{"kind":"range","start":1,"end":2,"step":1,"column":"n"}},
            "memory://rows/":{"input_format":"memory","memory_input":{"kind":"range","start":5,"end":6,"step":1,"column":"n"}}
        }"#;
        let sql = "SELECT n FROM 'memory://rows' UNION ALL SELECT n FROM 'memory://rows/'";
        let mut request = PublicWorkflowRouteRequest::parse(
            [
                "sql",
                "--sql",
                sql,
                "--request",
                "collect",
                "--bounded",
                "true",
                "--source-bindings",
                inputs,
            ]
            .into_iter()
            .map(str::to_owned),
        )
        .unwrap();
        request.resources.memory_bytes = Some((64_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        assert!(declared_source_kinds(&request).unwrap().memory);
        let statement = request.sql_statement.as_ref().unwrap();
        assert_eq!(statement.source_count().unwrap(), 2);
        let plan = plan_public_workflow_route(&request);
        assert_eq!(
            plan.route_id(),
            "native_vortex_relational_collect",
            "{plan:?}"
        );
        assert_eq!(native_vortex_plan_source_count(&request, &plan), 2);
        let session =
            shardloom_vortex::resident_session::ResidentVortexSession::new(64 << 20, 1).unwrap();
        let token = CancellationToken::default();
        let (operation, _, _) = prepare_workflow_in_session(
            &request,
            PublicSourcePreparations::default(),
            &session,
            &token,
            None,
        )
        .unwrap();
        let result = operation.collect_jsonl(&token).unwrap();
        assert_eq!(result.result_jsonl.value(), "{\"n\":1}\n{\"n\":5}\n");
        request.sql_statement = Some("SELECT n FROM 'memory://rows'".into());
        let error = declared_source_kinds(&request).unwrap_err();
        assert!(error.to_string().contains("not referenced"), "{error}");
    }

    #[test]
    fn one_binding_survives_route_evidence_and_fresh_execution_owners() {
        use super::super::super::{
            CommandStatus, native_vortex_plan_source_count, plan_public_workflow_route,
            route_fields,
        };
        use native_relational::SQL_BIND_COUNT;
        let before = SQL_BIND_COUNT.get();
        let sql = "SELECT n + 1 AS value FROM 'memory://rows' ORDER BY n LIMIT 2";
        let mut request = PublicWorkflowRouteRequest::parse(
            ["sql", "--sql", sql, "--request", "collect", "--source-bindings",
            r#"{"memory://rows":{"input_format":"memory","memory_input":{"kind":"range","start":1,"end":5,"step":1,"column":"n"}}}"#]
                .into_iter().map(str::to_owned)
        ).unwrap();
        request.resources.memory_bytes = Some((64_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        let statement = request.sql_statement.as_ref().unwrap();
        let bound = statement.declaration().unwrap();
        let calls = SQL_BIND_COUNT.get();
        assert_eq!(calls, before + 1);
        for start in [1, 10] {
            let mut effective = request.clone();
            effective.source_bindings = super::super::super::parse_public_source_bindings(
                &serde_json::json!({"memory://rows":{"input_format":"memory","memory_input":{
                    "kind":"range","start":start,"end":start+4,"step":1,"column":"n"}}})
                .to_string(),
            )
            .unwrap();
            let copy = effective.sql_statement.as_ref().unwrap();
            assert!(std::ptr::eq(bound, copy.declaration().unwrap()));
            let plan = plan_public_workflow_route(&effective);
            assert_eq!(plan.status, CommandStatus::Success);
            assert_eq!(plan.route_id(), "native_vortex_relational_collect");
            assert_eq!(native_vortex_plan_source_count(&effective, &plan), 1);
            let _ = route_fields(&effective, &plan);
            let session =
                shardloom_vortex::resident_session::ResidentVortexSession::new(64 << 20, 1)
                    .unwrap();
            let (operation, _, _) = prepare_workflow_in_session(
                &effective,
                PublicSourcePreparations::default(),
                &session,
                &CancellationToken::default(),
                None,
            )
            .unwrap();
            let result = operation
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                result.result_jsonl.value(),
                &format!("{{\"value\":{}}}\n{{\"value\":{}}}\n", start + 1, start + 2)
            );
            assert_eq!(SQL_BIND_COUNT.get(), calls);
        }
        let identity = statement.identity();
        assert_eq!(&identity, statement);
        assert!(!std::ptr::eq(bound, identity.declaration().unwrap()));
        assert_eq!(SQL_BIND_COUNT.get(), calls + 1);
        assert_eq!(request.sql_statement.as_deref(), Some(sql));
    }

    #[test]
    fn a_new_statement_cannot_reuse_stale_bindings_or_advance_a_stream() {
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.resources.memory_bytes = Some((8_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        request.bounded = true;
        request.input_uri = Some("first.vortex".into());
        request.input_format = Some("vortex".into());
        request.source_bindings_mut().insert(
            "first.vortex".into(),
            PublicSourceBinding {
                input_format: "vortex".into(),
                source_schema: None,
                table_snapshot: None,
                memory_input: None,
            },
        );
        request.sql_statement = Some("SELECT v FROM 'first.vortex'".into());
        assert!(declared_source_kinds(&request).unwrap().vortex);
        request.sql_statement = Some("SELECT v FROM 'second.vortex'".into());
        let error = prepare_with_input_adapter_and_policies(
            &request,
            |_| panic!("a stale source contract must fail before stream initialization"),
            |_, _, _| panic!("rejected declaration cannot demand a row"),
            &CancellationToken::default(),
            shardloom_core::FloatPolicy::Strict,
            shardloom_core::RecursionLimit::default(),
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains("not referenced"), "{error}");
    }

    #[test]
    fn batch_preparation_cancellation_precedes_static_and_dynamic_source_resolution() {
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.resources.memory_bytes = Some((8_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        request.input_uri = Some("/missing/batch-source-cancel.csv".into());
        request.input_format = Some("csv".into());
        request.source_schema = Some("value:int64".into());
        request.bounded = true;
        for statement in [
            "SELECT value FROM '/missing/batch-source-cancel.csv'",
            r#"SELECT * FROM PIVOT((SELECT value AS entity,'a' AS category,value AS amount FROM '/missing/batch-source-cancel.csv'), '{"index":"entity","columns":"category","values":"amount","aggregate":"sum"}') AS p"#,
        ] {
            for already_cancelled in [false, true] {
                let token = CancellationToken::default();
                if already_cancelled {
                    token.cancel();
                }
                let mut initialized = false;
                let mut memory = None;
                let error = prepare_with_input_adapter(
                    statement,
                    &request,
                    |session| {
                        initialized = true;
                        memory = Some(session.shared_memory_pool());
                        token.cancel();
                        Ok(())
                    },
                    |_, _, _| panic!("cancelled preparation must not demand producer input"),
                    &token,
                )
                .err()
                .expect("cancel before opening or preparing an absent compatibility source");
                assert!(error.to_string().contains("cancelled"), "{error}");
                assert_eq!(initialized, !already_cancelled);
                if let Some(memory) = memory {
                    assert_eq!(memory.snapshot().reserved_bytes, 0);
                }
            }
        }
    }

    #[test]
    fn batch_preparation_releases_built_input_when_the_producer_cancels() {
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.resources.memory_bytes = Some((8_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        request.input_uri = Some("memory://cancel-built".into());
        request.input_format = Some("memory".into());
        request.bounded = true;
        request.source_bindings = super::super::super::parse_public_source_bindings(
            &serde_json::json!({"memory://cancel-built":{"input_format":"memory","memory_input":{"kind":"range","start":1,"end":4,"step":1,"column":"n"}}}).to_string(),
        ).unwrap();
        let token = CancellationToken::default();
        let mut memory = None;
        let mut builds = 0;
        let error = prepare_with_input_adapter(
            "SELECT n FROM 'memory://cancel-built'",
            &request,
            |session| {
                memory = Some(session.shared_memory_pool());
                Ok(())
            },
            |_, input, session| {
                builds += 1;
                let built = input.build(session)?;
                token.cancel();
                Ok(built)
            },
            &token,
        )
        .err()
        .expect("a producer cancellation must not publish the prepared plan");
        assert!(error.to_string().contains("cancelled"), "{error}");
        assert_eq!(builds, 1);
        assert_eq!(memory.unwrap().snapshot().reserved_bytes, 0);
    }

    #[test]
    fn native_source_resolution_observes_cancellation_after_input_registration() {
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.resources.memory_bytes = Some((8_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        request.input_uri = Some("/missing/native-source-cancel.csv".into());
        request.input_format = Some("csv".into());
        request.source_schema = Some("value:int64".into());
        request.bounded = true;
        let session =
            shardloom_vortex::resident_session::ResidentVortexSession::new(8 << 20, 1).unwrap();
        let retained = session.shared_memory_pool().reserve(17).unwrap();
        let token = CancellationToken::default();
        request.sql_statement =
            Some("SELECT value FROM '/missing/native-source-cancel.csv'".into());
        let error = prepare_in_session(
            &request,
            &session,
            |_| {
                token.cancel();
                Ok(())
            },
            &token,
        )
        .err()
        .expect("cancel before source resolution");
        assert!(error.to_string().contains("cancelled"), "{error}");
        assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 17);
        drop(retained);
        assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    #[test]
    #[allow(clippy::too_many_lines)]
    fn compatibility_preparation_competes_with_retained_native_inputs() {
        use shardloom_exec::compute_pool::CancellationToken;
        let fixture = crate::test_dir::TestDir::new("shared-prepare");
        let source = fixture.join("input.csv");
        std::fs::write(&source, "value\n1\n2\n").unwrap();
        let source_uri = source.to_str().unwrap();
        let target =
            auto_prepared_vortex_target_path_with_schema(source_uri, "csv", Some("value:int64"));
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.execution_policy = "prepare_once".into();
        request.resources.memory_bytes = Some((8_u64 << 20).to_string());
        request.resources.max_parallelism = Some("1".into());
        request.input_uri = Some("memory://held".into());
        request.input_format = Some("memory".into());
        request.bounded = true;
        request.source_bindings = super::super::super::parse_public_source_bindings(&serde_json::json!({
            "memory://held":{"input_format":"memory","memory_input":{"kind":"range","start":1,"end":2,"step":1,"column":"n"}},
            source_uri:{"input_format":"csv","source_schema":"value:int64"},
        }).to_string()).unwrap();
        let sql = format!(
            "SELECT r.n AS n,c.value AS value FROM 'memory://held' AS r JOIN '{source_uri}' AS c ON r.n = c.value"
        );
        request.sql_statement = Some(sql.clone().into());
        let mut retained = None;
        let mut shared_memory = None;
        let error = prepare_with_input_adapter(
            &sql,
            &request,
            |session| {
                retained = Some(session.reserve_input_scratch(7 << 20)?);
                shared_memory = Some(session.shared_memory_pool());
                Ok(())
            },
            |_, input, session| input.build(session),
            &CancellationToken::default(),
        )
        .err()
        .expect("retained native state must reduce available preparation memory");
        assert!(
            error.to_string().contains("memory reservation denied"),
            "{error}"
        );
        assert!(!target.exists());
        let memory = shared_memory.unwrap();
        assert_eq!(
            memory.snapshot().reserved_bytes,
            retained.as_ref().unwrap().bytes()
        );
        drop(retained);
        assert_eq!(memory.snapshot().reserved_bytes, 0);

        let (operation, normalized) =
            prepare_workflow(&sql, &request, PublicSourcePreparations::default()).unwrap();
        assert_eq!(normalized, 2);
        assert_eq!(operation.snapshot().memory.limit_bytes, 8 << 20);
        let result = operation
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(result.result_jsonl.value(), "{\"n\":1,\"value\":1}\n");
        assert!(
            !result
                .execution
                .native_io_certificate
                .source_capability_report
                .fallback_attempted
        );
        assert!(target.exists());
        let mut fields = Vec::new();
        super::super::append_execution(
            &mut fields,
            &result.execution,
            super::super::HandleUse::ONCE,
        );
        let evidence = fields
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            evidence["execution_resource_declared_memory_bytes"],
            (8_u64 << 20).to_string()
        );
        assert_eq!(
            evidence["execution_resource_declared_memory_gb"],
            "unavailable"
        );
        assert_eq!(
            evidence["execution_resource_memory_origin"],
            "execution_call"
        );
        assert_eq!(
            evidence["execution_resource_admitted_memory_bytes"],
            (8_u64 << 20).to_string()
        );
        assert_eq!(evidence["execution_resource_admitted_max_parallelism"], "1");
        assert_eq!(
            evidence["execution_resource_observed_native_peak_reserved_bytes"],
            result
                .execution
                .runtime
                .memory
                .peak_reserved_bytes
                .to_string()
        );
        assert!(
            evidence["execution_resource_memory_observation_scope"]
                .contains("session_pool_lifetime")
        );
        assert_eq!(
            evidence["execution_resource_observed_peak_active_lanes"],
            "unavailable"
        );
        assert_eq!(
            evidence["execution_resource_whole_process_memory_limit_enforced"],
            "false"
        );
    }

    #[test]
    fn native_streaming_join_source_admission_allows_resident_on_either_side() {
        use crate::native_memory_input::{MemoryInput, MemoryRow};
        use shardloom_exec::compute_pool::CancellationToken;
        let streaming =
            serde_json::json!({"kind":"batches","schema":[["n","int64"]],"streaming":true});
        for stream_right in [false, true] {
            let mut request = PublicWorkflowRouteRequest::new("sql".into());
            request.resources.memory_gb = Some("4".into());
            request.resources.max_parallelism = Some("2".into());
            request.input_uri = Some("memory://stream".into());
            request.input_format = Some("memory".into());
            request.bounded = true;
            request.source_bindings = super::super::super::parse_public_source_bindings(&serde_json::json!({
                "memory://stream":{"input_format":"memory","memory_input":streaming},
                "memory://ordinary":{"input_format":"memory","memory_input":{"kind":"range","start":1,"end":4,"step":1,"column":"n"}},
            }).to_string()).unwrap();
            let (left, right) = if stream_right {
                ("memory://ordinary", "memory://stream")
            } else {
                ("memory://stream", "memory://ordinary")
            };
            let sql = format!(
                "SELECT a.n AS left_n, b.n AS right_n FROM '{left}' AS a FULL JOIN '{right}' AS b ON a.n = b.n"
            );
            request.sql_statement = Some(sql.clone().into());
            let (operation, normalized) = prepare_with_input_adapter(
                &sql,
                &request,
                |_| Ok(()),
                |_, input, session| {
                    if let MemoryInput::Batches { schema, .. } = input {
                        crate::native_memory_rows::build_batch(schema, &[], session)
                    } else {
                        input.build(session)
                    }
                },
                &CancellationToken::default(),
            )
            .unwrap();
            assert_eq!(normalized, 2);
            let MemoryInput::Batches { schema, .. } = request.source_bindings["memory://stream"]
                .memory_input
                .as_ref()
                .unwrap()
            else {
                unreachable!()
            };
            let mut calls = 0;
            let mut producer =
                |session: &shardloom_vortex::resident_session::ResidentVortexSession| {
                    calls += 1;
                    if calls == 1 {
                        crate::native_memory_rows::build_batch(
                            schema,
                            &[MemoryRow(vec![Some("2".into())]), MemoryRow(vec![None])],
                            session,
                        )
                        .map(Some)
                    } else {
                        assert_eq!(calls, 2);
                        Ok(None)
                    }
                };
            let result = operation
                .with_batch_input(&mut producer)
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let expected = if stream_right {
                "{\"left_n\":1,\"right_n\":null}\n{\"left_n\":2,\"right_n\":2}\n{\"left_n\":3,\"right_n\":null}\n{\"left_n\":null,\"right_n\":null}\n"
            } else {
                "{\"left_n\":2,\"right_n\":2}\n{\"left_n\":null,\"right_n\":null}\n{\"left_n\":null,\"right_n\":1}\n{\"left_n\":null,\"right_n\":3}\n"
            };
            assert_eq!(result.result_jsonl.value(), expected);
            assert_eq!(calls, 2);
            assert_eq!(result.execution.input.as_ref().unwrap().rows, 2);
            assert_eq!(result.execution.prepared_sources, 2);
        }
    }

    #[test]
    fn native_streaming_join_source_admission_allows_multiple_and_resident_producers() {
        use crate::native_memory_input::{MemoryInput, MemoryRow};
        let streaming =
            serde_json::json!({"kind":"batches","schema":[["n","int64"]],"streaming":true});
        for second_streams in [false, true] {
            let mut request = PublicWorkflowRouteRequest::new("sql".into());
            request.resources.memory_gb = Some("4".into());
            request.resources.max_parallelism = Some("2".into());
            request.input_uri = Some("memory://stream".into());
            request.input_format = Some("memory".into());
            request.bounded = true;
            request.source_bindings = super::super::super::parse_public_source_bindings(&serde_json::json!({
                "memory://stream":{"input_format":"memory","memory_input":streaming},
                "memory://other":{"input_format":"memory","memory_input":{"kind":"batches","schema":[["n","int64"]],"streaming":second_streams}},
            }).to_string()).unwrap();
            let sql = "SELECT a.n AS a,b.n AS b FROM 'memory://stream' AS a CROSS JOIN 'memory://other' AS b";
            request.sql_statement = Some(sql.into());
            let mut calls = 0;
            let (operation, normalized) = prepare_with_input_adapter(
                sql,
                &request,
                |_| Ok(()),
                |_, input, session| {
                    calls += 1;
                    let MemoryInput::Batches { schema, streaming } = input else {
                        unreachable!()
                    };
                    if *streaming {
                        crate::native_memory_rows::build_batch(schema, &[], session)
                    } else {
                        crate::native_memory_rows::build(
                            schema,
                            &[MemoryRow(vec![Some("2".into())])],
                            session,
                        )
                    }
                },
                &CancellationToken::default(),
            )
            .unwrap();
            assert_eq!(normalized, 2);
            assert_eq!(calls, 2);
            let mut demands = [0_u64; 2];
            let mut producer = |uri: &DatasetUri, ordinal: u64, session: &shardloom_vortex::resident_session::ResidentVortexSession| {
                let index = usize::from(uri.as_str() == "memory://other");
                assert_eq!(demands[index], ordinal);
                demands[index] += 1;
                if ordinal == 1 { return Ok(None); }
                let MemoryInput::Batches { schema, streaming } = request.source_bindings[uri.as_str()]
                    .memory_input.as_ref().unwrap() else { unreachable!() };
                assert!(*streaming);
                crate::native_memory_rows::build_batch(schema, &[MemoryRow(vec![Some((index + 1).to_string())])], session).map(Some)
            };
            let result = operation
                .with_batch_inputs(&mut producer)
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(result.result_jsonl.value(), "{\"a\":1,\"b\":2}\n");
            assert_eq!(demands, [2, if second_streams { 2 } else { 0 }]);
            assert_eq!(result.execution.prepared_sources, 2);
            assert_eq!(
                result.execution.input.as_ref().unwrap().sources,
                if second_streams { 2 } else { 1 }
            );
            assert!(result.execution.native_io_certificate.is_certified());
        }
    }

    #[test]
    fn native_memory_input_declarations_use_complete_shared_sql() {
        for declaration in [
            serde_json::json!({"kind":"rows","schema":[["n","int64"]],"rows":[["1"],["3"],["2"]]}),
            serde_json::json!({"kind":"range","start":1,"end":4,"step":1,"column":"n"}),
        ] {
            let mut request = PublicWorkflowRouteRequest::new("sql".into());
            request.resources.memory_gb = Some("4".into());
            request.resources.max_parallelism = Some("2".into());
            request.input_uri = Some("memory://rows".into());
            request.input_format = Some("memory".into());
            request.bounded = true;
            request.source_bindings = super::super::super::parse_public_source_bindings(
                &serde_json::json!({"memory://rows":{"input_format":"memory","memory_input":declaration}}).to_string(),
            ).unwrap();
            let sql = "SELECT n * 2 AS doubled FROM 'memory://rows' WHERE n > 1 ORDER BY doubled DESC LIMIT 2";
            request.sql_statement = Some(sql.into());
            assert!(!declared_source_kinds(&request).unwrap().compatibility);
            let (operation, normalized) =
                prepare_workflow(sql, &request, PublicSourcePreparations::default()).unwrap();
            assert_eq!(normalized, 1);
            for _ in 0..2 {
                let result = operation
                    .collect_jsonl(&shardloom_exec::compute_pool::CancellationToken::default())
                    .unwrap();
                assert_eq!(
                    result.result_jsonl.value(),
                    "{\"doubled\":6}\n{\"doubled\":4}\n"
                );
                assert_eq!(result.execution.runtime.prepared_source_opens, 0);
            }
        }
    }

    #[test]
    fn native_relational_declared_identifiers_resolve_inertly_across_nested_sources() {
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.input_uri = Some("missing/cargo.vortex".into());
        request.input_format = Some("vortex".into());
        request.source_bindings_mut().insert(
            "missing/cargo.vortex".into(),
            PublicSourceBinding {
                input_format: "vortex".into(),
                source_schema: None,
                table_snapshot: None,
                memory_input: None,
            },
        );
        let sql = "SELECT cargo_id FROM (SELECT cargo_id FROM cargo LIMIT 2) AS q WHERE cargo_id IN (SELECT cargo_id FROM cargo)";
        request.sql_statement = Some(sql.into());
        assert!(!declared_source_kinds(&request).unwrap().compatibility);
        let leaves = native_relational::source_leaves(sql).unwrap();
        assert_eq!(leaves.len(), 1);
        assert_eq!(
            declared_reference(leaves.first().unwrap(), &request).unwrap(),
            "missing/cargo.vortex"
        );

        let quoted = "SELECT * FROM (SELECT cargo_id FROM 'cargo') AS q";
        request.sql_statement = Some(quoted.into());
        assert!(
            declared_source_kinds(&request)
                .unwrap_err()
                .to_string()
                .contains("not referenced")
        );
        let literal = native_relational::source_leaves(quoted).unwrap();
        assert!(!literal.first().unwrap().declared_identifier);
        assert_eq!(
            declared_reference(literal.first().unwrap(), &request).unwrap(),
            "cargo"
        );

        request.source_bindings_mut().insert(
            "another/cargo.csv".into(),
            PublicSourceBinding {
                input_format: "csv".into(),
                source_schema: Some("cargo_id:utf8".into()),
                table_snapshot: None,
                memory_input: None,
            },
        );
        request.sql_statement = Some(sql.into());
        assert!(
            declared_source_kinds(&request)
                .unwrap_err()
                .to_string()
                .contains("ambiguous")
        );
        let exact = "SELECT * FROM (SELECT cargo_id FROM 'missing/cargo.vortex' UNION ALL SELECT cargo_id FROM 'another/cargo.csv') AS q";
        request.sql_statement = Some(exact.into());
        assert!(declared_source_kinds(&request).unwrap().compatibility);
    }
}
