//! SQL and typed declarations share source admission and native preparation.

use super::{
    CancellationToken, DatasetUri, PreparedVortexRelational, PublicWorkflowRouteRequest,
    ShardLoomError, Sources, failed, native_relational, native_vortex_materializing_policy,
};
use shardloom_vortex::{
    VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest,
    local_primitives::prepared_relational::{
        VortexRelationalPreparation, prepare_relational_with_dynamic_inputs_in_session_controlled,
        prepare_relational_with_owner, validate_session_policy,
    },
    resident_session::ResidentVortexSession,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    sync::Arc,
};

type Result<T> = std::result::Result<T, ShardLoomError>;

pub(crate) type SourceCacheFn<'a> = &'a mut dyn FnMut(
    &DatasetUri,
) -> Result<
    Option<shardloom_vortex::resident_session::PreparedVortexSource>,
>;

pub(super) fn mark_seeded_uri(
    already_seeded: &mut BTreeSet<PathBuf>,
    uri: &DatasetUri,
) -> Result<bool> {
    let Some(path) =
        super::super::super::PublicExecutionSession::resolve_local_vortex_path_for_uri(uri)
    else {
        return Ok(true);
    };
    let abs = std::path::absolute(path).map_err(|error| failed(&error.to_string()))?;
    Ok(already_seeded.insert(abs))
}

fn seed_cached_vortex_sources(
    sources: &Sources,
    request: &PublicWorkflowRouteRequest,
    preparations: &super::PublicSourcePreparations,
    schemas: &mut VortexRelationalPreparation<'_>,
    cache: &mut Option<SourceCacheFn<'_>>,
) -> Result<()> {
    let Some(resolve) = cache.as_deref_mut() else {
        return Ok(());
    };
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    if !sources.preparations.is_empty() {
        return Ok(());
    }
    if !preparations.is_empty()
        || sources.has_collections
        || request.execution_policy == "prepare_once"
    {
        return Ok(());
    }
    let mut already_seeded = BTreeSet::new();
    for uri in &sources.single_file_vortex_uris {
        if !mark_seeded_uri(&mut already_seeded, uri)? {
            continue;
        }
        if let Some(cached) = resolve(uri)? {
            schemas.register_prepared_source(uri, cached)?;
        }
    }
    Ok(())
}

/// Primitive payloads share the same source resolver and native plan owner.
pub(super) fn prepare_primitive_in_session_with_cache(
    request: &PublicWorkflowRouteRequest,
    preparations: super::PublicSourcePreparations,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
    cache: Option<SourceCacheFn<'_>>,
) -> Result<(PreparedVortexRelational, bool, usize)> {
    let uri = DatasetUri::new(
        request
            .input_uri
            .as_deref()
            .ok_or_else(|| failed("primitive source is absent"))?,
    )?;
    let primitive = super::super::super::normalized_vortex_primitive(request)
        .ok_or_else(|| failed("primitive declaration is absent"))?;
    let (payload, _) = super::super::super::native_vortex_request_and_arg(request, primitive, uri)?;
    prepare_declared_primitive(
        request,
        &payload,
        None,
        preparations,
        session,
        cancellation,
        cache,
    )
}

pub(in crate::public_workflow_route) fn prepare_declared_primitive(
    workflow: &PublicWorkflowRouteRequest,
    request: &VortexQueryPrimitiveRequest,
    binding: Option<&super::NativeVortexInputBinding>,
    preparations: super::PublicSourcePreparations,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
    cache: Option<SourceCacheFn<'_>>,
) -> Result<(PreparedVortexRelational, bool, usize)> {
    use shardloom_vortex::local_primitives::prepared_dispatch::primitive_scan;
    let declaration = crate::native::NativeRelationDeclaration::new(primitive_scan(request)?)?;
    let declaration_bytes = declaration
        .metadata_bytes
        .checked_add(
            format!("{request:?}")
                .len()
                .checked_mul(128)
                .ok_or_else(|| failed("primitive metadata overflow"))?,
        )
        .ok_or_else(|| failed("primitive metadata overflow"))?;
    let metadata = session.reserve_input_scratch(declaration_bytes as u64)?;
    prepare_native_with_sources_and_cache(
        &declaration,
        workflow,
        session,
        |_| Ok(()),
        cancellation,
        metadata,
        BindingOptions {
            primitive: Some(request),
            binding,
            preparations,
            cache,
            ..BindingOptions::default()
        },
    )
}

pub(crate) fn prepare_native_in_session(
    declaration: &crate::native::NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
    session: &ResidentVortexSession,
    inputs: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<()>,
    cancellation: &CancellationToken,
    metadata: shardloom_exec::live_memory::MemoryLease,
    schema_aliases: Option<&BTreeMap<String, DatasetUri>>,
) -> Result<(PreparedVortexRelational, bool)> {
    if declaration.standalone_sql {
        super::validate_bound_sources(declaration.sources.keys(), request)?;
    }
    prepare_native_with_sources_and_cache(
        declaration,
        request,
        session,
        inputs,
        cancellation,
        metadata,
        BindingOptions {
            schema_aliases,
            ..BindingOptions::default()
        },
    )
    .map(|(operation, reusable, _)| (operation, reusable))
}

/// Optional inputs from an edge adapter. They live only through binding,
/// except for the identities and dynamic requests retained by the native plan.
#[derive(Default)]
pub(super) struct BindingOptions<'a, 'cache> {
    pub(super) schema_aliases: Option<&'a BTreeMap<String, DatasetUri>>,
    pub(super) preparations: super::PublicSourcePreparations,
    pub(super) cache: Option<SourceCacheFn<'cache>>,
    pub(super) primitive: Option<&'a VortexQueryPrimitiveRequest>,
    pub(super) binding: Option<&'a super::NativeVortexInputBinding>,
}

pub(super) fn prepare_native_with_sources_and_cache(
    declaration: &crate::native::NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
    session: &ResidentVortexSession,
    inputs: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<()>,
    cancellation: &CancellationToken,
    mut metadata: shardloom_exec::live_memory::MemoryLease,
    mut options: BindingOptions<'_, '_>,
) -> Result<(PreparedVortexRelational, bool, usize)> {
    cancellation.check()?;
    let mut policy = native_vortex_materializing_policy(request)?;
    if let Some(primitive) = options.primitive
        && super::super::super::is_write_request(request)
    {
        policy = policy
            .with_writer_sink_physical_policy_for_request(primitive)
            .0;
    }
    validate_session_policy(policy, session)?;
    validate_admission(declaration, session, &metadata)?;
    let initialize_inputs = |schemas: &mut VortexRelationalPreparation<'_>| {
        register_declaration_memory_inputs(declaration, schemas)?;
        inputs(schemas)
    };
    let mut sources = Sources::default();
    // Only value-dependent schemas wait for execution. A retained request
    // cannot reopen inputs or choose a second plan at delivery.
    let dynamic = declaration.dynamic
        || options
            .primitive
            .is_some_and(|request| request.kind == VortexQueryPrimitiveKind::PivotRows);
    let operation = if dynamic {
        let resolved = resolve_sources(
            declaration,
            request,
            session,
            cancellation,
            &mut metadata,
            options.schema_aliases,
            options.binding,
        )?;
        sources = resolved.sources;
        let uses = resolved.uses;
        let resolved = resolved.resolved;
        let uris = uses
            .values()
            .map(|(uri, _)| uri.clone())
            .collect::<Vec<_>>();
        let declaration = declaration.clone();
        let primitive = options.primitive.cloned();
        prepare_relational_with_dynamic_inputs_in_session_controlled(
            &uris,
            policy,
            session,
            usize::try_from(metadata.bytes()).map_err(|_| failed("plan metadata overflow"))?,
            |schemas| {
                register_local_sources(&sources, schemas)?;
                initialize_inputs(schemas)?;
                seed_cached_vortex_sources(
                    &sources,
                    request,
                    &options.preparations,
                    schemas,
                    &mut options.cache,
                )
            },
            move |schemas| {
                let token = schemas.cancellation_token();
                for (uri, count) in uses.values() {
                    if *count > 1 {
                        schemas.declare_source_reuse(uri)?;
                    }
                }
                lower_bound_plan(&declaration, primitive.as_ref(), schemas, &resolved, &token)
            },
            cancellation,
        )?
    } else {
        prepare_static_native_operation(
            declaration,
            request,
            session,
            policy,
            initialize_inputs,
            cancellation,
            &mut metadata,
            &mut sources,
            &mut options,
        )?
    };
    // A primitive already owns the common or embedded grant, including
    // its cancellation scope. Never mint a second quota from the flags.
    #[cfg(feature = "vortex-write")]
    let operation = if let Some(primitive) = options.primitive {
        if dynamic {
            operation.with_primitive_spill(primitive)?
        } else {
            operation
        }
    } else if let Some(spill) = &request.spill {
        operation.with_spill(spill.relational()?)?
    } else {
        operation
    };
    let result = finish_source_preparation(operation, sources, request, options.preparations)?;
    cancellation.check()?;
    Ok(result)
}

fn register_declaration_memory_inputs(
    declaration: &crate::native::NativeRelationDeclaration,
    schemas: &mut VortexRelationalPreparation<'_>,
) -> Result<()> {
    for leaf in declaration
        .sources
        .keys()
        .filter(|leaf| leaf.memory_input.is_some())
    {
        let input = leaf.memory_input.as_ref().expect("filtered inline input");
        schemas
            .register_memory_source(DatasetUri::new(leaf.path.to_string_lossy())?, |session| {
                input.build(session)
            })?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn prepare_static_native_operation(
    declaration: &crate::native::NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
    session: &ResidentVortexSession,
    policy: shardloom_vortex::VortexLocalPrimitiveExecutionPolicy,
    initialize_inputs: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<()>,
    cancellation: &CancellationToken,
    metadata: &mut shardloom_exec::live_memory::MemoryLease,
    sources: &mut Sources,
    options: &mut BindingOptions<'_, '_>,
) -> Result<PreparedVortexRelational> {
    prepare_relational_with_owner(
        policy,
        session.clone(),
        options.primitive,
        |schemas| {
            // Static callers historically establish their input ownership
            // and cancellation before file admission. Preserve that order
            // while sharing the same declaration/lowering path.
            initialize_inputs(schemas)?;
            cancellation.check()?;
            let resolved = resolve_sources(
                declaration,
                request,
                session,
                cancellation,
                metadata,
                options.schema_aliases,
                options.binding,
            )?;
            *sources = resolved.sources;
            register_local_sources(sources, schemas)?;
            let resolved = resolved.resolved;
            seed_cached_vortex_sources(
                sources,
                request,
                &options.preparations,
                schemas,
                &mut options.cache,
            )?;
            lower_bound_plan(
                declaration,
                options.primitive,
                schemas,
                &resolved,
                cancellation,
            )
        },
        cancellation,
    )
}

fn lower_bound_plan(
    declaration: &crate::native::NativeRelationDeclaration,
    primitive: Option<&VortexQueryPrimitiveRequest>,
    schemas: &mut VortexRelationalPreparation<'_>,
    resolved: &Arc<native_relational::ResolvedSources>,
    cancellation: &CancellationToken,
) -> Result<shardloom_vortex::relational_query::VortexRelationalPlan> {
    let mut plan = declaration.lower(schemas, resolved, cancellation)?.plan;
    if let Some(request) = primitive {
        let source = resolved
            .uris
            .values()
            .flatten()
            .next()
            .ok_or_else(|| failed("primitive has no bound source"))?;
        let mut bound = std::borrow::Cow::Borrowed(request);
        if request.source_uri.as_ref() != Some(source) {
            bound.to_mut().source_uri = Some(source.clone());
        }
        plan = schemas.primitive_plan(&bound, plan)?;
    }
    native_relational::prune_bound_plan(&mut plan, schemas, cancellation)?;
    Ok(plan)
}

fn validate_admission(
    declaration: &crate::native::NativeRelationDeclaration,
    session: &ResidentVortexSession,
    metadata: &shardloom_exec::live_memory::MemoryLease,
) -> Result<()> {
    if declaration.recursive_depth() > shardloom_vortex::relational_query::NATIVE_RECURSION_LIMIT {
        return Err(failed("recursive plan exceeds 24 levels"));
    }
    if !session.shared_memory_pool().owns(metadata)
        || metadata.bytes()
            < u64::try_from(declaration.metadata_bytes)
                .map_err(|_| failed("plan metadata overflow"))?
    {
        return Err(failed(
            "native declaration admission has a foreign owner or insufficient capacity",
        ));
    }
    Ok(())
}

fn finish_source_preparation(
    mut operation: PreparedVortexRelational,
    sources: Sources,
    request: &PublicWorkflowRouteRequest,
    preparations: super::PublicSourcePreparations,
) -> Result<(PreparedVortexRelational, bool, usize)> {
    if request.materialization_policy == "zero_decode" {
        operation.require_metadata_count()?;
    }
    let normalized = sources.normalized
        + request
            .source_bindings
            .values()
            .filter(|binding| binding.memory_input.is_some())
            .count();
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    let operation = {
        let mut retained = sources.preparations;
        retained.extend(preparations.sources);
        operation.with_preparation_sources(retained)?
    };
    #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
    let _ = preparations;
    Ok((operation, !sources.has_collections, normalized))
}

fn register_local_sources(
    sources: &Sources,
    schemas: &mut VortexRelationalPreparation<'_>,
) -> Result<()> {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    for (uri, source) in &sources.local {
        schemas.register_local_source(uri.clone(), Arc::clone(source))?;
    }
    #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
    let _ = (sources, schemas);
    Ok(())
}

struct ResolvedDeclaration {
    sources: Sources,
    resolved: Arc<native_relational::ResolvedSources>,
    uses: BTreeMap<String, (DatasetUri, u8)>,
}

fn resolve_sources(
    declaration: &crate::native::NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
    metadata: &mut shardloom_exec::live_memory::MemoryLease,
    schema_aliases: Option<&BTreeMap<String, DatasetUri>>,
    binding: Option<&super::NativeVortexInputBinding>,
) -> Result<ResolvedDeclaration> {
    let declared = declaration
        .sources
        .keys()
        .map(|leaf| super::declared_path(leaf, request))
        .collect::<Result<std::collections::BTreeSet<_>>>()?;
    for reference in request.source_bindings.keys() {
        if !declared.contains(std::path::Path::new(reference)) {
            return Err(failed(
                "source declaration is not referenced by the native plan",
            ));
        }
    }
    let mut sources = Sources {
        cancellation: cancellation.clone(),
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        float_policy: session.float_policy(),
        ..Sources::default()
    };
    let mut resolved = BTreeMap::new();
    let mut uses = BTreeMap::<String, (DatasetUri, u8)>::new();
    for (leaf, count) in &declaration.sources {
        cancellation.check()?;
        let uris = if let Some(uri) =
            schema_aliases.and_then(|aliases| aliases.get(leaf.path.to_string_lossy().as_ref()))
        {
            vec![uri.clone()]
        } else if leaf.memory_input.is_some() {
            vec![DatasetUri::new(leaf.path.to_string_lossy())?]
        } else {
            sources.resolve(leaf, request, &session.shared_memory_pool(), binding)?
        };
        let bytes = uris.iter().try_fold(0_u64, |sum, uri| {
            let bytes = u64::try_from(uri.as_str().len())
                .ok()
                .and_then(|n| n.checked_mul(8))
                .and_then(|n| n.checked_add(8192));
            bytes
                .and_then(|n| sum.checked_add(n))
                .ok_or_else(|| failed("source metadata overflow"))
        })?;
        metadata.resize(
            metadata
                .bytes()
                .checked_add(bytes)
                .ok_or_else(|| failed("source metadata overflow"))?,
        )?;
        for uri in &uris {
            let (_, total) = uses
                .entry(uri.as_str().to_owned())
                .or_insert_with(|| (uri.clone(), 0));
            *total = (*total + count).min(2);
        }
        resolved.insert(leaf.clone(), uris);
    }
    let resolved = native_relational::ResolvedSources {
        uris: resolved,
        native_files: sources.single_file_vortex_uris.clone(),
    };
    Ok(ResolvedDeclaration {
        sources,
        resolved: Arc::new(resolved),
        uses,
    })
}
