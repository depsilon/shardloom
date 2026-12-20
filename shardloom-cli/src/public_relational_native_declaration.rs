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

fn install_bound_sources(
    sources: &Sources,
    request: &PublicWorkflowRouteRequest,
    options: &mut BindingOptions<'_, '_>,
    schemas: &mut VortexRelationalPreparation<'_>,
    initialize_inputs: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<()>,
) -> Result<()> {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    for (uri, source) in &sources.local {
        schemas.register_local_source(uri.clone(), Arc::clone(source))?;
    }
    initialize_inputs(schemas)?;
    let Some(resolve) = options.cache.as_deref_mut() else {
        return Ok(());
    };
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    if !sources.preparations.is_empty() {
        return Ok(());
    }
    if !options.preparations.is_empty()
        || sources.has_collections
        || request.execution_policy == "prepare_once"
    {
        return Ok(());
    }
    let mut already_seeded = BTreeSet::new();
    for uri in sources
        .bound
        .values()
        .filter_map(native_relational::ResolvedSource::native_file)
    {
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
    let (payload, _) = super::super::super::bind_native_vortex_request(request, primitive, uri)?;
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
        (|_| Ok(()), |_| Ok(())),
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
    prepare_native_with_sources_and_cache(
        declaration,
        request,
        session,
        (|_| Ok(()), inputs),
        cancellation,
        metadata,
        BindingOptions {
            schema_aliases,
            ..BindingOptions::default()
        },
    )
    .map(|(operation, reusable, _)| (operation, reusable))
}

#[cfg(test)]
type FixtureProvider<'a> = &'a mut dyn FnMut(
    &native_relational::ParsedRelationLeaf,
    Option<&shardloom_exec::live_memory::LiveMemoryPool>,
) -> Result<Vec<DatasetUri>>;

/// Optional inputs from an edge adapter. They live only through binding,
/// except for the identities and dynamic requests retained by the native plan.
#[derive(Default)]
pub(super) struct BindingOptions<'a, 'cache> {
    #[cfg(test)]
    pub(super) fixture: Option<FixtureProvider<'a>>,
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
    (initialize, inputs): (
        impl FnOnce(&ResidentVortexSession) -> Result<()>,
        impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<()>,
    ),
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
    super::validate_bound_sources(declaration, request)?;
    // The transport installs cancellation before any dynamic or static
    // source lookup. Registration still belongs to the schema owner.
    cancellation.check()?;
    initialize(session)?;
    cancellation.check()?;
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
            &mut options,
        )?;
        sources = resolved.sources;
        let resolved = resolved.resolved;
        let (uris, reused) = dynamic_input_uris(declaration, &resolved, cancellation)?;
        let declaration = declaration.clone();
        let primitive = options.primitive.cloned();
        prepare_relational_with_dynamic_inputs_in_session_controlled(
            &uris,
            policy,
            session,
            usize::try_from(metadata.bytes()).map_err(|_| failed("plan metadata overflow"))?,
            |schemas| {
                install_bound_sources(&sources, request, &mut options, schemas, initialize_inputs)
            },
            move |schemas| {
                let token = schemas.cancellation_token();
                for uri in &reused {
                    schemas.declare_source_reuse(uri)?;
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
    let operation = match (options.primitive, &request.spill) {
        (Some(primitive), _) if dynamic => operation.with_primitive_spill(primitive)?,
        (None, Some(spill)) => operation.with_spill(spill.relational()?)?,
        _ => operation,
    };
    let mut operation = operation;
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
        retained.extend(options.preparations.sources);
        operation.with_preparation_sources(retained)?
    };
    cancellation.check()?;
    Ok((operation, !sources.has_collections, normalized))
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
        schemas.register_memory_source(DatasetUri::new(&leaf.reference)?, |session| {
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
                options,
            )?;
            *sources = resolved.sources;
            install_bound_sources(sources, request, options, schemas, |_| Ok(()))?;
            lower_bound_plan(
                declaration,
                options.primitive,
                schemas,
                &resolved.resolved,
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
            .values()
            .find_map(|source| source.uris.first())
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

struct ResolvedDeclaration {
    sources: Sources,
    resolved: Arc<native_relational::ResolvedSources>,
}

/// Only deferred lowering needs a unique, ordered physical input list and
/// explicit reuse declarations. Static plans bind directly to their scans.
fn dynamic_input_uris(
    declaration: &crate::native::NativeRelationDeclaration,
    resolved: &native_relational::ResolvedSources,
    cancellation: &CancellationToken,
) -> Result<(Vec<DatasetUri>, Vec<DatasetUri>)> {
    let mut uses = BTreeMap::new();
    for (leaf, count) in &declaration.sources {
        let source = resolved
            .get(leaf)
            .ok_or_else(|| failed("dynamic source was not declared"))?;
        for uri in source.uris.iter() {
            cancellation.check()?;
            uses.entry(uri.as_str())
                .and_modify(|(_, repeated)| *repeated = true)
                .or_insert((uri, *count > 1));
        }
    }
    let mut uris = Vec::with_capacity(uses.len());
    let mut reused = Vec::new();
    for (uri, repeated) in uses.into_values() {
        uris.push(uri.clone());
        if repeated {
            reused.push(uri.clone());
        }
    }
    Ok((uris, reused))
}

fn resolve_sources(
    declaration: &crate::native::NativeRelationDeclaration,
    request: &PublicWorkflowRouteRequest,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
    metadata: &mut shardloom_exec::live_memory::MemoryLease,
    options: &mut BindingOptions<'_, '_>,
) -> Result<ResolvedDeclaration> {
    let mut sources = Sources {
        cancellation: cancellation.clone(),
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        float_policy: session.float_policy(),
        ..Sources::default()
    };
    let mut resolved = BTreeMap::new();
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    let mut projections = None;
    for leaf in declaration.sources.keys() {
        cancellation.check()?;
        let source = if let Some(uri) = options
            .schema_aliases
            .and_then(|aliases| aliases.get(&leaf.reference))
        {
            native_relational::ResolvedSource::new(vec![uri.clone()], false)
        } else if leaf.memory_input.is_some() {
            native_relational::ResolvedSource::new(vec![DatasetUri::new(&leaf.reference)?], false)
        } else {
            let pool = session.shared_memory_pool();
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            if (request.source_schema.is_some()
                || request
                    .source_bindings
                    .values()
                    .any(|binding| binding.source_schema.is_some()))
                && let Ok(raw) = super::declared_reference(leaf, request)
                && matches!(super::declared_format(raw, request), Some("csv" | "tsv"))
            {
                // Traverse only once, and only for declared delimited sources.
                // Workers can still validate fields when no pages are retained.
                let names = if options.primitive.is_none() {
                    projections
                        .get_or_insert_with(|| declaration.suggested_columns())
                        .remove(leaf)
                } else {
                    None
                };
                sources.text_projection = Some((session.clone(), names));
            }
            let provide =
                |sources: &mut Sources| sources.resolve(leaf, request, &pool, options.binding);
            #[cfg(test)]
            let source = match &mut options.fixture {
                Some(fixture) => fixture(leaf, Some(&pool))
                    .map(|uris| native_relational::ResolvedSource::new(uris, false)),
                None => provide(&mut sources),
            };
            #[cfg(not(test))]
            let source = provide(&mut sources);
            source?
        };
        let bytes = source.uris.iter().try_fold(0_u64, |sum, uri| {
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
        resolved.insert(leaf.clone(), source);
    }
    Ok(ResolvedDeclaration {
        sources,
        resolved: Arc::new(resolved),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_exec::live_memory::LiveMemoryPool;

    #[test]
    fn aliases_share_the_admitted_listing_and_reuse_only_physical_duplicates() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let token = CancellationToken::default();
        let path = "missing/cargo.vortex";
        let sql = "SELECT id FROM cargo UNION ALL SELECT id FROM 'missing/cargo.vortex'";
        let mut request = PublicWorkflowRouteRequest::new("sql".into());
        request.sql_statement = Some(sql.into());
        request.input_uri = Some(path.to_owned());
        request.input_format = Some("vortex".into());
        request.source_bindings = super::super::super::super::parse_public_source_bindings(
            r#"{"missing/cargo.vortex":{"input_format":"vortex"}}"#,
        )
        .unwrap();
        let declaration = request
            .sql_statement
            .as_ref()
            .unwrap()
            .declaration()
            .unwrap();
        assert_eq!(declaration.sources.len(), 2);
        super::super::validate_bound_sources(declaration, &request).unwrap();
        let mut resolved = native_relational::ResolvedSources::new();
        {
            let binding = super::super::NativeVortexInputBinding::single(path, &memory).unwrap();
            let mut sources = Sources::default();
            for leaf in declaration.sources.keys() {
                let source = sources
                    .resolve(leaf, &request, &memory, Some(&binding))
                    .unwrap();
                assert_eq!(source.native_file().unwrap().as_str(), path);
                resolved.insert(leaf.clone(), source);
            }
            assert_eq!(sources.bound.len(), 1);
            let mut values = resolved.values();
            let left = values.next().unwrap();
            let right = values.next().unwrap();
            assert!(Arc::ptr_eq(&left.uris, &right.uris));
            let listing = native_relational::ResolvedSource::new(left.uris.to_vec(), false);
            assert!(listing.native_file().is_none());
            let (uris, reused) = dynamic_input_uris(declaration, &resolved, &token).unwrap();
            assert_eq!(uris, [DatasetUri::new(path).unwrap()]);
            assert_eq!(reused, uris);
            token.cancel();
            assert!(dynamic_input_uris(declaration, &resolved, &token).is_err());
            drop(resolved);
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
