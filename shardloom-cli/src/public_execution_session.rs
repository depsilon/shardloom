//! A worker keeps one prepared declaration and a bounded set of open readers.
//! Rebinding a declaration never transfers readers to a different resource
//! grant. Source validation, including the name requested by the declaration,
//! stays with the native prepared source.

#[cfg(all(feature = "vortex-local-primitives", unix))]
use super::{
    DatasetUri, NativeVortexInputBinding, PublicWorkflowRoutePlan, PublicWorkflowRouteRequest,
    ShardLoomError, WorkflowAction, native, prepared_command, resident_relational,
};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use shardloom_vortex::resident_session::{PreparedVortexSource, ResidentVortexSession};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use std::path::{Path, PathBuf};

#[derive(Default)]
pub(crate) struct PublicExecutionSession {
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    command_owner: Option<std::sync::Arc<native::EmbeddedExecutionOwner>>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    cache: Option<SourceCache>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) relational: Option<prepared_command::RetainedCommand>,
}

impl PublicExecutionSession {
    // Shared command cleanup also runs on builds without native operation slots.
    #[cfg_attr(
        not(all(feature = "vortex-local-primitives", unix)),
        allow(clippy::unused_self)
    )]
    pub(crate) fn clear_operation_slots(&mut self) {
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        {
            self.relational = None;
        }
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
struct CachedFile {
    name: PathBuf,
    canonical: PathBuf,
    source: PreparedVortexSource,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
struct SourceCache {
    owner: ResidentVortexSession,
    resources: (u64, usize),
    files: Vec<CachedFile>,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl SourceCache {
    const CAPACITY: usize = 16;

    fn evict(&mut self, name: &Path) {
        if self.files.is_empty() {
            return;
        }
        let canonical = std::fs::canonicalize(name).ok();
        self.files.retain(|entry| {
            entry.name != name
                && entry.canonical != name
                && canonical.as_ref() != Some(&entry.canonical)
        });
    }

    fn open(
        &mut self,
        name: PathBuf,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<PreparedVortexSource, ShardLoomError> {
        cancellation.check()?;
        // A hit on the same name needs only generation validation. Canonical
        // lookup is for a different name referring to the same native file.
        let canonical = std::cell::OnceCell::new();
        let canonical_name = || {
            canonical
                .get_or_init(|| std::fs::canonicalize(&name).ok())
                .as_ref()
        };
        let found = self
            .files
            .iter()
            .position(|entry| entry.name == name)
            .or_else(|| {
                let key = canonical_name()?;
                self.files.iter().position(|entry| entry.canonical == *key)
            });
        if let Some(index) = found {
            let entry = self.files.remove(index);
            if entry.source.validate_generation().is_ok() {
                let source = entry.source.clone();
                self.files.push(entry);
                return Ok(source);
            }
        }
        let source = self
            .owner
            .prepare_file_with_cancellation(&name, cancellation)?;
        let key = canonical_name().unwrap_or(&name).clone();
        if self.files.len() == Self::CAPACITY {
            self.files.remove(0);
        }
        self.files.push(CachedFile {
            name,
            canonical: key,
            source: source.clone(),
        });
        Ok(source)
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl PublicExecutionSession {
    pub(super) fn evict_prepared_binding(&mut self, binding: &NativeVortexInputBinding) {
        if let Some(cache) = self.cache.as_mut() {
            for source in &binding.sources {
                cache.evict(Path::new(source.strip_prefix("file://").unwrap_or(source)));
            }
        }
    }

    pub(super) fn evict_prepared_request_inputs(&mut self, request: &PublicWorkflowRouteRequest) {
        if let Some(cache) = self.cache.as_mut() {
            // If even the declaration is invalid, retain no potentially
            // affected source. Never replace the error of the original call.
            if resident_relational::visit_declared_files(request, |path| cache.evict(path)).is_err()
            {
                cache.files.clear();
            }
        }
    }

    pub(super) fn get_or_prepare_uri_source(
        &mut self,
        uri: &DatasetUri,
        cancellation: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<Option<PreparedVortexSource>, ShardLoomError> {
        let Some(path) = Self::resolve_local_vortex_path_for_uri(uri) else {
            return Ok(None);
        };
        let cache = self.cache.as_mut().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "prepared file access requires the admitted command session".into(),
            )
        })?;
        cache.open(path, cancellation).map(Some)
    }

    pub(super) fn bind_native_owner(
        &mut self,
        admission: &crate::command_context::CommandAdmission<'_>,
    ) -> Result<(), ShardLoomError> {
        let native = admission.native_session()?;
        let resources = admission.resources();
        let key = (resources.memory_bytes(), resources.max_parallelism());
        if self
            .cache
            .as_ref()
            .is_none_or(|cache| cache.resources != key || !cache.owner.same_owner(native))
        {
            self.clear_operation_slots();
            self.cache = Some(SourceCache {
                owner: native.clone(),
                resources: key,
                files: Vec::new(),
            });
        }
        Ok(())
    }

    pub(super) fn resolve_local_vortex_path_for_uri(uri: &DatasetUri) -> Option<PathBuf> {
        use shardloom_core::UriScheme;
        match uri.scheme() {
            UriScheme::LocalPath => Some(PathBuf::from(uri.as_str())),
            UriScheme::File => Some(PathBuf::from(
                uri.as_str()
                    .strip_prefix("file://")
                    .unwrap_or_else(|| uri.as_str()),
            )),
            UriScheme::S3 | UriScheme::Gcs | UriScheme::Adls | UriScheme::Other => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn command_owner(
        &mut self,
        requested: Option<shardloom_core::FloatPolicy>,
    ) -> Result<std::sync::Arc<native::EmbeddedExecutionOwner>, ShardLoomError> {
        self.command_owner_with_policies(requested, None)
    }

    pub(crate) fn command_owner_with_policies(
        &mut self,
        requested: Option<shardloom_core::FloatPolicy>,
        recursion_limit: Option<shardloom_core::RecursionLimit>,
    ) -> Result<std::sync::Arc<native::EmbeddedExecutionOwner>, ShardLoomError> {
        if let Some(owner) = &self.command_owner
            && requested.is_some_and(|policy| policy != owner.float_policy())
        {
            return Err(ShardLoomError::InvalidOperation(
                "float_policy cannot change within a native command session; create a new session; no fallback execution was attempted".into(),
            ));
        }
        if let Some(owner) = &self.command_owner
            && recursion_limit.is_some_and(|limit| limit != owner.recursion_limit())
        {
            return Err(ShardLoomError::InvalidOperation(
                "recursion_limit cannot change within a native command session; create a new session; no fallback execution was attempted".into(),
            ));
        }
        if self.command_owner.is_none() {
            self.command_owner = Some(std::sync::Arc::new(
                native::EmbeddedExecutionOwner::new_with_policies(
                    None,
                    None,
                    requested.unwrap_or_default(),
                    recursion_limit.unwrap_or_default(),
                )?,
            ));
        }
        Ok(std::sync::Arc::clone(
            self.command_owner
                .as_ref()
                .expect("command owner initialized"),
        ))
    }

    pub(super) fn invalidate_changed_request(
        &mut self,
        request: &PublicWorkflowRouteRequest,
        plan: &PublicWorkflowRoutePlan,
    ) {
        // Prepared routes retain the normalized native request. Source preparation
        // still validates original and prepared generations before every call.
        let retained = match &plan.action {
            WorkflowAction::PrepareAndRun(prepared) => &prepared.request,
            _ => request,
        };
        if self
            .relational
            .as_ref()
            .is_some_and(|entry| &entry.request != retained)
        {
            self.clear_operation_slots();
        }
    }
}
