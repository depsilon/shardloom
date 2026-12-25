//! Compact, generation-checked local source declarations. Retain no plans,
//! memory input owners, user callbacks, open files, or result batches.

use super::super::input_binding;
use super::{
    CancellationToken, NativeRelationDeclaration, ResidentVortexSession, Result, SqlSourceBinding,
    bound_request, failed, resident_relational,
};
use sha2::{Digest as _, Sha256};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use shardloom_vortex::prepared_source_binding::LocalSourceGeneration;
use std::path::{Path, PathBuf};

#[derive(Ord, PartialOrd, PartialEq, Eq)]
struct Root {
    path: PathBuf,
    format: String,
    schema: Option<[u8; 32]>,
}

/// An immutable list of the active logical inputs to a bound relation.
/// Membership is resolved afresh on each check, including manifest files.
pub struct LocalSourceSet {
    roots: Vec<Root>,
    lease: MemoryLease,
}

impl NativeRelationDeclaration {
    /// Extract file roots after ordinary declaration binding. Invokes no
    /// producer, schema inference, preparation or input scan.
    /// # Errors
    /// Rejects remote, unsupported, over-budget or cancelled declarations.
    pub fn local_sources<'a>(
        &self,
        bindings: impl IntoIterator<Item = &'a SqlSourceBinding>,
        batches: impl IntoIterator<Item = &'a str>,
        session: &ResidentVortexSession,
        cancellation: &CancellationToken,
    ) -> Result<Option<LocalSourceSet>> {
        let _admission = self.admit(session, cancellation)?;
        let request = bound_request(bindings, batches)?;
        let kinds = resident_relational::source_kinds(self, &request)?;
        if !kinds.vortex && !kinds.compatibility {
            return Ok(None);
        }
        let mut roots = Vec::new();
        let mut lease = session.reserve_input_scratch(0)?;
        for leaf in self
            .sources
            .keys()
            .filter(|leaf| leaf.memory_input.is_none())
        {
            cancellation.check()?;
            let raw = resident_relational::declared_reference(leaf, &request)?;
            let format = match resident_relational::declared_format(raw, &request) {
                Some("memory") => continue,
                Some(format)
                    if format == "vortex" || super::super::is_local_file_format(format) =>
                {
                    format
                }
                _ => return Err(failed("generation tracking requires a local file source")),
            };
            let path = if format == "vortex" {
                input_binding::local_path(raw)
            } else {
                Path::new(raw)
            };
            if raw.contains("://") && !(format == "vortex" && raw.starts_with("file://")) {
                return Err(failed("generation tracking requires local files"));
            }
            // Absolute preserves the caller's symlink and .. components.
            let path = std::path::absolute(path)
                .map_err(|_| failed("cannot make source path absolute"))?;
            let bytes = u64::try_from(path.as_os_str().len() + 256)
                .map_err(|_| failed("path size overflow"))?;
            lease.resize(
                lease
                    .bytes()
                    .checked_add(bytes)
                    .ok_or_else(|| failed("path capacity overflow"))?,
            )?;
            roots
                .try_reserve(1)
                .map_err(|_| failed("cannot reserve source roots"))?;
            // A local text schema changes the interpretation of identical
            // bytes. Keep only its digest alongside the admitted file root.
            let schema = request
                .source_bindings
                .get(raw)
                .and_then(|binding| binding.source_schema.as_ref())
                .map(|hint| Sha256::digest(hint.as_bytes()).into());
            roots.push(Root {
                path,
                format: format.to_owned(),
                schema,
            });
        }
        roots.sort_unstable();
        roots.dedup();
        Ok(Some(LocalSourceSet { roots, lease }))
    }
}

impl LocalSourceSet {
    /// Compare a caller's explicit list with the logical inputs. This is only
    /// sufficient when each logical input is a single regular local file.
    pub fn paths(&self) -> impl Iterator<Item = &Path> {
        self.roots.iter().map(|root| root.path.as_path())
    }

    /// Check the actual file leaves of a bound plan against the admitted
    /// declarations. Match format and schema as well as the logical root.
    /// No source, manifest or directory is opened by this comparison.
    #[must_use]
    pub fn covered_by<'a>(&self, allowed: &(impl Iterator<Item = &'a Self> + Clone)) -> bool {
        self.roots.iter().all(|root| {
            allowed
                .clone()
                .any(|set| set.roots.binary_search(root).is_ok())
        })
    }

    /// Capture local generations with the reader's real membership semantics.
    /// Return the fixed-size comparison value and a collection indicator.
    /// The optional destination must be absolute with a resolved parent.
    /// # Errors
    /// Propagates invalid membership, alias, budget and cancellation failures.
    pub fn capture(
        &self,
        session: &ResidentVortexSession,
        cancellation: &CancellationToken,
        destination: Option<&Path>,
    ) -> Result<([u8; 32], bool)> {
        self.capture_in(&session.shared_memory_pool(), cancellation, destination)
    }

    /// Recheck membership while the consumer owns an active operation, e.g.
    /// between batches. Borrow the original owner's pool without seeking a
    /// second operation grant, reconfiguring it, or opening data readers.
    /// # Errors
    /// Propagates generation, cancellation and memory admission errors.
    pub fn current_generation(&self, cancellation: &CancellationToken) -> Result<[u8; 32]> {
        self.capture_in(self.lease.pool(), cancellation, None)
            .map(|outcome| outcome.0)
    }

    fn capture_in(
        &self,
        pool: &LiveMemoryPool,
        cancellation: &CancellationToken,
        destination: Option<&Path>,
    ) -> Result<([u8; 32], bool)> {
        cancellation.check()?;
        let mut digest = Sha256::new();
        digest.update(b"shardloom.local-source-set.v1\0");
        let mut collection = false;
        for root in &self.roots {
            cancellation.check()?;
            let mut state = LocalSourceGeneration::new(destination)?;
            let multi = if root.format == "vortex" {
                root.vortex(&mut state, pool, cancellation, destination)?
            } else {
                state.dataset(&root.path, &root.format, pool, cancellation)?
            };
            // Equal leaf sets today can have different future membership.
            // Bind both the declaration and the resolved generation.
            collection |= multi;
            digest.update(root.format.as_bytes());
            if let Some(schema) = root.schema {
                digest.update([1]);
                digest.update(schema);
            }
            digest.update([0, u8::from(multi)]);
            let path = root.path.as_os_str().as_encoded_bytes();
            digest.update(
                u64::try_from(path.len())
                    .map_err(|_| failed("path size overflow"))?
                    .to_le_bytes(),
            );
            digest.update(path);
            digest.update(state.finish());
        }
        cancellation.check()?;
        Ok((digest.finalize().into(), collection))
    }
}

impl Root {
    fn vortex(
        &self,
        state: &mut LocalSourceGeneration<'_>,
        pool: &LiveMemoryPool,
        token: &CancellationToken,
        destination: Option<&Path>,
    ) -> Result<bool> {
        let uri = self
            .path
            .to_str()
            .ok_or_else(|| failed("expected a UTF-8 Vortex path"))?;
        let binding = input_binding::bind_checked(uri, pool, token, destination)?;
        if binding.mode == "manifest" {
            state.file(&self.path)?;
        }
        for path in &binding.sources {
            token.check()?;
            state.file(Path::new(path))?;
        }
        Ok(binding.mode != "single_file")
    }
}
