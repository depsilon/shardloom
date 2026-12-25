//! The host authorizes lexical file slots. The shared native declaration
//! retains SQL, alias scope, source multiplicities and physical planning.

use super::{
    NativeRelationDeclaration, PortableWorkerJob, ResolvedInput, Result, WorkerInputSpec,
    worker_error,
};
use crate::public_workflow_route::resident_relational::{
    reserve_sql_parser, source_metadata_bytes, validate_file_schema,
};
use crate::public_workflow_route::{is_local_file_format, normalize_input_format};
use crate::sql_local_source_runtime::native_relational::ParsedRelationLeaf;
use shardloom_exec::{compute_pool::CancellationToken, live_memory::MemoryLease};
use shardloom_vortex::{
    relational_query::{NATIVE_SOURCE_LIMIT, NATIVE_SOURCE_URI_BYTES},
    resident_session::ResidentVortexSession,
};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Statement {
    declaration: NativeRelationDeclaration,
    admission: MemoryLease,
    slots: BTreeMap<ParsedRelationLeaf, usize>,
    projected: Vec<bool>,
    pub(super) formats: Vec<String>,
}

impl Statement {
    pub(super) fn admit(
        job: &PortableWorkerJob,
        session: &ResidentVortexSession,
        cancel: &CancellationToken,
    ) -> Result<Self> {
        cancel.check()?;
        if job.inputs.len() > NATIVE_SOURCE_LIMIT {
            return Err(worker_error("job exceeds the native source limit"));
        }
        let mut admission = reserve_sql_parser(job.sql.len(), session)?;
        super::reject_secret_material("sql", &job.sql)?;
        let declaration = NativeRelationDeclaration::sql(&job.sql, vec![])?;
        let formats = admit_files(job, &mut admission, declaration.metadata_bytes as u64)?;
        let mut slots = BTreeMap::new();
        let mut used = vec![false; job.inputs.len()];
        let mut projected = vec![true; job.inputs.len()];
        // A LIMIT may rule out speculative scan reuse. It does not prevent
        // projecting fields for an explicitly requested durable preparation.
        let columns = job
            .inputs
            .iter()
            .any(|input| input.prepare_columns.is_some())
            .then(|| declaration.explicit_file_columns())
            .flatten();
        for leaf in declaration
            .sources
            .keys()
            .filter(|leaf| leaf.memory_input.is_none())
        {
            cancel.check()?;
            let slot = authorized_input(leaf, &job.inputs)?;
            slots.insert(leaf.clone(), slot);
            used[slot] = true;
            if let Some(selected) = &job.inputs[slot].prepare_columns {
                projected[slot] &= columns
                    .as_ref()
                    .and_then(|all| all.get(leaf))
                    .is_some_and(|names| names.iter().all(|name| selected.contains(name)));
            }
        }
        if used.contains(&false) {
            return Err(worker_error(
                "declared input is not referenced by the statement",
            ));
        }
        Ok(Self {
            declaration,
            admission,
            slots,
            projected,
            formats,
        })
    }

    /// Hash the resolved logical inputs in stable leaf order. Paths can be
    /// restaged by a new worker. Their byte identity and interpretation cannot.
    pub(super) fn request_identity(
        &self,
        job: &PortableWorkerJob,
        inputs: &[super::ValidatedInput<'_>],
        output: &str,
    ) -> String {
        use sha2::{Digest as _, Sha256};
        let mut hash = Sha256::new();
        let mut field = |value: &str| {
            hash.update((value.len() as u64).to_le_bytes());
            hash.update(value.as_bytes());
        };
        for key in [
            "shardloom.portable_request.v2",
            &job.schema_version,
            &job.request_id,
            &job.authorization_scope_id,
            &job.sql,
            output,
        ] {
            field(key);
        }
        for (leaf, &slot) in &self.slots {
            let input = &inputs[slot];
            field(&leaf.reference);
            field(if leaf.declared_identifier {
                "name"
            } else {
                "quoted"
            });
            field(&input.spec.reference);
            field(&input.artifact_id);
        }
        super::super::portable_worker_store::hex_digest(&hash.finalize())
    }

    pub(super) fn check_projection(&self, slot: usize) -> Result<()> {
        if !self.projected[slot] {
            return Err(worker_error(
                "prepare_columns cannot cover the statement's complete field demand. Omit prepare_columns for a full preparation",
            ));
        }
        Ok(())
    }

    pub(super) fn resolve(
        self,
        sources: &[ResolvedInput],
    ) -> Result<(NativeRelationDeclaration, MemoryLease)> {
        let Self {
            declaration,
            mut admission,
            slots,
            formats,
            ..
        } = self;
        let original_native_file = matches!(formats.as_slice(), [format] if format == "vortex");
        let declaration = declaration.bind_file_slots(original_native_file, |leaf| {
            let file = slots
                .get(leaf)
                .and_then(|slot| sources.get(*slot))
                .ok_or_else(|| worker_error("undeclared source slot"))?;
            file.resolved_path
                .to_str()
                .ok_or_else(|| worker_error("resolved source path must be valid UTF-8"))
        })?;
        admission.resize(admission.bytes().max(declaration.metadata_bytes as u64))?;
        Ok((declaration, admission))
    }
}

fn admit_files(
    job: &PortableWorkerJob,
    admission: &mut MemoryLease,
    declaration_bytes: u64,
) -> Result<Vec<String>> {
    let root = job
        .output
        .durable_root
        .to_str()
        .ok_or_else(|| worker_error("durable root must be valid UTF-8"))?;
    if root.is_empty() || root.contains("://") || root.len() > NATIVE_SOURCE_URI_BYTES {
        return Err(worker_error("expected a bounded local durable root"));
    }
    let mut total = admission.bytes().max(declaration_bytes);
    for input in &job.inputs {
        let path = input
            .path
            .to_str()
            .ok_or_else(|| worker_error("input path must be valid UTF-8"))?;
        if path.contains("://")
            || path.len() > NATIVE_SOURCE_URI_BYTES
            || input.reference.len() > NATIVE_SOURCE_URI_BYTES
        {
            return Err(worker_error(
                "expected one bounded local file path and reference",
            ));
        }
        let parts = [path, root, input.format.as_str()]
            .into_iter()
            .chain(input.schema.as_deref())
            .chain(input.prepare_columns.iter().flatten().map(String::as_str));
        total = total
            .checked_add(source_metadata_bytes(&input.reference, parts)?)
            .ok_or_else(|| worker_error("worker input metadata overflow"))?;
    }
    admission.resize(total)?;
    let mut references = BTreeSet::new();
    let mut by_path = BTreeMap::new();
    let mut formats = Vec::with_capacity(job.inputs.len());
    for input in &job.inputs {
        if input.reference.trim().is_empty() || !references.insert(&input.reference) {
            return Err(worker_error("duplicate or empty input reference"));
        }
        super::reject_secret_material("input.reference", &input.reference)?;
        if let Some(schema) = &input.schema {
            super::reject_secret_material("input.schema", schema)?;
        }
        let format = normalize_input_format(&input.format)?;
        if format != "vortex" && !is_local_file_format(&format) {
            return Err(worker_error(
                "a worker binding must identify a local file format",
            ));
        }
        validate_file_schema(&format, input.schema.is_some())?;
        if let Some((previous, schema)) =
            by_path.insert(&input.path, (format.clone(), &input.schema))
            && (previous != format || schema != &input.schema)
        {
            return Err(worker_error(
                "conflicting formats/schemas bound to the same input path",
            ));
        }
        formats.push(format);
    }
    Ok(formats)
}

fn authorized_input(leaf: &ParsedRelationLeaf, inputs: &[WorkerInputSpec]) -> Result<usize> {
    let mut candidates = inputs.iter().enumerate().filter(|(_, input)| {
        if leaf.declared_identifier {
            input.reference.eq_ignore_ascii_case(&leaf.reference)
        } else {
            leaf.reference == input.reference
                || input.path.to_str() == Some(leaf.reference.as_str())
        }
    });
    let Some((slot, _)) = candidates.next() else {
        return Err(worker_error(
            "SQL references an undeclared file or relation",
        ));
    };
    if candidates.next().is_some() {
        return Err(worker_error(
            "ambiguous source binding. Use a unique quoted reference",
        ));
    }
    Ok(slot)
}
