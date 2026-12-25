//! Explicit schema inspection reads format metadata, never row pages or IPC
//! dictionaries. The ordinary query binder consumes the resulting schema.

use super::{Arc, CancellationToken, Path, Result, SchemaRef, ShardLoomError, demanded};
use shardloom_exec::live_memory::Budgeted;

pub(super) const MAX_FOOTER_BYTES: usize = 16 << 20;

/// Read a self-describing local input's schema without constructing a batch
/// reader or preparing compatibility data. Footer size is checked before
/// allocation; provider metadata workspace and retained schema use the action
/// grant. This is not an accounting claim for upstream allocator internals.
///
/// # Errors
/// Rejects unsupported formats, malformed/oversized footers, changing source
/// generations, cancellation and insufficient shared capacity.
pub fn inspect_local_columnar_schema(
    path: &Path,
    format: &str,
    session: &crate::resident_session::ResidentVortexSession,
    cancellation: &CancellationToken,
) -> Result<Budgeted<SchemaRef>> {
    demanded::inspect_schema(path, format, session, cancellation)
}

pub(super) fn retain(
    schema: &SchemaRef,
    metadata_bytes: u64,
    session: &crate::resident_session::ResidentVortexSession,
    cancellation: &CancellationToken,
) -> Result<Budgeted<SchemaRef>> {
    let mut bytes = crate::native_payload_schema::names_bytes(schema.fields().len(), |index| {
        schema.field(index).name().as_str()
    })?;
    for field in schema.fields() {
        cancellation.check()?;
        bytes = bytes
            .checked_add(crate::native_payload_schema::arrow_file_metadata_bytes(
                field,
                (session.memory(), cancellation),
            )?)
            .ok_or_else(|| failed("schema metadata size overflow"))?;
    }
    let credit = session.reserve_input_scratch(
        bytes
            .checked_add(metadata_bytes)
            .ok_or_else(|| failed("schema metadata size overflow"))?,
    )?;
    crate::native_payload_schema::unique_names(schema.fields().len(), |i| schema.field(i).name())?;
    Ok(Budgeted::new(Arc::clone(schema), credit))
}

fn failed(error: impl std::fmt::Display) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "metadata schema inspection: {error}; no fallback execution was attempted"
    ))
}
