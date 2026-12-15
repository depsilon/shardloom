//! Reserve candidate state and key scratch inside the query's memory grant.

use super::{Result, ShardLoomError, SortRowCandidate, vortex_error};
use shardloom_core::StatValue;
use shardloom_exec::live_memory::MemoryLease;
use vortex::{
    array::{
        ArrayRef, IntoArray as _,
        arrays::{VarBinViewArray, varbinview::VarBinViewArrayExt as _},
        dtype::DType,
    },
    mask::Mask,
};

fn failed(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native sort memory: {reason}; no fallback execution was attempted"
    ))
}

/// Reserve before the sort kernel allocates scalar key scratch.
/// The selected keys remain accounted separately from the native payload buffers.
pub(super) fn scratch_bytes(
    rows: usize,
    columns: &mut [ArrayRef],
    context: &mut vortex::array::ExecutionCtx,
) -> Result<u64> {
    let mut bytes = scalar_scratch_bytes(rows, columns.len());
    for field in columns {
        if matches!(field.dtype(), DType::Utf8(_)) {
            // Scalar access can execute a compressed array once for every row.
            // Read native view lengths after one provider decode instead. The
            // optimized Top-K path shares its already decoded columns directly.
            let values = field
                .clone()
                .execute::<VarBinViewArray>(context)
                .map_err(vortex_error)?;
            let valid = values
                .varbinview_validity()
                .execute_mask(values.len(), context)
                .map_err(vortex_error)?;
            if values.len() != rows || values.dtype() != field.dtype() {
                return Err(failed("sort scratch provider changed type or length"));
            }
            bytes = add_utf8_scratch_bytes(bytes, &values, &valid, 0..values.len())?;
            // Keep the view already paid for when general materialization runs.
            *field = values.into_array();
        }
    }
    Ok(bytes)
}

pub(super) fn scalar_scratch_bytes(rows: usize, columns: usize) -> u64 {
    (rows as u64)
        .saturating_mul(columns as u64)
        .saturating_mul(256)
        .saturating_add(64 * 1024)
}

pub(super) fn add_utf8_scratch_bytes(
    bytes: u64,
    values: &VarBinViewArray,
    valid: &Mask,
    mut rows: impl Iterator<Item = usize>,
) -> Result<u64> {
    if valid.len() != values.len() {
        return Err(failed("sort scratch validity changed length"));
    }
    // Measure native descriptors, including repeated shared views. Null payload
    // bytes are unobserved and must neither be read nor force a reservation.
    let views = values.views();
    rows.try_fold(bytes, |total, row| {
        let view = views
            .get(row)
            .ok_or_else(|| failed("sort scratch row outside column"))?;
        if valid.value(row) {
            total
                .checked_add(u64::from(view.len()).saturating_mul(4))
                .ok_or_else(|| failed("sort scratch size overflow"))
        } else {
            Ok(total)
        }
    })
}

pub(super) fn reserve_candidates(
    memory: &mut MemoryLease,
    candidates: &[SortRowCandidate],
    scratch_bytes: u64,
    arrays_read: usize,
) -> Result<()> {
    let retained = candidates.iter().fold(0_u64, |total, row| {
        row.values
            .iter()
            .fold(total.saturating_add(256), |total, value| {
                total.saturating_add(match value {
                    StatValue::Utf8(value) => 128_u64.saturating_add(value.len() as u64),
                    _ => 128,
                })
            })
    });
    // A truncated candidate vector retains capacity. Keep the high-water grant
    // until the operator retires instead of shrinking it to the current length.
    let bytes = retained
        .saturating_add(scratch_bytes)
        .saturating_mul(2)
        .saturating_add((arrays_read as u64 + 1).saturating_mul(8192));
    memory.resize(memory.bytes().max(bytes))
}
