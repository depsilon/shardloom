//! Price a complete staged region before opening either projection. Input
//! backing, retained key fragments and composed outputs have different lives.

use super::{
    ArrayRef, ColumnSlot, EarlyFilterPlan, KeyBatch, NativeExecutionContext, ReservedVec, Result,
    failed,
};
use crate::{
    local_primitives::native_capacity::bytes, native_payload_schema::names_bytes,
    native_work_sizing::ReaderCost,
};
use shardloom_exec::live_memory::MemoryLease;

/// Established by the physical operation for exactly the selected roots.
/// A window includes all backing allocations, even for a one-row survivor.
pub(in crate::universal_format_io::demanded) struct ProjectionCost {
    pub(in crate::universal_format_io::demanded) cursor: u64,
    pub(in crate::universal_format_io::demanded) window: u64,
    pub(in crate::universal_format_io::demanded) metadata: u64,
    pub(in crate::universal_format_io::demanded) windows: u64,
    pub(in crate::universal_format_io::demanded) max_rows: u64,
}

pub(in crate::universal_format_io::demanded) struct Grant {
    future: MemoryLease,
    descriptors: usize,
    per_window: u64,
    windows: u64,
}

impl EarlyFilterPlan {
    pub(in crate::universal_format_io::demanded) fn admit(
        &self,
        rows: u64,
        key: &ProjectionCost,
        payload: &ProjectionCost,
        (lane, owners): (u64, u64),
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Grant>> {
        context.check_cancelled()?;
        let keep = self.retained_keys.len();
        let windows = if keep == 0 { 1 } else { key.windows };
        let Ok(descriptors) = usize::try_from(windows) else {
            return Ok(None);
        };
        if rows == 0 || windows == 0 || owners == 0 || key.max_rows == 0 {
            return Ok(None);
        }
        let mut per_window = 0;
        let mut wrappers = 0;
        if keep != 0 {
            // A slice may pin the entire input. A gather can overlap its
            // input until the new values, validity and indices are ready.
            per_window = key
                .window
                .saturating_add(key.metadata)
                .saturating_add(bytes::<ArrayRef>(keep.max(8))?);
            wrappers = key
                .metadata
                .saturating_mul(4)
                .saturating_add((keep as u64).saturating_mul(4096))
                .saturating_mul(windows.min(payload.max_rows));
        }
        let held = per_window
            .saturating_mul(windows)
            .saturating_add(bytes::<KeyBatch>(descriptors)?);
        // Runs grow only below the packed-mask size. Promotion overlaps
        // both owners. The payload cursor and its selector share positions.
        let bitmap = rows.div_ceil(8).saturating_add(64);
        let positions = bitmap.saturating_mul(4);
        let gather = key
            .max_rows
            .saturating_mul(8)
            .saturating_add(key.max_rows.div_ceil(8).saturating_mul(4))
            .saturating_add(4096);
        let first = key
            .cursor
            .saturating_add(key.window)
            .saturating_add(key.metadata)
            .saturating_add(gather);
        let names = names_bytes(self.projected_names.len(), |i| &self.projected_names[i])?;
        let slots = self.slots.iter().fold(4096_u64, |size, slot| {
            let text = match slot {
                ColumnSlot::PartitionValue(Some(text)) => text.len() as u64,
                _ => 0,
            };
            size.saturating_add(4096).saturating_add(text)
        });
        let output = payload
            .window
            .saturating_add(payload.metadata.saturating_mul(5))
            .saturating_add(wrappers)
            .saturating_add(names)
            .saturating_add(slots);
        // An ordered receiver can still hold outputs from the previous
        // group when the reader starts the next key cursor.
        let concurrent = ReaderCost::Separate {
            cursor: payload.cursor.max(first).saturating_add(positions),
            batch: output,
        }
        .live(owners);
        let total = held.saturating_add(concurrent);
        if total == u64::MAX || total > lane {
            return Ok(None);
        }
        let Some(mut future) = context.memory().try_reserve(total)? else {
            return Ok(None);
        };
        // Existing decoder, mask and output owners acquire their own exact
        // leases as they are built. Keep every *future* key window paid until
        // that window is issued, without charging the same buffers twice.
        future.resize(held)?;
        Ok(Some(Grant {
            future,
            descriptors,
            per_window,
            windows: key.windows,
        }))
    }
}

impl Grant {
    pub(super) fn descriptors(&mut self) -> Result<ReservedVec<KeyBatch>> {
        ReservedVec::from_admitted(
            self.future.split(bytes::<KeyBatch>(self.descriptors)?)?,
            self.descriptors,
        )
    }

    pub(super) fn begin_window(&mut self) -> Result<()> {
        if self.windows != 0 {
            self.future.resize(
                self.future
                    .bytes()
                    .checked_sub(self.per_window)
                    .ok_or_else(|| failed("key window exceeds retained selection inventory"))?,
            )?;
        }
        Ok(())
    }

    pub(super) fn check_window(&mut self) -> Result<()> {
        self.windows = self
            .windows
            .checked_sub(1)
            .ok_or_else(|| failed("key reader exceeded its admitted window count"))?;
        Ok(())
    }
}
