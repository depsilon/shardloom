//! Retain selected key fragments across independent payload batch boundaries.
//! No key rows are consumed until the complete output is admitted.
#[cfg(all(test, debug_assertions))]
#[path = "early_filter_tests.rs"]
mod tests;

use super::{
    ColumnSlot, NativeExecutionContext, ResidentMemorySource, ResidentVortexSession, Result,
    SourceFilterSatisfaction, failed,
};
use crate::local_primitives::native_capacity::ReservedVec;
use crate::resident_memory_source::retain_columnar_metadata;
use shardloom_exec::live_memory::MemoryLease;
use std::sync::Arc;
use vortex::array::{
    ArrayRef, IntoArray as _,
    arrays::{ConstantArray, Struct, struct_::StructArrayExt as _},
    dtype::{DType, Nullability},
    scalar::Scalar,
};

pub(super) struct KeyBatch {
    pub(super) rows: usize,
    pub(super) columns: ReservedVec<ArrayRef>,
    pub(super) metadata_bytes: u64,
}

pub(in crate::universal_format_io::demanded) struct StagedKeyStream {
    chunks: std::vec::IntoIter<KeyBatch>,
    _credit: MemoryLease,
    offset: usize,
    slots: Vec<ColumnSlot>,
    projected_names: Vec<String>,
    pub(in crate::universal_format_io::demanded) filter_satisfaction: SourceFilterSatisfaction,
    // Keep the successful decoder small. Only the exceptional path must
    // preserve a failure while the consumer drains the validated prefix.
    pub(super) pending_error: Option<Box<shardloom_core::ShardLoomError>>,
}

struct Window<'a> {
    batches: &'a [KeyBatch],
    first: usize,
    last_end: usize,
}

impl Window<'_> {
    fn key(
        &self,
        index: usize,
        metadata: &Arc<MemoryLease>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let mut fragments = Vec::new();
        if self.batches.len() > 1 {
            fragments
                .try_reserve_exact(self.batches.len())
                .map_err(failed)?;
            if fragments.capacity() > self.batches.len() {
                return Err(failed("staged key slices exceeded their credit"));
            }
        }
        for (i, batch) in self.batches.iter().enumerate() {
            context.check_cancelled()?;
            let array = batch
                .columns
                .values
                .get(index)
                .filter(|a| a.len() == batch.rows)
                .ok_or_else(|| failed("staged key column is absent or changed extent"))?;
            let start = if i == 0 { self.first } else { 0 };
            let end = if i + 1 == self.batches.len() {
                self.last_end
            } else {
                batch.rows
            };
            let chunk = if start == 0 && end == batch.rows {
                array.clone()
            } else {
                array.slice(start..end).map_err(failed)?
            };
            if self.batches.len() == 1 {
                return retain_columnar_metadata(&chunk, metadata);
            }
            fragments.push(chunk);
        }
        ResidentMemorySource::retain_columnar_fragments(fragments, metadata)
    }

    fn metadata(&self, payload: &ResidentMemorySource, slots: &[ColumnSlot]) -> Result<u64> {
        let overflow = || failed("staged key composition metadata overflow");
        // Each source envelope covers its variable buffer descriptors. Each
        // projected field needs a separate wrapper in every contributing batch.
        let mut total = payload
            .columnar_metadata_bytes()
            .checked_mul(4)
            .and_then(|n| n.checked_add(4096))
            .and_then(|n| n.checked_add((slots.len() as u64).checked_mul(4096)?))
            .ok_or_else(overflow)?;
        for batch in self.batches {
            total = batch
                .metadata_bytes
                .checked_mul(4)
                .and_then(|n| n.checked_add((batch.columns.values.len() as u64).checked_mul(4096)?))
                .and_then(|n| total.checked_add(n))
                .ok_or_else(overflow)?;
        }
        for slot in slots {
            if let ColumnSlot::PartitionValue(Some(text)) = slot {
                total = total.checked_add(text.len() as u64).ok_or_else(overflow)?;
            }
        }
        Ok(total)
    }
}

impl StagedKeyStream {
    pub(super) fn new(
        chunks: ReservedVec<KeyBatch>,
        slots: Vec<ColumnSlot>,
        projected_names: Vec<String>,
        filter_satisfaction: SourceFilterSatisfaction,
    ) -> Self {
        let (values, credit) = chunks.into_parts();
        Self {
            chunks: values.into_iter(),
            _credit: credit,
            offset: 0,
            slots,
            projected_names,
            filter_satisfaction,
            pending_error: None,
        }
    }

    pub(in crate::universal_format_io::demanded) fn check_complete(&self) -> Result<()> {
        if self.offset != 0 || self.chunks.len() != 0 {
            return Err(failed(
                "payload ended before all staged key rows were consumed",
            ));
        }
        if let Some(error) = &self.pending_error {
            return Err((**error).clone());
        }
        Ok(())
    }

    fn window(&self, rows: usize, context: &NativeExecutionContext<'_>) -> Result<Window<'_>> {
        let chunks = self.chunks.as_slice();
        let mut remaining = rows;
        for (i, batch) in chunks.iter().enumerate() {
            context.check_cancelled()?;
            let start = if i == 0 { self.offset } else { 0 };
            let available = batch
                .rows
                .checked_sub(start)
                .filter(|n| *n > 0)
                .ok_or_else(|| failed("invalid staged key batch extent"))?;
            if remaining <= available {
                return Ok(Window {
                    batches: &chunks[..=i],
                    first: self.offset,
                    last_end: start + remaining,
                });
            }
            remaining -= available;
        }
        Err(failed("Stage 1 key stream ended before Stage 2 payload"))
    }

    pub(in crate::universal_format_io::demanded) fn compose_batch(
        &mut self,
        payload_source: &ResidentMemorySource,
        rows: usize,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ResidentMemorySource> {
        if rows == 0 || payload_source.row_count() != rows {
            return Err(failed("payload changed its admitted row extent"));
        }
        let window = self.window(rows, context)?;
        let metadata_bytes = window.metadata(payload_source, &self.slots)?;
        let names = self
            .projected_names
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>();
        let composed = ResidentMemorySource::from_columnar_coverage(
            session,
            context,
            &names,
            rows,
            context
                .memory()
                .reserve(ResidentMemorySource::composition_bytes(
                    &names,
                    metadata_bytes,
                )?)?,
            crate::resident_memory_source::ColumnarIntake::Fragments(Some(payload_source)),
            |metadata| {
                let payload = payload_source
                    .batch_array(context)?
                    .as_opt::<Struct>()
                    .ok_or_else(|| failed("Stage 2 payload batch is not a native struct array"))?;
                self.slots
                    .iter()
                    .map(|slot| {
                        context.check_cancelled()?;
                        match slot {
                            ColumnSlot::Key(k) => window.key(*k, metadata, context),
                            ColumnSlot::Payload(p) => {
                                retain_columnar_metadata(payload.unmasked_field(*p), metadata)
                            }
                            ColumnSlot::PartitionValue(value) => {
                                let scalar = match value {
                                    Some(text) => Scalar::from(text.as_str())
                                        .cast(&DType::Utf8(Nullability::Nullable))
                                        .map_err(failed)?,
                                    None => Scalar::null(DType::Utf8(Nullability::Nullable)),
                                };
                                retain_columnar_metadata(
                                    &ConstantArray::new(scalar, rows).into_array(),
                                    metadata,
                                )
                            }
                            ColumnSlot::MissingNull(dtype) => {
                                let col = ConstantArray::new(Scalar::null(dtype.clone()), rows)
                                    .into_array();
                                retain_columnar_metadata(&col, metadata)
                            }
                        }
                    })
                    .collect()
            },
        )?;
        let consumed = window.batches.len();
        let last_rows = window.batches[consumed - 1].rows;
        let partial = window.last_end < last_rows;
        self.offset = if partial { window.last_end } else { 0 };
        for _ in 0..consumed - usize::from(partial) {
            self.chunks.next();
        }
        Ok(composed)
    }
}
