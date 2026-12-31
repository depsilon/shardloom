//! Detached, capacity-proved local intake and credited native recomposition.

use super::{
    MemorySourceBounds, MemorySourceOwner, NativeTransferReport, ResidentMemorySource,
    memory_error, native_error,
};
use crate::resident_session::{NativeExecutionContext, ResidentVortexSession};
use shardloom_core::Result;
use shardloom_exec::live_memory::MemoryLease;
use std::sync::Arc;
use vortex::array::{
    ArrayRef, IntoArray as _, arrays::StructArray, dtype::FieldNames, validity::Validity,
};

/// A fresh or previously retained whole intake can account for every
/// backing allocation. Arbitrary reassembled fragments cannot borrow
/// that receipt, even when their visible byte counts happen to match.
#[derive(Clone, Copy)]
pub(crate) enum ColumnarIntake<'a> {
    Complete(&'a ResidentMemorySource),
    Retained(&'a DetachedColumnarBatch),
    Fragments(Option<&'a ResidentMemorySource>),
}

pub(crate) struct DetachedColumnarBatch {
    array: ArrayRef,
    bytes: u64,
    replayable: bool,
    metadata: Arc<MemoryLease>,
}

impl DetachedColumnarBatch {
    // Only the private, validated local Arrow intake issues a capacity receipt.
    pub(super) fn new(source: &ResidentMemorySource, bytes: u64) -> Self {
        Self {
            array: source.0.array.clone(),
            bytes,
            replayable: source.0.local_batch_capacity == Some(bytes),
            metadata: Arc::clone(
                source
                    .0
                    .metadata
                    .as_ref()
                    .expect("columnar intake metadata"),
            ),
        }
    }

    pub(crate) fn retained_bytes(&self) -> u64 {
        self.bytes
    }
    pub(crate) fn metadata_bytes(&self) -> u64 {
        self.metadata.bytes()
    }
    pub(crate) fn dtype(&self) -> &vortex::array::dtype::DType {
        self.array.dtype()
    }
    pub(crate) fn rows(&self) -> usize {
        self.array.len()
    }
    pub(crate) fn columns(&self) -> usize {
        self.array.slots().len().saturating_sub(1)
    }
    pub(crate) fn column(&self, index: usize) -> Result<&ArrayRef> {
        self.array
            .slots()
            .get(index + 1)
            .and_then(Option::as_ref)
            .ok_or_else(|| memory_error("native column coverage omitted its field"))
    }
}

impl ResidentMemorySource {
    pub(crate) fn columnar_metadata_bytes(&self) -> u64 {
        self.0.metadata.as_ref().map_or(0, |credit| credit.bytes())
    }
    /// Recompose already admitted field fragments without flattening them.
    /// A retained child or detached offset buffer keeps the composition grant.
    pub(crate) fn retain_columnar_fragments(
        mut chunks: Vec<ArrayRef>,
        metadata: &Arc<MemoryLease>,
    ) -> Result<ArrayRef> {
        let first = chunks
            .first()
            .ok_or_else(|| memory_error("native coverage field has no fragments"))?;
        if chunks.len() == 1 {
            return super::retain_columnar_metadata(first, metadata);
        }
        let dtype = first.dtype().clone();
        for chunk in &mut chunks {
            *chunk = super::retain_columnar_metadata(chunk, metadata)?;
        }
        super::batches::owned_chunks(chunks.into_iter(), dtype, metadata)?
            .with_retained_owner(metadata.clone())
            .map_err(native_error)
    }

    /// Reserve the schema and fragment wrappers together before sharing any
    /// arrays. Cold delivery can already use the decoded source. Its extra
    /// wrappers exist only to allow optional retention.
    pub(crate) fn composition_bytes(names: &[&str], extra: u64) -> Result<u64> {
        crate::native_payload_schema::names_bytes(names.len(), |i| names[i])?
            .checked_add(extra)
            .ok_or_else(|| memory_error("native column coverage composition overflow"))
    }

    /// The caller provides only slices of validated, credited native intake.
    /// Each independent field wrapper retains the new composition metadata.
    pub(crate) fn from_columnar_coverage(
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        names: &[&str],
        rows: usize,
        credit: MemoryLease,
        intake: ColumnarIntake<'_>,
        build: impl FnOnce(&Arc<MemoryLease>) -> Result<Vec<ArrayRef>>,
    ) -> Result<Self> {
        session.validate_execution_context(context)?;
        crate::native_payload_schema::unique_names(names.len(), |index| names[index])?;
        let metadata = Arc::new(credit);
        let columns = build(&metadata)?;
        let array = StructArray::try_new(
            FieldNames::from(names.to_vec()),
            columns,
            rows,
            Validity::NonNullable,
        )
        .map_err(native_error)?
        .into_array();
        let input_logical_bytes = usize::try_from(array.nbytes()).map_err(native_error)?;
        context.check_cancelled()?;
        let (read, local_batch_capacity) = match intake {
            ColumnarIntake::Complete(source) => (
                Some(&source.0),
                source
                    .0
                    .local_batch_capacity
                    .and_then(|bytes| bytes.checked_add(metadata.bytes())),
            ),
            ColumnarIntake::Retained(batch) => (
                None,
                batch
                    .bytes
                    .checked_add(metadata.bytes())
                    .filter(|_| batch.replayable),
            ),
            ColumnarIntake::Fragments(source) => (source.map(|s| &s.0), None),
        };
        Ok(Self(Arc::new(MemorySourceOwner {
            bounds: MemorySourceBounds {
                max_input_rows: rows.max(1),
                max_input_bytes: input_logical_bytes.max(1),
                max_output_rows: rows.max(1),
                ..MemorySourceBounds::default()
            },
            session: session.clone(),
            input_logical_bytes,
            intake_payload_bytes_copied: 0,
            intake_columnar_buffer_bytes_copied: read
                .map_or(0, |source| source.intake_columnar_buffer_bytes_copied),
            intake_columnar_copy_reasons: read.map_or_else(Default::default, |source| {
                source.intake_columnar_copy_reasons
            }),
            intake_columnar_buffer_bytes_transferred: read
                .map_or(0, |source| source.intake_columnar_buffer_bytes_transferred),
            intake_columnar_buffer_regions_transferred: read.map_or(0, |source| {
                source.intake_columnar_buffer_regions_transferred
            }),
            intake_columnar_allocation_bytes_transferred: read.map_or(0, |source| {
                source.intake_columnar_allocation_bytes_transferred
            }),
            transfer_report: NativeTransferReport::default(),
            local_batch_capacity,
            array,
            metadata: Some(metadata),
            is_batch: true,
            generated_range: None,
        })))
    }
}
