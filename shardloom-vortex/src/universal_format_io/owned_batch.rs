//! Internal Arrow handoffs retain non-buffer owners through native conversion.
//!
//! This is a lifetime envelope, not an allocation estimator or permission to
//! adopt caller buffers. Producers must admit their allocations before building
//! a batch. The ordinary public Arrow reader remains a compatibility boundary.

use arrow_array::RecordBatch;
#[cfg(feature = "vortex-write")]
use arrow_array::RecordBatchReader;
use arrow_schema::ArrowError;
#[cfg(feature = "vortex-write")]
use arrow_schema::SchemaRef;
use std::{ops::Deref, sync::Arc};
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
use {
    super::demanded::ExactPayload, crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy,
    shardloom_exec::live_memory::LiveMemoryPool,
};

pub(crate) type Owner = Option<Arc<dyn Send + Sync>>;
pub(crate) type BatchResult = std::result::Result<OwnedBatch, ArrowError>;

pub(crate) struct OwnedBatch {
    // Release arrays/schema before their independent structural reservations.
    batch: RecordBatch,
    owner: Owner,
    // Only a controlled decoder can issue this proof. The payload credits
    // travel with the buffers, independently of the batch structure owner.
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    payload: Option<(ExactPayload, LiveMemoryPool)>,
}

impl std::fmt::Debug for OwnedBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnedBatch")
            .field("batch", &self.batch)
            .field("has_owner", &self.owner.is_some())
            .finish_non_exhaustive()
    }
}

impl OwnedBatch {
    pub(crate) fn with_owner(batch: RecordBatch, owner: Arc<dyn Send + Sync>) -> Self {
        let mut owned = Self::from(batch);
        owned.owner = Some(owner);
        owned
    }

    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(super) fn with_payload(mut self, proof: ExactPayload, memory: &LiveMemoryPool) -> Self {
        self.payload = Some((proof, memory.clone()));
        self
    }

    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub(crate) fn ownership(
        &self,
        memory: &LiveMemoryPool,
        policy: ArrowOwnershipPolicy,
    ) -> ArrowOwnershipPolicy {
        match &self.payload {
            Some((proof, pool))
                if policy.allows_zero_copy_transfer() && memory.owns_same_pool(pool) =>
            {
                ArrowOwnershipPolicy::Leased(*proof)
            }
            Some(_) => ArrowOwnershipPolicy::ValidatedCopy,
            None => policy,
        }
    }

    #[cfg(feature = "vortex-write")]
    pub(crate) fn retain(mut self, owner: Arc<dyn Send + Sync>) -> Self {
        self.owner = Some(match self.owner.take() {
            Some(previous) => Arc::new((previous, owner)),
            None => owner,
        });
        self
    }

    pub(crate) fn into_parts(self) -> (RecordBatch, Owner) {
        (self.batch, self.owner)
    }

    /// The caller admits any new structures/payload before this transformation.
    /// Retain the input owner on success; errors drop payload before its owner.
    #[cfg(feature = "vortex-write")]
    pub(crate) fn map<E>(
        mut self,
        transform: impl FnOnce(&RecordBatch) -> std::result::Result<RecordBatch, E>,
    ) -> std::result::Result<Self, E> {
        self.batch = transform(&self.batch)?;
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        {
            self.payload = None;
        }
        Ok(self)
    }
}

impl From<RecordBatch> for OwnedBatch {
    fn from(batch: RecordBatch) -> Self {
        Self {
            batch,
            owner: None,
            #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
            payload: None,
        }
    }
}

impl Deref for OwnedBatch {
    type Target = RecordBatch;

    fn deref(&self) -> &Self::Target {
        &self.batch
    }
}

#[cfg(feature = "vortex-write")]
pub(crate) trait OwnedBatchReader: Iterator<Item = BatchResult> + Send {
    fn schema(&self) -> SchemaRef;
}

#[cfg(feature = "vortex-write")]
pub(crate) struct LegacyReader(pub(crate) Box<dyn RecordBatchReader + Send>);

#[cfg(feature = "vortex-write")]
impl Iterator for LegacyReader {
    type Item = BatchResult;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|batch| batch.map(OwnedBatch::from))
    }
}

#[cfg(feature = "vortex-write")]
impl OwnedBatchReader for LegacyReader {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
}

/// Explicit ordinary Arrow export. Buffer owners survive as usual; callers
/// retaining detached metadata do not receive an internal structural guarantee.
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
pub(crate) struct ArrowReader(pub(crate) Box<dyn OwnedBatchReader>);

#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
impl Iterator for ArrowReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .next()
            .map(|batch| batch.map(|batch| batch.into_parts().0))
    }
}

#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
impl RecordBatchReader for ArrowReader {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
}

/// Metadata-only facade inside the private ingest wrapper. It is never used to
/// execute the owned source and cannot silently masquerade as an empty source.
#[cfg(feature = "vortex-write")]
pub(crate) struct SchemaReader(pub(crate) SchemaRef);

#[cfg(feature = "vortex-write")]
impl Iterator for SchemaReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(Err(ArrowError::InvalidArgumentError(
            "owned ingest reader must be consumed through its ingest source".into(),
        )))
    }
}

#[cfg(feature = "vortex-write")]
impl RecordBatchReader for SchemaReader {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0)
    }
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "owned_batch_tests.rs"]
mod tests;
