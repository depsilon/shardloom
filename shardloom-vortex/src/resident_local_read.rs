//! Positional compatibility reads under the resident operation's native owner.

use super::{
    SourceIdentity,
    io_ownership::{IoScope, ReaderOwner},
    resident_error,
};
use bytes::Bytes;
use shardloom_core::Result;
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{Budgeted, LiveMemoryPool, MemoryLease},
};
use std::{
    os::unix::fs::FileExt as _,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Default)]
pub(crate) struct LocalReadMetrics {
    pub(crate) requests: AtomicU64,
    pub(crate) bytes: AtomicU64,
    #[cfg(test)]
    pub(crate) readers: AtomicU64,
    #[cfg(test)]
    pub(crate) completed_ranges: std::sync::OnceLock<std::sync::Mutex<Vec<(u64, u64)>>>,
}

#[derive(Clone)]
pub(crate) struct OwnedLocalRead(Arc<Reader>);

struct Reader {
    identity: Arc<SourceIdentity>,
    memory: LiveMemoryPool,
    cancellation: CancellationToken,
    metrics: Arc<LocalReadMetrics>,
    scope: Option<Arc<IoScope>>,
    _owner: Option<Arc<ReaderOwner>>,
    _metadata: MemoryLease,
}

impl OwnedLocalRead {
    /// Explicit full-source ingestion uses a synchronous, single-reader I/O
    /// scope. It shares source buffers/cancellation with the supplied grant;
    /// it is not counted as a native query execution.
    pub(crate) fn sequential(
        identity: Arc<SourceIdentity>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        metrics: Arc<LocalReadMetrics>,
    ) -> Result<Self> {
        let budget = super::io_ownership::IoBudget::new(1, memory.snapshot().limit_bytes);
        let scope = IoScope::new(budget, memory, cancellation.clone())?;
        Self::new(identity, memory, cancellation, metrics, Some(scope))
    }

    pub(crate) fn metadata(
        identity: Arc<SourceIdentity>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        Self::new(
            identity,
            memory,
            cancellation,
            Arc::new(LocalReadMetrics::default()),
            None,
        )
    }

    pub(super) fn new(
        identity: Arc<SourceIdentity>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        metrics: Arc<LocalReadMetrics>,
        scope: Option<Arc<IoScope>>,
    ) -> Result<Self> {
        cancellation.check()?;
        identity.validate()?;
        let metadata = memory.reserve(4096)?;
        let owner = scope
            .as_ref()
            .map(|scope| scope.retain_reader(memory))
            .transpose()?;
        #[cfg(test)]
        metrics.readers.fetch_add(1, Ordering::Relaxed);
        Ok(Self(Arc::new(Reader {
            identity,
            memory: memory.clone(),
            cancellation: cancellation.clone(),
            metrics,
            scope,
            _owner: owner,
            _metadata: metadata,
        })))
    }

    pub(crate) fn identity(&self) -> &Arc<SourceIdentity> {
        &self.0.identity
    }

    pub(crate) fn len(&self) -> u64 {
        self.0.identity.generation.len
    }

    #[cfg(all(feature = "universal-format-io", feature = "vortex-write"))]
    pub(crate) fn read_buffer_hint(&self) -> u64 {
        self.0
            .scope
            .as_ref()
            .map_or(u64::MAX, |scope| scope.bytes_per_request())
    }

    pub(crate) fn metrics(&self) -> &Arc<LocalReadMetrics> {
        &self.0.metrics
    }

    pub(crate) fn read_at(&self, buffer: &mut [u8], start: u64) -> Result<usize> {
        self.0.cancellation.check()?;
        self.0.identity.validate()?;
        if start > self.len() {
            return Err(resident_error("source read begins beyond its held length"));
        }
        let length = buffer
            .len()
            .min(usize::try_from(self.len() - start).unwrap_or(usize::MAX));
        let _job = self
            .0
            .scope
            .as_ref()
            .map(|scope| scope.admit(length))
            .transpose()?;
        let count = self
            .0
            .identity
            .file
            .read_at(&mut buffer[..length], start)
            .map_err(|error| resident_error(&error.to_string()))?;
        self.0.metrics.requests.fetch_add(1, Ordering::Relaxed);
        #[cfg(test)]
        if let Some(ranges) = self.0.metrics.completed_ranges.get() {
            ranges.lock().unwrap().push((start, count as u64));
        }
        self.0
            .metrics
            .bytes
            .fetch_add(count as u64, Ordering::Relaxed);
        self.0.cancellation.check()?;
        self.0.identity.validate()?;
        Ok(count)
    }

    /// Positional reads for fixed framing and already admitted payload buffers.
    pub(crate) fn read_exact_at(&self, bytes: &mut [u8], start: u64) -> Result<()> {
        let mut offset = 0;
        while offset < bytes.len() {
            let read = self.read_at(&mut bytes[offset..], start + offset as u64)?;
            if read == 0 {
                return Err(resident_error("source range ended before its held length"));
            }
            offset += read;
        }
        Ok(())
    }

    pub(crate) fn bytes(&self, start: u64, length: usize) -> Result<Bytes> {
        Ok(Bytes::from_owner(OwnedBytes(
            self.allocation(start, length)?,
        )))
    }

    /// The private reader may keep this exact allocation and its lease in a
    /// sealed batch until native admission instead of obscuring its capacity.
    pub(crate) fn allocation(&self, start: u64, length: usize) -> Result<Budgeted<Vec<u8>>> {
        if start
            .checked_add(length as u64)
            .is_none_or(|end| end > self.len())
        {
            return Err(resident_error("source range exceeds its held length"));
        }
        self.0.cancellation.check()?;
        let credit = self.0.memory.reserve(length as u64)?;
        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(length)
            .map_err(|error| resident_error(&error.to_string()))?;
        if bytes.capacity() > length {
            return Err(resident_error("source range allocation exceeds admission"));
        }
        bytes.resize(length, 0);
        self.read_exact_at(&mut bytes, start)?;
        Ok(Budgeted::new(bytes, credit))
    }
}

struct OwnedBytes(Budgeted<Vec<u8>>);
impl AsRef<[u8]> for OwnedBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.value().as_slice()
    }
}
