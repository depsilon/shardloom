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
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::Ordering;

pub(crate) use crate::source_identity::LocalReadMetrics;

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

    pub(crate) fn belongs_to(&self, memory: &LiveMemoryPool) -> bool {
        self.0.memory.owns_same_pool(memory)
    }

    pub(crate) fn identity(&self) -> &Arc<SourceIdentity> {
        &self.0.identity
    }

    pub(crate) fn len(&self) -> u64 {
        self.0.identity.generation.len
    }

    fn read_limit(&self) -> u64 {
        self.0
            .scope
            .as_ref()
            .map_or(u64::MAX, |scope| scope.bytes_per_request())
    }

    /// Reserve one reusable sequential buffer. Capacity respects the held
    /// range and serving envelope. The per-read guard remains authoritative.
    pub(crate) fn read_buffer_credit(&self, start: u64, target: u64) -> Result<MemoryLease> {
        self.0.cancellation.check()?;
        let remaining = self
            .len()
            .checked_sub(start)
            .ok_or_else(|| resident_error("source cursor exceeds its held length"))?;
        let cap = remaining.min(target).min(self.read_limit()).max(1);
        let minimum = cap.min(8192);
        let pool = &self.0.memory;
        let live = pool.snapshot();
        let available = live.limit_bytes.saturating_sub(live.reserved_bytes);
        let capacity = cap.min(available);
        if capacity > minimum
            && let Some(lease) = pool.try_reserve(capacity)?
        {
            return Ok(lease);
        }
        pool.reserve(minimum)
    }

    /// Visit the complete physical file in order with a single credited
    /// allocation, including when the file is larger than the grant.
    pub(crate) fn visit_bytes(&self, mut visit: impl FnMut(&[u8])) -> Result<()> {
        self.0.cancellation.check()?;
        if self.len() == 0 {
            return self.identity().validate();
        }
        let credit = self.read_buffer_credit(0, 1 << 20)?;
        let mut buffer = read_buffer(&credit)?;
        let mut position = 0;
        while position < self.len() {
            let n = usize::try_from((self.len() - position).min(credit.bytes()))
                .map_err(|error| resident_error(&error.to_string()))?;
            self.read_exact_at(&mut buffer[..n], position)?;
            visit(&buffer[..n]);
            position += n as u64;
        }
        self.0.cancellation.check()?;
        self.identity().validate()
    }

    pub(crate) fn metrics(&self) -> &Arc<LocalReadMetrics> {
        &self.0.metrics
    }

    pub(crate) fn read_at(&self, buffer: &mut [u8], start: u64) -> Result<usize> {
        // A decoder can ask Read for more than the scope admits in a single
        // transfer. Return a short read. Fixed ranges use read_exact_at.
        let count = buffer
            .len()
            .min(usize::try_from(self.read_limit()).unwrap_or(usize::MAX));
        self.0.identity.read_at(
            &mut buffer[..count],
            start,
            &self.0.cancellation,
            &self.0.metrics,
            |length| {
                self.0
                    .scope
                    .as_ref()
                    .map(|scope| scope.admit(length))
                    .transpose()
            },
        )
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
        let mut bytes = read_buffer(&credit)?;
        self.read_exact_at(&mut bytes, start)?;
        Ok(Budgeted::new(bytes, credit))
    }
}

fn read_buffer(credit: &MemoryLease) -> Result<Vec<u8>> {
    let length =
        usize::try_from(credit.bytes()).map_err(|error| resident_error(&error.to_string()))?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|error| resident_error(&error.to_string()))?;
    if bytes.capacity() > length {
        return Err(resident_error("source range allocation exceeds admission"));
    }
    bytes.resize(length, 0);
    Ok(bytes)
}

struct OwnedBytes(Budgeted<Vec<u8>>);
impl AsRef<[u8]> for OwnedBytes {
    fn as_ref(&self) -> &[u8] {
        self.0.value().as_slice()
    }
}
