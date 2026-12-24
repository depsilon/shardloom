//! Session-owned immutable native segments, independent of an operation reader.

use super::{SourceIdentity, resident_error};
use crate::owned_buffers::{ReservedHostAllocator, allocation_capacity, retain_credit};
use shardloom_core::{Result, native_file_scan::NativeSourceSegmentCacheSnapshot};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease, OptionalMemoryReclaimer};
use std::sync::{
    Arc, Mutex, MutexGuard, Weak,
    atomic::{AtomicBool, Ordering},
};
use vortex::{
    array::buffer::BufferHandle,
    buffer::ByteBuffer,
    error::{VortexResult, vortex_err},
    layout::segments::SegmentId,
};

#[path = "resident_repeated_segments.rs"]
mod repeated;

const MAX_ENTRIES: usize = 128;
const MAX_BYTES: u64 = 32 << 20;
const MAX_SEGMENT_BYTES: usize = 8 << 20;

struct Entry {
    source: Weak<SourceIdentity>,
    segment: SegmentId,
    buffer: ByteBuffer,
    capacity: u64,
    accessed: u64,
    operation: u64,
    completed: bool,
    accessed_operation: u64,
}

#[derive(Default)]
struct State {
    entries: Vec<Entry>,
    staged: repeated::Staged,
    metadata: Option<MemoryLease>,
    clock: u64,
    epoch: u64,
    evictions: u64,
    invalidations: u64,
    reclamations: u64,
    overflow: bool,
}

impl State {
    fn advance(&mut self) -> VortexResult<u64> {
        self.clock = self
            .clock
            .checked_add(1)
            .ok_or_else(|| vortex_err!("native segment cache access counter overflow"))?;
        Ok(self.clock)
    }

    fn clear(&mut self, invalidate: bool, reclaim: bool) {
        self.overflow |= self
            .evictions
            .checked_add(self.entries.len() as u64)
            .is_none();
        self.evictions = self.evictions.saturating_add(self.entries.len() as u64);
        self.entries = Vec::new();
        self.staged = repeated::Staged::default();
        self.metadata = None;
        self.overflow |= self.epoch.checked_add(1).is_none();
        self.epoch = self.epoch.saturating_add(1);
        if invalidate {
            self.overflow |= self.invalidations.checked_add(1).is_none();
            self.invalidations = self.invalidations.saturating_add(1);
        }
        if reclaim {
            self.overflow |= self.reclamations.checked_add(1).is_none();
            self.reclamations = self.reclamations.saturating_add(1);
        }
    }

    fn evict_one(&mut self, operation: u64) -> VortexResult<bool> {
        let Some(position) = self
            .entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.accessed_operation != operation)
            .min_by_key(|(_, entry)| entry.accessed)
            .map(|(position, _)| position)
        else {
            return Ok(false);
        };
        self.evictions = self
            .evictions
            .checked_add(1)
            .ok_or_else(|| vortex_err!("native segment cache eviction counter overflow"))?;
        self.entries.remove(position);
        Ok(true)
    }
}

pub(super) enum Lookup {
    Disabled,
    Hit {
        buffer: ByteBuffer,
        cross_call: bool,
    },
    Miss {
        epoch: u64,
    },
}

#[derive(Default)]
pub(super) struct CopyOutcome {
    pub(super) copied_bytes: u64,
    pub(super) stored: bool,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
struct Discovery {
    source: Weak<SourceIdentity>,
    owner: Weak<dyn OptionalMemoryReclaimer>,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
struct Discoveries {
    slots: [Option<Discovery>; 8],
    // The retention limit applies to all checked text pages together.
    // Their actual storage remains charged to the session's main pool.
    budget: LiveMemoryPool,
}

pub(super) struct Store {
    enabled: AtomicBool,
    memory: LiveMemoryPool,
    retention: LiveMemoryPool,
    state: Mutex<State>,
    layout_pools: Mutex<Vec<Weak<super::execution_context::ResidentLayoutSlotPool>>>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    coverage: super::columnar_coverage::Store,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    discovery: Mutex<Option<Box<Discoveries>>>,
}

impl std::fmt::Debug for Store {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("NativeSourceSegmentStore")
            .field("enabled", &self.enabled.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl Store {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Arc<Self>> {
        let store = Arc::new(Self {
            enabled: AtomicBool::new(false),
            memory: memory.clone(),
            retention: LiveMemoryPool::new(MAX_BYTES)?,
            state: Mutex::default(),
            layout_pools: Mutex::default(),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            coverage: super::columnar_coverage::Store::new(memory),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
            discovery: Mutex::default(),
        });
        let endpoint: Arc<dyn OptionalMemoryReclaimer> = store.clone();
        let enabled = memory.try_install_optional_reclaimer(Arc::downgrade(&endpoint))?;
        store.enabled.store(enabled, Ordering::Release);
        Ok(store)
    }

    pub(super) fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    // A source can only lend pages to its own held reader. Keep weak
    // endpoints, no paths or retained files. Registration is optional.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(super) fn register_discovery(
        &self,
        source: &Arc<SourceIdentity>,
        owner: Weak<dyn OptionalMemoryReclaimer>,
        limit: u64,
    ) -> Option<LiveMemoryPool> {
        if !self.is_enabled() {
            return None;
        }
        let mut guard = self.discovery.try_lock().ok()?;
        if guard.is_none() {
            *guard = Some(Box::new(Discoveries {
                slots: Default::default(),
                budget: LiveMemoryPool::configurable(limit).ok()?,
            }));
        }
        let current = guard.as_mut()?;
        let source = Arc::downgrade(source);
        if current
            .slots
            .iter()
            .flatten()
            .any(|prior| prior.source.ptr_eq(&source) && prior.owner.strong_count() != 0)
        {
            return None;
        }
        let slot = current.slots.iter_mut().find(|entry| {
            entry
                .as_ref()
                .is_none_or(|prior| prior.owner.strong_count() == 0)
        })?;
        if current.budget.snapshot().limit_bytes != limit {
            current.budget.set_limit_bytes(limit).ok()?;
        }
        *slot = Some(Discovery { source, owner });
        Some(current.budget.clone())
    }

    pub(super) fn register_layout_pool(
        &self,
        pool: Weak<super::execution_context::ResidentLayoutSlotPool>,
    ) {
        if let Ok(mut pools) = self.layout_pools.lock() {
            pools.retain(|existing| existing.strong_count() > 0);
            pools.push(pool);
        }
    }

    fn layout_pool_reserved_bytes(&self) -> (u64, bool) {
        let mut total = 0_u64;
        let mut overflow = false;
        let mut pools = self
            .layout_pools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pools.retain(|existing| {
            if let Some(pool) = existing.upgrade() {
                if let Some(next) = total.checked_add(pool.retained_external_bytes()) {
                    total = next;
                } else {
                    overflow = true;
                }
                true
            } else {
                false
            }
        });
        (total, overflow)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn columnar_coverage(&self) -> Option<&super::columnar_coverage::Store> {
        self.enabled
            .load(Ordering::Acquire)
            .then_some(&self.coverage)
    }

    fn lock(&self) -> VortexResult<MutexGuard<'_, State>> {
        let state = self
            .state
            .lock()
            .map_err(|_| vortex_err!("native segment cache poisoned"))?;
        if state.overflow {
            return Err(vortex_err!("native segment cache counter overflow"));
        }
        Ok(state)
    }

    #[cfg(feature = "vortex-local-primitives")]
    pub(super) fn admit_repeated(
        &self,
        owner: &Arc<SourceIdentity>,
        operation: u64,
        segments: usize,
    ) -> Result<()> {
        if self.is_enabled() {
            self.lock()
                .map_err(|error| resident_error(&error.to_string()))?
                .staged
                .admit(&self.memory, owner, operation, segments)?;
        }
        Ok(())
    }

    pub(super) fn lookup(
        &self,
        source: &Arc<SourceIdentity>,
        segment: SegmentId,
        operation: u64,
    ) -> VortexResult<Lookup> {
        if !self.enabled.load(Ordering::Acquire) {
            return Ok(Lookup::Disabled);
        }
        let mut state = self.lock()?;
        let accessed = state.advance()?;
        let owner = Arc::downgrade(source);
        // A declaration may reuse its own complete immutable segments.
        // Another operation still requires successful publication.
        let slot = state.staged.slot(&owner, operation, segment);
        let repeated = slot.is_some();
        if let Some(Some(buffer)) = slot {
            return Ok(Lookup::Hit {
                buffer: buffer.clone(),
                cross_call: false,
            });
        }
        if let Some(entry) = state.entries.iter_mut().find(|entry| {
            entry.source.ptr_eq(&owner)
                && entry.segment == segment
                && if entry.operation == operation {
                    repeated && !entry.completed
                } else {
                    entry.completed
                }
        }) {
            entry.accessed = accessed;
            entry.accessed_operation = operation;
            return Ok(Lookup::Hit {
                buffer: entry.buffer.clone(),
                cross_call: entry.operation != operation,
            });
        }
        Ok(Lookup::Miss { epoch: state.epoch })
    }

    /// Retain a known-capacity copy. This never stores or borrows a producer,
    /// reader, scope or future; the current operation still returns its input.
    pub(super) fn retain(
        &self,
        source: &Arc<SourceIdentity>,
        segment: SegmentId,
        operation: u64,
        epoch: u64,
        input: &BufferHandle,
    ) -> VortexResult<CopyOutcome> {
        if !self.enabled.load(Ordering::Acquire) {
            return Ok(CopyOutcome::default());
        }
        let Some(input) = input.as_host_opt() else {
            return Ok(CopyOutcome::default());
        };
        if input.is_empty() || input.len() > MAX_SEGMENT_BYTES {
            return Ok(CopyOutcome::default());
        }
        let capacity = allocation_capacity(input.len(), input.alignment())?;
        let Some(retained) = self.reserve_copy(source, segment, operation, epoch, capacity)? else {
            return Ok(CopyOutcome::default());
        };
        // Pool reclamation can run concurrently. Never hold the store lock
        // while allocating/copying; the epoch below prevents stale publication.
        let Some(mut output) = ReservedHostAllocator::new(self.memory.clone())
            .try_allocate(input.len(), input.alignment())?
        else {
            return Ok(CopyOutcome::default());
        };
        output.as_mut_slice().copy_from_slice(input.as_slice());
        let buffer = retain_credit(output.freeze(), retained);
        let mut outcome = CopyOutcome {
            copied_bytes: input.len() as u64,
            stored: false,
        };
        let mut state = self.lock()?;
        if state.epoch != epoch {
            return Ok(outcome);
        }
        let owner = Arc::downgrade(source);
        if state
            .entries
            .iter()
            .any(|entry| entry.source.ptr_eq(&owner) && entry.segment == segment)
        {
            return Ok(outcome);
        }
        // Overflow slots are operation-private. They never displace an
        // earlier consumer or become candidates for cross-call publication.
        if state.entries.len() >= MAX_ENTRIES
            && let Some(slot) = state.staged.slot(&owner, operation, segment)
        {
            if slot.is_none() {
                *slot = Some(buffer);
                outcome.stored = true;
            }
            return Ok(outcome);
        }
        // Another completion may have filled the table during the copy.
        while state.entries.len() >= MAX_ENTRIES {
            if !state.evict_one(operation)? {
                return Ok(outcome);
            }
        }
        let accessed = state.advance()?;
        state.entries.push(Entry {
            source: owner,
            segment,
            buffer,
            capacity,
            accessed,
            operation,
            completed: false,
            accessed_operation: operation,
        });
        outcome.stored = true;
        Ok(outcome)
    }

    /// Admit both table storage and full retained capacity before the copy.
    /// This lock never spans native allocation or copying.
    fn reserve_copy(
        &self,
        source: &Arc<SourceIdentity>,
        segment: SegmentId,
        operation: u64,
        epoch: u64,
        capacity: u64,
    ) -> VortexResult<Option<MemoryLease>> {
        let grant = self.memory.snapshot();
        let limit = (grant.limit_bytes / 16).min(MAX_BYTES);
        if capacity > limit
            || capacity > grant.limit_bytes.saturating_sub(grant.reserved_bytes) / 16
        {
            return Ok(None);
        }
        let mut state = self.lock()?;
        if state.epoch != epoch {
            return Ok(None);
        }
        let owner = Arc::downgrade(source);
        if state
            .entries
            .iter()
            .any(|entry| entry.source.ptr_eq(&owner) && entry.segment == segment)
        {
            return Ok(None);
        }
        if state.metadata.is_none() {
            let bytes = (MAX_ENTRIES * size_of::<Entry>() + 4096) as u64;
            if bytes > grant.limit_bytes.saturating_sub(grant.reserved_bytes) / 16 {
                return Ok(None);
            }
            let Some(credit) = self
                .memory
                .try_reserve(bytes)
                .map_err(|error| vortex_err!("{error}"))?
            else {
                return Ok(None);
            };
            state
                .entries
                .try_reserve_exact(MAX_ENTRIES)
                .map_err(|error| vortex_err!("{error}"))?;
            if state.entries.capacity() > MAX_ENTRIES {
                state.entries = Vec::new();
                return Err(vortex_err!("native segment cache table capacity changed"));
            }
            state.metadata = Some(credit);
        }
        let staged = state.staged.slot(&owner, operation, segment);
        if matches!(staged, Some(Some(_))) {
            return Ok(None);
        }
        let private = staged.is_some();
        while (!private && state.entries.len() >= MAX_ENTRIES)
            || self
                .retention
                .snapshot()
                .reserved_bytes
                .checked_add(capacity)
                .is_none_or(|bytes| bytes > limit)
        {
            if !state.evict_one(operation)? {
                return Ok(None);
            }
        }
        self.retention
            .try_reserve(capacity)
            .map_err(|error| vortex_err!("{error}"))
    }

    fn live_layout_pools(&self) -> Vec<Arc<super::execution_context::ResidentLayoutSlotPool>> {
        let mut pools = self
            .layout_pools
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut live = Vec::with_capacity(pools.len());
        pools.retain(|existing| {
            if let Some(pool) = existing.upgrade() {
                live.push(pool);
                true
            } else {
                false
            }
        });
        live
    }

    #[cfg(feature = "vortex-local-primitives")]
    pub(super) fn finish_reads(&self, operation: u64) -> Result<()> {
        self.lock()
            .map_err(|error| resident_error(&error.to_string()))?
            .staged
            .finish(operation);
        Ok(())
    }

    /// Publish only after the call's final consumer, generation and cancellation
    /// checks. Concurrent and failed operations cannot warm another call.
    pub(super) fn complete_operation(&self, operation: u64) -> Result<()> {
        let mut state = self
            .lock()
            .map_err(|error| resident_error(&error.to_string()))?;
        state.staged.finish(operation);
        for entry in &mut state.entries {
            if entry.operation == operation {
                entry.completed = true;
            }
        }
        drop(state);
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.coverage.complete_operation(operation);
        for pool in self.live_layout_pools() {
            pool.complete_operation(operation);
        }
        Ok(())
    }

    pub(super) fn discard_uncompleted_operation(&self, operation: u64) {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.coverage.discard_uncompleted_operation(operation);
        for pool in self.live_layout_pools() {
            pool.discard_uncompleted_operation(operation);
        }
        if let Ok(mut state) = self.state.lock() {
            state.staged.finish(operation);
            let before = state.entries.len();
            state
                .entries
                .retain(|entry| entry.completed || entry.operation != operation);
            let evicted = (before - state.entries.len()) as u64;
            state.overflow |= state.evictions.checked_add(evicted).is_none();
            state.evictions = state.evictions.saturating_add(evicted);
            if state.entries.is_empty() {
                // Another serving operation can have admitted a copy while
                // the table is still empty. Refunding the table must revoke
                // that admission before it can publish without its credit.
                state.clear(false, false);
            }
        }
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    fn retire_discovery(&self, source: Option<&Arc<SourceIdentity>>) {
        let Ok(mut guard) = self.discovery.try_lock() else {
            return;
        };
        let Some(current) = guard.as_mut() else {
            return;
        };
        // Never run reclaimers while holding the registry lock. Transfer
        // just this reader's endpoint, or all of them under memory pressure.
        let retired = current.slots.each_mut().map(|entry| {
            entry.take_if(|item| {
                source.is_none_or(|identity| {
                    std::ptr::eq(Arc::as_ptr(identity), item.source.as_ptr())
                })
            })
        });
        drop(guard);
        for entry in retired.into_iter().flatten() {
            if let Some(owner) = entry.owner.upgrade() {
                owner.reclaim_optional_memory();
            }
        }
    }

    pub(super) fn invalidate_source(&self, source: &Arc<SourceIdentity>, invalidated: bool) {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
        self.retire_discovery(Some(source));
        if let Ok(mut state) = self.state.lock() {
            let owner = Arc::downgrade(source);
            let before = state.entries.len();
            state.staged.invalidate(&owner);
            state.entries.retain(|entry| !entry.source.ptr_eq(&owner));
            let evicted = (before - state.entries.len()) as u64;
            state.overflow |= state.evictions.checked_add(evicted).is_none()
                || state
                    .invalidations
                    .checked_add(u64::from(invalidated))
                    .is_none()
                || state.epoch.checked_add(1).is_none();
            state.evictions = state.evictions.saturating_add(evicted);
            state.invalidations = state.invalidations.saturating_add(u64::from(invalidated));
            state.epoch = state.epoch.saturating_add(1);
            if state.entries.is_empty() {
                state.entries = Vec::new();
                state.metadata = None;
            }
        }
    }

    pub(super) fn snapshot(&self) -> NativeSourceSegmentCacheSnapshot {
        let (layout_bytes, layout_overflow) = self.layout_pool_reserved_bytes();
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let state_bytes =
            state.metadata.as_ref().map_or(0, MemoryLease::bytes) + state.staged.bytes();
        let (table_reserved_bytes, sum_overflow) = match state_bytes.checked_add(layout_bytes) {
            Some(total) => (total, false),
            None => (u64::MAX, true),
        };
        NativeSourceSegmentCacheSnapshot {
            enabled: self.enabled.load(Ordering::Acquire),
            retained_entries: state.entries.len() as u64,
            table_reserved_bytes,
            retained_capacity_bytes: self.retention.snapshot().reserved_bytes,
            retention_limit_bytes: (self.memory.snapshot().limit_bytes / 16).min(MAX_BYTES),
            evictions: state.evictions,
            invalidations: state.invalidations,
            pressure_reclamations: state.reclamations,
            counters_overflowed: state.overflow || layout_overflow || sum_overflow,
        }
    }

    pub(super) fn validate_evidence(&self) -> Result<NativeSourceSegmentCacheSnapshot> {
        let snapshot = self.snapshot();
        if snapshot.counters_overflowed {
            return Err(resident_error("native segment cache counter overflow"));
        }
        Ok(snapshot)
    }
}

impl OptionalMemoryReclaimer for Store {
    fn reclaim_optional_memory(&self) {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
        self.retire_discovery(None);
        if let Ok(mut state) = self.state.try_lock() {
            state.clear(false, true);
        }
        if let Ok(mut pools) = self.layout_pools.try_lock() {
            pools.retain(|existing| {
                if let Some(pool) = existing.upgrade() {
                    pool.try_clear();
                    true
                } else {
                    false
                }
            });
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.coverage.reclaim();
    }
}

/// The provider returns an opaque `BufferHandle`. Only the store that created
/// a complete allocation can vouch for its capacity and exact visible range.
pub(super) struct ScanHits {
    store: Arc<Store>,
    source: Weak<SourceIdentity>,
    operation: u64,
}

impl ScanHits {
    pub(super) fn new(store: &Arc<Store>, source: &Arc<SourceIdentity>, operation: u64) -> Self {
        Self {
            store: Arc::clone(store),
            source: Arc::downgrade(source),
            operation,
        }
    }

    /// The next scan in this operation may borrow a complete immutable
    /// segment read by a previous phase. This does not publish the entry to
    /// another operation. A different identity, grant or generation misses.
    pub(super) fn staged_segment(
        &self,
        id: SegmentId,
        memory: &LiveMemoryPool,
    ) -> VortexResult<Option<ByteBuffer>> {
        if !self.store.memory.owns_same_pool(memory) {
            return Ok(None);
        }
        let Some(_owner) = self.source.upgrade() else {
            return Ok(None);
        };
        let state = self.store.lock()?;
        Ok(state
            .entries
            .iter()
            .find(|entry| {
                !entry.completed
                    && entry.operation == self.operation
                    && entry.source.ptr_eq(&self.source)
                    && entry.segment == id
            })
            .map(|entry| entry.buffer.clone()))
    }

    /// Return the store's own clone, never a view supplied by the caller.
    /// Both buffers are live during comparison. Eviction or another operation
    /// taking over the entry simply leaves the ordinary bounded copy in place.
    pub(super) fn whole_buffer(
        &self,
        segment: SegmentId,
        received: &ByteBuffer,
        capacity: u64,
        memory: &LiveMemoryPool,
    ) -> VortexResult<Option<ByteBuffer>> {
        if !self.store.memory.owns_same_pool(memory) {
            return Ok(None);
        }
        let Some(_source) = self.source.upgrade() else {
            return Ok(None);
        };
        let state = self.store.lock()?;
        Ok(state
            .entries
            .iter()
            .find(|entry| {
                // The same operation can hold its own uncommitted bytes.
                // Other operations require a completed, observed cache hit.
                let same_operation = entry.operation == self.operation;
                let readable = if same_operation {
                    !entry.completed
                } else {
                    entry.completed
                };
                readable
                    && entry.accessed_operation == self.operation
                    && entry.segment == segment
                    && entry.source.ptr_eq(&self.source)
                    && entry.capacity == capacity
                    && entry.buffer.alignment() == received.alignment()
                    && std::ptr::eq(entry.buffer.as_slice(), received.as_slice())
            })
            .map(|entry| entry.buffer.clone()))
    }
}

#[cfg(test)]
#[path = "resident_source_segment_cache_tests.rs"]
mod tests;
