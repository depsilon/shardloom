//! Reservation ownership at the native Vortex host-allocation boundary.
//!
//! Only allocations made through this provider are charged. This does not claim
//! to cover arbitrary upstream allocations, imported arrays, or process RSS.

use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use vortex::{
    array::memory::{
        DefaultHostAllocator, HostAllocator, HostBufferMut, HostMemoryReservation,
        WritableHostBuffer,
    },
    buffer::{Alignment, ByteBuffer},
    error::{VortexResult, vortex_err},
};

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "owned_buffers_credit.rs"]
mod credit;
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) use credit::retain_allocator_credit;

#[cfg(all(test, feature = "vortex-local-primitives"))]
static KERNEL_INITIALIZATIONS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// Array builders that only hold owned buffers need the built-in Vortex
/// validation kernels. Reuse their registry, never a session's mutable
/// allocator or the state of a query. Builders with an execution context
/// already in hand should pass it through directly.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn construction_context(
    allocator: &vortex::array::memory::HostAllocatorRef,
) -> vortex::array::ExecutionCtx {
    use std::sync::{Arc, LazyLock};
    use vortex::{
        array::{
            VortexSessionExecute as _, memory::HostMemorySessionExt as _,
            optimizer::kernels::KernelSession,
        },
        session::VortexSession,
    };

    static BUILTINS: LazyLock<KernelSession> = LazyLock::new(|| {
        #[cfg(test)]
        KERNEL_INITIALIZATIONS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        KernelSession::default()
    });
    let session = VortexSession::empty();
    session.register(BUILTINS.clone());
    session
        .with_host_allocator(Arc::clone(allocator))
        .create_execution_ctx()
}

#[derive(Debug, Clone)]
pub struct ReservedHostAllocator {
    memory: LiveMemoryPool,
}

impl ReservedHostAllocator {
    #[must_use]
    pub const fn new(memory: LiveMemoryPool) -> Self {
        Self { memory }
    }

    /// Budget refusal of optional native retention is not an allocation error.
    /// Successful buffers retain the same full-capacity owner as required ones.
    #[cfg(any(
        feature = "vortex-write",
        all(feature = "vortex-local-primitives", unix)
    ))]
    pub(crate) fn try_allocate(
        &self,
        len: usize,
        alignment: Alignment,
    ) -> VortexResult<Option<WritableHostBuffer>> {
        let capacity = allocation_capacity(len, alignment)?;
        let Some(lease) = self
            .memory
            .try_reserve(capacity)
            .map_err(|error| vortex_err!("optional native host allocation: {error}"))?
        else {
            return Ok(None);
        };
        let buffer = DefaultHostAllocator.allocate(len, alignment)?;
        Ok(Some(WritableHostBuffer::new(Box::new(
            ReservedWritableBuffer { buffer, lease },
        ))))
    }
}

/// Keep most of the current grant for required state and output. An
/// optional owner still has to acquire its own reservation atomically.
#[cfg(any(
    feature = "vortex-write",
    all(feature = "vortex-local-primitives", unix)
))]
pub(crate) fn has_headroom(memory: &LiveMemoryPool, required: u64) -> bool {
    required <= optional_headroom(memory)
}

#[cfg(any(
    feature = "vortex-write",
    all(feature = "vortex-local-primitives", unix)
))]
pub(crate) fn optional_headroom(memory: &LiveMemoryPool) -> u64 {
    let budget = memory.snapshot();
    budget.limit_bytes.saturating_sub(budget.reserved_bytes) / 16
}

pub(crate) fn allocation_capacity(len: usize, alignment: Alignment) -> VortexResult<u64> {
    len.checked_add(alignment.max(Alignment::DEFAULT_ALIGNMENT).as_usize())
        .and_then(|size| u64::try_from(size).ok())
        .ok_or_else(|| vortex_err!("native host allocation size overflow"))
}

impl HostAllocator for ReservedHostAllocator {
    fn allocate(&self, len: usize, alignment: Alignment) -> VortexResult<WritableHostBuffer> {
        // Pinned Vortex 0.93 DefaultHostAllocator requests len + preferred
        // alignment bytes. Charge that capacity, not just the logical slice.
        let capacity = allocation_capacity(len, alignment)?;
        let lease = reserve(&self.memory, capacity)?;
        let buffer = DefaultHostAllocator.allocate(len, alignment)?;
        Ok(WritableHostBuffer::new(Box::new(ReservedWritableBuffer {
            buffer,
            lease,
        })))
    }

    fn reserve_external(&self, len: usize) -> VortexResult<HostMemoryReservation> {
        let bytes = u64::try_from(len)
            .map_err(|_| vortex_err!("native external reservation size overflow"))?;
        Ok(HostMemoryReservation::new(reserve(&self.memory, bytes)?))
    }
}

#[derive(Debug)]
struct OwnedReservationDenied(shardloom_core::ShardLoomError);

pub(crate) fn reserve(memory: &LiveMemoryPool, bytes: u64) -> VortexResult<MemoryLease> {
    memory
        .reserve(bytes)
        .map_err(|error| vortex_err!(External: OwnedReservationDenied(error)))
}

impl std::fmt::Display for OwnedReservationDenied {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

impl std::error::Error for OwnedReservationDenied {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.0)
    }
}

#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn is_owned_reservation_denial(mut error: &(dyn std::error::Error + 'static)) -> bool {
    loop {
        if let Some(denial) = error.downcast_ref::<OwnedReservationDenied>() {
            return matches!(
                denial.0,
                shardloom_core::ShardLoomError::MemoryReservationDenied(_)
            );
        }
        let Some(source) = error.source() else {
            return false;
        };
        error = source;
    }
}

struct ReservedWritableBuffer {
    buffer: WritableHostBuffer,
    lease: MemoryLease,
}

// Only the allocator which paid for the actual storage can issue this
// proof. A separate metadata lease, even of equal size, cannot qualify.
#[cfg(all(feature = "vortex-local-primitives", unix))]
struct HostAllocation {
    len: usize,
    lease: MemoryLease,
}

/// Borrow only for alias detection within one diagnostic observation.
#[cfg(all(feature = "native-plan-observation", unix))]
pub(crate) fn value_lease<'a>(
    buffer: &'a ByteBuffer,
    memory: &LiveMemoryPool,
) -> Option<&'a MemoryLease> {
    let owner = buffer.retained_owner::<HostAllocation>()?;
    owner
        .lease
        .pool()
        .owns_same_pool(memory)
        .then_some(&owner.lease)
}

/// A bounded view can keep the complete source segment alive. This is a
/// retention cost, never proof that the view covers all the allocation.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn backing_allocation_bytes(
    buffer: &ByteBuffer,
    memory: &LiveMemoryPool,
) -> Option<u64> {
    let owner = buffer.retained_owner::<HostAllocation>()?;
    owner
        .lease
        .pool()
        .owns_same_pool(memory)
        .then(|| owner.lease.bytes())
}

/// Capacity pinned by one complete native host allocation, if provable.
/// The owner is attached to the immutable buffer at freeze. A shortened view
/// shares that owner but cannot recover a larger extent. Extra lifetime
/// obligations (for example, a delivery credit) hide the proof. A whole
/// but over-aligned buffer must not pin more than an independent copy.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn whole_allocation(buffer: &ByteBuffer, memory: &LiveMemoryPool) -> Option<u64> {
    let owner = buffer.retained_owner::<HostAllocation>()?;
    let capacity = owner.lease.bytes();
    (owner.len == buffer.len()
        && owner.lease.pool().owns_same_pool(memory)
        && allocation_capacity(buffer.len(), Alignment::DEFAULT_ALIGNMENT).ok() == Some(capacity))
    .then_some(capacity)
}

impl HostBufferMut for ReservedWritableBuffer {
    fn len(&self) -> usize {
        self.buffer.len()
    }

    fn alignment(&self) -> Alignment {
        self.buffer.alignment()
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buffer.as_mut_slice()
    }

    fn freeze(self: Box<Self>) -> ByteBuffer {
        let Self { buffer, lease } = *self;
        let buffer = buffer.freeze();
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        {
            let owner = HostAllocation {
                len: buffer.len(),
                lease,
            };
            buffer.with_typed_retained_owner(std::sync::Arc::new(owner))
        }
        #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
        buffer.with_retained_owner(std::sync::Arc::new(lease))
    }
}

/// Keep a pre-reserved native metadata owner with an existing required buffer.
/// No payload copy is needed; clones of this buffer retain both reservations.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn retain_credit(buffer: ByteBuffer, lease: MemoryLease) -> ByteBuffer {
    buffer.with_retained_owner(std::sync::Arc::new(lease))
}

/// Retain one admitted provider allocation across all of its native buffers.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn retain_shared_credit(
    buffer: ByteBuffer,
    lease: std::sync::Arc<MemoryLease>,
) -> ByteBuffer {
    buffer.with_retained_owner(lease)
}

/// Keep the admitted backing owner even for a zero-row Boolean/validity array.
/// Pinned `BoolArray::try_new` shrinks the `BitBuffer` through an empty slice,
/// discarding its owner. The checked handle constructor preserves that owner.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn bool_array_with_retained_buffer(
    bits: vortex::buffer::BitBuffer,
    validity: vortex::array::validity::Validity,
) -> VortexResult<vortex::array::arrays::BoolArray> {
    let (offset, len, buffer) = bits.into_inner();
    vortex::array::arrays::BoolArray::try_new_from_handle(
        vortex::array::buffer::BufferHandle::new_host(buffer),
        offset,
        len,
        validity,
    )
}

/// Retain the constructing allocator on an empty array so schema credit also
/// survives empty array slices, which may detach their underlying byte buffers.
/// Bare buffer clones retain their own owners separately. No source payload is copied.
#[cfg(feature = "vortex-local-primitives")]
pub(crate) fn retain_empty_array_credit(
    array: vortex::array::ArrayRef,
    allocator: &vortex::array::memory::HostAllocatorRef,
) -> VortexResult<vortex::array::ArrayRef> {
    if array.is_empty() {
        array.with_retained_owner(std::sync::Arc::new(std::sync::Arc::clone(allocator)))
    } else {
        Ok(array)
    }
}

/// Attach structural metadata credit to every buffer in a native result tree.
/// A surviving child, slice or clone keeps the shared credit alive independently
/// of the producer and of the allocator used while constructing the tree.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn with_credit(
    allocator: vortex::array::memory::HostAllocatorRef,
    lease: MemoryLease,
) -> vortex::array::memory::HostAllocatorRef {
    with_shared_credit(allocator, std::sync::Arc::new(lease))
}

/// Share one metadata owner with the source handle and every allocated buffer.
/// A weak reference to this owner can prove that all input aliases were released.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn with_shared_credit(
    allocator: vortex::array::memory::HostAllocatorRef,
    lease: std::sync::Arc<MemoryLease>,
) -> vortex::array::memory::HostAllocatorRef {
    credit::allocator(allocator, lease)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "vortex-local-primitives")]
    #[test]
    fn construction_reuses_builtin_kernels_with_independent_buffer_grants() {
        use std::sync::Arc;
        use vortex::array::{
            ArrayVTable as _,
            arrays::Bool,
            memory::HostAllocatorRef,
            optimizer::kernels::ArrayKernelsExt as _,
            scalar_fn::{ScalarFnVTable as _, builtin::boolean::Boolean},
        };

        let capacity = allocation_capacity(128, Alignment::none()).unwrap();
        let first = LiveMemoryPool::new(capacity).unwrap();
        let second = LiveMemoryPool::new(capacity - 1).unwrap();
        let a: HostAllocatorRef = Arc::new(ReservedHostAllocator::new(first.clone()));
        let b: HostAllocatorRef = Arc::new(ReservedHostAllocator::new(second.clone()));
        let left = construction_context(&a);
        let right = construction_context(&b);
        for context in [&left, &right] {
            assert!(
                context
                    .session()
                    .kernels()
                    .has_execute_parent(Boolean.id(), Bool.id())
            );
        }
        assert_eq!(
            KERNEL_INITIALIZATIONS.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
        let retained = left
            .host_allocator()
            .allocate(128, Alignment::none())
            .unwrap();
        assert!(
            right
                .host_allocator()
                .allocate(128, Alignment::none())
                .is_err()
        );
        drop((left, right));
        assert_eq!(first.snapshot().reserved_bytes, capacity);
        assert_eq!(second.snapshot().reserved_bytes, 0);
        assert_eq!(Arc::strong_count(&a), 1);
        assert_eq!(Arc::strong_count(&b), 1);
        drop(retained);
        assert_eq!(first.snapshot().reserved_bytes, 0);
    }

    #[test]
    #[cfg(feature = "vortex-local-primitives")]
    fn owned_denial_remains_typed_through_native_context_and_shared_payloads() {
        let memory = LiveMemoryPool::new(16).unwrap();
        let allocator = ReservedHostAllocator::new(memory);
        let denied = allocator
            .allocate(128, Alignment::DEFAULT_ALIGNMENT)
            .err()
            .unwrap();
        assert!(is_owned_reservation_denial(&denied));
        let contextual = denied.with_context("native filter allocation");
        let shared = contextual.clone().with_context("shared native allocation");
        assert!(is_owned_reservation_denial(&contextual));
        assert!(is_owned_reservation_denial(&shared));
        let diagnostic = crate::local_primitives::vortex_error(shared).to_diagnostic();
        assert_eq!(
            diagnostic.code,
            shardloom_core::DiagnosticCode::ResourceBudgetExceeded
        );
        assert!(!diagnostic.fallback.attempted);
        let imitation =
            vortex_err!("memory reservation denied: requested=128, reserved=0, limit=16");
        assert_eq!(
            crate::local_primitives::vortex_error(imitation)
                .to_diagnostic()
                .code,
            shardloom_core::DiagnosticCode::InvalidInput,
        );
        assert!(!is_owned_reservation_denial(&vortex_err!(
            "InvalidArgument: corrupt source"
        )));
        assert!(!is_owned_reservation_denial(&vortex_err!(
            "cancelled; memory reservation denied:"
        )));
    }

    #[test]
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn allocation_proof_requires_the_same_grant_complete_extent_and_no_extra_owners() {
        let memory = LiveMemoryPool::new(8192).unwrap();
        let foreign = LiveMemoryPool::new(8192).unwrap();
        let allocator = ReservedHostAllocator::new(memory.clone());
        let buffer = allocator
            .allocate(1024, Alignment::new(64))
            .unwrap()
            .freeze();
        let capacity = memory.snapshot().reserved_bytes;
        assert_eq!(whole_allocation(&buffer, &memory), Some(capacity));
        assert_eq!(whole_allocation(&buffer, &foreign), None);
        assert_eq!(
            backing_allocation_bytes(&buffer.slice(64..128), &memory),
            Some(capacity)
        );
        assert_eq!(
            backing_allocation_bytes(&buffer.slice(64..128), &foreign),
            None
        );
        assert_eq!(whole_allocation(&buffer.slice(0..512), &memory), None);
        assert_eq!(whole_allocation(&buffer.slice(512..), &memory), None);
        let covered = retain_credit(buffer.clone(), memory.reserve(7).unwrap());
        assert_eq!(whole_allocation(&covered, &memory), None);
        assert_eq!(backing_allocation_bytes(&covered, &memory), None);
        let imported = retain_credit(ByteBuffer::zeroed(1024), memory.reserve(capacity).unwrap());
        assert_eq!(whole_allocation(&imported, &memory), None);
        drop((buffer, covered, imported));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn slices_and_clones_retain_full_allocation_credit_without_copying() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let allocator = ReservedHostAllocator::new(memory.clone());
        let mut buffer = allocator.allocate(1024, Alignment::new(64)).unwrap();
        buffer.as_mut_slice().fill(37);
        let pointer = buffer.as_mut_slice().as_ptr();
        let frozen = buffer.freeze();
        assert_eq!(pointer, frozen.as_ptr());
        let slice = frozen.slice(64..128);
        let clone = slice.clone();
        assert_eq!(memory.snapshot().reserved_bytes, 1280);
        drop(frozen);
        drop(slice);
        assert_eq!(memory.snapshot().reserved_bytes, 1280);
        assert_eq!(clone.as_slice(), &[37; 64]);
        drop(clone);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn rejected_allocations_and_unfrozen_buffers_leave_no_credit_leak() {
        let memory = LiveMemoryPool::new(1024).unwrap();
        let allocator = ReservedHostAllocator::new(memory.clone());
        assert!(allocator.allocate(1024, Alignment::none()).is_err());
        assert!(allocator.allocate(usize::MAX, Alignment::none()).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        let buffer = allocator.allocate(128, Alignment::new(512)).unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 640);
        drop(buffer);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn empty_buffer_aliases_retain_admitted_credit_through_typed_conversion() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let allocator = ReservedHostAllocator::new(memory.clone());
        let frozen = allocator.allocate(0, Alignment::new(512)).unwrap().freeze();
        let typed = vortex::buffer::Buffer::<u64>::from_byte_buffer(frozen.clone());
        let alias = typed.clone().into_byte_buffer();
        assert!(alias.is_empty());
        drop((allocator, frozen, typed));
        assert_eq!(memory.snapshot().reserved_bytes, 512);
        drop(alias);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn external_reservations_share_the_payload_grant_and_release_without_a_buffer() {
        let memory = LiveMemoryPool::new(1024).unwrap();
        let allocator = ReservedHostAllocator::new(memory.clone());
        let buffer = allocator.allocate(128, Alignment::none()).unwrap();
        let external = allocator.reserve_external(640).unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 1024);
        assert!(allocator.reserve_external(1).is_err());
        assert!(allocator.allocate(1, Alignment::none()).is_err());
        drop(buffer);
        drop(allocator);
        assert_eq!(memory.snapshot().reserved_bytes, 640);
        drop(external);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn external_reservation_wrapper_keeps_both_foreign_and_structural_owners() {
        let memory = LiveMemoryPool::new(1024).unwrap();
        let structural = std::sync::Arc::new(memory.reserve(128).unwrap());
        let witness = std::sync::Arc::downgrade(&structural);
        let allocator = with_shared_credit(
            std::sync::Arc::new(ReservedHostAllocator::new(memory.clone())),
            structural,
        );
        let external = allocator.reserve_external(896).unwrap();
        let error = allocator.reserve_external(1).unwrap_err();
        assert!(is_owned_reservation_denial(&error));
        drop(allocator);
        assert!(witness.upgrade().is_some());
        assert_eq!(memory.snapshot().reserved_bytes, 1024);
        drop(external);
        assert!(witness.upgrade().is_none());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
