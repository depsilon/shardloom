//! A temporary index for scans that share physical field demand.
//!
//! The session directory remains the only publisher. This index borrows
//! the same copy admission, byte limit and owner identity. Extra slots
//! last only through delivery of this operation, including worker reads.

use super::{ByteBuffer, MemoryLease, SegmentId, SourceIdentity, Weak};
#[cfg(feature = "vortex-local-primitives")]
use {
    super::{LiveMemoryPool, Result},
    std::sync::Arc,
};

// Independent of the session's LRU count. Bound both sparse footer indexing
// and the number of simultaneous overlapping inputs under the shared grant.
#[derive(Default)]
pub(super) struct Staged([Option<Window>; 4]);

struct Window {
    owner: Weak<SourceIdentity>,
    operation: u64,
    slots: Vec<Option<ByteBuffer>>,
    credit: MemoryLease,
}

impl Staged {
    #[cfg(feature = "vortex-local-primitives")]
    pub(super) fn admit(
        &mut self,
        memory: &LiveMemoryPool,
        owner: &Arc<SourceIdentity>,
        operation: u64,
        segments: usize,
    ) -> Result<()> {
        if segments == 0 || segments > 131_072 {
            return Ok(());
        }
        let owner = Arc::downgrade(owner);
        if self.contains(&owner, operation) {
            return Ok(());
        }
        let Some(target) = self.0.iter_mut().find(|w| w.is_none()) else {
            return Ok(());
        };
        let bytes = (segments * size_of::<Option<ByteBuffer>>()) as u64;
        let grant = memory.snapshot();
        if bytes > grant.limit_bytes.saturating_sub(grant.reserved_bytes) / 64 {
            return Ok(());
        }
        // No reclaimer may run under the directory lock.
        let Some(credit) = memory.try_reserve(bytes)? else {
            return Ok(());
        };
        let mut slots = Vec::new();
        if slots.try_reserve_exact(segments).is_err() || slots.capacity() > segments {
            return Ok(());
        }
        slots.resize_with(segments, || None);
        *target = Some(Window {
            owner,
            operation,
            slots,
            credit,
        });
        Ok(())
    }

    #[cfg(feature = "vortex-local-primitives")]
    fn contains(&self, owner: &Weak<SourceIdentity>, operation: u64) -> bool {
        self.0
            .iter()
            .flatten()
            .any(|window| window.operation == operation && window.owner.ptr_eq(owner))
    }

    pub(super) fn slot(
        &mut self,
        owner: &Weak<SourceIdentity>,
        operation: u64,
        segment: SegmentId,
    ) -> Option<&mut Option<ByteBuffer>> {
        self.0
            .iter_mut()
            .flatten()
            .find(|window| window.operation == operation && window.owner.ptr_eq(owner))?
            .slots
            .get_mut(*segment as usize)
    }

    pub(super) fn finish(&mut self, operation: u64) {
        self.clear_if(|window| window.operation == operation);
    }

    pub(super) fn invalidate(&mut self, owner: &Weak<SourceIdentity>) {
        self.clear_if(|window| window.owner.ptr_eq(owner));
    }

    fn clear_if(&mut self, matches: impl Fn(&Window) -> bool) {
        for slot in &mut self.0 {
            if slot.as_ref().is_some_and(&matches) {
                *slot = None;
            }
        }
    }

    pub(super) fn bytes(&self) -> u64 {
        self.0.iter().flatten().map(|w| w.credit.bytes()).sum()
    }
}
