//! Native operator containers reserve replacement overlap before allocation.

use super::vortex_error;
use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};

#[path = "native_capacity_stack.rs"]
mod stack;
pub(crate) use stack::ReservedStack;

fn failed() -> ShardLoomError {
    ShardLoomError::InvalidOperation(
        "native state capacity overflow; no fallback execution was attempted".into(),
    )
}

pub(crate) fn bytes<T>(capacity: usize) -> Result<u64> {
    capacity
        .checked_mul(std::mem::size_of::<T>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(failed)
}

pub(super) use crate::owned_buffers::has_headroom;

/// Values drop before the container credit; contained payloads own their credits.
pub(crate) struct ReservedVec<T> {
    pub(crate) values: Vec<T>,
    lease: MemoryLease,
}

impl<T> ReservedVec<T> {
    pub(crate) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            values: Vec::new(),
            lease: memory.reserve(0)?,
        })
    }

    /// Admit required fixed-size state without reserving geometric growth.
    pub(super) fn with_capacity(memory: &LiveMemoryPool, capacity: usize) -> Result<Self> {
        Self::from_admitted(memory.reserve(bytes::<T>(capacity)?)?, capacity)
    }

    /// Admit a fresh optional container atomically, without treating allocator
    /// or arithmetic errors as an optional memory-budget decision.
    pub(crate) fn try_with_capacity(
        memory: &LiveMemoryPool,
        capacity: usize,
    ) -> Result<Option<Self>> {
        let Some(lease) = memory.try_reserve(bytes::<T>(capacity)?)? else {
            return Ok(None);
        };
        Self::from_admitted(lease, capacity).map(Some)
    }

    pub(super) fn initial_capacity(count: usize) -> Result<usize> {
        if count == 0 {
            Ok(0)
        } else {
            Self::growth(0, count)
        }
    }

    /// Required headroom takes priority over an optional cache, even if an
    /// interval proof ultimately makes the allocation unnecessary.
    pub(crate) fn hold_initial(memory: &LiveMemoryPool, count: usize) -> Result<MemoryLease> {
        memory.reserve(bytes::<T>(Self::initial_capacity(count)?)?)
    }

    /// The actual bound can shrink once earlier inputs have been excluded.
    pub(crate) fn from_initial(mut lease: MemoryLease, count: usize) -> Result<Self> {
        let capacity = Self::initial_capacity(count)?;
        let required = bytes::<T>(capacity)?;
        if required > lease.bytes() {
            return Err(failed());
        }
        if required != lease.bytes() {
            lease.resize(required)?;
        }
        Self::from_admitted(lease, capacity)
    }

    /// Build one fixed-size part of an already reserved allocation. A
    /// caller splitting a lease must account for the exact element width.
    pub(crate) fn from_admitted(lease: MemoryLease, capacity: usize) -> Result<Self> {
        if lease.bytes() != bytes::<T>(capacity)? {
            return Err(failed());
        }
        let mut values = Vec::new();
        values.try_reserve_exact(capacity).map_err(vortex_error)?;
        if values.capacity() > capacity {
            return Err(failed());
        }
        Ok(Self { values, lease })
    }

    fn growth(current: usize, needed: usize) -> Result<usize> {
        Ok(current
            .max(4)
            .checked_mul(2)
            .ok_or_else(failed)?
            .max(needed))
    }

    /// Predict the retained credit of the ordinary next push before
    /// choosing between range storage and the native selection bitmap.
    #[cfg(all(feature = "universal-format-io", feature = "vortex-write"))]
    pub(crate) fn bytes_after_push(&self) -> Result<u64> {
        let current = self.values.capacity();
        let capacity = if self.values.len() == current {
            Self::growth(current, current.checked_add(1).ok_or_else(failed)?)?
        } else {
            current
        };
        bytes::<T>(capacity)
    }

    /// Grow an optional binding under the same replacement-overlap rule
    /// as `reserve()`. A declined allocation leaves the old values untouched.
    pub(super) fn try_push(&mut self, value: T) -> Result<bool> {
        if self.values.len() == self.values.capacity() {
            let len = self.values.len();
            let capacity = Self::growth(len, len.checked_add(1).ok_or_else(failed)?)?;
            let pool = self.lease.pool();
            if !has_headroom(pool, bytes::<T>(capacity)?) {
                return Ok(false);
            }
            let Some(mut replacement) = Self::try_with_capacity(pool, capacity)? else {
                return Ok(false);
            };
            replacement.values.append(&mut self.values);
            *self = replacement;
        }
        self.values.push(value);
        Ok(true)
    }

    pub(crate) fn reserve_one(&mut self) -> Result<()> {
        self.reserve(1)
    }

    pub(crate) fn reserve(&mut self, additional: usize) -> Result<()> {
        let needed = self
            .values
            .len()
            .checked_add(additional)
            .ok_or_else(failed)?;
        if needed <= self.values.capacity() {
            return Ok(());
        }
        let capacity = Self::growth(self.values.capacity(), needed)?;
        let new_bytes = bytes::<T>(capacity)?;
        self.lease.resize(
            self.lease
                .bytes()
                .checked_add(new_bytes)
                .ok_or_else(failed)?,
        )?;
        self.values
            .try_reserve_exact(capacity - self.values.len())
            .map_err(vortex_error)?;
        if self.values.capacity() > capacity {
            return Err(failed());
        }
        self.lease.resize(new_bytes)
    }

    pub(crate) fn push(&mut self, value: T) -> Result<()> {
        self.reserve_one()?;
        self.values.push(value);
        Ok(())
    }

    pub(super) fn belongs_to(&self, memory: &LiveMemoryPool) -> bool {
        memory.owns(&self.lease)
    }

    #[cfg(all(feature = "native-plan-observation", unix))]
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.lease.bytes()
    }

    pub(crate) fn into_parts(self) -> (Vec<T>, MemoryLease) {
        (self.values, self.lease)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_split_lease_must_cover_exactly_its_part_and_release_on_error() {
        let memory = LiveMemoryPool::new(64).unwrap();
        for size in [15, 17] {
            let grant = memory.reserve(size).unwrap();
            assert!(ReservedVec::<i64>::from_admitted(grant, 2).is_err());
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
        let mut grant = memory.reserve(24).unwrap();
        let keys = ReservedVec::<i64>::from_admitted(grant.split(16).unwrap(), 2).unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 24);
        drop(keys);
        assert_eq!(memory.snapshot().reserved_bytes, 8);
        drop(grant);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        assert_eq!(memory.snapshot().denied_reservations, 0);
    }
}
