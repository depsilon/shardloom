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

    /// Admit the same capacity as an initial reserve before inspecting input.
    /// When no permutation is needed, release the credit without allocating.
    pub(crate) fn with_capacity_if(
        memory: &LiveMemoryPool,
        count: usize,
        needed: impl FnOnce() -> Result<bool>,
    ) -> Result<Option<Self>> {
        let capacity = if count == 0 {
            0
        } else {
            Self::growth(0, count)?
        };
        let lease = memory.reserve(bytes::<T>(capacity)?)?;
        if !needed()? {
            return Ok(None);
        }
        Self::from_admitted(lease, capacity).map(Some)
    }

    fn from_admitted(lease: MemoryLease, capacity: usize) -> Result<Self> {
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

    pub(crate) fn into_parts(self) -> (Vec<T>, MemoryLease) {
        (self.values, self.lease)
    }
}
