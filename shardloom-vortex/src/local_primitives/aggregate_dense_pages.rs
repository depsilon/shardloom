//! Leased dense payloads for native aggregate index directories.
//! Ordinals stay stable; only the small first page can move during growth.

use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use std::ops::{Index, IndexMut};

const PAGE_ITEMS: usize = 1024;

#[cfg(test)]
#[path = "aggregate_dense_pages_tests.rs"]
mod tests;

struct Page<T> {
    values: Vec<T>,
    _lease: MemoryLease,
}

pub(super) struct DensePages<T> {
    pages: Vec<Page<T>>,
    len: usize,
    metadata: MemoryLease,
}

impl<T: Copy> DensePages<T> {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            pages: Vec::new(),
            len: 0,
            metadata: memory.reserve(0)?,
        })
    }

    /// A partition that can replay its exact inputs may decline a page before
    /// publishing the record. Every other owner must keep the pool's error.
    pub(super) fn try_reserve_one(
        &mut self,
        memory: &LiveMemoryPool,
        failed: fn(&str) -> ShardLoomError,
    ) -> Result<bool> {
        Ok(optional(self.reserve_one(memory, failed))?.is_some())
    }

    /// Admit all capacity before the caller interns or publishes a record.
    pub(super) fn reserve_one(
        &mut self,
        memory: &LiveMemoryPool,
        failed: fn(&str) -> ShardLoomError,
    ) -> Result<()> {
        self.len
            .checked_add(1)
            .ok_or_else(|| failed("dense ordinal overflowed"))?;
        if self
            .pages
            .last()
            .is_some_and(|p| p.values.len() < p.values.capacity())
        {
            return Ok(());
        }
        if self.pages.len() == 1 && self.pages[0].values.capacity() < PAGE_ITEMS {
            let capacity = self.pages[0].values.capacity() * 2;
            let (mut values, lease) = allocate::<T>(capacity, memory, failed)?;
            values.extend_from_slice(&self.pages[0].values);
            self.pages[0] = Page {
                values,
                _lease: lease,
            };
            return Ok(());
        }
        if self.pages.len() == self.pages.capacity() {
            let capacity = self
                .pages
                .capacity()
                .max(1)
                .checked_mul(2)
                .ok_or_else(|| failed("dense page metadata capacity overflowed"))?;
            let (mut pages, lease) = allocate::<Page<T>>(capacity, memory, failed)?;
            pages.append(&mut self.pages);
            self.pages = pages;
            self.metadata = lease;
        }
        let capacity = if self.pages.is_empty() {
            16
        } else {
            PAGE_ITEMS
        };
        let (values, lease) = allocate::<T>(capacity, memory, failed)?;
        self.pages.push(Page {
            values,
            _lease: lease,
        });
        Ok(())
    }

    /// Infallible after `reserve_one` under the caller's partition lock.
    pub(super) fn push(&mut self, value: T) {
        let page = self.pages.last_mut().expect("dense capacity admitted");
        assert!(page.values.len() < page.values.capacity());
        page.values.push(value);
        self.len += 1;
    }

    /// Copy a known resident interval directly into the admitted output.
    /// Dense ordinals have the same layout as the Index implementation,
    /// including the short first page during growth.
    pub(super) fn copy_into(&self, mut first: usize, mut output: &mut [T]) {
        while !output.is_empty() {
            let offset = first % PAGE_ITEMS;
            let count = output.len().min(PAGE_ITEMS - offset);
            let page = &self.pages[first / PAGE_ITEMS].values;
            let (part, rest) = output.split_at_mut(count);
            part.copy_from_slice(&page[offset..offset + count]);
            output = rest;
            first += count;
        }
    }

    pub(super) fn len(&self) -> usize {
        self.len
    }

    /// Borrow a complete contiguous payload without changing its owner or lease.
    /// A caller must finish the borrow before reserving or appending more state.
    pub(super) fn single_page_mut(&mut self) -> Option<&mut [T]> {
        match self.pages.as_mut_slice() {
            [] => Some(&mut []),
            [page] => Some(page.values.as_mut_slice()),
            _ => None,
        }
    }

    #[cfg(any(test, feature = "native-plan-observation"))]
    pub(super) fn reserved_bytes(&self) -> u64 {
        self.metadata.bytes()
            + self
                .pages
                .iter()
                .map(|page| (page.values.capacity() * size_of::<T>()) as u64)
                .sum::<u64>()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &T> {
        self.pages.iter().flat_map(|page| page.values.iter())
    }

    pub(super) fn release(&mut self) -> Result<()> {
        self.pages = Vec::new();
        self.len = 0;
        self.metadata.resize(0)
    }
}

impl<T> Index<usize> for DensePages<T> {
    type Output = T;
    fn index(&self, index: usize) -> &T {
        &self.pages[index / PAGE_ITEMS].values[index % PAGE_ITEMS]
    }
}

impl<T> IndexMut<usize> for DensePages<T> {
    fn index_mut(&mut self, index: usize) -> &mut T {
        &mut self.pages[index / PAGE_ITEMS].values[index % PAGE_ITEMS]
    }
}

/// Only a budget denial is recoverable for an uncommitted representation.
/// Cancellation, poisoned policy and arithmetic errors must reach the caller.
pub(super) fn optional<T>(attempt: Result<T>) -> Result<Option<T>> {
    match attempt {
        Ok(value) => Ok(Some(value)),
        Err(ShardLoomError::MemoryReservationDenied(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

pub(super) fn try_allocate<T>(
    capacity: usize,
    memory: &LiveMemoryPool,
    failed: fn(&str) -> ShardLoomError,
) -> Result<Option<(Vec<T>, MemoryLease)>> {
    optional(allocate(capacity, memory, failed))
}

/// Retain the old owner's lease while admitting and allocating its replacement.
/// Each caller supplies its established diagnostic family.
pub(super) fn allocate<T>(
    capacity: usize,
    memory: &LiveMemoryPool,
    failed: fn(&str) -> ShardLoomError,
) -> Result<(Vec<T>, MemoryLease)> {
    let bytes = capacity
        .checked_mul(size_of::<T>())
        .and_then(|bytes| u64::try_from(bytes).ok())
        .ok_or_else(|| failed("partition capacity overflowed"))?;
    let lease = memory.reserve(bytes)?;
    let mut values = Vec::new();
    values
        .try_reserve_exact(capacity)
        .map_err(|error| failed(&error.to_string()))?;
    if values.capacity() > capacity {
        return Err(failed("partition allocation exceeded its reservation"));
    }
    Ok((values, lease))
}
