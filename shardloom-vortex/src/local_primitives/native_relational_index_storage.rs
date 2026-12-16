//! Physical storage for the shared exact row index. A bucket names an
//! entry, never a source row. Only set owners prove that the first row
//! equals the entry number and that a duplicate list is impossible.

use super::super::native_relational_batch::index_type;
use super::{EMPTY, LiveMemoryPool, ReservedVec, Result, failed};
use vortex::array::dtype::PType;

#[cfg(test)]
#[path = "native_relational_index_storage_tests.rs"]
mod tests;

#[derive(Clone, Copy)]
pub(super) struct Entry {
    pub(super) hash: u64,
    pub(super) first: usize,
    pub(super) duplicate_tail: usize,
}

impl Entry {
    fn unique(hash: u64, first: usize) -> Self {
        Self {
            hash,
            first,
            duplicate_tail: EMPTY,
        }
    }
}

pub(super) enum Entries {
    Ordinals(ReservedVec<u64>),
    Linked(ReservedVec<Entry>),
}

impl Entries {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Ordinals(v) => v.values.len(),
            Self::Linked(v) => v.values.len(),
        }
    }

    pub(super) fn get(&self, position: usize) -> Option<Entry> {
        (position < self.len()).then(|| self.at(position))
    }

    pub(super) fn at(&self, position: usize) -> Entry {
        match self {
            Self::Ordinals(v) => Entry::unique(v.values[position], position),
            Self::Linked(v) => v.values[position],
        }
    }

    pub(super) fn iter(&self) -> impl ExactSizeIterator<Item = Entry> {
        (0..self.len()).map(|position| self.at(position))
    }

    pub(super) fn linked(&mut self, position: usize) -> Result<&mut Entry> {
        match self {
            Self::Linked(v) => v.values.get_mut(position).ok_or_else(failed),
            Self::Ordinals(_) => Err(failed()),
        }
    }

    pub(super) fn reserve_one(&mut self) -> Result<()> {
        match self {
            Self::Ordinals(v) => v.reserve_one(),
            Self::Linked(v) => v.reserve_one(),
        }
    }

    /// The caller already reserved capacity. No failure after the caller's
    /// pending coordinate is committed can separate it from its index entry.
    pub(super) fn publish(
        &mut self,
        hash: u64,
        row: usize,
        prepare: impl FnOnce(usize) -> Result<()>,
    ) -> Result<()> {
        let position = self.len();
        match self {
            Self::Ordinals(v) => {
                if row != position {
                    return Err(failed());
                }
                prepare(position)?;
                v.values.push(hash);
            }
            Self::Linked(v) => {
                prepare(position)?;
                v.values.push(Entry::unique(hash, row));
            }
        }
        Ok(())
    }
}

/// The load limit bounds every stored entry, even for very large source
/// coordinates. Store position + 1 with zero reserved for an empty bucket.
pub(super) enum Buckets {
    U16(ReservedVec<u16>),
    U32(ReservedVec<u32>),
    Wide(ReservedVec<usize>),
}

impl Buckets {
    const BUCKETS_PER_ENTRY: usize = 2;

    pub(super) fn limit(capacity: usize) -> usize {
        capacity / Self::BUCKETS_PER_ENTRY
    }

    pub(super) fn capacity_for(entries: usize) -> Result<usize> {
        Ok(entries
            .checked_mul(Self::BUCKETS_PER_ENTRY)
            .and_then(usize::checked_next_power_of_two)
            .ok_or_else(failed)?
            .max(16))
    }

    fn width(capacity: usize) -> PType {
        index_type(Self::limit(capacity) + 1)
    }

    pub(super) fn new(memory: &LiveMemoryPool, capacity: usize) -> Result<Self> {
        fn zeros<T: Default + Clone>(
            memory: &LiveMemoryPool,
            capacity: usize,
        ) -> Result<ReservedVec<T>> {
            let mut slots = ReservedVec::new(memory)?;
            slots.reserve(capacity)?;
            slots.values.resize(capacity, T::default());
            Ok(slots)
        }
        Ok(match Self::width(capacity) {
            PType::U16 => Self::U16(zeros(memory, capacity)?),
            PType::U32 => Self::U32(zeros(memory, capacity)?),
            _ => Self::Wide(zeros(memory, capacity)?),
        })
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::U16(v) => v.values.len(),
            Self::U32(v) => v.values.len(),
            Self::Wide(v) => v.values.len(),
        }
    }

    pub(super) fn position(&self, bucket: usize) -> usize {
        let code = match self {
            Self::U16(v) => usize::from(v.values[bucket]),
            Self::U32(v) => v.values[bucket] as usize,
            Self::Wide(v) => v.values[bucket],
        };
        // Position zero encodes as one. Code zero maps to the index's EMPTY.
        code.wrapping_sub(1)
    }

    /// Validate the code before the caller publishes the entry. A failed
    /// callback cannot leave a visible bucket or control byte.
    pub(super) fn publish(
        &mut self,
        bucket: usize,
        position: usize,
        prepare: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        fn set<T: TryFrom<usize>>(
            slot: &mut T,
            code: usize,
            prepare: impl FnOnce() -> Result<()>,
        ) -> Result<()> {
            let code = T::try_from(code).map_err(|_| failed())?;
            prepare()?;
            *slot = code;
            Ok(())
        }
        let code = position.checked_add(1).ok_or_else(failed)?;
        if code > Self::limit(self.len()) {
            return Err(failed());
        }
        match self {
            Self::U16(v) => set(&mut v.values[bucket], code, prepare),
            Self::U32(v) => set(&mut v.values[bucket], code, prepare),
            Self::Wide(v) => set(&mut v.values[bucket], code, prepare),
        }
    }

    #[cfg(test)]
    pub(super) fn snapshot(&self) -> Vec<usize> {
        (0..self.len()).map(|i| self.position(i)).collect()
    }

    #[cfg(test)]
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::U16(v) => size_of_val(v.values.as_slice()),
            Self::U32(v) => size_of_val(v.values.as_slice()),
            Self::Wide(v) => size_of_val(v.values.as_slice()),
        }
    }
}
