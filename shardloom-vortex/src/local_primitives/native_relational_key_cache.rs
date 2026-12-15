//! Bounded per-batch reuse of identities proved by the ordinary exact index.

use super::{KeyColumn, KeyView, NativeNumericOwner, VariableColumn, failed};
use crate::local_primitives::native_capacity::{ReservedVec, bytes};
use shardloom_core::Result;
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};

const EMPTY: usize = usize::MAX;
const MAX_SLOTS: usize = 16_384;

#[path = "native_relational_key_cache_inline.rs"]
mod inline;

// Optional lookup state leaves room for the exact index and its output.
pub(super) fn has_headroom(memory: &LiveMemoryPool, required: u64) -> bool {
    let budget = memory.snapshot();
    required <= budget.limit_bytes.saturating_sub(budget.reserved_bytes) / 16
}

/// Borrow resident identities or unpack one-byte positions for this batch.
/// Do not read dictionary values or validate later rows to enable reuse.
pub(in crate::local_primitives) struct BatchIdentities(ReservedVec<KeyColumn>);

impl BatchIdentities {
    pub(in crate::local_primitives) fn bind(
        columns: &[vortex::array::ArrayRef],
        projection: &[usize],
        rows: usize,
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let memory = context.memory();
        if !inline::candidate(rows, projection.len())
            || !has_headroom(memory, bytes::<KeyColumn>(projection.len())?)
        {
            return Ok(None);
        }
        let Some(mut keys) = ReservedVec::try_with_capacity(memory, projection.len())? else {
            return Ok(None);
        };
        for &index in projection {
            let Some(array) = columns.get(index).filter(|array| array.len() == rows) else {
                return Ok(None);
            };
            let Some(key) = KeyColumn::try_identity(array, context)? else {
                return Ok(None);
            };
            keys.values.push(key);
        }
        Ok(Some(Self(keys)))
    }

    pub(in crate::local_primitives) fn cache(
        &self,
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<Option<KeyLookupCache<'_>>> {
        KeyLookupCache::for_columns(&self.0.values, context.memory(), context.cancellation())
    }
}

/// Both cache forms publish only identities proved by the owning exact index.
pub(in crate::local_primitives) enum KeyLookupCache<'a> {
    Directory(Directory<'a>),
    Inline(inline::Cache<'a>),
}

#[derive(Clone, Copy)]
pub(in crate::local_primitives) struct Probe {
    slot: usize,
    exact: Option<[u128; 2]>,
    group: Option<usize>,
}

impl Probe {
    pub(in crate::local_primitives) fn group(self) -> Option<usize> {
        self.group
    }
}

impl<'a> KeyLookupCache<'a> {
    pub(in crate::local_primitives) fn new(
        key: &'a KeyColumn,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        Ok(Directory::new(key, memory, cancellation)?.map(Self::Directory))
    }

    pub(in crate::local_primitives) fn for_columns(
        keys: impl IntoIterator<Item = &'a KeyColumn>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        let mut keys = keys.into_iter().peekable();
        let Some(key) = keys.next() else {
            return Ok(None);
        };
        if keys.peek().is_none()
            && (matches!(key, KeyColumn::Numeric(_))
                || matches!(key, KeyColumn::Variable(values) if values.codes.is_some()))
        {
            // Preserve the established single numeric/dictionary admission.
            return Self::new(key, memory, cancellation);
        }
        let keys = std::iter::once(key).chain(keys);
        Ok(inline::Cache::new(keys, memory, cancellation)?.map(Self::Inline))
    }

    /// The join has checked each referenced value in match order. Do not
    /// inspect an entire borrowed source to establish a directory range.
    pub(in crate::local_primitives) fn for_validated_matches(
        first: KeyView<'a>,
        second: Option<KeyView<'a>>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        if let (KeyView::Direct(key), None) = (first, second) {
            return Self::for_columns([key], memory, cancellation);
        }
        Ok(inline::Cache::from_views(first, second, memory, cancellation)?.map(Self::Inline))
    }

    pub(in crate::local_primitives) fn probe(&self, row: usize) -> Result<Option<Probe>> {
        let probe = match self {
            Self::Directory(directory) => {
                let slot = directory.slot(row)?;
                Some(Probe {
                    slot,
                    exact: None,
                    group: directory.get(slot),
                })
            }
            Self::Inline(cache) => cache.probe(row)?,
        };
        #[cfg(all(test, debug_assertions))]
        if probe.is_some_and(|item| item.group.is_some()) {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.key_cache_hits += 1;
            });
        }
        Ok(probe)
    }

    pub(in crate::local_primitives) fn insert(&mut self, probe: Probe, group: usize) {
        match self {
            Self::Directory(directory) => directory.insert(probe.slot, group),
            Self::Inline(cache) => cache.insert(probe, group),
        }
    }
}

enum Domain<'a> {
    Integer {
        values: &'a NativeNumericOwner,
        min: i128,
    },
    Dictionary(&'a VariableColumn),
}

/// This directory never supplies an unproved identity. The caller resolves a
/// slot's first visit through exact hashing/equality and only then publishes it.
/// Its borrow confines codes and integer offsets to this batch's value domain.
pub(in crate::local_primitives) struct Directory<'a> {
    domain: Domain<'a>,
    groups: ReservedVec<usize>,
}

impl<'a> Directory<'a> {
    pub(in crate::local_primitives) fn new(
        key: &'a KeyColumn,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        cancellation.check()?;
        if key.len() < 64 {
            return Ok(None);
        }
        // Slot zero represents NULL, including nullable dictionary values.
        let max_slots = MAX_SLOTS.min(key.len() / 4);
        let (domain, slots) = match key {
            KeyColumn::Numeric(values) if values.is_integer() => {
                let Some((min, span)) =
                    values.bounded_integer_range(max_slots - 1, cancellation)?
                else {
                    return Ok(None);
                };
                (Domain::Integer { values, min }, span + 1)
            }
            KeyColumn::Variable(values) if values.codes.is_some() => {
                let Some(slots) = values.values.len().checked_add(1) else {
                    return Ok(None);
                };
                if slots > max_slots {
                    return Ok(None);
                }
                (Domain::Dictionary(values), slots)
            }
            _ => return Ok(None),
        };
        // ReservedVec's initial allocation has at least eight slots. Keep the
        // optional directory small relative to remaining operator/output room.
        let required = bytes::<usize>(slots.max(8))?;
        if !has_headroom(memory, required) {
            return Ok(None);
        }
        let Some(mut groups) = ReservedVec::try_with_capacity(memory, slots.max(8))? else {
            return Ok(None);
        };
        groups.values.resize(slots, EMPTY);
        cancellation.check()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.key_cache_batches += 1;
            counts.key_cache_slots += slots as u64;
        });
        Ok(Some(Self { domain, groups }))
    }

    pub(in crate::local_primitives) fn slot(&self, row: usize) -> Result<usize> {
        let slot = match &self.domain {
            Domain::Integer { values, min } => values
                .integer_ordinal(row)?
                .map(|value| usize::try_from(value - min + 1))
                .transpose()
                .map_err(|_| failed("integer key directory offset exceeds its domain"))?
                .unwrap_or(0),
            Domain::Dictionary(values) => values.index(row)?.map_or(0, |index| index + 1),
        };
        if slot >= self.groups.values.len() {
            return Err(failed("key directory slot exceeds its admitted domain"));
        }
        Ok(slot)
    }

    pub(in crate::local_primitives) fn get(&self, slot: usize) -> Option<usize> {
        let group = self.groups.values[slot];
        (group != EMPTY).then_some(group)
    }

    pub(in crate::local_primitives) fn insert(&mut self, slot: usize, group: usize) {
        self.groups.values[slot] = group;
    }
}
