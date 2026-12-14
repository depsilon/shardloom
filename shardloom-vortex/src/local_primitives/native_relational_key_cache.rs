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
        cancellation.check()?;
        let mut keys = keys.into_iter();
        let Some(first) = keys.next() else {
            return Ok(None);
        };
        let second = keys.next();
        if keys.next().is_some() {
            return Ok(None);
        }
        if second.is_none()
            && (matches!(first, KeyColumn::Numeric(_))
                || matches!(first, KeyColumn::Variable(values) if values.codes.is_some()))
        {
            return Self::new(first, memory, cancellation);
        }
        if let (KeyColumn::Numeric(left), Some(KeyColumn::Numeric(right))) = (first, second)
            && inline::candidate(left.len(), 2)
            && left.len() == right.len()
            && left.is_integer()
            && right.is_integer()
            && let Some(directory) = Directory::pair(left, right, memory, cancellation)?
        {
            return Ok(Some(Self::Directory(directory)));
        }
        // Sampling unchecked codebooks could observe errors ahead of a
        // predicate. Borrowed dictionary positions enter as integers only
        // when the caller has confined them to this batch.
        let encoded =
            |key: &KeyColumn| matches!(key, KeyColumn::Variable(values) if values.codes.is_some());
        if encoded(first) || second.is_some_and(encoded) {
            return Ok(None);
        }
        Ok(inline::Cache::from_views(
            KeyView::Direct(first),
            second.map(KeyView::Direct),
            memory,
            cancellation,
        )?
        .map(Self::Inline))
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

struct Integer<'a> {
    values: &'a NativeNumericOwner,
    min: i128,
    slots: usize,
}

impl<'a> Integer<'a> {
    fn bound(
        values: &'a NativeNumericOwner,
        limit: usize,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        // Slot zero is reserved for NULL, even in an all-null batch.
        let Some(span_limit) = limit.checked_sub(1) else {
            return Ok(None);
        };
        Ok(values
            .bounded_integer_range(span_limit, cancellation)?
            .map(|(min, span)| Self {
                values,
                min,
                slots: span + 1,
            }))
    }

    fn slot(&self, row: usize) -> Result<usize> {
        let Some(value) = self.values.integer_ordinal(row)? else {
            return Ok(0);
        };
        usize::try_from(value - self.min + 1)
            .ok()
            .filter(|&slot| slot > 0 && slot < self.slots)
            .ok_or_else(|| failed("integer key directory offset exceeds its domain"))
    }
}

enum Domain<'a> {
    Integer(Integer<'a>),
    Pair(Integer<'a>, Integer<'a>),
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
                let Some(domain) = Integer::bound(values, max_slots, cancellation)? else {
                    return Ok(None);
                };
                let slots = domain.slots;
                (Domain::Integer(domain), slots)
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
        Self::allocate(domain, slots, memory, cancellation)
    }

    /// Two complete resident integer columns can share the same directory.
    /// The product bounds every pair, including NULL on either side. Never
    /// inspect unselected dictionary values or a joined source to prove it.
    fn pair(
        left: &'a NativeNumericOwner,
        right: &'a NativeNumericOwner,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        // Keep at most as many entries as the inline table it replaces.
        let limit = inline::SLOTS.min(left.len() / 4);
        if !has_headroom(memory, bytes::<usize>(8)?) {
            return Ok(None);
        }
        let Some(a) = Integer::bound(left, limit, cancellation)? else {
            return Ok(None);
        };
        let Some(b) = Integer::bound(right, limit / a.slots, cancellation)? else {
            return Ok(None);
        };
        // The division above proves the product fits the cache and usize.
        let slots = a.slots * b.slots;
        Self::allocate(Domain::Pair(a, b), slots, memory, cancellation)
    }

    fn allocate(
        domain: Domain<'a>,
        slots: usize,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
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
            Domain::Integer(single) => single.slot(row)?,
            Domain::Pair(left, right) => left.slot(row)? * right.slots + right.slot(row)?,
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
