//! Reuse only identities proved by the ordinary exact index. Matched
//! integer pairs can lend the same value-to-group mapping to a later frame.

use super::{KeyColumn, KeyView, dictionary_position, failed, ordinal};
use crate::local_primitives::native_capacity::{ReservedVec, bytes, has_headroom};
use crate::local_primitives::native_numeric_owner::BoundNumericColumn;
use shardloom_core::Result;
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use vortex::{array::arrays::bool::BoolArrayExt as _, buffer::BitBufferView, mask::Mask};

const EMPTY: usize = usize::MAX;
const MAX_SLOTS: usize = 16_384;

#[path = "native_relational_key_cache_inline.rs"]
mod inline;
pub(in crate::local_primitives) use inline::ShortGroups;

#[path = "native_relational_key_cache_groups.rs"]
mod groups;
pub(in crate::local_primitives) use groups::IntegerGroups;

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
            && (matches!(
                first,
                KeyColumn::Numeric(_) | KeyColumn::Boolean { .. } | KeyColumn::Null(_)
            ) || matches!(first, KeyColumn::Variable(values) if values.codes.is_some()))
        {
            return Self::new(first, memory, cancellation);
        }
        if let Some(right) = second
            && let Some(directory) = Directory::pair(first, right, memory, cancellation)?
        {
            return Ok(Some(Self::Directory(directory)));
        }
        // When the batch-local product does not fit, sampling dictionary
        // values could move a later error ahead of its predicate.
        let encoded =
            |key: &KeyColumn| matches!(key, KeyColumn::Variable(values) if values.codes.is_some());
        if encoded(first) || second.is_some_and(encoded) {
            return Ok(None);
        }
        inline::Cache::from_views(
            KeyView::Direct(first),
            second.map(KeyView::Direct),
            memory,
            cancellation,
        )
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
        if let (KeyView::Direct(left), Some(KeyView::Direct(right))) = (first, second)
            && let Some(directory) = Directory::pair(left, right, memory, cancellation)?
        {
            return Ok(Some(Self::Directory(directory)));
        }
        inline::Cache::from_views(first, second, memory, cancellation)
    }

    pub(in crate::local_primitives) fn probe(&self, row: usize) -> Result<Option<Probe>> {
        self.probe_with_nulls(row, true)
    }

    pub(in crate::local_primitives) fn probe_with_nulls(
        &self,
        row: usize,
        nulls_equal: bool,
    ) -> Result<Option<Probe>> {
        let probe = match self {
            Self::Directory(directory) => {
                let Some(slot) = directory.slot(row, nulls_equal)? else {
                    return Ok(None);
                };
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
    Null(usize),
    Boolean {
        values: BitBufferView<'a>,
        valid: &'a Mask,
    },
    Integer {
        values: BoundNumericColumn<'a>,
        min: i128,
    },
    Sampled {
        view: KeyView<'a>,
        min: i128,
    },
    Selected {
        values: BoundNumericColumn<'a>,
        positions: Option<&'a [usize]>,
        min: i128,
    },
    Dictionary {
        codes: BoundNumericColumn<'a>,
        valid: &'a Mask,
    },
}

struct Field<'a> {
    domain: Domain<'a>,
    slots: usize,
}

impl<'a> Field<'a> {
    fn eligible(key: &KeyColumn) -> bool {
        match key {
            KeyColumn::Null(_) | KeyColumn::Boolean { .. } => true,
            KeyColumn::Numeric(column) => column.is_integer(),
            KeyColumn::Variable(column) => column.codes.is_some(),
            _ => false,
        }
    }

    fn bind(
        key: &'a KeyColumn,
        limit: usize,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        // Every field needs a NULL slot, even in an all-null batch.
        let Some(span_limit) = limit.checked_sub(1) else {
            return Ok(None);
        };
        let (domain, span) = match key {
            KeyColumn::Null(len) => (Domain::Null(*len), 0),
            // The validity slot is independent of the stored bit, including
            // when either bitmap starts in the middle of a byte.
            KeyColumn::Boolean { values, valid }
                if span_limit >= 2 && values.len() == valid.len() && values.as_ref().is_host() =>
            {
                (
                    Domain::Boolean {
                        values: values.bit_buffer_view(),
                        valid,
                    },
                    2,
                )
            }
            KeyColumn::Numeric(values) if values.is_integer() => {
                let Some((min, span)) = values.bounded_integer_range(span_limit, cancellation)?
                else {
                    return Ok(None);
                };
                (
                    Domain::Integer {
                        values: values.bind_column(),
                        min,
                    },
                    span,
                )
            }
            KeyColumn::Variable(values) if values.values.len() <= span_limit => {
                // The codebook bounds storage. Do not sample codes or look
                // through the value mask until this row is actually selected.
                let Some(codes) = &values.codes else {
                    return Ok(None);
                };
                (
                    Domain::Dictionary {
                        codes: codes.bind_column(),
                        valid: &values.valid,
                    },
                    values.values.len(),
                )
            }
            _ => return Ok(None),
        };
        Ok(Some(Self {
            domain,
            slots: span + 1,
        }))
    }

    // An offset of -1 is a miss, never the NULL coordinate.
    fn offset(&self, value: i128, min: i128) -> Option<usize> {
        usize::try_from(value - min)
            .ok()
            .filter(|&offset| offset < self.slots - 1)
            .map(|offset| offset + 1)
    }

    fn slot(&self, row: usize) -> Result<Option<usize>> {
        match self.domain {
            Domain::Null(len) => (row < len)
                .then_some(Some(0))
                .ok_or_else(|| failed("null key exceeds its native owner")),
            Domain::Boolean { values, valid } => {
                if row >= values.len() {
                    return Err(failed("boolean key exceeds its native owner"));
                }
                Ok(Some(if valid.value(row) {
                    1 + usize::from(values.value(row))
                } else {
                    0
                }))
            }
            Domain::Dictionary { codes, valid } => {
                let code = dictionary_position(ordinal(codes, row)?, self.slots - 1, valid)?;
                Ok(Some(code.map_or(0, |index| index + 1)))
            }
            Domain::Integer { values, min } => {
                let Some(value) = ordinal(values, row)? else {
                    return Ok(Some(0));
                };
                usize::try_from(value - min + 1)
                    .ok()
                    .filter(|slot| *slot < self.slots)
                    .map(Some)
                    .ok_or_else(|| failed("integer key directory offset exceeds its domain"))
            }
            Domain::Sampled { view, min } => {
                let (column, position) = view.at(row)?;
                let value = match column {
                    KeyColumn::Null(len) if position < *len => None,
                    KeyColumn::Numeric(values) => values.integer_ordinal(position)?,
                    _ => return Err(failed("sampled integer key changed domain")),
                };
                let Some(value) = value else {
                    return Ok(Some(0));
                };
                Ok(self.offset(value, min))
            }
            Domain::Selected {
                values,
                positions,
                min,
            } => {
                let row = match positions {
                    Some(rows) => *rows
                        .get(row)
                        .ok_or_else(|| failed("match row exceeds its selection"))?,
                    None => row,
                };
                let Some(value) = ordinal(values, row)? else {
                    return Ok(Some(0));
                };
                Ok(self.offset(value, min))
            }
        }
    }
}

/// The exact index publishes a group only after resolving the first visit.
/// Slots for aliased dictionary values can point to the same group. No
/// positions survive a change of batch, codebook or key projection.
/// An integer pair can retain logical offsets without retaining its inputs.
pub(in crate::local_primitives) struct Directory<'a> {
    first: Field<'a>,
    second: Option<Field<'a>>,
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
        let limit = MAX_SLOTS.min(key.len() / 4);
        let Some(field) = Field::bind(key, limit, cancellation)? else {
            return Ok(None);
        };
        Self::allocate(field, None, memory, cancellation)
    }

    fn pair(
        left: &'a KeyColumn,
        right: &'a KeyColumn,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        // Confine the product to the old inline table's maximum size.
        if !inline::candidate(left.len(), 2)
            || left.len() != right.len()
            || !Field::eligible(left)
            || !Field::eligible(right)
            || !has_headroom(memory, bytes::<usize>(8)?)
        {
            return Ok(None);
        }
        let limit = inline::SLOTS.min(left.len() / 4);
        let Some(a) = Field::bind(left, limit, cancellation)? else {
            return Ok(None);
        };
        let Some(b) = Field::bind(right, limit / a.slots, cancellation)? else {
            return Ok(None);
        };
        Self::allocate(a, Some(b), memory, cancellation)
    }

    fn allocate(
        first: Field<'a>,
        second: Option<Field<'a>>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<Self>> {
        // Binding capped the second domain by the remaining quotient.
        let slots = first.slots * second.as_ref().map_or(1, |field| field.slots);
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
        Ok(Some(Self {
            first,
            second,
            groups,
        }))
    }

    fn slot(&self, row: usize, nulls_equal: bool) -> Result<Option<usize>> {
        let Some(first) = self.first.slot(row)? else {
            return Ok(None);
        };
        // Match the hash visitor's left-to-right NULL short circuit.
        // In a non-matching row a later code may be unobservable.
        if first == 0 && !nulls_equal {
            return Ok(None);
        }
        let slot = if let Some(right) = &self.second {
            let Some(second) = right.slot(row)? else {
                return Ok(None);
            };
            first * right.slots + second
        } else {
            first
        };
        if slot >= self.groups.values.len() {
            return Err(failed("key directory slot exceeds its admitted domain"));
        }
        Ok(Some(slot))
    }

    pub(in crate::local_primitives) fn get(&self, slot: usize) -> Option<usize> {
        let group = self.groups.values[slot];
        (group != EMPTY).then_some(group)
    }

    pub(in crate::local_primitives) fn insert(&mut self, slot: usize, group: usize) {
        self.groups.values[slot] = group;
    }
}
