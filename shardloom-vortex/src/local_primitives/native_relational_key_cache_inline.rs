//! Exact identities for repeated native inline keys, borrowed one batch at a time.
//! Sampling admits a cache; only the caller's exact row index admits a group.

use super::{EMPTY, KeyColumn, KeyLookupCache, KeyView, Probe, ReservedVec, Result, bytes, failed};
use crate::local_primitives::AggregateDirectIntegerKeySlice;
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::hash::Hasher as _;
use vortex::{
    array::arrays::{bool::BoolArrayExt as _, varbinview::BinaryView},
    mask::Mask,
};

#[cfg(test)]
#[path = "native_relational_key_cache_inline_tests.rs"]
mod tests;

#[path = "native_relational_short_groups.rs"]
mod short;
pub(in crate::local_primitives) use short::ShortGroups;

pub(super) const SLOTS: usize = 512;
const MIN_ROWS: usize = 512;
const SAMPLE_ROWS: usize = 256;
const MIN_SAMPLE_HITS: usize = 32;

// A missing build row and a stored NULL must have one identity, even
// when other positions carry a concrete type. This value is above
// u64::MAX, below every sign-extended negative i64 and has an invalid
// inline byte length in its low 32 bits. Neither boolean can equal it.
const NULL: u128 = (1_u128 << 64) | (1_u128 << 31);

pub(super) fn candidate(rows: usize, columns: usize) -> bool {
    (1..=2).contains(&columns) && rows >= MIN_ROWS
}

#[derive(Clone, Copy)]
struct Entry {
    exact: [u128; 2],
    group: usize,
}

const VACANT: Entry = Entry {
    exact: [0; 2],
    group: EMPTY,
};

/// Borrow the already validated physical input for this cache's lifetime.
/// An indirect key still resolves each selected value in its own domain.
enum Input<'a> {
    Integers(AggregateDirectIntegerKeySlice<'a>),
    Views(&'a [BinaryView], &'a Mask),
    Other(KeyView<'a>),
}

impl<'a> Input<'a> {
    fn bind(key: KeyView<'a>) -> Self {
        match key {
            KeyView::Direct(KeyColumn::Numeric(values)) => {
                if let Some(slice) = values.integer_key_slice() {
                    return Self::Integers(slice);
                }
            }
            KeyView::Direct(KeyColumn::Variable(column)) if column.codes.is_none() => {
                if let Some(values) = column.values.views()
                    && values.len() == column.rows
                    && column.valid.len() == column.rows
                {
                    return Self::Views(values.views(), &column.valid);
                }
            }
            _ => {}
        }
        Self::Other(key)
    }

    fn at(&self, row: usize) -> Result<Option<u128>> {
        match self {
            Self::Integers(values) => {
                if row >= values.len() {
                    return Err(outside());
                }
                let bits = values.bits(row, "inline identity")?;
                Ok(Some(if values.signed() {
                    i128::from(bits.cast_signed()).cast_unsigned()
                } else {
                    u128::from(bits)
                }))
            }
            Self::Views(views, valid) => {
                let view = views.get(row).ok_or_else(outside)?;
                Ok(if valid.value(row) {
                    inline(view)
                } else {
                    Some(NULL)
                })
            }
            Self::Other(key) => {
                let (column, position) = key.at(row)?;
                identity(column, position)
            }
        }
    }
}

fn outside() -> shardloom_core::ShardLoomError {
    failed("inline key cache row exceeds its native owner")
}

/// Min and max of logical integers in the existing reuse sample. The
/// sample estimates storage only. It can never assign an identity.
#[derive(Default)]
struct Bounds(Option<(i128, i128)>);

impl Bounds {
    fn observe(&mut self, bits: u128) {
        if bits != NULL {
            let value = bits.cast_signed();
            let (low, high) = self.0.get_or_insert((value, value));
            *low = (*low).min(value);
            *high = (*high).max(value);
        }
    }

    fn field(self, view: KeyView<'_>, limit: usize) -> Option<super::Field<'_>> {
        let (min, span) = match self.0 {
            Some((low, high)) => (low, usize::try_from(high - low + 1).ok()?),
            None => (0, 0),
        };
        if span >= limit {
            return None;
        }
        Some(super::Field::sampled(view, min, span + 1))
    }
}

pub(in crate::local_primitives) struct Cache<'a> {
    first: Input<'a>,
    second: Option<Input<'a>>,
    entries: ReservedVec<Entry>,
}

impl<'a> Cache<'a> {
    pub(super) fn from_views(
        first: KeyView<'a>,
        second: Option<KeyView<'a>>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<KeyLookupCache<'a>>> {
        cancellation.check()?;
        if !candidate(first.len(), 1 + usize::from(second.is_some())) {
            return Ok(None);
        }
        if second.is_some_and(|key| key.len() != first.len()) {
            return Err(failed("inline key cache domains changed row count"));
        }
        // A null extension at position zero says nothing about the
        // declared column. Every segment has that same bound type.
        // An empty build can only supply missing positions.
        let mut integers = !matches!(first, KeyView::Direct(_))
            || second.is_some_and(|view| !matches!(view, KeyView::Direct(_)));
        for key in std::iter::once(first).chain(second) {
            let column = match key {
                KeyView::Direct(column) => Some(column),
                KeyView::Matched { segments, .. } | KeyView::Nullable { segments, .. } => {
                    segments.columns().next()
                }
            };
            if column.is_some_and(|values| !eligible(values)) {
                return Ok(None);
            }
            integers &= matches!(
                column,
                None | Some(KeyColumn::Numeric(_) | KeyColumn::Null(_))
            );
        }
        let required = bytes::<Entry>(SLOTS)?;
        if !super::has_headroom(memory, required) {
            return Ok(None);
        }
        let Some(mut entries) = ReservedVec::try_with_capacity(memory, SLOTS)? else {
            return Ok(None);
        };
        entries.values.resize(SLOTS, VACANT);
        let mut cache = Self {
            first: Input::bind(first),
            second: second.map(Input::bind),
            entries,
        };
        let mut bounds = [Bounds::default(), Bounds::default()];
        let mut hits = 0;
        for row in 0..SAMPLE_ROWS {
            if row.is_multiple_of(64) {
                cancellation.check()?;
            }
            if let Some(exact) = cache.identity(row)? {
                if integers {
                    bounds[0].observe(exact[0]);
                    bounds[1].observe(exact[1]);
                }
                let (slot, prior) = cache.locate(exact);
                hits += usize::from(prior.is_some());
                cache.entries.values[slot] = Entry { exact, group: 0 };
            }
        }
        cancellation.check()?;
        if hits < MIN_SAMPLE_HITS {
            return Ok(None);
        }
        // A compact product needs one group number per slot, without a
        // hash or collision evictions. Keep it within the original credit
        // and leave outliers to the caller's authoritative exact index.
        if integers {
            let limit = (first.len() / 4).min(SLOTS * size_of::<Entry>() / size_of::<usize>());
            let [a, b] = bounds;
            if let Some((left, right)) = a.field(first, limit).and_then(|left| {
                let right = match second {
                    Some(view) => Some(b.field(view, limit / left.slots)?),
                    None => None,
                };
                Some((left, right))
            }) {
                drop(cache);
                return Ok(
                    super::Directory::allocate(left, right, memory, cancellation)?
                        .map(KeyLookupCache::Directory),
                );
            }
        }
        // Sample entries have never reached RowIndex. None may serve a probe.
        cache.entries.values.fill(VACANT);
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.key_cache_batches += 1;
            counts.key_cache_slots += SLOTS as u64;
            counts.key_inline_cache_batches += 1;
        });
        Ok(Some(KeyLookupCache::Inline(cache)))
    }

    fn identity(&self, row: usize) -> Result<Option<[u128; 2]>> {
        let Some(first) = self.first.at(row)? else {
            return Ok(None);
        };
        let second = match &self.second {
            Some(key) => {
                let Some(value) = key.at(row)? else {
                    return Ok(None);
                };
                value
            }
            None => 0,
        };
        Ok(Some([first, second]))
    }

    // Use the existing adjacent entry on a collision. The table is
    // append-or-replace until the entire batch is discarded, so a vacant
    // primary slot also proves that no neighbor was ever used for this key.
    // If both entries are occupied, replace only the second one.
    fn locate(&self, exact: [u128; 2]) -> (usize, Option<usize>) {
        Self::locate_in(&self.entries.values, exact)
    }

    fn locate_in(entries: &[Entry], exact: [u128; 2]) -> (usize, Option<usize>) {
        let slot = bucket(exact);
        let primary = &entries[slot];
        if primary.group == EMPTY {
            return (slot, None);
        }
        if primary.exact == exact {
            return (slot, Some(primary.group));
        }
        let next = (slot + 1) & (SLOTS - 1);
        let neighbor = &entries[next];
        (
            next,
            (neighbor.group != EMPTY && neighbor.exact == exact).then_some(neighbor.group),
        )
    }

    pub(super) fn probe(&self, row: usize) -> Result<Option<Probe>> {
        let Some(exact) = self.identity(row)? else {
            return Ok(None);
        };
        let (slot, group) = self.locate(exact);
        #[cfg(all(test, debug_assertions))]
        if group.is_some() {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.key_inline_cache_hits += 1;
            });
        }
        Ok(Some(Probe {
            slot,
            exact: Some(exact),
            group,
        }))
    }

    pub(super) fn insert(&mut self, probe: Probe, group: usize) {
        self.entries.values[probe.slot] = Entry {
            exact: probe
                .exact
                .expect("inline cache probe retains its exact key"),
            group,
        };
    }
}

fn eligible(key: &KeyColumn) -> bool {
    match key {
        KeyColumn::Null(_) | KeyColumn::Boolean { .. } | KeyColumn::Variable(_) => true,
        KeyColumn::Numeric(values) => values.is_integer(),
        _ => false,
    }
}

fn identity(key: &KeyColumn, row: usize) -> Result<Option<u128>> {
    if row >= key.len() {
        return Err(outside());
    }
    Ok(Some(match key {
        KeyColumn::Null(_) => NULL,
        KeyColumn::Numeric(values) => values
            .integer_ordinal(row)?
            .map_or(NULL, i128::cast_unsigned),
        KeyColumn::Boolean { values, valid } => {
            if valid.value(row) {
                u128::from(values.bit_buffer_view().value(row))
            } else {
                NULL
            }
        }
        KeyColumn::Variable(values) => {
            // Matched dictionaries can have unrelated codebooks. Compare
            // the admitted value bytes after code and validity resolution.
            let Some(row) = values.index(row)? else {
                return Ok(Some(NULL));
            };
            let Some(views) = values.values.views() else {
                // Borrow offset-backed text and binary without allocating a
                // view array. Use Vortex's identical length + inline bytes.
                let bytes = values.values.borrowed_bytes(row)?;
                return Ok((bytes.len() <= 12).then(|| BinaryView::new_inlined(bytes).as_u128()));
            };
            return Ok(inline(&views.views()[row]));
        }
        _ => return Err(failed("inline key cache encountered an unbound domain")),
    }))
}

fn inline(view: &BinaryView) -> Option<u128> {
    if !view.is_inlined() {
        return None;
    }
    // Unused padding is outside the value. Mask it for both direct and
    // mapped inputs before the first comparison or publication.
    let bits = 32 + view.len() * 8;
    let mask = if bits == 128 {
        u128::MAX
    } else {
        (1_u128 << bits) - 1
    };
    Some(view.as_u128() & mask)
}

fn bucket(exact: [u128; 2]) -> usize {
    let mut hash = rustc_hash::FxHasher::default();
    hash.write_u128(exact[0]);
    hash.write_u128(exact[1]);
    usize::try_from(hash.finish() & (SLOTS as u64 - 1)).expect("bounded cache slot")
}
