//! Exact ordinal reuse across ordered spans smaller than the batch-local
//! directory minimum. Keep only integer identities already admitted by this
//! same `RowSet`. No source array, unverified hash or row coordinate survives.
use super::{
    Cache, Entry, Input, KeyColumn, KeyLookupCache, KeyView, Result, SLOTS, VACANT, bytes,
};
use crate::local_primitives::{
    native_capacity::{ReservedVec, has_headroom},
    native_payload::{resident_codes, resident_leaf},
    native_relational_batch::short_integers,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::{
    ArrayRef,
    arrays::{Dict, dict::DictArraySlotsExt as _},
    dtype::DType,
    match_each_integer_ptype,
};

const SAMPLE: usize = 64;
const TILE: usize = 1024;

pub(in crate::local_primitives) struct ShortGroups {
    rows: usize,
    entries: Option<ReservedVec<Entry>>,
}

impl ShortGroups {
    pub(in crate::local_primitives) fn funded(&self, memory: &LiveMemoryPool) -> Result<bool> {
        Ok(self
            .entries
            .as_ref()
            .is_none_or(|entries| entries.belongs_to(memory))
            && has_headroom(memory, bytes::<Entry>(SLOTS)?))
    }

    pub(in crate::local_primitives) fn active(&self, count: usize) -> bool {
        self.entries.is_some() && self.rows + count <= TILE
    }

    /// The normal membership owner already paid for validity, conversion
    /// and logical value validation. Identity comes from values, never codes.
    pub(in crate::local_primitives) fn prepared(
        &mut self,
        key: &KeyColumn,
        groups: usize,
        slots: &mut [usize],
    ) -> Result<bool> {
        let Some(entries) = &self.entries else {
            return Ok(false);
        };
        if key.len() != slots.len() || !matches!(key, KeyColumn::Numeric(v) if v.is_integer()) {
            return Ok(false);
        }
        let input = Input::bind(KeyView::Direct(key));
        for (row, slot) in slots.iter_mut().enumerate() {
            let Some(identity) = input.at(row)? else {
                return Ok(false);
            };
            let Some(group) = Cache::locate_in(&entries.values, [identity, 0]).1 else {
                return Ok(false);
            };
            if group >= groups {
                return Ok(false);
            }
            *slot = group;
        }
        self.rows += slots.len();
        observe_computation!(also_debug; short_group_hits += slots.len() as u64, short_group_rows += slots.len() as u64);
        observe_computation!(also_debug; short_group_prepared_spans += 1, short_group_prepared_rows += slots.len() as u64);
        Ok(true)
    }

    /// Probe only exact, non-nullable positions of one immutable integer
    /// field. A miss changes only caller-owned scratch. The same logical
    /// field remains available for ordinary hash preparation and insertion.
    pub(in crate::local_primitives) fn resolve(
        &mut self,
        key: &ArrayRef,
        dtype: &DType,
        groups: usize,
        slots: &mut [usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let Some(entries) = &self.entries else {
            return Ok(false);
        };
        if !dtype.is_int()
            || dtype.is_nullable()
            || key.dtype() != dtype
            || key.len() != slots.len()
        {
            return Ok(false);
        }
        let Some((leaf, range)) = resident_leaf(key) else {
            return Ok(false);
        };
        if leaf.dtype() != dtype || range.len() != slots.len() {
            return Ok(false);
        }
        let labels;
        let selected = if let Some(dict) = leaf.as_opt::<Dict>() {
            if dict.values().dtype() != dtype {
                return Ok(false);
            }
            let Some(codes) = resident_codes(dict.codes(), leaf.len()) else {
                return Ok(false);
            };
            match_each_integer_ptype!(codes.ptype(), |T| {
                for (slot, &code) in slots.iter_mut().zip(&codes.as_slice::<T>()[range]) {
                    // Unproven codes retain the ordinary provider's error.
                    let Ok(code) = usize::try_from(i128::from(code)) else {
                        return Ok(false);
                    };
                    *slot = code;
                }
            });
            labels = dict.values().clone();
            &labels
        } else {
            for (slot, index) in slots.iter_mut().zip(range) {
                *slot = index;
            }
            &leaf
        };
        let hit = short_integers(selected, slots, context, |value| {
            Cache::locate_in(&entries.values, [value.cast_unsigned(), 0])
                .1
                .filter(|&id| id < groups)
        })?;
        if hit {
            self.rows += slots.len();
            observe_computation!(also_debug; short_group_hits += slots.len() as u64, short_group_rows += slots.len() as u64);
            observe_computation!(also_debug; short_group_direct_spans += 1, short_group_direct_rows += slots.len() as u64);
            if leaf.is::<Dict>() {
                observe_computation!(also_debug; short_group_dictionary_rows += slots.len() as u64);
            }
        }
        Ok(hit)
    }

    pub(in crate::local_primitives) fn bind<'a>(
        previous: Option<Self>,
        key: &'a KeyColumn,
        groups: usize,
        memory: &LiveMemoryPool,
    ) -> Result<(usize, Option<KeyLookupCache<'a>>)> {
        let rows = key.len();
        if rows == 0 || rows >= SAMPLE || !matches!(key, KeyColumn::Numeric(v) if v.is_integer()) {
            return Ok((0, None));
        }
        let mut prior = previous.unwrap_or(Self {
            rows: 0,
            entries: None,
        });
        if prior.rows + rows > TILE {
            prior.rows = 0;
            // New tile, fresh sample. A change of distribution must not
            // retain optional storage indefinitely.
            prior.entries = None;
        }
        if prior.rows == 0 {
            observe_computation!(also_debug; short_group_tiles += 1);
        }
        let next = prior.rows + rows;
        if prior.entries.is_none() && prior.rows < SAMPLE {
            return Ok((next, None));
        }
        if groups > SLOTS || !prior.funded(memory)? {
            return Ok((0, None));
        }
        let entries = if let Some(entries) = prior.entries {
            observe_computation!(also_debug; short_group_rebindings += 1);
            entries
        } else {
            if groups > prior.rows / 2 {
                return Ok((next, None));
            }
            let Some(mut slots) = ReservedVec::try_with_capacity(memory, SLOTS)? else {
                return Ok((0, None));
            };
            slots.values.resize(SLOTS, VACANT);
            observe_computation!(also_debug; short_group_allocations += 1);
            slots
        };
        observe_computation!(also_debug; short_group_rows += rows as u64);
        Ok((
            next,
            Some(KeyLookupCache::Inline(Cache {
                first: Input::bind(KeyView::Direct(key)),
                second: None,
                entries,
            })),
        ))
    }

    pub(in crate::local_primitives) fn complete(
        rows: usize,
        cache: Option<KeyLookupCache<'_>>,
    ) -> Self {
        let entries = match cache {
            Some(KeyLookupCache::Inline(view)) => Some(view.entries),
            _ => None,
        };
        Self { rows, entries }
    }
}
