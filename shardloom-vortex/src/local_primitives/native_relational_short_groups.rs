//! Exact ordinal reuse across ordered spans smaller than the batch-local
//! directory minimum. Keep only integer identities already admitted by this
//! same `RowSet`. No source array, unverified hash or row coordinate survives.
use super::{
    Cache, Entry, Input, KeyColumn, KeyLookupCache, KeyView, Result, SLOTS, VACANT, bytes,
};
use crate::local_primitives::{
    native_capacity::{ReservedVec, has_headroom},
    native_payload::resident_leaf,
};
use shardloom_exec::live_memory::LiveMemoryPool;
use vortex::array::{
    ArrayRef,
    arrays::{Primitive, Struct, struct_::StructArrayExt as _},
    dtype::DType,
    match_each_integer_ptype,
    validity::Validity,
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

    // Read only a resident, unmasked primitive interval. Validate the real
    // field on each span. A cache miss writes only to the caller's scratch.
    // No pending source position may advance on a decline.
    pub(in crate::local_primitives) fn resolve(
        &mut self,
        array: &ArrayRef,
        name: &str,
        dtype: &DType,
        groups: usize,
        slots: &mut [usize],
    ) -> bool {
        let Some(entries) = &self.entries else {
            return false;
        };
        if self.rows + slots.len() > TILE || !dtype.is_int() || array.dtype().is_nullable() {
            return false;
        }
        let Some((parent, visible)) = resident_leaf(array) else {
            return false;
        };
        let Some(fields) = parent.as_opt::<Struct>() else {
            return false;
        };
        let Ok(key) = fields.unmasked_field_by_name(name) else {
            return false;
        };
        if parent.dtype() != array.dtype() || key.dtype() != dtype || key.len() != parent.len() {
            return false;
        }
        let Some((leaf, interval)) = resident_leaf(key) else {
            return false;
        };
        let Some(primitive) = leaf.as_opt::<Primitive>() else {
            return false;
        };
        if leaf.dtype() != dtype
            || interval.len() != key.len()
            || visible.end > interval.len()
            || visible.len() != slots.len()
            || !matches!(
                primitive.validity(),
                Ok(Validity::NonNullable | Validity::AllValid)
            )
            || primitive.buffer_handle().as_host_opt().is_none_or(|buf| {
                leaf.len().checked_mul(primitive.ptype().byte_width()) != Some(buf.len())
            })
        {
            return false;
        }
        let range = interval.start + visible.start..interval.start + visible.end;
        let hit = match_each_integer_ptype!(primitive.ptype(), |T| {
            let Some(values) = primitive.as_slice::<T>().get(range) else {
                return false;
            };
            Self::map(&entries.values, values, groups, slots)
        });
        if hit {
            self.rows += slots.len();
            observe_computation!(also_debug; short_group_hits += slots.len() as u64, short_group_rows += slots.len() as u64);
            observe_computation!(also_debug; short_group_direct_spans += 1, short_group_direct_rows += slots.len() as u64);
        }
        hit
    }

    fn map<T: Copy + Into<i128>>(
        entries: &[Entry],
        values: &[T],
        groups: usize,
        slots: &mut [usize],
    ) -> bool {
        for (&value, slot) in values.iter().zip(slots) {
            let exact = [value.into().cast_unsigned(), 0];
            let Some(group) = Cache::locate_in(entries, exact).1 else {
                return false;
            };
            if group >= groups {
                return false;
            }
            *slot = group;
        }
        true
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
