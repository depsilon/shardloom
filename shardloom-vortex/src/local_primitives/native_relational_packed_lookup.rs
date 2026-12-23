// SPDX-License-Identifier: Apache-2.0
//! Bounded, exact-owner bindings for repeated sparse integer projections.
//! No dictionary code or payload value is read during admission.

use super::{
    ArrayRef, BitPacked, ExecutionCtx, NativeExecutionContext, NativePType, Packed, PrimitiveArray,
    Result, Values, failed, resident_codes, vortex_error,
};
use crate::owned_buffers::has_headroom;
use shardloom_exec::live_memory::MemoryLease;
use std::sync::OnceLock;
use vortex::{
    array::{
        match_each_integer_ptype,
        patches::{PATCH_CHUNK_SIZE, Patches},
    },
    encodings::fastlanes::{BitPackedArray, BitPackedArrayExt as _, bitpack_decompress},
};

#[derive(Default)]
pub(in super::super) struct Bindings([OnceLock<Box<Binding>>; 2]);

impl Bindings {
    pub(super) fn admit(count: usize, context: &NativeExecutionContext<'_>) -> bool {
        // A handful of chunks usually cover a single result. Keep the
        // one-shot probe there and when retention could crowd out output.
        count >= 16
            && has_headroom(
                context.memory(),
                (count as u64).saturating_mul(2 * size_of::<Binding>() as u64),
            )
    }

    pub(super) fn get(&self, source: &ArrayRef) -> Option<&Binding> {
        self.0
            .iter()
            .filter_map(OnceLock::get)
            .map(Box::as_ref)
            .find(|b| ArrayRef::ptr_eq(&b.source, source))
    }

    pub(super) fn retain(
        &self,
        source: &ArrayRef,
        packed: Packed,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Values<'_>> {
        let Some(slot) = self.0.iter().find(|slot| slot.get().is_none()) else {
            return Ok(Values::Packed(packed));
        };
        let Some(lease) = context.memory().try_reserve(size_of::<Binding>() as u64)? else {
            return Ok(Values::Packed(packed));
        };
        let direct = Direct::bind(&packed);
        let binding = Box::new(Binding {
            source: source.clone(),
            packed,
            direct,
            _lease: lease,
        });
        context.check_cancelled()?;
        if let Err(other) = slot.set(binding) {
            // Another worker may have published an entirely different field.
            // No wait or second allocation is necessary.
            return Ok(Values::Packed(other.packed));
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.numeric_gather_bindings += 1;
        });
        Ok(Values::Bound(slot.get().ok_or_else(|| {
            failed("missing retained integer binding")
        })?))
    }
}

pub(super) struct Binding {
    source: ArrayRef,
    packed: Packed,
    direct: Option<Direct>,
    _lease: MemoryLease,
}

impl Binding {
    pub(super) fn len(&self) -> usize {
        self.source.len()
    }

    pub(super) fn read<T: NativePType>(
        &self,
        row: usize,
        execution: &mut ExecutionCtx,
    ) -> Result<Option<T>> {
        let Some(direct) = &self.direct else {
            return self.packed.read(row, execution);
        };
        let address = self.packed.address(row)?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.numeric_gather_bound_rows += 1;
            counts.numeric_gather_encoded_rows += 1;
        });
        if let Some(patches) = &direct.patches
            && let Some(index) = patches.find(address)
        {
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.numeric_gather_patch_rows += 1;
            });
            return Ok(Some(patches.values.as_slice::<T>()[index]));
        }
        // Vortex owns signed conversion, physical bit offsets and width.
        let value = bitpack_decompress::unpack_single(direct.array.as_view(), address)
            .map_err(vortex_error)?;
        if value.dtype() != self.source.dtype() || value.is_null() {
            return Err(failed("invalid bound integer result"));
        }
        Ok(value.as_primitive().typed_value::<T>())
    }
}

struct Direct {
    array: BitPackedArray,
    patches: Option<Overlay>,
}

impl Direct {
    fn bind(packed: &Packed) -> Option<Self> {
        // Packed::bind already proved physical bit storage and validity.
        // A frame must still run its own arithmetic through the provider.
        let array = packed.values.as_opt::<BitPacked>()?;
        let patches = if let Some(patches) = array.patches() {
            Some(Overlay::bind(&patches, &packed.values)?)
        } else {
            None
        };
        Some(Self {
            array: array.into_owned(),
            patches,
        })
    }
}

struct Overlay {
    indices: PrimitiveArray,
    values: PrimitiveArray,
}

fn coordinate(array: &PrimitiveArray, row: usize) -> Option<usize> {
    match_each_integer_ptype!(array.ptype(), |I| {
        usize::try_from(i128::from(array.as_slice::<I>()[row])).ok()
    })
}

impl Overlay {
    fn bind(patches: &Patches, source: &ArrayRef) -> Option<Self> {
        let count = patches.num_patches();
        if source.len() > 65_536
            || count > 1024
            || patches.offset() != 0
            || patches.array_len() != source.len()
            || patches.dtype() != source.dtype()
        {
            return None;
        }
        let indices = resident_codes(patches.indices(), count)?.into_owned();
        let values = resident_codes(patches.values(), count)?.into_owned();
        let mut previous = None;
        for row in 0..count {
            let index = coordinate(&indices, row)?;
            if index >= source.len() || previous.is_some_and(|last| last >= index) {
                return None;
            }
            previous = Some(index);
        }
        // A directory is redundant only if every physical boundary agrees
        // with the flat sorted patch indices. Otherwise keep Vortex's probe.
        if let Some(offsets) = patches.chunk_offsets() {
            let chunks = source.len().div_ceil(PATCH_CHUNK_SIZE);
            let offsets = resident_codes(offsets, chunks)?.into_owned();
            if patches.offset_within_chunk() != Some(0) {
                return None;
            }
            let base = coordinate(&offsets, 0)?;
            let mut next = 0;
            for chunk in 0..chunks {
                while next < count && coordinate(&indices, next)? < chunk * PATCH_CHUNK_SIZE {
                    next += 1;
                }
                if coordinate(&offsets, chunk)?.checked_sub(base)? != next {
                    return None;
                }
            }
        }
        Some(Self { indices, values })
    }

    fn find(&self, address: usize) -> Option<usize> {
        match_each_integer_ptype!(self.indices.ptype(), |I| {
            let key = I::try_from(address).ok()?;
            self.indices.as_slice::<I>().binary_search(&key).ok()
        })
    }
}
