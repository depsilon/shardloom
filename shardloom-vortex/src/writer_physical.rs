// SPDX-License-Identifier: Apache-2.0
//! Shared decisions on the numeric values already held by a writer.
//! A provider can lower an unfavorable dictionary to its own representation.
//! No compressed input is decoded to make this optional decision.

use std::hash::{BuildHasher as _, Hash};
use vortex::array::{
    ArrayRef,
    arrays::{Decimal, Slice, decimal::DecimalArrayExt as _, slice::SliceArraySlotsExt as _},
    dtype::DecimalType,
    validity::Validity,
};
use vortex::array::{arrays::Primitive, match_each_integer_ptype};
use vortex::error::VortexResult;

/// Dictionary probes see a complete sample chosen by the native writer.
/// A persisted file choice binds at the first validated batch and can use
/// only a bounded prefix. It never establishes facts for subsequent rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scope {
    #[cfg(feature = "vortex-write")]
    CompleteProbe,
    #[cfg(all(
        feature = "universal-format-io",
        feature = "vortex-local-primitives",
        unix
    ))]
    FirstBatch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Objective {
    Existing,
    /// More than half the supplied values are distinct in the probe.
    #[cfg(feature = "vortex-write")]
    AvoidDictionary,
    /// A dense prefix fits in a small, exactly observed dictionary.
    #[cfg(all(
        feature = "universal-format-io",
        feature = "vortex-local-primitives",
        unix
    ))]
    PreferDictionary,
    /// More than half are distinct across the prefix and its component
    /// windows. At least two high bytes are cheap sign extension.
    #[cfg(all(
        feature = "universal-format-io",
        feature = "vortex-local-primitives",
        unix
    ))]
    SeparateBytes,
}

const BITS: usize = 8192;

/// One KiB on the stack. Collisions only weaken the bound. Nothing about
/// source uniqueness, constraints or future populations follows from it.
struct Occupancy {
    bits: [u64; BITS / 64],
    distinct: usize,
}

impl Occupancy {
    fn new() -> Self {
        Self {
            bits: [0; BITS / 64],
            distinct: 0,
        }
    }

    fn observe<T: Hash>(&mut self, value: T) {
        let [a, b, ..] = rustc_hash::FxBuildHasher.hash_one(value).to_le_bytes();
        let index = usize::from(u16::from_le_bytes([a, b])) & (BITS - 1);
        let word = &mut self.bits[index / 64];
        let bit = 1_u64 << (index % 64);
        self.distinct += usize::from(*word & bit == 0);
        *word |= bit;
    }
}

#[cfg(feature = "vortex-write")]
pub(crate) fn more_than_half_distinct<T: Hash>(values: &[T]) -> bool {
    if !(64..=BITS).contains(&values.len()) {
        return false;
    }
    let mut occupied = Occupancy::new();
    for value in values {
        occupied.observe(value);
        if occupied.distinct > values.len() / 2 {
            return true;
        }
    }
    false
}

#[cfg(all(
    feature = "universal-format-io",
    feature = "vortex-local-primitives",
    unix
))]
/// The first batch can only suggest an encoding. For repetition keep exact
/// values (at most four bits per code), never an upper bound inferred from
/// occupied hash buckets. A large domain can still justify byte separation.
fn first_batch<T: Copy + Hash + Into<i128>>(
    values: &[T],
    origin: usize,
    validity: &Validity,
    decimal: bool,
) -> Objective {
    use crate::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;
    use vortex::array::arrays::{Bool, bool::BoolArrayExt as _};
    let rows = values.len().min(MAX_PROFILE_SAMPLE_ROWS);
    if rows < 512 || matches!(validity, Validity::AllInvalid) {
        return Objective::Existing;
    }
    let mask = match validity {
        Validity::Array(array) => {
            let Some(bits) = array.as_opt::<Bool>().filter(|_| array.is_host()) else {
                return Objective::Existing;
            };
            Some(bits.to_bit_buffer())
        }
        _ => None,
    };
    let mut small = [0_i128; 16];
    let mut distinct = 0;
    let mut separate = decimal;
    let mut total = Occupancy::new();
    let mut valid = 0;
    let half = rows.div_ceil(2);
    for (window, slice) in values[..rows].chunks(half).enumerate() {
        let mut local = Occupancy::new();
        let mut count = 0;
        for (i, &value) in slice.iter().enumerate() {
            let row = origin + window * half + i;
            if mask.as_ref().is_some_and(|mask| !mask.value(row)) {
                continue;
            }
            let coefficient = value.into();
            if distinct <= small.len() && !small[..distinct].contains(&coefficient) {
                if let Some(slot) = small.get_mut(distinct) {
                    *slot = coefficient;
                }
                distinct += 1;
            }
            separate &= coefficient.unsigned_abs() < 1_u128 << 48;
            if separate {
                total.observe(value);
                local.observe(value);
            } else if distinct > small.len() {
                return Objective::Existing;
            }
            count += 1;
        }
        if count < 128 {
            return Objective::Existing;
        }
        separate &= local.distinct > count / 2;
        valid += count;
    }
    if distinct <= small.len() {
        Objective::PreferDictionary
    } else if separate && total.distinct > valid / 2 {
        Objective::SeparateBytes
    } else {
        Objective::Existing
    }
}

fn decide<T: Copy + Hash + Into<i128>>(
    values: &[T],
    range: std::ops::Range<usize>,
    leaf: &ArrayRef,
    scope: Scope,
) -> VortexResult<Objective> {
    let validity = leaf.validity()?;
    match scope {
        #[cfg(all(
            feature = "universal-format-io",
            feature = "vortex-local-primitives",
            unix
        ))]
        Scope::FirstBatch => {
            let origin = range.start;
            let separable = leaf.is::<Decimal>() && std::mem::size_of::<T>() == 8;
            Ok(first_batch(&values[range], origin, &validity, separable))
        }
        #[cfg(feature = "vortex-write")]
        Scope::CompleteProbe => {
            if matches!(validity, Validity::AllValid | Validity::NonNullable)
                && more_than_half_distinct(&values[range])
            {
                Ok(Objective::AvoidDictionary)
            } else {
                Ok(Objective::Existing)
            }
        }
    }
}

/// Borrow the exact held range at its physical width. Never expand an
/// encoded array or narrow a coefficient to select a writer strategy.
pub(crate) fn numeric_objective(chunk: &ArrayRef, scope: Scope) -> VortexResult<Objective> {
    if !chunk.is_host() {
        return Ok(Objective::Existing);
    }
    let (leaf, range) = chunk.as_opt::<Slice>().map_or_else(
        || (chunk, 0..chunk.len()),
        |slice| (slice.child(), slice.slice_range().clone()),
    );
    if let Some(array) = leaf.as_opt::<Primitive>()
        && array.data().ptype().is_int()
    {
        return match_each_integer_ptype!(array.data().ptype(), |P| {
            decide(array.as_slice::<P>(), range, leaf, scope)
        });
    }
    let Some(decimal) = leaf.as_opt::<Decimal>() else {
        return Ok(Objective::Existing);
    };
    match decimal.values_type() {
        DecimalType::I8 => decide(&decimal.buffer::<i8>(), range, leaf, scope),
        DecimalType::I16 => decide(&decimal.buffer::<i16>(), range, leaf, scope),
        DecimalType::I32 => decide(&decimal.buffer::<i32>(), range, leaf, scope),
        DecimalType::I64 => decide(&decimal.buffer::<i64>(), range, leaf, scope),
        DecimalType::I128 => decide(&decimal.buffer::<i128>(), range, leaf, scope),
        DecimalType::I256 => Ok(Objective::Existing),
    }
}
