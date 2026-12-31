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
#[cfg(feature = "vortex-write")]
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
    /// The same evidence holds across the prefix and its component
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
fn separated(values: &[i64], origin: usize, validity: &Validity) -> bool {
    use crate::universal_format_io::first_batch_profile::MAX_PROFILE_SAMPLE_ROWS;
    use vortex::array::arrays::{Bool, bool::BoolArrayExt as _};
    let rows = values.len().min(MAX_PROFILE_SAMPLE_ROWS);
    if rows < 512 || matches!(validity, Validity::AllInvalid) {
        return false;
    }
    let mask = match validity {
        Validity::Array(array) => {
            let Some(bits) = array.as_opt::<Bool>().filter(|_| array.is_host()) else {
                return false;
            };
            Some(bits.to_bit_buffer())
        }
        _ => None,
    };
    let mut total = Occupancy::new();
    let mut valid = 0;
    for (window, slice) in values[..rows].chunks(rows.div_ceil(2)).enumerate() {
        let mut local = Occupancy::new();
        let mut count = 0;
        for (i, &value) in slice.iter().enumerate() {
            let row = origin + window * rows.div_ceil(2) + i;
            if mask.as_ref().is_some_and(|mask| !mask.value(row)) {
                continue;
            }
            if value.unsigned_abs() >= 1_u64 << 48 {
                return false;
            }
            total.observe(value);
            local.observe(value);
            count += 1;
        }
        if count < 128 || local.distinct <= count / 2 {
            return false;
        }
        valid += count;
    }
    total.distinct > valid / 2
}

/// Ask the held representation only. A slice borrows its own exact extent.
/// Visiting a private width as another physical type is never permitted.
pub(crate) fn numeric_objective(chunk: &ArrayRef, scope: Scope) -> VortexResult<Objective> {
    if !chunk.is_host() {
        return Ok(Objective::Existing);
    }
    let (leaf, range) = chunk.as_opt::<Slice>().map_or_else(
        || (chunk, 0..chunk.len()),
        |slice| (slice.child(), slice.slice_range().clone()),
    );
    if let Some(decimal) = leaf.as_opt::<Decimal>()
        && decimal.values_type() == DecimalType::I64
    {
        let values = decimal.buffer::<i64>();
        let values = &values[range.clone()];
        match scope {
            #[cfg(all(
                feature = "universal-format-io",
                feature = "vortex-local-primitives",
                unix
            ))]
            Scope::FirstBatch => {
                if separated(values, range.start, &leaf.validity()?) {
                    return Ok(Objective::SeparateBytes);
                }
            }
            #[cfg(feature = "vortex-write")]
            Scope::CompleteProbe => {
                if matches!(
                    chunk.validity()?,
                    Validity::AllValid | Validity::NonNullable
                ) && more_than_half_distinct(values)
                {
                    return Ok(Objective::AvoidDictionary);
                }
            }
        }
        return Ok(Objective::Existing);
    }
    #[cfg(feature = "vortex-write")]
    if scope == Scope::CompleteProbe
        && let Some(array) = leaf.as_opt::<Primitive>()
        && array.data().ptype().is_int()
        && matches!(
            chunk.validity()?,
            Validity::AllValid | Validity::NonNullable
        )
        && match_each_integer_ptype!(array.data().ptype(), |P| {
            more_than_half_distinct(&array.as_slice::<P>()[range])
        })
    {
        return Ok(Objective::AvoidDictionary);
    }
    Ok(Objective::Existing)
}
