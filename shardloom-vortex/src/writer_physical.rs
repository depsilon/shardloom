// SPDX-License-Identifier: Apache-2.0
//! Shared decisions on the numeric values already held by a writer.
//! A provider can lower an unfavorable dictionary to its own representation.
//! No compressed input is decoded to make this optional decision.

use std::hash::{BuildHasher as _, Hash};
#[cfg(not(feature = "vortex-local-primitives"))]
use vortex::array::arrays::{Decimal, decimal::DecimalArrayExt as _};
#[cfg(feature = "vortex-write")]
use vortex::array::validity::Validity;
use vortex::array::{ArrayRef, arrays::Slice, dtype::DecimalType};
use vortex::array::{arrays::Primitive, match_each_integer_ptype};
use vortex::error::VortexResult;

/// Dictionary probes see a complete sample chosen by the native writer.
/// A persisted file choice binds before its first write and can use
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
    FirstBatch { field: usize },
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

const BUCKET_BITS: u32 = 13;
const BITS: usize = 1 << BUCKET_BITS;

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

    fn bucket<T: Hash>(value: T) -> u16 {
        let [a, b, ..] = rustc_hash::FxBuildHasher.hash_one(value).to_le_bytes();
        u16::from_le_bytes([a, b]) & ((1 << BUCKET_BITS) - 1)
    }

    fn insert(&mut self, bucket: u16) {
        let index = usize::from(bucket);
        let word = &mut self.bits[index / 64];
        let bit = 1_u64 << (index % 64);
        self.distinct += usize::from(*word & bit == 0);
        *word |= bit;
    }
}

#[cfg(feature = "vortex-write")]
fn dictionary_objective(valid: usize, distinct_lower_bound: usize) -> Objective {
    if distinct_lower_bound > valid / 2 {
        Objective::AvoidDictionary
    } else {
        Objective::Existing
    }
}

#[cfg(feature = "vortex-write")]
pub(crate) fn more_than_half_distinct<T: Hash>(values: &[T]) -> bool {
    distinct_buckets(values, Occupancy::bucket)
}

#[cfg(feature = "vortex-write")]
fn distinct_buckets<'a, T>(values: &'a [T], bucket: impl Fn(&'a T) -> u16) -> bool {
    if !(64..=BITS).contains(&values.len()) {
        return false;
    }
    let mut occupied = Occupancy::new();
    for value in values {
        occupied.insert(bucket(value));
        if dictionary_objective(values.len(), occupied.distinct) == Objective::AvoidDictionary {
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
pub(crate) mod prefix;
#[cfg(all(
    feature = "universal-format-io",
    feature = "vortex-local-primitives",
    unix
))]
#[cfg(feature = "vortex-write")]
pub(crate) use prefix::{Observation, ReplayProfile, ReplaySamples};

// One dispatch per physical leaf. No owned array or per-value virtual call.
trait NumericVisitor {
    fn observe<T: Copy + Hash + Into<i128>>(
        &mut self,
        values: &[T],
        origin: usize,
        leaf: &ArrayRef,
    ) -> VortexResult<bool>;
}

#[cfg(feature = "vortex-write")]
struct CompleteProbe;

#[cfg(feature = "vortex-write")]
impl NumericVisitor for CompleteProbe {
    fn observe<T: Copy + Hash + Into<i128>>(
        &mut self,
        values: &[T],
        _origin: usize,
        leaf: &ArrayRef,
    ) -> VortexResult<bool> {
        Ok(
            matches!(leaf.validity()?, Validity::AllValid | Validity::NonNullable)
                && if leaf.dtype().is_decimal() {
                    distinct_buckets(values, |&v| Occupancy::bucket(Into::<i128>::into(v)))
                } else {
                    more_than_half_distinct(values)
                },
        )
    }
}

pub(crate) fn numeric_objective(chunk: &ArrayRef, scope: Scope) -> VortexResult<Objective> {
    match scope {
        #[cfg(all(
            feature = "universal-format-io",
            feature = "vortex-local-primitives",
            unix
        ))]
        Scope::FirstBatch { field } => prefix::first_objective(chunk, field),
        #[cfg(feature = "vortex-write")]
        Scope::CompleteProbe => Ok(if visit_range(chunk, 0..chunk.len(), &mut CompleteProbe)? {
            Objective::AvoidDictionary
        } else {
            Objective::Existing
        }),
    }
}

// A view can wrap the record, its field, or both. Borrow the original
// owner for this call only, preserving both offsets without allocating.
fn physical_range(
    mut array: &ArrayRef,
    mut range: std::ops::Range<usize>,
) -> Option<(&ArrayRef, std::ops::Range<usize>)> {
    for _ in 0..16 {
        if range.start > range.end || range.end > array.len() || !array.is_host() {
            return None;
        }
        let Some(slice) = array.as_opt::<Slice>() else {
            return Some((array, range));
        };
        let start = slice.slice_range().start;
        range = start.checked_add(range.start)?..start.checked_add(range.end)?;
        array = array.slots().first()?.as_ref()?;
    }
    None
}

fn visit_range(
    chunk: &ArrayRef,
    range: std::ops::Range<usize>,
    visitor: &mut impl NumericVisitor,
) -> VortexResult<bool> {
    let Some((leaf, range)) = physical_range(chunk, range) else {
        return Ok(false);
    };
    if let Some(array) = leaf.as_opt::<Primitive>()
        && array.data().ptype().is_int()
    {
        return match_each_integer_ptype!(array.data().ptype(), |P| {
            visitor.observe(&array.as_slice::<P>()[range.clone()], range.start, leaf)
        });
    }
    #[cfg(feature = "vortex-local-primitives")]
    let Some(decimal) = crate::native_provider_memory::decimal::Leaf::bind(leaf).filter(|d| {
        d.buffer_handle().as_host_opt().is_some_and(|bytes| {
            leaf.len().checked_mul(d.values_type().byte_width()) == Some(bytes.len())
        })
    }) else {
        return Ok(false);
    };
    #[cfg(not(feature = "vortex-local-primitives"))]
    let Some(decimal) = leaf.as_opt::<Decimal>() else {
        return Ok(false);
    };
    match decimal.values_type() {
        DecimalType::I8 => {
            visitor.observe(&decimal.buffer::<i8>()[range.clone()], range.start, leaf)
        }
        DecimalType::I16 => {
            visitor.observe(&decimal.buffer::<i16>()[range.clone()], range.start, leaf)
        }
        DecimalType::I32 => {
            visitor.observe(&decimal.buffer::<i32>()[range.clone()], range.start, leaf)
        }
        DecimalType::I64 => {
            visitor.observe(&decimal.buffer::<i64>()[range.clone()], range.start, leaf)
        }
        DecimalType::I128 => {
            visitor.observe(&decimal.buffer::<i128>()[range.clone()], range.start, leaf)
        }
        DecimalType::I256 => Ok(false),
    }
}

/// The writer binds on the caller and can run the compressor on a worker.
/// Carry that invocation's witness into the closure, never a global counter.
#[cfg(all(test, feature = "vortex-write"))]
pub(crate) mod observation {
    use std::sync::{Arc, atomic::AtomicBool};

    #[derive(Default)]
    pub(crate) struct Witness {
        pub(crate) omitted: AtomicBool,
        pub(crate) reused: AtomicBool,
    }

    thread_local! {
        static WITNESS: std::cell::RefCell<Option<Arc<Witness>>> = const { std::cell::RefCell::new(None) };
    }

    pub(crate) fn capture() -> Option<Arc<Witness>> {
        WITNESS.with_borrow(Clone::clone)
    }

    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "universal-format-io",
        unix
    ))]
    pub(crate) fn require_dictionary_omission<T>(write: impl FnOnce() -> T) -> T {
        verify_probe(write, false)
    }

    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "universal-format-io",
        unix
    ))]
    pub(crate) fn verify_probe<T>(write: impl FnOnce() -> T, reused: bool) -> T {
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                WITNESS.replace(None);
            }
        }
        let witness = Arc::new(Witness::default());
        WITNESS.replace(Some(witness.clone()));
        let _reset = Reset;
        let output = write();
        assert!(
            witness.omitted.load(std::sync::atomic::Ordering::Relaxed),
            "no eligible numeric writer avoided its dictionary"
        );
        assert_eq!(
            witness.reused.load(std::sync::atomic::Ordering::Relaxed),
            reused,
            "unexpected completed observation reuse"
        );
        output
    }
}
