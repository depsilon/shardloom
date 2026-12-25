//! Reversible exact totals for aggregates and moving frames. Keep integer
//! and finite IEEE observations exact until final rounding.

use shardloom_core::{FloatPolicy, Result, ShardLoomError, float_policy::CANONICAL_F64_NAN_BITS};

#[path = "native_float_coefficient.rs"]
mod coefficient;
use coefficient::Coefficient;

#[path = "native_float_numerator.rs"]
mod numerator;
use numerator::Numerator;

#[path = "native_float_rounding.rs"]
mod rounding;

// A finite F64 coefficient uses at most 2098 bits. Multiplication by a u64
// observation count needs at most 2162, covered by 34 limbs (2176 bits).
const LIMBS: usize = 34;
// Incoming F64 and integer terms both fit below the carry word.
const _: () = assert!(2098 <= (LIMBS - 1) * u64::BITS as usize);
const FRACTION_MASK: u64 = (1 << 52) - 1;

/// Nonfinite participation stays separate from finite accumulation, so removal
/// and merging never ask IEEE arithmetic to undo an infinity or NaN.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Specials {
    nan: u64,
    positive: u64,
    negative: u64,
}

impl Specials {
    #[cfg(feature = "vortex-write")]
    pub(super) fn parts(self) -> [u64; 3] {
        [self.nan, self.positive, self.negative]
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn from_parts(parts: [u64; 3], count: u64) -> Result<Self> {
        let [nan, positive, negative] = parts;
        if nan
            .checked_add(positive)
            .and_then(|sum| sum.checked_add(negative))
            .is_none_or(|sum| sum > count)
        {
            return Err(failed("nonfinite counts exceed observation count"));
        }
        Ok(Self {
            nan,
            positive,
            negative,
        })
    }

    pub(super) fn add(&mut self, value: f64) -> Result<bool> {
        self.adjust(value, false)
    }

    fn remove(&mut self, value: f64) -> Result<bool> {
        self.adjust(value, true)
    }

    fn adjust(&mut self, value: f64, remove: bool) -> Result<bool> {
        let slot = if value.is_nan() {
            &mut self.nan
        } else if value == f64::INFINITY {
            &mut self.positive
        } else if value == f64::NEG_INFINITY {
            &mut self.negative
        } else {
            return Ok(false);
        };
        *slot = if remove {
            slot.checked_sub(1)
        } else {
            slot.checked_add(1)
        }
        .ok_or_else(|| failed("nonfinite observation count overflow or underflow"))?;
        Ok(true)
    }

    pub(super) fn merge(&mut self, other: Self) -> Result<()> {
        let add = |left: u64, right| {
            left.checked_add(right)
                .ok_or_else(|| failed("nonfinite observation count overflow"))
        };
        *self = Self {
            nan: add(self.nan, other.nan)?,
            positive: add(self.positive, other.positive)?,
            negative: add(self.negative, other.negative)?,
        };
        Ok(())
    }

    pub(super) fn result(self) -> Option<f64> {
        if self.nan != 0 || (self.positive != 0 && self.negative != 0) {
            Some(f64::from_bits(CANONICAL_F64_NAN_BITS))
        } else if self.positive != 0 {
            Some(f64::INFINITY)
        } else if self.negative != 0 {
            Some(f64::NEG_INFINITY)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Total {
    coefficient: Numerator,
    count: u64,
    specials: Specials,
}

impl Total {
    /// Preserve the original width through both framed and grouped updates.
    pub(super) fn observe_number(
        &mut self,
        value: &super::native_relational_keys::Cell,
        add: bool,
        policy: FloatPolicy,
    ) -> Result<()> {
        use super::native_relational_keys::Cell;
        match value {
            Cell::NegativeInteger(n) => self.observe_integer(i128::from(*n), add),
            Cell::NonnegativeInteger(n) => self.observe_integer(i128::from(*n), add),
            _ => {
                let number = super::native_relational_aggregate::number(value)?;
                if add {
                    self.add(number, policy)
                } else {
                    self.remove(number)
                }
            }
        }
    }

    pub(super) fn count(&self) -> u64 {
        self.count
    }

    pub(super) fn add(&mut self, value: f64, policy: FloatPolicy) -> Result<()> {
        if !policy.admits(value) {
            return Err(failed("requires finite observations"));
        }
        self.update(true, |next| {
            if !next.specials.add(value)? {
                next.adjust(value, false)?;
            }
            Ok(())
        })
    }

    pub(super) fn remove(&mut self, value: f64) -> Result<()> {
        self.update(false, |next| {
            if !next.specials.remove(value)? {
                next.adjust(value, true)?;
            }
            Ok(())
        })
    }

    /// Both i64 and u64 observations fit a single unsigned magnitude limb.
    /// Promotion preserves every whole unit, including on removal.
    pub(super) fn observe_integer(&mut self, value: i128, add: bool) -> Result<()> {
        let magnitude = u64::try_from(value.unsigned_abs())
            .map_err(|_| failed("integer observation exceeds 64 bits"))?;
        self.update(add, |next| {
            next.coefficient
                .observe_integer(magnitude, value.is_negative() ^ !add)
        })?;
        #[cfg(all(test, debug_assertions))]
        if matches!(self.coefficient, Numerator::Integer(_)) {
            super::native_relational_observation::record(|counts| {
                counts.window_integer_total_updates += 1;
            });
        }
        Ok(())
    }

    fn update(&mut self, add: bool, apply: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        let count = if add {
            self.count
                .checked_add(1)
                .ok_or_else(|| failed("count overflow"))?
        } else {
            self.count
                .checked_sub(1)
                .ok_or_else(|| failed("empty frame removal"))?
        };
        // Each observation changes either one checked special count or
        // one finite term. Both finite encodings end below the last limb,
        // so a spare limb absorbs even a carry through every active word.
        // Only the final removal has a postcondition after the update.
        if count != 0 && self.coefficient.has_carry_room() {
            apply(self)?;
        } else {
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|c| c.window_total_staged_updates += 1);
            let mut next = *self;
            apply(&mut next)?;
            if count == 0 && (!next.coefficient.is_zero() || next.specials != Specials::default()) {
                return Err(failed("empty frame retained a nonzero total"));
            }
            *self = if count == 0 { Self::default() } else { next };
        }
        self.count = count;
        Ok(())
    }

    pub(super) fn merge(&mut self, other: &Self) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.window_total_merges += 1);
        let count = self
            .count
            .checked_add(other.count)
            .ok_or_else(|| failed("count overflow"))?;
        let mut next = *self;
        next.coefficient.merge(&other.coefficient)?;
        next.specials.merge(other.specials)?;
        next.count = count;
        *self = next;
        Ok(())
    }

    fn adjust(&mut self, value: f64, subtract: bool) -> Result<()> {
        if !value.is_finite() {
            return Err(failed("requires finite observations"));
        }
        let bits = value.to_bits();
        let exponent = ((bits >> 52) & 0x7ff) as usize;
        let mantissa = (bits & FRACTION_MASK) | if exponent == 0 { 0 } else { 1 << 52 };
        self.coefficient.add_term(
            mantissa,
            exponent.saturating_sub(1),
            (bits >> 63 != 0) ^ subtract,
        )
    }

    pub(super) fn finish(&self, average: bool) -> Result<Option<f64>> {
        if self.count == 0 {
            return Ok(None);
        }
        if let Some(value) = self.specials.result() {
            return Ok(Some(value));
        }
        let divisor = if average { self.count } else { 1 };
        self.coefficient.finish(divisor).map(Some)
    }
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native floating frame {message}; no fallback execution was attempted"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(debug_assertions)]
    #[test]
    fn native_float_total_divides_once_only_for_a_remaining_odd_factor() {
        let mut value = Total::default();
        value.add(0.5, FloatPolicy::Strict).unwrap();
        let session = crate::local_primitives::native_relational_observation::Session::start();
        let mut total = Total::default();
        for n in 1..=8 {
            total.merge(&value).unwrap();
            assert_eq!(total.finish(false).unwrap(), Some(f64::from(n) / 2.0));
            assert_eq!(total.finish(true).unwrap(), Some(0.5));
        }
        let counts = session.finish();
        assert_eq!(counts.window_total_merges, 8);
        // Counts 3, 5, 6 and 7 each require a division. The other
        // counts are powers of two, and no sum needs division.
        assert_eq!(counts.window_wide_divisions, 4);
    }

    #[test]
    fn native_float_total_retains_all_unsigned_bits_across_merge_and_removal() {
        let mut total = Total::default();
        let maximum = i128::from(u64::MAX);
        total.observe_integer(maximum, true).unwrap();
        let mut other = Total::default();
        other.observe_integer(i128::from(i64::MIN), true).unwrap();
        total.merge(&other).unwrap();
        total.merge(&other).unwrap();
        assert_eq!(total.finish(false).unwrap(), Some(-1.0));
        assert_eq!(total.finish(true).unwrap(), Some(-1.0 / 3.0));
        total.observe_integer(maximum, false).unwrap();
        total.observe_integer(i128::from(i64::MIN), false).unwrap();
        let before = total;
        assert!(
            total
                .observe_integer(i128::from(i64::MIN) + 1, false)
                .is_err()
        );
        assert_eq!(total, before);
        total.observe_integer(i128::from(i64::MIN), false).unwrap();
        assert_eq!(total.finish(false).unwrap(), None);
    }

    #[test]
    fn native_float_total_extended_specials_are_reversible_and_mergeable() {
        let extended = FloatPolicy::Extended;
        let nan = f64::from_bits(0xfff0_0000_0000_0123);
        let mut total = Total::default();
        total.add(3.0, extended).unwrap();
        total.add(5.0, extended).unwrap();
        let finite = total;
        for special in [f64::INFINITY, f64::NEG_INFINITY, nan] {
            let mut partial = Total::default();
            partial.add(special, extended).unwrap();
            total.merge(&partial).unwrap();
            for average in [false, true] {
                let actual = total.finish(average).unwrap().unwrap();
                let expected = if special.is_nan() {
                    CANONICAL_F64_NAN_BITS
                } else {
                    special.to_bits()
                };
                assert_eq!(actual.to_bits(), expected);
            }
            total.remove(special).unwrap();
            assert_eq!(total, finite);
        }
        total.add(f64::INFINITY, extended).unwrap();
        total.add(f64::NEG_INFINITY, extended).unwrap();
        assert_eq!(
            total.finish(false).unwrap().unwrap().to_bits(),
            CANONICAL_F64_NAN_BITS
        );
        total.remove(f64::INFINITY).unwrap();
        assert_eq!(total.finish(true).unwrap(), Some(f64::NEG_INFINITY));
        total.remove(f64::NEG_INFINITY).unwrap();
        assert_eq!(total.finish(false).unwrap(), Some(8.0));
        assert_eq!(total.finish(true).unwrap(), Some(4.0));
        let before = total;
        assert!(total.remove(nan).is_err());
        assert_eq!(total, before);
        assert!(total.add(nan, FloatPolicy::Strict).is_err());
        assert_eq!(total, before);
        total.remove(3.0).unwrap();
        total.remove(5.0).unwrap();
        assert_eq!(total.finish(false).unwrap(), None);
    }

    #[test]
    fn native_float_total_matches_independent_exact_rational_bits() {
        let cases: serde_json::Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/native_window_float_reference.json"
        ))
        .unwrap();
        let cases = cases["cases"].as_array().unwrap();
        assert_eq!(cases.len(), 120);
        let bits =
            |value: &serde_json::Value| u64::from_str_radix(value.as_str().unwrap(), 16).unwrap();
        for (index, case) in cases.iter().enumerate() {
            let input = case["inputs"]
                .as_array()
                .unwrap()
                .iter()
                .map(|value| f64::from_bits(bits(value)))
                .collect::<Vec<_>>();
            let mut total = Total::default();
            for &value in &input {
                total.add(value, FloatPolicy::Strict).unwrap();
            }
            if case["sum_bits"].is_null() {
                assert!(
                    total
                        .finish(false)
                        .unwrap_err()
                        .to_string()
                        .contains("final result is not finite"),
                    "case {index}"
                );
            } else {
                assert_eq!(
                    total.finish(false).unwrap().unwrap().to_bits(),
                    bits(&case["sum_bits"]),
                    "sum case {index}"
                );
            }
            assert_eq!(
                total.finish(true).unwrap().unwrap().to_bits(),
                bits(&case["avg_bits"]),
                "mean case {index}"
            );
            let mut reverse = Total::default();
            for &value in input.iter().rev() {
                reverse.add(value, FloatPolicy::Strict).unwrap();
            }
            assert_eq!(total, reverse, "order case {index}");
            let mut halves = [Total::default(); 2];
            for (position, &value) in input.iter().enumerate() {
                halves[usize::from(position >= input.len() / 2)]
                    .add(value, FloatPolicy::Strict)
                    .unwrap();
            }
            let second = halves[1];
            halves[0].merge(&second).unwrap();
            assert_eq!(total, halves[0], "merge case {index}");
            for (position, &value) in input.iter().enumerate() {
                total.remove(value).unwrap();
                let mut retained = Total::default();
                for &value in &input[position + 1..] {
                    retained.add(value, FloatPolicy::Strict).unwrap();
                }
                assert_eq!(total, retained, "removal case {index}, position {position}");
            }
            assert_eq!(total, Total::default());
        }
    }

    #[test]
    fn native_float_total_reversible_cancellation_and_mean() {
        let mut total = Total::default();
        for value in [1e300, 1.0, -1e300] {
            total.add(value, FloatPolicy::Strict).unwrap();
        }
        assert_eq!(total.finish(false).unwrap(), Some(1.0));
        total.remove(1e300).unwrap();
        total.remove(-1e300).unwrap();
        assert_eq!(total.finish(false).unwrap(), Some(1.0));
        total.remove(1.0).unwrap();
        assert_eq!(total.finish(false).unwrap(), None);
        for _ in 0..2 {
            total.add(f64::MAX, FloatPolicy::Strict).unwrap();
        }
        assert!(total.finish(false).is_err());
        assert_eq!(total.finish(true).unwrap(), Some(f64::MAX));
        total.remove(f64::MAX).unwrap();
        assert_eq!(total.finish(false).unwrap(), Some(f64::MAX));
    }

    #[test]
    fn native_float_total_rounds_ties_subnormal_and_signed_underflow() {
        for (first, second, expected, average) in [
            (1.0, 2f64.powi(-53), 1.0, false),
            (
                f64::from_bits(1.0f64.to_bits() + 1),
                2f64.powi(-53),
                f64::from_bits(1.0f64.to_bits() + 2),
                false,
            ),
            (f64::from_bits(1), 0.0, 0.0, true),
            (f64::from_bits(3), 0.0, f64::from_bits(2), true),
            (-f64::from_bits(1), 0.0, -0.0, true),
        ] {
            let mut total = Total::default();
            total.add(first, FloatPolicy::Strict).unwrap();
            total.add(second, FloatPolicy::Strict).unwrap();
            assert_eq!(
                total.finish(average).unwrap().unwrap().to_bits(),
                expected.to_bits()
            );
        }
    }

    #[test]
    fn native_float_total_mixed_scale_cancellation_preserves_every_exposed_low_word() {
        let tiny = f64::from_bits(1);
        let mut value = Total::default();
        for n in [0_i128, 1, -1, i128::from(i64::MIN), i128::from(u64::MAX)] {
            value.observe_integer(n, true).unwrap();
            value.add(-tiny, FloatPolicy::Strict).unwrap();
            value.add(f64::MAX, FloatPolicy::Strict).unwrap();
            value.observe_integer(n, false).unwrap();
            value.remove(f64::MAX).unwrap();
            assert_eq!(value.finish(false).unwrap(), Some(-tiny));
            value.add(0.0, FloatPolicy::Strict).unwrap();
            assert_eq!(
                value.finish(true).unwrap().unwrap().to_bits(),
                (-0.0_f64).to_bits()
            );
            value.remove(-tiny).unwrap();
            assert_eq!(value.finish(false).unwrap().unwrap().to_bits(), 0);
            value.remove(-0.0).unwrap();
            assert_eq!(value, Total::default());
        }
    }

    #[test]
    fn native_float_total_retains_atomic_removal_and_top_limb_carry() {
        let mut value = Total::default();
        value.observe_integer(-7, true).unwrap();
        let before = value;
        assert!(value.observe_integer(-8, false).is_err());
        assert_eq!(value, before);
        value.observe_integer(-7, false).unwrap();
        assert_eq!(value, Total::default());

        value.add(f64::MAX, FloatPolicy::Strict).unwrap();
        for _ in 0..63 {
            let other = value;
            value.merge(&other).unwrap();
        }
        assert_eq!(value.finish(true).unwrap(), Some(f64::MAX));
        let before = value;
        value.add(f64::MAX, FloatPolicy::Strict).unwrap();
        value.remove(f64::MAX).unwrap();
        assert_eq!(value, before);
        assert!(value.merge(&before).is_err());
        assert_eq!(value, before);

        // Even an invalid subtraction from synthetic saturated storage
        // cannot expose a partly propagated carry on error.
        let mut full = Total {
            count: 2,
            ..Total::default()
        };
        for limb in 0..LIMBS {
            full.coefficient
                .add_term(u64::MAX, 64 * limb, false)
                .unwrap();
        }
        let before = full;
        assert!(full.remove(-f64::from_bits(1)).is_err());
        assert_eq!(full, before);
        assert!(full.add(f64::from_bits(1), FloatPolicy::Strict).is_err());
        assert_eq!(full, before);
    }

    #[test]
    fn native_float_total_denials_are_atomic_and_merges_are_weighted() {
        let mut total = Total::default();
        assert!(total.remove(1.0).is_err());
        total.add(1.0, FloatPolicy::Strict).unwrap();
        for invalid in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let before = total;
            assert!(total.add(invalid, FloatPolicy::Strict).is_err());
            assert!(total.remove(invalid).is_err());
            assert_eq!(before, total);
        }
        let before = total;
        assert!(total.remove(2.0).is_err());
        assert_eq!(before, total);
        let mut other = Total::default();
        for value in [2.0, 3.0, 4.0] {
            other.add(value, FloatPolicy::Strict).unwrap();
        }
        total.merge(&other).unwrap();
        assert_eq!(total.count(), 4);
        assert_eq!(total.finish(true).unwrap(), Some(2.5));
    }
}
