//! Exact integer observations can stay in units of one until a mixed
//! term or a large total requires the full binary coefficient.

use super::{Coefficient, Result, rounding};

#[cfg(test)]
#[path = "native_float_numerator_tests.rs"]
mod tests;

const INTEGER_SHIFT: usize = 1074;
const EXACT: u64 = 1 << f64::MANTISSA_DIGITS;

// Frames already reserve the entire exact coefficient. A promotion must
// never require an extra allocation or depend on available headroom.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Numerator {
    Integer(i64),
    Binary(Coefficient),
}

impl Default for Numerator {
    fn default() -> Self {
        Self::Integer(0)
    }
}

impl Numerator {
    pub(super) fn is_zero(&self) -> bool {
        match self {
            Self::Integer(value) => *value == 0,
            Self::Binary(value) => value.is_zero(),
        }
    }

    pub(super) fn has_carry_room(&self) -> bool {
        match self {
            Self::Integer(_) => true,
            Self::Binary(value) => value.has_carry_room(),
        }
    }

    pub(super) fn observe_integer(&mut self, magnitude: u64, negative: bool) -> Result<()> {
        if let Self::Integer(prior) = self {
            // The caller checked the incoming magnitude against u64. Even
            // opposite extrema and removal of i64::MIN fit this temporary.
            let term = i128::from(magnitude);
            let sum = i128::from(*prior) + if negative { -term } else { term };
            if sum.unsigned_abs() <= u128::from(EXACT) {
                *prior = i64::try_from(sum).expect("an exact signed 53-bit integer fits i64");
                return Ok(());
            }
        }
        self.add_term(magnitude, INTEGER_SHIFT, negative)
    }

    fn scaled(integer: i64) -> Result<Coefficient> {
        let mut value = Coefficient::default();
        value.add_term(integer.unsigned_abs(), INTEGER_SHIFT, integer.is_negative())?;
        Ok(value)
    }

    pub(super) fn add_term(&mut self, value: u64, shift: usize, negative: bool) -> Result<()> {
        match self {
            Self::Integer(current) => {
                let mut next = Self::scaled(*current)?;
                next.add_term(value, shift, negative)?;
                *self = Self::Binary(next);
                Ok(())
            }
            Self::Binary(total) => total.add_term(value, shift, negative),
        }
    }

    pub(super) fn merge(&mut self, other: &Self) -> Result<()> {
        match other {
            Self::Integer(n) => self.observe_integer(n.unsigned_abs(), n.is_negative()),
            Self::Binary(rhs) => match self {
                Self::Integer(n) => {
                    let mut next = Self::scaled(*n)?;
                    next.merge(rhs)?;
                    *self = Self::Binary(next);
                    Ok(())
                }
                Self::Binary(lhs) => lhs.merge(rhs),
            },
        }
    }

    pub(super) fn finish(&self, divisor: u64) -> Result<f64> {
        let scaled;
        let value = match self {
            Self::Integer(n) if divisor <= EXACT => {
                // Both conversions are exact. Only the final division can
                // round, and a whole sum needs no division at all.
                #[allow(clippy::cast_precision_loss)]
                let value = *n as f64;
                #[allow(clippy::cast_precision_loss)]
                return Ok(if divisor == 1 {
                    value
                } else {
                    value / divisor as f64
                });
            }
            Self::Integer(n) => {
                scaled = Self::scaled(*n)?;
                &scaled
            }
            Self::Binary(value) => value,
        };
        let (value, active, negative) = value.parts();
        let magnitude = rounding::rounded_bits(value, active, divisor)?;
        // Exact cancellation is +0. Tiny negative means may round to -0.
        Ok(f64::from_bits(magnitude | (u64::from(negative) << 63)))
    }
}
