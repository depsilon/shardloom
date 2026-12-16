//! Round one exact nonnegative coefficient in units of the least subnormal.
//! SUM has divisor one. AVG has the full, nonzero observation count.

use super::{FRACTION_MASK, LIMBS, Result, failed};

/// Return the 64 bits beginning at `start`, zero-extended at the high end.
fn word(value: &[u64; LIMBS], start: usize) -> u64 {
    let index = start / 64;
    let offset = start % 64;
    let low = value.get(index).copied().unwrap_or(0) >> offset;
    if offset == 0 {
        return low;
    }
    low | (value.get(index + 1).copied().unwrap_or(0) << (64 - offset))
}

/// The first occupied limb is enough to decide whether the guard
/// discarded a nonzero suffix. Inspect its bits only at the boundary.
fn any_below(value: &[u64; LIMBS], first: usize, end: usize) -> bool {
    first < end / 64 || (first == end / 64 && value[first] & ((1u64 << (end % 64)) - 1) != 0)
}

/// The result needs 53 significant bits and one guard bit. Bits below
/// the guard still distinguish an exact tie from a rounded-up result.
pub(super) fn rounded_bits(
    value: &[u64; LIMBS],
    active: std::ops::Range<usize>,
    divisor: u64,
) -> Result<u64> {
    debug_assert_ne!(divisor, 0);
    if active.is_empty() {
        return Ok(0);
    }
    let last = active.end - 1;
    debug_assert_ne!(value[active.start], 0);
    debug_assert_ne!(value[last], 0);
    let top = last * 64 + value[last].ilog2() as usize;
    // The quotient's leading bit can be one place lower than the
    // difference of the leading bit positions. At this proposed shift
    // the high prefix fits in exactly the divisor's bit width.
    let mut shift = top.saturating_sub(52 + divisor.ilog2() as usize);
    if shift != 0 && !divisor.is_power_of_two() && word(value, shift + 52) < divisor {
        shift -= 1;
    }

    // Fold factors of two into the binary shift. For an odd divisor d,
    // the numerator ending at the guard bit is less than d * 2^54.
    // This fits in u128 even for a 64-bit observation count. Truncating
    // lower bits before integer division cannot change the quotient.
    let powers = divisor.trailing_zeros();
    let odd = divisor >> powers;
    let drop_bits = shift + powers as usize;
    let start = drop_bits.saturating_sub(1);
    let extra = u32::from(drop_bits == 0);
    let low = word(value, start);
    let (guarded, remainder) = if odd == 1 {
        (low << extra, false)
    } else {
        let prefix = (u128::from(word(value, start + 64)) << 64) | u128::from(low);
        let numerator = prefix << extra;
        let denominator = u128::from(odd);
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.window_wide_divisions += 1;
        });
        let quotient = numerator / denominator;
        let remainder = numerator != quotient * denominator;
        let guarded = u64::try_from(quotient).map_err(|_| failed("wide division overflow"))?;
        (guarded, remainder)
    };

    let mut mantissa = guarded >> 1;
    if guarded & 1 != 0 && (mantissa & 1 != 0 || remainder || any_below(value, active.start, start))
    {
        mantissa += 1;
        if mantissa == 1 << 53 {
            mantissa >>= 1;
            shift += 1;
        }
    }
    if shift == 0 && mantissa < 1 << 52 {
        return Ok(mantissa);
    }
    let exponent = u64::try_from(shift + 1).map_err(|_| failed("result exponent overflow"))?;
    if exponent >= 0x7ff {
        return Err(failed("final result is not finite"));
    }
    Ok((exponent << 52) | (mantissa & FRACTION_MASK))
}

#[cfg(test)]
#[path = "native_float_rounding_tests.rs"]
mod tests;
