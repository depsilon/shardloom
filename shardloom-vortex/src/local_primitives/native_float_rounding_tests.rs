//! Integer midpoints provide an oracle independent of the division algorithm.
//! Work in units of the smallest positive binary64 subnormal throughout.

use super::{LIMBS, rounded_bits};

fn midpoint(mantissa: u64, shift: usize, count: u64) -> [u64; LIMBS] {
    let mut bits = (2 * u128::from(mantissa) + 1) * u128::from(count);
    if shift == 0 {
        assert_eq!(bits & 1, 0);
        bits >>= 1;
    }
    let mut words = [0; LIMBS];
    while bits != 0 {
        let bit = shift.saturating_sub(1) + bits.trailing_zeros() as usize;
        words[bit / 64] |= 1 << (bit % 64);
        bits &= bits - 1;
    }
    words
}

fn neighbour(mut value: [u64; LIMBS], above: bool) -> [u64; LIMBS] {
    for limb in &mut value {
        let (next, carry) = if above {
            limb.overflowing_add(1)
        } else {
            limb.overflowing_sub(1)
        };
        *limb = next;
        if !carry {
            return value;
        }
    }
    panic!("midpoint outside the exact coefficient domain")
}

fn check(mantissa: u64, shift: usize, count: u64) {
    let tie = midpoint(mantissa, shift, count);
    // Positive binary64 encodings are consecutive across exponent
    // transitions, including the least normal and the edge of overflow.
    let lower = ((shift as u64) << 52) + mantissa;
    for (value, expected) in [
        (neighbour(tie, false), lower),
        (tie, lower + (lower & 1)),
        (neighbour(tie, true), lower + 1),
    ] {
        let first = value.iter().position(|&v| v != 0).unwrap_or(0);
        let end = value.iter().rposition(|&v| v != 0).map_or(0, |i| i + 1);
        let result = rounded_bits(&value, first..end, count);
        if expected == f64::INFINITY.to_bits() {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("final result is not finite")
            );
        } else {
            assert_eq!(
                result.unwrap(),
                expected,
                "mantissa {mantissa}, shift {shift}, count {count}"
            );
        }
    }
}

#[test]
fn native_float_total_midpoints_span_every_exponent_and_full_width_counts() {
    let unit = 1_u64 << 52;
    for count in [2, 6, 1 << 63, u64::MAX - 1] {
        for mantissa in [0, 1, unit - 1, unit, unit + 1, 2 * unit - 1] {
            check(mantissa, 0, count);
        }
    }
    for shift in 1..=2045 {
        for count in [1, 2, 3, 6, 257, (1 << 63) - 1, 1 << 63, u64::MAX] {
            for mantissa in [unit, unit + 1, 2 * unit - 1] {
                check(mantissa, shift, count);
            }
        }
    }
}
