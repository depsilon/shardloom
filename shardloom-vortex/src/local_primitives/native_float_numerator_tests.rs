use super::super::{FloatPolicy, Total};
use super::{Coefficient, EXACT, Numerator};

fn binary() -> Total {
    Total {
        coefficient: Numerator::Binary(Coefficient::default()),
        ..Total::default()
    }
}

fn assert_bits(left: &Total, right: &Total) {
    assert_eq!(left.count(), right.count());
    for average in [false, true] {
        assert_eq!(
            left.finish(average).unwrap().map(f64::to_bits),
            right.finish(average).unwrap().map(f64::to_bits),
            "average = {average}",
        );
    }
}

#[test]
fn integer_frame_total_matches_full_coefficient_through_signed_edges_and_every_departure() {
    let boundary = i128::from(EXACT);
    for sign in [1_i128, -1] {
        let mut small = Total::default();
        let mut wide = binary();
        let values = [
            0,
            1,
            -2,
            boundary,
            1,
            1,
            -1,
            i128::from(i64::MIN),
            i128::from(u64::MAX),
        ];
        for (i, value) in values.into_iter().enumerate() {
            small.observe_integer(value * sign, true).unwrap();
            wide.observe_integer(value * sign, true).unwrap();
            assert_eq!(matches!(small.coefficient, Numerator::Integer(_)), i < 5);
            assert_bits(&small, &wide);
        }
        for value in values {
            small.observe_integer(value * sign, false).unwrap();
            wide.observe_integer(value * sign, false).unwrap();
            assert_bits(&small, &wide);
        }
        assert_eq!(small, Total::default());
    }
}

#[test]
fn integer_frame_total_rounds_means_once_even_for_inexact_observation_counts() {
    for magnitude in [0_i64, 1, -7, (1_i64 << 52) - 1, -(1_i64 << 53)] {
        let mut small = Total::default();
        let mut wide = binary();
        for total in [&mut small, &mut wide] {
            total.observe_integer(i128::from(magnitude), true).unwrap();
        }
        // Additional zero observations make each denominator legal.
        for count in (1..=1025).chain([EXACT - 1, EXACT, EXACT + 1, EXACT + 3, u64::MAX]) {
            small.count = count;
            wide.count = count;
            assert_bits(&small, &wide);
        }
        let before = small;
        assert!(small.observe_integer(0, true).is_err());
        assert_eq!(small, before);
    }
}

#[test]
fn integer_frame_total_promotes_before_a_mixed_update_or_merge_without_rounding() {
    let limit = i128::from(EXACT);
    for left in [-limit, -1, 0, 1, limit] {
        let mut first = Total::default();
        first.observe_integer(left, true).unwrap();
        for right in [-limit, -1, 0, 1, limit] {
            let mut other = Total::default();
            other.observe_integer(right, true).unwrap();
            let mut wide = binary();
            wide.observe_integer(left, true).unwrap();
            wide.observe_integer(right, true).unwrap();
            let mut merged = first;
            merged.merge(&other).unwrap();
            assert_bits(&merged, &wide);
        }
        for value in [f64::from_bits(1), -0.5, 1.5, f64::MAX, -f64::MAX] {
            let mut expected = binary();
            expected.observe_integer(left, true).unwrap();
            expected.add(value, FloatPolicy::Strict).unwrap();
            let mut direct = first;
            direct.add(value, FloatPolicy::Strict).unwrap();
            assert_bits(&direct, &expected);
            let mut second = Total::default();
            second.add(value, FloatPolicy::Strict).unwrap();
            let mut merged = first;
            merged.merge(&second).unwrap();
            second.merge(&first).unwrap();
            assert_bits(&merged, &expected);
            assert_bits(&second, &expected);
            direct.remove(value).unwrap();
            assert_bits(&direct, &first);
        }
    }
}

#[test]
fn integer_frame_total_rejects_invalid_updates_atomically_and_keeps_special_counts() {
    let mut n = Total::default();
    assert!(n.observe_integer(0, false).is_err());
    n.observe_integer(57, true).unwrap();
    let before = n;
    assert!(n.observe_integer(i128::MIN, true).is_err());
    assert!(n.observe_integer(i128::MAX, false).is_err());
    assert!(n.observe_integer(56, false).is_err());
    assert!(n.add(f64::INFINITY, FloatPolicy::Strict).is_err());
    assert!(n.remove(f64::NEG_INFINITY).is_err());
    assert_eq!(n, before);
    n.add(f64::INFINITY, FloatPolicy::Extended).unwrap();
    n.observe_integer(20, true).unwrap();
    assert_eq!(n.finish(false).unwrap(), Some(f64::INFINITY));
    n.remove(f64::INFINITY).unwrap();
    assert_eq!(n.finish(false).unwrap(), Some(77.0));
    assert_eq!(n.finish(true).unwrap(), Some(38.5));
}
