use super::*;
use crate::encoded::{ColumnRef, SelectionVector, encoded_value_selection_vector};

fn signed(start: i64, step: i64, rows: u64) -> EncodedValueBatch {
    EncodedValueBatch::ArithmeticSequence {
        base: StatValue::Int64(start),
        multiplier: StatValue::Int64(step),
        row_count: rows,
    }
}

fn compare(op: ComparisonOp, value: StatValue) -> PredicateExpr {
    PredicateExpr::Compare {
        column: ColumnRef::new("n").unwrap(),
        op,
        value,
    }
}

#[test]
fn sequence_intervals_and_vectors_agree_with_decoded_positions() {
    use ComparisonOp::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    let column = ColumnRef::new("n").unwrap();
    for (start, step, count) in [
        (0, 1, 0),
        (7, -3, 1),
        (-8, 3, 8),
        (10, -3, 7),
        (0, -1, 18),
        (i64::MIN, i64::MAX, 3),
        (i64::MAX, i64::MIN, 2),
        (i64::MAX, -i64::MAX, 3),
    ] {
        let values = signed(start, step, count);
        for bound in (-18..=18).chain([i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX]) {
            for op in [Eq, NotEq, Lt, LtEq, Gt, GtEq] {
                let predicate = compare(op, StatValue::Int64(bound));
                let expected: Vec<_> = (0..count)
                    .filter(|index| {
                        let x = i128::from(start) + i128::from(step) * i128::from(*index);
                        let y = i128::from(bound);
                        match op {
                            Eq => x == y,
                            NotEq => x != y,
                            Lt => x < y,
                            LtEq => x <= y,
                            Gt => x > y,
                            GtEq => x >= y,
                        }
                    })
                    .collect();
                match values.sequence_match_range("n", &predicate) {
                    Some(range) => assert_eq!(range.collect::<Vec<_>>(), expected),
                    None => assert!(op == NotEq && expected.windows(2).any(|p| p[1] != p[0] + 1)),
                }
                let got =
                    encoded_value_selection_vector(&column, &predicate, &values, count).unwrap();
                let rows = match got {
                    SelectionVector::All { row_count } => (0..row_count).collect(),
                    SelectionVector::None => Vec::new(),
                    SelectionVector::Indices(rows) => rows,
                };
                assert_eq!(rows, expected);
            }
        }
    }
}

#[test]
fn exact_intersection_requires_every_child_and_the_declared_field() {
    let batch = signed(20, -2, 16);
    let less = compare(ComparisonOp::Lt, StatValue::Int64(16));
    let more = compare(ComparisonOp::GtEq, StatValue::Int64(5));
    let both = PredicateExpr::And(vec![less, more]);
    assert_eq!(batch.sequence_match_range("n", &both), Some(3..8));
    assert_eq!(batch.sequence_match_range("other", &both), None);
    let empty = PredicateExpr::And(vec![both, compare(ComparisonOp::Eq, StatValue::Int64(18))]);
    assert_eq!(batch.sequence_match_range("n", &empty), Some(0..0));
    let invalid = compare(ComparisonOp::Gt, StatValue::UInt64(8));
    assert_eq!(
        batch.sequence_match_range("n", &PredicateExpr::And(vec![empty, invalid])),
        None
    );
    let integer = compare(ComparisonOp::Lt, StatValue::Int64(0));
    for bad in [
        signed(i64::MAX, 1, 2),
        signed(i64::MIN, -1, 2),
        signed(0, 0, 12),
    ] {
        assert_eq!(bad.sequence_match_range("n", &integer), None);
    }
    let column = ColumnRef::new("n").unwrap();
    assert!(encoded_value_selection_vector(&column, &integer, &signed(i64::MAX, 1, 2), 2).is_err());
}

#[test]
fn unsigned_sequence_extremes_and_large_selections_do_not_expand_the_source() {
    let sequence = |base, step, count| EncodedValueBatch::ArithmeticSequence {
        base: StatValue::UInt64(base),
        multiplier: StatValue::UInt64(step),
        row_count: count,
    };
    let batch = sequence(1, 1, u64::MAX);
    let eq = compare(ComparisonOp::Eq, StatValue::UInt64(u64::MAX));
    assert_eq!(
        batch.sequence_match_range("n", &eq),
        Some(u64::MAX - 1..u64::MAX)
    );
    let column = ColumnRef::new("n").unwrap();
    assert_eq!(
        encoded_value_selection_vector(&column, &eq, &batch, u64::MAX).unwrap(),
        SelectionVector::from_indices(vec![u64::MAX - 1])
    );
    let all = compare(ComparisonOp::Gt, StatValue::UInt64(0));
    assert_eq!(
        encoded_value_selection_vector(&column, &all, &batch, u64::MAX).unwrap(),
        SelectionVector::all(u64::MAX)
    );
    // The last value overflows only after trillions of legal predecessors.
    // Reject it before attempting to construct any selection.
    let invalid = sequence(3, 1, u64::MAX);
    assert!(encoded_value_selection_vector(&column, &all, &invalid, u64::MAX).is_err());
    let partial = compare(ComparisonOp::Gt, StatValue::UInt64(1));
    assert!(encoded_value_selection_vector(&column, &partial, &batch, u64::MAX).is_err());
    assert_eq!(
        sequence(0, u64::MAX, u64::MAX).sequence_match_range("n", &eq),
        None
    );
    assert_eq!(
        sequence(u64::MAX, 2, 2).sequence_match_range("n", &eq),
        None
    );
}
