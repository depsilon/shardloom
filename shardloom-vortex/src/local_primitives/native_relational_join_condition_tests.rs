//! Native ON batches keep their original candidate order through sparse guards.

use super::*;
use crate::local_primitives::native_relational_expression::Kind as Expr;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session as Observation;
use shardloom_core::{ComparisonOp, UnaryOp};
use vortex::array::arrays::{BoolArray, VarBinViewArray};

fn guarded(kind: Kind, side: Side) -> Spec {
    let dtype = DType::Bool(Nullability::Nullable);
    let value = Expression::new(dtype.clone(), Expr::Column("skip".into()));
    let mut spec = spec(kind);
    spec.condition = Some(std::sync::Arc::new(Condition {
        fields: vec![("skip".into(), dtype.clone())],
        columns: vec![(side, "skip".into())],
        expression: Expression::new(dtype, Expr::Unary(UnaryOp::Not, Box::new(value))),
    }));
    spec
}

fn flagged(rows: &[(Option<u64>, u32, Option<bool>)]) -> ArrayRef {
    StructArray::new(
        FieldNames::from(["key", "id", "skip"]),
        vec![
            PrimitiveArray::from_option_iter(rows.iter().map(|r| r.0)).into_array(),
            PrimitiveArray::from_iter(rows.iter().map(|r| r.1)).into_array(),
            BoolArray::from_iter(rows.iter().map(|r| r.2)).into_array(),
        ],
        rows.len(),
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn build_guard_batches_only_matches_and_extends_once_across_batch_boundaries() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = guarded(Kind::Left, Side::Right);
    let right = [
        (Some(3), 1, Some(true)),
        (Some(1), 2, Some(false)),
        (Some(2), 3, None),
        (Some(3), 4, None),
        (Some(4), 5, Some(false)), // Never reached.
        (Some(3), 6, Some(false)),
        (Some(3), 7, Some(false)),
    ];
    for limit in [2, 3, 7, 16] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&spec, context.memory())?;
                for rows in right.chunks(2) {
                    join.build(flagged(rows), context, limit)?;
                }
                join.finish_build(None, context)?;
                let keys = [None, Some(3), Some(2), Some(1), Some(3), Some(2), None];
                let left = Batch::new(
                    input(&keys, &[1, 2, 3, 4, 5, 6, 7]),
                    &spec.left_keys,
                    context,
                )?;
                let mut output = vec![];
                #[cfg(debug_assertions)]
                let work = Observation::start();
                join.consume_condition(&left, context, limit, &mut |row, build| {
                    output.push((row, build));
                    Ok(())
                })?;
                assert_eq!(
                    output,
                    [
                        (0, None),
                        (1, Some(5)),
                        (1, Some(6)),
                        (2, None),
                        (3, Some(1)),
                        (4, Some(5)),
                        (4, Some(6)),
                        (5, None),
                        (6, None)
                    ]
                );
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    assert_eq!(work.join_condition_rows, 11);
                    assert_eq!(
                        work.join_condition_batches,
                        11_u64.div_ceil(limit.min(7) as u64)
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn on_selection_uses_contiguous_right_fields_without_building_either_index() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for kind in [Kind::Cross, Kind::Inner, Kind::LeftSemi, Kind::LeftAnti] {
        let spec = guarded(kind, Side::Right);
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&spec, context.memory())?;
                let right = [
                    (Some(9), 11, None),
                    (Some(9), 12, Some(true)),
                    (Some(9), 13, Some(false)),
                    (Some(9), 14, Some(false)),
                    (Some(9), 15, Some(true)),
                    (Some(9), 16, None),
                ];
                for rows in right.chunks(2) {
                    join.build(flagged(rows), context, 4)?;
                }
                join.finish_build(None, context)?;
                let left = Batch::new(input(&[Some(9)], &[1]), &spec.left_keys, context)?;
                let mut output = vec![];
                #[cfg(debug_assertions)]
                let work = Observation::start();
                join.consume_condition(&left, context, 4, &mut |row, right| {
                    output.push((row, right));
                    Ok(())
                })?;
                let expected = match kind {
                    Kind::LeftSemi => vec![(0, None)],
                    Kind::LeftAnti => vec![],
                    _ => vec![(0, Some(2)), (0, Some(3))],
                };
                assert_eq!(output, expected);
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    assert_eq!(work.take_index_bytes, 0, "{kind:?}");
                    assert_eq!(work.local_selection_capacity_bytes, 0);
                    assert_eq!(work.predicate_boolean_rows, 0);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn on_selection_does_not_expand_a_short_circuit_result_with_gaps() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = guarded(Kind::LeftSemi, Side::Right);
    let count = 8192_u32;
    let right = flagged(
        &(0..count)
            .map(|row| (Some(5), row, Some(row.is_multiple_of(2))))
            .collect::<Vec<_>>(),
    );
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut join = Join::new(&spec, context.memory())?;
            join.build(right, context, count as usize)?;
            join.finish_build(None, context)?;
            let left = Batch::new(input(&[Some(5)], &[1]), &spec.left_keys, context)?;
            let baseline = memory.snapshot();
            let _pressure =
                memory.reserve(baseline.limit_bytes - baseline.reserved_bytes - (48 << 10))?;
            #[cfg(debug_assertions)]
            let work = Observation::start();
            let mut emitted = vec![];
            join.consume_condition(&left, context, count as usize, &mut |row, right| {
                emitted.push((row, right));
                Ok(())
            })?;
            assert_eq!(emitted, [(0, None)]);
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().local_selection_capacity_bytes, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn on_selection_keeps_gapped_key_coordinates_and_unmatched_rows_after_a_nullable_guard() {
    let right = [
        (Some(3), 21, Some(false)),
        (Some(2), 22, None),
        (Some(3), 23, None),
        (Some(2), 24, Some(false)),
        (Some(3), 25, Some(false)),
        (Some(3), 26, Some(true)),
        (None, 27, Some(false)),
    ];
    let spec = guarded(Kind::Full, Side::Right);
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for limit in [1, 2, 5, 16] {
        let mut matched = vec![];
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&spec, context.memory())?;
                for rows in right.chunks(3) {
                    join.build(flagged(rows), context, limit)?;
                }
                let mut consume = |array: ArrayRef| {
                    matched.extend(pairs(&array));
                    Ok(())
                };
                let left = input(
                    &[Some(3), Some(2), Some(1), None, Some(3)],
                    &[10, 11, 12, 13, 14],
                );
                join.consume(left, context, limit, &mut consume)?;
                join.finish(context, limit, &mut consume)?;
                Ok(())
            })
            .unwrap();
        assert_eq!(
            matched,
            [
                (Some(10), Some(21)),
                (Some(10), Some(25)),
                (Some(11), Some(24)),
                (Some(12), None),
                (Some(13), None),
                (Some(14), Some(21)),
                (Some(14), Some(25)),
                (None, Some(22)),
                (None, Some(23)),
                (None, Some(26)),
                (None, Some(27)),
            ]
        );
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn on_selection_evaluates_each_reached_batch_in_full_before_a_semi_or_anti_decision() {
    use vortex::array::scalar::Scalar;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for kind in [Kind::LeftSemi, Kind::LeftAnti] {
        let mut spec = spec(kind);
        let text = DType::Utf8(Nullability::NonNullable);
        let int = DType::Primitive(PType::I64, Nullability::NonNullable);
        let strict = Expression::new(
            int.clone(),
            Expr::Cast {
                input: Box::new(Expression::new(text.clone(), Expr::Column("code".into()))),
                tolerant: false,
                temporal: None,
            },
        );
        let literal = Expression::new(
            int,
            Expr::Literal(Scalar::primitive(1_i64, Nullability::NonNullable)),
        );
        spec.condition = Some(std::sync::Arc::new(Condition {
            fields: vec![("code".into(), text)],
            columns: vec![(Side::Right, "code".into())],
            expression: Expression::new(
                DType::Bool(Nullability::NonNullable),
                Expr::Compare(Box::new(strict), ComparisonOp::Eq, Box::new(literal)),
            ),
        }));
        let right = StructArray::new(
            FieldNames::from(["key", "code"]),
            vec![
                PrimitiveArray::from_option_iter([Some(5_u64); 2]).into_array(),
                VarBinViewArray::from_iter_str(["1", "bad"]).into_array(),
            ],
            2,
            Validity::NonNullable,
        )
        .into_array();
        for limit in [1, 2] {
            let mut output = vec![];
            let result =
                session.with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut join = Join::new(&spec, context.memory())?;
                    join.build(right.clone(), context, limit)?;
                    join.consume(input(&[Some(5)], &[1]), context, limit, &mut |array| {
                        output.extend(pairs(&array));
                        Ok(())
                    })?;
                    Ok(())
                });
            if limit == 1 {
                result.unwrap();
                assert_eq!(output.len(), usize::from(kind == Kind::LeftSemi));
            } else {
                let error = result.unwrap_err().to_string();
                assert!(
                    error.contains("value cannot be converted to the bound scalar dtype"),
                    "{error}"
                );
                assert_eq!(output, [] as [Pair; 0]);
            }
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}
