//! Compare compact keyed witnesses with the ordinary residual evaluator.
use super::*;
use crate::local_primitives::native_relational_expression::Kind as Expr;
use shardloom_core::ComparisonOp;
use vortex::array::arrays::DictArray;

type Row = (Option<i64>, Option<i64>);
fn dtype() -> DType {
    DType::Primitive(PType::I64, Nullability::Nullable)
}

fn columns() -> [(String, DType); 3] {
    [
        ("key".into(), dtype()),
        ("value".into(), dtype()),
        (
            "id".into(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ]
}

fn binding(kind: Kind, op: ComparisonOp, reverse: bool) -> Spec {
    let mut spec = spec(kind);
    spec.right_key_fields[0].1 = dtype();
    let value = |name: &str| Box::new(Expression::new(dtype(), Expr::Column(name.to_owned())));
    let (a, b) = if reverse { ("b", "a") } else { ("a", "b") };
    spec.condition = Some(std::sync::Arc::new(Condition {
        fields: vec![("a".into(), dtype()), ("b".into(), dtype())],
        columns: vec![(Side::Left, "value".into()), (Side::Right, "value".into())],
        expression: Expression::new(
            DType::Bool(Nullability::Nullable),
            Expr::Compare(value(a), op, value(b)),
        ),
    }));
    spec
}

fn records(rows: &[Row], dictionary: bool) -> ArrayRef {
    let column = |i: usize| {
        let values = rows.iter().map(|r| if i == 0 { r.0 } else { r.1 });
        if dictionary {
            DictArray::try_new(
                PrimitiveArray::from_iter((0..u32::try_from(rows.len()).unwrap()).rev())
                    .into_array(),
                PrimitiveArray::from_option_iter(values.rev()).into_array(),
            )
            .unwrap()
            .into_array()
        } else {
            PrimitiveArray::from_option_iter(values).into_array()
        }
    };
    StructArray::new(
        FieldNames::from(["key", "value", "id"]),
        vec![
            column(0),
            column(1),
            PrimitiveArray::from_iter(0..u32::try_from(rows.len()).unwrap()).into_array(),
        ],
        rows.len(),
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn extrema_signed_hash_matches_key_batch_for_nullable_and_dictionary_values() {
    let rows = [
        Some(i64::MIN),
        Some(-1),
        Some(0),
        Some(1),
        Some(i64::MAX),
        None,
    ]
    .map(|k| (k, None));
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for dictionary in [true, false] {
                let batch = Batch::with_names(records(&rows, dictionary), ["key"], context)?;
                for (row, (key, _)) in rows.iter().enumerate() {
                    assert_eq!(
                        batch.hash(row, false)?,
                        key.map(crate::local_primitives::native_relational_keys::signed_key_hash)
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn extrema_preserve_exact_candidate_semantics_for_both_operand_orders_and_owners() {
    use ComparisonOp::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let left = [
        (Some(-4), Some(9)),
        (Some(-4), Some(i64::MAX)),
        (Some(5), None),
        (None, Some(8)),
        (Some(2), Some(9)),
        (Some(2), Some(8)),
        (Some(7), Some(1)),
        (Some(-4), Some(9)),
        (Some(i64::MAX), Some(0)),
        (Some(42), Some(6)),
        (Some(5), Some(i64::MIN)),
    ];
    let right = [
        (Some(-4), Some(i64::MIN)),
        (Some(-4), Some(9)),
        (Some(2), Some(8)),
        (None, Some(7)),
        (Some(7), None),
        (Some(-4), Some(i64::MAX)),
        (Some(2), Some(8)),
        (Some(2), None),
        (Some(5), Some(i64::MIN)),
        (Some(i64::MAX), Some(-1)),
    ];
    for kind in [Kind::LeftSemi, Kind::LeftAnti] {
        for op in [NotEq, Lt, LtEq, Gt, GtEq, Eq] {
            for reverse in [true, false] {
                let spec = binding(kind, op, reverse);
                session
                    .with_native_execution_context(&CancellationToken::default(), |context| {
                        let mut plain = Join::new(&spec, context.memory())?;
                        let mut bound = Join::bound(&spec, &columns(), context.memory())?;
                        assert!(!plain.consumes_signed_build(&columns()[..2]));
                        assert!(!bound.consumes_signed_build(&columns()));
                        assert_eq!(bound.consumes_signed_build(&columns()[..2]), op != Eq);
                        for (part, chunk) in right.chunks(3).enumerate() {
                            let input = records(chunk, part % 2 == 1);
                            plain.build(input.clone(), context, 2)?;
                            bound.build(input, context, 2)?;
                        }
                        let probe = records(&left, reverse);
                        let mut expected = Vec::new();
                        plain.consume(probe.clone(), context, 2, &mut |array| {
                            expected.extend(pairs(&array));
                            Ok(())
                        })?;
                        bound.finish_build(Some(&columns()), context)?;
                        let filters = bound.probe_runtime_filters(context)?;
                        if op == Eq {
                            assert_eq!(bound.right.rows(), right.len());
                        } else {
                            assert_eq!(bound.right.rows(), 0);
                            assert_eq!(bound.index.unique_rows(), 4);
                            assert!(!bound.index.has_duplicates());
                            assert_eq!(bound.join_work()?.runtime_filter.build_keys, 4);
                            assert_eq!(filters.is_empty(), kind == Kind::LeftAnti);
                        }
                        let mut actual = Vec::new();
                        bound.consume(probe.clone(), context, 2, &mut |a| {
                            actual.extend(pairs(&a));
                            Ok(())
                        })?;
                        assert_eq!(actual, expected, "{kind:?} {op:?} {reverse}");
                        let shared = bound.into_shared(&columns(), context)?;
                        actual.clear();
                        shared.consume_shared(probe, context, 3, &mut |a| {
                            actual.extend(pairs(&a));
                            Ok(())
                        })?;
                        assert_eq!(actual, expected, "shared {kind:?} {op:?} {reverse}");
                        Ok(())
                    })
                    .unwrap();
            }
        }
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn extrema_use_one_witness_range_per_non_null_key_and_release_it_after_cancellation() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = binding(Kind::LeftSemi, ComparisonOp::NotEq, false);
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |context| {
        let mut join = Join::bound(&spec, &columns(), context.memory())?;
        let data = records(&vec![(Some(1), Some(i64::MAX)); 1024], false);
        for _ in 0..128 {
            join.build(data.clone(), context, 1)?;
        }
        assert_eq!(join.index.unique_rows(), 1);
        assert_eq!(join.right.rows(), 0);
        token.cancel();
        join.build(data, context, 1)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn extrema_empty_invalid_and_different_key_domains_do_not_invent_matches() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for kind in [Kind::LeftSemi, Kind::LeftAnti] {
        let spec = binding(kind, ComparisonOp::NotEq, false);
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut incompatible = columns();
                incompatible[0].1 = DType::Primitive(PType::U64, Nullability::Nullable);
                let other = Join::bound(&spec, &incompatible, context.memory())?;
                assert!(other.extrema.is_none());
                for build in [vec![], vec![(Some(1), None), (None, Some(0))]] {
                    let mut join = Join::bound(&spec, &columns(), context.memory())?;
                    if !build.is_empty() {
                        join.build(records(&build, false), context, 2)?;
                    }
                    join.finish_build(Some(&columns()), context)?;
                    let filters = join.probe_runtime_filters(context)?;
                    if kind == Kind::LeftSemi {
                        assert_eq!(filters.len(), 1);
                        assert!(filters[0].empty_build);
                    } else {
                        assert!(filters.is_empty());
                    }
                    let mut actual = Vec::new();
                    join.consume(
                        records(&[(None, Some(0)), (Some(1), Some(2))], false),
                        context,
                        1,
                        &mut |array| {
                            actual.extend(pairs(&array));
                            Ok(())
                        },
                    )?;
                    if kind == Kind::LeftSemi {
                        assert_eq!(actual, [] as [Pair; 0]);
                    } else {
                        assert_eq!(actual, vec![(Some(0), None), (Some(1), None)]);
                    }
                }
                Ok(())
            })
            .unwrap();
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
