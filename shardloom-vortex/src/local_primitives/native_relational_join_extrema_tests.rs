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
fn unordered_build_slots_update_both_extrema_without_hash_replay() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut rows = (0..4096)
                .map(|n| (Some((n * 79) % 251), Some(0)))
                .collect::<Vec<Row>>();
            rows.extend([
                (Some(0), Some(-4)),
                (Some(0), Some(5)),
                (Some(1), None),
                (None, Some(4)),
            ]);
            let probe = [
                (Some(0), Some(-3)),
                (Some(0), Some(4)),
                (Some(1), Some(0)),
                (None, Some(4)),
            ];
            for op in [ComparisonOp::Lt, ComparisonOp::Gt] {
                let spec = binding(Kind::LeftSemi, op, false);
                let mut bound = Join::bound(&spec, &columns(), context.memory())?;
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                for (part, chunk) in rows.chunks(4096).enumerate() {
                    bound.build(records(chunk, part != 0), context, 256)?;
                }
                #[cfg(debug_assertions)]
                assert_eq!(observation.finish().row_index_lookups, 0);
                assert!(bound.index.has_build_slots());
                let mut output = Vec::new();
                bound.consume(records(&probe, false), context, 1, &mut |array| {
                    output.extend(pairs(&array));
                    Ok(())
                })?;
                assert_eq!(output, [(Some(0), None), (Some(1), None)]);
                assert!(!bound.index.has_build_slots());
                assert_eq!(bound.index.unique_rows(), 251);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn paired_extrema_match_independent_conditions_for_nulls_extremes_and_inversions() {
    use crate::local_primitives::native_relational_expression::compare;
    use ComparisonOp::{Gt, GtEq, Lt, LtEq, NotEq};

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let rows = [
        (Some(-3), Some(i64::MIN)),
        (Some(-3), None),
        (Some(0), Some(i64::MAX)),
        (None, Some(2)),
        (Some(2), Some(2)),
        (Some(9), None),
        (Some(-3), Some(i64::MAX)),
        (Some(0), Some(-1)),
        (Some(2), Some(i64::MIN)),
    ];
    let probe = [
        (None, Some(3)),
        (Some(-3), None),
        (Some(-3), Some(i64::MIN)),
        (Some(-3), Some(i64::MAX)),
        (Some(0), Some(0)),
        (Some(0), Some(i64::MAX)),
        (Some(2), Some(9)),
        (Some(2), Some(i64::MIN)),
        (Some(9), Some(2)),
        (Some(11), Some(-1)),
    ];
    let col = |name: &str| Box::new(Expression::new(dtype(), Expr::Column(name.to_owned())));
    let predicate = std::sync::Arc::new(Expression::new(
        DType::Bool(Nullability::Nullable),
        Expr::Compare(col("value"), Gt, col("key")),
    ));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for op in [Lt, LtEq, Gt, GtEq, NotEq] {
                for reversed in [true, false] {
                    let spec = binding(Kind::LeftSemi, NotEq, false);
                    let mut bound = Join::bound(&spec, &columns(), context.memory())?;
                    bound.exclude_ordered(predicate.clone(), op, reversed, context.memory())?;
                    for (part, chunk) in rows.chunks(3).enumerate() {
                        bound.build(records(chunk, part % 2 == 1), context, 2)?;
                    }
                    bound.finish_build(Some(&columns()), context)?;
                    assert_eq!(bound.index.unique_rows(), 3);
                    assert_eq!(bound.right.rows(), 0);
                    assert!(!bound.probe_runtime_filters(context)?.is_empty());
                    assert_eq!(bound.join_work()?.runtime_filter.build_keys, 3);
                    let shared = bound.into_shared(&columns(), context)?;
                    let mut actual = Vec::new();
                    shared.consume_shared(records(&probe, reversed), context, 2, &mut |batch| {
                        actual.extend(pairs(&batch));
                        Ok(())
                    })?;
                    let expected: Vec<Pair> = probe
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &(key, value))| {
                            let (key, value) = (key?, value?);
                            let matches = || {
                                rows.iter()
                                    .filter_map(|&(k, v)| (k == Some(key)).then_some(v).flatten())
                            };
                            let any = matches().any(|v| v != value);
                            let excluded = matches().any(|v| {
                                v > key
                                    && compare(
                                        if reversed {
                                            v.cmp(&value)
                                        } else {
                                            value.cmp(&v)
                                        },
                                        op,
                                    )
                            });
                            (any && !excluded).then_some((Some(i as u64), None))
                        })
                        .collect();
                    assert_eq!(actual, expected, "{op:?} {reversed}");
                }
            }
            Ok(())
        })
        .unwrap();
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
        // A single repeated witness needs one state and no hash buckets.
        assert_eq!(join.index.unique_rows(), 0);
        assert_eq!(
            match &join.summary {
                Some(Summary::Ordered(state)) => state.len(),
                _ => panic!("missing ordered witnesses"),
            },
            1
        );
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

/// The ordinary residual evaluator is independent of witness compaction.
/// Include absent keys between hits, a cross-batch tie and an incomplete
/// final word in both directions, at both signed limits.
#[test]
fn ordered_witnesses_share_exact_source_membership_and_survive_late_inversion() {
    use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for step in [1_i64, 5, -1, -5, 97, -97] {
        let origin = if step < 0 { i64::MAX } else { i64::MIN };
        let at = |i: i64| Some(origin + step * i);
        for kind in [Kind::LeftSemi, Kind::LeftAnti] {
            for reversed in [false, true] {
                let spec = binding(kind, ComparisonOp::NotEq, reversed);
                let mut build: Vec<_> = (0..259)
                    .flat_map(|i| {
                        [
                            (at(i), Some(i)),
                            (at(i), None),
                            (None, Some(i)),
                            (at(i), Some(i + i64::from(i % 2 == 0))),
                        ]
                    })
                    .collect();
                if reversed {
                    // This revisits an otherwise unique odd witness in the first
                    // word. The ordinary index must see the updated maximum.
                    build.push((at(3), Some(10_000)));
                }
                let mut probes: Vec<_> = (0..261).map(|i| (at(i), Some(i))).collect();
                probes.extend([(None, Some(1)), (at(3), None), (at(0), Some(i64::MAX))]);
                if step.abs() > 1 {
                    probes.push((Some(origin + step.signum()), Some(1)));
                }
                let rows = records(&probes, false);
                session
                    .with_native_execution_context(&CancellationToken::default(), |context| {
                        let mut ordinary = Join::new(&spec, context.memory())?;
                        let mut ordered = Join::bound(&spec, &columns(), context.memory())?;
                        for (i, part) in build.chunks(65).enumerate() {
                            let batch = records(part, i % 2 == 1);
                            ordinary.build(batch.clone(), context, 13)?;
                            ordered.build(batch, context, 13)?;
                        }
                        let mut expected = Vec::new();
                        ordinary.consume(rows.clone(), context, 13, &mut |array| {
                            expected.extend(pairs(&array));
                            Ok(())
                        })?;
                        let shared = ordered.into_shared(&columns(), context)?;
                        assert_eq!(shared.right.rows(), 0);
                        assert_eq!(shared.index.unique_rows(), 259);
                        let work = shared.join_work()?.runtime_filter;
                        assert_eq!(work.build_keys, 259);
                        assert_eq!(
                            work.consecutive_builds,
                            u64::from(!reversed && step.abs() == 1)
                        );
                        assert_eq!(
                            work.ordered_range_builds,
                            u64::from(!reversed && step.abs() != 1)
                        );
                        if !reversed && step.abs() == 5 {
                            assert_eq!(
                                work.ordered_range_bytes,
                                21 * (8 + size_of::<usize>() as u64)
                            );
                        }
                        let filter = shared.probe_runtime_filters(context)?;
                        if kind == Kind::LeftAnti {
                            assert!(filter.is_empty());
                        } else if !reversed {
                            let mask =
                                apply_membership_mask(&rows, &filter, None, context)?.into_mask();
                            for (i, (k, _)) in probes.iter().enumerate() {
                                assert_eq!(
                                    mask.value(i),
                                    k.is_some() && build.iter().any(|(key, _)| key == k),
                                    "key={k:?} step={step}"
                                );
                            }
                        }
                        let mut actual = Vec::new();
                        shared.consume_shared(rows.clone(), context, 17, &mut |array| {
                            actual.extend(pairs(&array));
                            Ok(())
                        })?;
                        assert_eq!(
                            actual, expected,
                            "step {step} reversed {reversed} kind {kind:?}"
                        );
                        Ok(())
                    })
                    .unwrap();
            }
        }
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 0);
}

#[test]
fn signed_witness_pages_keep_exact_extrema_when_ranges_share_a_key() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let compare =
                |name: &str| Box::new(Expression::new(dtype(), Expr::Column(name.to_owned())));
            let predicate = std::sync::Arc::new(Expression::new(
                DType::Bool(Nullability::Nullable),
                Expr::Compare(compare("value"), ComparisonOp::Gt, compare("key")),
            ));
            for paired in [false, true] {
                let spec = binding(Kind::LeftSemi, ComparisonOp::NotEq, false);
                let mut serial = Join::bound(&spec, &columns(), ctx.memory())?;
                let mut target = Join::bound(&spec, &columns(), ctx.memory())?;
                if paired {
                    for join in [&mut serial, &mut target] {
                        join.exclude_ordered(
                            predicate.clone(),
                            ComparisonOp::Lt,
                            false,
                            ctx.memory(),
                        )?;
                    }
                }
                let program = target.witness_build().unwrap();
                let mut pages = WitnessPages::new(&mut target, 3, ctx)?;
                for (part, offset) in [0_i64, 139, 278].into_iter().enumerate() {
                    let mut rows = (offset..=offset + 139)
                        .map(|i| (Some(i * 3), Some(if i == offset { i64::MAX } else { -i })))
                        .collect::<Vec<_>>();
                    rows.insert(31, (None, Some(7)));
                    rows.insert(54, (Some((offset + 53) * 3), None));
                    let array = records(&rows, part == 1);
                    let mut range = program.begin(ctx.memory())?;
                    serial.build(array.clone(), ctx, 8)?;
                    program.consume(&mut range, array, ctx)?;
                    pages.merge(range.complete(ctx)?, ctx)?;
                }
                #[cfg(debug_assertions)]
                let obs = crate::local_primitives::native_relational_observation::Session::start();
                pages.seal(ctx)?;
                #[cfg(debug_assertions)]
                assert_eq!(obs.finish().join_combined_witness_keys, 418);
                let probes: Vec<_> = [0, 139, 278, 417, 418]
                    .into_iter()
                    .flat_map(|i| {
                        [
                            (Some(3 * i), Some(-i)),
                            (Some(3 * i), Some(i64::MAX)),
                            (Some(3 * i + 1), Some(0)),
                            (Some(3 * i), None),
                        ]
                    })
                    .collect();
                // At each seam both -i and MAX are present. A paired
                // exclusion rejects -i but preserves MAX itself.
                let ids: &[u64] = if paired {
                    &[5, 9, 13]
                } else {
                    &[0, 4, 5, 8, 9, 13]
                };
                let expected = ids
                    .iter()
                    .map(|&id| (Some(id), None))
                    .collect::<Vec<Pair>>();
                for join in [serial, target] {
                    let shared = join.into_shared(&columns(), ctx)?;
                    let mut output = Vec::new();
                    shared.consume_shared(records(&probes, true), ctx, 3, &mut |batch| {
                        output.extend(pairs(&batch));
                        Ok(())
                    })?;
                    assert_eq!(output, expected);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_witness_partials_merge_boundary_ties_inversions_and_paired_masks() {
    use ComparisonOp::{Gt, Lt, NotEq};
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let col = |s: &str| Box::new(Expression::new(dtype(), Expr::Column(s.to_owned())));
    let predicate = std::sync::Arc::new(Expression::new(
        DType::Bool(Nullability::Nullable),
        Expr::Compare(col("value"), Gt, col("key")),
    ));
    let groups = [
        vec![
            (Some(-2), Some(i64::MIN)),
            (Some(-1), Some(3)),
            (Some(2), Some(4)),
        ],
        vec![(None, Some(1)), (Some(1), None)],
        vec![(Some(2), Some(-7)), (Some(3), Some(4)), (Some(7), Some(9))],
        vec![
            (Some(8), Some(1)),
            (Some(7), Some(2)),
            (Some(-1), Some(i64::MAX)),
        ],
        vec![(Some(4), Some(2)), (Some(3), Some(3)), (Some(4), Some(-1))],
    ];
    let probes = [i64::MIN, -7, 0, 3, 9, i64::MAX]
        .into_iter()
        .flat_map(|v| (-2..=9).map(move |key| (Some(key), Some(v))))
        .collect::<Vec<_>>();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for paired in [true, false] {
                for reverse in [true, false] {
                    let spec = binding(Kind::LeftSemi, NotEq, reverse);
                    let mut serial = Join::bound(&spec, &columns(), ctx.memory())?;
                    let mut target = Join::bound(&spec, &columns(), ctx.memory())?;
                    if paired {
                        for join in [&mut serial, &mut target] {
                            join.exclude_ordered(predicate.clone(), Lt, reverse, ctx.memory())?;
                        }
                    }
                    let program = target.witness_build().unwrap();
                    for (i, group) in groups.iter().enumerate() {
                        let mut part = program.begin(ctx.memory())?;
                        let array = records(group, i % 2 == 0);
                        serial.build(array.clone(), ctx, 2)?;
                        program.consume(&mut part, array, ctx)?;
                        target.merge_witnesses(part, ctx)?;
                    }
                    let mut results = Vec::new();
                    for join in [serial, target] {
                        let shared = join.into_shared(&columns(), ctx)?;
                        let mut matched = Vec::new();
                        shared.consume_shared(records(&probes, true), ctx, 3, &mut |batch| {
                            matched.extend(pairs(&batch));
                            Ok(())
                        })?;
                        results.push(matched);
                    }
                    assert_ne!(results[0], Vec::<Pair>::new());
                    assert_eq!(results[0], results[1]);
                }
            }
            Ok(())
        })
        .unwrap();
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
                assert!(other.summary.is_none());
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
