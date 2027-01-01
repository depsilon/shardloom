//! Through the real sealed join, distinguish useful lookahead from the
//! existing integer directories, low hit rates and non-unique builds.
use super::*;
use crate::local_primitives::native_relational_observation::Session;

fn rows(keys: &[(Option<i64>, Option<i64>)]) -> ArrayRef {
    StructArray::new(
        FieldNames::from(["key", "zone", "id"]),
        vec![
            PrimitiveArray::from_option_iter(keys.iter().map(|k| k.0)).into_array(),
            PrimitiveArray::from_option_iter(keys.iter().map(|k| k.1)).into_array(),
            PrimitiveArray::from_iter(0..u32::try_from(keys.len()).unwrap()).into_array(),
        ],
        keys.len(),
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn fully_matching_runs_and_residual_pairs_keep_their_own_probes() {
    use crate::local_primitives::native_relational_expression::Kind as Expr;
    use shardloom_core::ComparisonOp;

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let schema = [
        (
            "key".into(),
            DType::Primitive(PType::I64, Nullability::Nullable),
        ),
        (
            "id".into(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ];
    for residual in [false, true] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut spec = signed_spec(Kind::Inner);
                let values = (0..1792i64)
                    .map(|i| {
                        Some(if residual {
                            (i * 113 % 1792) * 1_000_003
                        } else {
                            i * 3
                        })
                    })
                    .collect::<Vec<_>>();
                if residual {
                    let dtype = schema[1].1.clone();
                    let id = Expression::new(dtype.clone(), Expr::Column("right.id".into()));
                    let limit = Expression::new(dtype.clone(), Expr::Literal(320u32.into()));
                    spec.condition = Some(std::sync::Arc::new(Condition {
                        fields: vec![("right.id".into(), dtype)],
                        columns: vec![(Side::Right, "id".into())],
                        expression: Expression::new(
                            DType::Bool(Nullability::NonNullable),
                            Expr::Compare(Box::new(id), ComparisonOp::Lt, Box::new(limit)),
                        ),
                    }));
                }
                let mut join = Join::bound(&spec, &schema, context.memory())?;
                join.build(signed_input(&values, 0, 0), context, 128)?;
                join.finish_build(Some(&schema), context)?;
                assert_eq!(join.index.runs().is_some(), !residual);
                assert_eq!(join.index.independent_probes().is_some(), residual);
                let work = Session::start();
                let mut actual = Vec::new();
                join.consume_shared(
                    signed_input(&values[..643], 0, 0),
                    context,
                    128,
                    &mut |page| {
                        actual.extend(pairs(&page));
                        Ok(())
                    },
                )?;
                assert_eq!(work.finish().join_interleaved_rows, 0);
                let expected = if residual { 320 } else { 643 };
                assert!(
                    actual
                        .into_iter()
                        .eq((0..expected).map(|i| (Some(i), Some(i))))
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
#[allow(clippy::too_many_lines)] // Verify route, result order, lossless interruption and retry on the same index.
fn sealed_integer_pair_probes_use_only_real_prefix_hits_and_preserve_output_order() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for (size, rate, duplicate, skew_tail, admitted) in [
        (1023, 64, false, false, false),
        (2048, 0, false, false, false),
        (2048, 3, false, false, false),
        (2048, 32, false, false, false),
        (2048, 55, false, false, false),
        (2048, 56, false, false, true),
        (2048, 64, false, false, true),
        (2048, 64, false, true, true),
        (2048, 64, true, false, false),
        (2048, 64, true, true, false),
        (65001, 64, false, false, true),
    ] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut spec = signed_spec(Kind::Inner);
                spec.left_keys.push("zone".into());
                spec.right_keys.push("zone".into());
                let pair = |i: usize| {
                    (
                        Some(i64::try_from(i / 17).unwrap() - 400),
                        Some(i64::try_from(i % 17).unwrap() - 9),
                    )
                };
                let mut right = (0..size).map(pair).collect::<Vec<_>>();
                if duplicate {
                    right.push(pair(0));
                }
                let mut join = Join::new(&spec, context.memory())?;
                join.build(rows(&right), context, 2048)?;
                join.finish_build(None, context)?;
                let mut expected = Vec::new();
                let left = (0..777_usize)
                    .map(|row| {
                        if row % 64 >= rate {
                            return pair(size + row + 1);
                        }
                        if row == 111 {
                            return (None, Some(1));
                        }
                        if row == 112 {
                            return (Some(0), None);
                        }
                        let skew_start = if skew_tail { 388 } else { 700 };
                        let target = if row >= skew_start {
                            0
                        } else {
                            row * 311 % size
                        };
                        expected.push((Some(row as u64), Some(target as u64)));
                        if duplicate && target == 0 {
                            expected.push((Some(row as u64), Some(size as u64)));
                        }
                        pair(target)
                    })
                    .collect::<Vec<_>>();
                let mut actual = Vec::new();
                let probe = rows(&left);
                let before = memory.snapshot().reserved_bytes;
                let work = Session::start();
                join.consume_shared(probe, context, 41, &mut |page| {
                    actual.extend(pairs(&page));
                    Ok(())
                })?;
                let counts = work.finish();
                assert_eq!(actual, expected);
                assert_eq!(counts.join_interleaved_rows, if admitted { 713 } else { 0 });
                #[cfg(feature = "native-plan-observation")]
                context.observe_physical(|work| {
                    let probes = work.probes;
                    assert_eq!(probes.pipeline_rows, if admitted { 713 } else { 0 });
                    assert_eq!(probes.index_rows, 777);
                    assert_eq!(probes.shape, u64::from(duplicate));
                    assert_eq!(probes.index, u64::from(size < 1024));
                    assert_eq!(probes.sparse_prefix, u64::from(rate < 56));
                    let matched = expected
                        .iter()
                        .map(|pair| pair.0)
                        .collect::<std::collections::HashSet<_>>();
                    assert_eq!(probes.matched_rows, matched.len() as u64);
                })?;
                assert_eq!(memory.snapshot().reserved_bytes, before);
                if admitted {
                    let retry = rows(&left);
                    let mut batches = 0;
                    assert!(
                        join.consume_shared(retry, context, 41, &mut |_| {
                            batches += 1;
                            if batches == 3 {
                                return Err(failed("third output rejected"));
                            }
                            Ok(())
                        })
                        .is_err()
                    );
                    assert_eq!(batches, 3);
                    actual.clear();
                    join.consume_shared(rows(&left), context, 57, &mut |page| {
                        actual.extend(pairs(&page));
                        Ok(())
                    })?;
                    assert_eq!(actual, expected);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn admitted_rolling_probe_cancellation_preserves_build_for_a_short_retry() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let cancellation = CancellationToken::default();
    let retry_cancellation = CancellationToken::default();
    let size = 2048;
    let pair = |i: usize| {
        (
            Some(i64::try_from(i / 17).unwrap() - 400),
            Some(i64::try_from(i % 17).unwrap() - 9),
        )
    };
    let right = (0..size).map(pair).collect::<Vec<_>>();
    let mut spec = signed_spec(Kind::Inner);
    spec.left_keys.push("zone".into());
    spec.right_keys.push("zone".into());
    let mut join = Join::new(&spec, &memory).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            join.build(rows(&right), context, 2048)?;
            join.finish_build(None, context)
        })
        .unwrap();
    let built = memory.snapshot().reserved_bytes;

    let mut delivered = 0;
    let work = Session::start();
    let cancelled = session.with_native_execution_context(&cancellation, |context| {
        join.consume_shared(rows(&right), context, 128, &mut |page| {
            delivered += page.len();
            if delivered >= 128 {
                cancellation.cancel();
            }
            Ok(())
        })
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert!((128..size).contains(&delivered));
    assert_eq!(work.finish().join_interleaved_rows, 2048 - 64);
    assert_eq!(memory.snapshot().reserved_bytes, built);

    let short_probe = &right[..31];
    let mut actual = Vec::new();
    session
        .with_native_execution_context(&retry_cancellation, |context| {
            join.consume_shared(rows(short_probe), context, 128, &mut |page| {
                actual.extend(pairs(&page));
                Ok(())
            })
        })
        .unwrap();
    assert_eq!(
        actual,
        (0..31).map(|i| (Some(i), Some(i))).collect::<Vec<_>>()
    );
    assert_eq!(memory.snapshot().reserved_bytes, built);
    drop(join);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_probe_lookahead_validates_late_hidden_values_only_at_publication() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let keys = (0..1792i64)
        .map(|i| Some(((i * 113) % 1792) * 1_000_003 - 7171))
        .collect::<Vec<_>>();
    let mut spec = signed_spec(Kind::Inner);
    spec.fields.push((
        "price".into(),
        DType::Primitive(PType::F64, Nullability::NonNullable),
    ));
    spec.columns.push((Side::Left, "price".into()));
    spec.retained = Some(vec![true, true, false]);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut join = Join::new(&spec, context.memory())?;
            join.build(signed_input(&keys, 0, 0), context, 128)?;
            join.finish_build(None, context)?;
            let before = memory.snapshot().reserved_bytes;
            for (early_stop, selected) in [(true, true), (false, true), (false, false)] {
                let mut probe = keys[..643].to_vec();
                if !selected {
                    probe[516] = None;
                }
                let input = signed_input(&probe, 0, 0);
                let array = StructArray::new(
                    FieldNames::from(["key", "id", "price"]),
                    vec![
                        logical_field_from_native_array(&input, "key")?,
                        logical_field_from_native_array(&input, "id")?,
                        PrimitiveArray::from_iter(
                            (0..643).map(|i| if i == 516 { f64::NAN } else { 7.0 }),
                        )
                        .into_array(),
                    ],
                    643,
                    Validity::NonNullable,
                )
                .into_array();
                let mut delivered = 0;
                let work = Session::start();
                let result = join.consume_shared(array, context, 128, &mut |page| {
                    delivered += page.len();
                    if early_stop && delivered == 512 {
                        return Err(failed("consumer stopped before the bad value"));
                    }
                    Ok(())
                });
                assert_eq!(work.finish().join_interleaved_rows, 579);
                if selected {
                    let message = if early_stop {
                        "consumer stopped before the bad value"
                    } else {
                        "finite declared dtype"
                    };
                    assert!(result.unwrap_err().to_string().contains(message));
                    assert_eq!(delivered, 512);
                } else {
                    assert_eq!(result?, 642);
                    assert_eq!(delivered, 642);
                }
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_probe_lookahead_never_replaces_the_existing_short_direct_or_outer_paths() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let sparse_keys = (0..1792i64)
        .map(|i| Some(((i * 113) % 1792) * 1_000_003 - 7171))
        .collect::<Vec<_>>();
    let dense_keys = (0..1792i64).map(Some).collect::<Vec<_>>();
    for kind in [
        Kind::Inner,
        Kind::Left,
        Kind::Full,
        Kind::Right,
        Kind::LeftSemi,
        Kind::LeftAnti,
    ] {
        for (keys, len, pipeline) in [
            (&sparse_keys, 255, false),
            (&sparse_keys, 643, true),
            (&dense_keys, 643, false),
        ] {
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let spec = signed_spec(kind);
                    let mut join = Join::new(&spec, context.memory())?;
                    join.build(signed_input(keys, 0, 0), context, 128)?;
                    let mut left = keys[..len].to_vec();
                    left[len - 4] = None;
                    left[len - 2] = Some(i64::MIN);
                    let work = Session::start();
                    let mut result = Vec::new();
                    let mut publish = |page| {
                        result.extend(pairs(&page));
                        Ok(())
                    };
                    join.consume(signed_input(&left, 0, 0), context, 128, &mut publish)?;
                    join.finish(context, 128, &mut publish)?;
                    let counts = work.finish();
                    assert_eq!(result, reference(&left, keys, kind));
                    let expected = if kind == Kind::Inner && pipeline {
                        len - 64
                    } else {
                        0
                    };
                    assert_eq!(
                        counts.join_interleaved_rows, expected as u64,
                        "{kind:?}, {len}"
                    );
                    Ok(())
                })
                .unwrap();
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn mixed_signed_widths_use_the_same_sealed_hash_and_original_order() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut spec = signed_spec(Kind::Inner);
            spec.left_keys.push("zone".into());
            spec.right_keys.push("zone".into());
            let key = |i: i32| (Some(i64::from(i / 17) - 220), Some(i64::from(i % 17) - 9));
            let mut join = Join::new(&spec, context.memory())?;
            let build = (0..4096).map(key).collect::<Vec<_>>();
            join.build(rows(&build), context, 1024)?;
            join.finish_build(None, context)?;
            for low_hit in [false, true] {
                let mut expected = Vec::new();
                let data = (0_i32..811)
                    .map(|row| {
                        let at =
                            ((row * 31) % 4096) + if low_hit && row % 16 != 0 { 4096 } else { 0 };
                        let (mut one, mut two) = key(at);
                        if row == 77 {
                            one = None;
                        } else if row == 78 {
                            two = None;
                        } else if at < 4096 {
                            expected.push((
                                Some(u64::try_from(row).unwrap()),
                                Some(u64::try_from(at).unwrap()),
                            ));
                        }
                        (one, two.map(|v| i32::try_from(v).unwrap()))
                    })
                    .collect::<Vec<_>>();
                let probe = StructArray::from_fields(&[
                    (
                        "key",
                        PrimitiveArray::from_option_iter(data.iter().map(|p| p.0)).into_array(),
                    ),
                    (
                        "zone",
                        PrimitiveArray::from_option_iter(data.iter().map(|p| p.1)).into_array(),
                    ),
                    ("id", PrimitiveArray::from_iter(0..811_u32).into_array()),
                ])
                .unwrap()
                .into_array();
                let before = pool.snapshot().reserved_bytes;
                let work = Session::start();
                let mut actual = Vec::new();
                join.consume_shared(probe, context, 41, &mut |page| {
                    actual.extend(pairs(&page));
                    Ok(())
                })?;
                assert_eq!(actual, expected);
                assert_eq!(
                    work.finish().join_interleaved_rows,
                    if low_hit { 0 } else { 747 }
                );
                assert_eq!(pool.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}
