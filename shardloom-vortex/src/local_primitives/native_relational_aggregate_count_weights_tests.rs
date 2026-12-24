//! Reduced input and partial ranges share a checked weight update.
use super::*;
use crate::local_primitives::native_relational_aggregate::{Program, count_weights::Origin};

fn mixed_count_spec() -> Spec {
    let mut spec = binding(&DType::Utf8(Nullability::Nullable), false);
    spec.fields.insert(
        1,
        (
            "v".into(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        ),
    );
    spec.groups = spec.fields[..2].to_vec().into();
    spec.group_names = vec!["g".into(), "v".into()].into();
    spec
}

#[test]
fn mixed_partial_groups_reuse_aligned_pairs_and_publish_missing_groups_in_order() {
    use vortex::array::arrays::VarBinViewArray;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let program = Program::new(mixed_count_spec());
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut first = program.start(context.memory())?;
            let mut expected = Vec::new();
            let mut positions = BTreeMap::new();
            for worker in 0..3 {
                let mut labels = (0..257)
                    .map(|n| match n {
                        0 => None,
                        1 => Some(String::new()),
                        256 if worker != 0 => Some("new label".to_owned()),
                        _ => Some(format!("group {n}")),
                    })
                    .collect::<Vec<_>>();
                if worker == 1 {
                    labels.reverse();
                }
                let mut codes = Vec::new();
                let mut numbers = Vec::new();
                for number in 0..5_i64 {
                    for (code, label) in labels.iter().enumerate() {
                        let key = (label.clone(), number);
                        let index = *positions.entry(key.clone()).or_insert_with(|| {
                            expected.push((key, 0_u64));
                            expected.len() - 1
                        });
                        for _ in 0..=(code + worker) % 3 {
                            expected[index].1 += 1;
                            codes.push(u16::try_from(code).unwrap());
                            numbers.push(number);
                        }
                    }
                }
                let domain =
                    VarBinViewArray::from_iter_nullable_str(labels.iter().map(Option::as_deref));
                let text = DictArray::try_new(
                    PrimitiveArray::from_iter(codes).into_array(),
                    domain.into_array(),
                )
                .unwrap();
                let len = numbers.len();
                let input = StructArray::new(
                    FieldNames::from(["g", "v"]),
                    vec![
                        text.into_array(),
                        PrimitiveArray::from_iter(numbers).into_array(),
                    ],
                    len,
                    Validity::NonNullable,
                )
                .into_array();
                if worker == 0 {
                    first.consume(&input, context, 83)?;
                } else {
                    let mut partial = program.start(context.memory())?;
                    partial.consume(&input, context, 113)?;
                    #[cfg(debug_assertions)]
                    let observation =
                        crate::local_primitives::native_relational_observation::Session::start();
                    assert_eq!(first.merge_from(partial, context, 73)?, 1285);
                    #[cfg(debug_assertions)]
                    assert_eq!(observation.finish().key_merged_hash_reuses, 5);
                }
            }
            let mut actual = Vec::new();
            first.finish(context, 71, &mut |array| {
                let column = |name| keys(&logical_field_from_native_array(&array, name)?, context);
                let (labels, numbers, counts) = (column("g")?, column("v")?, column("n")?);
                for row in 0..array.len() {
                    let label = match labels.raw_cell(row)? {
                        Cell::Null => None,
                        Cell::Utf8(bytes) => Some(String::from_utf8(bytes.to_vec()).unwrap()),
                        _ => panic!("text label"),
                    };
                    let Cell::NonnegativeInteger(number) = numbers.raw_cell(row)? else {
                        panic!("number")
                    };
                    let Cell::NonnegativeInteger(count) = counts.raw_cell(row)? else {
                        panic!("count")
                    };
                    actual.push(((label, i64::try_from(number).unwrap()), count));
                }
                Ok(())
            })?;
            assert_eq!(actual, expected);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn filtered(groups: &[i64], pass: i64) -> ArrayRef {
    StructArray::new(
        FieldNames::from(["g", "v", "keep"]),
        vec![
            PrimitiveArray::from_iter(groups.iter().copied()).into_array(),
            PrimitiveArray::from_option_iter(
                groups.iter().map(|&key| (key % 5 != 0).then_some(key)),
            )
            .into_array(),
            BoolArray::from_iter(groups.iter().map(|&key| match (key + pass) % 4 {
                0 => None,
                1 => Some(false),
                _ => Some(true),
            }))
            .into_array(),
        ],
        groups.len(),
        Validity::NonNullable,
    )
    .into_array()
}

#[cfg(debug_assertions)]
#[test]
fn source_group_directory_reuses_checked_ordinals_in_partial_count_merge() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let program = Program::new(binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
    ));
    let input_rows = |groups: std::ops::Range<i64>| {
        input(PrimitiveArray::from_iter(groups.map(|g| g * 32)).into_array())
    };
    for estimate in [0, 65536] {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut target = program.start(ctx.memory())?;
                let observed = Session::start();
                target.consume_range_batch(&input_rows(0..4096), ctx, 257, false, estimate)?;
                let first = observed.finish();
                assert_eq!(first.integer_directory_builds, 0);
                assert_eq!(first.integer_directory_seed_rows, 0);
                let observed = Session::start();
                target.consume_range_batch(&input_rows(0..4096), ctx, 257, false, estimate)?;
                let work = observed.finish();
                assert_eq!(work.integer_directory_builds, u64::from(estimate > 0));
                if estimate == 0 {
                    assert_eq!(work.integer_directory_input_rows, 0);
                    assert!(work.row_index_lookups > 0);
                } else {
                    assert_eq!(work.integer_directory_seed_rows, 4096);
                    assert_eq!(work.integer_directory_input_rows, 4096);
                    assert_eq!(work.row_index_lookups, 0);
                }
                let mut other = program.start(ctx.memory())?;
                other.consume_range_batch(&input_rows(2048..4224), ctx, 263, false, estimate)?;
                assert_eq!(target.merge_from(other, ctx, 257)?, 2176);
                let expected = (0..4224)
                    .map(|group| {
                        let count = if group < 2048 {
                            2
                        } else if group < 4096 {
                            3
                        } else {
                            1
                        };
                        (i128::from(group) * 32, count)
                    })
                    .collect::<Vec<_>>();
                assert_eq!(values(&target, ctx)?, expected);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[cfg(debug_assertions)]
#[test]
fn source_group_directory_does_not_spend_an_unused_range_allowance_on_merge() {
    use crate::local_primitives::native_relational_observation::Session;

    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let program = Program::new(binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
    ));
    let rows = input(PrimitiveArray::from_iter((0_i64..4096).map(|g| g * 32)).into_array());
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let observed = Session::start();
            let mut left = program.start(ctx.memory())?;
            let mut right = program.start(ctx.memory())?;
            left.consume_range_batch(&rows, ctx, 257, false, 65_536)?;
            right.consume_range_batch(&rows, ctx, 257, false, 65_536)?;
            assert_eq!(left.merge_from(right, ctx, 257)?, 4096);
            assert_eq!(observed.finish().integer_directory_builds, 0);
            assert_eq!(
                values(&left, ctx)?,
                (0..4096)
                    .map(|g| (i128::from(g) * 32, 2))
                    .collect::<Vec<_>>()
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn source_group_directory_ignores_measure_filters_and_does_not_resample() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let mut spec = binding(&dtype, true);
    spec.measures[0].filter_column = Some("keep".into());
    let filtered_program = Program::new(spec);
    let plain = Program::new(binding(&dtype, true));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let observed = Session::start();
            let keys = (0..4096).map(|i| i64::from(i) * 64).collect::<Vec<_>>();
            let mut excluded = filtered_program.start(ctx.memory())?;
            excluded.consume_range_batch(&filtered(&keys, 0), ctx, 257, false, 131_072)?;
            let mut repeated = plain.start(ctx.memory())?;
            let initial =
                PrimitiveArray::from_iter(keys[..1024].iter().copied().cycle().take(4096));
            repeated.consume_range_batch(&input(initial.into_array()), ctx, 257, false, 131_072)?;
            let next = PrimitiveArray::from_iter(keys[1024..].iter().copied());
            repeated.consume_range_batch(&input(next.into_array()), ctx, 257, false, 131_072)?;
            assert_eq!(observed.finish().integer_directory_builds, 0);
            assert_eq!(
                values(&excluded, ctx)?,
                keys.iter().map(|&v| (i128::from(v), 0)).collect::<Vec<_>>()
            );
            assert_eq!(
                values(&repeated, ctx)?,
                keys.iter()
                    .enumerate()
                    .map(|(i, &v)| (i128::from(v), if i < 1024 { 4 } else { 1 }))
                    .collect::<Vec<_>>()
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn count_weights_merge_filtered_nullable_groups_in_retained_order_across_pages() {
    let mut spec = binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
    );
    spec.measures[0].filter_column = Some("keep".into());
    let program = Program::new(spec);
    assert!(program.mergeable);
    // Small ordinary state and large promoted state must both exchange
    // values with typed state. Non-page-aligned segments also cross pages.
    let large = i64::try_from((1 << 20) / size_of::<State>() + 17).unwrap();
    for groups in [37, large] {
        let left: Vec<_> = (0..groups).collect();
        let right: Vec<_> = (groups / 2..groups + groups / 2).rev().collect();
        let inputs = [filtered(&left, 0), filtered(&right, 1), filtered(&right, 2)];
        let mut keys = Vec::new();
        let mut oracle = BTreeMap::new();
        for (pass, rows) in [(0, &left), (1, &right), (2, &right)] {
            for &key in rows {
                let value = oracle.entry(key).or_insert_with(|| {
                    keys.push(key);
                    0_u64
                });
                if key % 5 != 0 && (key + pass) % 4 >= 2 {
                    *value += 1;
                }
            }
        }
        let expected: Vec<_> = keys
            .iter()
            .map(|&key| (i128::from(key), oracle[&key]))
            .collect();
        assert!(expected.iter().any(|(_, n)| *n == 0));
        for (typed_left, typed_right) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut first = program.start(context.memory())?;
                    let mut second = program.start(context.memory())?;
                    first.specialize = typed_left;
                    second.specialize = typed_right;
                    first.consume(&inputs[0], context, 509)?;
                    second.consume(&inputs[1], context, 509)?;
                    second.consume(&inputs[2], context, 509)?;
                    assert_eq!(first.compact.is_some(), typed_left || groups == large);
                    assert_eq!(second.compact.is_some(), typed_right || groups == large);
                    #[cfg(debug_assertions)]
                    let observation =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let merged = first.merge_from(second, context, 509)?;
                    assert_eq!(merged, u64::try_from(groups).unwrap());
                    #[cfg(debug_assertions)]
                    {
                        let work = observation.finish();
                        assert_eq!(work.aggregate_merged_count_weights, merged);
                        assert_eq!(work.aggregate_count_contributions, 0);
                        assert_eq!(work.aggregate_count_updates, 0);
                    }
                    assert_eq!(values(&first, context)?, expected);
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn count_weights_observe_cancellation_before_the_next_block() {
    let program = Program::new(binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        false,
    ));
    let data = input(PrimitiveArray::from_iter([3_i64]).into_array());
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let mut applied = None;
    let result = session.with_native_execution_context(&token, |context| {
        let mut target = program.start(context.memory())?;
        target.consume(&data, context, 1)?;
        let groups = [0_usize; 2048];
        let weights = (0..groups.len()).map(|i| {
            if i == 1024 {
                token.cancel();
            }
            1
        });
        let result = target.add_count_weights(&groups, weights, Origin::Merge, context);
        applied = Some(target.extract_group_state(0, 0)?.count);
        result
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(applied, Some(1 + 1024));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn count_weights_preserve_overflow_bounds_and_credit_without_materializing_partials() {
    let program = Program::new(binding(
        &DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
    ));
    let data = input(PrimitiveArray::from_iter([11_i64, 13]).into_array());
    for typed in [false, true] {
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut target = program.start(context.memory())?;
                let mut source = program.start(context.memory())?;
                target.specialize = typed;
                source.specialize = typed;
                target.consume(&data, context, 2)?;
                source.consume(&data, context, 2)?;
                let state = memory.snapshot();
                let held = memory.reserve(state.limit_bytes - state.reserved_bytes)?;
                assert!(
                    target
                        .merge_count_range(&source, usize::MAX, &[0], context)
                        .is_err()
                );
                assert!(
                    target
                        .merge_count_range(&source, 1, &[0, 1], context)
                        .is_err()
                );
                assert!(target.merge_count_range(&source, 0, &[2], context).is_err());
                assert!(
                    target
                        .add_count_weights(&[0, 1], [1].into_iter(), Origin::Input, context)
                        .is_err()
                );
                target.merge_count_range(&source, 1, &[1], context)?;
                drop(held);
                assert_eq!(memory.snapshot().reserved_bytes, state.reserved_bytes);
                source.add_count_weights(
                    &[0],
                    [u64::MAX - 1].into_iter(),
                    Origin::Input,
                    context,
                )?;
                let error = target.merge_from(source, context, 2).unwrap_err();
                assert!(error.to_string().contains("aggregate count overflow"));
                assert_eq!(values(&target, context)?, [(11, 1), (13, 2)]);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
