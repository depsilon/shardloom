//! Conservative filtering at the transfer boundary of an earlier join.
use super::*;
use crate::local_primitives::native_payload;
use crate::local_primitives::native_relational_matches::{Frame, Input, Origin, Source};
use crate::local_primitives::native_relational_probe_filter::{
    ProbeRuntimeFilter, apply_membership_mask,
};
use crate::native_provider_memory::decimal::parts_fixture;
use vortex::array::{
    ArrayParts,
    arrays::{VarBin, VarBinArray},
    dtype::DecimalDType,
};

fn composite(context: &NativeExecutionContext<'_>, reverse: bool) -> Result<ProbeRuntimeFilter> {
    let mut downstream = spec(Kind::Inner);
    downstream.left_keys = vec!["left_id".into(), "right_id".into()];
    if reverse {
        downstream.left_keys.reverse();
    }
    downstream.right_keys.push("id".into());
    downstream.right_key_fields.push((
        "id".into(),
        DType::Primitive(PType::U32, Nullability::NonNullable),
    ));
    let mut join = Join::new(&downstream, context.memory())?;
    // The upstream U32 column and the downstream U64 key must share
    // numeric equality. The second row repeats a downstream key.
    let (keys, ids) = if reverse {
        ([9, 9, 11], [4, 4, 6])
    } else {
        ([4, 4, 6], [9, 9, 11])
    };
    join.build(input(&keys.map(Some), &ids), context, 3)?;
    join.finish_build(None, context)?;
    Ok(join.probe_runtime_filters(context)?.remove(0))
}

#[test]
fn paired_membership_matches_materialized_keys_in_consumer_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for reverse in [false, true] {
                let filter = composite(context, reverse)?;
                let binding = spec(Kind::Inner);
                let mut join = Join::new(&binding, context.memory())?;
                for ids in [&[1, 9, 9, 11, 22][..], &[7, 9, 11], &[14, 11, 99, 27]] {
                    join.build(input(&vec![Some(7); ids.len()], ids), context, 3)?;
                }
                join.finish_build(None, context)?;
                let probe = || input(&[Some(7), None, Some(7), Some(7)], &[4, 5, 6, 4]);
                let mut expected = Vec::new();
                join.consume(probe(), context, 64, &mut |out| {
                    let mask =
                        apply_membership_mask(&out, std::slice::from_ref(&filter), None, context)?
                            .into_mask();
                    expected.extend(
                        pairs(&out)
                            .into_iter()
                            .enumerate()
                            .filter_map(|(i, p)| mask.value(i).then_some(p)),
                    );
                    Ok(())
                })?;
                assert!(expected.len() < 20);
                assert_eq!(
                    expected
                        .iter()
                        .filter(|p| **p == (Some(4), Some(9)))
                        .count(),
                    6
                );
                assert_eq!(
                    expected
                        .iter()
                        .filter(|p| **p == (Some(6), Some(11)))
                        .count(),
                    3
                );
                join.restrict_pairs(&[filter], false, context)?;
                assert!(matches!(join.coverage, Some(Coverage::Paired(_))));
                let join = join.into_shared(&[], context)?;
                let keys = Batch::new(probe(), &binding.left_keys, context)?;
                let left = [4, 5, 6, 4];
                let right = [1, 9, 9, 11, 22, 7, 9, 11, 14, 11, 99, 27];
                for rows in [1, 4, 64] {
                    let mut positions = vec![];
                    join.match_positions(&keys, None, context, rows, &mut |parents, build| {
                        let BuildRows::Borrowed(Some(ids)) = build else {
                            panic!("paired join lost build positions")
                        };
                        positions.extend(
                            parents
                                .iter()
                                .zip(ids)
                                .map(|(&p, &at)| (Some(left[p]), Some(right[at]))),
                        );
                        Ok(())
                    })?;
                    assert_eq!(positions, expected);
                    #[cfg(debug_assertions)]
                    let observations =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let mut actual = vec![];
                    join.consume_shared(probe(), context, rows, &mut |out| {
                        actual.extend(pairs(&out));
                        Ok(())
                    })?;
                    assert_eq!(actual, expected);
                    #[cfg(debug_assertions)]
                    {
                        let counts = observations.finish();
                        assert_eq!(counts.join_output_rejections, 36 - expected.len() as u64);
                        assert_eq!(counts.join_build_ordinal_writes, expected.len() as u64);
                        assert_eq!(counts.join_probe_ordinal_writes, expected.len() as u64);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn later_restrictions_use_the_checked_frame_and_the_extra_pair_column() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = spec(Kind::Inner);
            let source = input(&[Some(7), Some(7), None, Some(8)], &[4, 6, 5, 4]);
            let ty = source.dtype().as_struct_fields_opt().unwrap();
            let fields = ["key", "id"].map(|name| (name.to_owned(), ty.field(name).unwrap()));
            let [key, id] = [0, 1].map(|column| Origin { source: 0, column });
            let keys = [key];
            let prior = [key, id];
            let fields_at_join = [
                id,
                Origin {
                    source: 2,
                    column: 1,
                },
            ];
            let frame = Frame::extend(None, &[1, 0, 2, 1, 3], Some(&[0; 5]), context)?;
            let batch = Batch::new(
                input(
                    &[Some(7), Some(7), None, Some(7), Some(8)],
                    &[6, 4, 5, 6, 4],
                ),
                &binding.left_keys,
                context,
            )?;
            for pair in [None, Some(false), Some(true)] {
                let mut join = Join::new(&binding, context.memory())?;
                for ids in [[9, 11, 9, 14], [13, 1, 11, 20]] {
                    join.build(input(&[Some(7); 4], &ids), context, 3)?;
                }
                join.finish_build(None, context)?;
                match pair {
                    Some(reverse) => {
                        join.restrict_pairs(&[composite(context, reverse)?], false, context)?;
                    }
                    None => join.restrict_output(&restriction(context)?, context)?,
                }
                assert!(!join.lends_unrestricted_positions());
                assert_eq!(join.paired_column(), pair.map(|_| 0));
                assert!(join.accepts_parent(&prior, &fields_at_join));
                assert!(!join.accepts_parent(&keys, &fields_at_join));
                assert!(!join.accepts_parent(&prior, &fields_at_join[..1]));
                let join = join.into_shared(&[], context)?;
                for flat in [false, true] {
                    let fact = Source::try_new(&fields, &std::iter::once(&source), context, |i| {
                        flat && i == 1
                    })?
                    .unwrap();
                    let mut input = Input::new(&fact, &[], &frame, &keys, context)?;
                    let proof = input.validate_after(None, &prior, &[id], None, context)?;
                    let views = input.bind_keys()?;
                    let positions = |n: usize, physical: bool| -> Result<Vec<(usize, usize)>> {
                        let mut result = Vec::new();
                        let mut emit = |parents: &[usize], rows: BuildRows<'_>| {
                            let BuildRows::Borrowed(Some(build)) = rows else {
                                panic!("covered inner join lost positions")
                            };
                            result.extend(parents.iter().copied().zip(build.iter().copied()));
                            Ok(())
                        };
                        if physical {
                            join.match_positions(&batch, None, context, n, &mut emit)?;
                        } else {
                            join.match_positions(
                                &views,
                                Some((proof, &fields_at_join)),
                                context,
                                n,
                                &mut emit,
                            )?;
                        }
                        Ok(result)
                    };
                    let expected = positions(64, true)?;
                    assert!(!expected.is_empty() && expected.len() < 24);
                    for n in [1, 3, 64] {
                        assert_eq!(positions(n, false)?, expected);
                    }
                    refuse_incomplete_proofs(
                        context,
                        &join,
                        &fact,
                        &source,
                        &frame,
                        &fields,
                        &fields_at_join,
                    )?;
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn refuse_incomplete_proofs(
    context: &NativeExecutionContext<'_>,
    join: &Join<'_>,
    fact: &Source,
    source: &ArrayRef,
    frame: &Frame<'_>,
    fields: &[(String, DType)],
    fields_at_join: &[Origin],
) -> Result<()> {
    let [key, id] = [0, 1].map(|column| Origin { source: 0, column });
    let keys = [key];
    let prior = [key, id];
    let mut matched = Input::new(fact, &[], frame, &keys, context)?;
    matched.validate_after(None, &prior, &[id], None, context)?;
    let views = matched.bind_keys()?;
    let incomplete = Input::new(fact, &[], frame, &keys, context)?.validate_after(
        None,
        &keys,
        &[],
        None,
        context,
    )?;
    let sibling = Frame::extend(None, &[0, 1, 2, 1, 3], Some(&[0; 5]), context)?;
    let other = Input::new(fact, &[], &sibling, &keys, context)?.validate_after(
        None,
        &prior,
        &[],
        None,
        context,
    )?;
    let foreign = Source::try_new(fields, &std::iter::once(source), context, |_| false)?.unwrap();
    let replaced = Input::new(&foreign, &[], frame, &keys, context)?.validate_after(
        None,
        &prior,
        &[],
        None,
        context,
    )?;
    for invalid in [None, Some(incomplete), Some(other), Some(replaced)] {
        let err = join
            .match_positions(
                &views,
                invalid.map(|p| (p, fields_at_join)),
                context,
                2,
                &mut |_, _| panic!("unproved positions escaped"),
            )
            .unwrap_err();
        assert!(err.to_string().contains("probe"), "{err}");
    }
    Ok(())
}

#[test]
fn pair_selection_requires_two_visible_sides_and_all_payload_proofs() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filters = [composite(context, false)?];
            let mut hidden = spec(Kind::Inner);
            hidden.retained = Some(vec![true, false]);
            let mut one_side = spec(Kind::Inner);
            one_side.columns[1].0 = Side::Left;
            let mut unsafe_hidden = spec(Kind::Inner);
            unsafe_hidden.columns.push((Side::Left, "u".into()));
            unsafe_hidden
                .fields
                .push(("untouched".into(), DType::Utf8(Nullability::NonNullable)));
            unsafe_hidden.retained = Some(vec![true, true, false]);
            for binding in [
                hidden,
                one_side,
                unsafe_hidden,
                spec(Kind::Left),
                spec(Kind::Right),
                spec(Kind::Full),
            ] {
                let mut join = Join::new(&binding, context.memory())?;
                join.build(input(&[Some(7)], &[11]), context, 1)?;
                assert!(join.restrict_pairs(&filters, true, context).is_err());
                join.finish_build(None, context)?;
                join.restrict_pairs(&filters, true, context)?;
                assert!(!matches!(join.coverage, Some(Coverage::Paired(_))));
            }
            let binding = spec(Kind::Inner);
            let mut join = Join::new(&binding, context.memory())?;
            join.build(input(&[Some(7); 512], &[11; 512]), context, 8)?;
            join.finish_build(None, context)?;
            let m = context.memory().snapshot();
            let held = context
                .memory()
                .reserve(m.limit_bytes - m.reserved_bytes - 1024)?;
            join.restrict_pairs(&filters, false, context)?;
            assert!(join.coverage.is_none());
            drop(held);
            join.restrict_pairs(&filters, false, context)?;
            assert!(matches!(join.coverage, Some(Coverage::Paired(_))));
            Ok(())
        })
        .unwrap();
}

#[test]
fn paired_membership_preserves_nulls_and_hidden_decimal_errors() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filters = [composite(context, false)?];
            let mut binding = spec(Kind::Inner);
            binding.fields[1].1 = DType::Primitive(PType::U32, Nullability::Nullable);
            binding.columns.push((Side::Right, "amount".into()));
            binding.retained = Some(vec![true, true, false]);
            for precision in [2, 9, 15] {
                let amount = parts_fixture(
                    if precision == 2 {
                        PrimitiveArray::from_iter([7_i8, 100]).into_array()
                    } else {
                        PrimitiveArray::from_iter([7_i32, i32::MAX]).into_array()
                    },
                    DecimalDType::new(precision, 0),
                );
                binding.fields.truncate(2);
                binding
                    .fields
                    .push(("amount".into(), amount.dtype().clone()));
                let rows = StructArray::try_new(
                    FieldNames::from(["key", "id", "amount"]),
                    vec![
                        PrimitiveArray::from_option_iter([Some(7_u64); 2]).into_array(),
                        PrimitiveArray::from_option_iter([Some(9_u32), None]).into_array(),
                        amount,
                    ],
                    2,
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array();
                let mut join = Join::new(&binding, context.memory())?;
                join.build(rows, context, 2)?;
                join.finish_build(None, context)?;
                join.restrict_pairs(&filters, false, context)?;
                assert_eq!(
                    matches!(join.coverage, Some(Coverage::Paired(_))),
                    precision == 15
                );
                let mut out = vec![];
                let result = join.consume(input(&[Some(7)], &[4]), context, 2, &mut |array| {
                    out.extend(pairs(&array));
                    Ok(())
                });
                if precision == 15 {
                    result?;
                    assert_eq!(out, [(Some(4), Some(9))]);
                } else {
                    let e = result.unwrap_err();
                    assert!(e.to_string().contains("precision"), "{e}");
                    assert_eq!(out, Vec::<Pair>::new());
                }
            }
            Ok(())
        })
        .unwrap();
}

pub(super) fn restriction(context: &NativeExecutionContext<'_>) -> Result<ProbeRuntimeFilter> {
    let mut downstream = spec(Kind::Inner);
    downstream.left_keys = vec!["id".into()];
    let mut join = Join::new(&downstream, context.memory())?;
    join.build(input(&[Some(11), None], &[8, 9]), context, 2)?;
    join.finish_build(None, context)?;
    let mut filters = join.probe_runtime_filters(context)?;
    assert_eq!(filters.len(), 1);
    Ok(filters.remove(0))
}

#[test]
fn output_filter_keeps_possible_positions_in_duplicate_order_across_batches() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let binding = spec(Kind::Inner);
            let mut join = Join::new(&binding, context.memory())?;
            let mut expected = vec![];
            let mut ordinals = vec![];
            for (block, start) in [0, 10, 0].into_iter().enumerate() {
                let ids: Vec<_> = (start..start + 8).chain([11]).collect();
                let right = input(&[Some(7); 9], &ids);
                let possible =
                    apply_membership_mask(&right, std::slice::from_ref(&filter), None, context)?
                        .into_mask();
                ordinals.extend(
                    (0..ids.len())
                        .filter(|&i| possible.value(i))
                        .map(|i| block * 9 + i),
                );
                expected.extend(
                    ids.into_iter()
                        .enumerate()
                        .filter_map(|(i, id)| possible.value(i).then_some(u64::from(id))),
                );
                join.build(right, context, 3)?;
            }
            assert!(expected.len() < 13);
            assert_eq!(expected.iter().filter(|&&v| v == 11).count(), 4);
            join.finish_build(None, context)?;
            join.restrict_output(&filter, context)?;
            assert!(matches!(join.coverage, Some(Coverage::Possible(_))));
            let join = join.into_shared(&[], context)?;
            let probe = Batch::new(
                input(&[Some(7), None, Some(7)], &[4, 5, 6]),
                &binding.left_keys,
                context,
            )?;
            for rows in [1, 4, 64] {
                let mut actual = Vec::new();
                join.match_positions(&probe, None, context, rows, &mut |parents, build| {
                    let BuildRows::Borrowed(Some(ids)) = build else {
                        panic!("expected physical build positions")
                    };
                    assert_ne!(parents.len(), 0);
                    actual.extend(parents.iter().copied().zip(ids.iter().copied()));
                    Ok(())
                })?;
                assert_eq!(
                    actual,
                    [0, 2]
                        .into_iter()
                        .flat_map(|p| ordinals.iter().map(move |&at| (p, at)))
                        .collect::<Vec<_>>()
                );
            }
            #[cfg(debug_assertions)]
            let counters = crate::local_primitives::native_relational_observation::Session::start();
            for rows in [1, 4, 64] {
                let mut got = vec![];
                join.consume_shared(
                    input(&[Some(7), None, Some(7)], &[4, 5, 6]),
                    context,
                    rows,
                    &mut |out| {
                        got.extend(pairs(&out));
                        Ok(())
                    },
                )?;
                assert_eq!(
                    got,
                    [4, 6]
                        .into_iter()
                        .flat_map(|id| expected.iter().map(move |&v| (Some(id), Some(v))))
                        .collect::<Vec<_>>()
                );
            }
            #[cfg(debug_assertions)]
            assert_eq!(
                counters.finish().join_output_rejections,
                6 * (27 - expected.len() as u64)
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn probe_text(valid: bool) -> ArrayRef {
    let second: &[u8] = if valid { b"ok" } else { b"\xff" };
    let binary = VarBinArray::from(vec![&b"ok"[..], second]);
    let slots = binary.slots().iter().cloned().collect();
    VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        2,
        binary.into_data(),
        slots,
    ))
    .unwrap()
    .into_array()
}

#[test]
fn output_filter_prunes_proven_duplicates_before_buffering_in_original_pages() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let mut binding = spec(Kind::Inner);
            binding.retained = Some(vec![false, true]);
            binding.fields[0].1 = DType::Utf8(Nullability::NonNullable);
            let mut join = Join::new(&binding, context.memory())?;
            let ids = (0..64)
                .map(|i| if i % 7 == 0 { 11 } else { i })
                .collect::<Vec<_>>();
            let right = input(&[Some(7); 64], &ids);
            let possible =
                apply_membership_mask(&right, std::slice::from_ref(&filter), None, context)?
                    .into_mask();
            assert!((1..32).contains(&possible.true_count()));
            join.build(right, context, 8)?;
            join.finish_build(None, context)?;
            join.restrict_output(&filter, context)?;
            for (valid, matches) in [(true, true), (false, false), (false, true)] {
                let text = probe_text(valid);
                let left = StructArray::try_new(
                    FieldNames::from(["key", "id"]),
                    vec![
                        PrimitiveArray::from_option_iter([Some(7_u64), matches.then_some(7)])
                            .into_array(),
                        text,
                    ],
                    2,
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array();
                let probe = Batch::new(left.clone(), &binding.left_keys, context)?;
                for size in [1, 5, 31, 257] {
                    let mut expected = Vec::new();
                    let all = (0..if matches { 2 } else { 1 })
                        .flat_map(|parent| (0..64).map(move |at| (parent, at)))
                        .collect::<Vec<_>>();
                    for page in all.chunks(size) {
                        let kept = page
                            .iter()
                            .copied()
                            .filter(|&(_, at)| possible.value(at))
                            .collect::<Vec<_>>();
                        if !kept.is_empty() {
                            expected.push(kept);
                        }
                    }
                    let before = context.memory().snapshot().reserved_bytes;
                    #[cfg(debug_assertions)]
                    let counts =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let mut pages = Vec::new();
                    let result =
                        join.match_positions(&probe, None, context, size, &mut |parents, build| {
                            let BuildRows::Borrowed(Some(ids)) = build else {
                                panic!("missing build positions")
                            };
                            pages.push(
                                parents
                                    .iter()
                                    .copied()
                                    .zip(ids.iter().copied())
                                    .collect::<Vec<_>>(),
                            );
                            Ok(())
                        });
                    if !valid && matches {
                        let error = result.unwrap_err();
                        assert!(error.to_string().contains("utf-8"), "{error}");
                        assert!(pages.iter().flatten().all(|&(p, _)| p == 0));
                    } else {
                        result?;
                        assert_eq!(pages, expected);
                    }
                    #[cfg(debug_assertions)]
                    assert_eq!(
                        counts.finish().join_position_writes_avoided,
                        if valid {
                            2 * (64 - possible.true_count() as u64)
                        } else {
                            0
                        }
                    );
                    assert_eq!(context.memory().snapshot().reserved_bytes, before);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn output_filter_validates_even_the_rejected_hidden_text() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let mut binding = spec(Kind::Inner);
            binding.retained = Some(vec![false, true]);
            binding.fields[0].1 = DType::Utf8(Nullability::NonNullable);
            let mut join = Join::new(&binding, context.memory())?;
            let ids: Vec<u32> = (0..32).collect();
            let right = input(&(0..32).map(Some).collect::<Vec<_>>(), &ids);
            let possible =
                apply_membership_mask(&right, std::slice::from_ref(&filter), None, context)?
                    .into_mask();
            let missing = (0..32).find(|&i| !possible.value(i)).unwrap();
            let mut reference = Join::new(&binding, context.memory())?;
            reference.build(right.clone(), context, 32)?;
            join.build(right, context, 32)?;
            join.finish_build(None, context)?;
            join.restrict_output(&filter, context)?;
            assert!(matches!(join.coverage, Some(Coverage::Possible(_))));
            let text = probe_text(false);
            let left = StructArray::try_new(
                FieldNames::from(["key", "id"]),
                vec![
                    PrimitiveArray::from_option_iter([Some(11_u64), Some(missing as u64)])
                        .into_array(),
                    text,
                ],
                2,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let original = reference
                .consume(left.clone(), context, 8, &mut |_| {
                    panic!("invalid reference input was emitted")
                })
                .unwrap_err();
            let probe = Batch::new(left.clone(), &binding.left_keys, context)?;
            let direct = join
                .match_positions(&probe, None, context, 8, &mut |_, _| {
                    panic!("an unchecked match escaped")
                })
                .unwrap_err();
            assert_eq!(direct.to_string(), original.to_string());
            let error = join
                .consume(left, context, 8, &mut |_| {
                    panic!("invalid input was emitted")
                })
                .unwrap_err();
            assert!(original.to_string().contains("utf-8"), "{original}");
            assert_eq!(error.to_string(), original.to_string());
            Ok(())
        })
        .unwrap();
}

#[test]
fn output_filter_declines_preserving_joins_and_dense_domains() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            for kind in [Kind::Left, Kind::Right, Kind::Full, Kind::Inner] {
                let binding = spec(kind);
                let mut join = Join::new(&binding, context.memory())?;
                let ids = if kind == Kind::Inner {
                    [11; 4]
                } else {
                    [1, 2, 3, 11]
                };
                join.build(input(&[Some(1); 4], &ids), context, 4)?;
                join.finish_build(None, context)?;
                join.restrict_output(&filter, context)?;
                assert!(!matches!(join.coverage, Some(Coverage::Possible(_))));
                assert_eq!(
                    matches!(join.coverage, Some(Coverage::Matched(_))),
                    matches!(kind, Kind::Right | Kind::Full)
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn cancelled_output_filter_never_publishes_a_partial_selection() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.memory().clone();
    let result = session.with_native_execution_context(&token, |context| {
        let filter = restriction(context)?;
        let binding = spec(Kind::Inner);
        let mut join = Join::new(&binding, context.memory())?;
        join.build(input(&[Some(1); 4], &[1, 2, 11, 3]), context, 4)?;
        join.finish_build(None, context)?;
        token.cancel();
        let result = join.restrict_output(&filter, context);
        assert!(join.coverage.is_none());
        result
    });
    assert!(result.is_err());
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn output_filter_checks_dictionary_codes_and_precision_on_discarded_matches() {
    use vortex::array::arrays::DictArray;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let ids: Vec<u32> = (0..32).collect();
            let right = input(&(0..32).map(Some).collect::<Vec<_>>(), &ids);
            let possible =
                apply_membership_mask(&right, std::slice::from_ref(&filter), None, context)?
                    .into_mask();
            let missing = (0..32).find(|&i| !possible.value(i)).unwrap() as u64;
            for precision in [2, 9, 15] {
                let parts = parts_fixture(
                    if precision == 2 {
                        PrimitiveArray::from_iter([11_i8, 100]).into_array()
                    } else {
                        PrimitiveArray::from_iter([11_i32, i32::MAX]).into_array()
                    },
                    DecimalDType::new(precision, 0),
                );
                let amount = DictArray::try_new(
                    PrimitiveArray::from_iter([0_u16, 1, 0]).into_array(),
                    parts,
                )
                .unwrap()
                .into_array();
                let mut binding = spec(Kind::Inner);
                binding.columns.push((Side::Left, "amount".into()));
                binding
                    .fields
                    .push(("hidden".into(), amount.dtype().clone()));
                binding.retained = Some(vec![true, true, false]);
                let left = StructArray::try_new(
                    FieldNames::from(["key", "id", "amount"]),
                    vec![
                        PrimitiveArray::from_option_iter([Some(11_u64), Some(missing), Some(11)])
                            .into_array(),
                        PrimitiveArray::from_iter([4_u32, 5, 6]).into_array(),
                        amount,
                    ],
                    3,
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array();
                let mut join = Join::new(&binding, context.memory())?;
                join.build(right.clone(), context, 32)?;
                join.finish_build(None, context)?;
                join.restrict_output(&filter, context)?;
                assert!(matches!(join.coverage, Some(Coverage::Possible(_))));
                #[cfg(debug_assertions)]
                let counters =
                    crate::local_primitives::native_relational_observation::Session::start();
                let mut out = Vec::new();
                let result = join.consume(left.clone(), context, 8, &mut |array| {
                    out.extend(pairs(&array));
                    Ok(())
                });
                #[cfg(debug_assertions)]
                let work = counters.finish();
                if precision == 15 {
                    result?;
                    assert_eq!(out, [(Some(4), Some(11)), (Some(6), Some(11))]);
                    #[cfg(debug_assertions)]
                    {
                        assert_eq!(work.join_output_rejections, 1);
                        assert!(work.decimal_width_proved_rows >= 3);
                    }
                } else {
                    let mut original = Join::new(&binding, context.memory())?;
                    original.build(right.clone(), context, 32)?;
                    let control = original
                        .consume(left, context, 8, &mut |_| panic!("invalid decimal emitted"))
                        .unwrap_err();
                    assert!(control.to_string().contains("precision"), "{control}");
                    assert_eq!(result.unwrap_err().to_string(), control.to_string());
                    assert_eq!(out, Vec::<Pair>::new());
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn coefficient_proof_requires_the_entire_physical_domain_to_fit() {
    let make = |precision| {
        parts_fixture(
            PrimitiveArray::from_iter([i32::MIN, 0, i32::MAX]).into_array(),
            DecimalDType::new(precision, 2),
        )
    };
    assert!(native_payload::narrow_coefficients(&make(15)));
    assert!(native_payload::narrow_coefficients(&make(10)));
    assert!(!native_payload::narrow_coefficients(&make(9)));
    // Tightly clustered values do not establish a width proof for i64 storage.
    let canonical = parts_fixture(
        PrimitiveArray::from_iter([0_i64, 1, 2]).into_array(),
        DecimalDType::new(15, 2),
    );
    assert!(!native_payload::narrow_coefficients(&canonical));
    let nullable = parts_fixture(
        PrimitiveArray::from_option_iter([Some(1_i32), None]).into_array(),
        DecimalDType::new(15, 2),
    );
    assert!(!native_payload::narrow_coefficients(&nullable));
}

#[test]
fn build_proof_preserves_hidden_text_errors_only_on_real_matches() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let filter = restriction(context)?;
            let mut binding = spec(Kind::Inner);
            binding
                .fields
                .push(("unused".to_owned(), DType::Utf8(Nullability::NonNullable)));
            binding.columns.push((Side::Right, "hidden".into()));
            binding.retained = Some(vec![true, true, false]);
            for invalid in [false, true] {
                let binary = VarBinArray::from(vec![
                    &b"ok"[..],
                    if invalid { &b"\xff"[..] } else { &b"ok"[..] },
                ]);
                let slots = binary.slots().iter().cloned().collect();
                let text = VarBinArray::try_from_parts(ArrayParts::new(
                    VarBin,
                    DType::Utf8(Nullability::NonNullable),
                    2,
                    binary.into_data(),
                    slots,
                ))
                .unwrap()
                .into_array();
                let right = StructArray::try_new(
                    FieldNames::from(["key", "id", "hidden"]),
                    vec![
                        PrimitiveArray::from_option_iter([Some(1_u64), Some(2)]).into_array(),
                        PrimitiveArray::from_iter([11_u32, 2]).into_array(),
                        text,
                    ],
                    2,
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array();
                let mut join = Join::new(&binding, context.memory())?;
                join.build(right.clone(), context, 8)?;
                join.finish_build(None, context)?;
                join.restrict_output(&filter, context)?;
                assert_eq!(
                    matches!(join.coverage, Some(Coverage::Possible(_))),
                    !invalid
                );
                let mut out = Vec::new();
                join.consume(input(&[Some(1)], &[4]), context, 8, &mut |page| {
                    out.extend(pairs(&page));
                    Ok(())
                })?;
                assert_eq!(out, [(Some(4), Some(11))]);
                let result = join.consume(input(&[Some(2)], &[5]), context, 8, &mut |_| {
                    panic!("discarded or invalid row emitted")
                });
                if invalid {
                    let mut reference = Join::new(&binding, context.memory())?;
                    reference.build(right, context, 8)?;
                    let error = reference
                        .consume(input(&[Some(2)], &[5]), context, 8, &mut |_| {
                            panic!("invalid value emitted")
                        })
                        .unwrap_err();
                    assert!(error.to_string().contains("utf-8"), "{error}");
                    assert_eq!(result.unwrap_err().to_string(), error.to_string());
                } else {
                    result?;
                }
            }
            Ok(())
        })
        .unwrap();
}
