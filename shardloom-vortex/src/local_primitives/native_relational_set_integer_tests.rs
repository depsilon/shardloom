//! Integer domains must preserve first-seen order, even after an outlier.
use super::{inline_cache_tests::record, *};
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _,
    arrays::PrimitiveArray,
    dtype::{Nullability, PType},
};

fn keys(rows: impl IntoIterator<Item = Option<i64>>) -> ArrayRef {
    record(vec![
        PrimitiveArray::from_option_iter(rows.into_iter()).into_array(),
    ])
}

#[cfg(debug_assertions)]
#[test]
fn integer_membership_handles_new_and_repeated_groups_without_hashing_a_second_batch() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut set = RowSet::new(&fields, &names, ctx.memory())?;
            let first = keys((0..4096).map(|row| Some(row * 2 - 4096)).chain([None]));
            let ordinals = set.intern_batch(first, ctx, 257)?;
            assert!(ordinals.values.into_iter().eq(0..4097));
            let next = keys(
                (0..8192)
                    .map(|row| Some(row - 4096))
                    .chain([None, Some(-4096)]),
            );
            let observed = Session::start();
            let groups = set.intern_batch(next, ctx, 521)?;
            let counts = observed.finish();
            let expected = (0..8192)
                .map(|i| i / 2 + if i % 2 == 0 { 0 } else { 4097 })
                .chain([4096, 0]);
            assert!(groups.values.into_iter().eq(expected));
            assert_eq!(set.rows(), 8193);
            assert_eq!(counts.row_index_lookups, 0);
            assert_eq!(counts.row_index_rehash_entries, 0);
            assert_eq!(counts.key_exact_lookups, 0);
            let late = keys([
                Some(i64::MAX),
                None,
                Some(-4095),
                Some(i64::MIN),
                Some(i64::MAX),
            ]);
            assert_eq!(
                set.intern_batch(late, ctx, 2)?.values,
                [8193, 4096, 4097, 8194, 8193]
            );
            assert_eq!(set.rows(), 8195);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn bound_directory_inputs_serve_both_sides_with_different_minima_and_holes() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".into(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut members = RowSet::new(&fields, &names, ctx.memory())?;
            members.intern_batch(keys((0..2048).map(|i| Some(i * 2)).chain([None])), ctx, 277)?;
            members.intern_batch(keys([None, Some(0)]), ctx, 277)?;
            assert!(matches!(members.index, Index::Direct(_)));
            for want in [true, false] {
                let mut target = RowSet::new(&fields, &names, ctx.memory())?;
                target.intern_batch(keys((-1024..0).map(Some).chain([Some(4095)])), ctx, 377)?;
                target.intern_batch(keys([Some(-1)]), ctx, 377)?;
                assert!(matches!(target.index, Index::Direct(_)));
                let rows = (0..4096).map(Some).chain([None]);
                let query = keys(rows.clone().chain(rows));
                let mut emitted = Vec::new();
                #[cfg(debug_assertions)]
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let inserted = target.insert_batch(
                    query,
                    Some((&members, want)),
                    ctx,
                    101,
                    Some(&mut |array| {
                        emitted.push(array);
                        Ok(())
                    }),
                )?;
                #[cfg(debug_assertions)]
                {
                    let work = observed.finish();
                    assert_eq!(work.integer_directory_bindings, 1);
                    assert_eq!(work.integer_directory_input_rows, 8194);
                    assert_eq!(work.row_index_lookups, 0);
                }
                let selected = (0..4095).filter(|i| (i % 2 == 0) == want).map(Some);
                let expected = Batch::new(keys(selected.chain(want.then_some(None))), &names, ctx)?;
                assert_eq!(inserted, expected.len() as u64);
                let mut ordinal = 0;
                for array in emitted {
                    let actual = Batch::new(array, &names, ctx)?;
                    for row in 0..actual.len() {
                        assert!(actual.equal(row, &expected, ordinal, true)?);
                        ordinal += 1;
                    }
                }
                assert_eq!(ordinal, expected.len());
                assert_eq!(target.rows(), 1025 + ordinal);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn bound_directory_inputs_keep_all_physical_integer_widths_and_sliced_validity() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            const N: usize = 33 * 65;
            let names = ["k0".to_owned(), "k1".to_owned()];
            macro_rules! verify {
                ($t:ty, $ptype:ident) => {{
                    let fields = [
                        (
                            "k0".into(),
                            DType::Primitive(PType::$ptype, Nullability::Nullable),
                        ),
                        (
                            "k1".into(),
                            DType::Primitive(PType::I16, Nullability::Nullable),
                        ),
                    ];
                    let batch = |reverse: bool| {
                        let rows = (0..N + 7).map(|i| {
                            let j = i.saturating_sub(7);
                            if reverse { N - 1 - j } else { j }
                        });
                        let first = PrimitiveArray::from_option_iter(rows.clone().map(|row| {
                            (row / 65 != 32).then(|| <$t>::MAX - <$t>::try_from(row / 65).unwrap())
                        }))
                        .into_array();
                        let second = PrimitiveArray::from_option_iter(rows.map(|row| {
                            (row % 65 != 64).then(|| i16::MIN + i16::try_from(row % 65).unwrap())
                        }))
                        .into_array();
                        record(vec![
                            first.slice(7..N + 7).unwrap(),
                            second.slice(7..N + 7).unwrap(),
                        ])
                    };
                    let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                    assert!(
                        set.intern_batch(batch(false), ctx, 231)?
                            .values
                            .into_iter()
                            .eq(0..N)
                    );
                    assert!(
                        set.intern_batch(batch(true), ctx, 231)?
                            .values
                            .into_iter()
                            .eq((0..N).rev())
                    );
                    assert_eq!(set.rows(), N);
                    assert!(matches!(set.index, Index::Direct(_)));
                }};
            }
            verify!(i8, I8);
            verify!(u8, U8);
            verify!(i16, I16);
            verify!(u16, U16);
            verify!(i32, I32);
            verify!(u32, U32);
            verify!(i64, I64);
            verify!(u64, U64);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn source_group_directory_requires_a_large_distinct_sample_and_survives_an_outlier() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for (rows, groups, expected) in [
                (1023, 1023, false),
                (1024, 1024, true),
                (2048, 1791, false),
                (2048, 1792, true),
                (2048, 2048, true),
            ] {
                let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                let first =
                    keys((0..rows).map(|i| {
                        (i % groups != 0).then_some(i64::try_from(i % groups).unwrap() * 64)
                    }));
                let mapping = set.intern_batch(first.clone(), ctx, 257)?;
                assert!(mapping.values.into_iter().eq((0..rows).map(|i| i % groups)));
                assert_eq!(set.rows(), groups);
                assert!(matches!(set.index, Index::Hash { .. }));
                set.review_count_sample(rows, 65_536, ctx)?;
                assert!(matches!(set.index, Index::Hash { .. }));
                let again = set.intern_batch(first, ctx, 257)?;
                assert!(again.values.into_iter().eq((0..rows).map(|i| i % groups)));
                assert_eq!(matches!(set.index, Index::Direct(_)), expected);
                let late = keys([
                    Some(i64::MIN),
                    None,
                    Some(64),
                    Some(i64::MIN),
                    Some(i64::MAX),
                ]);
                assert_eq!(
                    set.intern_batch(late, ctx, 2)?.values,
                    [groups, 0, 1, groups, groups + 1]
                );
                assert!(matches!(set.index, Index::Hash { .. }));
                assert_eq!(set.rows(), groups + 2);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn source_group_directory_keeps_the_hash_table_on_pressure_and_cancellation() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    let error = session
        .with_native_execution_context(&token, |ctx| {
            let mut set = RowSet::new(&fields, &names, ctx.memory())?;
            let data = keys((0..2048).map(|row| Some(row * 64)));
            set.intern_batch(data.clone(), ctx, 257)?;
            let batch = Batch::new(data, &names, ctx)?;
            let before = ctx.memory().snapshot();
            let hold = ctx
                .memory()
                .reserve(before.limit_bytes - before.reserved_bytes - 4096)?;
            set.review_count_sample(2048, 65_536, ctx)?;
            assert!(set.index.prepare(&set.table, Some(&batch), ctx)?.is_none());
            drop(hold);
            assert!(matches!(set.index, Index::Hash { .. }));
            assert!(set.contains(&batch, 1567, ctx)?);
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            token.cancel();
            let result = set.review_count_sample(2048, 65_536, ctx);
            assert!(matches!(set.index, Index::Hash { .. }));
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            result
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn pair_fields() -> [(String, DType); 2] {
    [
        (
            "k0".into(),
            DType::Primitive(PType::I64, Nullability::Nullable),
        ),
        (
            "k1".into(),
            DType::Primitive(PType::U64, Nullability::Nullable),
        ),
    ]
}

type Pair = (Option<i64>, Option<u64>);

fn pair_batch(values: &[Pair]) -> ArrayRef {
    record(vec![
        PrimitiveArray::from_option_iter(values.iter().map(|v| v.0)).into_array(),
        PrimitiveArray::from_option_iter(values.iter().map(|v| v.1)).into_array(),
    ])
}

fn pairs() -> Vec<Pair> {
    (0..=32)
        .flat_map(|a| {
            (0..=64).map(move |b| {
                (
                    (a < 32).then_some(i64::MIN + a),
                    (b < 64).then_some(u64::MAX - b),
                )
            })
        })
        .collect()
}

// An outlier after the sample misses the cache but must survive a change
// of frame. Neither the source nor an earlier frame owns the group ID.
#[test]
fn joined_integer_pairs_keep_first_seen_groups_when_late_keys_miss_the_sample() {
    use crate::local_primitives::native_relational_matches::{Frame, Input, Origin, Source};
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let fields = pair_fields();
    let names = ["k0".to_owned(), "k1".to_owned()];
    let origins = [
        Origin {
            source: 0,
            column: 0,
        },
        Origin {
            source: 1,
            column: 1,
        },
    ];
    let rows = [
        (Some(i64::MIN), Some(u64::MAX)),
        (Some(i64::MIN + 2), None),
        (None, Some(u64::MAX - 1)),
        (Some(i64::MIN + 1), Some(u64::MAX - 2)),
        (Some(i64::MAX), Some(0)),
    ];
    for selected in [false, true] {
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let parts = [pair_batch(&rows[..2]), pair_batch(&rows[2..])];
                let make = |selected| {
                    Source::try_new(&fields, &parts.iter(), ctx, |_| selected).map(Option::unwrap)
                };
                let fact = make(selected)?;
                let dims = [make(false)?];
                let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                let mut seen = Vec::new();
                let mut ingest = |left: &[usize], right: &[usize]| -> Result<()> {
                    let frame = Frame::extend(None, left, Some(right), ctx)?;
                    let mut input = Input::new(&fact, &dims, &frame, &origins, ctx)?;
                    input.validate(&origins, &[], None, ctx)?;
                    let map = set.intern_rows(&input.bind_keys()?, ctx, 3)?;
                    assert_eq!(map.values.len(), left.len());
                    for ((&a, &b), group) in left.iter().zip(right).zip(map.values) {
                        let key = (rows[a].0, rows[b].1);
                        let expected =
                            seen.iter().position(|old| old == &key).unwrap_or_else(|| {
                                seen.push(key);
                                seen.len() - 1
                            });
                        assert_eq!(group, expected);
                    }
                    assert_eq!(set.rows(), seen.len());
                    Ok(())
                };
                let mut a = (0..2049).map(|i| (i * 3) % 4).collect::<Vec<_>>();
                let mut b = (0..2049).map(|i| (i / 4 + 1) % 4).collect::<Vec<_>>();
                // A late key in either coordinate, in both or repeated. For
                // the second frame they trade places and are still misses.
                a.extend([4, 1, 4, 4]);
                b.extend([4, 4, 1, 4]);
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                ingest(&a, &b)?;
                ingest(&b, &a)?;
                #[cfg(debug_assertions)]
                {
                    let counts = work.finish();
                    assert_eq!(counts.integer_directory_builds, 0);
                    assert_eq!(counts.key_cache_batches, 2);
                    // The second frame borrows no old rows. Only the same
                    // 16 exact coordinates and their group IDs survive.
                    assert_eq!(counts.key_cache_slots, 4 * 4);
                    assert_eq!(counts.key_inline_cache_batches, 0);
                    assert_eq!(counts.key_exact_lookups, 16 + 2 * 4);
                    assert_eq!(counts.key_cache_hits, 2 * 2049 - 16);
                }
                ingest(&[4, 1, 4], &[4, 4, 1])?;
                ingest(&a, &b)?;
                assert!(matches!(set.index, Index::Hash { .. }));
                assert_eq!(set.rows(), 19);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn matched_group_offsets_follow_the_new_owners_and_drop_a_displaced_domain() {
    use crate::local_primitives::native_relational_matches::{Frame, Input, Origin, Source};
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let fields = pair_fields();
    let names = ["k0".to_owned(), "k1".to_owned()];
    let keys = [
        Origin {
            source: 0,
            column: 0,
        },
        Origin {
            source: 1,
            column: 1,
        },
    ];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut groups = RowSet::new(&fields, &names, ctx.memory())?;
            let mut seen = Vec::new();
            let left = (0..4099).map(|i| (i + 1) % 4).collect::<Vec<_>>();
            let right = (0..4099).map(|i| (i / 4 + 1) % 4).collect::<Vec<_>>();
            let mut apply = |groups: &mut RowSet<'_>, values: [Pair; 4]| -> Result<()> {
                let page = pair_batch(&values);
                let source = || {
                    Source::try_new(&fields, &std::iter::once(&page), ctx, |_| false)
                        .map(Option::unwrap)
                };
                let fact = source()?;
                let dims = [source()?];
                let frame = Frame::extend(None, &left, Some(&right), ctx)?;
                let mut input = Input::new(&fact, &dims, &frame, &keys, ctx)?;
                input.validate(&keys, &[], None, ctx)?;
                let result = groups.intern_rows(&input.bind_keys()?, ctx, 11)?;
                assert_eq!(result.values.len(), left.len());
                for ((&a, &b), group) in left.iter().zip(&right).zip(result.values) {
                    let key = (values[a].0, values[b].1);
                    let expected = seen.iter().position(|v| v == &key).unwrap_or_else(|| {
                        seen.push(key);
                        seen.len() - 1
                    });
                    assert_eq!(group, expected);
                }
                Ok(())
            };
            let mut original = [
                (None, None),
                (Some(-3), Some(7)),
                (Some(-2), Some(9)),
                (Some(-1), Some(8)),
            ];
            apply(&mut groups, original)?;
            assert!(matches!(&groups.epoch_domain, Some(Domain::Matched(_))));
            original.rotate_left(1);
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            apply(&mut groups, original)?;
            #[cfg(debug_assertions)]
            {
                let counts = work.finish();
                assert_eq!(counts.key_exact_lookups, 0);
                assert_eq!(counts.key_cache_slots, 0);
                assert_eq!(counts.key_cache_hits, 4099);
            }
            // Exactly one below each minimum must miss instead of aliasing NULL.
            original[0] = (Some(-4), Some(6));
            apply(&mut groups, original)?;
            assert_eq!(groups.rows(), 23);
            let new_values = std::array::from_fn(|i| {
                (
                    Some(i64::MAX - i64::try_from(i).unwrap()),
                    Some(u64::MAX - i as u64),
                )
            });
            apply(&mut groups, new_values)?;
            assert!(groups.epoch_domain.is_none());
            apply(&mut groups, new_values)?;
            assert!(matches!(&groups.epoch_domain, Some(Domain::Matched(_))));
            assert_eq!(groups.rows(), 39);
            let current = ctx.memory().snapshot().reserved_bytes;
            groups.release_transient_caches();
            assert!(ctx.memory().snapshot().reserved_bytes < current);
            apply(&mut groups, new_values)?;
            assert_eq!(groups.rows(), 39);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn matched_group_offsets_yield_their_lease_under_pressure_and_cancellation() {
    use crate::local_primitives::{
        native_relational_keys::KeyView,
        native_relational_matches::{Frame, Input, Origin, Source},
    };
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let outcome = session.with_native_execution_context(&token, |ctx| {
        let names = ["k0".to_owned(), "k1".to_owned()];
        let fields = pair_fields();
        let values = (0..2049)
            .map(|row| (Some(row % 5), Some(7)))
            .collect::<Vec<_>>();
        let batch = Batch::new(pair_batch(&values), &names, ctx)?;
        let mut set = RowSet::new(&fields, &names, ctx.memory())?;
        // Build a checked match mapping on the same owner, then put the
        // entire free budget under a competing reader before the next bind.
        let origins = [0, 1].map(|column| Origin { source: 0, column });
        let source =
            Source::try_new(&fields, &std::iter::once(&batch.array), ctx, |_| false)?.unwrap();
        let positions = (0..values.len()).collect::<Vec<_>>();
        let frame = Frame::extend(None, &positions, None, ctx)?;
        let mut input = Input::new(&source, &[], &frame, &origins, ctx)?;
        input.validate(&origins, &[], None, ctx)?;
        let keys = input.bind_keys()?;
        let take = |set: &mut RowSet<'_>| -> Result<_> {
            let ids = set.intern_rows(&keys, ctx, 128)?;
            assert!(
                ids.values
                    .into_iter()
                    .eq((0..values.len()).map(|row| row % 5))
            );
            let Some(Domain::Matched(saved)) = set.epoch_domain.take() else {
                panic!("expected an admitted integer pair");
            };
            Ok(saved)
        };
        let bind = |slots: IntegerGroups| {
            slots.bind(
                KeyView::Direct(batch.key(0)?),
                KeyView::Direct(batch.key(1)?),
                ctx,
            )
        };
        let first = take(&mut set)?;
        let used = ctx.memory().snapshot();
        let reader = ctx
            .memory()
            .reserve(used.limit_bytes - used.reserved_bytes)?;
        assert!(bind(first)?.is_none());
        drop(reader);
        assert!(ctx.memory().snapshot().reserved_bytes < used.reserved_bytes);
        let next = take(&mut set)?;
        token.cancel();
        bind(next).map(|_| ())
    });
    assert!(matches!(
        outcome,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn exact_pair_membership_preserves_nulls_extremes_and_set_publication() {
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let fields = pair_fields();
    let names = ["k0".to_owned(), "k1".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let data = pairs();
            let mut member = RowSet::new(&fields, &names, ctx.memory())?;
            for chunk in data.chunks(1277) {
                member.insert_batch(pair_batch(chunk), None, ctx, 131, None)?;
            }
            assert!(matches!(member.index, Index::Direct(_)));
            assert_eq!(member.rows(), data.len());
            let absent = [(Some(i64::MAX), None), (None, Some(0)), (Some(0), Some(0))];
            let query = data
                .iter()
                .rev()
                .chain(&absent)
                .chain(&data)
                .chain(&absent)
                .copied()
                .collect::<Vec<_>>();
            for want in [true, false] {
                let mut output = RowSet::new(&fields, &names, ctx.memory())?;
                let mut retained = Vec::new();
                for chunk in query.chunks(343) {
                    output.insert_batch(
                        pair_batch(chunk),
                        Some((&member, want)),
                        ctx,
                        71,
                        Some(&mut |array| {
                            retained.push(array);
                            Ok(())
                        }),
                    )?;
                }
                let expected = if want {
                    data.iter().rev().copied().collect()
                } else {
                    absent.to_vec()
                };
                let expected = Batch::new(pair_batch(&expected), &names, ctx)?;
                let mut ordinal = 0;
                for array in retained {
                    let actual = Batch::new(array, &names, ctx)?;
                    for row in 0..actual.len() {
                        assert!(actual.equal(row, &expected, ordinal, true)?);
                        ordinal += 1;
                    }
                }
                assert_eq!(ordinal, expected.len());
                assert_eq!(output.rows(), ordinal);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn direct_partial_keys_merge_into_both_representations_in_first_seen_order() {
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let fields = pair_fields();
    let names = ["k0".to_owned(), "k1".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let data = pairs();
            let make = || RowSet::new(&fields, &names, ctx.memory());
            let mut partial = make()?;
            for chunk in data.chunks(1100) {
                partial.intern_batch(pair_batch(chunk), ctx, 53)?;
            }
            assert!(matches!(partial.index, Index::Direct(_)));
            for sparse in [true, false] {
                let mut target = make()?;
                let mut first: Vec<_> = data.iter().step_by(2).rev().copied().collect();
                if sparse {
                    first.push((Some(i64::MAX), Some(0)));
                }
                target.intern_batch(pair_batch(&first), ctx, 73)?;
                let mut mapped = ReservedVec::new(ctx.memory())?;
                for batch in partial.indexed_batches()? {
                    target.intern_merged_batch(batch, ctx, 37, Some(&mut mapped))?;
                }
                let seen = data.len().div_ceil(2);
                let expected = (0..data.len()).map(|row| {
                    if row % 2 == 0 {
                        seen - 1 - row / 2
                    } else {
                        first.len() + row / 2
                    }
                });
                assert!(mapped.values.into_iter().eq(expected));
                assert_eq!(target.rows(), data.len() + usize::from(sparse));
                assert_eq!(matches!(target.index, Index::Direct(_)), !sparse);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn integer_index_changes_preserve_the_old_owner_on_decline_denial_and_cancellation() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    let error = session
        .with_native_execution_context(&token, |ctx| {
            let memory = ctx.memory();
            let mut set = RowSet::new(&fields, &names, memory)?;
            let data = keys((0..2048).map(Some));
            set.intern_batch(data.clone(), ctx, 256)?;
            let batch = Batch::new(data.clone(), &names, ctx)?;
            let pressure = |bytes| {
                let value = memory.snapshot();
                memory.reserve(value.limit_bytes - value.reserved_bytes - bytes)
            };
            let before = memory.snapshot();
            let hold = pressure(1024)?;
            assert!(set.index.prepare(&set.table, Some(&batch), ctx)?.is_none());
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            drop(hold);
            assert!(matches!(set.index, Index::Hash { .. }));
            set.intern_batch(keys((2048..4096).map(Some)), ctx, 241)?;
            set.intern_batch(data, ctx, 163)?;
            assert!(matches!(set.index, Index::Direct(_)));
            let away = Batch::new(keys([Some(i64::MIN)]), &names, ctx)?;
            let before = memory.snapshot().reserved_bytes;
            let hold = pressure(512)?;
            assert!(set.index.prepare(&set.table, Some(&away), ctx).is_err());
            drop(hold);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            assert!(matches!(set.index, Index::Direct(_)));
            assert!(set.contains(&batch, 123, ctx)?);
            assert!(!set.contains(&away, 0, ctx)?);
            token.cancel();
            let cancelled = set.index.prepare(&set.table, Some(&away), ctx);
            assert!(matches!(&cancelled, Err(e) if e.to_string().contains("cancel")));
            assert_eq!(memory.snapshot().reserved_bytes, before);
            assert!(matches!(set.index, Index::Direct(_)));
            cancelled.map(drop)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn ordered_group_ranges_reconcile_split_keys_without_a_row_index() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for sign in [-1_i64, 1] {
                let mut target = RowSet::new(&fields, &names, ctx.memory())?;
                let mut other = RowSet::new(&fields, &names, ctx.memory())?;
                let observed = Session::start();
                let key = |i: usize| Some((i64::try_from(i).unwrap() / 4 - 2048) * sign);
                let split = 8_193;
                let n = 16_384;
                for (set, start, end) in [(&mut target, 0, split), (&mut other, split, n)] {
                    for i in (start..end).step_by(1025) {
                        let rows = i..end.min(i + 1025);
                        let ordinals = set.intern_batch(keys(rows.clone().map(key)), ctx, 113)?;
                        assert!(
                            ordinals
                                .values
                                .into_iter()
                                .eq(rows.map(|row| row / 4 - start / 4))
                        );
                    }
                }
                let mut merged = ReservedVec::new(ctx.memory())?;
                for batch in other.indexed_batches()? {
                    target.intern_merged_batch(batch, ctx, 73, Some(&mut merged))?;
                }
                assert!(merged.values.into_iter().eq(split / 4..n / 4));
                assert_eq!(target.rows(), n / 4);
                let counts = observed.finish();
                assert_eq!(counts.key_exact_lookups, 0);
                assert_eq!(counts.integer_directory_builds, 0);
                assert_eq!(counts.row_index_lookups, 0);
                let probe = Batch::for_membership(
                    keys([key(0), key(split), key(n - 1), key(n), None]),
                    &names,
                    ctx,
                )?;
                for i in 0..5 {
                    assert_eq!(target.contains(&probe, i, ctx)?, i < 3);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_group_ranges_reindex_the_published_prefix_once_on_change() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for sign in [1_i64, -1] {
                for tail in [
                    vec![
                        Some(2047 * sign),
                        Some(2055 * sign),
                        Some(11 * sign),
                        Some(2056 * sign),
                    ],
                    vec![Some(2048 * sign), None, Some(17 * sign), None],
                    vec![Some(2048 * sign), Some(i64::MIN), Some(i64::MAX), Some(0)],
                ] {
                    let mut set = RowSet::new(&fields, &names, ctx.memory())?;
                    let mut expected = std::collections::HashMap::new();
                    let first = (0_i64..8192)
                        .map(|i| Some(sign * (i / 4)))
                        .collect::<Vec<_>>();
                    for (position, input) in
                        [first, tail, vec![Some(sign), Some(0), None, Some(i64::MAX)]]
                            .into_iter()
                            .enumerate()
                    {
                        let reference = input
                            .iter()
                            .map(|&key| {
                                let new = expected.len();
                                *expected.entry(key).or_insert(new)
                            })
                            .collect::<Vec<_>>();
                        let result = set.intern_batch(keys(input), ctx, 31)?;
                        assert_eq!(result.values, reference);
                        assert_eq!(set.rows(), expected.len());
                        assert_eq!(matches!(set.index, Index::Ordered(_)), position == 0);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_group_ranges_reject_local_reversals_and_reconcile_overlapping_workers() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut local = RowSet::new(&fields, &names, ctx.memory())?;
            let sample = keys((0..2048).map(|i| Some(i / 2)).chain([Some(3), Some(1024)]));
            let map = local.intern_batch(sample, ctx, 53)?;
            assert_eq!(map.values[2048..], [3, 1024]);
            assert!(!matches!(local.index, Index::Ordered(_)));

            let mut left = RowSet::new(&fields, &names, ctx.memory())?;
            let mut right = RowSet::new(&fields, &names, ctx.memory())?;
            let input = |start: i64| keys((0_i64..8192).map(|i| Some(start + 2 * (i / 4))));
            left.intern_batch(input(0), ctx, 73)?;
            right.intern_batch(input(2048), ctx, 63)?;
            assert!(matches!(left.index, Index::Ordered(_)));
            assert!(matches!(right.index, Index::Ordered(_)));
            let probe = Batch::for_membership(keys([Some(1023), Some(1024)]), &names, ctx)?;
            assert!(!left.contains(&probe, 0, ctx)?);
            assert!(left.contains(&probe, 1, ctx)?);
            let mut merged = ReservedVec::new(ctx.memory())?;
            merged.reserve(1)?;
            merged.values.push(usize::MAX);
            for batch in right.indexed_batches()? {
                left.intern_merged_batch(batch, ctx, 61, Some(&mut merged))?;
            }
            assert_eq!(merged.values[0], usize::MAX);
            assert!(merged.values[1..].iter().copied().eq(1024..3072));
            assert_eq!(left.rows(), 3072);
            assert!(matches!(left.index, Index::Direct(_)));
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_group_ranges_keep_ownership_on_reindex_denial_and_cancellation() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    let error = session
        .with_native_execution_context(&token, |ctx| {
            let memory = ctx.memory();
            let mut set = RowSet::new(&fields, &names, memory)?;
            set.intern_batch(keys((0..8192).map(|i| Some(i / 4))), ctx, 113)?;
            let probe = Batch::for_membership(keys([Some(7), Some(i64::MIN)]), &names, ctx)?;
            let before = memory.snapshot();
            let hold = memory.reserve(before.limit_bytes - before.reserved_bytes - 512)?;
            assert!(set.index.prepare(&set.table, Some(&probe), ctx).is_err());
            drop(hold);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            assert!(matches!(set.index, Index::Ordered(_)));
            assert!(set.contains(&probe, 0, ctx)?);
            assert!(!set.contains(&probe, 1, ctx)?);
            token.cancel();
            let cancelled = set.index.prepare(&set.table, Some(&probe), ctx);
            assert!(matches!(&cancelled, Err(e) if e.to_string().contains("cancel")));
            assert!(matches!(set.index, Index::Ordered(_)));
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            cancelled.map(drop)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn sparse_group_keys_still_cross_all_hash_widths_with_first_seen_ordinals() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let fields = [(
        "k0".to_owned(),
        DType::Primitive(PType::I64, Nullability::Nullable),
    )];
    let names = ["k0".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut set = RowSet::new(&fields, &names, ctx.memory())?;
            let observations = Session::start();
            let groups = 32_769;
            let rows = (0..groups).chain((0..groups).rev()).collect::<Vec<usize>>();
            for chunk in rows.chunks(2048) {
                let input = keys(chunk.iter().map(|i| Some(i64::try_from(*i).unwrap() << 32)));
                assert_eq!(set.intern_batch(input, ctx, 257)?.values, chunk);
            }
            let work = observations.finish();
            assert_eq!(work.integer_directory_builds, 0);
            assert!(work.row_index_large_lookups > 0);
            assert!(work.row_index_rehash_entries >= 32_768);
            assert_eq!(set.rows(), groups);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
