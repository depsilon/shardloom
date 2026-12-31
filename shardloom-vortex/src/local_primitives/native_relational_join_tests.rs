use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    VortexSessionExecute as _,
    arrays::PrimitiveArray,
    dtype::{Nullability, PType},
};

#[path = "native_relational_join_condition_tests.rs"]
mod condition_tests;

#[path = "native_relational_join_composition_tests.rs"]
mod composition_tests;

#[path = "native_relational_join_existence_tests.rs"]
mod existence_tests;

#[path = "native_relational_join_extrema_tests.rs"]
mod extrema_tests;

#[path = "native_relational_asof_tests.rs"]
mod asof_tests;

#[path = "native_relational_join_movement_tests.rs"]
mod movement_tests;

#[path = "native_relational_join_payload_tests.rs"]
mod payload_tests;

#[path = "native_relational_join_adaptive_tests.rs"]
mod adaptive_tests;

#[path = "native_relational_join_output_tests.rs"]
mod output_tests;

#[path = "native_relational_join_integer_tests.rs"]
mod integer_tests;

#[test]
fn carried_domains_borrow_the_sealed_key_and_preserve_unrelated_selection() {
    use crate::local_primitives::{
        native_relational_keys::{Cell, KeyColumn},
        native_relational_matches::Source,
    };
    use vortex::encodings::fastlanes::BitPackedData;

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = spec(Kind::Inner);
            let mut join = Join::new(&binding, context.memory())?;
            let mut execution = context.native_session().create_execution_ctx();
            let fields = ["id", "key"].map(|name| {
                (
                    name.to_owned(),
                    DType::Primitive(PType::U64, Nullability::Nullable),
                )
            });
            for i in [0_u64, 2] {
                let mut packed = |n| {
                    let input =
                        PrimitiveArray::from_option_iter([Some(n), None, Some(n + 1)]).into_array();
                    BitPackedData::encode(&input, 4, &mut execution)
                        .unwrap()
                        .into_array()
                };
                let array = StructArray::from_fields(&[("key", packed(i)), ("id", packed(i + 8))])
                    .unwrap()
                    .into_array();
                join.build(array, context, 3)?;
            }
            assert!(join.retained_key("key").is_none());
            join.finish_build(None, context)?;
            assert_eq!(join.retained_key("key"), Some(0));
            let source = Source::try_build(&fields, &join, context, |_| false)?.unwrap();
            assert!(source.validated(0, 6).is_none());
            assert!(source.validated(1, 5).is_none());
            let keys = source.validated(1, 6).unwrap();
            for (start, batch) in join.right_table().batches() {
                let KeyColumn::Numeric(original) = batch.key(0)? else {
                    unreachable!()
                };
                let (KeyColumn::Numeric(borrowed), pos) = keys.locate(start)? else {
                    unreachable!()
                };
                assert_eq!(pos, 0);
                assert_eq!(
                    original.primitive().as_slice::<u64>().as_ptr(),
                    borrowed.primitive().as_slice::<u64>().as_ptr()
                );
            }
            let selected =
                Source::try_build(&fields, &join, context, |column| column == 1)?.unwrap();
            assert!(selected.validated(1, 6).is_none());
            drop(join);
            for (row, expected) in [
                (5, Cell::NonnegativeInteger(3)),
                (1, Cell::Null),
                (3, Cell::NonnegativeInteger(2)),
                (0, Cell::NonnegativeInteger(0)),
            ] {
                let (column, local) = keys.locate(row)?;
                assert_eq!(column.cell(local)?, expected);
            }
            assert!(keys.locate(6).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn retained_build_narrows_ranges_once_and_keeps_transfer_credits() {
    use std::sync::Arc;
    use vortex::array::arrays::{Primitive, Struct};

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = spec(Kind::Left);
            let mut join = Join::new(&binding, context.memory())?;
            let source = input(
                &[Some(8), Some(7), None, Some(7), Some(9)],
                &[30, 31, 32, 33, 34],
            );
            join.build(source.slice(1..4).unwrap(), context, 2)?;
            let (batch, _) = join.right.locate_batch(0)?;
            assert!(batch.array.is::<Struct>());
            for name in ["key", "id"] {
                let field = logical_field_from_native_array(&batch.array, name)?;
                assert!(field.is::<Primitive>());
                assert_eq!(field.len(), 3);
            }
            let owner = Arc::new(());
            let id = PrimitiveArray::from_iter([40u32, 41, 42])
                .into_array()
                .with_retained_owner(owner.clone())
                .unwrap();
            let transferred = StructArray::new(
                FieldNames::from(["key", "id"]),
                vec![
                    PrimitiveArray::from_option_iter([Some(7u64); 3]).into_array(),
                    id,
                ],
                3,
                Validity::NonNullable,
            )
            .into_array();
            join.build(transferred.slice(1..2).unwrap(), context, 2)?;
            drop(transferred);
            assert!(Arc::strong_count(&owner) > 1);
            let mut observed = Vec::new();
            join.consume(
                input(&[Some(7), None, Some(8)], &[1, 2, 3]),
                context,
                2,
                &mut |array| {
                    observed.extend(pairs(&array));
                    Ok(())
                },
            )?;
            assert_eq!(
                observed,
                [
                    (Some(1), Some(31)),
                    (Some(1), Some(33)),
                    (Some(1), Some(41)),
                    (Some(2), None),
                    (Some(3), None)
                ]
            );
            drop(join);
            assert_eq!(Arc::strong_count(&owner), 1);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn join_build_uses_current_batch_and_keeps_cross_batch_duplicate_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = spec(Kind::Inner);
            let mut join = Join::new(&binding, context.memory())?;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            join.build(
                input(&[Some(7); 128], &(0..128).collect::<Vec<_>>()),
                context,
                16,
            )?;
            join.build(
                input(&[Some(7); 128], &(128..256).collect::<Vec<_>>()),
                context,
                16,
            )?;
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.row_location_searches, 130);
                assert_eq!(counts.join_retained_right_rows, 256);
            }
            let mut observed = vec![];
            join.consume(input(&[Some(7)], &[999]), context, 17, &mut |array| {
                observed.extend(pairs(&array));
                Ok(())
            })?;
            assert_eq!(
                observed,
                (0..256).map(|id| (Some(999), Some(id))).collect::<Vec<_>>()
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn input(keys: &[Option<u64>], ids: &[u32]) -> ArrayRef {
    StructArray::try_new(
        FieldNames::from(["key", "id"]),
        vec![
            PrimitiveArray::from_option_iter(keys.iter().copied()).into_array(),
            PrimitiveArray::from_iter(ids.iter().copied()).into_array(),
        ],
        keys.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn spec(kind: Kind) -> Spec {
    let mut fields = vec![(
        "left_id".to_owned(),
        DType::Primitive(
            PType::U32,
            if matches!(kind, Kind::Right | Kind::Full) {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        ),
    )];
    let mut columns = vec![(Side::Left, "id".to_owned())];
    if !matches!(kind, Kind::LeftSemi | Kind::LeftAnti) {
        fields.push((
            "right_id".to_owned(),
            DType::Primitive(
                PType::U32,
                if matches!(kind, Kind::Left | Kind::Full) {
                    Nullability::Nullable
                } else {
                    Nullability::NonNullable
                },
            ),
        ));
        columns.push((Side::Right, "id".to_owned()));
    }
    let keys = if kind == Kind::Cross {
        vec![]
    } else {
        vec!["key".to_owned()]
    };
    Spec {
        retained: None,
        kind,
        asof: None,
        condition: None,
        left_keys: keys.clone(),
        right_keys: keys,
        domains: None,
        right_key_fields: vec![(
            "key".into(),
            DType::Primitive(PType::U64, Nullability::Nullable),
        )],
        fields,
        columns,
    }
}

type Pair = (Option<u64>, Option<u64>);

fn pairs(array: &ArrayRef) -> Vec<Pair> {
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    let fields = array.dtype().as_struct_fields_opt().unwrap();
    let columns = fields
        .names()
        .iter()
        .map(|name| logical_field_from_native_array(array, name.as_ref()).unwrap())
        .collect::<Vec<_>>();
    let mut value = |row, column| -> Option<u64> {
        if column >= columns.len() {
            return None;
        }
        match result_batch::scalar_value(&columns[column], row, &mut execution).unwrap() {
            result_batch::Value::Null => None,
            result_batch::Value::UInt(value) => Some(value),
            _ => panic!("unexpected ID dtype"),
        }
    };
    (0..array.len())
        .map(|row| (value(row, 0), value(row, 1)))
        .collect()
}

#[test]
fn every_native_join_kind_preserves_duplicates_nulls_order_and_integer_payload_width() {
    let left = input(
        &[Some(2), Some(1), Some(2), None, Some(u64::MAX)],
        &[10, 11, 12, 13, 14],
    );
    let right = [
        input(&[Some(1), Some(2), None], &[20, 21, 22]),
        input(&[Some(2), Some(3), Some(u64::MAX)], &[23, 24, 25]),
    ];
    let matched = vec![
        (Some(10), Some(21)),
        (Some(10), Some(23)),
        (Some(11), Some(20)),
        (Some(12), Some(21)),
        (Some(12), Some(23)),
        (Some(14), Some(25)),
    ];
    let mut outer_left = matched.clone();
    outer_left.insert(5, (Some(13), None));
    let mut outer_right = matched.clone();
    outer_right.extend([(None, Some(22)), (None, Some(24))]);
    let mut full = outer_left.clone();
    full.extend([(None, Some(22)), (None, Some(24))]);
    let cross = (10..15)
        .flat_map(|left| (20..26).map(move |right| (Some(left), Some(right))))
        .collect::<Vec<_>>();
    for (kind, expected) in [
        (Kind::Inner, matched),
        (Kind::Left, outer_left),
        (Kind::Right, outer_right),
        (Kind::Full, full),
        (
            Kind::LeftSemi,
            vec![
                (Some(10), None),
                (Some(11), None),
                (Some(12), None),
                (Some(14), None),
            ],
        ),
        (Kind::LeftAnti, vec![(Some(13), None)]),
        (Kind::Cross, cross),
    ] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let binding = spec(kind);
        let mut observed = Vec::new();
        let mut retained = Vec::new();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&binding, context.memory())?;
                for array in &right {
                    join.build(array.clone(), context, 2)?;
                }
                let mut consume = |array: ArrayRef| {
                    assert!(array.len() <= 2);
                    assert_eq!(
                        array.dtype(),
                        &DType::struct_(binding.fields.clone(), Nullability::NonNullable)
                    );
                    observed.extend(pairs(&array));
                    retained.push(array);
                    Ok(())
                };
                let rows = join.consume(left.clone(), context, 2, &mut consume)?
                    + join.finish(context, 2, &mut consume)?;
                assert_eq!(usize::try_from(rows).unwrap(), expected.len());
                Ok(())
            })
            .unwrap();
        assert_eq!(observed, expected, "{kind:?}");
        assert!(memory.snapshot().reserved_bytes > 0);
        drop(session);
        assert_eq!(
            retained.iter().flat_map(pairs).collect::<Vec<_>>(),
            expected
        );
        drop(retained);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn retained_coordinates_charge_one_word_per_nullable_join_side() {
    const ROWS: usize = 4097;
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = memory.snapshot().reserved_bytes;
            let mut pairs = Pairs::new(ROWS, context.memory())?;
            for row in 0..ROWS {
                let left = (!row.is_multiple_of(3)).then_some(row);
                let right = (!row.is_multiple_of(5) || left.is_none()).then_some(ROWS - row - 1);
                pairs.push(left, right, context)?;
            }
            assert_eq!(pairs.len(), ROWS);
            assert_eq!(
                memory.snapshot().reserved_bytes - before,
                (2 * ROWS * size_of::<usize>()) as u64
            );
            let indices = pairs.left_indices(ROWS, true, context)?.unwrap();
            let mut execution = context.native_session().create_execution_ctx();
            for row in 0..ROWS {
                let actual = indices
                    .array()
                    .execute_scalar(row, &mut execution)
                    .map_err(vortex_error)?;
                assert_eq!(
                    actual.as_primitive().as_::<usize>(),
                    (!row.is_multiple_of(3)).then_some(row)
                );
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn outer_match_storage_charges_one_bit_per_build_row_rounded_to_words() {
    const ROWS: u32 = 4097;
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let array = input(
                &(0..ROWS).map(|i| Some(u64::from(i))).collect::<Vec<_>>(),
                &(0..ROWS).collect::<Vec<_>>(),
            );
            let initial = memory.snapshot().reserved_bytes;
            let credit = |kind| -> Result<u64> {
                let binding = spec(kind);
                let mut join = Join::new(&binding, context.memory())?;
                join.build(array.clone(), context, 64)?;
                join.finish_build(None, context)?;
                Ok(memory.snapshot().reserved_bytes - initial)
            };
            let base = credit(Kind::Left)?;
            for kind in [Kind::Right, Kind::Full] {
                let extra = credit(kind)? - base;
                assert_eq!(extra, u64::from(ROWS).div_ceil(64) * 8, "{kind:?}");
                assert_eq!(memory.snapshot().reserved_bytes, initial);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn empty_sides_null_extension_and_cancellation_have_no_leaked_native_state() {
    for kind in [
        Kind::Inner,
        Kind::Left,
        Kind::Right,
        Kind::Full,
        Kind::LeftSemi,
        Kind::LeftAnti,
        Kind::Cross,
    ] {
        for empty_left in [false, true] {
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            let binding = spec(kind);
            let mut observed = Vec::new();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut join = Join::new(&binding, context.memory())?;
                    if empty_left {
                        join.build(input(&[None], &[20]), context, 1)?;
                    }
                    let mut consume = |array: ArrayRef| {
                        observed.extend(pairs(&array));
                        Ok(())
                    };
                    if !empty_left {
                        join.consume(input(&[None], &[10]), context, 1, &mut consume)?;
                    }
                    join.finish(context, 1, &mut consume)?;
                    Ok(())
                })
                .unwrap();
            let expected = if empty_left && matches!(kind, Kind::Right | Kind::Full) {
                vec![(None, Some(20))]
            } else if !empty_left && matches!(kind, Kind::Left | Kind::Full | Kind::LeftAnti) {
                vec![(Some(10), None)]
            } else {
                vec![]
            };
            assert_eq!(observed, expected, "{kind:?}, empty_left={empty_left}");
            assert_eq!(session.memory().snapshot().reserved_bytes, 0);
        }
    }
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let binding = spec(Kind::Cross);
    let cancellation = CancellationToken::default();
    let mut delivered = 0;
    assert!(
        session
            .with_native_execution_context(&cancellation, |context| {
                let mut join = Join::new(&binding, context.memory())?;
                join.build(input(&[Some(1), Some(2)], &[20, 21]), context, 1)?;
                join.consume(
                    input(&[Some(1), Some(2)], &[10, 11]),
                    context,
                    1,
                    &mut |_| {
                        delivered += 1;
                        cancellation.cancel();
                        Ok(())
                    },
                )?;
                Ok(())
            })
            .is_err()
    );
    assert_eq!(delivered, 1);
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn native_relational_join_null_root_hides_keys_and_payload_before_matching() {
    let left = StructArray::new(
        FieldNames::from(["key", "id"]),
        vec![
            PrimitiveArray::from_iter([1u64, 1, 2]).into_array(),
            PrimitiveArray::from_iter([10u32, 11, 12]).into_array(),
        ],
        3,
        Validity::from_iter([true, false, true]),
    )
    .into_array();
    let right = input(&[Some(1), Some(2)], &[20, 21]);
    let binding = spec(Kind::Full);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let mut observed = Vec::new();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut join = Join::new(&binding, context.memory())?;
            join.build(right.clone(), context, 2)?;
            let mut consume = |array: ArrayRef| {
                observed.extend(pairs(&array));
                Ok(())
            };
            join.consume(left.clone(), context, 1, &mut consume)?;
            join.finish(context, 1, &mut consume)?;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        observed,
        [(Some(10), Some(20)), (None, None), (Some(12), Some(21))]
    );
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(feature = "vortex-write")]
#[test]
fn ordered_join_direct_null_roots_preserve_outer_rows_and_retained_child_credits() {
    let workspace = std::env::temp_dir().join(format!(
        "shardloom-join-root-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    std::fs::create_dir(&workspace).unwrap();
    let policy =
        crate::relational_query::VortexRelationalSpillPolicy::new(&workspace, 32 << 20, 1 << 20)
            .unwrap();
    let array = |ids: [u32; 3]| {
        StructArray::new(
            FieldNames::from(["key", "id"]),
            vec![
                PrimitiveArray::from_iter([1u64, 1, 2]).into_array(),
                PrimitiveArray::from_iter(ids).into_array(),
            ],
            3,
            Validity::from_iter([true, false, true]),
        )
        .into_array()
    };
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut held = Vec::new();
    let expected = [
        (Some(10), Some(20)),
        (None, None),
        (Some(12), Some(22)),
        (None, None),
    ];
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let state =
                crate::local_primitives::native_relational_spill::State::new(&policy, context)?;
            let report = spill::run(
                &spec(Kind::Full),
                &[
                    (
                        "key".into(),
                        DType::Primitive(PType::U64, Nullability::NonNullable),
                    ),
                    (
                        "id".into(),
                        DType::Primitive(PType::U32, Nullability::NonNullable),
                    ),
                ],
                &state,
                context,
                2,
                |consume| consume(array([20, 21, 22])),
                |consume| consume(array([10, 11, 12])),
                &mut |batch| {
                    held.push(batch);
                    Ok(())
                },
            )?;
            assert_eq!(report.output_rows, 4);
            assert!(state.finish()?.owned_cleanup_completed);
            Ok(())
        })
        .unwrap();
    assert_eq!(held.iter().flat_map(pairs).collect::<Vec<_>>(), expected);
    let child = logical_field_from_native_array(&held[0], "right_id").unwrap();
    let sliced = child.slice(0..1).unwrap();
    drop((held, child, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    assert!(matches!(
        result_batch::scalar_value(&sliced, 0, &mut execution).unwrap(),
        result_batch::Value::UInt(20)
    ));
    drop(sliced);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(std::fs::read_dir(&workspace).unwrap().count(), 0);
    std::fs::remove_dir(workspace).unwrap();
}
