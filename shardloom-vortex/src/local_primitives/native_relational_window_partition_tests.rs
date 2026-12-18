//! Stable grouping and partition-local ordering for resident analytic windows.

#[cfg(debug_assertions)]
use super::super::super::native_relational_observation;
use super::super::super::{
    logical_field_from_native_array,
    native_relational_expression::keys,
    native_relational_keys::{Cell, KeyColumn},
};
use super::super::{Group, OrderKey, Spec, Window};
use crate::{
    relational_query::{
        VortexRelationalNullOrder as NullOrder, VortexRelationalWindowFunction as Function,
    },
    resident_session::ResidentVortexSession,
};
use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _,
    arrays::{PrimitiveArray, StructArray},
    dtype::{DType, FieldNames, Nullability, PType},
    validity::Validity,
};

#[cfg(debug_assertions)]
#[path = "native_relational_window_order_tests.rs"]
mod order_tests;

#[cfg(debug_assertions)]
#[path = "native_relational_window_histogram_tests.rs"]
mod histogram_tests;

fn integer(nullable: bool) -> DType {
    DType::Primitive(
        PType::I64,
        if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        },
    )
}

fn window_spec(
    partition_nullable: bool,
    order_nullable: bool,
    descending: bool,
    nulls: Option<NullOrder>,
) -> Spec {
    let partition_type = integer(partition_nullable);
    let order_type = integer(order_nullable);
    Spec {
        fields: vec![
            ("source".into(), integer(false)),
            ("g".into(), partition_type),
            ("ord".into(), order_type),
            ("rn".into(), integer(false)),
        ],
        columns: vec!["source".into(), "g".into(), "ord".into()],
        keys: vec!["g".into(), "ord".into()],
        parent_validity_keys: vec![],
        functions: vec![Function::RowNumber],
        groups: vec![Group {
            partition: vec![0],
            order: vec![OrderKey {
                key: 1,
                descending,
                nulls,
            }],
            functions: vec![0],
        }],
        frames: vec![None],
        fills: vec![None],
        ordering_keys: 2,
        prefix: None,
    }
}

fn output_key(
    batch: &vortex::array::ArrayRef,
    name: &str,
    context: &crate::resident_session::NativeExecutionContext<'_>,
) -> Result<KeyColumn> {
    let column = logical_field_from_native_array(batch, name)?;
    keys(&column, context)
}

fn nullable_input(
    source: &[i64],
    partitions: &[Option<i64>],
    order: &[Option<i64>],
) -> vortex::array::ArrayRef {
    StructArray::new(
        FieldNames::from(["source", "g", "ord"]),
        vec![
            PrimitiveArray::from_iter(source.iter().copied()).into_array(),
            PrimitiveArray::from_option_iter(partitions.iter().copied()).into_array(),
            PrimitiveArray::from_option_iter(order.iter().copied()).into_array(),
        ],
        source.len(),
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn computed_only_window_delivers_under_the_same_grant_as_ordering() {
    // One result vector, with room for either the ordering workspace or the
    // output column. No input field is requested by the consumer.
    const ROWS: usize = 4096;
    let mut spec = window_spec(false, false, false, None);
    spec.columns.clear();
    spec.fields.drain(..3);
    spec.keys.remove(0);
    spec.ordering_keys = 1;
    spec.groups[0].partition.clear();
    spec.groups[0].order[0].key = 0;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            window.build(
                StructArray::new(
                    FieldNames::from(["ord"]),
                    vec![PrimitiveArray::from_iter(0..i64::try_from(ROWS).unwrap()).into_array()],
                    ROWS,
                    Validity::NonNullable,
                )
                .into_array(),
                context,
            )?;
            let before = memory.snapshot();
            let held =
                memory.reserve(before.limit_bytes - before.reserved_bytes - 20 * ROWS as u64)?;
            let mut delivered = None;
            window.finish(context, ROWS, &mut |batch| {
                // Streaming delivery detaches the record. The window's complete
                // row-number buffer has no input owner and already pays for storage.
                let output = crate::local_primitives::native_payload::detach(&batch, context)?;
                let original = logical_field_from_native_array(&batch, "rn")?;
                let carried = logical_field_from_native_array(&output, "rn")?;
                let address = |column: &vortex::array::ArrayRef| {
                    use vortex::array::arrays::{Primitive, primitive::PrimitiveArrayExt as _};
                    column
                        .as_opt::<Primitive>()
                        .unwrap()
                        .buffer_handle()
                        .as_host()
                        .as_ptr()
                };
                assert_eq!(address(&carried), address(&original));
                assert!(delivered.replace(output).is_none());
                Ok(())
            })?;
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            drop(held);
            let output = delivered.unwrap();
            assert_eq!(output.len(), ROWS);
            let numbers = output_key(&output, "rn", context)?;
            for i in 0..ROWS {
                assert_eq!(numbers.raw_cell(i)?, Cell::NonnegativeInteger(i as u64 + 1));
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn interleaved_partitions_keep_source_order_without_rechecking_sorted_subsequences() {
    for input_rows in [1, 7, 11, 33] {
        for output_rows in [1, 7, 11, 33] {
            let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
            let memory = session.memory().clone();
            let spec = window_spec(false, false, false, None);
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut window = Window::new(&spec, context.memory())?;
                    for start in (0..33).step_by(input_rows) {
                        let end = (start + input_rows).min(33);
                        let sources = (start..end)
                            .map(|row| i64::try_from(row).unwrap())
                            .collect::<Vec<_>>();
                        let partitions = (start..end)
                            .map(|row| i64::try_from((row % 3 + 2) % 3).unwrap())
                            .collect::<Vec<_>>();
                        let order = (start..end)
                            .map(|row| i64::try_from(row / 3).unwrap())
                            .collect::<Vec<_>>();
                        let input = StructArray::new(
                            FieldNames::from(["source", "g", "ord"]),
                            vec![
                                PrimitiveArray::from_iter(sources).into_array(),
                                PrimitiveArray::from_iter(partitions).into_array(),
                                PrimitiveArray::from_iter(order).into_array(),
                            ],
                            end - start,
                            Validity::NonNullable,
                        )
                        .into_array();
                        window.build(input, context)?;
                    }

                    #[cfg(debug_assertions)]
                    let observation = native_relational_observation::Session::start();
                    let mut output_rows_seen = 0usize;
                    window.finish(context, output_rows, &mut |batch| {
                        assert!(batch.len() <= output_rows);
                        let sources = output_key(&batch, "source", context)?;
                        let partitions = output_key(&batch, "g", context)?;
                        let order = output_key(&batch, "ord", context)?;
                        let row_numbers = output_key(&batch, "rn", context)?;
                        for local in 0..batch.len() {
                            let source_row = output_rows_seen + local;
                            assert_eq!(
                                sources.raw_cell(local)?,
                                Cell::NonnegativeInteger(u64::try_from(source_row).unwrap())
                            );
                            assert_eq!(
                                partitions.raw_cell(local)?,
                                Cell::NonnegativeInteger(
                                    u64::try_from((source_row % 3 + 2) % 3).unwrap()
                                )
                            );
                            assert_eq!(
                                order.raw_cell(local)?,
                                Cell::NonnegativeInteger(u64::try_from(source_row / 3).unwrap())
                            );
                            assert_eq!(
                                row_numbers.raw_cell(local)?,
                                Cell::NonnegativeInteger(
                                    u64::try_from(source_row / 3 + 1).unwrap()
                                )
                            );
                        }
                        output_rows_seen += batch.len();
                        Ok(())
                    })?;
                    assert_eq!(output_rows_seen, 33);
                    #[cfg(debug_assertions)]
                    {
                        let counts = observation.finish();
                        assert_eq!(counts.window_peer_comparisons, 0, "{counts:?}");
                        assert_eq!(counts.window_peer_records, 0, "{counts:?}");
                        assert_eq!(counts.order_domain_checks, 1, "{counts:?}");
                        assert_eq!(counts.order_checks, 2, "{counts:?}");
                        assert_eq!(counts.ordered_input_sorts, 0, "{counts:?}");
                        assert_eq!(counts.ordered_input_rows, 0, "{counts:?}");
                        assert_eq!(counts.window_preserved_subsequence_rows, 33);
                        assert_eq!(counts.take_index_bytes, 0, "{counts:?}");
                        assert_eq!(counts.order_heap_sorts, 1, "{counts:?}");
                    }
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn retained_coordinates_keep_navigation_within_one_word_per_original_row() {
    const COUNT: usize = 16385;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut spec = window_spec(true, true, true, Some(NullOrder::Last));
    spec.columns.clear();
    spec.fields = vec![("previous".into(), integer(true))];
    spec.functions = vec![Function::Lag {
        column: shardloom_core::ColumnRef::new("source").unwrap(),
        offset: 3,
    }];
    let source = (0_i64..16385).collect::<Vec<_>>();
    let keys = source.iter().copied().map(Some).collect::<Vec<_>>();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            for range in [0..2047, 2047..15010, 15010..COUNT] {
                window.build(
                    nullable_input(
                        &source[range.clone()],
                        &vec![Some(0); range.len()],
                        &keys[range],
                    ),
                    context,
                )?;
            }
            let before = memory.snapshot();
            let positions = (COUNT * size_of::<usize>()) as u64;
            // The ordering contract holds space for a possible permutation
            // before validation, then refunds it for the verified reverse view.
            // Check the navigation owner separately at output, after that refund.
            let transient_order = positions;
            let retained_limit = positions + (32 << 10);
            let _hold = memory.reserve(
                before.limit_bytes - before.reserved_bytes - transient_order - retained_limit,
            )?;
            let held = memory.snapshot().reserved_bytes;
            let mut seen = 0;
            window.finish(context, 257, &mut |batch| {
                assert!(memory.snapshot().reserved_bytes - held <= retained_limit);
                let previous = output_key(&batch, "previous", context)?;
                for local in 0..batch.len() {
                    let row = seen + local + 3;
                    let expected = if row < COUNT {
                        Cell::NonnegativeInteger(row as u64)
                    } else {
                        Cell::Null
                    };
                    assert_eq!(previous.raw_cell(local)?, expected);
                }
                seen += batch.len();
                Ok(())
            })?;
            assert_eq!(seen, COUNT);
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn navigation_only_gathers_nullable_neighbors_in_partition_order() {
    let mut spec = window_spec(true, true, false, Some(NullOrder::Last));
    spec.columns.clear();
    spec.fields = vec![
        ("previous".into(), integer(true)),
        ("next".into(), integer(true)),
    ];
    spec.functions = vec![
        Function::Lag {
            column: shardloom_core::ColumnRef::new("source").unwrap(),
            offset: 1,
        },
        Function::Lead {
            column: shardloom_core::ColumnRef::new("source").unwrap(),
            offset: 1,
        },
    ];
    spec.frames.push(None);
    spec.fills.push(None);
    spec.groups[0].functions.push(1);
    // Source row numbers in visit order: [2, 4, 0], [3, 1], [5].
    let partitions = [Some(0), Some(1), Some(0), Some(1), Some(0), None];
    let order = [None, Some(2), Some(1), Some(1), Some(1), None];
    let previous = [Some(4), Some(3), None, None, Some(2), None];
    let next = [None, None, Some(4), Some(1), Some(0), None];
    let source = [0, 1, 2, 3, 4, 5];
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            for range in [0..2, 2..3, 3..6] {
                window.build(
                    nullable_input(
                        &source[range.clone()],
                        &partitions[range.clone()],
                        &order[range],
                    ),
                    context,
                )?;
            }
            for output_rows in [1, 4, 6] {
                #[cfg(debug_assertions)]
                let observation = native_relational_observation::Session::start();
                let mut seen = 0;
                window.finish(context, output_rows, &mut |batch| {
                    for (name, expected) in [("previous", previous), ("next", next)] {
                        let actual = output_key(&batch, name, context)?;
                        for local in 0..batch.len() {
                            let cell =
                                expected[seen + local].map_or(Cell::Null, Cell::NonnegativeInteger);
                            assert_eq!(actual.raw_cell(local)?, cell, "{name} at {}", seen + local);
                        }
                    }
                    seen += batch.len();
                    Ok(())
                })?;
                assert_eq!(seen, source.len());
                #[cfg(debug_assertions)]
                assert_eq!(
                    observation.finish().take_index_bytes,
                    2 * source.len() as u64 * 2
                );
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn nullable_partitions_descending_nulls_last_and_duplicate_ties_match_reference() {
    let partitions = [
        Some(1),
        Some(1),
        Some(1),
        None,
        None,
        None,
        Some(1),
        Some(1),
        None,
    ];
    let order = [
        Some(2),
        Some(2),
        Some(5),
        Some(5),
        None,
        Some(5),
        None,
        Some(3),
        Some(2),
    ];
    let source = (0..i64::try_from(partitions.len()).unwrap()).collect::<Vec<_>>();

    // Independent decoded reference: within a partition, nonnull descending
    // values precede nulls, and source ordinal breaks ties stably.
    let expected = (0..partitions.len())
        .map(|row| {
            let preceding = (0..partitions.len())
                .filter(|&candidate| {
                    if partitions[candidate] != partitions[row] {
                        return false;
                    }
                    match (order[candidate], order[row]) {
                        (Some(left), Some(right)) if left != right => left > right,
                        (Some(_), None) => true,
                        (None, Some(_)) => false,
                        _ => candidate < row,
                    }
                })
                .count();
            preceding + 1
        })
        .collect::<Vec<_>>();

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = window_spec(true, true, true, Some(NullOrder::Last));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            window.build(nullable_input(&source, &partitions, &order), context)?;
            let mut output_rows_seen = 0usize;
            window.finish(context, 3, &mut |batch| {
                let sources = output_key(&batch, "source", context)?;
                let row_numbers = output_key(&batch, "rn", context)?;
                for local in 0..batch.len() {
                    let row = output_rows_seen + local;
                    assert_eq!(
                        sources.raw_cell(local)?,
                        Cell::NonnegativeInteger(u64::try_from(row).unwrap())
                    );
                    assert_eq!(
                        row_numbers.raw_cell(local)?,
                        Cell::NonnegativeInteger(u64::try_from(expected[row]).unwrap())
                    );
                }
                output_rows_seen += batch.len();
                Ok(())
            })?;
            assert_eq!(output_rows_seen, source.len());
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
#[cfg(debug_assertions)]
fn window_comparison_resolves_each_row_once_even_across_tied_keys() {
    let mut spec = window_spec(true, true, true, Some(NullOrder::Last));
    spec.keys.push("source".into());
    spec.ordering_keys += 1;
    spec.groups[0].order.push(OrderKey {
        key: 2,
        descending: false,
        nulls: None,
    });
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            window.build(nullable_input(&[17], &[Some(3)], &[Some(7)]), context)?;
            window.build(
                nullable_input(&[11, 15], &[Some(3), Some(3)], &[Some(7), None]),
                context,
            )?;
            let observation = native_relational_observation::Session::start();
            let group = &spec.groups[0];
            assert!(window.compare_row(group, 0, 1)?.is_gt());
            assert!(window.compare_row(group, 0, 2)?.is_lt());
            assert!(window.compare_row(group, 2, 0)?.is_gt());
            assert_eq!(observation.finish().row_location_searches, 6);
            Ok(())
        })
        .unwrap();
}

#[test]
fn missing_null_order_fails_before_comparison_and_releases_credits() {
    let source = [0_i64, 1, 2, 3];
    let partitions = [Some(0_i64), Some(0), Some(1), Some(1)];
    let order = [Some(0_i64), Some(1), Some(2), None];
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = window_spec(false, true, false, None);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            window.build(nullable_input(&source, &partitions, &order), context)?;
            #[cfg(debug_assertions)]
            let observation = native_relational_observation::Session::start();
            let result = window.finish(context, 4, &mut |_| Ok(()));
            let error = result.expect_err("a null order value requires explicit null placement");
            assert!(
                error.to_string().contains(
                    "window ORDER BY requires explicit NULLS FIRST or NULLS LAST for null values"
                ),
                "{error}"
            );
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.order_domain_checks, 1, "{counts:?}");
                assert_eq!(counts.order_checks, 0, "{counts:?}");
                assert_eq!(counts.order_heap_sorts, 0, "{counts:?}");
            }
            drop(window);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn empty_and_singleton_partition_windows_deliver_exact_cardinality() {
    for row_count in [0_usize, 1] {
        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let spec = window_spec(false, false, false, None);
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut window = Window::new(&spec, context.memory())?;
                if row_count == 1 {
                    let input = StructArray::new(
                        FieldNames::from(["source", "g", "ord"]),
                        vec![
                            PrimitiveArray::from_iter([0_i64]).into_array(),
                            PrimitiveArray::from_iter([9_i64]).into_array(),
                            PrimitiveArray::from_iter([4_i64]).into_array(),
                        ],
                        1,
                        Validity::NonNullable,
                    )
                    .into_array();
                    window.build(input, context)?;
                }
                let mut output_rows_seen = 0;
                window.finish(context, 1, &mut |batch| {
                    let row_numbers = output_key(&batch, "rn", context)?;
                    for row in 0..batch.len() {
                        assert_eq!(row_numbers.raw_cell(row)?, Cell::NonnegativeInteger(1));
                        output_rows_seen += 1;
                    }
                    Ok(())
                })?;
                assert_eq!(output_rows_seen, row_count);
                drop(window);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn partition_membership_denial_preserves_original_ordinals_and_releases_temporary_credits() {
    use crate::local_primitives::native_capacity::ReservedVec;

    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = window_spec(true, true, false, Some(NullOrder::First));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            window.build(
                nullable_input(
                    &[0, 1, 2, 3],
                    &[Some(1), Some(0), Some(1), Some(0)],
                    &[Some(3), Some(2), Some(1), Some(0)],
                ),
                context,
            )?;
            let mut ordinals = ReservedVec::new(context.memory())?;
            for row in 0..4 {
                ordinals.push(row)?;
            }
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            assert!(!super::reorder(
                &window,
                &spec.groups[0],
                &mut ordinals,
                context
            )?);
            assert_eq!(ordinals.values, [0, 1, 2, 3]);
            assert_eq!(memory.snapshot().reserved_bytes, before.limit_bytes);
            assert!(memory.snapshot().denied_reservations > before.denied_reservations);
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            assert!(super::reorder(
                &window,
                &spec.groups[0],
                &mut ordinals,
                context
            )?);
            assert_eq!(ordinals.values, [3, 1, 2, 0]);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn partition_membership_preserves_lexicographic_visitation_for_every_distinct_group() {
    use crate::local_primitives::native_capacity::ReservedVec;

    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = window_spec(true, true, false, Some(NullOrder::First));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            let source = (0..257_i64).collect::<Vec<_>>();
            let partitions = source.iter().map(|row| Some(256 - row)).collect::<Vec<_>>();
            let ordering = source.iter().map(|row| Some(*row)).collect::<Vec<_>>();
            window.build(nullable_input(&source, &partitions, &ordering), context)?;
            let mut ordinals = ReservedVec::new(context.memory())?;
            for row in 0..source.len() {
                ordinals.push(row)?;
            }
            let before = memory.snapshot().reserved_bytes;
            assert!(super::reorder(
                &window,
                &spec.groups[0],
                &mut ordinals,
                context
            )?);
            assert_eq!(ordinals.values, (0..source.len()).rev().collect::<Vec<_>>());
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn partition_membership_uses_normalized_zero_and_extended_nan_equality() {
    let session = ResidentVortexSession::new_with_float_policy(
        4 << 20,
        1,
        shardloom_core::FloatPolicy::Extended,
    )
    .unwrap();
    let memory = session.memory().clone();
    let mut spec = window_spec(false, false, false, None);
    spec.fields[1].1 = DType::Primitive(PType::F64, Nullability::NonNullable);
    let partitions = [
        -0.0,
        f64::from_bits(0x7ff8_0000_0000_0001),
        0.0,
        f64::from_bits(0x7ff8_0000_0000_0042),
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = StructArray::new(
                FieldNames::from(["source", "g", "ord"]),
                vec![
                    PrimitiveArray::from_iter(0..6_i64).into_array(),
                    PrimitiveArray::from_iter(partitions).into_array(),
                    PrimitiveArray::from_iter(0..6_i64).into_array(),
                ],
                6,
                Validity::NonNullable,
            )
            .into_array();
            let mut window = Window::new(&spec, context.memory())?;
            window.build(input, context)?;
            let expected = [1, 1, 2, 2, 1, 1];
            let mut seen = 0;
            window.finish(context, 2, &mut |batch| {
                let numbers = output_key(&batch, "rn", context)?;
                for row in 0..batch.len() {
                    assert_eq!(
                        numbers.raw_cell(row)?,
                        Cell::NonnegativeInteger(expected[seen])
                    );
                    seen += 1;
                }
                Ok(())
            })?;
            assert_eq!(seen, expected.len());
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn globally_ordered_partitions_require_no_membership_reservations() {
    use crate::local_primitives::native_capacity::ReservedVec;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let spec = window_spec(true, true, false, Some(NullOrder::First));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            window.build(
                nullable_input(
                    &[0, 1, 2, 3],
                    &[Some(0), Some(1), Some(2), Some(3)],
                    &[Some(3), Some(2), Some(1), Some(0)],
                ),
                context,
            )?;
            let baseline = memory.snapshot().reserved_bytes;
            let mut ordinals = ReservedVec::<usize>::new(context.memory())?;
            for row in 0..4 {
                ordinals.push(row)?;
            }
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            // Preserve admission headroom for exactly the original vector.
            // A verified source order must return that headroom before evaluation.
            drop(ordinals);
            let admitted = memory.snapshot().reserved_bytes;
            let order = super::order(&window, &spec.groups[0], true, context)?;
            assert!(matches!(
                order,
                super::native_relational_order::Ordinals::Preserved(
                    super::native_relational_order::Rows::Range { first: 0, len: 4 }
                )
            ));
            assert_eq!(memory.snapshot().reserved_bytes, admitted);
            let middle = order.rows().slice(1..3);
            assert_eq!(
                [middle.get(0), middle.get(1), middle.get(2)],
                [Some(1), Some(2), None]
            );
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, baseline);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
