use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    arrays::{BoolArray, ChunkedArray, ConstantArray, DictArray, PrimitiveArray, VarBinViewArray},
    dtype::Nullability,
    scalar::Scalar,
};
use vortex::buffer::ByteBuffer;

#[path = "native_relational_aggregate_segment_tests.rs"]
mod segment_tests;

fn measure(function: Function, column: Option<&str>, dtype: DType) -> Measure {
    Measure {
        function,
        column: column.map(str::to_owned),
        secondary_column: None,
        filter_column: None,
        quantile_level: None,
        selection: None,
        separator: None,
        dtype,
        decimal_source: None,
        input_ptype: None,
        decimal_output: None,
        distinct_fields: Arc::default(),
    }
}

fn spec(measures: Vec<Measure>) -> Spec {
    Spec {
        fields: vec![],
        groups: Arc::default(),
        group_names: Arc::default(),
        measures,
    }
}

#[test]
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn metadata_count_native_result_preserves_the_full_unsigned_domain_and_overflow_errors() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let mut binding = spec(vec![
        measure(Function::Count, None, dtype.clone()),
        measure(Function::Count, None, dtype.clone()),
    ]);
    binding.fields = vec![("rows".into(), dtype.clone()), ("also".into(), dtype)];
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for rows in [(1 << 53) + 1, u64::MAX] {
                let mut aggregate = Aggregate::new(&binding, context.memory())?;
                aggregate.add_metadata_count(rows, context)?;
                aggregate.finish(context, 1, &mut |array| {
                    assert_eq!(array.len(), 1);
                    for name in ["rows", "also"] {
                        let value = keys(&logical_field_from_native_array(&array, name)?, context)?;
                        assert_eq!(value.raw_cell(0)?, Cell::NonnegativeInteger(rows));
                    }
                    Ok(())
                })?;
                if rows == u64::MAX {
                    assert!(
                        aggregate
                            .add_metadata_count(1, context)
                            .unwrap_err()
                            .to_string()
                            .contains("aggregate count overflow")
                    );
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn aggregate_reuse_scalar_count_uses_checked_batch_addition_without_row_sized_state() {
    let session = ResidentVortexSession::new(16 << 10, 1).unwrap();
    let memory = session.memory().clone();
    let binding = spec(vec![measure(
        Function::Count,
        None,
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )]);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Aggregate::new(&binding, context.memory())?;
            let initial = context.memory().snapshot().reserved_bytes;
            let array = StructArray::try_new(
                FieldNames::from(["unused"]),
                vec![ConstantArray::new(Scalar::from(7i64), 1_000_000).into_array()],
                1_000_000,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            aggregate.consume(&array, context, 1024)?;
            assert_eq!(aggregate.states.values[0].count, 1_000_000);
            assert_eq!(context.memory().snapshot().reserved_bytes, initial);
            aggregate.consume(&array.slice(0..0).map_err(vortex_error)?, context, 1024)?;
            assert_eq!(aggregate.states.values[0].count, 1_000_000);
            aggregate.states.values[0].count = u64::MAX;
            assert!(
                aggregate
                    .consume(&array, context, 1024)
                    .unwrap_err()
                    .to_string()
                    .contains("aggregate count overflow")
            );
            assert_eq!(aggregate.states.values[0].count, u64::MAX);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn encoded_measure(function: Function) -> Measure {
    let output = match function {
        Function::Count => DType::Primitive(PType::U64, Nullability::NonNullable),
        Function::Min | Function::Max => DType::Primitive(PType::I64, Nullability::Nullable),
        _ => DType::Primitive(PType::F64, Nullability::Nullable),
    };
    let mut next = measure(function, Some("n"), output);
    next.input_ptype = Some(PType::I64);
    next
}

#[test]
fn encoded_integer_sharing_stops_at_filter_and_preserves_first_error() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let mut count = encoded_measure(Function::Count);
    count.filter_column = Some("keep".into());
    let binding = spec(vec![
        encoded_measure(Function::Max),
        encoded_measure(Function::Count),
        encoded_measure(Function::Min),
        count,
    ]);
    let input = |last| {
        let values = DictArray::try_new(
            PrimitiveArray::from_iter([0_u8, 1, 1, last]).into_array(),
            PrimitiveArray::from_iter([5_i64, -9]).into_array(),
        )
        .unwrap()
        .into_array();
        StructArray::new(
            FieldNames::from(["n", "keep"]),
            vec![
                values,
                BoolArray::from_iter([true, false, false, true]).into_array(),
            ],
            4,
            Validity::NonNullable,
        )
        .into_array()
    };
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Program::new(binding).start(context.memory())?;
            let credited = pool.snapshot().reserved_bytes;
            aggregate.states.values[1].count = u64::MAX - 3;
            // A bad final code fails MAX before the later COUNT can overflow.
            let bad = aggregate.consume(&input(2), context, 2).unwrap_err();
            assert!(bad.to_string().contains("dictionary code"), "{bad}");
            assert_eq!(aggregate.states.values[0].extreme, None);
            assert_eq!(aggregate.states.values[0].count, 0);
            assert_eq!(pool.snapshot().reserved_bytes, credited);
            // Once the codes are valid the failing measure still owns its
            // position. Do not publish a later MIN or the filtered population.
            let batch = input(0);
            let overflow = aggregate.consume(&batch, context, 2).unwrap_err();
            assert!(
                overflow.to_string().contains("aggregate count overflow"),
                "{overflow}"
            );
            assert_eq!(aggregate.states.values[0].count, 4);
            assert_eq!(aggregate.states.values[1].count, u64::MAX - 3);
            assert_eq!(aggregate.states.values[2].extreme, None);
            assert_eq!(aggregate.states.values[3].count, 0);
            aggregate.states.values[1].count = 0;
            aggregate.consume(&batch, context, 2)?;
            assert_eq!(aggregate.states.values[1].count, 4);
            assert_eq!(
                aggregate.states.values[2].extreme,
                Some(Cell::NegativeInteger(-9))
            );
            assert_eq!(aggregate.states.values[3].count, 2);
            assert_eq!(pool.snapshot().reserved_bytes, credited);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_consumes_only_visible_native_runs_for_all_scalar_measures() {
    use vortex::encodings::runend::RunEnd;
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let plan = Program::new(spec(
        [
            Function::Sum,
            Function::Min,
            Function::Max,
            Function::Count,
            Function::Avg,
        ]
        .into_iter()
        .map(encoded_measure)
        .collect(),
    ));
    let values = PrimitiveArray::from_option_iter([
        Some(-99_i64),
        Some(i64::MIN),
        None,
        Some(i64::MAX),
        Some(88),
    ])
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            for ends in [
                PrimitiveArray::from_iter([2_u8, 5, 10, 16, 22]).into_array(),
                PrimitiveArray::from_iter([2_u16, 5, 10, 16, 22]).into_array(),
                PrimitiveArray::from_iter([2_u32, 5, 10, 16, 22]).into_array(),
                PrimitiveArray::from_iter([2_u64, 5, 10, 16, 22]).into_array(),
            ] {
                let column =
                    RunEnd::try_new_offset_length(ends, values.clone(), 2, 12, &mut execution)
                        .unwrap()
                        .into_array();
                let batch = StructArray::new(
                    FieldNames::from(["n"]),
                    vec![column],
                    12,
                    Validity::NonNullable,
                )
                .into_array();
                let mut aggregate = plan.start(context.memory())?;
                let credited = pool.snapshot().reserved_bytes;
                #[cfg(debug_assertions)]
                let observer = super::super::native_relational_observation::Session::start();
                aggregate.consume(&batch, context, 2)?;
                #[cfg(debug_assertions)]
                {
                    let stats = observer.finish();
                    assert_eq!(
                        (stats.encoded_integer_rows, stats.encoded_integer_values),
                        (12, 7)
                    );
                    assert_eq!(stats.aggregate_value_preparations, 0);
                }
                let states = &aggregate.states.values;
                assert_eq!(aggregate.canonical_slot(4), 0);
                assert!(states[..4].iter().all(|state| state.count == 7));
                assert_eq!(states[1].extreme, Some(Cell::NegativeInteger(i64::MIN)));
                assert_eq!(
                    states[2].extreme,
                    Some(Cell::NonnegativeInteger(i64::MAX as u64))
                );
                let NumericAggregateSum::ExactInteger(total) = states[0].sum else {
                    panic!("expected exact run total")
                };
                assert_eq!(total.into_i128(), i128::from(i64::MAX) - 3);
                assert_eq!(pool.snapshot().reserved_bytes, credited);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

fn coded(a: i64, b: i64, nested: bool) -> ArrayRef {
    let labels = PrimitiveArray::from_option_iter([
        Some(a),
        None,
        Some(b),
        Some(a),
        Some(i64::MAX),
        Some(i64::MIN),
    ])
    .into_array();
    let codes = [
        Some(4u16),
        Some(3),
        Some(1),
        None,
        Some(2),
        Some(0),
        Some(5),
    ];
    // Both the nullable code owner and the dictionary can start at
    // a nonzero offset. Never inspect either invalid neighbour.
    let codes = if nested {
        PrimitiveArray::from_option_iter(
            [Some(u16::MAX)]
                .into_iter()
                .chain(codes)
                .chain([Some(u16::MAX)]),
        )
        .into_array()
        .slice(1..8)
        .unwrap()
    } else {
        PrimitiveArray::from_option_iter(codes).into_array()
    };
    DictArray::try_new(codes, labels)
        .unwrap()
        .into_array()
        .slice(1..6)
        .unwrap()
}

#[test]
fn encoded_integer_shares_referenced_bounds_and_totals_until_the_input_changes() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let binding = spec(
        [
            Function::Max,
            Function::Min,
            Function::Sum,
            Function::Count,
            Function::Avg,
        ]
        .into_iter()
        .map(encoded_measure)
        .collect(),
    );
    let plan = Program::new(binding);
    let input = |column: ArrayRef| {
        let len = column.len();
        StructArray::new(
            FieldNames::from(["n"]),
            vec![column],
            len,
            Validity::NonNullable,
        )
        .into_array()
    };
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = plan.start(context.memory())?;
            let credited = pool.snapshot().reserved_bytes;
            #[cfg(debug_assertions)]
            let observer = super::super::native_relational_observation::Session::start();
            for column in [
                coded(7, -3, false),
                coded(-25, 19, true),
                ConstantArray::new(Scalar::from(11_i64), 1030).into_array(),
                ConstantArray::new(
                    Scalar::null(DType::Primitive(PType::I64, Nullability::Nullable)),
                    3,
                )
                .into_array(),
            ] {
                aggregate.consume(&input(column), context, 128)?;
            }
            #[cfg(debug_assertions)]
            {
                let actual = observer.finish();
                assert_eq!(actual.encoded_integer_rows, 1043);
                assert_eq!(actual.encoded_integer_values, 1036);
                assert_eq!(actual.aggregate_value_preparations, 0);
            }
            assert_eq!(
                aggregate.states.values[0].extreme,
                Some(Cell::NonnegativeInteger(19))
            );
            assert_eq!(
                aggregate.states.values[1].extreme,
                Some(Cell::NegativeInteger(-25))
            );
            for i in 0..4 {
                assert_eq!(aggregate.states.values[i].count, 1036);
            }
            assert_eq!(aggregate.canonical_slot(4), 2);
            let NumericAggregateSum::ExactInteger(total) = aggregate.states.values[2].sum else {
                panic!("missing exact total")
            };
            assert_eq!(total.into_i128(), 11310);
            assert_eq!(pool.snapshot().reserved_bytes, credited);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_column_count_uses_native_validity_cardinality_across_encodings() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let binding = spec(vec![measure(
        Function::Count,
        Some("n"),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )]);
    let binding = Program::new(binding);
    let nullable =
        PrimitiveArray::from_option_iter([Some(7i64), None, Some(-2), None, Some(9)]).into_array();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_option_iter([Some(2u8), None, Some(0), Some(1), Some(2)]).into_array(),
        PrimitiveArray::from_option_iter([None, Some(4i64), Some(8)]).into_array(),
    )
    .unwrap()
    .into_array();
    let chunked = ChunkedArray::try_new(
        vec![nullable.slice(0..2).unwrap(), nullable.slice(2..5).unwrap()],
        nullable.dtype().clone(),
    )
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (column, expected) in [
                (nullable.clone(), 3),
                (nullable.slice(1..4).unwrap(), 1),
                (nullable.slice(0..0).unwrap(), 0),
                (dictionary, 3),
                (chunked, 3),
                (
                    ConstantArray::new(Scalar::from(9i64), 100_000).into_array(),
                    100_000,
                ),
                (
                    ConstantArray::new(
                        Scalar::null(DType::Primitive(PType::I64, Nullability::Nullable)),
                        4096,
                    )
                    .into_array(),
                    0,
                ),
            ] {
                let input = StructArray::try_new(
                    FieldNames::from(["n"]),
                    vec![column.clone()],
                    column.len(),
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array();
                let mut aggregate = binding.start(context.memory())?;
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                aggregate.consume(&input, context, 1024)?;
                assert_eq!(aggregate.states.values[0].count, expected);
                #[cfg(debug_assertions)]
                {
                    let counts = observation.finish();
                    assert_eq!(counts.aggregate_count_updates, 1);
                    assert_eq!(counts.aggregate_count_contributions, expected);
                    assert_eq!(counts.aggregate_value_preparations, 0);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_column_count_composes_parent_validity_and_measure_filters() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let count_type = DType::Primitive(PType::U64, Nullability::NonNullable);
    let mut filtered_count = measure(Function::Count, Some("n"), count_type.clone());
    filtered_count.filter_column = Some("keep".into());
    let mut filtered_sum = measure(
        Function::Sum,
        Some("n"),
        DType::Primitive(PType::F64, Nullability::Nullable),
    );
    filtered_sum.filter_column = Some("keep".into());
    let mut filtered_rows = measure(Function::Count, None, count_type.clone());
    filtered_rows.filter_column = Some("keep".into());
    let binding = spec(vec![
        filtered_count,
        filtered_sum,
        measure(Function::Count, Some("n"), count_type),
        filtered_rows,
    ]);
    let input = StructArray::try_new(
        FieldNames::from(["n", "keep"]),
        vec![
            PrimitiveArray::from_option_iter([Some(4i64), None, Some(-2), Some(8), Some(5)])
                .into_array(),
            BoolArray::from_iter([true, true, false, true, true]).into_array(),
        ],
        5,
        Validity::Array(BoolArray::from_iter([true, true, true, false, true]).into_array()),
    )
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Program::new(binding).start(context.memory())?;
            aggregate.consume(&input, context, 2)?;
            assert_eq!(aggregate.states.values[0].count, 2);
            assert_eq!(aggregate.states.values[1].count, 2);
            assert_eq!(aggregate.states.values[1].sum.total(), 9.0);
            assert_eq!(aggregate.states.values[2].count, 3);
            assert_eq!(aggregate.states.values[3].count, 3);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_column_count_keeps_checked_overflow_and_cancellation() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
    let binding = spec(vec![
        measure(Function::Count, Some("n"), dtype.clone()),
        measure(Function::Count, Some("n"), dtype),
    ]);
    let input = StructArray::try_new(
        FieldNames::from(["n"]),
        vec![PrimitiveArray::from_option_iter([Some(1i64), None, Some(2)]).into_array()],
        3,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let mut aggregate = Program::new(binding).start(&memory).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            aggregate.states.values[0].count = u64::MAX - 1;
            let error = aggregate.consume(&input, context, 2).unwrap_err();
            assert!(error.to_string().contains("aggregate count overflow"));
            assert_eq!(aggregate.states.values[0].count, u64::MAX - 1);
            assert_eq!(aggregate.states.values[1].count, 0);
            aggregate.states.values[0].count = u64::MAX - 2;
            aggregate.consume(&input, context, 2)?;
            assert_eq!(aggregate.states.values[0].count, u64::MAX);
            assert_eq!(aggregate.states.values[1].count, 2);
            aggregate.consume(&input.slice(0..0).map_err(vortex_error)?, context, 2)?;
            Ok(())
        })
        .unwrap();
    let token = CancellationToken::default();
    token.cancel();
    let error = session
        .with_native_execution_context(&token, |context| aggregate.consume(&input, context, 2))
        .unwrap_err();
    assert!(error.to_string().contains("execution cancelled"));
    assert_eq!(aggregate.states.values[0].count, u64::MAX);
    assert_eq!(aggregate.states.values[1].count, 2);
    drop(aggregate);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn aggregate_reuse_preserves_repeated_and_interleaved_measure_results_and_releases_owners() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let binding = spec(vec![
        measure(Function::Min, Some("s"), DType::Utf8(Nullability::Nullable)),
        measure(Function::Max, Some("s"), DType::Utf8(Nullability::Nullable)),
        measure(
            Function::Count,
            Some("s"),
            DType::Primitive(PType::U64, Nullability::NonNullable),
        ),
        measure(
            Function::Sum,
            Some("n"),
            DType::Primitive(PType::F64, Nullability::Nullable),
        ),
        measure(
            Function::Avg,
            Some("n"),
            DType::Primitive(PType::F64, Nullability::Nullable),
        ),
        measure(Function::Min, Some("s"), DType::Utf8(Nullability::Nullable)),
    ]);
    let array = StructArray::try_new(
        FieldNames::from(["s", "n"]),
        vec![
            VarBinViewArray::from_iter_nullable_str([Some("東京"), None, Some("a")]).into_array(),
            PrimitiveArray::from_option_iter([Some(3i64), Some(-1), None]).into_array(),
        ],
        3,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Aggregate::new(&binding, context.memory())?;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            aggregate.consume(&array, context, 2)?;
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.aggregate_value_preparations, 3);
                assert_eq!(counts.variable_hash_slot_bytes, 0);
            }
            assert_eq!(
                aggregate.states.values[0].extreme,
                Some(Cell::Utf8(ByteBuffer::from(b"a".to_vec())))
            );
            assert_eq!(
                aggregate.states.values[1].extreme,
                Some(Cell::Utf8(ByteBuffer::from("東京".as_bytes().to_vec())))
            );
            assert_eq!(aggregate.states.values[2].count, 2);
            assert_eq!(aggregate.states.values[3].sum.total(), 2.0);
            assert_eq!(aggregate.states.values[4].sum.total(), 2.0);
            assert_eq!(aggregate.states.values[4].count, 2);
            assert_eq!(
                aggregate.states.values[0].extreme,
                aggregate.states.values[5].extreme
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn aggregate_reuse_nested_count_keeps_parent_only_validation_and_measure_error_order() {
    let nested = StructArray::try_new(
        FieldNames::from(["value"]),
        vec![PrimitiveArray::from_iter([0.0f64, f64::NAN]).into_array()],
        2,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let nested_type = nested.dtype().clone();
    let array = StructArray::try_new(
        FieldNames::from(["nested"]),
        vec![nested],
        2,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    for functions in [
        vec![Function::Count],
        vec![Function::Count, Function::Min],
        vec![Function::Min, Function::Count],
    ] {
        let measures = functions
            .iter()
            .map(|function| {
                measure(
                    *function,
                    Some("nested"),
                    if *function == Function::Count {
                        DType::Primitive(PType::U64, Nullability::NonNullable)
                    } else {
                        nested_type.clone()
                    },
                )
            })
            .collect();
        let binding = spec(measures);
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut aggregate = Aggregate::new(&binding, context.memory())?;
                let result = aggregate.consume(&array, context, 2);
                if functions.len() == 1 {
                    result?;
                } else {
                    let error = result.unwrap_err();
                    assert!(error.to_string().contains("nonfinite"), "{error}");
                }
                let count = functions
                    .iter()
                    .position(|f| *f == Function::Count)
                    .unwrap();
                assert_eq!(
                    aggregate.states.values[count].count,
                    if count == 0 { 2 } else { 0 }
                );
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn encoded_integer_packed_validity_and_frame_slices_reach_existing_states() {
    use vortex::array::arrays::SliceArray;
    use vortex::encodings::fastlanes::{BitPackedData, FoR};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let plan = Program::new(spec(
        [
            Function::Sum,
            Function::Count,
            Function::Avg,
            Function::Min,
            Function::Max,
        ]
        .into_iter()
        .map(encoded_measure)
        .collect(),
    ));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            for (len, base, period) in [
                (1, 0, 1),
                (1024, 0, 7),
                (1030, -40, 11),
                (3077, i64::MAX - 15, 7),
                (4096, i64::MIN, 1),
                (3173, 0, 0),
            ] {
                let offsets = (0..len + 21)
                    .map(|i| (period == 0 || i % period != 0).then_some(i64::from((i * 7) % 61)))
                    .collect::<Vec<_>>();
                let valid = offsets[5..usize::try_from(len).unwrap() + 5]
                    .iter()
                    .flatten()
                    .map(|v| v.wrapping_add(base))
                    .collect::<Vec<_>>();
                let raw = PrimitiveArray::from_option_iter(offsets.iter().copied()).into_array();
                let packed = BitPackedData::encode(&raw, 6, &mut execution)
                    .unwrap()
                    .into_array();
                let data = if base == 0 {
                    packed
                } else {
                    FoR::try_new(packed, base.into()).unwrap().into_array()
                };
                let len = usize::try_from(len).unwrap();
                let column = SliceArray::try_new(data, 5..len + 5).unwrap().into_array();
                let batch = StructArray::new(
                    FieldNames::from(["n"]),
                    vec![column],
                    len,
                    Validity::NonNullable,
                )
                .into_array();
                let mut state = plan.start(&memory)?;
                let before = memory.snapshot().reserved_bytes;
                #[cfg(debug_assertions)]
                let observer = super::super::native_relational_observation::Session::start();
                state.consume(&batch, ctx, 32)?;
                #[cfg(debug_assertions)]
                {
                    let w = observer.finish();
                    assert_eq!(
                        (w.encoded_integer_rows, w.encoded_integer_values),
                        (len as u64, valid.len() as u64)
                    );
                    assert_eq!(w.aggregate_value_preparations, 0);
                }
                assert_eq!(state.canonical_slot(2), 0);
                for i in [0, 1, 3, 4] {
                    assert_eq!(state.states.values[i].count, valid.len() as u64);
                }
                if !valid.is_empty() {
                    let NumericAggregateSum::ExactInteger(sum) = state.states.values[0].sum else {
                        panic!("packed values lost their exact sum")
                    };
                    assert_eq!(
                        sum.into_i128(),
                        valid.iter().copied().map(i128::from).sum::<i128>()
                    );
                }
                let cell = |v: &i64| {
                    if *v < 0 {
                        Cell::NegativeInteger(*v)
                    } else {
                        Cell::NonnegativeInteger(v.unsigned_abs())
                    }
                };
                assert_eq!(state.states.values[3].extreme, valid.iter().min().map(cell));
                assert_eq!(state.states.values[4].extreme, valid.iter().max().map(cell));
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_patches_require_the_checked_value_owner() {
    use vortex::encodings::fastlanes::BitPackedData;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let input = PrimitiveArray::from_iter(
                (0..2049).map(|row| if row == 2048 { i64::MAX } else { 3 }),
            )
            .into_array();
            let data =
                BitPackedData::encode(&input, 3, &mut ctx.native_session().create_execution_ctx())
                    .unwrap()
                    .into_array();
            let batch = StructArray::from_fields(&[("n", data)])
                .unwrap()
                .into_array();
            let program = Program::new(spec(vec![encoded_measure(Function::Sum)]));
            let mut state = program.start(ctx.memory())?;
            #[cfg(debug_assertions)]
            let observer = super::super::native_relational_observation::Session::start();
            state.consume(&batch, ctx, 32)?;
            #[cfg(debug_assertions)]
            assert_eq!(observer.finish().encoded_integer_rows, 0);
            assert_eq!(state.states.values[0].count, 2049);
            let NumericAggregateSum::ExactInteger(sum) = state.states.values[0].sum else {
                panic!("ordinary sum lost its precision")
            };
            assert_eq!(sum.into_i128(), i128::from(i64::MAX) + 2048 * 3);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_signed_frame_reconstructs_before_widening() {
    use vortex::encodings::fastlanes::{BitPackedData, FoR};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let base = i32::MAX - 3;
            let deltas = (0..2050).map(|row| row % 8).collect::<Vec<i32>>();
            let expected = deltas
                .iter()
                .map(|&delta| i128::from(delta.wrapping_add(base)))
                .sum::<i128>();
            let input = PrimitiveArray::from_iter(deltas).into_array();
            let packed =
                BitPackedData::encode(&input, 3, &mut ctx.native_session().create_execution_ctx())
                    .unwrap()
                    .into_array();
            let data = FoR::try_new(packed, base.into()).unwrap().into_array();
            let batch = StructArray::from_fields(&[("n", data)])
                .unwrap()
                .into_array();
            let mut sum = encoded_measure(Function::Sum);
            sum.input_ptype = Some(PType::I32);
            let program = Program::new(spec(vec![sum]));
            let mut state = program.start(ctx.memory())?;
            #[cfg(debug_assertions)]
            let observer = super::super::native_relational_observation::Session::start();
            state.consume(&batch, ctx, 32)?;
            #[cfg(debug_assertions)]
            assert_eq!(observer.finish().encoded_integer_values, 2050);
            assert_eq!(state.states.values[0].count, 2050);
            let NumericAggregateSum::ExactInteger(sum) = state.states.values[0].sum else {
                panic!("narrow frame lost its exact total")
            };
            assert_eq!(sum.into_i128(), expected);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
}
