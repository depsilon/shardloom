//! The shared typed consumer must preserve every ordered update, including
//! failure precedence and partial state, against the former scalar-cell path.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    arrays::{ChunkedArray, ConstantArray, DictArray, PrimitiveArray, VarBinViewArray},
    dtype::Nullability,
    scalar::Scalar,
};

fn scalar_spec(function: Function) -> Spec {
    Spec {
        fields: vec![(
            "total".into(),
            DType::Primitive(PType::F64, Nullability::Nullable),
        )],
        groups: Arc::default(),
        group_names: Arc::default(),
        measures: vec![Measure {
            secondary_column: None,
            filter_column: None,
            quantile_level: None,
            selection: None,
            separator: None,
            function,
            column: Some("n".into()),
            dtype: DType::Primitive(PType::F64, Nullability::Nullable),
            decimal_source: None,
            input_ptype: None,
            decimal_output: None,
            distinct_fields: Arc::default(),
        }],
    }
}

fn batch(column: ArrayRef) -> ArrayRef {
    let rows = column.len();
    StructArray::try_new(
        FieldNames::from(["n"]),
        vec![column],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn assert_same(actual: &State, expected: &State) {
    assert_eq!(actual.count, expected.count);
    let bits = |sum: NumericAggregateSum| match sum {
        NumericAggregateSum::Ordered(value) => (0, u128::from(value.to_bits()), 0),
        NumericAggregateSum::Integer { sum, correction } => {
            (1, u128::from(sum.to_bits()), correction.to_bits())
        }
        NumericAggregateSum::ExactInteger(value) => (2, value.into_i128().cast_unsigned(), 0),
    };
    assert_eq!(bits(actual.sum), bits(expected.sum));
    assert_eq!(actual.extreme, expected.extreme);
}

fn compare_owner(
    owner: &NativeNumericOwner,
    values: &KeyColumn,
    binding: &Spec,
    actual: &mut State,
    expected: &mut State,
    context: &NativeExecutionContext<'_>,
) -> Option<String> {
    if owner.is_integer() {
        owner
            .visit_integer(|row, value| {
                let reference = values
                    .raw_cell(row)
                    .and_then(|value| update(expected, &binding.measures[0], Some(value), context));
                let observed = value.map_or(Ok(()), |value| {
                    update_integer_parts(&mut actual.count, &mut actual.sum, value)
                });
                assert_eq!(
                    observed.as_ref().err().map(ToString::to_string),
                    reference.as_ref().err().map(ToString::to_string)
                );
                assert_same(actual, expected);
                observed
            })
            .err()
            .map(|failure| failure.to_string())
    } else {
        owner
            .visit_numeric(|row, value, integer| {
                let reference = values
                    .raw_cell(row)
                    .and_then(|value| update(expected, &binding.measures[0], Some(value), context));
                let observed = value.map_or(Ok(()), |value| {
                    update_numeric(actual, value, integer, shardloom_core::FloatPolicy::Strict)
                });
                assert_eq!(
                    observed.as_ref().err().map(ToString::to_string),
                    reference.as_ref().err().map(ToString::to_string)
                );
                assert_same(actual, expected);
                observed
            })
            .err()
            .map(|failure| failure.to_string())
    }
}

fn compare(column: &ArrayRef, count: u64) {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let values = keys(column, context)?;
            let KeyColumn::Numeric(owner) = &values else {
                panic!("expected numeric owner")
            };
            for function in [Function::Sum, Function::Avg] {
                let binding = scalar_spec(function);
                let mut actual = State {
                    count,
                    ..State::default()
                };
                let mut expected = State {
                    count,
                    ..State::default()
                };
                let error = compare_owner(
                    owner,
                    &values,
                    &binding,
                    &mut actual,
                    &mut expected,
                    context,
                );
                let mut aggregate = Aggregate::new(&binding, context.memory())?;
                aggregate.states.values[0].count = count;
                let observed = aggregate.consume(&batch(column.clone()), context, 2);
                assert_eq!(observed.err().map(|failure| failure.to_string()), error);
                assert_same(&aggregate.states.values[0], &expected);
                let mut mapping = ReservedVec::new(context.memory())?;
                mapping.reserve(column.len())?;
                mapping.values.extend((0..column.len()).map(|row| row % 3));
                let ordinals = GroupOrdinals::Grouped(mapping);
                let mut actual = (0..6)
                    .map(|_| State {
                        count,
                        ..State::default()
                    })
                    .collect::<Vec<_>>();
                let mut expected = (0..6)
                    .map(|_| State {
                        count,
                        ..State::default()
                    })
                    .collect::<Vec<_>>();
                let mut error = None;
                for (row, group) in ordinals.iter() {
                    if let Err(failure) = values.raw_cell(row).and_then(|value| {
                        update(
                            &mut expected[group * 2 + 1],
                            &binding.measures[0],
                            Some(value),
                            context,
                        )
                    }) {
                        error = Some(failure.to_string());
                        break;
                    }
                }
                let retained = memory.snapshot().reserved_bytes;
                let observed =
                    accumulate_numeric(&mut actual, &ordinals, 2, 1, owner, None, context);
                assert_eq!(observed.err().map(|failure| failure.to_string()), error);
                for (actual, expected) in actual.iter().zip(&expected) {
                    assert_same(actual, expected);
                }
                assert_eq!(memory.snapshot().reserved_bytes, retained);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_integer_blocks_keep_sliced_validity_exact_prefixes_and_selection_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let source = PrimitiveArray::from_option_iter((0..3210).map(|row| match row % 257 {
                0..=69 => None,
                71 => Some(i64::MAX),
                72 => Some(i64::MIN),
                _ => Some(i64::from(row)),
            }))
            .into_array();
            let mut actual = State::default();
            let mut expected = State::default();
            let mut inputs = 0_u64;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            for array in [
                source.slice(3..3136).unwrap(),
                source.slice(63..1087).unwrap(),
                PrimitiveArray::from_iter([i64::MAX; 1025]).into_array(),
                PrimitiveArray::from_iter([i64::MIN; 1025]).into_array(),
                PrimitiveArray::from_option_iter([None::<i16>; 1065]).into_array(),
                PrimitiveArray::from_iter([u32::MAX; 65]).into_array(),
            ] {
                let KeyColumn::Numeric(owner) = keys(&array, context)? else {
                    panic!("numeric owner")
                };
                let selected = [owner.len() - 1, 0, 0, 6, 14, 2, 1, 9];
                for rows in [None, Some(selected.as_slice())] {
                    let len = rows.map_or(owner.len(), <[usize]>::len);
                    let before = memory.snapshot();
                    accumulate_numeric(
                        std::slice::from_mut(&mut actual),
                        &GroupOrdinals::Scalar(len),
                        1,
                        0,
                        &owner,
                        rows,
                        context,
                    )?;
                    assert_eq!(before.reserved_bytes, memory.snapshot().reserved_bytes);
                    assert_eq!(
                        before.peak_reserved_bytes,
                        memory.snapshot().peak_reserved_bytes
                    );
                    inputs += len as u64;
                    for row in 0..len {
                        if let Some(value) = owner.integer_ordinal(rows.map_or(row, |r| r[row]))? {
                            update_integer_parts(&mut expected.count, &mut expected.sum, value)?;
                        }
                    }
                    assert_same(&actual, &expected);
                }
            }
            assert!(inputs > 7000);
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.aggregate_integer_total_rows, inputs);
                assert_eq!(counts.aggregate_numeric_bound_rows, inputs);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn scalar_integer_totals_preserve_rejected_prefixes_and_nonexact_states() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let array =
                PrimitiveArray::from_option_iter([Some(11i64), None, Some(-7)]).into_array();
            let KeyColumn::Numeric(owner) = keys(&array, context)? else {
                panic!("numeric owner")
            };
            let run = |state: &mut State, rows: Option<&[usize]>| {
                accumulate_numeric(
                    std::slice::from_mut(state),
                    &GroupOrdinals::Scalar(rows.map_or(3, <[usize]>::len)),
                    1,
                    0,
                    &owner,
                    rows,
                    context,
                )
            };
            let mut actual = State::default();
            let err = run(&mut actual, Some(&[2, 1, 2, 3, 0])).unwrap_err();
            assert!(
                err.to_string().contains("row index was out of bounds"),
                "{err}"
            );
            assert_same(
                &actual,
                &State {
                    count: 2,
                    sum: NumericAggregateSum::exact_integer(-14),
                    ..State::default()
                },
            );
            actual.count = u64::MAX - 1;
            let err = run(&mut actual, None).unwrap_err();
            assert!(
                err.to_string().contains("aggregate count overflow"),
                "{err}"
            );
            assert_same(
                &actual,
                &State {
                    count: u64::MAX,
                    sum: NumericAggregateSum::exact_integer(-3),
                    ..State::default()
                },
            );

            for sum in [
                NumericAggregateSum::Ordered(2.75),
                NumericAggregateSum::exact_integer(i128::MAX),
            ] {
                let mut actual = State {
                    count: 1,
                    sum,
                    ..State::default()
                };
                let mut expected = actual.clone();
                for value in [11, -7] {
                    update_integer_parts(&mut expected.count, &mut expected.sum, value)?;
                }
                run(&mut actual, None)?;
                assert_same(&actual, &expected);
            }
            let unsigned = PrimitiveArray::from_iter([u64::MAX, u64::MAX, 1]).into_array();
            let KeyColumn::Numeric(unsigned) = keys(&unsigned, context)? else {
                panic!("numeric owner")
            };
            let mut state = State {
                count: u64::MAX / 2,
                sum: NumericAggregateSum::exact_integer(i128::MAX - 3),
                ..State::default()
            };
            let mut expected = state.clone();
            for value in [u64::MAX, u64::MAX, 1] {
                update_integer_parts(&mut expected.count, &mut expected.sum, i128::from(value))?;
            }
            accumulate_numeric(
                std::slice::from_mut(&mut state),
                &GroupOrdinals::Scalar(3),
                1,
                0,
                &unsigned,
                None,
                context,
            )?;
            assert_same(&state, &expected);
            Ok(())
        })
        .unwrap();
}

#[test]
fn numeric_match_positions_keep_repeats_order_and_partial_state_on_error() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for column in [
                PrimitiveArray::from_option_iter([
                    None,
                    Some(i64::MIN),
                    Some(i64::MAX),
                    Some(7),
                    Some(-7),
                ])
                .into_array(),
                PrimitiveArray::from_option_iter([
                    None,
                    Some(-1.0e24),
                    Some(1.0e24),
                    Some(7.0),
                    Some(f64::INFINITY),
                ])
                .into_array(),
            ] {
                let values = keys(&column, context)?;
                let KeyColumn::Numeric(owner) = &values else {
                    panic!("numeric owner")
                };
                let binding = scalar_spec(Function::Sum);
                let rows = [2, 0, 3, 3, 1, 3, 4, 2];
                let mut groups = ReservedVec::new(context.memory())?;
                for group in [1, 0, 1, 0, 1, 1, 1, 0] {
                    groups.push(group)?;
                }
                for ordinals in [
                    GroupOrdinals::Grouped(groups),
                    GroupOrdinals::Scalar(rows.len()),
                ] {
                    let mut actual = vec![State::default(); 4];
                    let mut expected = actual.clone();
                    let before = memory.snapshot();
                    let reference = ordinals.iter().try_for_each(|(row, group)| {
                        let value = values.raw_cell(rows[row])?;
                        update(
                            &mut expected[group * 2 + 1],
                            &binding.measures[0],
                            Some(value),
                            context,
                        )
                    });
                    let observed = accumulate_numeric(
                        &mut actual,
                        &ordinals,
                        2,
                        1,
                        owner,
                        Some(&rows),
                        context,
                    );
                    assert_eq!(
                        reference.err().map(|e| e.to_string()),
                        observed.err().map(|e| e.to_string())
                    );
                    for (actual, expected) in actual.iter().zip(&expected) {
                        assert_same(actual, expected);
                    }
                    assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                    assert_eq!(
                        memory.snapshot().peak_reserved_bytes,
                        before.peak_reserved_bytes
                    );
                    let short = accumulate_numeric(
                        &mut actual,
                        &ordinals,
                        2,
                        1,
                        owner,
                        Some(&rows[1..]),
                        context,
                    );
                    assert!(
                        short
                            .unwrap_err()
                            .to_string()
                            .contains("ordinals changed row count")
                    );
                    for (actual, expected) in actual.iter().zip(&expected) {
                        assert_same(actual, expected);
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
fn composed_numeric_consumer_matches_every_physical_type_and_validity_shape() {
    macro_rules! check {
        ($type:ty) => {
            check!($type, 1)
        };
        ($type:ty, $one:expr) => {{
            let direct = PrimitiveArray::from_iter([<$type>::MIN, $one, <$type>::MAX]).into_array();
            compare(&direct, 0);
            let nullable = PrimitiveArray::from_option_iter([
                Some(<$type>::MAX),
                None,
                Some(<$type>::MIN),
                Some($one),
                None,
            ])
            .into_array();
            compare(&nullable, 0);
            compare(&nullable.slice(1..4).unwrap(), 0);
            compare(&nullable.slice(2..2).unwrap(), 0);
            compare(
                &PrimitiveArray::from_option_iter([None::<$type>; 3]).into_array(),
                0,
            );
        }};
    }
    check!(u8);
    check!(u16);
    check!(u32);
    check!(u64);
    check!(i8);
    check!(i16);
    check!(i32);
    check!(i64);
    check!(f32, 1.0);
    check!(f64, 1.0);
}

#[test]
fn encoded_integer_borrows_sliced_native_codes_with_two_null_domains() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let values =
        PrimitiveArray::from_option_iter([Some(7_i64), None, Some(-4), Some(7), Some(i64::MAX)])
            .into_array();
    let codes = PrimitiveArray::from_option_iter([
        Some(4_u16),
        Some(0),
        None,
        Some(2),
        Some(1),
        Some(3),
        Some(4),
    ])
    .into_array();
    let full = DictArray::try_new(codes, values).unwrap().into_array();
    let input = batch(full.slice(1..6).unwrap());
    let mut spec = scalar_spec(Function::Sum);
    spec.measures[0].input_ptype = Some(PType::I64);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Aggregate::new(&spec, context.memory())?;
            #[cfg(debug_assertions)]
            let observer = super::super::native_relational_observation::Session::start();
            aggregate.consume(&input, context, 2)?;
            #[cfg(debug_assertions)]
            {
                let stats = observer.finish();
                assert_eq!(stats.encoded_integer_rows, 5);
                assert_eq!(stats.encoded_integer_values, 3);
                assert_eq!(stats.aggregate_value_preparations, 0);
            }
            assert_eq!(aggregate.states.values[0].count, 3);
            let NumericAggregateSum::ExactInteger(total) = aggregate.states.values[0].sum else {
                panic!("expected an exact integer")
            };
            assert_eq!(total.into_i128(), 10);
            let bad = DictArray::try_new(
                PrimitiveArray::from_iter((0..2049).map(|i| if i == 2048 { 2_u8 } else { 0 }))
                    .into_array(),
                PrimitiveArray::from_iter([1_i64, 2]).into_array(),
            )
            .unwrap()
            .into_array();
            let error = aggregate.consume(&batch(bad), context, 64).unwrap_err();
            assert!(error.to_string().contains("dictionary code"), "{error}");
            assert_eq!(aggregate.states.values[0].count, 3);
            let constant = ConstantArray::new(Scalar::from(-2_i64), 1027).into_array();
            aggregate.consume(&batch(constant), context, 2)?;
            assert_eq!(aggregate.states.values[0].count, 1030);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_large_nullable_runs_fit_without_expanding_the_batch() {
    use vortex::encodings::runend::RunEnd;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let mut spec = scalar_spec(Function::Sum);
    spec.measures[0].input_ptype = Some(PType::I32);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let mut aggregate = Aggregate::new(&spec, context.memory())?;
            let credit = pool.snapshot().reserved_bytes;
            let runs = RunEnd::try_new(
                PrimitiveArray::from_iter([1_u32, 10_000_001, 30_000_001, 40_000_001]).into_array(),
                PrimitiveArray::from_option_iter([None, Some(i32::MAX), None, Some(i32::MIN)])
                    .into_array(),
                &mut execution,
            )
            .unwrap()
            .into_array();
            aggregate.consume(&batch(runs), context, 1024)?;
            assert_eq!(aggregate.states.values[0].count, 20_000_000);
            let NumericAggregateSum::ExactInteger(total) = aggregate.states.values[0].sum else {
                panic!("expected exact total")
            };
            assert_eq!(total.into_i128(), -10_000_000);
            assert_eq!(pool.snapshot().reserved_bytes, credit);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_block_refuses_count_overflow_before_a_tile() {
    let mut reduction = integer_blocks::SignedReduction::default();
    reduction.total.count = u64::MAX - 1;
    assert!(reduction.repeat::<false>(1, 2).is_err());
    assert!(
        reduction
            .codes::<false, _, _>(
                &[0_u8, 0],
                &[7_i64],
                |_| true,
                |_| true,
                std::convert::identity
            )
            .is_err()
    );
    assert_eq!(reduction.total.count, u64::MAX - 1);
    assert_eq!(reduction.total.sum, 0);
    reduction.repeat::<false>(i64::MIN, 1).unwrap();
    assert_eq!(reduction.total.count, u64::MAX);
    assert_eq!(reduction.total.sum, i128::from(i64::MIN));
}

#[test]
fn composed_numeric_consumer_preserves_dictionary_constant_and_chunked_inputs() {
    let values = PrimitiveArray::from_option_iter([Some(7i64), None, Some(i64::MAX)]).into_array();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_iter([2u8, 1, 0, 2, 0]).into_array(),
        values.clone(),
    )
    .unwrap()
    .into_array();
    compare(&dictionary, 0);
    compare(&dictionary.slice(1..4).unwrap(), 0);
    let chunks = ChunkedArray::try_new(
        [values.slice(0..0).unwrap(), values.clone(), values.clone()],
        values.dtype().clone(),
    )
    .unwrap()
    .into_array();
    compare(&chunks, 0);
    compare(&ConstantArray::new(Scalar::from(-7i64), 9).into_array(), 0);
    compare(
        &ConstantArray::new(Scalar::null(values.dtype().clone()), 9).into_array(),
        0,
    );
}

#[test]
fn composed_numeric_consumer_preserves_ordered_float_bits_and_failure_precedence() {
    for values in [
        vec![Some(1e16), Some(-1e16), Some(1.0)],
        vec![Some(1e16), Some(1.0), None, Some(-1e16)],
        vec![Some(-0.0), None, Some(0.0), Some(-0.0)],
        vec![Some(f64::MAX), Some(f64::MAX)],
        vec![Some(1.0), Some(f64::INFINITY)],
        vec![Some(f64::NEG_INFINITY)],
        vec![Some(f64::from_bits(0x7ff8_0000_0000_0042))],
    ] {
        compare(&PrimitiveArray::from_option_iter(values).into_array(), 0);
    }
    for value in [None, Some(1.0), Some(f64::INFINITY), Some(f64::NAN)] {
        compare(
            &PrimitiveArray::from_option_iter([value]).into_array(),
            u64::MAX,
        );
    }
    compare(
        &PrimitiveArray::from_iter([i64::MAX, 1, -i64::MAX]).into_array(),
        0,
    );
}

#[test]
fn composed_numeric_consumer_preserves_measure_order_and_releases_prepared_views() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut binding = scalar_spec(Function::Sum);
            binding
                .measures
                .push(scalar_spec(Function::Avg).measures.remove(0));
            let mut aggregate = Aggregate::new(&binding, context.memory())?;
            let retained = memory.snapshot().reserved_bytes;
            let array = batch(
                PrimitiveArray::from_option_iter([Some(1e16), None, Some(-1e16)]).into_array(),
            );
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            aggregate.consume(&array, context, 2)?;
            aggregate.consume(
                &batch(PrimitiveArray::from_option_iter([Some(1.0)]).into_array()),
                context,
                2,
            )?;
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.aggregate_numeric_bound_batches, 2);
                assert_eq!(counts.aggregate_numeric_bound_rows, 4);
                assert_eq!(counts.aggregate_numeric_state_reuses, 2);
                assert_eq!(counts.aggregate_numeric_reused_rows, 4);
                assert_eq!(counts.aggregate_value_preparations, 2);
                assert_eq!(counts.aggregate_row_updates, 0);
            }
            for state in &aggregate.states.values {
                assert_eq!(state.count, 3);
                assert_eq!(state.sum.total().to_bits(), 1.0f64.to_bits());
            }
            assert_eq!(memory.snapshot().reserved_bytes, retained);
            let error = aggregate
                .consume(
                    &batch(PrimitiveArray::from_iter([2.0, f64::INFINITY]).into_array()),
                    context,
                    2,
                )
                .unwrap_err();
            assert!(error.to_string().contains("nonfinite scalar"));
            assert_eq!(aggregate.states.values[0].count, 4);
            assert_eq!(aggregate.states.values[0].sum.total(), 3.0);
            assert_eq!(aggregate.states.values[1].count, 3);
            assert_eq!(aggregate.states.values[1].sum.total(), 1.0);
            assert_eq!(memory.snapshot().reserved_bytes, retained);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn composed_numeric_consumer_binds_grouped_numeric_updates_once_per_batch() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let numbers = PrimitiveArray::from_iter([2i64, 1, 2]).into_array();
    let mut binding = scalar_spec(Function::Sum);
    binding.groups = vec![("n".into(), numbers.dtype().clone())].into();
    binding.group_names = vec!["n".into()].into();
    binding
        .fields
        .insert(0, ("n".into(), numbers.dtype().clone()));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Aggregate::new(&binding, context.memory())?;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            aggregate.consume(&batch(numbers.clone()), context, 2)?;
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.aggregate_numeric_bound_batches, 1);
                assert_eq!(counts.aggregate_numeric_bound_rows, 3);
                assert_eq!(counts.aggregate_row_updates, 0);
            }
            assert_eq!(aggregate.states.values.len(), 2);
            assert_eq!(aggregate.states.values[0].count, 2);
            assert_eq!(aggregate.states.values[0].sum.total(), 4.0);
            assert_eq!(aggregate.states.values[1].count, 1);
            assert_eq!(aggregate.states.values[1].sum.total(), 1.0);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn composed_numeric_consumer_groups_across_distinct_dictionary_domains_and_nulls() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let group_type = DType::Utf8(Nullability::Nullable);
    let mut binding = scalar_spec(Function::Sum);
    binding.groups = vec![("g".into(), group_type.clone())].into();
    binding.group_names = vec!["g".into()].into();
    binding.fields.insert(0, ("g".into(), group_type));
    binding
        .fields
        .push(("average".into(), binding.fields[1].1.clone()));
    binding
        .measures
        .push(scalar_spec(Function::Avg).measures.remove(0));
    let first = DictArray::try_new(
        PrimitiveArray::from_iter([0u8, 1, 0, 2]).into_array(),
        VarBinViewArray::from_iter_nullable_str([Some("東京"), None, Some("")]).into_array(),
    )
    .unwrap()
    .into_array();
    let second = DictArray::try_new(
        PrimitiveArray::from_iter([3u8, 0, 1, 2, 3]).into_array(),
        VarBinViewArray::from_iter_nullable_str([Some(""), Some("λ"), None, Some("東京")])
            .into_array(),
    )
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut aggregate = Aggregate::new(&binding, context.memory())?;
            for (groups, numbers) in [
                (
                    first,
                    PrimitiveArray::from_option_iter([Some(i64::MAX), None, Some(1), Some(5)])
                        .into_array(),
                ),
                (
                    second,
                    PrimitiveArray::from_option_iter([
                        Some(-i64::MAX),
                        Some(7),
                        Some(11),
                        Some(13),
                        None,
                    ])
                    .into_array(),
                ),
            ] {
                let rows = groups.len();
                let batch = StructArray::try_new(
                    FieldNames::from(["g", "n"]),
                    vec![groups, numbers],
                    rows,
                    Validity::NonNullable,
                )
                .map_err(vortex_error)?
                .into_array();
                aggregate.consume(&batch, context, 2)?;
            }
            assert_eq!(aggregate.groups.as_ref().unwrap().rows(), 4);
            let mut actual = Vec::new();
            aggregate.finish(context, 2, &mut |batch| {
                let groups = keys(&logical_field_from_native_array(&batch, "g")?, context)?;
                let totals = keys(&logical_field_from_native_array(&batch, "total")?, context)?;
                let averages = keys(
                    &logical_field_from_native_array(&batch, "average")?,
                    context,
                )?;
                for row in 0..batch.len() {
                    let group = match groups.raw_cell(row)? {
                        Cell::Null => None,
                        Cell::Utf8(bytes) => Some(std::str::from_utf8(&bytes).unwrap().to_owned()),
                        _ => panic!("unexpected group type"),
                    };
                    actual.push((
                        group,
                        number(&totals.raw_cell(row)?)?,
                        number(&averages.raw_cell(row)?)?,
                    ));
                }
                Ok(())
            })?;
            assert_eq!(
                actual,
                vec![
                    (Some("東京".into()), 1.0, 1.0 / 3.0),
                    (None, 13.0, 13.0),
                    (Some(String::new()), 12.0, 6.0),
                    (Some("λ".into()), 11.0, 11.0),
                ]
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn composed_numeric_consumer_needs_no_heap_kernel_and_checks_cancelled_null_rows() {
    for cancelled in [false, true] {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let token = CancellationToken::default();
        let result = session.with_native_execution_context(&token, |context| {
            let array = PrimitiveArray::from_option_iter(std::iter::repeat_n(None::<i64>, 2049))
                .into_array();
            let values = keys(&array, context)?;
            let KeyColumn::Numeric(owner) = &values else {
                panic!("numeric owner")
            };
            let mut state = State::default();
            let occupied =
                if cancelled {
                    token.cancel();
                    None
                } else {
                    Some(memory.reserve(
                        memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes,
                    )?)
                };
            let retained = memory.snapshot().reserved_bytes;
            let result = accumulate_numeric(
                std::slice::from_mut(&mut state),
                &GroupOrdinals::Scalar(array.len()),
                1,
                0,
                owner,
                None,
                context,
            );
            if cancelled {
                assert!(result.unwrap_err().to_string().contains("cancel"));
            } else {
                result?;
            }
            assert_same(&state, &State::default());
            assert_eq!(memory.snapshot().reserved_bytes, retained);
            let mut grouped = [State::default()];
            let rows = [2048, 0, 2048];
            let result = accumulate_numeric(
                &mut grouped,
                &GroupOrdinals::Scalar(rows.len()),
                1,
                0,
                owner,
                Some(&rows),
                context,
            );
            if cancelled {
                assert!(result.unwrap_err().to_string().contains("cancel"));
            } else {
                result?;
            }
            assert_same(&grouped[0], &State::default());
            assert_eq!(memory.snapshot().reserved_bytes, retained);
            drop(occupied);
            Ok(())
        });
        assert_eq!(result.is_err(), cancelled);
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn wide_i64_cancellation_preserves_exact_sum_and_avg_across_consumers() {
    let make_spec = |functions: &[Function], input_ptype: Option<PType>| {
        let groups = vec![(
            "g".into(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        )];
        let measures: Vec<_> = functions
            .iter()
            .map(|&function| Measure {
                secondary_column: None,
                filter_column: None,
                quantile_level: None,
                selection: None,
                separator: None,
                function,
                column: Some("n".into()),
                dtype: if function == Function::Count {
                    DType::Primitive(PType::U64, Nullability::NonNullable)
                } else {
                    DType::Primitive(PType::F64, Nullability::Nullable)
                },
                decimal_source: None,
                input_ptype,
                decimal_output: None,
                distinct_fields: Arc::default(),
            })
            .collect();
        let mut fields = groups.clone();
        fields.extend(
            measures
                .iter()
                .enumerate()
                .map(|(index, measure)| (format!("a{index}"), measure.dtype.clone())),
        );
        Spec {
            fields,
            groups: groups.into(),
            group_names: vec!["g".into()].into(),
            measures,
        }
    };
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let values = PrimitiveArray::from_iter([
                i64::MAX,
                -i64::MAX,
                11_i64,
                1_i64 << 54,
                -(1_i64 << 54),
            ])
            .into_array();
            let keys_col = PrimitiveArray::from_iter([0_i64; 5]).into_array();
            let input = StructArray::try_new(
                FieldNames::from(["g", "n"]),
                vec![keys_col, values],
                5,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();

            for function in [Function::Sum, Function::Avg] {
                let expected = if function == Function::Sum {
                    11.0_f64
                } else {
                    11.0_f64 / 5.0_f64
                };
                for (functions, input_ptype) in [
                    (vec![function], Some(PType::I64)),
                    (vec![function, Function::Count], None),
                ] {
                    let spec = make_spec(&functions, input_ptype);
                    let mut aggregate = Aggregate::new(&spec, context.memory())?;
                    aggregate.consume(&input, context, 2)?;
                    let mut observed = None;
                    aggregate.finish(context, 4, &mut |array| {
                        let column =
                            keys(&logical_field_from_native_array(&array, "a0")?, context)?;
                        observed = Some(column.raw_cell(0)?);
                        Ok(())
                    })?;
                    assert_eq!(observed, Some(Cell::Float(expected.to_bits())));
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
