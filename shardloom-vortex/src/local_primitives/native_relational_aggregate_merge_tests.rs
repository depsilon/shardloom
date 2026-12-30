use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    arrays::{PrimitiveArray, StructArray, struct_::StructArrayExt as _},
    dtype::{DecimalDType, FieldNames, Nullability},
    scalar::Scalar,
    validity::Validity,
};
use vortex::buffer::Buffer;

fn collect_scalars(
    aggregate: &Aggregate<'_>,
    context: &NativeExecutionContext<'_>,
    column: usize,
) -> Vec<Scalar> {
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    let mut values = Vec::new();
    aggregate
        .finish(context, 1024, &mut |batch| {
            let struct_array = batch.as_opt::<vortex::array::arrays::Struct>().unwrap();
            let col = struct_array.unmasked_field(column);
            for row in 0..col.len() {
                values.push(
                    col.execute_scalar(row, &mut execution)
                        .map_err(vortex_error)?,
                );
            }
            Ok(())
        })
        .unwrap();
    values
}

#[test]
fn merge_from_preserves_first_seen_negative_zero_versus_positive_zero_bits() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let float_dtype = DType::Primitive(PType::F64, Nullability::Nullable);
    for function in [Function::Min, Function::Max] {
        for (first_bits, second_bits) in [
            ((-0.0_f64).to_bits(), 0.0_f64.to_bits()),
            (0.0_f64.to_bits(), (-0.0_f64).to_bits()),
        ] {
            let mk_measure = || Measure {
                function,
                column: Some("v".into()),
                secondary_column: None,
                quantile_level: None,
                separator: None,
                filter_column: None,
                selection: None,
                dtype: float_dtype.clone(),
                input_ptype: Some(PType::F64),
                decimal_source: None,
                decimal_output: None,
                distinct_fields: Arc::default(),
            };
            let scalar_spec = Program::new(Spec {
                fields: vec![("ext".into(), float_dtype.clone())],
                groups: Arc::default(),
                group_names: Arc::default(),
                measures: vec![mk_measure()],
            });
            let batch_from = |value: f64| {
                StructArray::try_new(
                    FieldNames::from(["g", "v"]),
                    vec![
                        PrimitiveArray::from_iter([1_i64]).into_array(),
                        PrimitiveArray::from_iter([value]).into_array(),
                    ],
                    1,
                    Validity::NonNullable,
                )
                .unwrap()
                .into_array()
            };
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let b0 = batch_from(f64::from_bits(first_bits));
                    let b1 = batch_from(f64::from_bits(second_bits));
                    let mut a0 = scalar_spec.start(context.memory())?;
                    let mut a1 = scalar_spec.start(context.memory())?;
                    a0.consume(&b0, context, 1024)?;
                    a1.consume(&b1, context, 1024)?;
                    a0.merge_from(a1, context, 1024)?;
                    let actual = collect_scalars(&a0, context, 0)[0]
                        .as_primitive()
                        .typed_value::<f64>()
                        .unwrap();
                    assert_eq!(actual.to_bits(), first_bits);

                    let grouped_spec = Program::new(Spec {
                        fields: vec![
                            (
                                "g".into(),
                                DType::Primitive(PType::I64, Nullability::NonNullable),
                            ),
                            ("ext".into(), float_dtype.clone()),
                        ],
                        groups: vec![(
                            "g".into(),
                            DType::Primitive(PType::I64, Nullability::NonNullable),
                        )]
                        .into(),
                        group_names: vec!["g".into()].into(),
                        measures: vec![mk_measure()],
                    });
                    let mut g0 = grouped_spec.start(context.memory())?;
                    let mut g1 = grouped_spec.start(context.memory())?;
                    g0.consume(&b0, context, 1024)?;
                    g1.consume(&b1, context, 1024)?;
                    g0.merge_from(g1, context, 1024)?;
                    let actual_grouped = collect_scalars(&g0, context, 1)[0]
                        .as_primitive()
                        .typed_value::<f64>()
                        .unwrap();
                    assert_eq!(actual_grouped.to_bits(), first_bits);
                    Ok(())
                })
                .unwrap();
        }
    }
}

fn decimal_program(grouped: bool, functions: &[Function]) -> Program {
    let source = DecimalDType::new(20, 2);
    let mut fields = Vec::new();
    if grouped {
        fields.push((
            "g".into(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        ));
    }
    let groups = fields.clone().into();
    let mut measures = Vec::new();
    for (slot, &function) in functions.iter().enumerate() {
        let dtype = if function == Function::Count {
            DType::Primitive(PType::U64, Nullability::NonNullable)
        } else {
            DType::Decimal(
                native_decimal_reduce::output_dtype(source, function.is_average()).unwrap(),
                Nullability::Nullable,
            )
        };
        fields.push((format!("m{slot}"), dtype.clone()));
        measures.push(Measure {
            function,
            column: Some("d".into()),
            secondary_column: None,
            quantile_level: None,
            separator: None,
            filter_column: None,
            selection: None,
            dtype,
            input_ptype: None,
            decimal_source: (function != Function::Count).then_some(source),
            decimal_output: None,
            distinct_fields: if function.is_distinct() {
                vec![
                    (
                        "group".into(),
                        DType::Primitive(PType::U64, Nullability::NonNullable),
                    ),
                    (
                        "value".into(),
                        DType::Decimal(source, Nullability::Nullable),
                    ),
                ]
                .into()
            } else {
                Arc::default()
            },
        });
    }
    Program::new(Spec {
        fields,
        groups,
        group_names: if grouped {
            vec!["g".into()].into()
        } else {
            Arc::default()
        },
        measures,
    })
}

fn decimal_batch(keys: &[i64], decimals: &[Option<i128>]) -> ArrayRef {
    let valid = Validity::from_iter(decimals.iter().map(Option::is_some));
    let values: Vec<i128> = decimals.iter().map(|v| v.unwrap_or(0)).collect();
    StructArray::try_new(
        FieldNames::from(["g", "d"]),
        vec![
            PrimitiveArray::from_iter(keys.iter().copied()).into_array(),
            crate::native_provider_memory::decimal::fixture(
                Buffer::from(values),
                DecimalDType::new(20, 2),
                valid,
            ),
        ],
        keys.len(),
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn decimal_results(
    aggregate: &Aggregate<'_>,
    context: &NativeExecutionContext<'_>,
    column: usize,
) -> Vec<Option<i128>> {
    collect_scalars(aggregate, context, column)
        .into_iter()
        .map(|scalar| {
            scalar
                .as_decimal()
                .decimal_value()
                .map(|value| value.cast::<i128>().unwrap())
        })
        .collect()
}

#[cfg(debug_assertions)]
#[test]
fn ordered_group_ranges_preserve_every_partial_decimal_contribution() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let program = decimal_program(true, &[Function::Sum, Function::Avg]);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            // A whole worker belongs to the last key of its predecessor.
            // The final worker both closes that key and introduces new ones.
            let mut combined = None::<Aggregate<'_>>;
            let mut totals = vec![None; 4096];
            let mut expected = Vec::new();
            let observed = Session::start();
            for rows in [0_usize..8193, 8193..8195, 8195..12289, 12289..16384] {
                let mut keys = Vec::new();
                let mut values = Vec::new();
                for row in rows {
                    let group = row / 4;
                    let key = i64::try_from(group).unwrap() - 2048;
                    let value = (group % 17 != 0 && row % 7 != 0)
                        .then_some(i128::try_from(row).unwrap() * 3 - 718);
                    if let Some(value) = value {
                        *totals[group].get_or_insert(0_i128) += value;
                    }
                    keys.push(key);
                    values.push(value);
                }
                let mut worker = program.start(ctx.memory())?;
                let input = decimal_batch(&keys, &values);
                worker.consume(&input, ctx, 71)?;
                expected.push(input);
                match &mut combined {
                    Some(target) => {
                        target.merge_from(worker, ctx, 93)?;
                    }
                    None => combined = Some(worker),
                }
            }
            let counts = observed.finish();
            // Only the two-row worker is below the order admission sample.
            assert_eq!(counts.key_exact_lookups, 2);
            assert_eq!(counts.integer_directory_builds, 0);
            let combined = combined.unwrap();
            assert_eq!(decimal_results(&combined, ctx, 1), totals);
            let mut serial = program.start(ctx.memory())?;
            for input in expected {
                serial.consume(&input, ctx, 197)?;
            }
            for column in [0, 2] {
                assert_eq!(
                    collect_scalars(&combined, ctx, column),
                    collect_scalars(&serial, ctx, column)
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn ordered_partials_share_one_boundary_then_allow_late_reversals() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let program = decimal_program(true, &[Function::Sum, Function::Avg]);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for descending in [false, true] {
                let mut combined = program.start(ctx.memory())?;
                let mut serial = program.start(ctx.memory())?;
                let observations = Session::start();
                // Repeated boundary key, a whole worker of that key, an
                // independent suffix and finally a reversal onto an old key.
                for (part, range) in [0..128, 127..128, 127..256, 281..401, 100..228]
                    .into_iter()
                    .enumerate()
                {
                    let mut worker = program.start(ctx.memory())?;
                    for ordinals in range.collect::<Vec<i64>>().chunks(67) {
                        let repeat = if ordinals.len() == 1 { 151 } else { 4 };
                        let mut keys = Vec::new();
                        let mut values = Vec::new();
                        for &ordinal in ordinals {
                            let key = match ordinal {
                                0 => i64::MIN,
                                400 => i64::MAX,
                                n => n - 173,
                            };
                            for i in 0..repeat {
                                keys.push(if descending { !key } else { key });
                                values.push(
                                    (ordinal % 11 != 0 && i % 3 != 1)
                                        .then_some(i128::from(ordinal) * 27 - 6800 + part as i128),
                                );
                            }
                        }
                        let input = decimal_batch(&keys, &values);
                        worker.consume(&input, ctx, 31)?;
                        serial.consume(&input, ctx, 117)?;
                    }
                    combined.merge_from(worker, ctx, 19)?;
                    for column in 0..3 {
                        assert_eq!(
                            collect_scalars(&combined, ctx, column),
                            collect_scalars(&serial, ctx, column)
                        );
                    }
                }
                let counts = observations.finish();
                assert_eq!(counts.ordered_group_boundaries, 2);
                assert_eq!(counts.ordered_groups_appended, 128 + 120);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn merge_from_merges_decimal_sum_and_avg_identically_to_serial() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let functions = [Function::Sum, Function::Avg];
    let grouped_spec = decimal_program(true, &functions);
    let scalar_spec = decimal_program(false, &functions);
    let b0 = decimal_batch(
        &[2, 1, 2, 1, 4],
        &[Some(200), None, Some(300), Some(50), None],
    );
    let b1 = decimal_batch(&[1, 3, 2, 3], &[Some(150), Some(400), Some(400), Some(600)]);

    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut serial = grouped_spec.start(context.memory())?;
            serial.consume(&b0, context, 1024)?;
            serial.consume(&b1, context, 1024)?;
            let mut par = grouped_spec.start(context.memory())?;
            for batch in [&b0, &decimal_batch(&[], &[]), &b1] {
                let mut worker = grouped_spec.start(context.memory())?;
                worker.consume(batch, context, 1024)?;
                assert_eq!(worker.states.values.capacity(), 0);
                par.merge_from(worker, context, 1024)?;
            }

            for col in 0..3 {
                assert_eq!(
                    collect_scalars(&par, context, col),
                    collect_scalars(&serial, context, col)
                );
            }
            for reduction in [&serial, &par] {
                assert_eq!(reduction.states.values.capacity(), 0);
                assert!(reduction.compact.is_none());
                assert_eq!(reduction.decimal_totals.as_ref().unwrap().values.len(), 8);
            }
            assert_eq!(
                decimal_results(&par, context, 1),
                [Some(900), Some(200), None, Some(1000)]
            );
            let unit = 10_i128.pow(12);
            assert_eq!(
                decimal_results(&par, context, 2),
                [Some(3 * unit), Some(unit), None, Some(5 * unit)]
            );

            let mut scalar_serial = scalar_spec.start(context.memory())?;
            scalar_serial.consume(&b0, context, 1024)?;
            scalar_serial.consume(&b1, context, 1024)?;
            let mut s0 = scalar_spec.start(context.memory())?;
            s0.consume(&b0, context, 1024)?;
            let mut s1 = scalar_spec.start(context.memory())?;
            s1.consume(&b1, context, 1024)?;
            let s_empty = scalar_spec.start(context.memory())?;
            s0.merge_from(s1, context, 1024)?;
            s0.merge_from(s_empty, context, 1024)?;
            for col in 0..2 {
                assert_eq!(
                    collect_scalars(&s0, context, col),
                    collect_scalars(&scalar_serial, context, col)
                );
            }
            Ok(())
        })
        .unwrap();
}

#[cfg(debug_assertions)]
#[test]
fn decimal_blocks_use_one_merge_per_nonempty_group_instead_of_a_total_update_per_row() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let program = decimal_program(true, &[Function::Sum]);
    let rows = 4096_usize;
    let keys = (0..rows)
        .map(|row| i64::try_from(row % 5).unwrap())
        .collect::<Vec<_>>();
    let values = (0..rows)
        .map(|row| {
            (row % 5 != 3 && row % 17 != 0)
                .then_some(9_007_199_254_740_993_i128 - i128::try_from(row).unwrap())
        })
        .collect::<Vec<_>>();
    let batch = decimal_batch(&keys, &values);
    let mut expected = vec![None; 5];
    for (row, &value) in values.iter().enumerate() {
        if let Some(amount) = value {
            *expected[row % 5].get_or_insert(0_i128) += amount;
        }
    }
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut actual = program.start(ctx.memory())?;
            let observed = Session::start();
            actual.consume(&batch, ctx, 1024)?;
            let work = observed.finish();
            assert_eq!(decimal_results(&actual, ctx, 1), expected);
            assert_eq!(work.decimal_sequential_adds, 0);
            assert_eq!(work.decimal_block_rows, 4096);
            assert_eq!(work.decimal_block_merges, 16);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
#[test]
fn decimal_groups_measure_only_live_ordinals_in_each_input() {
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let program = decimal_program(true, &[Function::Sum]);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let n = 4096_usize;
            let domain: Vec<_> = (0..4096_i64).collect();
            let base = decimal_batch(&domain, &vec![Some(-10); n]);
            for pattern in ["runs", "shuffled", "sparse", "disjoint", "missing"] {
                let mut expected = vec![Some(-10_i128); n];
                let keys = (0..n)
                    .map(|i| match pattern {
                        "runs" => i / 4,
                        "shuffled" => (i * 3997) % n,
                        "sparse" => [13, 245, 1921, 3673][(i * 23 + i / 9) % 4],
                        "disjoint" => (i / 1024) * 700 + i % 9,
                        _ => i % 17,
                    })
                    .map(|i| i64::try_from(i).unwrap())
                    .collect::<Vec<_>>();
                let data = keys
                    .iter()
                    .enumerate()
                    .map(|(i, k)| {
                        let val = if i % 17 == 0 || pattern == "missing" {
                            None
                        } else {
                            Some(i128::try_from(i).unwrap() - 400)
                        };
                        if let Some(v) = val {
                            *expected[usize::try_from(*k).unwrap()].as_mut().unwrap() += v;
                        }
                        val
                    })
                    .collect::<Vec<_>>();
                let batch = decimal_batch(&keys, &data);
                let mut aggregate = program.start(ctx.memory())?;
                aggregate.consume(&base, ctx, 1024)?;
                let observation = Session::start();
                aggregate.consume(&batch, ctx, 1024)?;
                let counts = observation.finish();
                assert_eq!(decimal_results(&aggregate, ctx, 1), expected);
                assert_eq!(counts.decimal_sequential_adds, 0);
                assert_eq!(counts.decimal_block_rows, n as u64);
                // A shuffled permutation cannot collapse any live updates.
                let merges = match pattern {
                    "runs" => 1024,
                    "shuffled" => 3855,
                    "sparse" => 16,
                    "disjoint" => 36,
                    _ => 0,
                };
                assert_eq!(counts.decimal_block_merges, merges, "{pattern}");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_only_group_growth_reserves_exact_totals_and_releases_credits() {
    use crate::local_primitives::native_capacity::bytes;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let spec = decimal_program(true, &[Function::Sum, Function::Avg]);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let memory = context.memory();
            let initial = memory.snapshot().reserved_bytes;
            let mut aggregate = spec.start(memory)?;
            let groups = 4096;
            let required = bytes::<native_decimal_reduce::Total>(2 * groups)?;
            let snapshot = memory.snapshot();
            let held = memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - required)?;
            aggregate.reserve_states_for_merged(groups, context)?;
            assert_eq!(memory.snapshot().reserved_bytes, snapshot.limit_bytes);
            assert_eq!(aggregate.states.values.capacity(), 0);
            assert!(
                aggregate
                    .reserve_states_for_merged(groups + 1, context)
                    .is_err()
            );
            assert_eq!(
                aggregate.decimal_totals.as_ref().unwrap().values.len(),
                2 * groups
            );
            drop((held, aggregate));
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
}

#[test]
fn decimal_distinct_and_mixed_measures_retain_group_slots() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let large = 9_007_199_254_740_993;
    let batch = decimal_batch(&[1, 2, 1, 1], &[Some(large), None, Some(large), Some(-1)]);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (functions, sum) in [
                ([Function::Sum, Function::Count], 2 * large - 1),
                ([Function::SumDistinct, Function::AvgDistinct], large - 1),
            ] {
                let program = decimal_program(true, &functions);
                let mut agg = program.start(context.memory())?;
                agg.consume(&batch, context, 1024)?;
                assert_eq!(agg.states.values.len(), 4);
                assert_eq!(decimal_results(&agg, context, 1), [Some(sum), None]);
                if functions[1] == Function::Count {
                    assert_eq!(
                        collect_scalars(&agg, context, 2),
                        [Scalar::from(3_u64), Scalar::from(0_u64)]
                    );
                } else {
                    assert_eq!(
                        decimal_results(&agg, context, 2),
                        [Some(sum * 10_i128.pow(10) / 2), None]
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
#[allow(clippy::cast_precision_loss)]
fn merge_from_falls_back_to_restore_on_typed_compact_i128_overflow() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let spec = Program::new(Spec {
        fields: vec![
            (
                "g".into(),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ),
            (
                "s".into(),
                DType::Primitive(PType::F64, Nullability::Nullable),
            ),
        ],
        groups: vec![(
            "g".into(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        )]
        .into(),
        group_names: vec!["g".into()].into(),
        measures: vec![Measure {
            function: Function::Sum,
            column: Some("n".into()),
            secondary_column: None,
            quantile_level: None,
            separator: None,
            filter_column: None,
            selection: None,
            dtype: DType::Primitive(PType::F64, Nullability::Nullable),
            input_ptype: Some(PType::I64),
            decimal_source: None,
            decimal_output: None,
            distinct_fields: Arc::default(),
        }],
    });
    let batch = StructArray::try_new(
        FieldNames::from(["g", "n"]),
        vec![
            PrimitiveArray::from_iter([1_i64, 2_i64]).into_array(),
            PrimitiveArray::from_iter([10_i64, 20_i64]).into_array(),
        ],
        2,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut left = spec.start(context.memory())?;
            let mut right = spec.start(context.memory())?;
            left.consume(&batch, context, 1024)?;
            right.consume(&batch, context, 1024)?;
            assert!(left.compact.is_some());
            assert!(right.compact.is_some());
            // Simulate right holding an exact i128 sum just below i128::MAX so
            // left.merge_from(right) overflows i128 and exercises compact::Table::restore.
            right
                .compact
                .as_mut()
                .unwrap()
                .restore(&right.spec, &mut right.states, context)?;
            right.compact = None;
            right.states.values[0].sum = NumericAggregateSum::exact_integer(i128::MAX - 5);
            left.merge_from(right, context, 1024)?;
            assert!(left.compact.is_none());
            let total = collect_scalars(&left, context, 1)[0]
                .as_primitive()
                .typed_value::<f64>()
                .unwrap();
            assert_eq!(total, (i128::MAX - 5) as f64 + 10.0);
            Ok(())
        })
        .unwrap();
}
