//! Range-local exact sets must union values after remapping group identities.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use std::ops::Range;
use vortex::array::arrays::{BoolArray, DictArray, PrimitiveArray, VarBinViewArray};

#[path = "native_relational_aggregate_integer_distinct_tests.rs"]
mod integer_distinct_tests;

fn measure(function: Function, column: Option<&str>, dtype: DType) -> Measure {
    let distinct = function == Function::CountDistinct;
    Measure {
        function,
        column: column.map(str::to_owned),
        secondary_column: None,
        quantile_level: None,
        separator: None,
        filter_column: None,
        selection: None,
        dtype,
        input_ptype: (column == Some("n")).then_some(PType::I64),
        decimal_source: None,
        decimal_output: None,
        distinct_fields: if distinct {
            vec![
                (
                    "group".into(),
                    DType::Primitive(PType::U64, Nullability::NonNullable),
                ),
                ("value".into(), DType::Utf8(Nullability::Nullable)),
            ]
            .into()
        } else {
            Arc::default()
        },
    }
}

fn specification(grouped: bool) -> Spec {
    let count_type = DType::Primitive(PType::U64, Nullability::NonNullable);
    let float_type = DType::Primitive(PType::F64, Nullability::Nullable);
    let group_type = DType::Primitive(PType::I64, Nullability::Nullable);
    let mut filtered = measure(Function::CountDistinct, Some("v"), count_type.clone());
    filtered.filter_column = Some("keep".into());
    let mut fields = if grouped {
        vec![("g".into(), group_type.clone())]
    } else {
        vec![]
    };
    fields.extend([
        ("unique".into(), count_type.clone()),
        ("same_unique".into(), count_type.clone()),
        ("filtered_unique".into(), count_type.clone()),
        ("rows".into(), count_type.clone()),
        ("sum".into(), float_type.clone()),
        ("avg".into(), float_type.clone()),
    ]);
    Spec {
        fields,
        groups: if grouped {
            vec![("g".into(), group_type)].into()
        } else {
            Arc::default()
        },
        group_names: if grouped {
            vec!["g".into()].into()
        } else {
            Arc::default()
        },
        measures: vec![
            measure(Function::CountDistinct, Some("v"), count_type.clone()),
            measure(Function::CountDistinct, Some("v"), count_type.clone()),
            filtered,
            measure(Function::Count, None, count_type),
            measure(Function::Sum, Some("n"), float_type.clone()),
            measure(Function::Avg, Some("n"), float_type),
        ],
    }
}

fn input(groups: &[Option<i64>], values: ArrayRef, keep: &[Option<bool>]) -> ArrayRef {
    let rows = groups.len();
    StructArray::try_new(
        FieldNames::from(["g", "v", "keep", "n"]),
        vec![
            PrimitiveArray::from_option_iter(groups.iter().copied()).into_array(),
            values,
            BoolArray::from_iter(keep.iter().copied()).into_array(),
            PrimitiveArray::from_iter((0..rows).map(|row| i64::try_from(row + 1).unwrap()))
                .into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn fixture(dictionary: bool) -> ArrayRef {
    let values = if dictionary {
        DictArray::try_new(
            PrimitiveArray::from_option_iter([
                Some(0_u8),
                Some(0),
                Some(1),
                Some(2),
                Some(1),
                Some(0),
                Some(3),
                Some(2),
                Some(0),
                Some(4),
                None,
                None,
            ])
            .into_array(),
            VarBinViewArray::from_iter_nullable_str([
                Some("a"),
                Some("b"),
                Some("n"),
                Some("z"),
                Some("x"),
            ])
            .into_array(),
        )
        .unwrap()
        .into_array()
    } else {
        VarBinViewArray::from_iter_nullable_str([
            Some("a"),
            Some("a"),
            Some("b"),
            Some("n"),
            Some("b"),
            Some("a"),
            Some("z"),
            Some("n"),
            Some("a"),
            Some("x"),
            None,
            None,
        ])
        .into_array()
    };
    input(
        &[
            Some(2),
            Some(1),
            Some(2),
            None,
            Some(1),
            Some(2),
            Some(3),
            None,
            Some(1),
            Some(3),
            Some(4),
            Some(4),
        ],
        values,
        &[
            Some(true),
            Some(true),
            Some(false),
            Some(true),
            Some(false),
            Some(true),
            Some(false),
            None,
            Some(true),
            Some(true),
            Some(true),
            None,
        ],
    )
}

fn output(
    aggregate: &Aggregate<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<Vec<Vec<Cell>>> {
    let mut result = Vec::new();
    aggregate.finish(context, 2, &mut |array| {
        let columns = aggregate
            .spec
            .fields
            .iter()
            .map(|(name, _)| keys(&logical_field_from_native_array(&array, name)?, context))
            .collect::<Result<Vec<_>>>()?;
        for row in 0..array.len() {
            result.push(
                columns
                    .iter()
                    .map(|column| column.raw_cell(row))
                    .collect::<Result<_>>()?,
            );
        }
        Ok(())
    })?;
    Ok(result)
}

fn merged(
    spec: &Program,
    array: &ArrayRef,
    ranges: &[Range<usize>],
    context: &NativeExecutionContext<'_>,
) -> Result<Vec<Vec<Cell>>> {
    assert!(spec.mergeable);
    let mut aggregate = spec.start(context.memory())?;
    for range in ranges {
        let mut partial = spec.start(context.memory())?;
        if range.is_empty() {
            partial.consume(
                &array.slice(range.clone()).map_err(vortex_error)?,
                context,
                2,
            )?;
        } else {
            // Persistent range state spans several decoder batches. The merge
            // sees only unique partial pairs, with unrelated local group IDs.
            for start in (range.start..range.end).step_by(2) {
                partial.consume(
                    &array
                        .slice(start..(start + 2).min(range.end))
                        .map_err(vortex_error)?,
                    context,
                    2,
                )?;
            }
        }
        aggregate.merge_from(partial, context, 2)?;
    }
    output(&aggregate, context)
}

fn counts_and_totals(unique: u64, filtered: u64, count: u64, sum: f64) -> Vec<Cell> {
    vec![
        Cell::NonnegativeInteger(unique),
        Cell::NonnegativeInteger(unique),
        Cell::NonnegativeInteger(filtered),
        Cell::NonnegativeInteger(count),
        Cell::Float(sum.to_bits()),
        Cell::Float((sum / f64::from(u32::try_from(count).unwrap())).to_bits()),
    ]
}

fn integer_distinct_spec(function: Function) -> Spec {
    let mut spec = specification(true);
    spec.fields.truncate(2);
    spec.measures.truncate(1);
    let value = DType::Primitive(PType::I64, Nullability::Nullable);
    let m = &mut spec.measures[0];
    m.function = function;
    m.input_ptype = Some(PType::I64);
    Arc::make_mut(&mut m.distinct_fields)[1].1 = value;
    if function != Function::CountDistinct {
        m.dtype = DType::Primitive(PType::F64, Nullability::Nullable);
        spec.fields[1].1 = m.dtype.clone();
    }
    spec
}

#[test]
fn distinct_contribution_integer_pairs_keep_checked_totals_and_remapped_counts() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let make_batch = |groups: [Option<i64>; 6], values: [Option<i64>; 6]| {
                let groups = groups.into_iter().cycle().take(6144).collect::<Vec<_>>();
                input(
                    &groups,
                    PrimitiveArray::from_option_iter(values.into_iter().cycle().take(6144))
                        .into_array(),
                    &vec![Some(true); groups.len()],
                )
            };
            let a = make_batch(
                [Some(7), None, Some(7), None, Some(7), Some(9)],
                [Some(-3), Some(-3), Some(2), None, Some(-3), None],
            );
            let b = make_batch(
                [None, Some(9), Some(7), None, Some(7), Some(7)],
                [Some(3), None, Some(2), Some(-3), Some(7), Some(-3)],
            );
            for function in [
                Function::SumDistinct,
                Function::AvgDistinct,
                Function::CountDistinct,
            ] {
                let program = Program::new(integer_distinct_spec(function));
                let mut serial = program.start(context.memory())?;
                for array in [&a, &b, &a, &b] {
                    serial.consume(array, context, 1)?;
                }
                let pair = |count: u32, sum: f64| match function {
                    Function::CountDistinct => Cell::NonnegativeInteger(u64::from(count)),
                    _ if count == 0 => Cell::Null,
                    Function::SumDistinct => Cell::Float(sum.to_bits()),
                    _ => Cell::Float((sum / f64::from(count)).to_bits()),
                };
                let expected = vec![
                    vec![Cell::NonnegativeInteger(7), pair(3, 6.0)],
                    vec![Cell::Null, pair(2, 0.0)],
                    vec![Cell::NonnegativeInteger(9), pair(0, 0.0)],
                ];
                assert_eq!(output(&serial, context)?, expected);
                assert_eq!(program.mergeable, function == Function::CountDistinct);
                if program.mergeable {
                    let mut target = program.start(context.memory())?;
                    target.consume(&a, context, 2)?;
                    for input in [&b, &a] {
                        let mut partial = program.start(context.memory())?;
                        partial.consume(input, context, 2)?;
                        target.merge_from(partial, context, 2)?;
                    }
                    assert_eq!(output(&target, context)?, expected);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn count_distinct_range_merge_unions_overlaps_filters_and_canonical_measures() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for grouped in [false, true] {
                for dictionary in [false, true] {
                    let spec = Program::new(specification(grouped));
                    let array = fixture(dictionary);
                    let mut serial = spec.start(context.memory())?;
                    serial.consume(&array, context, 2)?;
                    let actual = merged(&spec, &array, &[0..0, 0..4, 4..4, 4..7, 7..12], context)?;
                    #[cfg(debug_assertions)]
                    let observation = super::super::native_relational_observation::Session::start();
                    assert_eq!(actual, output(&serial, context)?);
                    #[cfg(debug_assertions)]
                    // Two aliases, filtered distinct and row count share the
                    // result builder, even when the aliases also share state.
                    compact_tests::assert_count_output(
                        &observation.finish(),
                        actual.len() as u64 * 4,
                    );
                    let expected = if grouped {
                        [
                            (Cell::NonnegativeInteger(2), 2, 1, 3, 10.0),
                            (Cell::NonnegativeInteger(1), 2, 1, 3, 16.0),
                            (Cell::Null, 1, 1, 2, 12.0),
                            (Cell::NonnegativeInteger(3), 2, 1, 2, 17.0),
                            (Cell::NonnegativeInteger(4), 0, 0, 2, 23.0),
                        ]
                        .into_iter()
                        .map(|(group, unique, filtered, count, sum)| {
                            let mut row = vec![group];
                            row.extend(counts_and_totals(unique, filtered, count, sum));
                            row
                        })
                        .collect::<Vec<_>>()
                    } else {
                        vec![counts_and_totals(5, 3, 12, 78.0)]
                    };
                    assert_eq!(
                        actual, expected,
                        "grouped={grouped}, dictionary={dictionary}"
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
fn ordered_merge_tree_unions_rotated_dictionary_labels_across_skewed_partials() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let program = Program::new(specification(true));
            let mut serial = program.start(context.memory())?;
            let mut flat = program.start(context.memory())?;
            let mut leaves = Vec::new();
            let mut expected = [0_u64; 2];
            let mut sums = [0_u32; 2];
            // Codes 0 and 2 refer to equal labels. Every other batch moves
            // them, reverses first-seen group order and changes the filter.
            for part in 0..4 {
                let reversed = part % 2 != 0;
                let mut local = program.start(context.memory())?;
                let mut direct = program.start(context.memory())?;
                for tail in [false, true] {
                    let n = if tail { 5 } else { 513 };
                    let mut groups = vec![Some(7); n];
                    groups[usize::from(!reversed)] = None;
                    let mut labels = [Some("a"), Some("b"), Some("a"), None];
                    labels.rotate_right((part + usize::from(tail)) % 4);
                    let codes = (0..n).map(|i| (i % 13 != 12).then_some([0_u8, 1, 2, 3][i % 4]));
                    let encoded = DictArray::try_new(
                        PrimitiveArray::from_option_iter(codes.clone()).into_array(),
                        VarBinViewArray::from_iter_nullable_str(labels).into_array(),
                    )
                    .unwrap()
                    .into_array();
                    let decoded = VarBinViewArray::from_iter_nullable_str(
                        codes.map(|code| code.and_then(|code| labels[usize::from(code)])),
                    )
                    .into_array();
                    let keep = (0..n)
                        .map(|i| (i % 3 != 2).then_some(!tail))
                        .collect::<Vec<_>>();
                    let array = input(&groups, encoded, &keep);
                    serial.consume(&input(&groups, decoded, &keep), context, 64)?;
                    local.consume(&array, context, 64)?;
                    direct.consume(&array, context, 64)?;
                    for (row, key) in groups.iter().enumerate() {
                        let i = usize::from(key.is_none());
                        expected[i] += 1;
                        sums[i] += u32::try_from(row + 1).unwrap();
                    }
                }
                flat.merge_from(direct, context, 64)?;
                leaves.push(local);
            }
            let [mut left, second, mut right, last]: [_; 4] =
                leaves.try_into().unwrap_or_else(|_| unreachable!());
            left.merge_from(second, context, 64)?;
            right.merge_from(last, context, 64)?;
            left.merge_from(right, context, 64)?;
            let answer = [Cell::NonnegativeInteger(7), Cell::Null]
                .into_iter()
                .enumerate()
                .map(|(index, key)| {
                    let mut row = vec![key];
                    // The sparse NULL group sees "a" only in filtered-out tails.
                    row.extend(counts_and_totals(
                        2,
                        if index == 0 { 2 } else { 1 },
                        expected[index],
                        f64::from(sums[index]),
                    ));
                    row
                })
                .collect::<Vec<_>>();
            for result in [serial, flat, left] {
                assert_eq!(output(&result, context)?, answer);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn one_bound_aggregate_shares_key_layouts_and_slots_without_sharing_live_state() {
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut program = Program::new(specification(true));
            assert!(program.mergeable);
            let fields = program.unique_output_fields().unwrap();
            fields[1].0 = "renamed".into();
            let peer = program.clone();
            assert!(program.unique_output_fields().is_none());
            let mut first = program.start(context.memory())?;
            let mut second = peer.start(context.memory())?;
            assert_eq!(Arc::strong_count(&program.spec), 4);
            assert_eq!(first.spec.fields[1].0, "renamed");
            assert_eq!(
                &**first.canonical_slots.as_ref().unwrap(),
                &[0, 0, 2, 3, 4, 4]
            );
            assert!(Arc::ptr_eq(
                first.canonical_slots.as_ref().unwrap(),
                second.canonical_slots.as_ref().unwrap()
            ));
            // One layout on the declaration, and one handle per active set. The
            // duplicate DISTINCT measure has no set of its own.
            assert_eq!(Arc::strong_count(&program.groups), 3);
            assert_eq!(Arc::strong_count(&program.group_names), 3);
            for (measure, expected) in program.measures[..3].iter().zip([3, 1, 3]) {
                assert_eq!(Arc::strong_count(&measure.distinct_fields), expected);
            }
            let input = fixture(true);
            first.consume(&input.slice(0..4).map_err(vortex_error)?, context, 2)?;
            assert_eq!(output(&second, context)?.len(), 0);
            second.consume(&input.slice(4..12).map_err(vortex_error)?, context, 2)?;
            first.merge_from(second, context, 2)?;
            let mut whole = program.start(context.memory())?;
            whole.consume(&input, context, 2)?;
            assert_eq!(output(&first, context)?, output(&whole, context)?);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn partials_bound_to_different_filters_are_rejected_before_mutation() {
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let target_spec = Program::new(specification(false));
            let mut source_spec = specification(false);
            source_spec.measures[0].filter_column = Some("keep".into());
            source_spec.measures[1].filter_column = Some("keep".into());
            source_spec.measures[2].filter_column = None;
            let source_spec = Program::new(source_spec);
            let mut target = target_spec.start(context.memory())?;
            let mut source = source_spec.start(context.memory())?;
            source.consume(&fixture(false), context, 3)?;
            let before = output(&target, context)?;
            let failure = target.merge_from(source, context, 3).unwrap_err();
            assert!(
                failure.to_string().contains("same bound aggregate"),
                "{failure}"
            );
            assert_eq!(output(&target, context)?, before);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn count_distinct_range_merge_preserves_empty_and_all_null_results() {
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let array = input(
                &[Some(2), Some(1), Some(2), None, Some(1), None],
                VarBinViewArray::from_iter_nullable_str([None::<&str>; 6]).into_array(),
                &[Some(true); 6],
            );
            for grouped in [false, true] {
                let spec = Program::new(specification(grouped));
                for (input, ranges) in [
                    (array.clone(), vec![0..2, 2..2, 2..6]),
                    (array.slice(0..0).map_err(vortex_error)?, vec![0..0, 0..0]),
                ] {
                    let mut serial = spec.start(context.memory())?;
                    serial.consume(&input, context, 2)?;
                    let actual = merged(&spec, &input, &ranges, context)?;
                    assert_eq!(actual, output(&serial, context)?);
                    for row in actual {
                        let offset = usize::from(grouped);
                        assert_eq!(
                            &row[offset..offset + 3],
                            &[
                                Cell::NonnegativeInteger(0),
                                Cell::NonnegativeInteger(0),
                                Cell::NonnegativeInteger(0),
                            ],
                        );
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
fn count_distinct_range_merge_releases_memory_on_budget_and_cancellation_errors() {
    for cancel in [false, true] {
        let session = ResidentVortexSession::new(4 << 20, 2).unwrap();
        let memory = session.memory().clone();
        let cancellation = CancellationToken::default();
        let completion = session.with_native_execution_context(&cancellation, |context| {
            let spec = Program::new(specification(true));
            let array = fixture(false);
            let mut target = spec.start(context.memory())?;
            let mut source = spec.start(context.memory())?;
            target.consume(&array.slice(0..4).map_err(vortex_error)?, context, 2)?;
            source.consume(&array.slice(4..12).map_err(vortex_error)?, context, 2)?;
            let pressure = if cancel {
                cancellation.cancel();
                None
            } else {
                let snapshot = memory.snapshot();
                Some(memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes)?)
            };
            let error = target.merge_from(source, context, 2).unwrap_err();
            if !cancel {
                assert!(error.to_string().contains("reservation denied"), "{error}");
            }
            drop(pressure);
            Ok(())
        });
        if cancel {
            assert!(completion.is_err());
        } else {
            completion.unwrap();
        }
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn count_distinct_range_merge_preserves_floating_key_identity() {
    let session = ResidentVortexSession::new(4 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut spec = specification(false);
            spec.measures.truncate(1);
            spec.fields.truncate(1);
            Arc::make_mut(&mut spec.measures[0].distinct_fields)[1].1 =
                DType::Primitive(PType::F64, Nullability::Nullable);
            spec.measures[0].input_ptype = Some(PType::F64);
            let array = input(
                &[Some(1); 6],
                PrimitiveArray::from_option_iter([
                    Some(-0.0_f64),
                    None,
                    Some(1.0),
                    Some(0.0),
                    Some(1.0),
                    Some(2.0),
                ])
                .into_array(),
                &[Some(true); 6],
            );
            let spec = Program::new(spec);
            let mut serial = spec.start(context.memory())?;
            serial.consume(&array, context, 2)?;
            let actual = merged(&spec, &array, &[0..3, 3..6], context)?;
            assert_eq!(actual, output(&serial, context)?);
            assert_eq!(actual, vec![vec![Cell::NonnegativeInteger(3)]]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn count_distinct_range_merge_declines_order_sensitive_distinct_and_float_sums() {
    let mut spec = specification(false);
    assert!(spec.admits_parallel_range_merge());
    spec.measures[4].input_ptype = Some(PType::F64);
    assert!(!spec.admits_parallel_range_merge());
    spec.measures[4].input_ptype = Some(PType::I64);
    spec.measures[5].input_ptype = Some(PType::F64);
    assert!(!spec.admits_parallel_range_merge());
    spec.measures[5].input_ptype = Some(PType::I64);
    for function in [Function::SumDistinct, Function::AvgDistinct] {
        spec.measures[0].function = function;
        assert!(!spec.admits_parallel_range_merge());
    }
    spec.measures[0].function = Function::CountDistinct;
    Arc::make_mut(&mut spec.measures[0].distinct_fields).swap(0, 1);
    assert!(!spec.admits_parallel_range_merge());
    Arc::make_mut(&mut spec.measures[0].distinct_fields).swap(0, 1);
    Arc::make_mut(&mut spec.measures[0].distinct_fields)[1].1 = DType::List(
        std::sync::Arc::new(DType::Utf8(Nullability::Nullable)),
        Nullability::Nullable,
    );
    assert!(!spec.admits_parallel_range_merge());
}

#[test]
fn count_distinct_range_merge_reuses_hashes_only_for_unchanged_ordinals() {
    let session = ResidentVortexSession::new(16 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut spec = specification(true);
            spec.measures.truncate(1);
            spec.fields.truncate(2);
            let spec = Program::new(spec);
            assert!(spec.mergeable);
            let mut aggregate = spec.start(context.memory())?;
            let make = |groups: [i64; 4], names: [Option<&str>; 4]| {
                input(
                    &groups.map(Some),
                    VarBinViewArray::from_iter_nullable_str(names).into_array(),
                    &[Some(true); 4],
                )
            };
            // Adopt, repeat an identical partial, then preserve
            // two ordinals and swap two, with both overlap and fresh payload.
            let first = make([1, 2, 3, 2], [Some("a"), Some("b"), Some("c"), None]);
            let second = make([1, 3, 2, 4], [Some("a"), Some("d"), Some("b"), Some("e")]);
            for (array, reused, rehashes) in [(first.clone(), 0, 0), (first, 6, 0), (second, 6, 2)]
            {
                #[cfg(not(debug_assertions))]
                let _ = (reused, rehashes);
                let mut partial = spec.start(context.memory())?;
                partial.consume(&array, context, 2)?;
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                aggregate.merge_from(partial, context, 2)?;
                #[cfg(debug_assertions)]
                {
                    let counts = observation.finish();
                    assert_eq!(counts.key_merged_hash_reuses, reused);
                    assert_eq!(counts.variable_hash_on_demand_values, rehashes);
                    assert_eq!(counts.variable_hash_values, rehashes);
                    assert_eq!(counts.variable_hash_slot_bytes, 0);
                }
            }
            let value = Cell::NonnegativeInteger;
            assert_eq!(
                output(&aggregate, context)?,
                vec![
                    vec![value(1), value(1)],
                    vec![value(2), value(1)],
                    vec![value(3), value(2)],
                    vec![value(4), value(1)],
                ]
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
