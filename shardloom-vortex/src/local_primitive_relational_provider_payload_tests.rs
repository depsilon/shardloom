//! Equivalent file kernels retain the native sort's payload validation scope.

use super::*;

fn payload_fixture(width: usize, invalid_row: usize) -> Fixture {
    let mut names = vec!["rank".to_owned(), "payload".to_owned()];
    let mut values = [1.0_f64, 2.0];
    values[invalid_row] = f64::NAN;
    let mut arrays = vec![
        PrimitiveArray::from_iter([0_i64, 1]).into_array(),
        PrimitiveArray::from_iter(values).into_array(),
    ];
    for index in 2..width {
        names.push(format!("extra_{index}"));
        arrays.push(PrimitiveArray::from_iter([10_i64, 20]).into_array());
    }
    Fixture::new(
        StructArray::new(
            names.iter().map(String::as_str).collect::<FieldNames>(),
            arrays,
            2,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    )
}

#[test]
fn file_sort_kernel_preserves_hidden_and_outside_prefix_payload_errors() {
    let mut outcomes = Vec::new();
    for width in [2, 10] {
        for invalid_row in [0, 1] {
            for hide_payload in [false, true] {
                let fixture = payload_fixture(width, invalid_row);
                let input = range(sort_without_null_order(fixture.scan(), "rank"), 1, 0);
                let plan = if hide_payload {
                    project(input, vec![("rank", column("rank"))])
                } else {
                    input
                };
                for compact in [false, true] {
                    let plan = if compact {
                        plan.clone().compact_streaming()
                    } else {
                        plan.clone()
                    };
                    let mut pair = Vec::new();
                    for compiled in [true, false] {
                        let mut prepared = prepare_relational(&plan, policy()).unwrap();
                        if !compiled {
                            prepared.remove_file_kernels_for_reference().unwrap();
                        }
                        let initial = prepared.snapshot().memory.reserved_bytes;
                        let result = prepared
                            .collect_jsonl(&CancellationToken::default())
                            .map(|result| json_rows(&result))
                            .map_err(|error| error.to_string());
                        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
                        pair.push(result);
                    }
                    outcomes.push((width, invalid_row, hide_payload, compact, pair));
                }
            }
        }
    }
    for (width, invalid_row, hidden, compact, pair) in &outcomes {
        assert!(
            pair[1]
                .as_ref()
                .is_err_and(|error| error.contains("finite declared dtype")),
            "reference validation changed: width={width}, invalid={invalid_row}, hidden={hidden}, compact={compact}"
        );
    }
    let disagreements = outcomes
        .iter()
        .filter(|(_, _, _, _, pair)| pair[0] != pair[1])
        .map(|(width, invalid, hidden, compact, _)| (*width, *invalid, *hidden, *compact))
        .collect::<Vec<_>>();
    assert_eq!(disagreements, [], "file sort changed payload error scope");
}

#[test]
fn prepared_wide_prefix_keeps_earlier_ties_and_checks_the_last_loser() {
    check_ordered_ranges(policy(), 1);
}

#[test]
fn ordered_ranges_share_one_prefix_and_validate_the_last_losing_row() {
    let parallel = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    check_ordered_ranges(parallel, 2);
}

#[test]
fn ordered_file_admission_prices_only_the_readers_that_can_run() {
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(10, 1).unwrap();
    // Three source splits fit. Pricing ten readers would reject all three.
    policy.resource_envelope.memory_budget_bytes = 256 << 20;
    check_ordered_ranges(
        policy,
        shardloom_exec::compute_pool::bounded_cpu_parallelism(3) as u64,
    );
}

#[test]
fn ordered_filtered_ranges_keep_one_sort_and_publish_nullable_ties_in_input_order() {
    let rows = 65_537_u32;
    let keys: Vec<_> = (0..rows)
        .map(|i| (i % 19 != 0).then_some(u64::from(i)))
        .collect();
    let groups: Vec<_> = (0..rows).map(|i| i % 4096).collect();
    let fixture = Fixture::new(keyed(&keys, &groups), 8192);
    let filtered = project(
        filter(
            fixture.scan(),
            "amount",
            ComparisonOp::Lt,
            ScalarValue::UInt64(3),
        ),
        vec![("key", column("entity")), ("amount", column("amount"))],
    );
    let mut selected: Vec<_> = keys.iter().zip(&groups).filter(|(_, g)| **g < 3).collect();
    selected.sort_by_key(|(_, g)| **g);
    let expected: Vec<_> = selected
        .iter()
        .map(|(k, g)| serde_json::json!({"key":k,"amount":g}))
        .collect();
    let plan = sort(filtered, "amount");
    for (lanes, mib) in [(1, 1024), (4, 1024), (4, 16)] {
        let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
        policy.resource_envelope.memory_budget_bytes = mib << 20;
        let prepared = prepare_relational(&plan, policy).unwrap();
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let stopped = CancellationToken::default();
        stopped.cancel();
        assert!(prepared.collect_jsonl(&stopped).is_err());
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let execution = &result.execution;
        assert!(execution.native_io_certificate.is_certified());
        assert!(
            !execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        assert_eq!(execution.scan_rows_delivered, expected.len() as u64);
        let workers = if mib == 16 {
            1
        } else {
            shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64
        };
        assert_eq!(execution.source_workers, workers);
        assert_eq!(execution.operator_workers, 1);
        #[cfg(debug_assertions)]
        if workers > 1 {
            assert_eq!(observed.finish().file_scan_preparations, 1);
        }
        if workers > 1 {
            assert_eq!(execution.scan_batches, 9);
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn ordered_ranges_keep_the_serial_sort_under_the_existing_memory_grant() {
    let mut tight = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    tight.resource_envelope.memory_budget_bytes = 16 << 20;
    check_ordered_ranges(tight, 1);
}

fn check_ordered_ranges(policy: VortexLocalPrimitiveExecutionPolicy, expected_lanes: u64) {
    use vortex::array::{
        VortexSessionExecute as _,
        arrays::{ListArray, VarBinArray},
    };
    const N: u32 = 16_391;
    // Stable ties straddle three source batches. The NULLs come first, then
    // every 4096th key. The last row never qualifies, even with an offset.
    for invalid in [false, true] {
        let rank = PrimitiveArray::from_option_iter(
            (0..N).map(|row| (!matches!(row, 20 | 9_321)).then_some(row % 4096)),
        );
        let items = ListArray::try_new(
            PrimitiveArray::from_iter(0..N).into_array(),
            PrimitiveArray::from_iter(0..=N).into_array(),
            Validity::NonNullable,
            &mut vortex::session::VortexSession::empty().create_execution_ctx(),
        )
        .unwrap();
        let payload = PrimitiveArray::from_iter((0..N).map(|row| {
            if invalid && row == N - 1 {
                f64::NAN
            } else {
                f64::from(row)
            }
        }));
        let fixture = Fixture::new(
            StructArray::new(
                ["rank", "items", "text", "payload"].into(),
                vec![
                    rank.into_array(),
                    items.into_array(),
                    VarBinArray::from(vec!["é東京"; N as usize]).into_array(),
                    payload.into_array(),
                ],
                N as usize,
                Validity::NonNullable,
            )
            .into_array(),
            8192,
        );
        let plan = range(sort(fixture.scan(), "rank"), 5, 1);
        for current in [plan.clone(), plan.compact_streaming()] {
            let prepared = prepare_relational(&current, policy).unwrap();
            assert!(!prepared.root_has_file_kernel());
            let initial = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared.collect_jsonl(&CancellationToken::default());
            if invalid {
                assert!(
                    result
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("finite declared dtype")
                );
            } else {
                let result = result.unwrap();
                assert_eq!(result.execution.source_workers, expected_lanes);
                assert_eq!(result.execution.operator_workers, 1);
                let expected = [9321, 0, 4096, 8192, 12288].map(|row| {
                    serde_json::json!({
                        "rank": if row == 9321 { None } else { Some(0) },
                        "items": [row], "text": "é東京", "payload": f64::from(row),
                    })
                });
                assert_eq!(json_rows(&result), expected);
                let proof = &result
                    .execution
                    .native_io_certificate
                    .source_pushdown_report
                    .proof_basis;
                assert!(
                    proof
                        .split_whitespace()
                        .any(|value| value
                            == format!("streaming_ordering_prefix_rows_validated={N}"))
                );
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

fn projected_prefix_input(rows: usize, bad_last: bool) -> Fixture {
    use vortex::array::arrays::VarBinViewArray;
    let ids = (0..rows).rev().map(|i| i64::try_from(i).unwrap());
    let costs = (0..rows).map(|i| {
        if bad_last && i + 1 == rows {
            i64::MAX
        } else {
            i64::try_from(i).unwrap() - 123
        }
    });
    let names = (0..rows).map(|i| {
        if i + 1 == rows || i % 7 == 0 {
            None
        } else {
            Some(["pa", "a", "py", "é", "東京"][i % 5])
        }
    });
    Fixture::new(
        StructArray::new(
            ["row", "rank", "cost", "fee"].into(),
            vec![
                PrimitiveArray::from_iter(ids).into_array(),
                VarBinViewArray::from_iter_nullable_str(names).into_array(),
                PrimitiveArray::from_iter(costs).into_array(),
                PrimitiveArray::from_iter((0..rows).map(|i| 2 + i64::try_from(i % 3).unwrap()))
                    .into_array(),
            ],
            rows,
            Validity::NonNullable,
        )
        .into_array(),
        2048,
    )
}

fn projected_prefix_plan(fixture: &Fixture, skip: usize) -> VortexRelationalPlan {
    let value = Expression::new(
        ExprId::new("total").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(column("cost")),
            op: shardloom_core::BinaryOp::Add,
            right: Box::new(column("fee")),
        },
    );
    let input = project(
        fixture.scan(),
        vec![
            ("id", column("row")),
            ("ordering", column("rank")),
            ("value", value),
        ],
    );
    let ordered = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input,
        keys: ["ordering", "id"]
            .into_iter()
            .map(|name| VortexRelationalOrderKey {
                column: ColumnRef::new(name).unwrap(),
                descending: false,
                nulls: Some(crate::relational_query::VortexRelationalNullOrder::Last),
            })
            .collect(),
    }));
    project(
        range(ordered, 31, skip),
        vec![("id", column("id")), ("value", column("value"))],
    )
}

#[test]
fn prepared_projected_prefix_keeps_hidden_text_order_and_validates_late_arithmetic() {
    const ROWS: usize = 16_391;
    for bad_last in [true, false] {
        let fixture = projected_prefix_input(ROWS, bad_last);
        for skip in [0, 5] {
            let plan = projected_prefix_plan(&fixture, skip);
            // Every winning name is "a". Descending source positions are
            // increasing ids, including winners from the final batch.
            let expected = (0..ROWS-1).rev()
                .filter(|i| i % 5 == 1 && i % 7 != 0)
                .skip(skip).take(31)
                .map(|i| {
                    let cost = i64::try_from(i).unwrap() - 123;
                    serde_json::json!({"id": ROWS-1-i, "value": cost + 2 + i64::try_from(i % 3).unwrap()})
                })
                .collect::<Vec<_>>();
            for form in [plan.clone(), plan.compact_streaming()] {
                let prepared = prepare_relational(&form, policy()).unwrap();
                let baseline = prepared.snapshot().reserved_without_source_segment_cache();
                for pass in 1..=2 {
                    #[cfg(debug_assertions)]
                    let session =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let result = prepared.collect_jsonl(&CancellationToken::default());
                    #[cfg(debug_assertions)]
                    let work = session.finish();
                    if bad_last {
                        assert!(result.err().unwrap().to_string().contains("overflow"));
                        assert_eq!(prepared.snapshot().completed_executions, 0);
                    } else {
                        let result = result.unwrap();
                        assert_eq!(json_rows(&result), expected);
                        assert_eq!(result.execution.runtime.completed_executions, pass);
                        assert!(result.execution.native_io_certificate.is_certified());
                        let proof = &result
                            .execution
                            .native_io_certificate
                            .source_pushdown_report
                            .proof_basis;
                        assert!(
                            proof.split_whitespace().any(|fact| fact
                                == format!("streaming_ordering_prefix_rows_validated={ROWS}")),
                            "missing the exact validated row count for the streaming prefix"
                        );
                        #[cfg(debug_assertions)]
                        {
                            assert_eq!(work.sort_streaming_prefix_rows_validated, ROWS as u64);
                            assert!(work.sort_streaming_prefix_batches > 1);
                            assert!(work.sort_streaming_prefix_peak_rows <= 4 * (31 + skip) as u64);
                            assert_eq!(work.sort_output_rows_constructed, (31 + skip) as u64);
                            assert_eq!(work.sort_retained_ordinals, (31 + skip) as u64);
                        }
                    }
                    assert_eq!(
                        prepared.snapshot().reserved_without_source_segment_cache(),
                        baseline
                    );
                }
            }
        }
    }
}

#[test]
fn projected_order_defers_to_full_validation_for_fallible_values_and_missing_null_policy() {
    let nullable = projected_prefix_input(4097, false);
    let floats = payload_fixture(2, 1);
    for (fixture, key, output, expected) in [
        (&nullable, "rank", "row", "NULLS FIRST"),
        (&floats, "rank", "rank", "finite declared dtype"),
    ] {
        let mut columns = vec![("key", column(key)), ("value", subtract(output, 1))];
        if output == "rank" {
            columns.push(("payload", column("payload")));
        }
        let input = project(fixture.scan(), columns);
        let plan = range(sort_without_null_order(input, "key"), 1, 0);
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(observation.finish().sort_streaming_prefix_batches, 0);
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn projected_prefix_refunds_on_denial_or_consumer_cancellation_before_retry() {
    const ROWS: usize = 16_391;
    let fixture = projected_prefix_input(ROWS, false);
    let plan = projected_prefix_plan(&fixture, 5).compact_streaming();
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let pressure = prepared
        .session
        .memory()
        .reserve((32 << 20) - baseline - (32 << 10))
        .unwrap();
    let denied = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(denied.to_string().contains("memory"), "{denied}");
    drop(pressure);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );

    let token = CancellationToken::default();
    let cancelled = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert_eq!(cancelled.to_diagnostic().code.as_str(), "SL_CANCELLED");
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result).len(), 31);
    drop(result);
    assert_eq!(prepared.snapshot().completed_executions, 1);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn projected_order_sorts_even_when_the_initial_table_is_exactly_the_requested_prefix() {
    // A full prefix can arrive in a single small batch without compaction.
    let fixture = projected_prefix_input(36, false);
    let prepared = prepare_relational(&projected_prefix_plan(&fixture, 5), policy()).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let mut ordered = (0..36_i64)
        .map(|i| {
            let label = if i == 35 || i % 7 == 0 {
                None
            } else {
                Some(["pa", "a", "py", "é", "東京"][usize::try_from(i % 5).unwrap()])
            };
            (label.is_none(), label, 35 - i)
        })
        .collect::<Vec<_>>();
    ordered.sort_unstable();
    let expected = ordered
        .into_iter()
        .skip(5)
        .map(|(_, _, id)| {
            let i = 35 - id;
            serde_json::json!({"id": id, "value": i - 123 + 2 + i % 3})
        })
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&result), expected);
}

fn computed_order_fixture(bad_last: bool) -> (Fixture, Vec<serde_json::Value>) {
    use vortex::array::{
        arrays::{ExtensionArray, VarBinViewArray},
        dtype::Nullability,
    };
    use vortex::extension::datetime::{TimeUnit, Timestamp};
    const N: usize = 1031;
    let ids = (0..N).map(|i| {
        if bad_last && i + 1 == N {
            i64::MIN
        } else {
            i64::try_from(i).unwrap()
        }
    });
    let ranks = (0..N)
        .map(|i| i64::try_from((i * 7 + 4) % 11).unwrap())
        .collect::<Vec<_>>();
    let numeric = PrimitiveArray::from_iter(ranks.iter().copied()).into_array();
    let temporal = ExtensionArray::new(
        Timestamp::new(TimeUnit::Microseconds, Nullability::NonNullable).erased(),
        numeric.clone(),
    )
    .into_array();
    let labels = ranks
        .iter()
        .map(|rank| format!("projected order {rank:02}"))
        .collect::<Vec<_>>();
    let fixture = Fixture::new(
        StructArray::new(
            ["rank", "id", "instant", "text"].into(),
            vec![
                numeric,
                PrimitiveArray::from_iter(ids).into_array(),
                temporal,
                VarBinViewArray::from_iter_str(labels.iter().map(String::as_str)).into_array(),
            ],
            N,
            Validity::NonNullable,
        )
        .into_array(),
        113,
    );
    let mut expected = (0..N).collect::<Vec<_>>();
    expected.sort_by_key(|&row| (ranks[row], row));
    let answer = expected[5..36]
        .iter()
        .map(|&id| serde_json::json!({"id": id, "value": i64::try_from(id).unwrap() - 3}))
        .collect::<Vec<_>>();
    (fixture, answer)
}

#[test]
fn prepared_order_after_computed_projection_uses_offset_and_checks_discarded_expressions() {
    for bad_last in [false, true] {
        let (fixture, answer) = computed_order_fixture(bad_last);
        for key in ["rank", "instant", "text"] {
            let input = project(
                fixture.scan(),
                vec![
                    ("id", column("id")),
                    ("value", subtract("id", 3)),
                    ("ordering", column(key)),
                ],
            );
            let mut ordered = sort(input, "ordering");
            let VortexRelationalPlan::Sort(ref mut binding) = ordered else {
                unreachable!()
            };
            binding.keys.push(VortexRelationalOrderKey {
                column: ColumnRef::new("id").unwrap(),
                descending: false,
                nulls: None,
            });
            let plan = project(
                range(ordered, 31, 5),
                vec![("id", column("id")), ("value", column("value"))],
            );
            for compiled in [true, false] {
                let mut prepared = prepare_relational(&plan, policy()).unwrap();
                if !compiled {
                    prepared.remove_file_kernels_for_reference().unwrap();
                }
                let initial = prepared.snapshot().reserved_without_source_segment_cache();
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared.collect_jsonl(&CancellationToken::default());
                #[cfg(debug_assertions)]
                let counters = work.finish();
                if bad_last {
                    let error = result.err().unwrap().to_string();
                    assert!(error.contains("overflow"), "{error}");
                } else {
                    let result = result.unwrap();
                    assert_eq!(json_rows(&result), answer, "{key} {compiled}");
                    #[cfg(debug_assertions)]
                    {
                        assert_eq!(
                            counters.sort_retained_ordinals, 36,
                            "{key} {compiled} {counters:?}"
                        );
                        assert_eq!(counters.sort_output_rows_constructed, 36);
                        assert_eq!(
                            counters.sort_streaming_prefix_rows_validated, 1031,
                            "{key} {compiled}"
                        );
                        if key == "instant" {
                            assert!(counters.sort_numeric_prefix_comparisons > 0);
                        }
                    }
                }
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    initial
                );
            }
        }
    }
}

#[test]
fn projection_before_sort_retains_file_kernel_with_unobserved_source_payload() {
    let fixture = payload_fixture(10, 0);
    let input = project(fixture.scan(), vec![("key", column("rank"))]);
    let plan = project(
        range(sort_without_null_order(input, "key"), 1, 0),
        vec![("chosen", column("key"))],
    );
    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SortRows);
    let result = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), [serde_json::json!({"chosen": 0})]);
}

#[cfg(debug_assertions)]
#[test]
fn file_sort_kernel_reuses_one_bound_projection_for_ordered_payload() {
    use std::sync::Arc;
    use vortex::layout::layouts::{
        chunked::writer::ChunkedLayoutStrategy, flat::writer::FlatLayoutStrategy,
        struct_::StructStrategy,
    };

    let rows = StructArray::new(
        ["id", "value"].into(),
        vec![
            PrimitiveArray::from_iter((0..1_024_i64).rev()).into_array(),
            PrimitiveArray::from_iter((0..1_024_i64).rev().map(|row| row * 10)).into_array(),
        ],
        1_024,
        Validity::NonNullable,
    )
    .into_array();
    let flat = Fixture::new(rows.clone(), 128);
    let column: Arc<dyn vortex::layout::LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
    let split = StructStrategy::new(column.clone(), Arc::new(ChunkedLayoutStrategy::new(column)));
    let separate = Fixture::with_strategy(rows, 128, vec![], Arc::new(split));
    // Each flat key read already owns the payload. Independent column
    // layouts need one more segment for the three winners.
    assert_ordered_payload(&flat, 8);
    assert_ordered_payload(&separate, 9);
}

#[cfg(debug_assertions)]
fn ordered_reference(plan: &VortexRelationalPlan) -> (Vec<serde_json::Value>, String, u64) {
    let mut general = prepare_relational(plan, policy()).unwrap();
    general.remove_file_kernels_for_reference().unwrap();
    let memory = general.session.shared_memory_pool();
    // Struct layouts decode each child layout and its chunk offsets on
    // first use. Isolate that persistent footer allocation before any read.
    let before = memory.snapshot().reserved_bytes;
    let root = general.sources[0].file().footer().layout();
    for index in 0..root.nslots() {
        // The reserved validity slot is absent for a nonnullable record.
        let _ = root.slot(index).unwrap();
    }
    let metadata = memory.snapshot().reserved_bytes - before;
    let result = general
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = (
        json_rows(&result),
        result.result_schema_json.value().clone(),
        metadata,
    );
    drop((result, general));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    expected
}

#[cfg(debug_assertions)]
fn assert_ordered_payload(fixture: &Fixture, segments: u64) {
    use crate::local_primitives::native_relational_observation::Session;
    let input = filter(
        fixture.scan(),
        "id",
        ComparisonOp::GtEq,
        ScalarValue::Int64(200),
    );
    let ordered = range(sort_without_null_order(input, "id"), 3, 1);
    let plan = project(ordered, vec![("chosen", column("value"))]);
    let (rows, schema, metadata) = ordered_reference(&plan);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(prepared.root_has_file_kernel());
    let memory = prepared.session.shared_memory_pool();
    let initial = prepared.snapshot().reserved_without_source_segment_cache();
    for repeat in [false, true] {
        let observation = Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let work = observation.finish();
        assert_eq!(json_rows(&result), rows);
        assert_eq!(result.result_schema_json.value(), &schema);
        let report = result.execution.primitive_execution.as_ref().unwrap();
        assert_eq!(report.primitive_kind, VortexQueryPrimitiveKind::SortRows);
        assert!(!report.fallback_execution_allowed);
        assert_eq!(
            json_rows(&result),
            [2_010, 2_020, 2_030].map(|value| serde_json::json!({"chosen": value}))
        );
        assert_eq!(work.projection_name_bindings, 1);
        assert_eq!(work.sort_output_rows_constructed, 3);
        assert_eq!(work.sort_payload_rows_validated, 3);
        assert_eq!(work.sort_prefetched_segments, 1);
        let scans = &result.execution.native_io_certificate.file_scans;
        assert_eq!(scans.sources.len(), 1);
        let reads = &scans.sources[0];
        if repeat {
            assert!(reads.segment_reuse.cross_call_hits > 0, "{reads:?}");
            assert_eq!(reads.completed_read_requests, 0, "{reads:?}");
            assert_eq!(reads.completed_read_bytes, 0);
        } else {
            assert!(reads.completed_read_requests > 0);
            assert_eq!(reads.segment_reuse.stored_segments, segments, "{reads:?}");
            // Concurrent filter and key readers can request the same live
            // future. Count distinct provider misses after that sharing.
            assert_eq!(reads.segment_reuse.misses, segments, "{reads:?}");
            assert_eq!(reads.segment_reuse.lookups, segments, "{reads:?}");
            assert!(reads.segment_requests >= segments);
            assert_eq!(reads.segment_reuse.cross_call_hits, 0);
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial + metadata,
            "unchanged query allocation outside lazy child layouts and source reuse"
        );
    }
    drop(prepared);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn text_order_keys_retain_file_kernel_with_integer_payload() {
    let fixture = Fixture::new(
        StructArray::new(
            ["text", "value"].into(),
            vec![
                vortex::array::arrays::VarBinArray::from(vec!["b", "a"]).into_array(),
                PrimitiveArray::from_iter([8_i64, 7]).into_array(),
            ],
            2,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    for duplicate_key in [false, true] {
        let mut fields = vec![("key", column("text")), ("value", column("value"))];
        if duplicate_key {
            fields.push(("same_text", column("text")));
        }
        let input = project(fixture.scan(), fields);
        let plan = range(sort_without_null_order(input, "key"), 1, 0);
        assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SortRows);
        let result = prepare_relational(&plan, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let expected = if duplicate_key {
            serde_json::json!({"key": "a", "value": 7, "same_text": "a"})
        } else {
            serde_json::json!({"key": "a", "value": 7})
        };
        assert_eq!(json_rows(&result), [expected]);
    }
}

#[test]
fn sort_payload_validation_respects_prior_filter_and_nulls() {
    let fixture = Fixture::new(
        StructArray::new(
            ["rank", "payload"].into(),
            vec![
                PrimitiveArray::from_iter([2_i64, 0, 1]).into_array(),
                PrimitiveArray::from_option_iter([Some(f64::NAN), None, Some(2.0)]).into_array(),
            ],
            3,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    let input = filter(
        fixture.scan(),
        "rank",
        ComparisonOp::Lt,
        ScalarValue::Int64(2),
    );
    let plan = range(sort_without_null_order(input, "rank"), 1, 0);
    for plan in [plan.clone(), plan.compact_streaming()] {
        let mut prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(!prepared.root_has_file_kernel());
        let initial = prepared.snapshot().memory.reserved_bytes;
        for compiled in [true, false] {
            if !compiled {
                prepared.remove_file_kernels_for_reference().unwrap();
            }
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [serde_json::json!({"rank": 0, "payload": null})]
            );
            drop(result);
        }
        assert!(prepared.snapshot().memory.reserved_bytes <= initial);
    }
}

#[test]
fn sort_preserves_validation_of_hidden_nested_payload() {
    let payload = single(
        "value",
        PrimitiveArray::from_iter([1.0_f64, f64::NAN]).into_array(),
    );
    let fixture = Fixture::new(
        StructArray::new(
            ["rank", "payload"].into(),
            vec![PrimitiveArray::from_iter([0_i64, 1]).into_array(), payload],
            2,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    let plan = project(
        range(sort_without_null_order(fixture.scan(), "rank"), 1, 0),
        vec![("rank", column("rank"))],
    );
    for plan in [plan.clone(), plan.compact_streaming()] {
        let mut prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(!prepared.root_has_file_kernel());
        for compiled in [true, false] {
            if !compiled {
                prepared.remove_file_kernels_for_reference().unwrap();
            }
            let initial = prepared.snapshot().memory.reserved_bytes;
            let error = prepared
                .collect_jsonl(&CancellationToken::default())
                .err()
                .expect("hidden nested payload must retain validation");
            assert!(error.to_string().contains("finite declared dtype"));
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

#[test]
fn sort_preserves_validation_of_hidden_text_payload() {
    use std::sync::Arc;
    use vortex::array::{
        ArrayParts,
        arrays::{VarBin, VarBinArray},
    };
    let bytes = VarBinArray::from(vec![&b"visible"[..], &b"\xff"[..]]);
    let slots = bytes.slots().iter().cloned().collect();
    let text = VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        2,
        bytes.into_data(),
        slots,
    ))
    .unwrap()
    .into_array();
    let fixture = Fixture::with_strategy(
        StructArray::new(
            ["rank", "payload"].into(),
            vec![PrimitiveArray::from_iter([0_i64, 1]).into_array(), text],
            2,
            Validity::NonNullable,
        )
        .into_array(),
        2,
        vec![],
        Arc::new(vortex::layout::layouts::table::TableStrategy::new(
            Arc::new(vortex::layout::layouts::flat::writer::FlatLayoutStrategy::default()),
            Arc::new(vortex::layout::layouts::flat::writer::FlatLayoutStrategy::default()),
        )),
    );
    let plan = project(
        range(sort_without_null_order(fixture.scan(), "rank"), 1, 0),
        vec![("rank", column("rank"))],
    );
    for plan in [plan.clone(), plan.compact_streaming()] {
        for compiled in [true, false] {
            let mut prepared = prepare_relational(&plan, policy()).unwrap();
            if !compiled {
                prepared.remove_file_kernels_for_reference().unwrap();
            }
            let initial = prepared.snapshot().memory.reserved_bytes;
            let error = prepared
                .collect_jsonl(&CancellationToken::default())
                .err()
                .expect("hidden text must retain validation")
                .to_string();
            // A compiled scan may wrap the upstream error at its own boundary;
            // both forms must preserve the malformed value and row coordinate.
            assert!(error.contains("utf-8") && error.contains("at index 1"));
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}
