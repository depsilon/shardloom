//! Compare the outer range to a complete stable sort after every frame.

use super::*;
use crate::relational_query::{
    VortexRelationalLimit, VortexRelationalProject, VortexRelationalSort,
};
use shardloom_core::{ExprId, Expression};

const ROWS: usize = 523;

fn input() -> Fixture {
    let rows = 0_i32..i32::try_from(ROWS).unwrap();
    Fixture::new(
        StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_iter(
                    rows.clone().map(|i| u64::MAX - u64::try_from(i).unwrap()),
                )
                .into_array(),
            ),
            (
                "bucket",
                PrimitiveArray::from_option_iter(
                    rows.clone().map(|i| (i % 13 != 0).then_some(i % 7 - 3)),
                )
                .into_array(),
            ),
            (
                "amount",
                PrimitiveArray::from_option_iter(
                    rows.map(|i| (i % 13 != 0 && i % 11 != 0).then_some(i % 9 - 4)),
                )
                .into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        47,
    )
}

fn key(name: &str, descending: bool, nulls: NullOrder) -> OrderKey {
    OrderKey {
        column: column(name),
        descending,
        nulls: Some(nulls),
    }
}

fn calculated(input: VortexRelationalPlan, lag: bool) -> VortexRelationalPlan {
    use VortexRelationalWindowFunction as Win;
    let mut measures = vec![
        ("rolling", Win::Framed(Function::Sum(column("amount")))),
        ("present", Win::Framed(Function::Count(column("amount")))),
        ("place", Win::DenseRank),
        ("fraction", Win::PercentRank),
    ];
    if lag {
        measures.push((
            "prior",
            Win::Lag {
                column: column("amount"),
                offset: 1,
            },
        ));
    }
    VortexRelationalPlan::Window(Box::new(Window {
        input,
        columns: vec![column("id"), column("bucket")],
        expressions: measures
            .into_iter()
            .map(|(name, function)| WindowExpression {
                output_column: name.into(),
                partition_by: vec![column("bucket")],
                order_by: vec![key("id", true, NullOrder::Last)],
                frame: matches!(&function, Win::Framed(_)).then(|| Frame {
                    unit: Unit::Rows,
                    start: Bound::Preceding(distance(2)),
                    end: Bound::CurrentRow,
                    exclusion: Exclusion::NoOthers,
                }),
                function,
            })
            .collect(),
    }))
}

fn verify(input: VortexRelationalPlan, keys: Vec<OrderKey>, admitted: bool) {
    verify_storage(input, keys, admitted, None);
}

fn verify_storage(
    input: VortexRelationalPlan,
    keys: Vec<OrderKey>,
    admitted: bool,
    slots: Option<u64>,
) {
    verify_storage_work(input, keys, admitted, slots, None);
}

fn verify_storage_work(
    input: VortexRelationalPlan,
    keys: Vec<OrderKey>,
    admitted: bool,
    slots: Option<u64>,
    skipped: Option<u64>,
) {
    let sort = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort { input, keys }));
    let complete = prepare_relational(&sort, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = json_rows(&complete);
    assert_eq!(expected.len(), ROWS);
    let query = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: sort,
        offset: 7,
        count: 12,
    }));
    for plan in [query.clone(), query.compact_streaming()] {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected[7..19]);
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        #[cfg(debug_assertions)]
        {
            let work = observation.finish();
            assert_eq!(
                work.sort_streaming_prefix_rows_validated,
                if admitted { 19 } else { ROWS as u64 }
            );
            assert_eq!(work.window_rank_value_slots, slots.unwrap_or(0));
            if let Some(expected) = skipped {
                assert_eq!(work.window_rank_skipped_writes, expected);
            }
            assert_eq!(
                work.window_rank_candidates,
                slots.map_or(0, |_| ROWS as u64)
            );
        }
        #[cfg(not(debug_assertions))]
        let _ = (admitted, slots, skipped);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

fn shuffled_input(stride: i64) -> Fixture {
    let ids = (0..i64::try_from(ROWS).unwrap())
        .map(|i| (i * stride) % i64::try_from(ROWS).unwrap() - 257);
    Fixture::new(
        StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter(ids.clone()).into_array()),
            (
                "bucket",
                PrimitiveArray::from_option_iter(
                    ids.clone().map(|i| (i % 7 != 0).then_some(i % 4)),
                )
                .into_array(),
            ),
            (
                "amount",
                PrimitiveArray::from_option_iter(ids.map(|i| (i % 11 != 0).then_some(i % 32)))
                    .into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        47,
    )
}

#[test]
fn counting_order_window_prefix_uses_the_same_permutation_for_each_ordinary_function() {
    use VortexRelationalWindowFunction as Win;

    let ordered = shuffled_input(1);
    let shuffled = shuffled_input(41);
    for (function, descending) in [
        (Win::RowNumber, false),
        (
            Win::Lag {
                column: column("amount"),
                offset: 3,
            },
            true,
        ),
        (
            Win::Lead {
                column: column("amount"),
                offset: 3,
            },
            true,
        ),
        (Win::Framed(Function::Sum(column("amount"))), false),
    ] {
        let request = |fixture: &Fixture| {
            let input = VortexRelationalPlan::Window(Box::new(Window {
                input: fixture.scan(),
                columns: vec![column("id")],
                expressions: vec![WindowExpression {
                    output_column: "result".into(),
                    partition_by: vec![column("bucket")],
                    order_by: vec![key("id", descending, NullOrder::Last)],
                    frame: matches!(&function, Win::Framed(_)).then(|| Frame {
                        unit: Unit::Rows,
                        start: Bound::Preceding(distance(3)),
                        end: Bound::CurrentRow,
                        exclusion: Exclusion::NoOthers,
                    }),
                    function: function.clone(),
                }],
            }));
            VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
                input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
                    input,
                    keys: vec![
                        key("result", true, NullOrder::Last),
                        key("id", true, NullOrder::Last),
                    ],
                })),
                offset: 0,
                count: 31,
            }))
        };
        let token = CancellationToken::default();
        let reference = prepare_relational(&request(&ordered), policy())
            .unwrap()
            .collect_jsonl(&token)
            .unwrap();
        let query = request(&shuffled);
        for plan in [query.clone(), query.compact_streaming()] {
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let output = prepared.collect_jsonl(&token).unwrap();
            assert_eq!(json_rows(&output), json_rows(&reference));
            assert_eq!(json_rows(&output).len(), 31);
            assert!(output.execution.native_io_certificate.is_certified());
            assert!(!output.execution.native_io_certificate.fallback_attempted);
            #[cfg(debug_assertions)]
            assert_eq!(
                observation.finish().counting_order_rows,
                ROWS as u64,
                "{function:?}"
            );
            drop(output);
            assert_eq!(
                before,
                prepared.snapshot().reserved_without_source_segment_cache()
            );
        }
    }
}

#[test]
fn deferred_candidate_rejects_only_strict_losers_after_the_heap_fills() {
    let fixture = input();
    let plan = VortexRelationalPlan::Window(Box::new(Window {
        input: fixture.scan(),
        columns: vec![column("id")],
        expressions: vec![WindowExpression {
            output_column: "ranked".into(),
            partition_by: vec![],
            order_by: vec![key("id", true, NullOrder::Last)],
            function: VortexRelationalWindowFunction::RowNumber,
            frame: None,
        }],
    }));
    let rank = || key("ranked", false, NullOrder::Last);
    let input = || key("id", true, NullOrder::Last);
    for (keys, skipped) in [
        (vec![rank(), input()], ROWS as u64 - 19),
        (vec![key("ranked", true, NullOrder::First)], 0),
        (vec![input(), rank()], 0),
    ] {
        verify_storage_work(plan.clone(), keys, true, Some(20), Some(skipped));
    }
}

#[test]
fn numeric_window_prefix_retains_one_candidate_beyond_the_requested_range() {
    let fixture = input();
    for (slot, name) in ["rolling", "present", "place", "fraction"]
        .into_iter()
        .enumerate()
    {
        let mut plan = calculated(fixture.scan(), false);
        let VortexRelationalPlan::Window(window) = &mut plan else {
            unreachable!()
        };
        window.expressions = vec![window.expressions.remove(slot)];
        for (descending, nulls) in [(true, NullOrder::Last), (false, NullOrder::First)] {
            for keys in [
                vec![key(name, descending, nulls)],
                vec![key(name, descending, nulls), key("id", !descending, nulls)],
                vec![
                    key("bucket", descending, nulls),
                    key(name, !descending, nulls),
                ],
            ] {
                verify_storage(plan.clone(), keys, true, Some(20));
            }
        }
    }
}

#[test]
fn window_prefix_orders_complete_counts_ranks_and_fractions_with_nullable_keys() {
    let fixture = input();
    let plan = calculated(fixture.scan(), false);
    for nulls in [NullOrder::First, NullOrder::Last] {
        for descending in [true, false] {
            verify(
                plan.clone(),
                vec![
                    key("rolling", descending, nulls),
                    key("bucket", !descending, nulls),
                    key("place", descending, nulls),
                    key("id", !descending, nulls),
                ],
                true,
            );
            verify(
                plan.clone(),
                vec![
                    key("present", descending, nulls),
                    key("fraction", !descending, nulls),
                ],
                true,
            );
        }
    }
}

#[test]
fn window_prefix_resolves_renamed_keys_and_keeps_source_order_for_ties() {
    let fixture = input();
    let names = [("rolling", "id"), ("id", "rolling"), ("extra", "rolling")];
    let query = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: calculated(fixture.scan(), false),
        expressions: names
            .into_iter()
            .map(|(name, source)| {
                (
                    name.into(),
                    Expression::column(ExprId::new(name).unwrap(), column(source)),
                )
            })
            .collect(),
    }));
    verify(query, vec![key("id", true, NullOrder::First)], true);
}

#[test]
fn window_prefix_leaves_source_valued_results_with_full_publication() {
    let fixture = input();
    verify(
        calculated(fixture.scan(), true),
        vec![key("place", false, NullOrder::Last)],
        false,
    );
}

#[test]
fn numeric_window_prefix_survives_split_delivery_and_releases_a_cancelled_attempt() {
    let fixture = input();
    let mut input = calculated(fixture.scan(), false);
    let VortexRelationalPlan::Window(window) = &mut input else {
        unreachable!()
    };
    window.expressions.truncate(1);
    let sort = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input,
        keys: vec![
            key("rolling", true, NullOrder::Last),
            key("id", false, NullOrder::First),
        ],
    }));
    let expected = json_rows(
        &prepare_relational(&sort, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap(),
    );
    let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: sort,
        offset: 7,
        count: 80,
    }));
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let cancel = CancellationToken::default();
    let mut batches = 0;
    assert!(
        prepared
            .for_each_json_batch(&cancel, 3, 1 << 20, |_| {
                batches += 1;
                cancel.cancel();
                Ok(())
            })
            .is_err()
    );
    assert_eq!(batches, 1);
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let mut actual = Vec::new();
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let execution = prepared
        .for_each_json_batch(&CancellationToken::default(), 3, 1 << 20, |batch| {
            let rows =
                serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value()).unwrap();
            assert!(rows.len() <= 3);
            actual.extend(rows);
            Ok(())
        })
        .unwrap();
    assert_eq!(actual, expected[7..87]);
    assert!(execution.native_io_certificate.is_certified());
    assert!(!execution.native_io_certificate.fallback_attempted);
    #[cfg(debug_assertions)]
    assert_eq!(observation.finish().window_rank_value_slots, 88);
    drop(execution);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}
