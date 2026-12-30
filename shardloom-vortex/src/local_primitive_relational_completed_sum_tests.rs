// SPDX-License-Identifier: Apache-2.0
//! A detail row may contribute only through its completed, qualified key.
//! Dimensions deliberately repeat key values and use independent aliases.

use super::*;
use crate::relational_query::{VortexRelationalPlan as Plan, VortexRelationalSide::*};
use arrow_array::{ArrayRef, Decimal128Array};
use serde_json::Value;

fn fixture(keys: Vec<Option<i64>>, values: Vec<Option<i128>>) -> ParquetFixture {
    let batch = RecordBatch::try_from_iter([
        ("ref", Arc::new(Int64Array::from(keys)) as ArrayRef),
        (
            "units",
            Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            ) as ArrayRef,
        ),
    ])
    .unwrap();
    ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 3)
}

fn detail() -> ParquetFixture {
    fixture(
        vec![
            Some(3),
            Some(7),
            None,
            Some(9),
            Some(3),
            Some(8),
            Some(7),
            Some(9),
            Some(8),
        ],
        vec![
            Some(-250),
            None,
            Some(1000),
            Some(-400),
            Some(501),
            Some(400),
            None,
            Some(402),
            None,
        ],
    )
}

fn sum(input: Plan, keys: &[&str], column: &str, alias: &str) -> Plan {
    Plan::Aggregate(Box::new(VortexRelationalAggregate {
        input,
        group_by: keys.iter().map(|k| ColumnRef::new(*k).unwrap()).collect(),
        grouping_sets: None,
        measures: vec![VortexSimpleAggregateMeasure::new(
            "sum",
            Some(ColumnRef::new(column).unwrap()),
            alias.to_owned(),
        )],
    }))
}

fn qualified(input: Plan) -> Plan {
    let grouped = sum(input, &["ref"], "units", "subtotal");
    let filtered = Plan::Filter(Box::new(VortexRelationalFilter {
        input: grouped,
        predicate: Expression::new(
            ExprId::new("qualified").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("subtotal")),
                op: ComparisonOp::Gt,
                right: Box::new(Expression::literal(
                    ExprId::new("minimum").unwrap(),
                    ScalarValue::Decimal128 {
                        value: 250,
                        precision: 38,
                        scale: 2,
                    },
                )),
            },
        ),
    }));
    project(filtered, &[("ref", "allowed")])
}

fn keyed(
    left: Plan,
    right: Plan,
    kind: JoinKind,
    a: &str,
    b: &str,
    columns: &[(Side, &str, &str)],
) -> Plan {
    Plan::Join(Box::new(VortexRelationalJoin {
        left,
        right,
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new(a).unwrap(),
            right: ColumnRef::new(b).unwrap(),
        }],
        columns: columns
            .iter()
            .map(|(side, n, k)| VortexRelationalJoinColumn {
                side: *side,
                column: ColumnRef::new(*n).unwrap(),
                output_column: (*k).into(),
            })
            .collect(),
    }))
}

fn joined_total(probe: Plan, member: Plan, input: Plan) -> Plan {
    let kept = keyed(
        probe,
        member,
        JoinKind::LeftSemi,
        "n",
        "allowed",
        &[(Left, "n", "n")],
    );
    let joined = keyed(
        kept,
        input,
        JoinKind::Inner,
        "n",
        "ref",
        &[(Left, "n", "n"), (Right, "units", "amount")],
    );
    sum(joined, &["n"], "amount", "volume")
}

fn check(fixtures: &[&ParquetFixture], plan: &Plan, expected: &[Value], replay_rows: u64) {
    for workers in [1, 4] {
        let prep = prepare_with_resources(
            fixtures,
            plan,
            super::super::track_a_tests::with_parallelism(workers, 64 << 20),
        );
        let before = prep.snapshot().reserved_without_source_segment_cache();
        for _ in 0..2 {
            let result = prep.collect_jsonl(&CancellationToken::default()).unwrap();
            assert_eq!(json_rows(&result), expected);
            let input = result.execution.input.as_ref().unwrap();
            let replay = u64::from(replay_rows != 0);
            assert_eq!(
                (input.replay_sources, input.replay_passes, input.replay_rows),
                (replay, replay, replay_rows)
            );
            let cert = &result.execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            drop(result);
            assert_eq!(
                before,
                prep.snapshot().reserved_without_source_segment_cache()
            );
        }
    }
}

#[test]
fn completed_sum_preserves_duplicate_probes_nullable_keys_and_first_appearance() {
    let probes = key_fixture(&[Some(8), Some(3), None, Some(9), Some(3), Some(7), Some(4)]);
    let d = detail();
    let plan = joined_total(
        probes.scan(&["n"], None),
        qualified(d.scan(&[], None)),
        d.scan(&[], None),
    );
    let rows = [
        json!({"n":8,"volume":"decimal128(38,2):400"}),
        json!({"n":3,"volume":"decimal128(38,2):502"}),
    ];
    check(&[&probes, &d], &plan, &rows, 0);
    check(&[&probes, &d], &plan.compact_streaming(), &rows, 0);
}

#[test]
fn completed_sum_preserves_an_intervening_join_and_all_match_multiplicities() {
    let probes = key_fixture(&[Some(8), Some(3), Some(3), None, Some(9), Some(7)]);
    let peers = key_fixture(&[Some(3), Some(8), Some(3), None, Some(7), Some(9)]);
    let d = detail();
    let membership = keyed(
        probes.scan(&["n"], None),
        qualified(d.scan(&[], None)),
        JoinKind::LeftSemi,
        "n",
        "allowed",
        &[(Left, "n", "n")],
    );
    let both = keyed(
        peers.scan(&["n"], None),
        membership,
        JoinKind::Inner,
        "n",
        "n",
        &[(Right, "n", "account")],
    );
    let joined = keyed(
        both,
        d.scan(&[], None),
        JoinKind::Inner,
        "account",
        "ref",
        &[(Left, "account", "account"), (Right, "units", "amount")],
    );
    let plan = sum(joined, &["account"], "amount", "volume");
    check(
        &[&peers, &probes, &d],
        &plan,
        &[
            json!({"account":3,"volume":"decimal128(38,2):1004"}),
            json!({"account":8,"volume":"decimal128(38,2):400"}),
        ],
        0,
    );
}

#[test]
fn completed_sum_includes_null_only_groups_in_membership_but_never_matches_a_null_key() {
    let probes = key_fixture(&[Some(8), Some(7), None, Some(7), Some(3), Some(9)]);
    let d = detail();
    let Plan::Project(mut member) = qualified(d.scan(&[], None)) else {
        unreachable!()
    };
    let Plan::Filter(filter) = &mut member.input else {
        unreachable!()
    };
    filter.predicate = Expression::new(
        ExprId::new("empty_totals").unwrap(),
        ExpressionKind::Unary {
            op: shardloom_core::UnaryOp::IsNull,
            expr: Box::new(column("subtotal")),
        },
    );
    let plan = joined_total(
        probes.scan(&["n"], None),
        Plan::Project(member),
        d.scan(&[], None),
    );
    check(&[&probes, &d], &plan, &[json!({"n":7,"volume":null})], 0);
}

#[test]
fn completed_sum_keeps_a_different_extent_or_source_separate() {
    let probes = key_fixture(&[Some(8), Some(3), Some(3), None]);
    let d = detail();
    let different = fixture(vec![Some(8), Some(3)], vec![None, Some(125)]);
    let plan = joined_total(
        probes.scan(&["n"], None),
        qualified(d.scan(&[], None)),
        different.scan(&[], None),
    );
    check(
        &[&probes, &d, &different],
        &plan,
        &[
            json!({"n":8,"volume":null}),
            json!({"n":3,"volume":"decimal128(38,2):250"}),
        ],
        0,
    );
    let filtered = d.scan(&[], Some(equal("ref", 8)));
    let plan = joined_total(
        probes.scan(&["n"], None),
        qualified(d.scan(&[], None)),
        filtered,
    );
    check(
        &[&probes, &d],
        &plan,
        &[json!({"n":8,"volume":"decimal128(38,2):400"})],
        9,
    );
}

#[test]
fn completed_sum_rejects_a_population_change_and_a_different_aggregate() {
    let probes = key_fixture(&[Some(8), Some(3), Some(3), None]);
    let d = detail();
    let plan = joined_total(
        probes.scan(&["n"], None),
        qualified(d.scan(&[], Some(equal("ref", 3)))),
        d.scan(&[], None),
    );
    check(
        &[&probes, &d],
        &plan,
        &[json!({"n":3,"volume":"decimal128(38,2):502"})],
        9,
    );
    let Plan::Aggregate(mut outer) = joined_total(
        probes.scan(&["n"], None),
        qualified(d.scan(&[], None)),
        d.scan(&[], None),
    ) else {
        unreachable!()
    };
    outer.measures[0] = VortexSimpleAggregateMeasure::new(
        "count",
        Some(ColumnRef::new("amount").unwrap()),
        "volume".to_owned(),
    );
    check(
        &[&probes, &d],
        &Plan::Aggregate(outer),
        &[json!({"n":8,"volume":1}), json!({"n":3,"volume":4})],
        9,
    );
}

#[test]
fn completed_sum_preserves_the_first_late_overflow_even_on_an_unmatched_key() {
    let probes = key_fixture(&[Some(3)]);
    let bad = 10_i128.pow(38) - 1;
    let batch = RecordBatch::try_from_iter([
        (
            "ref",
            Arc::new(Int64Array::from(vec![3, 3, 7, 7])) as ArrayRef,
        ),
        (
            "units",
            Arc::new(
                Decimal128Array::from(vec![250, 251, bad, bad])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ) as ArrayRef,
        ),
    ])
    .unwrap();
    let detail = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 2);
    let plan = joined_total(
        probes.scan(&["n"], None),
        qualified(detail.scan(&[], None)),
        detail.scan(&[], None),
    );
    for workers in [1, 4] {
        let prep = prepare_with_resources(
            &[&probes, &detail],
            &plan,
            super::super::track_a_tests::with_parallelism(workers, 64 << 20),
        );
        assert!(prep.batch_sources.iter().any(|s| s.usage.requires_replay()));
        let before = prep.snapshot().reserved_without_source_segment_cache();
        for _ in 0..2 {
            let message = prep
                .collect_jsonl(&CancellationToken::default())
                .err()
                .unwrap()
                .to_string();
            assert!(message.contains("precision overflow"), "{message}");
            assert_eq!(prep.snapshot().completed_executions, 0);
            assert_eq!(
                before,
                prep.snapshot().reserved_without_source_segment_cache()
            );
        }
    }
}

#[test]
fn completed_sum_refuses_insufficient_headroom_and_refunds_cancellation() {
    let probes = key_fixture(&[Some(3), Some(3)]);
    let n = 131_073;
    let batch = RecordBatch::try_from_iter([
        ("ref", Arc::new(Int64Array::from(vec![3; n])) as ArrayRef),
        (
            "units",
            Arc::new(
                Decimal128Array::from(vec![1_i128; n])
                    .with_precision_and_scale(15, 2)
                    .unwrap(),
            ) as ArrayRef,
        ),
    ])
    .unwrap();
    let detail = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 16_384);
    let plan = joined_total(
        probes.scan(&["n"], None),
        qualified(detail.scan(&[], None)),
        detail.scan(&[], None),
    );
    for (mib, replay) in [(16, true), (64, false)] {
        let prep = prepare_with_resources(
            &[&probes, &detail],
            &plan,
            super::super::track_a_tests::with_parallelism(1, mib << 20),
        );
        assert_eq!(
            prep.batch_sources.iter().any(|s| s.usage.requires_replay()),
            replay
        );
        let before = prep.snapshot().reserved_without_source_segment_cache();
        let token = CancellationToken::default();
        token.cancel();
        assert!(prep.collect_jsonl(&token).is_err());
        assert_eq!(
            before,
            prep.snapshot().reserved_without_source_segment_cache()
        );
        if !replay {
            let result = prep.collect_jsonl(&CancellationToken::default()).unwrap();
            assert_eq!(
                json_rows(&result),
                [json!({"n":3,"volume":"decimal128(38,2):262146"})]
            );
            assert_eq!(result.execution.input.unwrap().replay_rows, 0);
        }
    }
}
