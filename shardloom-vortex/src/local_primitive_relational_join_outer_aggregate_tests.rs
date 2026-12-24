//! Outer matches preserve probe order, NULL extension and the build tail.

use super::*;
use serde_json::Value;
use vortex::array::arrays::{BoolArray, VarBinArray};

#[path = "local_primitive_relational_join_nullable_tests.rs"]
mod nullable_tests;

type Probe = (Option<i64>, Option<bool>, Option<i64>);
type Build = (Option<i64>, &'static str, Option<i64>);

const PROBES: [Probe; 6] = [
    (Some(2), Some(true), Some(1)),
    (None, None, Some(2)),
    (Some(1), Some(false), None),
    (Some(4), Some(true), Some(4)),
    (Some(1), Some(false), Some(5)),
    (Some(3), Some(true), Some(6)),
];
const BUILD: [Build; 5] = [
    (Some(1), "north", Some(10)),
    (Some(4), "south", Some(40)),
    (None, "unknown", Some(50)),
    (Some(9), "west", None),
    (Some(1), "north", Some(20)),
];

fn inputs(left: &[Probe], right: &[Build]) -> [Fixture; 2] {
    let fact = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::from_option_iter(left.iter().map(|row| row.0)).into_array(),
        ),
        (
            "flag",
            BoolArray::from_iter(left.iter().map(|row| row.1)).into_array(),
        ),
        (
            "amount",
            PrimitiveArray::from_option_iter(left.iter().map(|row| row.2)).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let dimension = StructArray::from_fields(&[
        (
            "key",
            PrimitiveArray::from_option_iter(right.iter().map(|row| row.0)).into_array(),
        ),
        (
            "name",
            VarBinArray::from(right.iter().map(|row| row.1).collect::<Vec<_>>()).into_array(),
        ),
        (
            "price",
            PrimitiveArray::from_option_iter(right.iter().map(|row| row.2)).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    [Fixture::new(fact, 2), Fixture::new(dimension, 2)]
}

fn query(fixture: &[Fixture; 2], kind: JoinKind) -> VortexRelationalPlan {
    let input = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fixture[0].scan(),
        right: fixture[1].scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("id").unwrap(),
            right: ColumnRef::new("key").unwrap(),
        }],
        columns: vec![
            column(Side::Right, "price", "cost"),
            column(Side::Left, "flag", "bucket"),
            column(Side::Left, "amount", "value"),
            column(Side::Right, "name", "label"),
        ],
    }));
    let select = [
        ("region", "label"),
        ("category", "bucket"),
        ("charge", "cost"),
        ("paid", "value"),
    ];
    let project = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input,
        expressions: select
            .into_iter()
            .map(|(output, name)| {
                (
                    output.into(),
                    Expression::column(ExprId::new(output).unwrap(), ColumnRef::new(name).unwrap()),
                )
            })
            .collect(),
    }));
    aggregate(
        project,
        &["category", "region"],
        vec![
            measure("sum", Some("paid"), "total"),
            measure("sum", Some("charge"), "billed"),
            measure("count", None, "rows"),
            measure("count", Some("charge"), "priced"),
            measure("count", Some("paid"), "present"),
        ],
    )
}

#[derive(Default)]
struct Group {
    category: Option<bool>,
    region: Option<&'static str>,
    paid: Vec<i64>,
    billed: Vec<i64>,
    rows: usize,
}

fn reference(kind: JoinKind, probes: &[Probe], build: &[Build]) -> (Vec<Value>, u64) {
    let mut groups: Vec<Group> = vec![];
    let mut record = |probe: Option<Probe>, right: Option<Build>| {
        let category = probe.and_then(|row| row.1);
        let region = right.map(|row| row.1);
        let group = if let Some(i) = groups
            .iter()
            .position(|g| (g.category, g.region) == (category, region))
        {
            &mut groups[i]
        } else {
            groups.push(Group {
                category,
                region,
                ..Group::default()
            });
            groups.last_mut().unwrap()
        };
        group.rows += 1;
        group.paid.extend(probe.and_then(|row| row.2));
        group.billed.extend(right.and_then(|row| row.2));
    };
    let mut matched = vec![false; build.len()];
    let mut direct = 0;
    for &left in probes {
        let mut found = false;
        for (i, &right) in build.iter().enumerate() {
            if left.0.is_some() && left.0 == right.0 {
                record(Some(left), Some(right));
                found = true;
                matched[i] = true;
                direct += 1;
            }
        }
        if !found && kind != JoinKind::Right {
            record(Some(left), None);
            direct += 1;
        }
    }
    if kind != JoinKind::Left {
        for (i, &right) in build.iter().enumerate() {
            if !matched[i] {
                record(None, Some(right));
            }
        }
    }
    let total = |values: &[i64]| {
        values
            .iter()
            .copied()
            .reduce(|a, b| a + b)
            .map(|v| f64::from(i32::try_from(v).unwrap()))
    };
    let rows = groups
        .into_iter()
        .map(|g| {
            json!({
                "category": g.category, "region": g.region, "rows": g.rows,
                "total": total(&g.paid), "billed": total(&g.billed),
                "present": g.paid.len(), "priced": g.billed.len(),
            })
        })
        .collect();
    (rows, direct)
}

#[test]
fn direct_join_aggregate_outer_matches_and_build_tail_preserve_group_order() {
    for (left, right) in [
        (6, 4),
        (6, 5),
        (6, 0),
        (0, 4),
        (0, 5),
        (0, 0),
        (2, 4),
        (2, 5),
        (4, 1),
    ] {
        let fixture = inputs(&PROBES[..left], &BUILD[..right]);
        for kind in [JoinKind::Left, JoinKind::Right, JoinKind::Full] {
            let plan = query(&fixture, kind);
            let (expected, matched) = reference(kind, &PROBES[..left], &BUILD[..right]);
            for request in [plan.clone(), plan.compact_streaming()] {
                let prepared = prepare_relational(&request, policy()).unwrap();
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                for batch_rows in [1, 3, 8] {
                    let mut rows = Vec::new();
                    #[cfg(debug_assertions)]
                    let observed =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let result = prepared
                        .for_each_json_batch(
                            &CancellationToken::default(),
                            batch_rows,
                            1 << 20,
                            |batch| {
                                rows.extend(
                                    serde_json::from_str::<Vec<Value>>(batch.values_json.value())
                                        .unwrap(),
                                );
                                Ok(())
                            },
                        )
                        .unwrap();
                    assert_eq!(rows, expected, "{kind:?} {left} {right}");
                    let certificate = &result.native_io_certificate;
                    assert!(certificate.is_certified());
                    assert!(!certificate.fallback_attempted);
                    let work = &certificate.join_work.direct_aggregate;
                    let direct = matched;
                    assert_eq!(work.chains_considered, 1, "{kind:?} {left} {right}");
                    assert_eq!(work.chains_declined_duplicates, 0);
                    assert_eq!(work.chains_declined_representation, 0);
                    assert_eq!(work.aggregate_rows, direct, "{kind:?} {left} {right}");
                    assert_eq!(work.match_rows, direct);
                    assert_eq!(work.validated_cells, 4 * direct);
                    #[cfg(debug_assertions)]
                    {
                        let observed = observed.finish();
                        let total: u64 = expected
                            .iter()
                            .map(|row| row["rows"].as_u64().unwrap())
                            .sum();
                        assert_eq!(observed.join_output_rows, total - direct);
                        assert_eq!(observed.join_output_cells, 4 * (total - direct));
                    }
                    drop(result);
                    assert_eq!(
                        prepared.snapshot().reserved_without_source_segment_cache(),
                        before
                    );
                }
            }
        }
    }
}

fn counts(fixture: &[Fixture; 2], kind: JoinKind, hidden: bool) -> VortexRelationalPlan {
    let mut columns = vec![column(Side::Left, "id", "probe")];
    if hidden {
        columns.insert(0, column(Side::Right, "price", "unused"));
    }
    let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fixture[0].scan(),
        right: fixture[1].scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("id").unwrap(),
            right: ColumnRef::new("key").unwrap(),
        }],
        columns,
    }));
    aggregate(
        join,
        &[],
        vec![
            measure("count", None, "rows"),
            measure("count", Some("probe"), "present"),
        ],
    )
}

#[test]
fn direct_join_aggregate_outer_distinguishes_duplicate_null_payloads_from_missing_rows() {
    let mut build = BUILD;
    build[4].2 = None;
    let fixture = inputs(&PROBES, &build);
    for kind in [JoinKind::Left, JoinKind::Right, JoinKind::Full] {
        let prepared = prepare_relational(&query(&fixture, kind), policy()).unwrap();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let (expected, matched) = reference(kind, &PROBES, &build);
        assert_eq!(json_rows(&result), expected);
        assert_eq!(
            result
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate
                .aggregate_rows,
            matched
        );
    }
}

#[test]
fn direct_join_aggregate_outer_marks_matches_without_build_payload() {
    for (kind, right, rows, present, direct) in [
        (JoinKind::Left, 4, 6, 5, 6),
        (JoinKind::Right, 4, 5, 3, 3),
        (JoinKind::Full, 4, 8, 5, 6),
        (JoinKind::Left, 5, 8, 7, 8),
        (JoinKind::Right, 5, 7, 5, 5),
        (JoinKind::Full, 5, 10, 7, 8),
    ] {
        let fixture = inputs(&PROBES, &BUILD[..right]);
        let plan = counts(&fixture, kind, false);
        for request in [plan.clone(), plan.compact_streaming()] {
            let output = prepare_relational(&request, policy())
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&output),
                vec![json!({"rows": rows, "present": present})]
            );
            let work = &output
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate;
            assert_eq!(work.aggregate_rows, direct);
            assert_eq!(work.validated_cells, direct);
        }
    }
}

#[test]
fn direct_join_aggregate_outer_checks_only_emitted_hidden_values_including_the_tail() {
    for bad in 0..BUILD.len() {
        let mut prices = [1.0; BUILD.len()];
        prices[bad] = f64::INFINITY;
        let mut fixture = inputs(&PROBES, &BUILD);
        fixture[1] = Fixture::new(
            StructArray::from_fields(&[
                (
                    "key",
                    PrimitiveArray::from_option_iter(BUILD.iter().map(|row| row.0)).into_array(),
                ),
                ("price", PrimitiveArray::from_iter(prices).into_array()),
            ])
            .unwrap()
            .into_array(),
            2,
        );
        for kind in [JoinKind::Left, JoinKind::Right, JoinKind::Full] {
            let plan = counts(&fixture, kind, true);
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared.collect_jsonl(&CancellationToken::default());
            if kind == JoinKind::Left && matches!(bad, 2 | 3) {
                let output = result.unwrap();
                assert_eq!(json_rows(&output), vec![json!({"rows": 8, "present": 7})]);
                let work = &output
                    .execution
                    .native_io_certificate
                    .join_work
                    .direct_aggregate;
                assert_eq!(work.aggregate_rows, 8);
                assert_eq!(work.validated_cells, 16);
            } else {
                assert_eq!(
                    result.err().unwrap().to_string(),
                    "native result batch: numeric value differs from its finite declared dtype; no fallback execution was attempted"
                );
                assert_eq!(prepared.snapshot().completed_executions, 0);
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn direct_join_aggregate_outer_refunds_state_and_rebuilds_match_bitmap_after_failure() {
    let fixture = inputs(&PROBES, &BUILD);
    let plan = query(&fixture, JoinKind::Full);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let memory = prepared.session.memory();
    let snapshot = memory.snapshot();
    let pressure = memory
        .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 1)
        .unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(pressure);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("execution cancelled"), "{error}");
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&output),
        reference(JoinKind::Full, &PROBES, &BUILD).0
    );
    drop(output);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}

#[test]
fn direct_join_aggregate_outer_keeps_earlier_outer_tail_and_remaps_an_inner_parent() {
    for (first, second, key, build, rows, present, priced, matched, aggregated) in [
        // The earlier join emits key 9 only when finishing its unmatched build.
        (JoinKind::Full, JoinKind::Inner, "build", 4, 4, 3, 3, 4, 4),
        // The terminal join can use the first join's probe positions.
        (JoinKind::Inner, JoinKind::Full, "probe", 4, 5, 3, 4, 6, 3),
        // Two duplicate probes each visit two first-stage matches, then
        // both terminal matches. Only the last join emits a build tail.
        (
            JoinKind::Inner,
            JoinKind::Full,
            "probe",
            5,
            11,
            9,
            10,
            14,
            9,
        ),
    ] {
        let fixture = inputs(&PROBES, &BUILD[..build]);
        let join = |left, kind, key: &str, columns| {
            VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
                left,
                right: fixture[1].scan(),
                kind,
                condition: None,
                keys: vec![VortexRelationalJoinKey {
                    left: ColumnRef::new(key).unwrap(),
                    right: ColumnRef::new("key").unwrap(),
                }],
                columns,
            }))
        };
        let input = join(
            fixture[0].scan(),
            first,
            "id",
            vec![
                column(Side::Left, "id", "probe"),
                column(Side::Right, "key", "build"),
            ],
        );
        let input = join(
            input,
            second,
            key,
            vec![
                column(Side::Left, "probe", "probe"),
                column(Side::Right, "price", "cost"),
            ],
        );
        let plan = aggregate(
            input,
            &[],
            vec![
                measure("count", None, "rows"),
                measure("count", Some("probe"), "present"),
                measure("count", Some("cost"), "priced"),
            ],
        );
        let output = prepare_relational(&plan, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&output),
            vec![json!({
                "rows": rows, "present": present, "priced": priced
            })]
        );
        let work = &output
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(work.match_rows, matched);
        assert_eq!(work.aggregate_rows, aggregated);
    }
}
