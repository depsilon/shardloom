//! Exact membership selects probe rows once, including in mixed chains.

use super::*;

fn membership(
    input: VortexRelationalPlan,
    kind: JoinKind,
    keep_label: bool,
) -> VortexRelationalPlan {
    let mut columns = vec![
        column(Side::Left, "b", "b"),
        column(Side::Left, "value", "value"),
    ];
    if keep_label {
        columns.push(column(Side::Left, "bucket", "bucket"));
    }
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: input,
        right: scan("a"),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("a").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns,
    }))
}

fn with_labels(input: VortexRelationalPlan, keep_key: bool) -> VortexRelationalPlan {
    let mut columns = vec![
        column(Side::Left, "b", "b"),
        column(Side::Left, "value", "value"),
        column(Side::Right, "label", "bucket"),
    ];
    if keep_key {
        columns.push(column(Side::Left, "a", "a"));
    }
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: input,
        right: scan("b"),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("b").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns,
    }))
}

#[test]
fn direct_join_aggregate_membership_selects_each_probe_once() {
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        let anti = kind == JoinKind::LeftAnti;
        for mixed in [None, Some(false), Some(true)] {
            let input = match mixed {
                None => membership(scan("fact"), kind, false),
                Some(false) => with_labels(membership(scan("fact"), kind, false), false),
                Some(true) => membership(with_labels(scan("fact"), true), kind, true),
            };
            let group = if mixed.is_some() { "bucket" } else { "b" };
            let plan = aggregate(
                input,
                &[group],
                vec![measure("sum", Some("value"), "total")],
            );
            let prepared = prepare(plan, true);
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            let expected = match (mixed.is_some(), anti) {
                (false, false) => vec![
                    json!({"b": 1, "total": 5.0}),
                    json!({"b": 2, "total": 13.0}),
                    json!({"b": 8, "total": 6.0}),
                ],
                (false, true) => vec![json!({"b": 1, "total": 15.0})],
                (true, false) => vec![
                    json!({"bucket": 30, "total": 5.0}),
                    json!({"bucket": 40, "total": 13.0}),
                ],
                (true, true) => vec![json!({"bucket": 30, "total": 15.0})],
            };
            let matched = if anti { 2 } else { 5 };
            let final_rows = if mixed.is_some() && !anti { 4 } else { matched };
            let earlier = match mixed {
                None => 0,
                Some(false) => matched,
                Some(true) => 6,
            };
            for batch_rows in [1, 3, 8] {
                let mut rows = Vec::new();
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .for_each_json_batch(
                        &CancellationToken::default(),
                        batch_rows,
                        1 << 20,
                        |batch| {
                            rows.extend(
                                serde_json::from_str::<Vec<serde_json::Value>>(
                                    batch.values_json.value(),
                                )
                                .unwrap(),
                            );
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(rows, expected);
                let certificate = &result.native_io_certificate;
                assert!(certificate.is_certified());
                let direct = certificate.join_work.direct_aggregate;
                assert_eq!(direct.aggregate_rows, final_rows);
                assert_eq!(direct.match_rows, final_rows + earlier);
                assert_eq!(direct.chains_declined_duplicates, 0);
                assert_eq!(direct.source_batches_declined, 0);
                #[cfg(debug_assertions)]
                {
                    let observed = work.finish();
                    assert_eq!(observed.join_output_rows, 0);
                    assert_eq!(observed.join_output_cells, 0);
                }
                drop(result);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    baseline
                );
            }
        }
    }
}

fn file_membership(
    kind: JoinKind,
    hidden: [f64; 4],
    build: &[Option<i64>],
) -> (PreparedVortexRelational, [Fixture; 2]) {
    let fact = Fixture::new(
        StructArray::new(
            FieldNames::from(["a", "b", "value"]),
            vec![
                PrimitiveArray::from_option_iter([Some(1_i64), None, Some(2), Some(1)])
                    .into_array(),
                PrimitiveArray::from_iter([3_i64, 4, 5, 3]).into_array(),
                PrimitiveArray::from_iter(hidden).into_array(),
            ],
            4,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    let dim = Fixture::new(
        StructArray::new(
            FieldNames::from(["id"]),
            vec![PrimitiveArray::from_option_iter(build.iter().copied()).into_array()],
            build.len(),
            Validity::NonNullable,
        )
        .into_array(),
        1,
    );
    let mut input = membership(fact.scan(), kind, false);
    let VortexRelationalPlan::Join(join) = &mut input else {
        unreachable!()
    };
    join.right = dim.scan();
    let plan = aggregate(input, &["b"], vec![measure("count", None, "total")]);
    (prepare_relational(&plan, policy()).unwrap(), [fact, dim])
}

#[test]
fn direct_join_aggregate_membership_keeps_nulls_and_selected_hidden_errors() {
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        let anti = kind == JoinKind::LeftAnti;
        for bad in [0, 1, 2, 3] {
            let mut values = [1.0; 4];
            values[bad] = f64::INFINITY;
            let (prepared, _owners) = file_membership(kind, values, &[Some(1), None, Some(1)]);
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            let output = prepared.collect_jsonl(&CancellationToken::default());
            if matches!(bad, 1 | 2) == anti {
                let error = output.err().unwrap().to_string();
                assert_eq!(
                    error,
                    "native result batch: numeric value differs from its finite declared dtype; no fallback execution was attempted"
                );
                assert_eq!(prepared.snapshot().completed_executions, 0);
            } else {
                let output = output.unwrap();
                let expected = if anti {
                    vec![json!({"b": 4, "total": 1}), json!({"b": 5, "total": 1})]
                } else {
                    vec![json!({"b": 3, "total": 2})]
                };
                assert_eq!(json_rows(&output), expected);
                let proof = output
                    .execution
                    .native_io_certificate
                    .join_work
                    .direct_aggregate;
                assert_eq!(proof.aggregate_rows, 2);
                assert_eq!(proof.validated_cells, 4);
                if anti {
                    assert_eq!(proof.probe_filters_pushed, 0);
                }
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[test]
fn direct_join_aggregate_membership_empty_and_null_build_keep_anti_probe_order() {
    for build in [&[][..], &[None, None]] {
        for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
            let (prepared, _owners) = file_membership(kind, [1.0; 4], build);
            let output = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let proof = output
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate;
            if kind == JoinKind::LeftSemi {
                assert_eq!(json_rows(&output), Vec::<serde_json::Value>::new());
                assert_eq!(proof.aggregate_rows, 0);
            } else {
                assert_eq!(
                    json_rows(&output),
                    vec![
                        json!({"b": 3, "total": 2}),
                        json!({"b": 4, "total": 1}),
                        json!({"b": 5, "total": 1}),
                    ]
                );
                assert_eq!(proof.aggregate_rows, 4);
                assert_eq!(proof.probe_filters_pushed, 0);
            }
        }
    }
}

#[test]
fn direct_join_aggregate_membership_refunds_failed_admission_and_allows_retry() {
    let input = membership(scan("fact"), JoinKind::LeftAnti, false);
    let prepared = prepare(
        aggregate(input, &["b"], vec![measure("count", None, "total")]),
        true,
    );
    let memory = prepared.session.memory();
    let before = memory.snapshot();
    let pressure = memory
        .reserve(before.limit_bytes - before.reserved_bytes - 1)
        .unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert_eq!(
        memory.snapshot().reserved_bytes,
        before.reserved_bytes + pressure.bytes()
    );
    drop(pressure);
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("execution cancelled"));
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), vec![json!({"b": 1, "total": 2})]);
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
}
