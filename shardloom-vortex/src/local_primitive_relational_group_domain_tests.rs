//! Shared grouping consumes whole key populations before the detail join.
use super::*;

fn col(side: Side, name: &str, alias: &str) -> VortexRelationalJoinColumn {
    VortexRelationalJoinColumn {
        side,
        column: ColumnRef::new(name).unwrap(),
        output_column: alias.into(),
    }
}

fn request(
    detail: VortexRelationalPlan,
    dimension: VortexRelationalPlan,
    groups: VortexRelationalPlan,
    function: &str,
    value: &str,
    key: Side,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut inner) = join_scans(detail, dimension, JoinKind::Inner)
    else {
        unreachable!()
    };
    inner.columns = vec![col(Side::Left, value, "fact"), col(key, "n", "id")];
    let grouped = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: groups,
        group_by: vec![ColumnRef::new("n").unwrap()],
        grouping_sets: None,
        measures: vec![VortexSimpleAggregateMeasure::new(
            function,
            Some(ColumnRef::new(value).unwrap()),
            "measure".into(),
        )],
    }));
    let VortexRelationalPlan::Join(mut result) =
        join_scans(VortexRelationalPlan::Join(inner), grouped, JoinKind::Left)
    else {
        unreachable!()
    };
    result.keys[0].left = ColumnRef::new("id").unwrap();
    result.columns = vec![
        col(Side::Left, "fact", "position"),
        col(Side::Right, "measure", "total"),
    ];
    VortexRelationalPlan::Join(result)
}

#[test]
fn grouped_key_domain_preserves_duplicate_detail_and_build_rows_in_order() {
    let detail = key_fixture(&[Some(2), Some(7), None, Some(2), Some(-1), Some(2)]);
    let dim = key_fixture(&[Some(2), None, Some(2), Some(4)]);
    for key in [Side::Left, Side::Right] {
        let plan = request(
            detail.scan(&["n", "other"], None),
            dim.scan(&["n"], Some(equal("n", 2))),
            detail.scan(&["n", "other"], None),
            "sum",
            "other",
            key,
        );
        let prepared = prepare(&[&detail, &dim], &plan);
        assert!(scheduled(&prepared));
        let initial = prepared.snapshot().memory.reserved_bytes;
        for _ in 0..2 {
            #[cfg(debug_assertions)]
            let obs = Observation::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [0, 0, 3, 3, 5, 5].map(|position| json!({"position":position,"total":8.0}))
            );
            let report = result.execution.input.as_ref().unwrap();
            assert!(report.end_of_input_observed && report.output_ownership_detached);
            assert_eq!((report.replay_passes, report.replay_rows), (1, 6));
            assert!(result.execution.native_io_certificate.is_certified());
            #[cfg(debug_assertions)]
            {
                let counts = obs.finish();
                assert_eq!((counts.group_domain_rows, counts.group_domain_kept), (6, 3));
            }
            drop(result);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

#[test]
fn grouped_domain_checks_source_identity_key_pedigree_and_join_kind() {
    let detail = key_fixture(&[Some(2), Some(1), Some(2)]);
    let dim = key_fixture(&[Some(2), Some(1)]);
    let alt = key_fixture(&[Some(2), Some(2), Some(1)]);
    let make = |source: &ParquetFixture| {
        request(
            detail.scan(&["n", "other"], None),
            dim.scan(&["n"], Some(equal("n", 2))),
            source.scan(&["n", "other"], None),
            "count",
            "other",
            Side::Left,
        )
    };
    let other = prepare(&[&detail, &dim, &alt], &make(&alt));
    assert!(!scheduled(&other));
    let plain = make(&detail);
    assert!(scheduled(&prepare(&[&detail, &dim], &plain)));
    for change in 0..5 {
        let VortexRelationalPlan::Join(mut outer) = plain.clone() else {
            unreachable!()
        };
        let VortexRelationalPlan::Join(inner) = &mut outer.left else {
            unreachable!()
        };
        match change {
            0 => outer.keys[0].left = ColumnRef::new("fact").unwrap(),
            1 => inner.kind = JoinKind::Left,
            2 => outer.kind = JoinKind::Full,
            3 => inner.right = dim.scan(&["n"], None),
            _ => {
                let VortexRelationalPlan::Aggregate(groups) = &mut outer.right else {
                    unreachable!()
                };
                groups.input = detail.scan(&["n", "other"], Some(equal("n", 2)));
            }
        }
        let prepared = prepare(&[&detail, &dim], &VortexRelationalPlan::Join(outer));
        assert!(!scheduled(&prepared), "change {change}");
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_ok()
        );
    }
}

fn grouped_pair(
    detail: VortexRelationalPlan,
    dimension: VortexRelationalPlan,
    build: VortexRelationalPlan,
    kind: JoinKind,
    amount: &str,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut first) = join_scans(detail, dimension, kind) else {
        unreachable!()
    };
    first.columns = vec![col(Side::Left, "n", "id"), col(Side::Left, "other", "pos")];
    let grouped = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: build,
        group_by: vec![
            ColumnRef::new("other").unwrap(),
            ColumnRef::new("n").unwrap(),
        ],
        grouping_sets: None,
        measures: vec![VortexSimpleAggregateMeasure::new(
            "sum",
            Some(ColumnRef::new(amount).unwrap()),
            "total".into(),
        )],
    }));
    let VortexRelationalPlan::Join(mut second) =
        join_scans(VortexRelationalPlan::Join(first), grouped, JoinKind::Left)
    else {
        unreachable!()
    };
    let pair = |l, r| VortexRelationalJoinKey {
        left: ColumnRef::new(l).unwrap(),
        right: ColumnRef::new(r).unwrap(),
    };
    second.keys = vec![pair("id", "n"), pair("pos", "other")];
    second.columns = vec![
        col(Side::Left, "pos", "position"),
        col(Side::Right, "total", "value"),
    ];
    VortexRelationalPlan::Join(second)
}

fn pairs(n: Vec<Option<i64>>, other: Vec<i64>) -> ParquetFixture {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("other", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(n)),
            Arc::new(Int64Array::from(other)),
        ],
    )
    .unwrap();
    ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 2)
}

#[test]
fn partial_key_domain_keeps_every_contribution_and_outer_miss() {
    let detail = pairs(
        vec![Some(-2), Some(-2), None, Some(1), Some(-2), Some(-2)],
        vec![8, 2, 2, 8, 2, 9],
    );
    let dim = key_fixture(&[Some(-2), Some(5), None, Some(-2)]);
    let build = pairs(
        vec![Some(-2), Some(4), Some(-2), None, Some(-2), Some(1)],
        vec![2, 2, 8, 9, 2, 9],
    );
    let inputs = [&detail, &dim, &build];
    for kind in [JoinKind::LeftSemi, JoinKind::Inner] {
        for find in [-2, 8] {
            let plan = grouped_pair(
                detail.scan(&["n", "other"], None),
                dim.scan(&["n"], Some(equal("n", find))),
                build.scan(&["n", "other"], None),
                kind,
                "other",
            );
            let prepared = prepare(&inputs, &plan);
            assert!(scheduled(&prepared));
            let before = prepared.snapshot().memory.reserved_bytes;
            let repeats = if kind == JoinKind::Inner { 2 } else { 1 };
            let mut expected = Vec::new();
            if find == -2 {
                for (pos, sum) in [(8, Some(8.0)), (2, Some(4.0)), (2, Some(4.0)), (9, None)] {
                    expected.extend(std::iter::repeat_n(
                        json!({"position":pos,"value":sum}),
                        repeats,
                    ));
                }
            }
            for _ in 0..2 {
                #[cfg(debug_assertions)]
                let obs = Observation::start();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(json_rows(&result), expected);
                assert!(result.execution.native_io_certificate.is_certified());
                assert!(
                    result
                        .execution
                        .input
                        .as_ref()
                        .unwrap()
                        .end_of_input_observed
                );
                #[cfg(debug_assertions)]
                {
                    let obs = obs.finish();
                    assert_eq!(
                        (obs.group_domain_rows, obs.group_domain_kept),
                        (6, if find == -2 { 3 } else { 0 })
                    );
                }
                drop(result);
                prepared
                    .session
                    .shared_memory_pool()
                    .reclaim_optional_memory();
                assert_eq!(before, prepared.snapshot().memory.reserved_bytes);
            }
        }
    }
}

#[test]
fn partial_key_must_be_a_positive_witness_on_the_actual_group_column() {
    let detail = key_fixture(&[Some(3), Some(8)]);
    let dim = key_fixture(&[Some(3), Some(5)]);
    let build = key_fixture(&[None, Some(3), Some(2)]);
    for change in 0..6 {
        let plan = grouped_pair(
            detail.scan(&["n", "other"], None),
            dim.scan(&["n"], (change != 3).then(|| equal("n", 3))),
            if change == 4 {
                detail.scan(&["n", "other"], None)
            } else {
                build.scan(&["n", "other"], None)
            },
            match change {
                0 => JoinKind::LeftAnti,
                1 => JoinKind::Left,
                _ => JoinKind::LeftSemi,
            },
            "other",
        );
        let VortexRelationalPlan::Join(mut plan) = plan else {
            unreachable!()
        };
        if change == 2 {
            plan.keys[0].left = ColumnRef::new("pos").unwrap();
        }
        if change == 5 {
            plan.keys[0].right = ColumnRef::new("other").unwrap();
        }
        let plan = VortexRelationalPlan::Join(plan);
        let prepared = if change == 4 {
            prepare(&[&detail, &dim], &plan)
        } else {
            prepare(&[&detail, &dim, &build], &plan)
        };
        assert!(!scheduled(&prepared), "change {change}");
        prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
    }
}

#[test]
fn grouped_pairs_validate_rejected_decimal_coefficients_before_selection() {
    use vortex::array::dtype::DecimalDType;
    let ints = |keys: &[i64]| PrimitiveArray::from_iter(keys.iter().copied()).into_array();
    let file = |fields: &[(&str, ArrayRef)]| {
        Fixture::new(StructArray::from_fields(fields).unwrap().into_array(), 2)
    };
    let detail = file(&[("n", ints(&[1, 2, 1, 1])), ("other", ints(&[4, 3, 2, 9]))]);
    let dim = file(&[("n", ints(&[1, 2, 1]))]);
    let other = key_fixture(&[Some(1), Some(2), Some(1)]);
    for last in [99, 10_000, -10_000] {
        let build = file(&[
            ("n", ints(&[1, 1, 2, 1, 1, 9])),
            ("other", ints(&[2, 4, 2, 4, 4, 8])),
            (
                "amount",
                crate::native_provider_memory::decimal::option_fixture(
                    [None, Some(70_i128), Some(20), None, Some(30), Some(last)],
                    DecimalDType::new(4, 2),
                ),
            ),
        ]);
        let VortexRelationalPlan::Scan(mut filtered) = dim.scan() else {
            unreachable!()
        };
        filtered.predicate = Some(equal("n", 1));
        for (dimension, registered) in [
            (VortexRelationalPlan::Scan(filtered), vec![]),
            (other.scan(&["n"], Some(equal("n", 1))), vec![&other]),
        ] {
            let plan = grouped_pair(
                detail.scan(),
                dimension,
                build.scan(),
                JoinKind::LeftSemi,
                "amount",
            );
            let prepared = prepare(&registered, &plan);
            assert!(scheduled(&prepared));
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let obs = Observation::start();
            let result = prepared.collect_jsonl(&CancellationToken::default());
            if last == 99 {
                let out = result.unwrap();
                assert_eq!(
                    json_rows(&out),
                    [
                        json!({"position":4,"value":"decimal128(38,2):100"}),
                        json!({"position":2,"value":null}),
                        json!({"position":9,"value":null}),
                    ]
                );
                #[cfg(debug_assertions)]
                {
                    let obs = obs.finish();
                    assert_eq!((obs.group_domain_rows, obs.group_domain_kept), (6, 4));
                }
            } else {
                let err = result.err().unwrap();
                assert!(err.to_string().contains("precision"), "{err}");
                assert_eq!(prepared.snapshot().completed_executions, 0);
            }
            assert_eq!(
                before,
                prepared.snapshot().reserved_without_source_segment_cache()
            );
        }
    }
}

#[test]
fn empty_group_domain_still_completes_the_repeated_source() {
    let detail = key_fixture(&[Some(2), Some(1), Some(2), None]);
    let dim = key_fixture(&[Some(1), None]);
    let plan = request(
        detail.scan(&["n", "other"], None),
        dim.scan(&["n"], Some(equal("n", 4))),
        detail.scan(&["n", "other"], None),
        "min",
        "other",
        Side::Right,
    );
    let prepared = prepare(&[&detail, &dim], &plan);
    assert!(scheduled(&prepared));
    let out = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&out), [] as [serde_json::Value; 0]);
    let input = out.execution.input.as_ref().unwrap();
    assert!(input.end_of_input_observed);
    assert_eq!(input.replay_rows, 4);
    drop(out);
    detail.corrupt_chunk(1, 1);
    assert!(
        prepare(&[&detail, &dim], &plan)
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}

fn adjacent_plan(
    detail: VortexRelationalPlan,
    dimension: VortexRelationalPlan,
    build: VortexRelationalPlan,
    origin: Side,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut first) = join_scans(detail, dimension, JoinKind::Inner)
    else {
        unreachable!()
    };
    first.columns = vec![
        col(origin, "n", "shared"),
        col(Side::Left, "other", "position"),
        col(Side::Right, "other", "dimension"),
    ];
    let VortexRelationalPlan::Join(mut second) =
        join_scans(VortexRelationalPlan::Join(first), build, JoinKind::Inner)
    else {
        unreachable!()
    };
    let pair = |l, r| VortexRelationalJoinKey {
        left: ColumnRef::new(l).unwrap(),
        right: ColumnRef::new(r).unwrap(),
    };
    second.keys = vec![pair("position", "other"), pair("shared", "n")];
    second.columns = vec![
        col(Side::Left, "dimension", "dim"),
        col(Side::Right, "other", "pos"),
    ];
    VortexRelationalPlan::Join(second)
}

fn scheduled(prepared: &PreparedVortexRelational) -> bool {
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("static join")
    };
    let NodeKind::Join { left, right, spec } = &root.kind else {
        panic!("expected join")
    };
    group_domain::schedule(prepared, left, right, spec, &[]).is_some()
}

fn projected_plan(
    detail: &ParquetFixture,
    dimension: &ParquetFixture,
    build: &ParquetFixture,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut outer) = adjacent_plan(
        detail.scan(&["n", "other"], None),
        dimension.scan(&["n", "other"], Some(equal("n", 3))),
        build.scan(&["n", "other"], None),
        Side::Left,
    ) else {
        unreachable!()
    };
    outer.keys = vec![VortexRelationalJoinKey {
        left: ColumnRef::new("dimension").unwrap(),
        right: ColumnRef::new("n").unwrap(),
    }];
    VortexRelationalPlan::Join(outer)
}

#[test]
fn projected_domain_keeps_both_multiplicities_and_order_across_readers() {
    use super::super::track_a_tests::with_parallelism;
    let detail = key_fixture(&[Some(3), None, Some(9), Some(3)]);
    let mut values: Vec<_> = (0..=128).map(|i| i * 8).collect();
    values.insert(64, 8);
    values.insert(8, 63);
    let mut keys = vec![Some(3); values.len()];
    keys[8] = Some(9);
    let dimension = pairs(keys, values.clone());
    let mut input = vec![Some(-1); 32_768];
    for (i, key) in input[..=1024].iter_mut().enumerate() {
        *key = Some(i64::try_from(i).unwrap());
    }
    input[8192] = None;
    input[16384] = Some(8);
    let build = grouped_key_fixture(&input, 4096);
    let mut expected = Vec::new();
    for _ in 0..2 {
        for &value in values.iter().filter(|&&v| v != 63) {
            expected.push(json!({"dim":value,"pos":value}));
            if value == 8 {
                expected.push(json!({"dim":value,"pos":16384}));
            }
        }
    }
    let plan = projected_plan(&detail, &dimension, &build);
    for workers in [1, 4] {
        let prepared = prepare_with_resources(
            &[&detail, &dimension, &build],
            &plan,
            with_parallelism(workers, 256 << 20),
        );
        assert!(scheduled(&prepared));
        let before = prepared.snapshot().memory.reserved_bytes;
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&out), expected);
        assert!(out.execution.native_io_certificate.is_certified());
        let metrics = out.execution.input.as_ref().unwrap();
        assert!(metrics.end_of_input_observed);
        // The filters index two populations of 130 rows. The duplicate
        // on the producer must not cause a duplicate at the reader.
        assert_eq!(metrics.join_build_rows_detached, 260);
        assert_eq!(out.execution.operator_workers, workers as u64);
        drop(out);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

fn count_and_sum(input: VortexRelationalPlan, grouped: bool) -> VortexRelationalPlan {
    let group_by = grouped
        .then(|| ColumnRef::new("dim").unwrap())
        .into_iter()
        .collect();
    VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input,
        group_by,
        grouping_sets: None,
        measures: vec![
            VortexSimpleAggregateMeasure::new("count", None, "rows".into()),
            VortexSimpleAggregateMeasure::new(
                "sum",
                Some(ColumnRef::new("pos").unwrap()),
                "total".into(),
            ),
        ],
    }))
}

#[test]
fn direct_aggregates_share_selected_retention_and_keep_late_duplicate_hits() {
    use super::super::track_a_tests::with_parallelism;

    let detail = key_fixture(&[Some(3), None, Some(9), Some(3)]);
    let mut input = vec![Some(-1); 32_768];
    for (i, key) in input[..=1024].iter_mut().enumerate() {
        *key = Some(i64::try_from(i).unwrap());
    }
    input[8192] = None;
    input[16384] = Some(8);
    let build = grouped_key_fixture(&input, 4096);
    // An outlier beyond the endpoint proposal must preserve the original
    // build. Both shapes have a duplicate key and a row rejected by n=3.
    for outlier in [false, true] {
        let mut values: Vec<i64> = (0..=128).map(|i| i * 8).collect();
        values.insert(64, 8);
        values.insert(8, 63);
        if outlier {
            values[42] = -10;
        }
        let mut keys = vec![Some(3); values.len()];
        keys[8] = Some(9);
        // The selected dimension occurs twice in the fact. Count each
        // duplicate in the two builds independently.
        let mut sums = std::collections::BTreeMap::<i64, (i32, i32)>::new();
        for (&key, &selected) in values.iter().zip(&keys) {
            if selected != Some(3) {
                continue;
            }
            for (pos, _) in input.iter().enumerate().filter(|(_, n)| **n == Some(key)) {
                let group = sums.entry(key).or_default();
                group.0 += 2;
                group.1 += 2 * i32::try_from(pos).unwrap();
            }
        }
        let rows: i32 = sums.values().map(|s| s.0).sum();
        let total: i32 = sums.values().map(|s| s.1).sum();
        let expected: Vec<_> = sums
            .into_iter()
            .map(|(dim, (n, sum))| json!({"dim":dim,"rows":n,"total":f64::from(sum)}))
            .collect();
        let scalar = [json!({"rows":rows, "total":f64::from(total)})];
        let dimension = pairs(keys, values);
        for grouped in [false, true] {
            let plan = count_and_sum(projected_plan(&detail, &dimension, &build), grouped);
            for workers in [1, 4] {
                let prepared = prepare_with_resources(
                    &[&detail, &dimension, &build],
                    &plan,
                    with_parallelism(workers, 256 << 20),
                );
                let before = prepared.snapshot().memory.reserved_bytes;
                let out = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(
                    json_rows(&out),
                    if grouped { &expected[..] } else { &scalar[..] }
                );
                let cert = &out.execution.native_io_certificate;
                assert!(cert.is_certified() && !cert.fallback_attempted);
                let work = &cert.join_work.direct_aggregate;
                assert_eq!(work.chains_considered, 1);
                assert_eq!(work.aggregate_rows, u64::try_from(rows).unwrap());
                assert_eq!(work.source_batches_declined, 0);
                let report = out.execution.input.as_ref().unwrap();
                assert!(report.end_of_input_observed);
                assert_eq!(
                    report.join_build_rows_detached,
                    130 + if outlier { 32_768 } else { 130 }
                );
                drop(out);
                prepared
                    .session
                    .shared_memory_pool()
                    .reclaim_optional_memory();
                assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
            }
        }
    }
}

#[test]
fn projected_domain_checks_held_payloads_before_eliminating_missing_rows() {
    use super::super::track_a_tests::with_parallelism;
    let ints = |values: Vec<i64>| PrimitiveArray::from_iter(values).into_array();
    let file = |fields: &[(&str, ArrayRef)]| {
        Fixture::new(StructArray::from_fields(fields).unwrap().into_array(), 4096)
    };
    let detail = file(&[("n", ints(vec![3])), ("other", ints(vec![5]))]);
    let dim = file(&[
        ("n", ints(vec![3; 129])),
        ("other", ints((0..=128).map(|k| 8 * k).collect())),
    ]);
    let VortexRelationalPlan::Scan(mut scan) = dim.scan() else {
        unreachable!()
    };
    scan.predicate = Some(equal("n", 3));
    for invalid in [false, true] {
        let mut fields = vec![
            ("n", ints((0..16384).collect())),
            ("other", ints((0..16384).collect())),
        ];
        if invalid {
            let mut data = vec![1.0_f64; 16384];
            data[1024] = f64::NAN;
            fields.push(("value", PrimitiveArray::from_iter(data).into_array()));
        }
        let later = file(&fields);
        let VortexRelationalPlan::Join(mut outer) = adjacent_plan(
            detail.scan(),
            VortexRelationalPlan::Scan(scan.clone()),
            later.scan(),
            Side::Left,
        ) else {
            unreachable!()
        };
        outer.keys = vec![VortexRelationalJoinKey {
            left: ColumnRef::new("dimension").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }];
        if invalid {
            outer.columns.push(col(Side::Right, "value", "float"));
        }
        let plan = VortexRelationalPlan::Join(outer);
        let prepared = prepare_with_resources(&[], &plan, with_parallelism(4, 256 << 20));
        assert_eq!(scheduled(&prepared), !invalid);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let out = prepared.collect_jsonl(&CancellationToken::default());
        if invalid {
            let error = out.err().expect("non-finite last match");
            assert!(error.to_string().contains("finite"), "{error}");
            // The measure only needs pos. The earlier joined output
            // still owns the validation of float on the last match.
            for grouped in [false, true] {
                let direct = count_and_sum(plan.clone(), grouped);
                let prepared = prepare_with_resources(&[], &direct, with_parallelism(4, 256 << 20));
                let prior = prepared.snapshot().reserved_without_source_segment_cache();
                let failure = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .err()
                    .expect("aggregate lost the non-finite match");
                assert_eq!(failure.to_string(), error.to_string());
                assert_eq!(
                    prior,
                    prepared.snapshot().reserved_without_source_segment_cache()
                );
            }
        } else {
            let out = out.unwrap();
            assert_eq!(
                json_rows(&out),
                (0..=128)
                    .map(|k| json!({"dim":8*k,"pos":8*k}))
                    .collect::<Vec<_>>()
            );
            assert!(out.execution.native_io_certificate.is_certified());
        }
        assert_eq!(
            before,
            prepared.snapshot().reserved_without_source_segment_cache()
        );
    }
}

#[test]
fn projected_domain_requires_a_filtered_right_origin_and_independent_build() {
    let left = key_fixture(&[Some(3)]);
    let first = key_fixture(&[Some(3), Some(8)]);
    let later = grouped_key_fixture(&vec![Some(0); 16_384], 4096);
    for change in 0..5 {
        let VortexRelationalPlan::Join(mut outer) = projected_plan(&left, &first, &later) else {
            unreachable!()
        };
        let VortexRelationalPlan::Join(inner) = &mut outer.left else {
            unreachable!()
        };
        match change {
            0 => outer.kind = JoinKind::Left,
            1 => outer.keys[0].left = ColumnRef::new("position").unwrap(),
            2 => inner.right = first.scan(&["n", "other"], None),
            3 => inner.left = later.scan(&["n", "other"], None),
            _ => outer.keys[0].left = ColumnRef::new("shared").unwrap(),
        }
        let plan = VortexRelationalPlan::Join(outer);
        let prepared = if change == 3 {
            prepare(&[&first, &later], &plan)
        } else {
            prepare(&[&left, &first, &later], &plan)
        };
        assert!(!scheduled(&prepared), "case {change}");
    }
}

fn held_keys(keys: &[Option<i64>]) -> Fixture {
    let n = PrimitiveArray::from_option_iter(keys.iter().copied()).into_array();
    let other = PrimitiveArray::from_iter(0..i64::try_from(keys.len()).unwrap()).into_array();
    Fixture::new(
        StructArray::from_fields(&[("n", n), ("other", other)])
            .unwrap()
            .into_array(),
        2,
    )
}

#[test]
fn adjacent_domains_bind_each_owner_and_preserve_both_key_components() {
    let keys: [&[Option<i64>]; 3] = [
        &[Some(3), Some(8), Some(3), None, Some(3)],
        &[Some(3), None, Some(3), Some(8)],
        &[Some(3), Some(9), Some(3), None, Some(4), Some(3), Some(9)],
    ];
    let files = keys.map(held_keys);
    let batches = keys.map(key_fixture);
    for mask in 0_u8..8 {
        let mut registered = vec![];
        let [detail, dimension, build] = std::array::from_fn(|i| {
            let predicate = (i == 1).then(|| equal("n", 3));
            if mask & (1 << i) == 0 {
                registered.push(&batches[i]);
                batches[i].scan(&["n", "other"], predicate)
            } else {
                let VortexRelationalPlan::Scan(mut scan) = files[i].scan() else {
                    unreachable!()
                };
                scan.predicate = predicate;
                VortexRelationalPlan::Scan(scan)
            }
        });
        let plan = adjacent_plan(detail, dimension, build, Side::Right);
        let mut prepared = prepare(&registered, &plan);
        assert!(scheduled(&prepared), "file mask {mask}");
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let token = CancellationToken::default();
        let cancelled = prepared.for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        });
        assert!(cancelled.err().unwrap().to_string().contains("cancelled"));
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
        #[cfg(debug_assertions)]
        let observed = Observation::start();
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&out),
            [(0, 0), (2, 0), (0, 2), (2, 2)].map(|(dim, pos)| json!({"dim":dim,"pos":pos})),
            "file mask {mask}"
        );
        assert!(out.execution.native_io_certificate.is_certified());
        #[cfg(debug_assertions)]
        {
            let counts = observed.finish();
            assert_eq!(
                (counts.adjacent_build_rows, counts.adjacent_build_kept),
                (7, 3)
            );
        }
        drop(out);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
        for i in 0..prepared.batch_sources.len() {
            let usage = prepared.batch_sources[i].usage;
            prepared.batch_sources[i].usage = batch_input::Usage::replay();
            assert!(!scheduled(&prepared), "replay at {i}, mask {mask}");
            prepared.batch_sources[i].usage = usage;
            let local = prepared.batch_sources[i].local.take();
            assert!(!scheduled(&prepared), "callback at {i}, mask {mask}");
            prepared.batch_sources[i].local = local;
        }
    }
}

#[test]
fn mixed_equality_declines_aliases_and_checks_generation_after_binding() {
    let dimension = key_fixture(&[Some(3), Some(3)]);
    let detail = held_keys(&[Some(3), Some(3)]);
    let build = held_keys(&[Some(3), Some(8)]);
    let make = |other: &Fixture| {
        let plan = adjacent_plan(
            detail.scan(),
            dimension.scan(&["n", "other"], Some(equal("n", 3))),
            other.scan(),
            Side::Left,
        );
        prepare(&[&dimension], &plan)
    };
    let repeated = make(&detail);
    assert!(!scheduled(&repeated));
    assert_eq!(
        json_rows(
            &repeated
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        )
        .len(),
        4
    );
    let prepared = make(&build);
    assert!(scheduled(&prepared));
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    build.replace();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}

#[test]
fn adjacent_equality_can_filter_one_build_component_without_changing_orders() {
    let detail = key_fixture(&[Some(3), Some(8), Some(3), None, Some(3)]);
    let dimension = key_fixture(&[Some(3), None, Some(3), Some(8)]);
    let build = key_fixture(&[Some(3), Some(9), Some(3), None, Some(4), Some(3), Some(9)]);
    let files = [&detail, &dimension, &build];
    let make = |origin| {
        adjacent_plan(
            detail.scan(&["n", "other"], None),
            dimension.scan(&["n", "other"], Some(equal("n", 3))),
            build.scan(&["n", "other"], None),
            origin,
        )
    };
    for origin in [Side::Right, Side::Left] {
        let plan = make(origin);
        let prepared = prepare(&files, &plan);
        assert!(scheduled(&prepared));
        let before = prepared.snapshot().memory.reserved_bytes;
        let token = CancellationToken::default();
        let error = prepared
            .for_each_batch(&token, |_, _| {
                token.cancel();
                Ok(())
            })
            .err()
            .unwrap();
        assert!(error.to_string().contains("cancelled"), "{error}");
        for _ in 0..2 {
            #[cfg(debug_assertions)]
            let observed = Observation::start();
            let out = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&out),
                [(0, 0), (2, 0), (0, 2), (2, 2)].map(|(dim, pos)| json!({"dim":dim,"pos":pos}))
            );
            assert!(out.execution.native_io_certificate.is_certified());
            assert!(out.execution.input.as_ref().unwrap().end_of_input_observed);
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                assert_eq!(
                    (counts.adjacent_build_rows, counts.adjacent_build_kept),
                    (7, 3)
                );
            }
            drop(out);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        }
    }
}

#[test]
fn direct_aggregate_borrows_one_component_but_probes_the_full_key() {
    use super::super::track_a_tests::with_parallelism;
    let detail = key_fixture(&[Some(3), Some(8), Some(3), None, Some(3)]);
    let dimension = key_fixture(&[Some(3), None, Some(3), Some(8)]);
    let build = key_fixture(&[Some(3), Some(9), Some(3), None, Some(4), Some(3), Some(9)]);
    for origin in [Side::Right, Side::Left] {
        let joined = adjacent_plan(
            detail.scan(&["n", "other"], None),
            dimension.scan(&["n", "other"], Some(equal("n", 3))),
            build.scan(&["n", "other"], None),
            origin,
        );
        let grouped = count_and_sum(joined, true);
        for lanes in [1, 4] {
            let prepared = prepare_with_resources(
                &[&detail, &dimension, &build],
                &grouped,
                with_parallelism(lanes, 64 << 20),
            );
            let before = prepared.snapshot().memory.reserved_bytes;
            #[cfg(debug_assertions)]
            let observed = Observation::start();
            let out = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let certificate = &out.execution.native_io_certificate;
            assert!(certificate.is_certified() && !certificate.fallback_attempted);
            assert_eq!(certificate.join_work.direct_aggregate.aggregate_rows, 4);
            assert_eq!(
                json_rows(&out),
                [0, 2].map(|dim| json!({"dim":dim, "rows":2, "total":2.0}))
            );
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                assert_eq!(
                    (counts.adjacent_build_rows, counts.adjacent_build_kept),
                    (7, 3)
                );
            }
            drop(out);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        }
    }
}

#[test]
fn parallel_aggregate_keeps_adjacent_dimension_restrictions_and_duplicate_keys() {
    use super::super::track_a_tests::with_parallelism;
    const ROWS: usize = 32_768;
    let keys: Vec<_> = (0..ROWS)
        .map(|i| Some(i64::try_from(i % 8).unwrap()))
        .collect();
    let detail = grouped_key_fixture(&keys, 4096);
    let dimension = key_fixture(&[Some(3), None, Some(3), Some(8)]);
    let build = grouped_key_fixture(&keys, 4096);
    let files = [&detail, &dimension, &build];
    let joined = adjacent_plan(
        detail.scan(&["n", "other"], None),
        dimension.scan(&["n", "other"], Some(equal("n", 3))),
        build.scan(&["n", "other"], None),
        Side::Right,
    );
    // The comparison requires ordinary assembly of both join columns.
    let filter = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: joined,
        predicate: Expression::new(
            ExprId::new("take").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("pos")),
                op: ComparisonOp::Gt,
                right: Box::new(column("dim")),
            },
        ),
    }));
    let request = aggregate(filter, false);
    for lanes in [1, 4] {
        let prepared = prepare_with_resources(&files, &request, with_parallelism(lanes, 256 << 20));
        #[cfg(debug_assertions)]
        let observed = Observation::start();
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&out), [json!({"rows": ROWS / 4})]);
        assert!(out.execution.native_io_certificate.is_certified());
        let input = out.execution.input.as_ref().unwrap();
        assert_eq!(
            input.persistent_aggregate_states,
            if lanes > 1 { 4 } else { 0 }
        );
        #[cfg(debug_assertions)]
        {
            let observed = observed.finish();
            assert_eq!(observed.adjacent_build_rows, ROWS as u64);
            assert_eq!(observed.adjacent_build_kept, (ROWS / 8) as u64);
        }
    }
}

#[test]
fn adjacent_evidence_requires_independent_sources_and_exact_inner_key_origin() {
    let fact = key_fixture(&[Some(2), None, Some(4)]);
    let d = key_fixture(&[Some(2), Some(3)]);
    let b = key_fixture(&[Some(4), Some(2), None]);
    for change in 0..6 {
        let plan = adjacent_plan(
            fact.scan(&["n", "other"], None),
            d.scan(&["n", "other"], (change != 3).then(|| equal("n", 2))),
            if change == 4 {
                fact.scan(&["n", "other"], None)
            } else {
                b.scan(&["n", "other"], None)
            },
            Side::Left,
        );
        let VortexRelationalPlan::Join(mut outer) = plan else {
            unreachable!()
        };
        let VortexRelationalPlan::Join(inner) = &mut outer.left else {
            unreachable!()
        };
        match change {
            0 => outer.kind = JoinKind::Left,
            1 => inner.kind = JoinKind::Left,
            2 => outer.keys[1].left = ColumnRef::new("dimension").unwrap(),
            5 => outer.keys.truncate(1),
            _ => {}
        }
        let plan = VortexRelationalPlan::Join(outer);
        let prepared = if change == 4 {
            prepare(&[&fact, &d], &plan)
        } else {
            prepare(&[&fact, &d, &b], &plan)
        };
        assert!(!scheduled(&prepared), "change {change}");
        prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
    }
}

#[test]
fn held_text_dimension_can_lend_an_alias_to_a_checked_decimal_build() {
    use vortex::array::{
        arrays::{DecimalArray, VarBinArray},
        dtype::DecimalDType,
    };
    let ints = |keys: &[i64]| PrimitiveArray::from_iter(keys.iter().copied()).into_array();
    let file = |fields: &[(&str, ArrayRef)]| {
        Fixture::new(StructArray::from_fields(fields).unwrap().into_array(), 2)
    };
    let detail = file(&[("n", ints(&[3, 1, 3, 3])), ("other", ints(&[9, 4, 9, 8]))]);
    let dim = file(&[
        ("n", ints(&[3, 1, 3, 2])),
        ("other", ints(&[10, 20, 30, 40])),
        (
            "note",
            VarBinArray::from(vec!["✓", "no", "✓", "no"]).into_array(),
        ),
    ]);
    let VortexRelationalPlan::Scan(mut filtered) = dim.scan() else {
        unreachable!()
    };
    filtered.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("note").unwrap(),
        op: ComparisonOp::Eq,
        value: StatValue::Utf8("✓".into()),
    });
    let build = file(&[
        ("n", ints(&[3, 2, 3, 1, 3, 1])),
        ("other", ints(&[9, 4, 9, 4, 8, 9])),
        (
            "price",
            DecimalArray::from_option_iter(
                [Some(1_i128), None, Some(3), Some(4), Some(5), Some(6)],
                DecimalDType::new(4, 2),
            )
            .into_array(),
        ),
    ]);
    let plan = adjacent_plan(
        detail.scan(),
        VortexRelationalPlan::Scan(filtered),
        build.scan(),
        Side::Right,
    );
    let VortexRelationalPlan::Join(mut root) = plan else {
        unreachable!()
    };
    root.columns.push(col(Side::Right, "price", "charge"));
    let prepared = prepare(&[], &VortexRelationalPlan::Join(root));
    assert!(scheduled(&prepared));
    #[cfg(debug_assertions)]
    let observation = Observation::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = [
        (10, 9, 1),
        (10, 9, 3),
        (30, 9, 1),
        (30, 9, 3),
        (10, 9, 1),
        (10, 9, 3),
        (30, 9, 1),
        (30, 9, 3),
        (10, 8, 5),
        (30, 8, 5),
    ]
    .map(|(dim, pos, price)| {
        json!({
            "dim": dim, "pos": pos, "charge": format!("decimal128(4,2):{price}")
        })
    });
    assert_eq!(json_rows(&result), expected);
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(
            (counts.adjacent_build_rows, counts.adjacent_build_kept),
            (6, 3)
        );
    }
}

fn decimals(last: i128, precision: u8) -> Fixture {
    use vortex::array::dtype::DecimalDType;
    Fixture::with_strategy_statistics(
        StructArray::new(
            FieldNames::from(["n", "price"]),
            vec![
                PrimitiveArray::from_iter([1_i64, 2, 1, 1, 7]).into_array(),
                crate::native_provider_memory::decimal::option_fixture(
                    [Some(100_i128), Some(20), None, Some(201), Some(last)],
                    DecimalDType::new(precision, 2),
                ),
            ],
            5,
            Validity::NonNullable,
        )
        .into_array(),
        3,
        vec![],
        crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(2),
        vec![],
    )
}

fn decimal_request(fact: &Fixture, dimension: &Fixture) -> VortexRelationalPlan {
    let VortexRelationalPlan::Scan(mut scan) = dimension.scan() else {
        unreachable!()
    };
    scan.predicate = Some(equal("n", 1));
    request(
        fact.scan(),
        VortexRelationalPlan::Scan(scan),
        fact.scan(),
        "avg",
        "price",
        Side::Right,
    )
}

#[test]
fn held_decimal_domain_preserves_nulls_precision_and_failure_on_a_rejected_key() {
    let dim = Fixture::new(
        single("n", PrimitiveArray::from_iter([1_i64, 3]).into_array()),
        1,
    );
    let fact = decimals(9999, 4);
    let prepared = prepare(&[], &decimal_request(&fact, &dim));
    assert!(scheduled(&prepared));
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(prepared.snapshot().completed_executions, 0);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [
            json!({"position":"decimal128(4,2):100","total":"decimal128(38,12):1505000000000"}),
            json!({"position":null,"total":"decimal128(38,12):1505000000000"}),
            json!({"position":"decimal128(4,2):201","total":"decimal128(38,12):1505000000000"}),
        ]
    );
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );

    let wide = decimals(9999, 38);
    let untouched = prepare(&[], &decimal_request(&wide, &dim));
    assert!(!scheduled(&untouched));
    for last in [10_000, -10_000] {
        let invalid = decimals(last, 4);
        let operation = prepare(&[], &decimal_request(&invalid, &dim));
        assert!(scheduled(&operation));
        let before = operation.snapshot().reserved_without_source_segment_cache();
        let error = operation
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap();
        assert!(error.to_string().contains("precision"), "{error}");
        assert_eq!(operation.snapshot().completed_executions, 0);
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}
