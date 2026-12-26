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

fn admits(plan: &PreparedVortexRelational) -> bool {
    let PreparedRoot::Bound(root) = &plan.root else {
        panic!("expected static root")
    };
    let NodeKind::Join { left, right, spec } = &root.kind else {
        panic!("expected left join")
    };
    group_domain::upstream(plan, left, right, spec).is_some()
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
        assert!(admits(&prepared));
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
    assert!(!admits(&other));
    let plain = make(&detail);
    assert!(admits(&prepare(&[&detail, &dim], &plain)));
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
        assert!(!admits(&prepared), "change {change}");
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_ok()
        );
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
    assert!(admits(&prepared));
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
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    Fixture::with_strategy_statistics(
        StructArray::new(
            FieldNames::from(["n", "price"]),
            vec![
                PrimitiveArray::from_iter([1_i64, 2, 1, 1, 7]).into_array(),
                DecimalArray::from_option_iter(
                    [Some(100_i128), Some(20), None, Some(201), Some(last)],
                    DecimalDType::new(precision, 2),
                )
                .into_array(),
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
    assert!(admits(&prepared));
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
    assert!(!admits(&untouched));
    for last in [10_000, -10_000] {
        let invalid = decimals(last, 4);
        let operation = prepare(&[], &decimal_request(&invalid, &dim));
        assert!(admits(&operation));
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
