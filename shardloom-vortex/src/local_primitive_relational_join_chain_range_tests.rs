//! A chain should share each sealed build once. A duplicate can cross
//! flush boundaries in either stage. Only the coordinator emits a tail.
use super::*;
use shardloom_core::BinaryOp;

fn dimensions(duplicate: bool) -> [Fixture; 2] {
    let first = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::from_iter([3_i64, 3, 1, 8]).into_array(),
        ),
        (
            "lookup",
            PrimitiveArray::from_iter([9_i64, 7, 7, 5]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let keys = if duplicate {
        [7_i64, 9, 7, 12]
    } else {
        [7_i64, 9, 8, 12]
    };
    let second = StructArray::from_fields(&[
        ("key", PrimitiveArray::from_iter(keys).into_array()),
        (
            "scale",
            PrimitiveArray::from_iter([2_i64, 3, 4, 5]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    [Fixture::new(first, 2), Fixture::new(second, 2)]
}

fn plan(fact: &Fixture, dims: &[Fixture; 2], kind: JoinKind) -> VortexRelationalPlan {
    let first = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fact.scan(),
        right: dims[0].scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "amount", "value"),
            column(Side::Right, "lookup", "link"),
        ],
    }));
    let rename = |name: &str, alias: &str| {
        (
            alias.into(),
            Expression::column(ExprId::new(alias).unwrap(), ColumnRef::new(name).unwrap()),
        )
    };
    let projected = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: first,
        expressions: vec![rename("link", "next"), rename("value", "paid")],
    }));
    let last = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: projected,
        right: dims[1].scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("next").unwrap(),
            right: ColumnRef::new("key").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "paid", "v"),
            column(Side::Right, "scale", "factor"),
        ],
    }));
    let input = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: last,
        expressions: vec![
            rename("factor", "rate"),
            super::super::measure_tests::arithmetic("total", "v", BinaryOp::Multiply, "factor"),
        ],
    }));
    aggregate(
        input,
        &["rate"],
        vec![
            measure("count", None, "n"),
            measure("sum", Some("total"), "amount"),
        ],
    )
}

#[test]
fn chained_ranges_preserve_duplicate_order_exact_products_and_emit_one_tail() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    let first = 2 * ROWS - 5;
    for (kind, duplicate) in [(JoinKind::Full, false), (JoinKind::Inner, true)] {
        let dims = dimensions(duplicate);
        let request = plan(&source[0], &dims, kind);
        let mut expected = vec![
            json!({"rate":3,"n":ROWS-3,"amount":3.0}),
            json!({"rate":2,"n":ROWS-2,"amount":16.0}),
        ];
        let matches = if duplicate {
            expected.push(json!({"rate":4,"n":ROWS-2,"amount":32.0}));
            first + ROWS - 2
        } else {
            expected.extend([
                json!({"rate":4,"n":1,"amount":null}),
                json!({"rate":5,"n":1,"amount":null}),
            ]);
            first
        };
        for lanes in [1, 4] {
            let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            assert_eq!(result.execution.operator_workers, lanes.min(2) as u64);
            let work = &result
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate;
            assert_eq!(work.aggregate_rows, matches as u64);
            assert_eq!(work.match_rows, (matches + first) as u64);
            assert_eq!(work.source_batches_declined, 0);
            assert_eq!(work.chains_considered, 1);
            assert!(work.probe_filters_pushed <= 1);
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn chained_ranges_follow_small_signed_intervals_across_dimension_chunks() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    // Both keys come from complete, descending intervals. The later
    // probe follows positions into a different chunk of the first build.
    let first = StructArray::from_fields(&[
        ("id", PrimitiveArray::from_iter([3_i64, 2, 1]).into_array()),
        (
            "lookup",
            PrimitiveArray::from_iter([8_i64, 7, 9]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let second = StructArray::from_fields(&[
        ("key", PrimitiveArray::from_iter([9_i64, 8, 7]).into_array()),
        (
            "scale",
            PrimitiveArray::from_iter([5_i64, 3, 2]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let dims = [Fixture::new(first, 2), Fixture::new(second, 2)];
    let request = plan(&source[0], &dims, JoinKind::Inner);
    let expected = [
        json!({"rate":3, "n":ROWS-3, "amount":3.0}),
        json!({"rate":5, "n":1, "amount":35.0}),
    ];
    for lanes in [1, 4] {
        let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let receipt = &result.execution.native_io_certificate;
        assert!(receipt.is_certified() && !receipt.fallback_attempted);
        let work = &receipt.join_work;
        assert_eq!(work.runtime_filter.consecutive_builds, 2);
        assert_eq!(work.runtime_filter.retained_bytes, 0);
        assert_eq!(work.direct_aggregate.chains_considered, 1);
        assert_eq!(work.direct_aggregate.aggregate_rows, (ROWS - 2) as u64);
        assert_eq!(work.direct_aggregate.match_rows, (2 * (ROWS - 2)) as u64);
        #[cfg(debug_assertions)]
        {
            let counts = observed.finish();
            if lanes == 1 {
                assert_eq!(counts.join_build_hash_rows, 0);
                assert_eq!(counts.join_ordered_replayed_rows, 0);
            }
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn range_admission_bounds_the_whole_chain_before_summing_signed_values() {
    // Only one build row matches. Unrelated duplicates make the upper bound
    // for five stages 2^14 * (2^10)^5. The answer is still safe in order.
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    let ids = PrimitiveArray::from_iter((0..1024).map(|i| if i == 0 { 3_i64 } else { 99 }));
    let dim = Fixture::new(
        StructArray::from_fields(&[("id", ids.into_array())])
            .unwrap()
            .into_array(),
        1024,
    );
    for (depth, workers) in [(4, 2), (5, 1)] {
        let mut input = source[0].scan();
        for _ in 0..depth {
            input = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
                left: input,
                right: dim.scan(),
                kind: JoinKind::Inner,
                condition: None,
                keys: vec![VortexRelationalJoinKey {
                    left: ColumnRef::new("k").unwrap(),
                    right: ColumnRef::new("id").unwrap(),
                }],
                columns: vec![
                    column(Side::Left, "k", "k"),
                    column(Side::Left, "amount", "amount"),
                ],
            }));
        }
        let request = aggregate(
            input,
            &[],
            vec![
                measure("count", None, "n"),
                measure("sum", Some("amount"), "total"),
            ],
        );
        let prepared = prepare_relational(&request, with_lanes(4)).unwrap();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), vec![json!({"n":ROWS-3,"total":1.0})]);
        assert_eq!(result.execution.operator_workers, workers, "depth {depth}");
        let work = &result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(work.match_rows, ((ROWS - 3) * depth) as u64);
        assert_eq!(work.source_batches_declined, 0);
    }
}

#[test]
fn chained_range_failure_in_last_page_never_publishes_a_partial_group() {
    let source = sources(
        PrimitiveArray::from_iter((0..ROWS).map(|i| if i == ROWS - 1 { i64::MAX } else { 1 }))
            .into_array(),
    );
    let dims = dimensions(true);
    let request = plan(&source[0], &dims, JoinKind::Inner);
    for lanes in [1, 4] {
        let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let mut published = 0;
        let error = prepared
            .for_each_batch(&CancellationToken::default(), |_, _| {
                published += 1;
                Ok(())
            })
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("signed integer arithmetic overflow"),
            "{error}"
        );
        assert_eq!(published, 0);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}
