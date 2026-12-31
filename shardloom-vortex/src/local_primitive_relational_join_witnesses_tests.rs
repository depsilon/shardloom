//! Two ordered existence checks share input only when their native source
//! and original coordinate space are identical.
use super::*;

fn compare(left: &str, op: ComparisonOp, right: &str) -> Expression {
    Expression::new(
        ExprId::new("compare").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(column(left)),
            op,
            right: Box::new(column(right)),
        },
    )
}

fn existence(
    left: VortexRelationalPlan,
    right: VortexRelationalPlan,
    kind: JoinKind,
    op: ComparisonOp,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut join) = join_scans(left, right, kind) else {
        unreachable!()
    };
    join.columns.retain(|field| field.column.as_str() != "text");
    for field in &mut join.columns {
        field.output_column = field.column.as_str().to_owned();
    }
    join.condition = Some(compare("right.other", op, "left.other"));
    VortexRelationalPlan::Join(join)
}

fn filtered(source: &ParquetFixture) -> VortexRelationalPlan {
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: source.scan(&["n", "other"], None),
        predicate: compare("other", ComparisonOp::Gt, "n"),
    }))
}

#[test]
fn ordered_existence_reads_shared_build_once_and_applies_both_conditions() {
    let probe = key_fixture(&[Some(1), Some(1), Some(4), None, Some(3), Some(4), Some(1)]);
    let build = key_fixture(&[Some(1), Some(1), Some(3), None, Some(4), Some(1), Some(4)]);
    let inner = existence(
        probe.scan(&["n", "other"], None),
        build.scan(&["n", "other"], None),
        JoinKind::LeftSemi,
        ComparisonOp::NotEq,
    );
    let outer = existence(
        inner,
        filtered(&build),
        JoinKind::LeftAnti,
        ComparisonOp::Lt,
    );
    let prepared = prepare(&[&probe, &build], &outer);
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("expected static proof")
    };
    let NodeKind::Join { left, right, spec } = &root.kind else {
        panic!("ordered anti join")
    };
    assert!(join_witnesses::Pair::admit(&prepared, left, right, spec).is_some());
    let before = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        // The filtered build contains (1,5) and (4,6). Only the last
        // probe is excluded by the anti join. A NULL key has no witness.
        assert_eq!(
            json_rows(&result),
            [
                json!({"n":1,"other":0}),
                json!({"n":1,"other":1}),
                json!({"n":4,"other":2}),
                json!({"n":3,"other":4}),
                json!({"n":4,"other":5})
            ]
        );
        let report = result.execution.input.as_ref().unwrap();
        assert!(report.end_of_input_observed);
        // Seven build rows plus six probe rows after key pruning.
        assert_eq!(report.columnar_rows_decoded, 13);
        assert_eq!((report.replay_passes, report.replay_rows), (0, 0));
        assert!(result.execution.native_io_certificate.is_certified());
        drop(result);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

fn ordered_file(pairs: &[(i64, i64)]) -> Fixture {
    Fixture::new(
        StructArray::new(
            FieldNames::from(["n", "other"]),
            vec![
                PrimitiveArray::from_iter(pairs.iter().map(|&(n, _)| n)).into_array(),
                PrimitiveArray::from_iter(pairs.iter().map(|&(_, v)| v)).into_array(),
            ],
            pairs.len(),
            Validity::NonNullable,
        )
        .into_array(),
        2,
    )
}

#[test]
fn ordered_witness_ranges_capture_one_input_and_merge_before_the_probe() {
    use super::super::track_a_tests::with_parallelism;
    const ROWS: usize = 32_771;
    let keys: Vec<_> = (0..ROWS)
        .map(|i| {
            if i.is_multiple_of(127) {
                None
            } else {
                Some(i64::try_from(i / 5).unwrap())
            }
        })
        .collect();
    let fixture = grouped_key_fixture(&keys, 4096);
    let scan = || fixture.scan(&["n", "other"], None);
    let inner = existence(scan(), scan(), JoinKind::LeftSemi, ComparisonOp::NotEq);
    let plan = existence(
        inner,
        filtered(&fixture),
        JoinKind::LeftAnti,
        ComparisonOp::Lt,
    );
    let run = |lanes| fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
    let reference = run(1).collect_jsonl(&CancellationToken::default()).unwrap();
    let expected = json_rows(&reference);
    // Every group has at least two valid witnesses, except the final
    // one-row group. Only the first non-null probe can pass the exclusion.
    assert_eq!(expected.len(), ROWS / 5);
    let prepared = run(4);
    let pool = prepared.session.shared_compute_pool(4).unwrap().unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    for reduced in [false, true] {
        let _limit = reduced.then(|| pool.scope_active_worker_limit(1));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&result);
        assert_eq!(rows.len(), expected.len());
        for (actual, expect) in rows.iter().zip(&expected) {
            assert_eq!(actual, expect);
        }
        assert!(result.execution.native_io_certificate.is_certified());
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(
            (
                report.replay_sources,
                report.replay_passes,
                report.replay_rows
            ),
            (1, 1, ROWS as u64)
        );
        assert_eq!(report.rows, ROWS as u64);
        assert_eq!(
            report.columnar_rows_decoded,
            if reduced { 0 } else { ROWS as u64 }
        );
        let lanes = if reduced { 2 } else { 4 };
        assert_eq!(report.parallel_range_tasks, lanes);
        assert_eq!(report.operator_workers, lanes);
        assert_eq!(report.join_build_rows_detached, 0);
        drop(result);
        assert_eq!(pool.snapshot().queued_jobs, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn paired_membership_probes_reduce_on_replay_ranges_and_keep_the_exclusion() {
    use super::super::track_a_tests::with_parallelism;
    const ROWS: usize = 32_771;
    let keys: Vec<_> = (0..ROWS)
        .map(|row| Some(i64::try_from(row / 5).unwrap()))
        .collect();
    let fixture = grouped_key_fixture(&keys, 4096);
    let scan = || fixture.scan(&["n", "other"], None);
    let include = existence(scan(), scan(), JoinKind::LeftSemi, ComparisonOp::NotEq);
    let exclude = existence(
        include,
        filtered(&fixture),
        JoinKind::LeftAnti,
        ComparisonOp::Lt,
    );
    let plan = aggregate(exclude, false);
    // At key zero, row zero does not pass the build predicate, so two
    // probes survive. The final singleton has no unequal witness.
    let expected = vec![json!({"rows": ROWS / 5 + 1})];
    for lanes in [1, 4] {
        let prepared = fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert!(result.execution.native_io_certificate.is_certified());
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.replay_rows, ROWS as u64);
        assert_eq!(report.columnar_rows_decoded, ROWS as u64);
        assert_eq!(
            report.persistent_aggregate_states,
            if lanes > 1 { 4 } else { 0 }
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn ordered_existence_reuses_one_native_file_scan_and_releases_after_cancellation() {
    let probe = ordered_file(&[(1, 3), (1, 4), (2, 9), (3, 2), (4, 0), (5, 8)]);
    let build = ordered_file(&[(1, 3), (1, 5), (2, 1), (2, 1), (3, 2), (5, 8), (5, 4)]);
    let inner = existence(
        probe.scan(),
        build.scan(),
        JoinKind::LeftSemi,
        ComparisonOp::NotEq,
    );
    let right = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: build.scan(),
        predicate: compare("other", ComparisonOp::Gt, "n"),
    }));
    let operation = prepare(
        &[],
        &existence(inner, right, JoinKind::LeftAnti, ComparisonOp::Lt),
    );
    let PreparedRoot::Bound(root) = &operation.root else {
        panic!("expected bound relation")
    };
    let NodeKind::Join { left, right, spec } = &root.kind else {
        panic!("ordered anti join")
    };
    assert!(join_witnesses::Pair::admit(&operation, left, right, spec).is_some());
    let baseline = operation.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let error = operation
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(operation.snapshot().completed_executions, 0);
    for _ in 0..2 {
        let result = operation
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [
                json!({"n":1,"other":3}),
                json!({"n":2,"other":9}),
                json!({"n":5,"other":8}),
            ]
        );
        let cert = &result.execution.native_io_certificate;
        assert!(cert.is_certified());
        let scans = &cert.file_scans.contracts;
        assert_eq!(scans.len(), 2);
        assert!(
            scans
                .iter()
                .all(|scan| scan.provider_scan_invocations == Some(1))
        );
        assert_eq!(
            scans.iter().filter(|scan| scan.delivered_rows == 7).count(),
            1
        );
        drop(result);
        operation
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn ordered_existence_requires_identical_original_operands_and_the_positive_domain() {
    let probe = key_fixture(&[Some(1), Some(2), Some(1)]);
    let build = key_fixture(&[Some(1), Some(2), Some(1)]);
    for (first_filter, lhs, rhs, op) in [
        (true, "right.other", "left.other", ComparisonOp::Lt),
        (false, "right.n", "left.other", ComparisonOp::Lt),
        (false, "right.other", "left.n", ComparisonOp::Lt),
        (false, "right.other", "left.other", ComparisonOp::Eq),
    ] {
        let positive = if first_filter {
            filtered(&build)
        } else {
            build.scan(&["n", "other"], None)
        };
        let inner = existence(
            probe.scan(&["n", "other"], None),
            positive,
            JoinKind::LeftSemi,
            ComparisonOp::NotEq,
        );
        let mut plan = existence(inner, filtered(&build), JoinKind::LeftAnti, op);
        let VortexRelationalPlan::Join(join) = &mut plan else {
            unreachable!()
        };
        join.condition = Some(compare(lhs, op, rhs));
        let prepared = prepare(&[&probe, &build], &plan);
        let PreparedRoot::Bound(root) = &prepared.root else {
            unreachable!()
        };
        let NodeKind::Join { left, right, spec } = &root.kind else {
            unreachable!()
        };
        assert!(join_witnesses::Pair::admit(&prepared, left, right, spec).is_none());
    }
}

#[test]
fn ordered_existence_keeps_distinct_sources_limits_and_predicates_separate() {
    let probe = key_fixture(&[Some(1), Some(2), None, Some(1)]);
    let build = key_fixture(&[Some(1), Some(2), None, Some(1)]);
    let other = key_fixture(&[Some(1), Some(2), Some(2), Some(2)]);
    for independent in [true, false] {
        let inner = existence(
            probe.scan(&["n", "other"], None),
            build.scan(&["n", "other"], None),
            JoinKind::LeftSemi,
            ComparisonOp::NotEq,
        );
        let (right, sources) = if independent {
            (
                other.scan(&["n", "other"], None),
                vec![&probe, &build, &other],
            )
        } else {
            (
                VortexRelationalPlan::Limit(Box::new(
                    crate::relational_query::VortexRelationalLimit {
                        input: build.scan(&["n", "other"], None),
                        offset: 1,
                        count: 2,
                    },
                )),
                vec![&probe, &build],
            )
        };
        let outer = existence(inner, right, JoinKind::LeftAnti, ComparisonOp::Lt);
        let prepared = prepare(&sources, &outer);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound relation")
        };
        let NodeKind::Join { left, right, spec } = &root.kind else {
            panic!("ordered anti join")
        };
        assert!(join_witnesses::Pair::admit(&prepared, left, right, spec).is_none());
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let mut expected = vec![json!({"n":1,"other":0})];
        if !independent {
            expected.push(json!({"n":1,"other":3}));
        }
        assert_eq!(json_rows(&result), expected);
    }
}

fn counted_plan(
    fixture: &ParquetFixture,
    ordered: bool,
    other_op: ComparisonOp,
) -> VortexRelationalPlan {
    let include = existence(
        filtered(fixture),
        fixture.scan(&["n", "other"], None),
        JoinKind::LeftSemi,
        ComparisonOp::NotEq,
    );
    let exclude = existence(include, filtered(fixture), JoinKind::LeftAnti, other_op);
    group_witnesses(exclude, ordered)
}

fn group_witnesses(exclude: VortexRelationalPlan, ordered: bool) -> VortexRelationalPlan {
    use crate::relational_query::{
        VortexRelationalNullOrder, VortexRelationalOrderKey, VortexRelationalSort,
    };
    let VortexRelationalPlan::Aggregate(mut agg) = aggregate(exclude, false) else {
        unreachable!()
    };
    agg.group_by = vec![ColumnRef::new("n").unwrap()];
    let input = VortexRelationalPlan::Aggregate(agg);
    if !ordered {
        return input;
    }
    VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input,
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("n").unwrap(),
            descending: false,
            nulls: Some(VortexRelationalNullOrder::Last),
        }],
    }))
}

#[test]
fn counted_witnesses_preserve_split_weights_and_require_all_ordered_keys() {
    use super::super::track_a_tests::with_parallelism;
    // Every pair has two identities. Exactly one is above its own
    // equality key. One late key crosses every physical page.
    const ROWS: usize = 32_768;
    let keys: Vec<_> = (0..ROWS)
        .map(|i| {
            if i == 0 || i == ROWS - 1 {
                Some(0)
            } else if i % 7 == 0 {
                None
            } else {
                Some(i64::try_from(i - ((i - 1) % 2)).unwrap())
            }
        })
        .collect();
    let fixture = grouped_key_fixture(&keys, 2048);
    let expected = std::iter::once(json!({"n":0,"rows":1}))
        .chain(
            (1..ROWS - 2)
                .step_by(2)
                .filter(|i| keys[*i].is_some() && keys[*i + 1].is_some())
                .map(|i| json!({"n":i,"rows":1})),
        )
        .collect::<Vec<_>>();
    for lanes in [1, 4] {
        for (ordered, op, compact) in [
            (true, ComparisonOp::NotEq, true),
            (false, ComparisonOp::NotEq, false),
            (true, ComparisonOp::Lt, false),
        ] {
            let plan = counted_plan(&fixture, ordered, op);
            let prepared = fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            assert!(prepared.collect_jsonl(&cancelled).is_err());
            for repeat in [false, true] {
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let mut rows = json_rows(&result);
                if !ordered {
                    rows.sort_by_key(|row| row["n"].as_i64());
                }
                assert_eq!(rows.len(), expected.len());
                assert_eq!(rows, expected);
                let report = result.execution.input.as_ref().unwrap();
                assert_eq!(report.replay_rows, if compact { 0 } else { ROWS as u64 });
                assert_eq!(report.rows, ROWS as u64);
                assert_eq!(
                    (
                        report.columnar_rows_decoded,
                        report.columnar_native_coverage_field_rows
                    ),
                    if repeat {
                        (0, 2 * ROWS as u64)
                    } else {
                        (ROWS as u64, 0)
                    }
                );
                assert!(result.execution.native_io_certificate.is_certified());
                drop(result);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    baseline
                );
            }
        }
    }
}

#[test]
fn counted_witnesses_keep_replay_for_an_independent_fourth_reader() {
    use crate::relational_query::{VortexRelationalSet, VortexRelationalSetKind};
    let fixture = key_fixture(&[Some(0), Some(0), None, Some(3), Some(3), Some(5)]);
    let left = counted_plan(&fixture, true, ComparisonOp::NotEq);
    let VortexRelationalPlan::Aggregate(mut right) =
        aggregate(fixture.scan(&["n", "other"], None), false)
    else {
        unreachable!()
    };
    right.group_by = vec![ColumnRef::new("n").unwrap()];
    let set = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left,
        right: VortexRelationalPlan::Aggregate(right),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let operation = fixture.prepare(&set);
    let result = operation
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let report = result.execution.input.as_ref().unwrap();
    assert_eq!(
        (report.rows, report.replay_rows, report.replay_passes),
        (6, 12, 2)
    );
    let rows = json_rows(&result);
    assert_eq!(
        rows,
        [
            json!({"n":0,"rows":1}),
            json!({"n":3,"rows":1}),
            json!({"n":0,"rows":2}),
            json!({"n":null,"rows":1}),
            json!({"n":3,"rows":2}),
            json!({"n":5,"rows":1}),
        ]
    );
}

#[test]
fn counted_witnesses_consume_repeated_identity_once_then_release_on_cancel() {
    let source = ordered_file(&[
        (3, 7),
        (2, 9),
        (3, 1),
        (2, 9),
        (2, 0),
        (3, 7),
        (4, 6),
        (4, 7),
        (5, 8),
    ]);
    let selected = || {
        VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: source.scan(),
            predicate: compare("other", ComparisonOp::Gt, "n"),
        }))
    };
    let paired = existence(
        existence(
            selected(),
            source.scan(),
            JoinKind::LeftSemi,
            ComparisonOp::NotEq,
        ),
        selected(),
        JoinKind::LeftAnti,
        ComparisonOp::NotEq,
    );
    let operation = prepare(&[], &group_witnesses(paired, true));
    let baseline = operation.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let error = operation
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("cancelled"), "{error}");
    assert_eq!(operation.snapshot().completed_executions, 0);
    let result = operation
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [json!({"n":2,"rows":2}), json!({"n":3,"rows":2})]
    );
    let scans = &result.execution.native_io_certificate.file_scans.contracts;
    assert_eq!(scans.len(), 1);
    assert_eq!(scans[0].delivered_rows, 9);
    drop(result);
    operation
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(
        operation.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}
