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
