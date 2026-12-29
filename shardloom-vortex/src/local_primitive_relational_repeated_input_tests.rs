//! Reused encoded bytes never stand in for an operator or a validity check.
use super::*;
use crate::relational_query::VortexRelationalLimit;
use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};
use shardloom_plan::ProjectionRequest;

fn union(left: VortexRelationalPlan, right: VortexRelationalPlan) -> VortexRelationalPlan {
    VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left,
        right,
        kind: SetKind::UnionAll,
    }))
}

fn values() -> Fixture {
    Fixture::new(
        single("v", PrimitiveArray::from_iter(0..192_i64).into_array()),
        1,
    )
}

#[test]
fn repeated_input_reuses_more_than_the_session_directory_and_keeps_order() {
    let file = values();
    for workers in [1, 4] {
        let mut settings =
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, workers).unwrap();
        settings.resource_envelope.memory_budget_bytes = 64 << 20;
        let prepared = prepare_relational(&union(file.scan(), file.scan()), settings).unwrap();
        assert_eq!(prepared.sources.len(), 1);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        for call in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let rows = json_rows(&result);
            assert_eq!(rows.len(), 384);
            for (index, row) in rows.iter().enumerate() {
                assert_eq!(row["v"], index % 192);
            }
            let proof = &result.execution.native_io_certificate;
            assert!(proof.is_certified() && !proof.fallback_attempted);
            let scans = &proof.file_scans;
            assert_eq!(scans.sources.len(), 1);
            let contract = &scans.contracts[0];
            assert_eq!(contract.invocations, 2);
            assert_eq!(contract.provider_scan_invocations, Some(2));
            assert_eq!(contract.delivered_rows, 384);
            let source = &scans.sources[0];
            let reuse = &source.segment_reuse;
            assert_eq!(reuse.lookups, reuse.hits + reuse.misses);
            if call == 0 {
                assert_eq!(reuse.cross_call_hits, 0);
                assert_eq!(reuse.hits, 192, "{source:?}");
                assert_eq!(reuse.hits, reuse.misses);
                // A positional read can coalesce adjacent missed segments.
                assert!(source.completed_read_requests > 0);
                assert!(source.completed_read_requests <= reuse.misses);
            } else {
                assert!(reuse.cross_call_hits > 0);
                assert!(reuse.hits > reuse.cross_call_hits);
            }
            assert!(
                prepared
                    .snapshot()
                    .source_segment_cache
                    .unwrap()
                    .retained_entries
                    <= 128
            );
        }
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn repeated_input_executes_each_filter_and_offset_in_its_own_domain() {
    let file = values();
    let scan = |op, value| {
        let VortexRelationalPlan::Scan(mut scan) = file.scan() else {
            unreachable!()
        };
        scan.predicate = Some(PredicateExpr::Compare {
            column: ColumnRef::new("v").unwrap(),
            op,
            value: StatValue::Int64(value),
        });
        VortexRelationalPlan::Scan(scan)
    };
    let a = scan(ComparisonOp::Eq, 131);
    let b = scan(ComparisonOp::Eq, 19);
    let third = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: file.scan(),
        offset: 133,
        count: 2,
    }));
    let prepared = prepare_relational(&union(union(a, b), third), policy()).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        serde_json::json!(json_rows(&result)),
        serde_json::json!([
            {"v":131},{"v":19},{"v":133},{"v":134}
        ])
    );
    assert!(result.execution.native_io_certificate.is_certified());
}

#[test]
fn overlapping_projections_lend_segments_in_each_consumers_order() {
    let data = StructArray::from_fields(&[
        ("first", PrimitiveArray::from_iter(0..16_i64).into_array()),
        ("shared", PrimitiveArray::from_iter(20..36_i64).into_array()),
        ("last", PrimitiveArray::from_iter(40..56_i64).into_array()),
    ])
    .unwrap()
    .into_array();
    let file = Fixture::new(data, 2);
    let select = |a, b| {
        let VortexRelationalPlan::Scan(mut scan) = file.scan() else {
            unreachable!()
        };
        scan.projection = ProjectionRequest::Columns(vec![
            ColumnRef::new(a).unwrap(),
            ColumnRef::new(b).unwrap(),
        ]);
        VortexRelationalPlan::Scan(scan)
    };
    let plan = union(select("first", "shared"), select("shared", "last"));
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert_eq!(prepared.repeated_files, [0]);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = (0..16)
        .chain(20..36)
        .map(|i| serde_json::json!({"first": i, "shared": i+20}))
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&result), expected);
    let cert = &result.execution.native_io_certificate;
    assert!(cert.is_certified() && !cert.fallback_attempted);
    let [source] = cert.file_scans.sources.as_slice() else {
        panic!("one held source")
    };
    assert!(source.segment_reuse.hits > 0, "{source:?}");
    assert_eq!(source.segment_reuse.cross_call_hits, 0);
}

#[test]
fn repeated_input_does_not_combine_unrelated_columns_or_distinct_files() {
    let file = Fixture::new(keyed(&[None, Some(11)], &[81, 82]), 1);
    let select = |name| {
        let VortexRelationalPlan::Scan(mut scan) = file.scan() else {
            unreachable!()
        };
        scan.projection = ProjectionRequest::Columns(vec![ColumnRef::new(name).unwrap()]);
        VortexRelationalPlan::Scan(scan)
    };
    let left = values();
    let right = values();
    for plan in [
        union(select("entity"), select("amount")),
        union(left.scan(), right.scan()),
    ] {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let sources = &result.execution.native_io_certificate.file_scans.sources;
        for source in sources {
            assert_eq!(source.segment_reuse.hits, 0);
        }
        if sources.len() == 1 {
            assert_eq!(
                serde_json::json!(json_rows(&result)),
                serde_json::json!([
                    {"entity":null},{"entity":11},{"entity":81},{"entity":82}
                ])
            );
        } else {
            assert_eq!(json_rows(&result).len(), 384);
        }
    }
}

#[test]
fn repeated_input_cancellation_failure_and_generation_change_discard_private_segments() {
    let file = values();
    let prepared = prepare_relational(&union(file.scan(), file.scan()), policy()).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    for inject in 0..3 {
        let cancellation = CancellationToken::default();
        let mut outputs = 0;
        let result = prepared.for_each_json_batch(&cancellation, 8, 4096, |_| {
            outputs += 1;
            if outputs == 1 {
                match inject {
                    0 => cancellation.cancel(),
                    1 => return Err(failed("repeated source receiver closed")),
                    _ => file.replace(),
                }
            }
            Ok(())
        });
        assert!(outputs > 0);
        let error = result.err().expect("the invalidated request must fail");
        if inject == 1 {
            assert!(error.to_string().contains("receiver closed"));
        }
        let snapshot = prepared.snapshot();
        assert_eq!(snapshot.completed_executions, 0);
        assert_eq!(snapshot.source_segment_cache.unwrap().retained_entries, 0);
        assert_eq!(snapshot.reserved_without_source_segment_cache(), before);
    }
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}
