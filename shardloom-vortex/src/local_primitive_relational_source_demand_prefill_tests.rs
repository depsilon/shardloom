// SPDX-License-Identifier: Apache-2.0
//! A nested read must see one complete, immutable input before either consumer.

use super::*;
use crate::relational_query::{VortexRelationalSubquery, VortexRelationalSubqueryKind};

const ROWS: usize = 32_768;

fn totals(fixture: &ParquetFixture) -> VortexRelationalPlan {
    let count = |flag, name| {
        aggregate(
            fixture.scan(&["n", "flag"], Some(equal("flag", flag))),
            &[],
            vec![measure("count", Some("n"), name)],
        )
    };
    VortexRelationalPlan::Subquery(Box::new(VortexRelationalSubquery {
        input: count(0, "odd"),
        relation: count(1, "inner_count"),
        kind: VortexRelationalSubqueryKind::Scalar,
        evaluation_guard: None,
        correlation: vec![],
        output_column: "even".into(),
        negated: false,
    }))
}

#[test]
fn both_consumers_share_the_completed_source_and_apply_their_own_masks() {
    let fixture = ParquetFixture::with_batch_rows(rich_batch(ROWS), EnabledStatistics::Chunk, 8192);
    let plan = totals(&fixture);
    let count = |flag| (0..ROWS).filter(|i| i % 11 != 0 && i % 2 == flag).count();
    let expected = vec![serde_json::json!({"odd": count(1), "even": count(0)})];
    assert_ne!(count(0), count(1));
    for requested in [1, 4] {
        let prepared = prepare_with_policy(&fixture, with_parallelism(requested, 128 << 20), &plan);
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        let lanes = prepared.snapshot().admitted_max_parallelism;
        let pool = prepared.session.shared_compute_pool(lanes).unwrap();
        for limited in [false, true] {
            let _limit = pool
                .as_ref()
                .filter(|_| limited)
                .map(|p| p.scope_active_worker_limit(1));
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            assert!(result.execution.native_io_certificate.is_certified());
            let r = result.execution.input.as_ref().unwrap();
            let workers = u64::try_from(if limited { lanes.min(2) } else { lanes }).unwrap();
            assert_eq!(
                (r.rows, r.replay_prefilled_sources, r.replay_sources),
                (ROWS as u64, 1, 1)
            );
            assert_eq!((r.replay_passes, r.replay_rows), (2, 2 * ROWS as u64));
            assert_eq!(r.subquery_outer_rows_detached, 0);
            assert_eq!((r.source_workers, r.operator_workers), (workers, workers));
            assert_eq!(
                r.persistent_aggregate_states,
                if lanes > 1 { 2 * workers } else { 0 }
            );
            // Both consumers see precisely the same two complete columns.
            // Cold and retained batches lend their full allocation receipts.
            let covered = if limited { ROWS as u64 } else { 0 };
            assert_eq!(r.columnar_rows_decoded, ROWS as u64 - covered);
            assert_eq!(r.columnar_native_coverage_field_rows, 2 * covered);
            assert_eq!(r.columnar_data_read_bytes == 0, limited);
            assert_eq!(
                (r.replay_rows_detached, r.replay_buffer_bytes_copied),
                (0, 0)
            );

            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[test]
fn incomplete_nested_source_never_delivers_a_partial_aggregate() {
    let fixture = ParquetFixture::with_batch_rows(rich_batch(ROWS), EnabledStatistics::Chunk, 4096);
    fixture.corrupt_chunk(7, 2);
    let plan = totals(&fixture);
    for workers in [1, 4] {
        let prepared = prepare_with_policy(&fixture, with_parallelism(workers, 128 << 20), &plan);
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let pool = prepared.session.shared_compute_pool(workers).unwrap();
        for _ in 0..2 {
            let mut calls = 0;
            let result = prepared.for_each_batch(&CancellationToken::default(), |_, _| {
                calls += 1;
                Ok(())
            });
            assert!(result.is_err());
            assert_eq!(calls, 0);
            assert_eq!(prepared.snapshot().completed_executions, 0);
            if let Some(pool) = &pool {
                assert_eq!(pool.snapshot().queued_jobs, 0);
                assert_eq!(pool.snapshot().queued_bytes, 0);
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

#[test]
fn cancelled_nested_delivery_releases_the_directory_before_a_fresh_read() {
    let fixture = ParquetFixture::with_batch_rows(rich_batch(ROWS), EnabledStatistics::Chunk, 4096);
    let plan = totals(&fixture);
    let prepared = prepare_with_policy(&fixture, with_parallelism(4, 128 << 20), &plan);
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let cancel = CancellationToken::default();
    let mut calls = 0;
    let stopped = prepared.for_each_batch(&cancel, |_, _| {
        calls += 1;
        cancel.cancel();
        Ok(())
    });
    assert!(
        stopped
            .err()
            .is_some_and(|error| error.to_string().contains("cancel"))
    );
    assert_eq!(calls, 1);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    let fresh = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&fresh).len(), 1);
    let r = fresh.execution.input.as_ref().unwrap();
    assert_eq!((r.replay_passes, r.replay_rows), (2, 2 * ROWS as u64));
    assert!(fresh.execution.native_io_certificate.is_certified());
    drop(fresh);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}
