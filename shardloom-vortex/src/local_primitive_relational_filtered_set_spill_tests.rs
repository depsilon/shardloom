// SPDX-License-Identifier: Apache-2.0
//! Spill permission can arrive after the two source branches were bound.
use super::*;
use crate::relational_query::VortexRelationalSpillPolicy;

#[test]
fn late_spill_preserves_both_set_filters_and_replay() {
    let directory = std::env::temp_dir().join(format!(
        "shardloom-filtered-set-spill-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
    ));
    fs::create_dir(&directory).unwrap();
    let file = stored();
    let batches = parquet();
    for (kind, argument, expected) in [
        (SetKind::Intersect, None, 2),
        (SetKind::Except, Some("k"), 1),
        (SetKind::UnionDistinct, None, 5),
        (SetKind::UnionAll, Some("k"), 5),
    ] {
        let query = |scan: Plan| {
            count_branches(filtered(scan.clone(), 3), at_least(scan, 4), kind, argument)
                .compact_streaming()
        };
        let stored = prepare_relational(&query(file.scan()), policy()).unwrap();
        let local = batches.prepare(&query(batches.scan(&[], None)));
        for prepared in [stored, local] {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let expected = [json!({"n":expected})];
            assert_eq!(json_rows(&result), expected);
            assert_eq!(result.execution.ordered_aggregate_stages, 0);
            drop(result);
            let grant = || VortexRelationalSpillPolicy::new(&directory, 64 << 20, 1 << 20).unwrap();
            let mut prepared = prepared.with_spill(grant()).unwrap();
            for _ in 0..2 {
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(json_rows(&result), expected, "{kind:?}");
                assert_eq!(result.execution.ordered_aggregate_stages, 1);
                assert_eq!(
                    result.execution.ordered_set_stages,
                    u64::from(kind != SetKind::UnionAll)
                );
                assert!(
                    result
                        .execution
                        .spill
                        .as_ref()
                        .unwrap()
                        .owned_cleanup_completed
                );
                if let Some(report) = &result.execution.input {
                    assert_eq!(report.replay_passes, 1);
                    assert_eq!(report.replay_rows, K.len() as u64);
                }
                drop(result);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
                prepared = prepared.with_spill(grant()).unwrap();
            }
        }
    }
    fs::remove_dir(&directory).unwrap();
}
