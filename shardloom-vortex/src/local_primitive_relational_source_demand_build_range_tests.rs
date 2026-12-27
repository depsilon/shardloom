//! The streamed build owns exactly one detached copy. No borrowed reader
//! batch may escape its worker, including failed or cancelled consumers.

use super::*;

#[test]
fn a_terminal_aggregate_uses_the_same_parallel_build_as_a_streamed_join() {
    let probe = [Some(-1), None, Some(3), Some(3), Some(1024)];
    let keys = (0..32768_i64).map(|i| Some(i / 4)).collect::<Vec<_>>();
    let left = key_fixture(&probe);
    let right = grouped_key_fixture(&keys, 4096);
    let plan = aggregate(joined(&left, &right, JoinKind::Inner), true);
    for lanes in [1, 4] {
        let prepared = prepare_with_resources(
            &[&left, &right],
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        );
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [json!({"rows":12, "sum":36.0, "min":2, "max":4})]
        );
        assert_eq!(result.execution.operator_workers, lanes as u64);
        let work = result.execution.native_io_certificate.join_work;
        assert_eq!(work.direct_aggregate.chains_considered, 1);
        assert_eq!(work.runtime_filter.ordered_range_rows, keys.len() as u64);
    }
}

#[test]
fn columnar_build_ranges_transfer_owned_records_in_order_and_refund_credits() {
    let probe = [Some(0), Some(4096), Some(4096), None, Some(6), Some(-1)];
    let keys: Vec<_> = (0..32768_i64).map(|i| Some((i + 1) / 2)).collect();
    let left = key_fixture(&probe);
    let right = grouped_key_fixture(&keys, 4096);
    let plan = project(
        joined(&left, &right, JoinKind::Left),
        &[("left_other", "l"), ("right_other", "r")],
    );
    let expected = expected_pairs(&probe, &keys, JoinKind::Left);
    for lanes in [1, 4] {
        let prepared = prepare_with_resources(
            &[&left, &right],
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        );
        let initial = prepared.snapshot().memory.reserved_bytes;
        let cancel = CancellationToken::default();
        let failure = prepared.for_each_batch(&cancel, |_, ctx| {
            cancel.cancel();
            ctx.check_cancelled()
        });
        assert!(failure.is_err());
        assert!(cancel.is_cancelled());
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert_eq!(result.execution.operator_workers, lanes as u64);
        let input = result.execution.input.as_ref().unwrap();
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        assert_eq!(input.join_build_rows_detached, keys.len() as u64);
        assert!(input.join_build_batches_detached > 1);
        assert_eq!(
            result
                .execution
                .native_io_certificate
                .join_work
                .runtime_filter
                .ordered_range_rows,
            keys.len() as u64
        );
        drop(result);
        // A completed read can publish a session cache entry. Join records
        // must be gone even if a caller had requested a large result.
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}
