//! Delivery-boundary invariance for a small ordered day aggregate.

use super::*;
use crate::relational_query::{
    VortexRelationalNullOrder, VortexRelationalOrderKey, VortexRelationalSort,
};
use crate::resident_memory_source::{MemoryColumn, MemoryColumnValues};
use serde_json::json;

// The external transport admits at most one 2,048-row batch per call.
// The native dictionary test separately exercises oversized deliveries.
const DAY_ROWS: usize = crate::resident_memory_source::MAX_BATCH_ROWS;
const DAY_COUNT: usize = 365;

fn day_source(
    session: &ResidentVortexSession,
    start: usize,
    rows: usize,
) -> Result<ResidentMemorySource> {
    let days: Vec<i64> = (start..start + rows)
        .map(|row| i64::try_from(row % DAY_COUNT).unwrap())
        .collect();
    ResidentMemorySource::from_batch_columns(
        session,
        &[MemoryColumn {
            name: "day",
            values: MemoryColumnValues::Int64NonNullable(&days),
        }],
    )
}

fn prepared_day_aggregate() -> PreparedVortexRelational {
    let uri = DatasetUri::new("memory://computation-day-tiling").unwrap();
    let plan = day_plan(VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: uri.clone(),
        projection: shardloom_plan::ProjectionRequest::All,
        predicate: None,
    }));
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
    policy.resource_envelope.memory_budget_bytes = 64 << 20;
    prepare_relational_with_schema(policy, |preparation| {
        preparation.register_batch_source(uri, |session| day_source(session, 0, 0))?;
        Ok(plan)
    })
    .unwrap()
}

fn day_plan(scan: VortexRelationalPlan) -> VortexRelationalPlan {
    let grouped = aggregate(scan, &["day"], vec![measure("count", None, "n")]);
    VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input: grouped,
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("day").unwrap(),
            descending: false,
            nulls: Some(VortexRelationalNullOrder::Last),
        }],
    }))
}

fn expected_day_counts(rows: usize) -> Vec<serde_json::Value> {
    (0..DAY_COUNT)
        .map(|day| {
            json!({
                "day": i64::try_from(day).unwrap(),
                "n": rows / DAY_COUNT + usize::from(day < rows % DAY_COUNT),
            })
        })
        .collect()
}

#[test]
fn computation_day_grouping_is_invariant_to_one_shot_delivery_tiling() {
    let prepared = prepared_day_aggregate();
    let initial = prepared.snapshot().memory.reserved_bytes;
    let memory = prepared.session.memory().clone();
    let explicit = [0, 1, 2, 365, 366, 1025, 13, 276];
    assert_eq!(explicit.iter().sum::<usize>(), DAY_ROWS);
    let mut many_small = vec![13; 64];
    many_small.push(DAY_ROWS - many_small.iter().sum::<usize>());

    for sizes in [vec![DAY_ROWS], explicit.to_vec(), many_small] {
        let expected_calls = sizes.len() + 1;
        let mut calls = 0;
        let mut start = 0;
        let mut sizes = sizes.into_iter();
        let mut producer = |session: &ResidentVortexSession| {
            calls += 1;
            match sizes.next() {
                Some(rows) => {
                    let batch = day_source(session, start, rows)?;
                    start += rows;
                    Ok(Some(batch))
                }
                None => Ok(None),
            }
        };
        let result = prepared
            .with_batch_input(&mut producer)
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(calls, expected_calls);
        assert_eq!(start, DAY_ROWS);
        assert_eq!(json_rows(&result), expected_day_counts(DAY_ROWS));
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(
            !result
                .execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        assert!(
            !result
                .execution
                .native_io_certificate
                .side_effects
                .fallback_execution_allowed
        );
        let work = result.execution.native_io_certificate.count_partial_work;
        let cert = &result.execution.native_io_certificate;
        let complete: serde_json::Value = serde_json::from_str(
            cert.source_pushdown_report
                .proof_basis
                .split_ascii_whitespace()
                .find_map(|t| t.strip_prefix("native_completed_v1="))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(complete["computation"]["aggregate_states_created"], 1);
        assert_eq!(complete["counts"]["finalized_groups"], DAY_COUNT);
        // Admitted partials add their weights directly. A tile with all
        // unique keys contributes through ordinary grouped updates instead.
        let ordinary = complete["counts"]["aggregate_value_rows"].as_u64().unwrap();
        assert_eq!(work.input_rows + ordinary, DAY_ROWS as u64);
        assert_eq!(work.declined_capacity_batches, 0);
        assert_eq!(
            work.considered_batches,
            work.admitted_batches + work.declined_unique_batches
        );
        if expected_calls == 2 {
            assert_eq!(work.input_rows, DAY_ROWS as u64);
            assert_eq!(work.reduced_groups, DAY_COUNT as u64);
        } else {
            assert!(work.declined_unique_batches > 0);
            assert!(ordinary > 0);
        }
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.rows, DAY_ROWS as u64);
        assert_eq!(input.payload_batches, (calls - 1) as u64);
        assert_eq!(input.max_retained_input_batches, 1);
        assert!(input.end_of_input_observed);
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }

    failed_then_recovered(&prepared, initial);
    drop(prepared);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn failed_then_recovered(prepared: &PreparedVortexRelational, initial: u64) {
    let mut calls = 0;
    let mut producer = |session: &ResidentVortexSession| {
        calls += 1;
        match calls {
            1 | 2 => day_source(session, calls - 1, 1).map(Some),
            3 => Err(shardloom_core::ShardLoomError::InvalidOperation(
                "late day producer failure".into(),
            )),
            _ => panic!("day producer replay after failure"),
        }
    };
    let error = prepared
        .with_batch_input(&mut producer)
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("late day producer failure"), "{error}");
    assert_eq!(calls, 3);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);

    let mut recovery_calls = 0;
    let mut recovery_producer = |session: &ResidentVortexSession| {
        recovery_calls += 1;
        match recovery_calls {
            1 => day_source(session, 0, DAY_ROWS).map(Some),
            2 => Ok(None),
            _ => panic!("recovery producer replay"),
        }
    };
    let recovered = prepared
        .with_batch_input(&mut recovery_producer)
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(recovery_calls, 2);
    assert_eq!(json_rows(&recovered), expected_day_counts(DAY_ROWS));
    assert!(recovered.execution.native_io_certificate.is_certified());
    drop(recovered);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn computation_file_count_keeps_the_bound_group_owner_above_its_native_scan() {
    let n = 32_769;
    let days = PrimitiveArray::from_iter((0..n).map(|row| i64::try_from(row % DAY_COUNT).unwrap()));
    let array = StructArray::from_fields(&[("day", days.into_array())])
        .unwrap()
        .into_array();
    let fixture = Fixture::new(array, 8192);
    for lanes in [1, 4] {
        let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
        policy.resource_envelope.memory_budget_bytes = 64 << 20;
        let prepared = prepare_relational(&day_plan(fixture.scan()), policy).unwrap();
        let memory = prepared.session.shared_memory_pool();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected_day_counts(n));
        let cert = &result.execution.native_io_certificate;
        assert!(cert.is_certified() && !cert.fallback_attempted);
        let work = cert.count_partial_work;
        assert!(work.input_rows > 0, "lanes={lanes} partial={work:?}");
        assert!(!prepared.root_has_file_kernel());
        assert_eq!(result.execution.scan_rows_delivered, n as u64);
        drop((result, prepared));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
