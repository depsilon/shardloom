//! A partition and its ties can span every worker. Compare all published
//! source positions against the existing single-worker execution.
use super::*;

const ROWS: i64 = 19_807;

fn ranked(fixture: &Fixture, descending: bool, nulls: Option<NullOrder>) -> VortexRelationalPlan {
    use VortexRelationalWindowFunction as Rank;
    let expressions = [
        ("rn", Rank::RowNumber),
        ("rank", Rank::Rank),
        ("dense", Rank::DenseRank),
        ("tile", Rank::Ntile { buckets: 7 }),
        ("pct", Rank::PercentRank),
        ("cume", Rank::CumeDist),
        (
            "prev",
            Rank::Lag {
                column: column("id"),
                offset: 2,
            },
        ),
        (
            "next",
            Rank::Lead {
                column: column("id"),
                offset: 1,
            },
        ),
    ]
    .into_iter()
    .map(|(name, function)| WindowExpression {
        output_column: name.into(),
        function,
        partition_by: vec![column("part")],
        order_by: vec![OrderKey {
            column: column("ord"),
            descending,
            nulls,
        }],
        frame: None,
    })
    .collect();
    VortexRelationalPlan::Window(Box::new(Window {
        input: fixture.scan(),
        columns: vec![column("id")],
        expressions,
    }))
}

fn uneven(rows: i64) -> Fixture {
    let part = (0..rows).map(|r| match r % 19 {
        0 => None,
        1 => Some(i64::MIN),
        2 => Some(i64::MAX),
        3..=9 => Some(-1),
        _ => Some(r % 3359),
    });
    let order = (0..rows).map(|r| match r % 11 {
        0 => None,
        1 => Some(u64::MAX),
        2 => Some(1_u64 << 63),
        _ => Some(u64::try_from(r % 5).unwrap()),
    });
    let data = StructArray::from_fields(&[
        ("id", PrimitiveArray::from_iter(0..rows).into_array()),
        ("part", PrimitiveArray::from_option_iter(part).into_array()),
        ("ord", PrimitiveArray::from_option_iter(order).into_array()),
    ])
    .unwrap();
    Fixture::new(data.into_array(), 733)
}

#[test]
fn integer_order_joins_exact_extremes_ties_neighbors_and_nulls_across_lanes() {
    let fixture = uneven(ROWS);
    for (descending, nulls) in [(true, NullOrder::Last), (false, NullOrder::First)] {
        let plan = ranked(&fixture, descending, Some(nulls));
        let reference = prepare_relational(
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap(),
        )
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
        let prepared = prepare_relational(&plan.compact_streaming(), policy).unwrap();
        let Some(pool) = prepared.session.shared_compute_pool(4).unwrap() else {
            return;
        };
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let _scope = pool.scope_active_worker_limit(2);
        let cancel = CancellationToken::default();
        cancel.cancel();
        assert!(prepared.collect_jsonl(&cancel).is_err());
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let actual = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(observation.finish().window_integer_order_rows, ROWS as u64);
        assert_eq!(
            actual.execution.operator_workers,
            3.min((pool.active_worker_limit() + 1) as u64)
        );
        assert!(actual.execution.native_io_certificate.is_certified());
        assert!(!actual.execution.native_io_certificate.fallback_attempted);
        assert_eq!(
            actual.result_schema_json.value(),
            reference.result_schema_json.value()
        );
        let mut expected = reference.result_jsonl.value().lines();
        for row in actual.result_jsonl.value().lines() {
            assert_eq!(Some(row), expected.next());
        }
        assert_eq!(expected.next(), None);
        drop(actual);
        let after = pool.snapshot();
        assert_eq!(
            (after.active_workers, after.queued_jobs, after.queued_bytes),
            (0, 0, 0)
        );
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn window_order_grant_declines_before_replacing_the_permutation() {
    for (n, budget) in [(ROWS, 12 << 20), (16_383, 1 << 30)] {
        let source = uneven(n);
        let plan = ranked(&source, true, Some(NullOrder::First));
        let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
        policy.resource_envelope.memory_budget_bytes = budget;
        let prepared = prepare_relational(&plan, policy).unwrap();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let actual = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(observation.finish().window_integer_order_rows, 0);
        assert_eq!(actual.execution.operator_workers, 1);
        assert_eq!(json_rows(&actual).len(), usize::try_from(n).unwrap());
    }
}

#[test]
fn missing_null_placement_fails_before_parallel_order() {
    let source = uneven(ROWS);
    let plan = ranked(&source, true, None);
    for workers in [1, 4] {
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(workers, 1).unwrap();
        let prepared = prepare_relational(&plan, policy).unwrap();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("NULLS FIRST or NULLS LAST"), "{error}");
        #[cfg(debug_assertions)]
        assert_eq!(observation.finish().window_integer_order_rows, 0);
    }
}
