//! A grouped build keeps its full computation. A projection and a hidden
//! filter above the join can still discard an unused probe payload.
use super::*;

fn filtered_group(probe: &ParquetFixture, build: VortexRelationalPlan) -> VortexRelationalPlan {
    let grouped = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: build,
        group_by: vec![ColumnRef::new("n").unwrap()],
        grouping_sets: None,
        measures: vec![VortexSimpleAggregateMeasure::new(
            "sum",
            Some(ColumnRef::new("other").unwrap()),
            "other".into(),
        )],
    }));
    let VortexRelationalPlan::Join(mut join) =
        join_scans(probe.scan(&[], None), grouped, JoinKind::Left)
    else {
        unreachable!()
    };
    join.columns
        .retain(|field| field.side == Side::Left || field.column.as_str() != "text");
    project(
        VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: VortexRelationalPlan::Join(join),
            predicate: cmp_i64("right_other", ComparisonOp::Gt, 5),
        })),
        &[("left_other", "position")],
    )
}

#[test]
fn grouped_join_demand_prunes_probe_but_retains_filter_keys_measures_and_replay() {
    let keys = [Some(5), Some(5), None, Some(8), Some(8), Some(4)];
    let probe = key_fixture(&keys);
    let build = key_fixture(&keys);
    for repeated in [true, false] {
        let (source, fixtures) = if repeated {
            (&probe, vec![&probe])
        } else {
            (&build, vec![&probe, &build])
        };
        let prepared = prepare(&fixtures, &filtered_group(&probe, source.scan(&[], None)));
        let initial = prepared.snapshot().memory.reserved_bytes;
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                vec![json!({"position":3}), json!({"position":4})]
            );
            let input = result.execution.input.as_ref().unwrap();
            assert_eq!(
                input.columnar_projected_columns,
                if repeated { 2 } else { 4 }
            );
            assert_eq!(input.replay_rows_detached, if repeated { 6 } else { 0 });
            assert!(input.end_of_input_observed && input.output_ownership_detached);
            assert!(result.execution.native_io_certificate.is_certified());
        }
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

fn grouped_product(probe: &ParquetFixture, dimension: &ParquetFixture) -> VortexRelationalPlan {
    let pairs = project(
        joined(probe, dimension, JoinKind::Inner),
        &[("left_n", "n"), ("right_other", "other")],
    );
    filtered_group(probe, pairs)
}

#[test]
fn grouped_join_demand_follows_a_repeated_key_through_a_grouped_product() {
    let probe = key_fixture(&[Some(1), Some(1), Some(3), None, Some(4), Some(6)]);
    let dimension = key_fixture(&[Some(1), Some(3), None, Some(1), Some(4), Some(3)]);
    // Two copies of 1 multiply the measure (0 + 3) to six. The single 3
    // also sums to six. The unmatched key and NULL never pass the filter.
    let plan = grouped_product(&probe, &dimension);
    let prepared = prepare(&[&probe, &dimension], &plan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![
                json!({"position":0}),
                json!({"position":1}),
                json!({"position":2})
            ]
        );
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_available_columns, 6);
        assert_eq!(input.columnar_projected_columns, 4);
        assert_eq!(input.replay_rows_detached, 6);
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        assert!(result.execution.native_io_certificate.is_certified());
    }
    prepared
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn grouped_join_demand_never_drops_a_measure_from_a_joined_build() {
    let probe = ParquetFixture::new();
    let dimension = ParquetFixture::new();
    let plan = grouped_product(&probe, &dimension);
    probe.corrupt_chunk(3, 2);
    dimension.corrupt_chunk(3, 2);
    let result = prepare(&[&probe, &dimension], &plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result).len(), 16);
    drop(result);
    dimension.corrupt_chunk(3, 1);
    assert!(
        prepare(&[&probe, &dimension], &plan)
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}

#[test]
fn grouped_join_demand_keeps_required_build_validation() {
    let probe = ParquetFixture::new();
    let build = ParquetFixture::new();
    probe.corrupt_chunk(3, 2);
    let plan = filtered_group(&probe, build.scan(&[], None));
    let result = prepare(&[&probe, &build], &plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result).len(), 16);
    drop(result);
    build.corrupt_chunk(3, 1);
    assert!(
        prepare(&[&probe, &build], &plan)
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}
