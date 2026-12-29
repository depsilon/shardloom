//! Bounded ordering must keep every contribution while publishing only winners.

use super::*;
use crate::relational_query::{VortexRelationalLimit, VortexRelationalProject};
use shardloom_core::{ExprId, Expression};

#[path = "local_primitive_relational_group_total_tests.rs"]
mod total_tests;

#[path = "local_primitive_relational_group_bound_tests.rs"]
mod bound_tests;

const GROUPS: usize = 4_099;

fn grouped_source(
    session: &ResidentVortexSession,
    chunk: Option<usize>,
) -> Result<ResidentMemorySource> {
    // Three uneven batches per round, all below the resident batch ceiling.
    let rows = chunk.map_or(0..0, |part| {
        let part = part % 3;
        part * GROUPS / 3..(part + 1) * GROUPS / 3
    });
    let round = chunk.unwrap_or_default() / 3;
    let ids = rows
        .map(|row| i64::try_from((row * 47) % GROUPS).unwrap() - 2_000)
        .collect::<Vec<_>>();
    let values = ids
        .iter()
        .map(|&id| (usize::try_from(id.rem_euclid(11)).unwrap() > round).then_some(id))
        .collect::<Vec<_>>();
    ResidentMemorySource::from_batch_columns(
        session,
        &[
            MemoryColumn {
                name: "g",
                values: MemoryColumnValues::Int64NonNullable(&ids),
            },
            MemoryColumn {
                name: "v",
                values: MemoryColumnValues::Int64(&values),
            },
        ],
    )
}

fn grouped_order(
    aliases: bool,
    count_only: bool,
    offset: usize,
    count: usize,
) -> PreparedVortexRelational {
    let uri = DatasetUri::new("memory://group-order").unwrap();
    let mut input = aggregate(
        VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: uri.clone(),
            projection: shardloom_plan::ProjectionRequest::All,
            predicate: None,
        }),
        &["g"],
        vec![measure("count", Some("v"), "n")],
    );
    let (group_name, count_name) = if aliases {
        let column =
            |name| Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap());
        input = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
            input,
            expressions: vec![("g".into(), column("n")), ("n".into(), column("g"))],
        }));
        ("n", "g")
    } else {
        ("g", "n")
    };
    let key = |name| VortexRelationalOrderKey {
        column: ColumnRef::new(name).unwrap(),
        descending: true,
        nulls: Some(VortexRelationalNullOrder::Last),
    };
    let mut keys = vec![key(count_name)];
    if !count_only {
        keys.push(key(group_name));
    }
    let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort { input, keys })),
        offset,
        count,
    }));
    prepare_relational_with_schema(policy(), |preparation| {
        preparation.register_batch_source(uri, |session| grouped_source(session, None))?;
        Ok(plan)
    })
    .unwrap()
}

#[test]
fn group_order_counts_preserve_nulls_offsets_aliases_and_stable_ties() {
    for (aliases, count_only, offset, count) in [
        (false, false, 0, 31),
        (true, false, 13, 17),
        (true, true, 5, 11),
    ] {
        let prepared = grouped_order(aliases, count_only, offset, count);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let mut next = 0;
        let mut producer = |session: &ResidentVortexSession| {
            let chunk = next;
            next += 1;
            match chunk {
                0..=8 => grouped_source(session, Some(chunk)).map(Some),
                9 => Ok(None),
                _ => panic!("grouped input replayed"),
            }
        };
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .with_batch_input(&mut producer)
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(next, 10);
        let mut groups = (0..GROUPS)
            .map(|row| {
                let id = i64::try_from((row * 47) % GROUPS).unwrap() - 2_000;
                (id, id.rem_euclid(11).min(3))
            })
            .collect::<Vec<_>>();
        groups.sort_by(|a, b| {
            b.1.cmp(&a.1).then_with(|| {
                if count_only {
                    std::cmp::Ordering::Equal
                } else {
                    b.0.cmp(&a.0)
                }
            })
        });
        let expected = groups
            .into_iter()
            .skip(offset)
            .take(count)
            .map(|(g, n)| {
                if aliases {
                    json!({"g":n, "n":g})
                } else {
                    json!({"g":g,"n":n})
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(json_rows(&result), expected);
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.rows, 3 * GROUPS as u64);
        assert!(report.end_of_input_observed);
        assert!(
            !result
                .execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        #[cfg(debug_assertions)]
        {
            let work = observation.finish();
            assert_eq!(work.aggregate_typed_count_outputs, (count + offset) as u64);
            assert_eq!(
                work.sort_streaming_prefix_rows_validated,
                (count + offset) as u64
            );
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

fn ranked(
    input: VortexRelationalPlan,
    keys: Vec<VortexRelationalOrderKey>,
    offset: usize,
    count: usize,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort { input, keys })),
        offset,
        count,
    }))
}

fn compare_range(plan: &VortexRelationalPlan) -> (usize, usize) {
    let VortexRelationalPlan::Limit(range) = plan else {
        unreachable!()
    };
    let collect = |request, force: bool| {
        let mut prepared = prepare_relational(request, policy()).unwrap();
        if force {
            prepared.remove_file_kernels_for_reference().unwrap();
        }
        // This fixture also has a native file kernel. Exercise both owners
        // so the complete order and the bounded ordinary groups must agree.
        assert_eq!(prepared.root_has_file_kernel(), !force);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared.collect_jsonl(&CancellationToken::default());
        let rows = result.as_ref().map(json_rows).map_err(ToString::to_string);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
        rows
    };
    let expected = collect(&range.input, false).unwrap();
    let ordinary = collect(plan, false).unwrap();
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let actual = collect(plan, true).unwrap();
    assert_eq!(ordinary, actual);
    assert_eq!(
        actual,
        expected
            .iter()
            .skip(range.offset)
            .take(range.count)
            .cloned()
            .collect::<Vec<_>>()
    );
    #[cfg(debug_assertions)]
    {
        let work = observation.finish();
        assert_eq!(
            work.sort_streaming_prefix_rows_validated * 3,
            work.aggregate_typed_count_outputs
        );
        assert_eq!(
            work.sort_streaming_prefix_rows_validated,
            (range.offset + range.count) as u64
        );
    }
    (expected.len(), actual.len())
}

fn nullable_fixture() -> Fixture {
    let rows = 0..2_051_i32;
    Fixture::new(
        StructArray::new(
            FieldNames::from(["g", "h", "v"]),
            vec![
                PrimitiveArray::from_option_iter(
                    rows.clone().map(|i| (i % 31 != 0).then_some(i % 97 - 50)),
                )
                .into_array(),
                PrimitiveArray::from_iter(rows.clone().map(|i| i % 7)).into_array(),
                PrimitiveArray::from_option_iter(
                    rows.clone().map(|i| (i % 4 != 0).then_some(i % 5)),
                )
                .into_array(),
            ],
            rows.len(),
            Validity::NonNullable,
        )
        .into_array(),
        131,
    )
}

fn key(
    name: &str,
    descending: bool,
    nulls: Option<VortexRelationalNullOrder>,
) -> VortexRelationalOrderKey {
    VortexRelationalOrderKey {
        column: ColumnRef::new(name).unwrap(),
        descending,
        nulls,
    }
}

#[test]
fn group_order_multiple_counts_and_nullable_keys_match_the_complete_stable_order() {
    let fixture = nullable_fixture();
    let input = aggregate(
        fixture.scan(),
        &["g", "h"],
        vec![
            measure("count", None, "n"),
            measure("count", Some("v"), "present"),
            measure("count_distinct", Some("v"), "unique"),
        ],
    );
    for descending in [false, true] {
        for nulls in [
            VortexRelationalNullOrder::First,
            VortexRelationalNullOrder::Last,
        ] {
            for names in [["g", "unique", "n", "h"], ["present", "g", "h", "n"]] {
                let keys = names
                    .iter()
                    .enumerate()
                    .map(|(i, name)| key(name, descending == i.is_multiple_of(2), Some(nulls)))
                    .collect();
                let (population, visible) = compare_range(&ranked(input.clone(), keys, 2, 11));
                assert!(population > 500);
                assert_eq!(visible, 11);
            }
        }
    }
}

#[test]
fn group_order_rejects_missing_null_order_before_dropping_a_losing_group() {
    let fixture = nullable_fixture();
    let input = aggregate(fixture.scan(), &["g"], vec![measure("count", None, "n")]);
    let plan = ranked(
        input,
        vec![key("n", false, None), key("g", false, None)],
        0,
        3,
    );
    let VortexRelationalPlan::Limit(range) = &plan else {
        unreachable!()
    };
    let error = |request| {
        prepare_relational(request, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap()
            .to_string()
    };
    let reference = error(&range.input);
    assert!(reference.to_lowercase().contains("null"), "{reference}");
    assert_eq!(error(&plan), reference);
}

#[test]
fn group_order_keeps_unbounded_and_other_finalizers_on_the_original_output() {
    let fixture = repeated_groups(127);
    for (mixed, offset, count) in [(false, 0, 0), (false, 3, 29), (false, 130, 1), (true, 1, 5)] {
        let mut measures = vec![measure("count", Some("value"), "n")];
        if mixed {
            measures.push(measure("sum", Some("value"), "total"));
        }
        let query = aggregate(fixture.scan(), &["group"], measures);
        let plan = ranked(
            query,
            vec![key("n", false, None), key("group", true, None)],
            offset,
            count,
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result).len(),
            count.min(127_usize.saturating_sub(offset))
        );
        #[cfg(debug_assertions)]
        assert_eq!(
            observation.finish().aggregate_typed_count_outputs,
            if count == 0 { 0 } else { 127 }
        );
    }
}

#[cfg(debug_assertions)]
#[test]
fn count_owners_rank_only_after_every_scan_range_contributes() {
    let rows = 0..65_536_i64;
    let fixture = Fixture::new(
        StructArray::from_fields(&[
            (
                "g",
                PrimitiveArray::from_iter(rows.clone().map(|r| (r * 47) % 4096)).into_array(),
            ),
            (
                "v",
                PrimitiveArray::from_option_iter(rows.map(|r| {
                    let key = (r * 47) % 4096;
                    ((key % 9) > r / 8192).then_some(r)
                }))
                .into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        8192,
    );
    let plan = ranked(
        aggregate(
            fixture.scan(),
            &["g"],
            vec![measure("count", Some("v"), "n")],
        ),
        vec![key("n", true, None), key("g", false, None)],
        6,
        31,
    );
    let expected = (0..4096)
        .filter(|g| g % 9 == 8)
        .skip(6)
        .take(31)
        .map(|g| serde_json::json!({"g":g,"n":16}))
        .collect::<Vec<_>>();
    for (form, lanes) in [
        (plan.clone(), 1),
        (plan.clone(), 4),
        (plan.compact_streaming(), 4),
    ] {
        let grant = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
        let mut prepared = prepare_relational(&form, grant).unwrap();
        if prepared.root_has_file_kernel() {
            prepared.remove_file_kernels_for_reference().unwrap();
        }
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let observe = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let work = observe.finish();
        assert_eq!(json_rows(&result), expected);
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        let active = u64::from(lanes > 1);
        assert_eq!(
            work.aggregate_completed_count_keys,
            active * 4096,
            "lanes={lanes}"
        );
        assert_eq!(work.aggregate_completed_count_overlaps, active * 4096);
        assert_eq!(work.aggregate_completed_count_winners, active * 37);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}
