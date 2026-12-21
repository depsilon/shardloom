//! The order of the complete group key fixes eligibility before SUM is known.

use super::*;

const BATCH: usize = 1_024;
const CHUNKS: usize = 12;

fn groups(
    session: &ResidentVortexSession,
    chunk: Option<usize>,
    late_null: bool,
) -> Result<ResidentMemorySource> {
    let start = chunk.unwrap_or_default() * BATCH;
    let indices = start..start + chunk.map_or(0, |_| BATCH);
    let identity = |row: usize| i64::try_from((row * 83) % 3_001).unwrap();
    let primary = indices
        .clone()
        .map(|i| Some(identity(i) / 13 - 110))
        .collect::<Vec<_>>();
    let secondary = indices
        .clone()
        .map(|i| (!(late_null && i == CHUNKS * BATCH - 1)).then_some(identity(i) % 13))
        .collect::<Vec<_>>();
    let values = indices
        .map(|i| {
            let id = identity(i);
            if id % 11 == 0 {
                None
            } else {
                Some(match i / 3_001 {
                    0 => i64::MAX,
                    1 => -i64::MAX,
                    2 => id,
                    _ => -4,
                })
            }
        })
        .collect::<Vec<_>>();
    ResidentMemorySource::from_batch_columns(
        session,
        &[
            MemoryColumn {
                name: "g",
                values: MemoryColumnValues::Int64(&primary),
            },
            MemoryColumn {
                name: "h",
                values: MemoryColumnValues::Int64(&secondary),
            },
            MemoryColumn {
                name: "v",
                values: MemoryColumnValues::Int64(&values),
            },
        ],
    )
}

fn limited(keys: Vec<VortexRelationalOrderKey>) -> VortexRelationalPlan {
    let input = aggregate(
        VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: DatasetUri::new("memory://ordered-sums").unwrap(),
            projection: shardloom_plan::ProjectionRequest::All,
            predicate: None,
        }),
        &["g", "h"],
        vec![
            measure("sum", Some("v"), "s"),
            measure("count", Some("v"), "n"),
            measure("avg", Some("v"), "a"),
        ],
    );
    ranked(input, keys, 7, 24)
}

fn execute(
    request: &VortexRelationalPlan,
    late_null: bool,
) -> (std::result::Result<Vec<serde_json::Value>, String>, u64) {
    let prepared = prepare_relational_with_schema(policy(), |preparation| {
        preparation
            .register_batch_source(DatasetUri::new("memory://ordered-sums")?, |session| {
                groups(session, None, false)
            })?;
        Ok(request.clone())
    })
    .unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let mut next = 0;
    let mut producer = |session: &ResidentVortexSession| {
        let chunk = next;
        next += 1;
        if chunk < CHUNKS {
            groups(session, Some(chunk), late_null).map(Some)
        } else {
            assert_eq!(chunk, CHUNKS, "producer was replayed");
            Ok(None)
        }
    };
    #[cfg(debug_assertions)]
    let observer = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .with_batch_input(&mut producer)
        .unwrap()
        .collect_jsonl(&CancellationToken::default());
    assert_eq!(next, CHUNKS + 1);
    if let Ok(value) = &result {
        assert!(value.execution.native_io_certificate.is_certified());
        assert!(
            !value
                .execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        let input = value.execution.input.as_ref().unwrap();
        assert_eq!(input.rows, (CHUNKS * BATCH) as u64);
        assert!(input.end_of_input_observed);
    }
    let rows = result.as_ref().map(json_rows).map_err(ToString::to_string);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    #[cfg(debug_assertions)]
    let submitted = observer.finish().group_ordinal_rows;
    #[cfg(not(debug_assertions))]
    let submitted = 0;
    (rows, submitted)
}

#[test]
fn ordered_group_bounds_preserve_nullable_keys_full_sums_offsets_and_late_winners() {
    for (keys, late_null) in [
        (vec![key("g", false, None), key("h", false, None)], false),
        (vec![key("h", true, None), key("g", false, None)], false),
        (
            vec![
                key("h", true, Some(VortexRelationalNullOrder::First)),
                key("g", true, None),
            ],
            true,
        ),
        (
            vec![
                key("g", true, None),
                key("h", false, Some(VortexRelationalNullOrder::Last)),
            ],
            true,
        ),
    ] {
        let plan = limited(keys);
        let VortexRelationalPlan::Limit(range) = &plan else {
            unreachable!()
        };
        let (all, rows) = execute(&range.input, late_null);
        let (bounded, submitted) = execute(&plan, late_null);
        let all = all.unwrap();
        assert_eq!(all.len(), 3_001 + usize::from(late_null));
        assert_eq!(bounded.unwrap(), all[7..31]);
        if cfg!(debug_assertions) {
            assert_eq!(rows, (CHUNKS * BATCH) as u64);
            assert!(
                submitted > 0 && submitted < rows / 3,
                "submitted {submitted} of {rows}"
            );
        }
    }
}

#[test]
fn ordered_group_bounds_preserve_unplaced_late_null_and_refuse_unproven_order() {
    let plan = limited(vec![key("g", false, None), key("h", false, None)]);
    let VortexRelationalPlan::Limit(range) = &plan else {
        unreachable!()
    };
    let reference = execute(&range.input, true).0.unwrap_err();
    assert!(
        reference.contains("NULLS FIRST or NULLS LAST"),
        "{reference}"
    );
    assert_eq!(execute(&plan, true).0.unwrap_err(), reference);
    for order in [
        vec![key("g", true, None)],
        vec![key("g", false, None), key("g", true, None)],
        vec![
            key("s", false, Some(VortexRelationalNullOrder::Last)),
            key("g", false, None),
        ],
    ] {
        let plan = limited(order);
        let VortexRelationalPlan::Limit(range) = &plan else {
            unreachable!()
        };
        let (all, rows) = execute(&range.input, false);
        let (limited, submitted) = execute(&plan, false);
        assert_eq!(limited.unwrap(), all.unwrap()[7..31]);
        assert_eq!(rows, submitted);
    }
}
