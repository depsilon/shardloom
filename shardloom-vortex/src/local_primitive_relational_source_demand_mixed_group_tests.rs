//! Group mixed integer and text keys identically across physical encodings.

use super::*;
use serde_json::json;

const ROWS: usize = 65_539;
const GROUP: usize = 16_384;
type Pair = (Option<i64>, Option<&'static str>);

fn fixture(dictionary: bool) -> (ParquetFixture, Vec<Value>) {
    let mut totals = std::collections::BTreeMap::<Pair, Option<i32>>::new();
    let mut first = Vec::new();
    let mut numbers = Vec::new();
    let mut text = Vec::new();
    let mut values = Vec::new();
    for row in 0..ROWS {
        let number = [Some(-2), Some(1), None][row % 3];
        // Rotate the first label of each physical group, including the short tail.
        let label = [
            Some(""),
            Some("λ"),
            None,
            Some("東京"),
            Some("a long label"),
        ][(row + row / GROUP) % 5];
        let value = (number.is_some() && !row.is_multiple_of(7))
            .then(|| i32::try_from(row % 41).unwrap() - 20);
        let pair = (number, label);
        let total = totals.entry(pair).or_insert_with(|| {
            first.push(pair);
            None
        });
        if let Some(v) = value {
            *total.get_or_insert(0) += v;
        }
        numbers.push(number);
        text.push(label);
        values.push(value.map(i64::from));
    }
    let expected = first.into_iter().map(|pair| {
        json!({"number": pair.0, "label": pair.1, "total": totals[&pair].map(f64::from)})
    }).collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("number", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
            Field::new("value", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(numbers)),
            Arc::new(StringArray::from(text)),
            Arc::new(Int64Array::from(values)),
        ],
    )
    .unwrap();
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(GROUP))
        .set_dictionary_enabled(dictionary)
        .build();
    (ParquetFixture::with_properties(batch, properties), expected)
}

#[test]
fn parquet_mixed_group_respects_complete_and_partial_coverage() {
    let (fixture, expected) = fixture(true);
    let plan = aggregate(
        fixture.scan(&[], None),
        &["number", "label"],
        vec![measure("sum", Some("value"), "total")],
    );
    for names in [
        &["number"][..],
        &["label"][..],
        &["number", "label", "value"][..],
    ] {
        let prepared = prepare_with_policy(&fixture, with_parallelism(1, 128 << 20), &plan);
        let pool = prepared.session.shared_memory_pool();
        let token = CancellationToken::default();
        let projection = names
            .iter()
            .map(|&name| ColumnRef::new(name).unwrap())
            .collect::<Vec<_>>();
        let local = prepared.batch_sources[0].local.as_ref().unwrap();
        let seed = local
            .source
            .realize_native_columns(&prepared.session, &projection, &token)
            .unwrap();
        assert_eq!(seed.rows_decoded, ROWS as u64);
        for retained in [true, false] {
            if !retained {
                pool.reclaim_optional_memory();
            }
            let result = prepared.collect_jsonl(&token).unwrap();
            assert_eq!(json_rows(&result), expected);
            let report = result.execution.input.as_ref().unwrap();
            let present = if retained { names.len() } else { 0 };
            assert_eq!(
                report.columnar_native_coverage_field_rows,
                (present * ROWS) as u64
            );
            assert_eq!(report.columnar_data_read_bytes == 0, present == 3);
            assert_eq!(
                report.columnar_rows_decoded,
                if present == 3 { 0 } else { ROWS as u64 }
            );
        }
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn parquet_mixed_group_rejects_corruption_in_the_last_dictionary() {
    let (fixture, _) = fixture(true);
    fixture.corrupt_chunk(4, 1);
    let plan = aggregate(
        fixture.scan(&[], None),
        &["label", "number"],
        vec![measure("sum", Some("value"), "total")],
    );
    let prepared = fixture.prepare(&plan);
    let pool = prepared.session.shared_memory_pool();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert_eq!(prepared.snapshot().completed_executions, 0);
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_mixed_group_distinct_keeps_aliases_null_order_and_offset() {
    use crate::query_primitive::{VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest};
    use crate::relational_query::{
        VortexRelationalLimit, VortexRelationalNullOrder, VortexRelationalOrderKey,
        VortexRelationalSort, VortexRelationalUnary,
    };

    for dictionary in [true, false] {
        let (fixture, _) = fixture(dictionary);
        let input = project(
            fixture.scan(&[], None),
            &[("label", "name"), ("number", "n")],
        );
        let names = ["n", "name"].map(|name| ColumnRef::new(name).unwrap());
        let distinct = VortexRelationalPlan::Unary(Box::new(VortexRelationalUnary {
            input,
            request: VortexQueryPrimitiveRequest::for_relational_input(
                VortexQueryPrimitiveKind::DistinctRows,
                ProjectionRequest::columns(names.to_vec()),
            ),
        }));
        let sort = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
            input: distinct,
            keys: names
                .into_iter()
                .map(|column| VortexRelationalOrderKey {
                    column,
                    descending: false,
                    nulls: Some(VortexRelationalNullOrder::Last),
                })
                .collect(),
        }));
        let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
            input: sort,
            offset: 2,
            count: 12,
        }));
        let prepared = prepare_with_policy(&fixture, with_parallelism(1, 128 << 20), &plan);
        let pool = prepared.session.shared_memory_pool();
        let local = prepared.batch_sources[0].local.as_ref().unwrap();
        assert_eq!(local.prefers_dictionary(), dictionary);
        let expected = [Some(-2), Some(1), None]
            .into_iter()
            .flat_map(|n| {
                [
                    Some(""),
                    Some("a long label"),
                    Some("λ"),
                    Some("東京"),
                    None,
                ]
                .into_iter()
                .map(move |name| json!({"n":n,"name":name}))
            })
            .skip(2)
            .take(12)
            .collect::<Vec<_>>();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert!(result.execution.native_io_certificate.is_certified());
        drop((result, prepared));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[cfg(debug_assertions)]
fn rotating_pairs() -> (RecordBatch, std::collections::BTreeMap<(String, i64), u64>) {
    // An occupied label can have a different physical code in every row group.
    // Every page covers all pairs and uses integer keys on both sides of zero.
    let counts = 4 * GROUP;
    let labels = (0..257)
        .map(|i| format!("different long label {i}"))
        .collect::<Vec<_>>();
    let label = |row: usize| (row % GROUP + 19 * (row / GROUP)) % labels.len();
    let number = |row: usize| i64::try_from(row % GROUP / labels.len() % 13).unwrap() - 8;
    let mut expected = std::collections::BTreeMap::new();
    for row in 0..counts {
        *expected
            .entry((labels[label(row)].clone(), number(row)))
            .or_insert(0_u64) += 1;
    }
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("district", DataType::Utf8, false),
            Field::new("sector", DataType::Int64, false),
        ])),
        vec![
            Arc::new(StringArray::from_iter_values(
                (0..counts).map(|row| &labels[label(row)]),
            )),
            Arc::new(Int64Array::from_iter_values((0..counts).map(number))),
        ],
    )
    .unwrap();
    (batch, expected)
}

#[cfg(debug_assertions)]
fn check_pairs(rows: Vec<Value>, mut expected: std::collections::BTreeMap<(String, i64), u64>) {
    assert_eq!(rows.len(), expected.len());
    for row in rows {
        let pair = (
            row["district"].as_str().unwrap().to_owned(),
            row["sector"].as_i64().unwrap(),
        );
        assert_eq!(row["hits"], expected.remove(&pair).unwrap());
    }
    assert!(expected.is_empty());
}

#[cfg(debug_assertions)]
#[test]
fn mixed_group_shares_positions_across_file_and_batch_boundaries() {
    use super::super::indexed::Indexed;
    use crate::local_primitives::{
        VortexLocalPrimitiveRowExportFormat as Format, native_relational_observation::Session,
    };
    let (batch, expected) = rotating_pairs();
    let counts = batch.num_rows();
    let fixture = ParquetFixture::with_properties(
        batch.clone(),
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(GROUP))
            .set_dictionary_enabled(true)
            .build(),
    );
    let input = Indexed::new();
    let batches = (0..4)
        .map(|i| batch.slice(i * GROUP, GROUP))
        .collect::<Vec<_>>();
    input.write("measurements.arrow", &batches, None);
    let vortex = fixture.0.join("measurements.vortex");
    let orc = fixture.0.join("measurements.orc");
    input
        .prepare(|scan| scan)
        .write(&vortex, Format::Vortex, false)
        .unwrap();
    let mut writer =
        orc_rust::ArrowWriterBuilder::new(fs::File::create(&orc).unwrap(), batch.schema())
            .try_build()
            .unwrap();
    for frame in &batches {
        writer.write(frame).unwrap();
    }
    writer.close().unwrap();
    for (format, path) in [
        ("parquet", fixture.path()),
        ("arrow-ipc", input.0.clone()),
        ("orc", orc),
        ("vortex", vortex),
    ] {
        for keys in [["district", "sector"], ["sector", "district"]] {
            let plan = aggregate(
                VortexRelationalPlan::Scan(VortexRelationalScan {
                    source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
                    projection: ProjectionRequest::All,
                    predicate: None,
                }),
                &keys,
                vec![measure("count", None, "hits")],
            );
            let execution = with_parallelism(1, 128 << 20);
            let prepared = if format == "vortex" {
                prepare_relational(&plan, execution).unwrap()
            } else {
                prepare_relational_with_schema(execution, |preparation| {
                    let source = LocalColumnarSource::admit(
                        &path,
                        format,
                        &preparation.shared_memory_pool(),
                        &preparation.cancellation_token(),
                    )?;
                    preparation.register_local_source(
                        DatasetUri::new(path.display().to_string())?,
                        source,
                    )?;
                    Ok(plan)
                })
                .unwrap()
            };
            let pool = prepared.session.shared_memory_pool();
            let observed = Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let work = observed.finish();
            assert_eq!(work.mixed_directory_builds, 1);
            assert_eq!(work.mixed_directory_rows, counts as u64);
            assert_eq!(work.mixed_stored_labels, 257);
            if matches!(format, "arrow-ipc" | "orc") {
                assert_eq!(work.mixed_plain_rows, counts as u64);
                assert_eq!(work.mixed_label_remaps, 0);
            } else {
                assert_eq!(work.mixed_plain_rows, 0, "{format} {keys:?}");
                assert!(work.mixed_label_remaps >= 3 * 257);
            }
            assert_eq!(work.key_exact_lookups, expected.len() as u64);
            assert_eq!(work.key_cache_hits, (counts - expected.len()) as u64);
            assert_eq!(work.variable_hash_on_demand_values, expected.len() as u64);
            check_pairs(json_rows(&result), expected.clone());
            assert!(result.execution.native_io_certificate.is_certified());
            drop((result, prepared));
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[cfg(debug_assertions)]
#[test]
fn mixed_count_prefix_keeps_worker_totals_for_both_orders() {
    use crate::relational_query::{
        VortexRelationalLimit, VortexRelationalNullOrder, VortexRelationalOrderKey,
        VortexRelationalSort,
    };
    let (batch, expected) = rotating_pairs();
    let key = |name, descending| VortexRelationalOrderKey {
        column: ColumnRef::new(name).unwrap(),
        descending,
        nulls: Some(VortexRelationalNullOrder::Last),
    };
    for dictionary in [false, true] {
        let fixture = ParquetFixture::with_properties(
            batch.clone(),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(GROUP))
                .set_dictionary_enabled(dictionary)
                .build(),
        );
        for text_first in [false, true] {
            let mut winners = expected.iter().collect::<Vec<_>>();
            let keys = if text_first {
                winners.sort_by_key(|((label, sector), _)| {
                    (std::cmp::Reverse(label.as_str()), *sector)
                });
                vec![key("district", true), key("sector", false)]
            } else {
                winners.sort_by_key(|((label, sector), _)| {
                    (*sector, std::cmp::Reverse(label.as_str()))
                });
                vec![key("sector", false), key("district", true)]
            };
            let answers = winners[5..28].iter().map(|((label, sector), count)| {
                json!({"district": label, "sector": sector, "hits": count})
            }).collect::<Vec<_>>();
            let grouped = aggregate(
                fixture.scan(&[], None),
                &["district", "sector"],
                vec![measure("count", None, "hits")],
            );
            let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
                input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
                    input: grouped,
                    keys,
                })),
                offset: 5,
                count: 23,
            }));
            for workers in [1, 4] {
                let prepared =
                    prepare_with_policy(&fixture, with_parallelism(workers, 128 << 20), &plan);
                let pool = prepared.session.shared_memory_pool();
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let work = observed.finish();
                assert_eq!(json_rows(&result), answers);
                assert!(result.execution.native_io_certificate.is_certified());
                let input = result.execution.input.as_ref().unwrap();
                assert_eq!(input.columnar_rows_decoded, batch.num_rows() as u64);
                if workers == 1 {
                    assert!(
                        work.group_ordinal_rows > 0
                            && work.group_ordinal_rows < batch.num_rows() as u64 / 2,
                        "submitted {} rows to grouping",
                        work.group_ordinal_rows
                    );
                } else {
                    assert!(input.persistent_aggregate_states > 1);
                    assert_eq!(
                        input.aggregate_partial_groups_emitted,
                        input.persistent_aggregate_states * 28
                    );
                    assert_eq!(input.aggregate_final_groups, 28);
                }
                drop((result, prepared));
                assert_eq!(pool.snapshot().reserved_bytes, 0);
            }
        }
    }
}

#[test]
fn parquet_mixed_group_keeps_physical_codes_for_both_key_orders() {
    for dictionary in [true, false] {
        let (fixture, expected) = fixture(dictionary);
        for keys in [["label", "number"], ["number", "label"]] {
            let plan = aggregate(
                fixture.scan(&[], None),
                &keys,
                vec![measure("sum", Some("value"), "total")],
            );
            for (workers, memory) in [(1, 128 << 20), (4, 128 << 20), (1, 8 << 20)] {
                let prepared =
                    prepare_with_policy(&fixture, with_parallelism(workers, memory), &plan);
                let pool = prepared.session.shared_memory_pool();
                #[cfg(debug_assertions)]
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(json_rows(&result), expected);
                let input = result.execution.input.as_ref().unwrap();
                assert_eq!(input.columnar_rows_decoded, ROWS as u64);
                assert_eq!(input.columnar_native_coverage_field_rows, 0);
                assert!(result.execution.native_io_certificate.is_certified());
                if workers > 1 {
                    assert!(input.persistent_aggregate_states > 1);
                }
                #[cfg(debug_assertions)]
                {
                    let counts = observed.finish();
                    if dictionary && workers == 1 && memory > 8 << 20 {
                        assert_eq!(counts.key_inline_cache_batches, 0);
                        assert_eq!(counts.key_cache_batches, 8);
                        assert!(counts.key_cache_hits >= (ROWS - 8 * expected.len() - 3) as u64);
                        // Only directory misses, the short tail and final
                        // output should need the variable-key accessor.
                        assert!(
                            counts.variable_key_indices <= (4 * (8 * expected.len() + 3)) as u64
                        );
                    }
                }
                drop((result, prepared));
                assert_eq!(pool.snapshot().reserved_bytes, 0);
            }
        }
    }
}
