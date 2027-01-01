//! A dictionary page can be tiny compared with the key windows held for a group.
use super::*;
use count_tests::{aggregate, measure};
use serde_json::json;

const GROUP: usize = 1 << 20;

fn dense_groups() -> (ParquetFixture, VortexRelationalPlan) {
    let rows = 0..2 * i64::try_from(GROUP).unwrap();
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(rows.clone().map(|i| i % 4)))
                as arrow_array::ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(rows.map(|i| i % 8))) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let fixture = ParquetFixture::with_properties(
        batch,
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(GROUP))
            .set_dictionary_enabled(true)
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build(),
    );
    let scan = fixture.scan(
        &["k", "v"],
        Some(PredicateExpr::Compare {
            column: ColumnRef::new("k").unwrap(),
            op: ComparisonOp::Lt,
            value: StatValue::Int64(3),
        }),
    );
    let plan = aggregate(
        scan,
        vec![
            measure("max", Some("k"), "a"),
            measure("max", Some("v"), "b"),
        ],
    );
    (fixture, plan)
}

#[test]
fn retained_population_is_funded_before_the_first_key_read() {
    let (fixture, plan) = dense_groups();
    let file =
        ParquetRecordBatchReaderBuilder::try_new(fs::File::open(fixture.path()).unwrap()).unwrap();
    assert_eq!(file.metadata().num_row_groups(), 2);
    for group in file.metadata().row_groups() {
        assert!(group.column(0).dictionary_page_offset().is_some());
        assert!(group.column(0).compressed_size() < 1 << 20);
    }
    drop(file);
    for (lanes, mib, staged) in [(1, 5, false), (2, 10, false), (2, 256, true)] {
        let prepared =
            fixture.prepare_with_policy(&plan, track_a_tests::with_parallelism(lanes, mib << 20));
        let memory = prepared.session.shared_memory_pool();
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(prepared.collect_jsonl(&cancelled).is_err());
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), [json!({"a": 2, "b": 6})]);
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_row_groups_read, 2);
        assert_eq!(
            input.columnar_key_filter_rows_decoded,
            if staged { 2 * GROUP as u64 } else { 0 }
        );
        if staged {
            assert_eq!(input.columnar_payload_rows_decoded, 3 * GROUP as u64 / 2);
        }
        drop((result, prepared));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn retained_projected_keys_preserve_hidden_filter_key_and_release_baseline() {
    let (fixture, both_measures) = dense_groups();
    let hidden_filter_key = aggregate(
        fixture.scan(
            &["v"],
            Some(PredicateExpr::Compare {
                column: ColumnRef::new("k").unwrap(),
                op: ComparisonOp::Lt,
                value: StatValue::Int64(3),
            }),
        ),
        vec![measure("max", Some("v"), "b")],
    );

    for granted_workers in [1, 4] {
        for (plan, expected) in [
            (&hidden_filter_key, vec![json!({"b": 6})]),
            (&both_measures, vec![json!({"a": 2, "b": 6})]),
        ] {
            let prepared = fixture.prepare_with_policy(
                plan,
                super::track_a_tests::with_parallelism(granted_workers, 256 << 20),
            );
            assert_eq!(
                prepared.snapshot().admitted_max_parallelism,
                granted_workers
            );
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            let memory = prepared.session.shared_memory_pool();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            assert!(result.execution.native_io_certificate.is_certified());
            assert!(
                !result
                    .execution
                    .native_io_certificate
                    .side_effects
                    .fallback_attempted
            );
            let input = result.execution.input.as_ref().unwrap();
            assert_eq!(input.columnar_row_groups_read, 2);
            assert_eq!(input.columnar_key_filter_rows_decoded, 2 * GROUP as u64);
            assert_eq!(input.columnar_payload_rows_decoded, 3 * GROUP as u64 / 2);

            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
            drop(prepared);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}
