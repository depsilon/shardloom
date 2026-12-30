//! The same scalar consumer accepts proven per-region values or ordinary batches.
use super::super::count_tests::{aggregate, measure};
use super::*;

fn signed_input() -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from(vec![
                Some(-3),
                None,
                Some(1),
                Some(6),
                None,
                None,
                None,
                None,
                Some(1),
                Some(5),
                None,
                Some(2),
            ])) as arrow_array::ArrayRef,
        ),
        ("other", Arc::new(Int64Array::from_iter_values(100..112))),
    ])
    .unwrap()
}

fn totals(input: VortexRelationalPlan) -> VortexRelationalPlan {
    aggregate(
        project(project(input, &[("n", "renamed")]), &[("renamed", "x")]),
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("x"), "total"),
            measure("avg", Some("x"), "mean"),
            measure("count", Some("x"), "hits"),
            measure("min", Some("x"), "lo"),
            measure("max", Some("x"), "hi"),
            measure("sum", Some("x"), "duplicate"),
        ],
    )
}

#[test]
fn exact_integer_metadata_uses_only_complete_agreeing_stripe_and_file_evidence() {
    for mode in [
        "complete",
        "no file",
        "no stripes",
        "disagreement",
        "no total",
    ] {
        let batch = signed_input();
        let other = RecordBatch::try_from_iter([
            (
                "n",
                Arc::new(Int64Array::from(vec![
                    Some(-3),
                    None,
                    Some(1),
                    Some(6),
                    None,
                    None,
                    None,
                    None,
                    Some(2),
                    Some(5),
                    None,
                    Some(2),
                ])) as arrow_array::ArrayRef,
            ),
            ("other", Arc::new(Int64Array::from_iter_values(100..112))),
        ])
        .unwrap();
        let fixture = Fixture::from_batch(batch, true);
        match mode {
            "complete" => (),
            "no file" => fixture.tail_with_columns(Some(12), true, None),
            "no stripes" => fixture.tail_with_columns(Some(12), false, Some(&fixture.batch)),
            "disagreement" => fixture.tail_with_columns(Some(12), true, Some(&other)),
            "no total" => fixture.tail(None, true),
            _ => unreachable!(),
        }
        let plan = totals(scan(&fixture.path, None));
        for replay in [plan.clone(), plan.compact_streaming()] {
            let prepared = prepare(&fixture.path, replay);
            let before = prepared.snapshot().memory.reserved_bytes;
            if mode == "complete" {
                let held = prepared
                    .execute_native(&CancellationToken::default())
                    .unwrap();
                let effects = &held.execution.native_io_certificate.side_effects;
                assert!(!effects.data_read && !effects.data_decoded && !effects.fallback_attempted);
            }
            for _ in 0..2 {
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(
                    json_rows(&result),
                    [
                        json!({"rows":12, "total":12.0, "mean":2.0, "hits":6,"lo":-3,"hi":6, "duplicate":12.0})
                    ]
                );
                let certificate = &result.execution.native_io_certificate;
                assert_eq!(
                    certificate
                        .source_pushdown_report
                        .proof_basis
                        .contains("metadata_integer_columns=1 metadata_integer_rows=12"),
                    mode == "complete"
                );
                assert_eq!(
                    result
                        .execution
                        .input
                        .as_ref()
                        .unwrap()
                        .metadata_count_sources,
                    0
                );
                if mode == "complete" {
                    // JSON delivery reads the finished scalar. Only source
                    // counters describe whether input payloads were touched.
                    let report = result.execution.input.as_ref().unwrap();
                    assert_eq!(
                        (
                            report.columnar_data_read_bytes,
                            report.payload_batches,
                            report.rows
                        ),
                        (0, 0, 0)
                    );
                    assert!(report.end_of_input_observed && report.output_ownership_detached);
                    assert_work(&result, 0, 0);
                } else {
                    assert_work(&result, 3, 12);
                }
                drop(result);
                assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
            }
        }
    }
}

#[test]
fn exact_integer_metadata_combines_constant_parquet_pages_and_preserves_nulls() {
    let column = [
        Some(-7),
        None,
        Some(-7),
        Some(-7),
        None,
        None,
        None,
        None,
        Some(3),
        Some(3),
        None,
        Some(3),
    ];
    let data = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter(column)) as arrow_array::ArrayRef,
    )])
    .unwrap();
    for (coverage, read) in [
        (EnabledStatistics::Chunk, false),
        (EnabledStatistics::None, true),
    ] {
        let fixture = ParquetFixture::with_batch_rows(data.clone(), coverage, 4);
        let prepared = fixture.prepare(&totals(fixture.scan(&[], None)));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [
                json!({"rows":12,"total":-12.0,"mean":-2.0,"hits":6,"lo":-7,"hi":3,"duplicate":-12.0})
            ]
        );
        assert_work(&result, if read { 3 } else { 0 }, if read { 12 } else { 0 });
    }
}

#[test]
fn exact_integer_metadata_empty_null_and_missing_overflow_totals_use_native_semantics() {
    for (values, decoded, expected) in [
        (
            vec![],
            0,
            json!({"rows":0,"total":null,"mean":null,"hits":0,"lo":null,"hi":null,"duplicate":null}),
        ),
        (
            vec![None; 8],
            0,
            json!({"rows":8,"total":null,"mean":null,"hits":0,"lo":null,"hi":null,"duplicate":null}),
        ),
        // The writer could not form an i64 sum. The ordinary accumulator
        // keeps its wide state through cancellation to one.
        (
            vec![Some(i64::MAX), Some(1), Some(-i64::MAX), None],
            4,
            json!({"rows":4,"total":1.0,"mean":1.0/3.0,"hits":3,"lo":-i64::MAX,"hi":i64::MAX,"duplicate":1.0}),
        ),
    ] {
        let batch = RecordBatch::try_from_iter([(
            "n",
            Arc::new(Int64Array::from(values)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let fixture = Fixture::from_batch(batch, true);
        let prepared = prepare(&fixture.path, totals(scan(&fixture.path, None)));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), [expected]);
        assert_work(&result, u64::from(decoded != 0), decoded);
    }
}

#[test]
fn exact_integer_metadata_never_commits_partial_or_repeated_values() {
    let fixture = Fixture::from_batch(signed_input(), true);
    let full = totals(scan(&fixture.path, None));
    let union = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: full.clone(),
        right: full,
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let result = prepare(&fixture.path, union)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result).len(), 2);
    let report = result.execution.input.as_ref().unwrap();
    assert_eq!(
        (
            report.columnar_rows_decoded,
            report.replay_sources,
            report.replay_passes
        ),
        (12, 1, 1)
    );
    let prepared = prepare(
        &fixture.path,
        totals(scan(&fixture.path, Some(equal("n", 1)))),
    );
    let filtered = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&filtered),
        [json!({"rows":2,"total":2.0,"mean":1.0,"hits":2,"lo":1,"hi":1,"duplicate":2.0})]
    );
    assert!(
        filtered
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_rows_decoded
            > 0
    );

    // One regular group prevents publishing either column's statistics.
    let data = RecordBatch::try_from_iter([
        (
            "constant",
            Arc::new(Int64Array::from(vec![4; 12])) as arrow_array::ArrayRef,
        ),
        ("n", Arc::new(Int64Array::from_iter_values(0..12))),
    ])
    .unwrap();
    let file = ParquetFixture::with_batch(data, EnabledStatistics::Chunk);
    let result = file
        .prepare(&aggregate(
            file.scan(&[], None),
            vec![
                measure("sum", Some("constant"), "a"),
                measure("sum", Some("n"), "b"),
            ],
        ))
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), [json!({"a":48.0,"b":66.0})]);
    assert_work(&result, 3, 12);
}

#[test]
fn exact_integer_metadata_preserves_generation_lease_cancellation_and_retry() {
    let fixture = Fixture::from_batch(signed_input(), true);
    let prepared = prepare(&fixture.path, totals(scan(&fixture.path, None)));
    let initial = prepared.snapshot().memory.reserved_bytes;
    let token = CancellationToken::default();
    token.cancel();
    assert!(prepared.collect_jsonl(&token).is_err());
    let budget = prepared.snapshot().memory.limit_bytes;
    let grant = prepared.session.memory().reserve(budget - initial).unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(grant);
    assert!(
        prepared
            .for_each_batch(&CancellationToken::default(), |_, _| Err(failed(
                "refuse aggregate"
            )))
            .err()
            .unwrap()
            .to_string()
            .contains("refuse aggregate")
    );
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_work(&result, 0, 0);
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let mut delivered = false;
    let failed = prepared.for_each_batch(&CancellationToken::default(), |_, _| {
        delivered = true;
        let replacement = fixture.directory.0.join("replacement.tmp");
        fs::copy(&fixture.path, &replacement).unwrap();
        fs::rename(replacement, &fixture.path).unwrap();
        Ok(())
    });
    assert!(delivered && failed.is_err());
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}

#[test]
fn exact_integer_metadata_resolves_each_file_by_name_and_rejects_a_missing_column() {
    let left = Fixture::from_batch(signed_input(), true);
    let mut reverse = signed_input().project(&[1, 0]).unwrap();
    for missing in [false, true] {
        if missing {
            reverse = reverse.project(&[0]).unwrap();
        }
        let right = Fixture::from_batch(reverse.clone(), true);
        fs::copy(&right.path, left.directory.0.join("other.orc")).unwrap();
        let path = left.directory.0.join("all.manifest");
        fs::write(
            &path,
            json!({"version":1,"format":"orc","files":["input.orc","other.orc"],
            "schema":"union_by_name","partitioning":"none"})
            .to_string(),
        )
        .unwrap();
        let prepared = prepare(&path, totals(scan(&path, None)));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let factor = if missing { 1 } else { 2 };
        assert_eq!(
            json_rows(&result),
            [
                json!({"rows":24,"total":12.0*f64::from(factor),"mean":2.0,"hits":6*factor,"lo":-3,"hi":6,"duplicate":12.0*f64::from(factor)})
            ]
        );
        if missing {
            assert!(
                result
                    .execution
                    .input
                    .as_ref()
                    .unwrap()
                    .columnar_rows_decoded
                    > 0
            );
        } else {
            assert_work(&result, 0, 0);
        }
    }
}
