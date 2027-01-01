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

fn page_measures(input: VortexRelationalPlan) -> VortexRelationalPlan {
    aggregate(
        project(input, &[("n", "renamed"), ("other", "k")]),
        vec![
            measure("sum", Some("k"), "first"),
            measure("avg", Some("renamed"), "mean"),
            measure("sum", Some("renamed"), "total"),
            measure("count", Some("renamed"), "hits"),
            measure("count", None, "rows"),
        ],
    )
}

#[test]
fn integer_pages_keep_aliases_nulls_exact_prefixes_and_checked_payload_evidence() {
    use parquet::file::properties::WriterVersion;
    let n = [
        Some(i64::MAX),
        None,
        Some(i64::MIN),
        Some(1),
        None,
        None,
        None,
        None,
        Some(-10),
        Some(14),
        None,
        Some(2),
    ];
    let data = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from_iter(n)) as arrow_array::ArrayRef,
        ),
        (
            "other",
            Arc::new(arrow_array::Int32Array::from_iter_values([2; 12])),
        ),
    ])
    .unwrap();
    for (version, dictionary) in [
        (WriterVersion::PARQUET_1_0, true),
        (WriterVersion::PARQUET_2_0, true),
        (WriterVersion::PARQUET_1_0, false),
    ] {
        let fixture = ParquetFixture::with_properties(
            data.clone(),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(4))
                .set_write_batch_size(2)
                .set_data_page_row_count_limit(2)
                .set_writer_version(version)
                .set_dictionary_enabled(dictionary)
                .set_statistics_enabled(EnabledStatistics::Chunk)
                .build(),
        );
        let prepared = fixture.prepare(&page_measures(fixture.scan(&[], None)));
        let initial = prepared.snapshot().memory.reserved_bytes;
        for attempt in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [json!({"rows":12,"total":6.0,"mean":1.0,"hits":6,"first":24.0})]
            );
            let report = result.execution.input.as_ref().unwrap();
            if dictionary && attempt == 1 {
                assert_eq!(report.columnar_data_read_requests, 0);
                assert_eq!(report.columnar_data_read_bytes, 0);
                assert_eq!(report.columnar_row_groups_read, 3);
                assert_eq!(report.columnar_rows_decoded, 12);
                assert!(result.execution.native_io_certificate.is_certified());
                assert!(
                    !result
                        .execution
                        .native_io_certificate
                        .side_effects
                        .fallback_attempted
                );
            } else {
                assert_work(&result, 3, 12);
            }
            assert_eq!(
                report.payload_batches == 0,
                dictionary,
                "{version:?} {report:?}"
            );
            assert!(report.end_of_input_observed && report.output_ownership_detached);
            drop(result);
            // Compressed input survives completion under the same optional
            // limit as ordinary native fields. No result owner may remain.
            let after = prepared.snapshot();
            if dictionary {
                assert!(after.columnar_coverage_bytes > 0);
                assert_eq!(
                    after.memory.reserved_bytes,
                    initial + after.columnar_coverage_bytes,
                    "{version:?}, attempt={attempt}"
                );
            } else {
                // Native intake reports admitted buffer capacity. Converting
                // an all-null fragment can release its validity allocation.
                assert!(after.memory.reserved_bytes <= initial + after.columnar_coverage_bytes);
            }
            if dictionary && attempt == 0 {
                continue;
            }
            prepared.session.memory().reclaim_optional_memory();
            assert_eq!(
                prepared.snapshot().memory.reserved_bytes,
                initial,
                "{version:?}, dictionary={dictionary}"
            );
        }
    }
}

#[test]
fn integer_pages_count_and_extrema_do_not_require_a_sum() {
    use parquet::file::properties::WriterVersion;

    for (version, dictionary, stats) in [
        (WriterVersion::PARQUET_1_0, true, EnabledStatistics::None),
        (WriterVersion::PARQUET_2_0, true, EnabledStatistics::None),
        (WriterVersion::PARQUET_1_0, false, EnabledStatistics::None),
        (WriterVersion::PARQUET_1_0, true, EnabledStatistics::Chunk),
    ] {
        let fixture = ParquetFixture::with_properties(
            signed_input(),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(4))
                .set_writer_version(version)
                .set_dictionary_enabled(dictionary)
                .set_statistics_enabled(stats)
                .build(),
        );
        for bounds in [false, true] {
            let mut measures = vec![
                measure("count", None, "rows"),
                measure("count", Some("value"), "valid"),
            ];
            let expected = if bounds {
                measures.push(measure("min", Some("value"), "lo"));
                measures.push(measure("max", Some("value"), "hi"));
                json!({"rows":12,"valid":6,"lo":-3,"hi":6})
            } else {
                json!({"rows":12,"valid":6})
            };
            let input = project(fixture.scan(&["n"], None), &[("n", "value")]);
            let prepared = fixture.prepare(&aggregate(input, measures));
            let before = prepared.snapshot().memory.reserved_bytes;
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), [expected]);
            let report = result.execution.input.as_ref().unwrap();
            // Exact footer statistics win. Otherwise the dictionary path must
            // validate actual codes and definition levels without dense batches.
            let metadata = stats == EnabledStatistics::Chunk;
            assert_work(
                &result,
                if metadata { 0 } else { 3 },
                if metadata { 0 } else { 12 },
            );
            assert_eq!(
                report.payload_batches == 0,
                metadata || dictionary,
                "{version:?} bounds={bounds} stats={stats:?}"
            );
            drop(result);
            prepared.session.memory().reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        }
    }
}

#[test]
fn integer_pages_reject_a_bad_final_chunk_before_emitting_any_total() {
    let fixture = ParquetFixture::with_batch(signed_input(), EnabledStatistics::None);
    fixture.corrupt_chunk(2, 1);
    let prepared = fixture.prepare(&page_measures(fixture.scan(&[], None)));
    let initial = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        let mut outputs = 0;
        let status = prepared.for_each_batch(&CancellationToken::default(), |_, _| {
            outputs += 1;
            Ok(())
        });
        assert!(status.is_err());
        assert_eq!(outputs, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        assert_eq!(prepared.snapshot().completed_executions, 0);
    }
}

#[test]
fn integer_pages_discard_partial_results_on_failure_and_reject_a_changed_generation() {
    let fixture = ParquetFixture::with_batch(signed_input(), EnabledStatistics::None);
    let prepared = fixture.prepare(&page_measures(fixture.scan(&[], None)));
    let initial = prepared.snapshot().memory.reserved_bytes;
    let token = CancellationToken::default();
    token.cancel();
    assert!(prepared.collect_jsonl(&token).is_err());
    let limit = prepared.snapshot().memory.limit_bytes;
    let grant = prepared.session.memory().reserve(limit - initial).unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(grant);
    assert!(
        prepared
            .for_each_batch(&CancellationToken::default(), |_, _| Err(failed(
                "reject totals"
            )))
            .err()
            .unwrap()
            .to_string()
            .contains("reject totals")
    );
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_work(&result, 3, 12);
    assert_eq!(result.execution.input.as_ref().unwrap().payload_batches, 0);
    assert_eq!(
        json_rows(&result),
        [json!({"rows":12,"first":1266.0,"total":12.0,"mean":2.0,"hits":6})]
    );
    drop(result);
    let replacement = fixture.0.join("replacement");
    fs::copy(fixture.path(), &replacement).unwrap();
    fs::rename(replacement, fixture.path()).unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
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
fn integer_contributions_share_one_completion_and_never_restart_a_committed_reader() {
    use crate::universal_format_io::demanded::{ContributionFixture, Fault};
    use std::sync::atomic::Ordering::Relaxed;

    // Keep the held file, projection and result identical. Vary only the
    // evidence offered by this adapter and the physical block it lends.
    for (statistics, fault) in [
        (true, Fault::None),
        (false, Fault::None),
        (false, Fault::InvalidCode),
        (false, Fault::WrongValidity),
        (false, Fault::Short),
        (false, Fault::Cancel),
        (false, Fault::NoCredit),
    ] {
        let fixture = Fixture::striped(signed_input(), statistics, 4);
        let ordinary = prepare(&fixture.path, totals(scan(&fixture.path, None)))
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let probe = Arc::new(ContributionFixture::new(fault));
        let prepared = prepare_relational_with_schema(policy(), |preparation| {
            let mut source = LocalColumnarSource::admit(
                &fixture.path,
                "orc",
                &preparation.shared_memory_pool(),
                &preparation.cancellation_token(),
            )?;
            Arc::get_mut(&mut source).unwrap().contributions = Some(Arc::clone(&probe));
            preparation.register_local_source(
                DatasetUri::new(fixture.path.display().to_string())?,
                source,
            )?;
            Ok(totals(scan(&fixture.path, None)))
        })
        .unwrap();
        let initial = prepared.snapshot().memory.reserved_bytes;
        let active = !statistics && fault != Fault::NoCredit;
        for iteration in 1..=2 {
            let token = CancellationToken::default();
            let result = prepared.collect_jsonl(&token);
            if iteration == 1 && active && fault != Fault::None {
                let Err(error) = result else {
                    panic!("committed {fault:?} was ignored")
                };
                let expected = match fault {
                    Fault::InvalidCode => "dictionary code",
                    Fault::WrongValidity | Fault::Short => "integer population",
                    Fault::Cancel => "cancel",
                    _ => unreachable!(),
                };
                assert!(
                    error.to_string().to_lowercase().contains(expected),
                    "{error}"
                );
            } else {
                let result = result.unwrap();
                assert_eq!(json_rows(&result), json_rows(&ordinary));
                let effects = &result.execution.native_io_certificate.side_effects;
                assert!(!effects.fallback_attempted);
                assert_eq!(effects.data_read, !statistics);
            }
            assert_eq!(
                probe.started.load(Relaxed),
                if active { iteration } else { 0 }
            );
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
        if active {
            assert!(probe.codes.load(Relaxed) > 0 && probe.runs.load(Relaxed) > 0);
        }
    }
}

#[test]
fn integer_contributions_require_both_validated_coordinates_and_a_funded_reader() {
    use super::super::{indexed::Indexed, track_a_tests::with_parallelism};
    use crate::universal_format_io::demanded::{ContributionFixture, Fault};
    use std::sync::atomic::Ordering::Relaxed;

    let files = Indexed::new();
    let path = files.0.join("source.arrow");
    let values = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter(
            (0..12_291_i64).map(|n| (n % 7 != 0).then_some(n / 5 - 5)),
        )) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let batches = [0, 4_097, 8_194].map(|start| values.slice(start, 4_097));
    files.write("source.arrow", &batches, None);
    let token = CancellationToken::default();
    let ordinary = files.prepare(totals).collect_jsonl(&token).unwrap();

    // The file and adapter stay fixed. Message addresses alone do not prove
    // populations. Discovery with one lane does not price another reader.
    for (lanes, hold, active) in [(2, false, false), (1, true, false), (2, true, true)] {
        let probe = Arc::new(ContributionFixture::new(Fault::None));
        let mut prepared = prepare_relational_with_schema(with_parallelism(lanes, 64 << 20), |p| {
            let mut source = LocalColumnarSource::admit(
                &path,
                "arrow-ipc",
                &p.shared_memory_pool(),
                &p.cancellation_token(),
            )?;
            Arc::get_mut(&mut source).unwrap().contributions = Some(Arc::clone(&probe));
            p.register_local_source(DatasetUri::new(path.display().to_string())?, source)?;
            Ok(totals(scan(&path, None)))
        })
        .unwrap();
        let local = prepared.batch_sources[0].local.as_mut().unwrap();
        assert_eq!(local.complete_output_rows(), None);
        if hold {
            assert_eq!(
                local
                    .hold_complete_extent(&prepared.session, &token)
                    .unwrap(),
                Some(12_291)
            );
        }
        let pool = prepared.session.shared_memory_pool();
        let before = pool.snapshot().reserved_bytes;
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&result), json_rows(&ordinary));
        assert_eq!(
            probe.started.load(Relaxed) > 0,
            active,
            "lanes={lanes}, hold={hold}"
        );
        assert_eq!(probe.codes.load(Relaxed) > 0, active);
        assert_eq!(probe.runs.load(Relaxed) > 0, active);
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.payload_batches == 0, active);
        assert!(report.columnar_data_read_bytes > 0 && report.end_of_input_observed);
        assert!(
            !result
                .execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        drop(result);
        assert_eq!(pool.snapshot().reserved_bytes, before);
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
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
