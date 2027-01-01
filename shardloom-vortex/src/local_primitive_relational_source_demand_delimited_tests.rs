//! Discovery is the only source of complete delimited record boundaries.
use super::indexed::Indexed;
use super::*;
use crate::local_primitives::prepared_relational::OutputConsumer;
use crate::universal_format_io::text_stream::{TextDiscovery, TextRecords, TextSource};

const ROWS: usize = 4 * 8192 + 9;

fn discover(input: TextDiscovery) -> shardloom_core::Result<Arc<TextSource>> {
    decode(input, None)
}

fn decode(
    mut input: TextDiscovery,
    declared: Option<&Schema>,
) -> shardloom_core::Result<Arc<TextSource>> {
    assert_eq!(input.header()?.value(), b"id,tag\r");
    let decoder = TextRecords::Positional(Arc::new(|raw, replay, _| {
        let (id, tag) = raw.trim_end_matches('\r').split_once(',').unwrap();
        let field = |ordinal| match ordinal {
            0 => ScalarValue::Int64(id.parse().unwrap()),
            1 => ScalarValue::Utf8(tag.into()),
            _ => unreachable!(),
        };
        Ok(match replay {
            None => vec![field(0), field(1)],
            Some(binding) => binding.indices.iter().copied().map(field).collect(),
        })
    }));
    input.admit(decoder, declared, None, &["id".into(), "tag".into()], None)
}

fn records(count: usize) -> String {
    use std::fmt::Write;
    let mut text = String::from("\r\nid,tag\r\n\n");
    for i in 0..count {
        if i.is_multiple_of(8192) {
            text.push_str("\n\r\n");
        }
        let tag = match i {
            8191 => format!("\"{}\nhello,\"\"雪\"\"\"", "B".repeat(70_000)),
            8192 | 16383 | 24576 => "\"hello,\"\"λ\"\"\r\n,bye\"".to_string(),
            _ => "x".to_string(),
        };
        write!(text, "{i},{tag}").unwrap();
        if i + 1 < count {
            text.push_str(if i % 2 == 0 { "\n" } else { "\r\n" });
        }
    }
    text
}

fn prepare(path: &std::path::Path, lanes: usize, limit: Option<usize>) -> PreparedVortexRelational {
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 2).unwrap();
    prepare_relational_with_schema(policy, |preparation| {
        let source = LocalColumnarSource::admit_text_discovery(
            path,
            "csv",
            true,
            &preparation.shared_memory_pool(),
            &preparation.cancellation_token(),
            discover,
        )?;
        let source_uri = DatasetUri::new(path.display().to_string())?;
        preparation.register_local_source(source_uri.clone(), source)?;
        let input = VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri,
            projection: ProjectionRequest::Columns(vec![ColumnRef::new("id")?]),
            predicate: None,
        });
        Ok(if let Some(count) = limit {
            VortexRelationalPlan::Limit(Box::new(crate::relational_query::VortexRelationalLimit {
                input,
                offset: 0,
                count,
            }))
        } else {
            input
        })
    })
    .unwrap()
}

fn suggested(path: &std::path::Path, field: &str, grant: u64) -> PreparedVortexRelational {
    with_hint(path, "id", field, grant)
}

fn with_hint(
    path: &std::path::Path,
    hint: &str,
    field: &str,
    grant: u64,
) -> PreparedVortexRelational {
    let session = ResidentVortexSession::new(grant, 1).unwrap();
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();
    prepare_relational_with_schema_in_session(policy, &session, |preparation| {
        let source = LocalColumnarSource::admit_text_discovery(
            path,
            "csv",
            false,
            &preparation.shared_memory_pool(),
            &preparation.cancellation_token(),
            |input| {
                let input = input.with_projection_hint(&session, &[hint.into()].into());
                let schema = Schema::new(vec![
                    Field::new("id", DataType::Int64, true),
                    Field::new("tag", DataType::Utf8, true),
                ]);
                decode(input, Some(&schema))
            },
        )?;
        let source_uri = DatasetUri::new(path.display().to_string())?;
        preparation.register_local_source(source_uri.clone(), source)?;
        Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri,
            projection: ProjectionRequest::Columns(vec![ColumnRef::new(field)?]),
            predicate: None,
        }))
    })
    .unwrap()
}

#[test]
fn delimited_ranges_retain_text_only_within_page_and_session_credits() {
    let files = Indexed::new();
    let path = files.0.join("text.csv");
    let content = records(ROWS);
    fs::write(&path, &content).unwrap();
    let token = CancellationToken::default();
    let prepared = with_hint(&path, "tag", "tag", 128 << 20);
    let pool = prepared.session.shared_memory_pool();
    let start = pool.snapshot().reserved_bytes;
    assert!(start >= (ROWS * 4 + 70_000) as u64);
    let result = prepared.collect_jsonl(&token).unwrap();
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_data_read_bytes,
        0
    );
    let replay = prepared.collect_jsonl(&token).unwrap();
    assert_eq!(
        replay
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_data_read_bytes,
        content.len() as u64
    );
    assert_eq!(result.result_jsonl.value(), replay.result_jsonl.value());
    assert_eq!(
        json_rows(&result)[8192]["tag"],
        "\"hello,\"\"λ\"\"\r\n,bye\""
    );
    drop((result, replay, prepared));
    assert_eq!(pool.snapshot().reserved_bytes, 0);

    // The file fits the session. Its text pages alone exceed the optional
    // sixteenth. Only seven complete pages fit. The eighth starts with
    // empty lines, which belong to the cursor's unread suffix.
    let larger = records(10 * 8192 + 1);
    fs::write(&path, &larger).unwrap();
    let pressure = with_hint(&path, "tag", "tag", 16 << 20);
    let pool = pressure.session.shared_memory_pool();
    let boundary = larger.find("\n\r\n57344,x").unwrap();
    let mut count = 0;
    let result = pressure
        .for_each_batch(&token, |batch, _| {
            count += batch.len();
            Ok(())
        })
        .unwrap();
    assert_eq!(count, 10 * 8192 + 1);
    assert_eq!(
        result.input.as_ref().unwrap().columnar_data_read_bytes,
        (larger.len() - boundary) as u64
    );
    // Execution reports own their metadata independently of the reader.
    drop((result, pressure));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn delimited_ranges_reclaim_resumes_after_the_last_complete_record() {
    let files = Indexed::new();
    let path = files.0.join("rows.csv");
    let content = records(ROWS);
    fs::write(&path, &content).unwrap();
    let token = CancellationToken::default();
    let prepared = suggested(&path, "id", 128 << 20);
    let source = prepared.batch_sources[0].local.as_ref().unwrap();
    let pool = prepared.session.shared_memory_pool();
    let initial = pool.snapshot().reserved_bytes;
    prepared
        .session
        .with_native_execution_context(&token, |context| {
            let mut reader = source.open(context)?;
            let mut rows = 0;
            while let Some((batch, start)) =
                reader.next_native_located(&prepared.session, context)?
            {
                assert_eq!(start, rows);
                rows += batch.row_count() as u64;
                if start == 0 {
                    let before = pool.snapshot().reserved_bytes;
                    prepared.session.reclaim_optional_memory();
                    assert!(pool.snapshot().reserved_bytes + 3 * 8192 * 8 < before);
                }
            }
            assert_eq!(rows, ROWS as u64);
            let offset = content.find("\n\r\n8192,").unwrap();
            assert_eq!(
                reader.report()?.data_read_bytes,
                (content.len() - offset) as u64
            );
            Ok(())
        })
        .unwrap();
    let result = prepared.collect_jsonl(&token).unwrap();
    assert!(
        json_rows(&result)
            .iter()
            .enumerate()
            .all(|(i, row)| row["id"] == i)
    );
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_data_read_bytes,
        content.len() as u64
    );
    drop(result);
    assert!(pool.snapshot().reserved_bytes < initial);
}

#[test]
fn delimited_ranges_cancel_releases_unread_pages_before_reexecution() {
    let files = Indexed::new();
    let path = files.0.join("rows.csv");
    let content = records(ROWS);
    fs::write(&path, &content).unwrap();
    let prepared = suggested(&path, "id", 128 << 20);
    let token = CancellationToken::default();
    let pool = prepared.session.shared_memory_pool();
    let before = pool.snapshot().reserved_bytes;
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("cancel"), "{error}");
    assert!(pool.snapshot().reserved_bytes + ROWS as u64 * 8 < before);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_data_read_bytes,
        content.len() as u64
    );
    assert!(
        json_rows(&result)
            .iter()
            .enumerate()
            .all(|(i, row)| row["id"] == i)
    );
}

#[test]
fn delimited_ranges_decline_mismatched_projection_pressure_and_changed_generation() {
    let files = Indexed::new();
    let path = files.0.join("rows.csv");
    let content = records(ROWS);
    fs::write(&path, &content).unwrap();
    for (field, grant) in [("tag", 128 << 20), ("id", 15 << 20)] {
        let prepared = suggested(&path, field, grant);
        let execution = prepared
            .for_each_batch(&CancellationToken::default(), |_, _| Ok(()))
            .unwrap();
        assert_eq!(
            execution.input.unwrap().columnar_data_read_bytes,
            content.len() as u64
        );
    }
    let prepared = suggested(&path, "id", 128 << 20);
    fs::write(&path, b"id,tag\n1,new\n").unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}

#[test]
fn delimited_ranges_are_exact_under_read_ahead_quotes_blank_lines_and_crlf() {
    let files = Indexed::new();
    let path = files.0.join("rows.csv");
    let content = records(ROWS);
    fs::write(&path, &content).unwrap();
    let token = CancellationToken::default();
    for lanes in [1, 2] {
        let prepared = prepare(&path, lanes, None);
        let idle = prepared.snapshot().memory.reserved_bytes;
        let result = prepared.collect_jsonl(&token).unwrap();
        assert!(result.execution.native_io_certificate.is_certified());
        let output = json_rows(&result);
        assert_eq!(output.len(), ROWS);
        assert!(output.iter().enumerate().all(|(i, row)| row["id"] == i));
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(
            report.columnar_schema_discovery_read_bytes,
            content.len() as u64
        );
        assert_eq!(report.columnar_data_read_bytes, content.len() as u64);
        assert_eq!(report.columnar_metadata_read_bytes, 0);
        assert_eq!(report.columnar_fingerprint_read_bytes, 0);
        assert_eq!(report.parallel_range_tasks, if lanes == 2 { 4 } else { 0 });
        if lanes == 2 {
            assert_eq!(report.columnar_row_groups_read, 5);
            assert_eq!(report.columnar_row_groups_total, 5);
        }
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, idle);
    }
}

#[test]
fn discovered_population_is_independent_of_text_offsets() {
    let files = Indexed::new();
    let path = files.0.join("rows.csv");
    for count in [3_151, ROWS] {
        fs::write(&path, records(count)).unwrap();
        let prepared = prepare(&path, 2, None);
        let held = prepared.batch_sources[0].local.as_ref().unwrap();
        assert_eq!(held.bound_extent(), Some(count as u64));
        assert_eq!(held.complete_output_rows(), Some(count));
        assert!(!held.has_bound_regions());
        let pool = prepared.session.shared_memory_pool();
        let before = pool.snapshot().reserved_bytes;
        let mut bytes = 0;
        prepared
            .session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let indexed = held.independent_read(context, &mut bytes, |_, _| true)?;
                assert_eq!(indexed.is_some(), count == ROWS);
                if let Some(read) = indexed {
                    assert_eq!(read.source.complete_output_rows(), Some(count));
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(bytes, 0);
        assert_eq!(pool.snapshot().reserved_bytes, before);
        super::credit_window_file_tests::verify_held_rows(&prepared, count);
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);

        let limited = prepare(&path, 2, Some(3000));
        assert!(
            limited
                .output_credit_window(OutputConsumer::TEST_FIFO)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn delimited_ranges_hold_one_generation_and_release_on_cancellation() {
    let files = Indexed::new();
    let path = files.0.join("rows.csv");
    fs::write(&path, records(ROWS)).unwrap();
    let prepared = prepare(&path, 2, None);
    let token = CancellationToken::default();
    let idle = prepared.snapshot().memory.reserved_bytes;
    let source = prepared.batch_sources[0].local.as_ref().unwrap();
    prepared
        .session
        .with_native_execution_context(&token, |context| {
            let mut bytes = u64::MAX;
            assert!(
                source
                    .independent_read(context, &mut bytes, |_, _| false)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            let admitted = source
                .independent_read(context, &mut bytes, |_, _| true)?
                .unwrap();
            let mut reader =
                admitted
                    .source
                    .open_row_group_range(1..4, None, false, true, context)?;
            let mut next = 8192;
            while let Some((batch, start)) =
                reader.next_native_located(&prepared.session, context)?
            {
                assert_eq!(start, next);
                next += batch.row_count() as u64;
            }
            assert_eq!(next, 4 * 8192);
            assert_eq!(reader.report()?.row_groups_read, 3);
            Ok(())
        })
        .unwrap();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("cancel"), "{error}");
    assert_eq!(prepared.snapshot().memory.reserved_bytes, idle);
    let replacement = files.0.join("other");
    fs::copy(&path, &replacement).unwrap();
    fs::rename(replacement, &path).unwrap();
    let error = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("generation") || error.contains("source changed"),
        "{error}"
    );
    assert_eq!(prepared.snapshot().memory.reserved_bytes, idle);
}

#[test]
fn delimited_ranges_decline_prefixes_and_compressed_members() {
    let token = CancellationToken::default();
    let content = records(ROWS);
    for (extension, limit) in [("csv", Some(7)), ("csv.gz", None), ("csv.zst", None)] {
        let files = Indexed::new();
        let path = files.0.join(format!("rows.{extension}"));
        let data = match extension {
            "csv.gz" => {
                let mut writer =
                    flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
                writer.write_all(content.as_bytes()).unwrap();
                writer.finish().unwrap()
            }
            "csv.zst" => zstd::stream::encode_all(content.as_bytes(), 1).unwrap(),
            _ => content.as_bytes().to_vec(),
        };
        fs::write(&path, &data).unwrap();
        let result = prepare(&path, 2, limit).collect_jsonl(&token).unwrap();
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.parallel_range_tasks, 0);
        assert_eq!(
            report.columnar_schema_discovery_read_bytes,
            data.len() as u64
        );
        assert_eq!(json_rows(&result).len(), limit.unwrap_or(ROWS));
        if limit.is_some() {
            assert!(report.columnar_data_read_bytes < data.len() as u64);
        } else {
            assert_eq!(report.columnar_data_read_bytes, data.len() as u64);
        }
    }
}
