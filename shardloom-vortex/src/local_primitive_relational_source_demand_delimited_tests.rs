//! Discovery is the only source of complete delimited record boundaries.
use super::indexed::Indexed;
use super::*;
use crate::universal_format_io::text_stream::{TextDiscovery, TextRecords, TextSource};

const ROWS: usize = 4 * 8192 + 9;

fn discover(mut input: TextDiscovery) -> shardloom_core::Result<Arc<TextSource>> {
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
    input.admit(decoder, None, None, &["id".into(), "tag".into()], None)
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
