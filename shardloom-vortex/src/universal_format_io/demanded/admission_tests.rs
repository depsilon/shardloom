//! One physical inventory across inspection, query and full-source preparation.

use super::*;
use crate::universal_format_io::text_stream::{
    TextDiscovery, TextFraming, TextRecords, TextSource,
};

fn csv_ids(mut discovery: TextDiscovery) -> Result<Arc<TextSource>> {
    assert_eq!(discovery.header()?.value(), b"id");
    let records = TextRecords::Positional(Arc::new(|raw, _, _| {
        Ok(vec![ScalarValue::Int64(raw.parse().unwrap())])
    }));
    discovery.admit(records, None, None, &["id".to_string()], None)
}

#[cfg(feature = "vortex-write")]
fn write_publication_source(path: &Path, input: &str) {
    match input {
        "csv" | "tsv" => fs::write(path, b"id\n-7\n9\n").unwrap(),
        "stream" => {
            let batch = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int64Array::from(vec![-7, 9])) as arrow_array::ArrayRef,
            )])
            .unwrap();
            let mut writer = arrow_ipc::writer::StreamWriter::try_new(
                fs::File::create(path).unwrap(),
                &batch.schema(),
            )
            .unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        _ => Fixture::write(
            path,
            input,
            &["id".into(), "value".into()],
            &int_rows(-7, 9),
        ),
    }
}

/// Complete ingestion keeps the original physical generation through the
/// separate publication call, including a stream whose reader already ended.
#[cfg(feature = "vortex-write")]
#[test]
fn complete_ingest_receipt_rejects_replaced_inputs_and_cancelled_publication() {
    use crate::{
        VortexPreparedOlapStateWriteRequest, VortexPreparedStateColumnarStreamWriteRequest,
        write_flat_columnar_vortex_prepared_state_streaming_with_receipt,
        write_vortex_prepared_olap_state_bundle_with_receipt,
    };
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources, FloatPolicy};

    for input in [
        "parquet",
        "orc",
        "avro",
        "arrow-ipc",
        "stream",
        "csv",
        "tsv",
    ] {
        let fixture = Fixture::new();
        let path = fixture.0.join(input);
        let format = if input == "stream" {
            "arrow-ipc"
        } else {
            input
        };
        write_publication_source(&path, input);
        let pool = LiveMemoryPool::new(64 << 20).unwrap();
        for state in ["replaced", "cancelled", "fresh"] {
            let token = CancellationToken::default();
            let local = if matches!(input, "csv" | "tsv") {
                LocalColumnarSource::admit_text_discovery(
                    &path, format, true, &pool, &token, csv_ids,
                )
            } else {
                LocalColumnarSource::admit_complete(&path, format, true, &pool, &token)
            }
            .unwrap();
            let source = local
                .complete_ingest_stream_with_parallelism(None, 2, &pool, &token)
                .unwrap();
            let identity = Arc::downgrade(&source.source_identities[0]);
            let target = fixture.0.join(format!("{state}.vortex"));
            let resources =
                ExecutionResources::from_bytes(64 << 20, 2, ExecutionResourceOrigin::ExecutionCall)
                    .unwrap();
            let request =
                VortexPreparedStateColumnarStreamWriteRequest::new(&target, source, resources)
                    .shared_native_memory_pool(pool.clone());
            let (report, receipt) =
                write_flat_columnar_vortex_prepared_state_streaming_with_receipt(
                    request,
                    &token,
                    FloatPolicy::Strict,
                )
                .unwrap();
            assert_eq!(report.reopen_row_count, 2);
            let publication = VortexPreparedOlapStateWriteRequest::new_local(
                "test-source",
                "sha256:source-state",
                format,
                &local.content_fingerprints()[0],
                local.source_byte_size().unwrap(),
                "sha256:schema",
                2,
                &target,
                &target,
            )
            .unwrap();
            drop(local);
            assert!(identity.upgrade().is_some(), "{input} lost the generation");
            if state == "replaced" {
                let copy = fixture.0.join("same-bytes");
                fs::copy(&path, &copy).unwrap();
                fs::rename(copy, &path).unwrap();
            } else if state == "cancelled" {
                token.cancel();
            }
            let result =
                write_vortex_prepared_olap_state_bundle_with_receipt(publication, receipt.unwrap());
            if state == "fresh" {
                let ready = result.unwrap();
                assert_eq!(ready.status, "prepared_olap_state_ready");
                assert_eq!(ready.prepared_artifact_digest, report.artifact_digest);
                assert_eq!(ready.artifact_fingerprint_payload_bytes_read, Some(0));
                assert!(!ready.fallback_attempted && !ready.external_engine_invoked);
            } else {
                let error = result.unwrap_err().to_string();
                let reason = if state == "cancelled" {
                    "cancel"
                } else {
                    "prepared source changed"
                };
                assert!(error.contains(reason), "{input} {state}: {error}");
            }
            assert!(identity.upgrade().is_none(), "{input} {state}");
            assert_eq!(pool.snapshot().reserved_bytes, 0, "{input} {state}");
        }
    }
}

#[test]
fn text_inventory_accounts_each_stage_and_replays_on_the_same_generation() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    let token = CancellationToken::default();
    let first = b"id\n1\n2\n";
    let second = b"id\n3\n";
    fs::write(fixture.0.join("a.csv"), first).unwrap();
    fs::write(fixture.0.join("b.csv"), second).unwrap();
    let bytes = (first.len() + second.len()) as u64;
    for fingerprint in [false, true] {
        {
            let source = LocalColumnarSource::admit_text_discovery(
                &fixture.0,
                "csv",
                fingerprint,
                memory,
                &token,
                csv_ids,
            )
            .unwrap();
            assert_eq!(source.inventory().count(), 2);
            assert_eq!(source.schema_discovery_read_bytes, bytes);
            assert_eq!(source.metadata_read_bytes, 0);
            assert_eq!(source.fingerprint_read_bytes, 0);
            assert_eq!(
                source.content_fingerprints().len(),
                if fingerprint { 2 } else { 0 }
            );
            let complete = read_all(&source, memory);
            let mut ids = Vec::new();
            for batch in &complete {
                ids.extend_from_slice(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .values(),
                );
            }
            assert_eq!(ids, [1, 2, 3]);
            let private = source
                .complete_ingest_stream_with_parallelism(None, 4, memory, &token)
                .unwrap();
            assert_eq!(
                private.ingest_executor_kind,
                "sequential_generation_held_local_dataset"
            );
            assert_eq!(private.row_count_hint, Some(3));
            assert_eq!(
                private.source_stream_unit_hint_kind,
                "width_bounded_text_record_batches"
            );
            let (metadata, policy, mut reader) = private.into_parts();
            for original in &complete {
                let batch = reader.next().unwrap().unwrap();
                assert_eq!(&*batch, original);
                assert!(!matches!(
                    batch.ownership(memory, policy),
                    crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::Leased(_)
                ));
            }
            assert!(reader.next().is_none());
            drop((metadata, reader));
            let prepared = source
                .prepare(&SourceDemand::default(), &session, &token)
                .unwrap();
            let metrics = Arc::new(LocalReadMetrics::default());
            session
                .with_native_execution_context(&token, |context| {
                    let mut reader = generic::Reader::new();
                    let mut seen = 0;
                    while let Some((batch, start)) = reader.next(&prepared, &metrics, context)? {
                        assert_eq!(start, seen);
                        seen += batch.num_rows() as u64;
                    }
                    assert_eq!(seen, 3);
                    let report = reader.report(&prepared, &metrics)?;
                    assert_eq!(report.data_read_bytes, bytes);
                    assert_eq!(report.metadata_read_bytes, 0);
                    assert_eq!(report.schema_discovery_read_bytes, bytes);
                    assert_eq!(report.fingerprint_read_bytes, source.fingerprint_read_bytes);
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(memory.snapshot().reserved_bytes, idle);
    }
}

#[test]
fn text_replay_splits_reads_at_the_shared_serving_limit() {
    let fixture = Fixture::new();
    let path = fixture.0.join("values.csv");
    let raw = format!("id\n{}", "987654321\n".repeat(12_000));
    fs::write(&path, &raw).unwrap();
    let session = ResidentVortexSession::with_serving_policy(
        32 << 20,
        1,
        crate::resident_session::ResidentServingPolicy {
            max_io_bytes: 8192,
            max_io_requests: 2,
            ..Default::default()
        },
    )
    .unwrap();
    let pool = session.shared_memory_pool();
    let idle = pool.snapshot().reserved_bytes;
    let token = CancellationToken::default();
    let source =
        LocalColumnarSource::admit_text_discovery(&path, "csv", false, &pool, &token, csv_ids)
            .unwrap();
    let prepared = source
        .prepare(&SourceDemand::default(), &session, &token)
        .unwrap();
    let metrics = Arc::new(LocalReadMetrics::default());
    let ranges = metrics.completed_ranges.get_or_init(Default::default);
    session
        .with_native_execution_context(&token, |context| {
            let mut reader = generic::Reader::new();
            let mut rows = 0;
            while let Some((batch, start)) = reader.next(&prepared, &metrics, context)? {
                assert_eq!(start, rows);
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert!(values.values().iter().all(|&id| id == 987_654_321));
                rows += batch.num_rows() as u64;
            }
            assert_eq!(rows, 12_000);
            assert_eq!(
                reader.report(&prepared, &metrics)?.data_read_bytes,
                raw.len() as u64
            );
            Ok(())
        })
        .unwrap();
    // A provider asking for one exact region gets the whole region, even
    // though its physical reads must honor the same smaller envelope.
    let fixed = Arc::new(LocalReadMetrics::default());
    session
        .with_native_execution_context(&token, |context| {
            let identity = Arc::clone(source.inventory().next().unwrap().1);
            let input = context.local_source_reader(identity, Arc::clone(&fixed))?;
            let bytes = input.bytes(3, 9000)?;
            assert_eq!(bytes.as_ref(), &raw.as_bytes()[3..9003]);
            assert_eq!(fixed.requests.load(Ordering::Relaxed), 3);
            assert_eq!(fixed.bytes.load(Ordering::Relaxed), 9000);
            assert!(input.bytes(raw.len() as u64 - 1, 2).is_err());
            assert_eq!(fixed.requests.load(Ordering::Relaxed), 3);
            Ok(())
        })
        .unwrap();
    let io = session.io_snapshot().unwrap();
    assert_eq!(io.peak_bytes, 4096);
    assert_eq!(
        (io.rejected_requests, io.active_bytes, io.active_requests),
        (0, 0, 0)
    );
    let mut next = 0;
    for &(start, len) in ranges.lock().unwrap().iter() {
        assert_eq!(start, next);
        assert!(len <= 4096);
        next += len;
    }
    assert_eq!(next, raw.len() as u64);
    drop((prepared, source));
    assert_eq!(pool.snapshot().reserved_bytes, idle);
}

#[test]
fn digest_scan_returns_credits_on_cancellation_and_on_late_replacement() {
    let fixture = Fixture::new();
    let path = fixture.0.join("raw");
    let bytes = vec![0x3a; 150_000];
    let memory = LiveMemoryPool::new(64 << 10).unwrap();
    for cancel in [false, true] {
        fs::write(&path, &bytes).unwrap();
        let token = CancellationToken::default();
        let identity = Arc::new(crate::source_identity::SourceIdentity::capture(&path).unwrap());
        let reader = OwnedLocalRead::metadata(identity, &memory, &token).unwrap();
        let idle = memory.snapshot().reserved_bytes;
        let mut seen = 0;
        let error = reader
            .visit_bytes(|chunk| {
                assert!((1..=bytes.len() - seen).contains(&chunk.len()));
                assert_eq!(chunk, &bytes[seen..seen + chunk.len()]);
                seen += chunk.len();
                if cancel {
                    token.cancel();
                } else if seen == bytes.len() {
                    fs::write(&path, b"changed").unwrap();
                }
            })
            .unwrap_err();
        if cancel {
            assert_eq!(error, token.check().unwrap_err());
            assert!(seen < bytes.len());
        } else {
            assert!(error.to_string().contains("changed"), "{error}");
            assert_eq!(seen, bytes.len());
        }
        assert_eq!(memory.snapshot().reserved_bytes, idle);
        drop(reader);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn text_inventory_fingerprints_large_sources_under_the_discovery_grant() {
    let fixture = Fixture::new();
    let path = fixture.0.join("values.csv");
    let raw = format!("id\n{}", "987654321\n".repeat(80_000));
    fs::write(&path, &raw).unwrap();
    // The file is larger than the complete grant. A second full-file
    // fingerprint allocation would be denied even after dropping discovery.
    let memory = LiveMemoryPool::new(512 << 10).unwrap();
    let token = CancellationToken::default();
    let source =
        LocalColumnarSource::admit_text_discovery(&path, "csv", true, &memory, &token, csv_ids)
            .unwrap();
    let digest = raw.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
    });
    assert_eq!(
        source.content_fingerprints(),
        [format!("fnv64:{digest:016x}")]
    );
    assert_eq!(source.schema_discovery_read_bytes, raw.len() as u64);
    assert_eq!(source.fingerprint_read_bytes, 0);
    drop(source);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let held = memory.reserve((512 - 64) << 10).unwrap();
    let error =
        LocalColumnarSource::admit_text_discovery(&path, "csv", true, &memory, &token, |_| {
            unreachable!("no grant for the reader")
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("reservation denied"), "{error}");
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let error = LocalColumnarSource::admit_text_discovery(
        &path,
        "csv",
        true,
        &memory,
        &token,
        |discovery| {
            token.cancel();
            csv_ids(discovery)
        },
    )
    .err()
    .unwrap();
    assert!(
        error.to_string().to_lowercase().contains("cancel"),
        "{error}"
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn text_inventory_refuses_replaced_readers_paths_and_grants() {
    let fixture = Fixture::new();
    let memory = LiveMemoryPool::new(64 << 20).unwrap();
    let foreign = LiveMemoryPool::new(64 << 20).unwrap();
    let token = CancellationToken::default();
    let first = fixture.0.join("a.csv");
    let other = fixture.0.join("b.csv");
    fs::write(&first, b"id\n1\n").unwrap();
    fs::write(&other, b"id\n2\n").unwrap();
    for (path, pool, message) in [
        (&first, &foreign, "different memory owner"),
        (&other, &memory, "different source generation"),
    ] {
        let error = LocalColumnarSource::admit_text_with(
            &first,
            "csv",
            false,
            &memory,
            &token,
            &|_, _, token| csv_ids(TextDiscovery::open(path, TextFraming::Csv, pool, token)?),
        )
        .err()
        .unwrap();
        assert!(error.to_string().contains(message), "{error}");
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        assert_eq!(foreign.snapshot().reserved_bytes, 0);
    }
    // Even the same pathname with a separate descriptor cannot stand in for
    // a supplied discovery cursor or replace the grant that owns its reads.
    let error =
        LocalColumnarSource::admit_text_discovery(&first, "csv", false, &memory, &token, |_| {
            csv_ids(TextDiscovery::open(
                &first,
                TextFraming::Csv,
                &memory,
                &token,
            )?)
        })
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("replaced its admitted reader"),
        "{error}"
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let error =
        LocalColumnarSource::admit_text_discovery(&first, "csv", true, &memory, &token, |input| {
            let source = csv_ids(input)?;
            fs::rename(&other, &first).unwrap();
            Ok(source)
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("changed"), "{error}");
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn schema_inspection_and_queries_share_collection_membership_and_admission() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    for format in ["parquet", "arrow-ipc", "orc"] {
        let root = fixture.0.join(format);
        let first = root.join(format!("a.{format}"));
        let second = root.join(format!("b.{format}"));
        let columns = ["id".to_owned(), "value".to_owned()];
        for path in [&first, &second] {
            Fixture::write(path, format, &columns, &int_rows(1, 2));
        }
        fs::write(root.join("_SUCCESS"), b"").unwrap();
        let glob = root.join(format!("*.{format}"));
        let inspect = |path: &Path| {
            crate::universal_format_io::inspect_local_columnar_schema(
                path, format, &session, &token,
            )
        };
        for path in [&root, &glob] {
            let expected = LocalColumnarSource::admit(path, format, memory, &token).unwrap();
            assert_eq!(expected.inventory().count(), 2);
            let got = inspect(path).unwrap();
            assert_eq!(got.value(), &expected.schema(), "{format}");
            drop(expected);
            assert_eq!(
                memory.snapshot().reserved_bytes,
                idle + got.reserved_bytes()
            );
        }
        let one_field = vec![vec![("id".into(), ScalarValue::Int64(42))]];
        Fixture::write(&second, format, &columns[..1], &one_field);
        for path in [&root, &glob] {
            assert!(LocalColumnarSource::admit(path, format, memory, &token).is_err());
            assert!(inspect(path).is_err(), "{format}");
        }
        assert_eq!(memory.snapshot().reserved_bytes, idle);
    }
}

#[test]
fn inspection_uses_manifest_schema_and_hive_keys_and_rejects_a_damaged_part() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    let manifest = fixture.0.join("source.manifest");
    let files = ["region=us/one.parquet", "region=eu/two.parquet"];
    let first = fixture.0.join(files[0]);
    let columns = ["id".to_owned(), "value".to_owned()];
    Fixture::write(&first, "parquet", &columns, &int_rows(1, 2));
    Fixture::write(
        &fixture.0.join(files[1]),
        "parquet",
        &columns[..1],
        &[vec![("id".into(), ScalarValue::Int64(3))]],
    );
    Fixture::manifest(&manifest, "parquet", &files, "union_by_name", "hive");
    let inspect = || {
        crate::universal_format_io::inspect_local_columnar_schema(
            &manifest, "parquet", &session, &token,
        )
    };
    {
        let admitted = LocalColumnarSource::admit(&manifest, "parquet", memory, &token).unwrap();
        let schema = inspect().unwrap();
        assert_eq!(schema.value(), &admitted.schema());
        assert!(
            schema
                .value()
                .field_with_name("value")
                .unwrap()
                .is_nullable()
        );
        assert!(schema.value().field_with_name("region").is_ok());
    }
    fs::write(first, b"PAR1bad footer").unwrap();
    assert!(inspect().is_err());
    assert_eq!(memory.snapshot().reserved_bytes, idle);
}

#[test]
fn query_and_complete_admission_count_each_footer_byte_once() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    for (format, header, trailer) in [("parquet", 4, 8), ("arrow-ipc", 6, 10)] {
        let path = fixture.0.join(format!("source.{format}"));
        Fixture::write(
            &path,
            format,
            &["id".into(), "value".into()],
            &int_rows(1, 2),
        );
        let bytes = fs::read(&path).unwrap();
        let start = bytes.len() - trailer;
        let footer = u32::from_le_bytes(bytes[start..start + 4].try_into().unwrap());
        let expected = u64::from(footer) + (header + trailer) as u64;
        {
            let query = LocalColumnarSource::admit_with_content_fingerprint(
                &path, format, true, memory, &token,
            )
            .unwrap();
            let complete =
                LocalColumnarSource::admit_complete(&path, format, true, memory, &token).unwrap();
            let inspected = crate::universal_format_io::inspect_local_columnar_schema(
                &path, format, &session, &token,
            )
            .unwrap();
            assert_eq!(query.schema().as_ref(), inspected.value().as_ref());
            assert!(inspected.reserved_bytes() > 0);
            assert_eq!(
                query.content_fingerprints(),
                complete.content_fingerprints()
            );
            for admitted in [&query, &complete] {
                assert_eq!(admitted.inventory().count(), 1);
                assert_eq!(admitted.fingerprint_read_bytes, bytes.len() as u64);
                assert_eq!(admitted.content_fingerprints().len(), 1);
                assert_eq!(admitted.metadata_read_bytes, expected, "{format}");
            }
            if format == "parquet" {
                assert!(query.complete_stream(None, memory, &token).is_err());
                assert_eq!(query.row_groups_total, complete.row_groups_total);
            }
            assert_eq!(
                read_all(&complete, memory)
                    .iter()
                    .map(RecordBatch::num_rows)
                    .sum::<usize>(),
                2
            );
        }
        assert_eq!(memory.snapshot().reserved_bytes, idle, "{format}");
    }
}

#[test]
fn inspect_many_parquet_parts_releases_each_footer_before_the_next() {
    use parquet::{arrow::ArrowWriter, file::properties::WriterProperties};
    let root = Fixture::new();
    let path = root.0.join("a.parquet");
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from_iter_values(0..256)) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1))
        .build();
    let mut writer = ArrowWriter::try_new(
        fs::File::create(&path).unwrap(),
        batch.schema(),
        Some(props),
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let inspect = |entry: &Path| {
        crate::universal_format_io::inspect_local_columnar_schema(
            entry, "parquet", &session, &token,
        )
    };
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    drop(inspect(&path).unwrap());
    let one = memory.snapshot().peak_reserved_bytes;
    for index in 0..15 {
        fs::copy(&path, root.0.join(format!("extra-{index}.parquet"))).unwrap();
    }
    // One footer, with room for the additional identities, paths and schema.
    let held = memory
        .reserve(memory.snapshot().limit_bytes - one - (1 << 20))
        .unwrap();
    let grant = memory.snapshot().reserved_bytes;
    let result = inspect(&root.0).unwrap();
    assert_eq!(result.value().fields(), batch.schema().fields());
    assert_eq!(
        memory.snapshot().reserved_bytes,
        grant + result.reserved_bytes()
    );
    drop(result);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, idle);
}

#[test]
fn all_parquet_admissions_refuse_bad_framing_and_release_their_owners() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    let path = fixture.0.join("part.parquet");
    Fixture::write(
        &path,
        "parquet",
        &["id".into(), "value".into()],
        &int_rows(3, 4),
    );
    let clean = fs::read(&path).unwrap();
    let manifest = fixture.0.join("parts.manifest");
    Fixture::manifest(
        &manifest,
        "parquet",
        &["part.parquet"],
        "union_by_name",
        "none",
    );
    for offset in [0, clean.len() - 1] {
        let mut bad = clean.clone();
        bad[offset] = 0;
        fs::write(&path, bad).unwrap();
        for target in [&path, &manifest] {
            assert!(LocalColumnarSource::admit(target, "parquet", memory, &token).is_err());
            assert!(
                LocalColumnarSource::admit_complete(target, "parquet", false, memory, &token)
                    .is_err()
            );
        }
        assert!(
            crate::universal_format_io::inspect_local_columnar_schema(
                &path, "parquet", &session, &token,
            )
            .is_err()
        );
        assert_eq!(memory.snapshot().reserved_bytes, idle);
    }
    fs::write(&path, clean).unwrap();
    for target in [&path, &manifest] {
        LocalColumnarSource::admit(target, "parquet", memory, &token).unwrap();
        LocalColumnarSource::admit_complete(target, "parquet", false, memory, &token).unwrap();
    }
    assert_eq!(memory.snapshot().reserved_bytes, idle);
}

#[test]
fn only_direct_schema_reads_apply_the_fixed_parquet_footer_limit() {
    use std::io::Write as _;

    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    let path = fixture.0.join("part.parquet");
    let manifest = fixture.0.join("parts.manifest");
    Fixture::manifest(
        &manifest,
        "parquet",
        &["part.parquet"],
        "union_by_name",
        "none",
    );
    // Only framing is needed. The provider must deny the allocation before
    // reading this sparse range or interpreting its contents.
    let length = u32::try_from(crate::universal_format_io::metadata::MAX_FOOTER_BYTES + 1).unwrap();
    {
        use std::io::{Seek as _, SeekFrom};
        let mut output = fs::File::create(&path).unwrap();
        output.write_all(b"PAR1").unwrap();
        output.seek(SeekFrom::Current(i64::from(length))).unwrap();
        output.write_all(&length.to_le_bytes()).unwrap();
        output.write_all(b"PAR1").unwrap();
    }
    let direct = LocalColumnarSource::admit(&path, "parquet", memory, &token);
    let inspect = crate::universal_format_io::inspect_local_columnar_schema(
        &path, "parquet", &session, &token,
    );
    let inspect_mapped = crate::universal_format_io::inspect_local_columnar_schema(
        &manifest, "parquet", &session, &token,
    );
    for error in [
        direct.err().unwrap(),
        inspect.err().unwrap(),
        inspect_mapped.err().unwrap(),
    ] {
        assert!(error.to_string().contains("exceeds admission"), "{error}");
    }
    let mapped = LocalColumnarSource::admit(&manifest, "parquet", memory, &token);
    let prepare = LocalColumnarSource::admit_complete(&path, "parquet", false, memory, &token);
    for error in [mapped.err().unwrap(), prepare.err().unwrap()] {
        assert!(
            error.to_string().contains("memory reservation denied"),
            "{error}"
        );
    }
    assert_eq!(memory.snapshot().reserved_bytes, idle);
}

#[test]
fn file_inspection_rejects_bad_ipc_framing_and_refunds_both_providers() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory();
    let idle = memory.snapshot().reserved_bytes;
    for format in ["parquet", "arrow-ipc"] {
        let path = fixture.0.join(format!("source.{format}"));
        Fixture::write(
            &path,
            format,
            &["id".into(), "value".into()],
            &int_rows(1, 2),
        );
        let inspect = |token: &CancellationToken| {
            crate::universal_format_io::inspect_local_columnar_schema(
                &path, format, &session, token,
            )
        };
        assert!(inspect(&cancelled).is_err());
        let remaining = memory.snapshot().limit_bytes - idle;
        let pressure = memory.reserve(remaining - 4096).unwrap();
        assert!(inspect(&token).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, idle + remaining - 4096);
        drop(pressure);

        let bytes = fs::read(&path).unwrap();
        for offset in [0, bytes.len() - 1] {
            let mut bad = bytes.clone();
            bad[offset] = 0;
            fs::write(&path, bad).unwrap();
            assert!(inspect(&token).is_err(), "{format}, offset {offset}");
            assert_eq!(memory.snapshot().reserved_bytes, idle);
        }
        fs::write(&path, bytes).unwrap();
        let schema = inspect(&token).unwrap();
        assert_eq!(schema.value().fields().len(), 2);
        assert_eq!(
            memory.snapshot().reserved_bytes,
            idle + schema.reserved_bytes()
        );
        drop(schema);
        assert_eq!(memory.snapshot().reserved_bytes, idle);
    }
}

#[test]
fn parquet_reserves_before_a_group_read_and_releases_with_the_decoder() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let path = fixture.0.join("source.parquet");
    Fixture::write(
        &path,
        "parquet",
        &["id".into(), "value".into()],
        &int_rows(4, 5),
    );
    let source = LocalColumnarSource::admit(&path, "parquet", &memory, &token).unwrap();
    let file = source.parquet_file(0);
    let input = OwnedLocalRead::metadata(Arc::clone(file.identity), &memory, &token).unwrap();
    let group = SourceGroup {
        file: 0,
        index: 0,
        first_row: 8,
        rows: 2,
    };
    let active = memory.snapshot();
    let calls = std::cell::Cell::new(0);
    let open = || {
        parquet_reader::Rows::for_limit(Some(9), 8).open(
            file.metadata,
            group,
            &[0],
            2,
            &memory,
            |_, mask| {
                calls.set(calls.get() + 1);
                assert!(mask.leaf_included(0) && !mask.leaf_included(1));
                assert!(memory.snapshot().reserved_bytes > active.reserved_bytes);
                Ok(input.clone())
            },
        )
    };
    let pressure = memory
        .reserve(active.limit_bytes - active.reserved_bytes)
        .unwrap();
    assert!(open().is_err());
    assert_eq!(calls.get(), 0);
    drop(pressure);
    {
        let (mut reader, expected, cursor) = open().unwrap();
        assert_eq!(calls.get(), 1);
        assert_eq!(expected, 1);
        assert!(cursor.is_none());
        let batch = reader.batches.next().unwrap().unwrap();
        assert_eq!((batch.num_columns(), batch.num_rows()), (1, 1));
        assert_eq!(batch.schema().field(0).name(), "id");
        assert!(reader.batches.next().is_none());
    }
    assert_eq!(memory.snapshot().reserved_bytes, active.reserved_bytes);
}

#[test]
fn unchanged_preparation_layout_keeps_the_existing_parquet_schema_and_grant() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let path = fixture.0.join("numbers.parquet");
    let rows = [4, 5].map(|n| vec![("id".into(), ScalarValue::Int64(n))]);
    Fixture::write(&path, "parquet", &["id".into()], &rows);
    for hint in [
        None,
        Some(crate::universal_format_io::PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD),
    ] {
        let admitted = super::super::generic::admit(
            &path,
            "parquet",
            false,
            &memory,
            &token,
            super::super::generic::Admission::Preparation,
        )
        .unwrap();
        let schema = Arc::clone(&admitted.files[0].schema);
        let before = memory.snapshot().reserved_bytes;
        let prepared = super::super::generic::preparation_layout_with_row_count_hint(
            admitted, hint, &memory, &token,
        )
        .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, before);
        assert!(Arc::ptr_eq(&schema, &prepared.files[0].schema));
        assert!(Arc::ptr_eq(&schema, &prepared.schema()));
        drop((schema, prepared));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn only_physical_parquet_can_realize_columns_from_the_held_inventory() {
    let fixture = Fixture::new();
    let token = CancellationToken::default();
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.memory();
    let path = fixture.0.join("part.parquet");
    Fixture::write(
        &path,
        "parquet",
        &["id".into(), "value".into()],
        &int_rows(3, 4),
    );
    let manifest = fixture.0.join("parts.manifest");
    Fixture::manifest(
        &manifest,
        "parquet",
        &["part.parquet"],
        "union_by_name",
        "none",
    );
    let plain = LocalColumnarSource::admit(&path, "parquet", memory, &token).unwrap();
    let mapped = LocalColumnarSource::admit(&manifest, "parquet", memory, &token).unwrap();
    let prepared =
        LocalColumnarSource::admit_complete(&path, "parquet", false, memory, &token).unwrap();
    let columns = [shardloom_core::ColumnRef::new("id").unwrap()];
    let query = plain
        .realize_native_columns(&session, &columns, &token)
        .unwrap();
    assert_eq!(query.files, 1);
    for other in [mapped, prepared] {
        assert_eq!(other.inventory().count(), 1);
        assert_eq!(other.row_groups_total, plain.row_groups_total);
        let result = other.realize_native_columns(&session, &columns, &token);
        assert!(
            matches!(result, Err(error) if error.to_string().contains("requires one local Parquet file"))
        );
    }
}

#[test]
fn completed_and_empty_reads_record_the_same_selection_only_once() {
    use shardloom_core::{
        ColumnRef, ComparisonOp, StatValue, native_io_decisions::NativeIoCapability,
    };

    let fixture = Fixture::new();
    let token = CancellationToken::default();
    for format in ["parquet", "arrow-ipc"] {
        let path = fixture.0.join(format!("source.{format}"));
        Fixture::write(
            &path,
            format,
            &["id".into(), "value".into()],
            &int_rows(3, 4),
        );
        let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let source = LocalColumnarSource::admit(&path, format, &memory, &token).unwrap();
        let prepared = source
            .prepare(
                &SourceDemand {
                    predicates: vec![Some(PredicateExpr::Compare {
                        column: ColumnRef::new("id").unwrap(),
                        op: ComparisonOp::Eq,
                        value: StatValue::Int64(3),
                    })],
                    ..Default::default()
                },
                &session,
                &token,
            )
            .unwrap();
        for empty in [false, true] {
            for record in [false, true] {
                session
                    .with_native_execution_context(&token, |ctx| {
                        let mut reader = prepared.open_row_group_range(
                            0..prepared.row_groups.len(),
                            None,
                            empty,
                            record,
                            ctx,
                        )?;
                        let capability = NativeIoCapability::RegionExclusion;
                        assert!(ctx.capability_decisions()?.get(capability).is_none());
                        if !empty {
                            assert!(reader.next_native(&session, ctx)?.is_some());
                            assert!(ctx.capability_decisions()?.get(capability).is_none());
                        }
                        while reader.next_native(&session, ctx)?.is_some() {}
                        let decisions = ctx.capability_decisions()?;
                        assert_eq!(
                            decisions.get(capability).map(|r| r.considered),
                            record.then_some(1)
                        );
                        assert!(reader.next_native(&session, ctx)?.is_none());
                        assert_eq!(ctx.capability_decisions()?, decisions);
                        let report = reader.report()?;
                        if empty {
                            assert_eq!(report.data_read_bytes, 0);
                            assert_eq!(report.rows_decoded, 0);
                        }
                        Ok(())
                    })
                    .unwrap();
            }
        }
        drop((prepared, source, session));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
