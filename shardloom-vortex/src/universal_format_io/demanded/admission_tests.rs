//! One physical inventory across inspection, query and full-source preparation.

use super::*;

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
    for error in [direct.err().unwrap(), inspect.err().unwrap()] {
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
