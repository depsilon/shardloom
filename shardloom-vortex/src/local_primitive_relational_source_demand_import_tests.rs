//! Direct imports must leave column addresses usable by the next native scan.

use super::indexed::{Indexed, plain};
use super::*;
use crate::local_primitives::{
    VortexLocalPrimitiveEmbeddedLayoutReport, VortexLocalPrimitiveRowExportFormat as Format,
};
use std::path::Path;

fn inventory(path: &Path) -> String {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(path).unwrap();
    source
        .with_native_execution_controlled(&CancellationToken::default(), |file, _| {
            Ok(
                VortexLocalPrimitiveEmbeddedLayoutReport::inspect_file_layouts(file, 4096)?
                    .layout_encoding_inventory,
            )
        })
        .unwrap()
}

fn read_import(path: &Path, all: bool, rows: usize) -> (u64, u64) {
    let plan = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
        projection: if all {
            ProjectionRequest::All
        } else {
            ProjectionRequest::Columns(vec![ColumnRef::new("id").unwrap()])
        },
        predicate: None,
    });
    // Independent sessions keep a prior read out of the segment-cache counters.
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let values = json_rows(&result);
    assert_eq!(values.len(), rows);
    for (i, row) in values.iter().enumerate() {
        assert_eq!(row["id"], i);
        if all {
            assert_eq!(row["g"], i % 13);
            assert_eq!(row["v"], serde_json::json!((i % 7 != 0).then_some(i)));
        } else {
            assert_eq!(row.as_object().unwrap().len(), 1);
        }
    }
    let certificate = &result.execution.native_io_certificate;
    assert!(certificate.is_certified());
    let [source] = certificate.file_scans.sources.as_slice() else {
        panic!("expected one held native source")
    };
    (source.completed_read_bytes, source.segment_requests)
}

#[test]
fn direct_vortex_import_exposes_independently_readable_fields() {
    let input = Indexed::new();
    let output = Indexed::new();
    input.write("source.arrow", &[plain(0, 8192), plain(8192, 1)], None);
    let prepared = input.prepare(|scan| scan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let path = output.0.join("direct.vortex");
    let written = prepared.write(&path, Format::Vortex, false).unwrap();
    assert_eq!(written.output.rows_written, 8193);
    assert_eq!(written.execution.max_output_batch_rows, 8192);
    let evidence = written.output.evidence.native_array_sink.unwrap();
    drop(written.execution);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    // The native sink can accept a complete scan batch. Repartitioning it
    // into public result batches here multiplies the per-field file layouts.
    assert_eq!(evidence.native_arrays_submitted, 2);
    let layouts = inventory(&path);
    let (narrow_bytes, narrow_segments) = read_import(&path, false, 8193);
    let (all_bytes, all_segments) = read_import(&path, true, 8193);
    assert!(
        narrow_bytes > 0 && narrow_bytes < all_bytes && narrow_segments < all_segments,
        "{layouts}: projected {narrow_bytes} bytes in {narrow_segments} segments, all {all_bytes} bytes in {all_segments} segments"
    );
    assert!(layouts.contains("vortex.struct"), "{layouts}");
    assert!(layouts.contains("vortex.zoned"), "{layouts}");
    assert!(
        evidence
            .metadata_fidelity
            .contains("native_btrblocks_compression_and_zoned_layout_enabled")
    );
}

#[test]
fn direct_vortex_import_exposes_dictionary_values_for_reused_text() {
    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("labels.vortex");
    let labels = (0..11)
        .map(|id| format!("category-{id}-λ-東京-{}", "reuse".repeat(8)))
        .collect::<Vec<_>>();
    let expected =
        |row: usize| (!row.is_multiple_of(19)).then(|| labels[row % labels.len()].as_str());
    let batches = [0..8192, 8192..16385].map(|range| {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(
                    range.clone().map(|row| i64::try_from(row).unwrap()),
                )) as arrow_array::ArrayRef,
            ),
            (
                "label",
                Arc::new(StringArray::from_iter(range.map(expected))),
            ),
        ])
        .unwrap()
    });
    input.write("labels.arrow", &batches, None);
    let prepared = input.prepare(|scan| scan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let written = prepared.write(&path, Format::Vortex, false).unwrap();
    assert_eq!(written.output.rows_written, 16385);
    drop(written);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let layouts = inventory(&path);
    assert!(layouts.contains("vortex.dict"), "{layouts}");
    let rows = super::super::writer_tests::read_rows(
        &path,
        Format::Vortex,
        &prepared.output_dtype().unwrap(),
    );
    assert_eq!(rows.len(), 16385);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], i);
        assert_eq!(row["label"], serde_json::json!(expected(i)));
    }
}

#[test]
fn direct_vortex_import_preserves_column_aliases_and_nulls_across_projection_steps() {
    let fixture = ParquetFixture::new();
    let output = Indexed::new();
    let source = project(
        fixture.scan(&["text", "n"], None),
        &[("n", "key"), ("text", "label")],
    );
    let projection = project(source, &[("label", "name"), ("key", "id"), ("key", "echo")]);
    let expected = (0..16)
        .map(|n| {
            serde_json::json!({
                "name": (n % 4 != 0).then(|| format!("row-{n}-λ")), "id": n, "echo": n
            })
        })
        .collect::<Vec<_>>();
    for (index, plan) in [projection.clone(), projection.compact_streaming()]
        .into_iter()
        .enumerate()
    {
        let prepared = fixture.prepare(&plan);
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let path = output.0.join(format!("projected-{index}.vortex"));
        let written = prepared.write(&path, Format::Vortex, false).unwrap();
        assert_eq!(written.output.rows_written, 16);
        drop(written);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
        let dtype = prepared.output_dtype().unwrap();
        let rows = super::super::writer_tests::read_rows(&path, Format::Vortex, &dtype);
        assert_eq!(rows, expected);
        let layouts = inventory(&path);
        assert!(layouts.contains("vortex.struct"), "{layouts}");
        assert!(layouts.contains("vortex.zoned"), "{layouts}");
    }
}

#[test]
fn direct_vortex_import_keeps_flat_admission_for_low_memory_and_filtered_rows() {
    let input = Indexed::new();
    let output = Indexed::new();
    input.write("input.arrow", &[plain(0, 4096)], None);
    let mut small = policy();
    small.resource_envelope.memory_budget_bytes = 8 << 20;
    let low_memory = input.with_policy(small, |scan| scan);
    let filtered = input.prepare(|mut scan| {
        let VortexRelationalPlan::Scan(source) = &mut scan else {
            unreachable!()
        };
        source.predicate = Some(equal("id", 0));
        scan
    });
    for (name, prepared, rows) in [("small", low_memory, 4096), ("filtered", filtered, 1)] {
        let path = output.0.join(format!("{name}.vortex"));
        let initial = prepared.snapshot().memory.reserved_bytes;
        let written = prepared.write(&path, Format::Vortex, false).unwrap();
        let evidence = written.output.evidence.native_array_sink.unwrap();
        assert!(written.execution.max_output_batch_rows <= BATCH_ROWS);
        assert!(!evidence.metadata_fidelity.contains("zoned_layout_enabled"));
        drop(written.execution);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        assert!(!inventory(&path).contains("vortex.zoned"));
        read_import(&path, true, rows);
    }
}

#[test]
fn direct_vortex_import_bounds_short_dictionary_continuations_per_field() {
    use vortex::layout::DynLayout;

    fn dictionaries(layout: &dyn DynLayout) -> usize {
        usize::from(layout.encoding_id().as_ref() == "vortex.dict")
            + layout
                .children()
                .unwrap()
                .into_iter()
                .map(|child| dictionaries(child.as_ref()))
                .sum::<usize>()
    }

    let input = Indexed::new();
    let output = Indexed::new();
    let path = output.0.join("fragments.vortex");
    // Only the first short fragment after each full dictionary may split.
    // The second field has no preceding full dictionary.
    let batches = [8192, 288, 288, 8192, 288].map(|count| {
        let labels: arrow_array::ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..count).map(|i| format!("region-{}", i % 8)),
        ));
        let second: arrow_array::ArrayRef = if count == 8192 {
            Arc::new(StringArray::from_iter_values(
                (0..count).map(|_| "constant"),
            ))
        } else {
            Arc::clone(&labels)
        };
        RecordBatch::try_from_iter([("repeated", labels), ("sometimes", second)]).unwrap()
    });
    input.write("in.arrow", &batches, None);
    let prepared = input.prepare(|scan| scan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let written = prepared.write(&path, Format::Vortex, false).unwrap();
    assert_eq!(written.output.rows_written, 2 * 8192 + 3 * 288);
    assert_eq!(
        written
            .output
            .evidence
            .native_array_sink
            .as_ref()
            .unwrap()
            .native_arrays_submitted,
        5
    );
    drop(written);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(&path).unwrap();
    source
        .with_native_execution_controlled(&CancellationToken::default(), |file, _| {
            assert_eq!(dictionaries(file.footer().layout().as_ref()), 4);
            Ok(())
        })
        .unwrap();
}

#[test]
fn direct_vortex_import_keeps_a_wide_fragmented_scan_bounded_and_projectable() {
    let input = Indexed::new();
    let output = Indexed::new();
    let batches = (0..33)
        .map(|part| {
            let start = part * 128;
            let original = plain(start, 128);
            let mut columns = original
                .schema()
                .fields()
                .iter()
                .zip(original.columns())
                .map(|(field, column)| (field.name().clone(), Arc::clone(column)))
                .collect::<Vec<_>>();
            let payload: arrow_array::ArrayRef = Arc::new(StringArray::from_iter(
                (start..start + 128).map(|i| (i % 3 != 0).then(|| format!("wide-{i}-λ"))),
            ));
            columns.extend((0..34).map(|field| (format!("payload_{field}"), Arc::clone(&payload))));
            RecordBatch::try_from_iter(columns).unwrap()
        })
        .collect::<Vec<_>>();
    input.write("wide.arrow", &batches, None);
    drop(batches);
    let prepared = input.prepare(|scan| scan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let path = output.0.join("wide.vortex");
    let written = prepared.write(&path, Format::Vortex, false).unwrap();
    assert_eq!(written.output.rows_written, 4224);
    assert!(
        written
            .output
            .evidence
            .native_array_sink
            .as_ref()
            .unwrap()
            .native_arrays_submitted
            > 1
    );
    drop(written);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let layouts = inventory(&path);
    assert!(layouts.contains("vortex.struct"));
    assert!(!layouts.contains("vortex.dict"));
    let (id_bytes, _) = read_import(&path, false, 4224);
    let plan = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
        projection: ProjectionRequest::columns(vec![
            ColumnRef::new("payload_33").unwrap(),
            ColumnRef::new("id").unwrap(),
        ]),
        predicate: None,
    });
    let replay = prepare_relational(&plan, policy()).unwrap();
    let result = replay.collect_jsonl(&CancellationToken::default()).unwrap();
    let rows = json_rows(&result);
    assert_eq!(rows.len(), 4224);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], i);
        assert_eq!(
            row["payload_33"],
            serde_json::json!((i % 3 != 0).then(|| format!("wide-{i}-λ")))
        );
    }
    let source = &result.execution.native_io_certificate.file_scans.sources[0];
    assert!(id_bytes > 0 && id_bytes < source.completed_read_bytes);
}

#[test]
fn direct_vortex_import_requires_a_whole_scan_below_column_projections() {
    let input = Indexed::new();
    let output = Indexed::new();
    input.write("source.arrow", &[plain(0, 512)], None);
    let computed = input.prepare(|scan| {
        VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
            input: scan,
            expressions: vec![
                ("id".into(), column("id")),
                (
                    "tag".into(),
                    Expression::literal(ExprId::new("const").unwrap(), ScalarValue::Int64(7)),
                ),
            ],
        }))
        .compact_streaming()
    });
    let limited = input.prepare(|scan| {
        project(
            VortexRelationalPlan::Limit(Box::new(crate::relational_query::VortexRelationalLimit {
                input: scan,
                offset: 0,
                count: 12,
            })),
            &[("id", "id")],
        )
        .compact_streaming()
    });
    for (name, prepared, count) in [("computed", computed, 512), ("limited", limited, 12)] {
        let path = output.0.join(format!("{name}.vortex"));
        let written = prepared.write(&path, Format::Vortex, false).unwrap();
        assert_eq!(written.output.rows_written, count);
        assert!(!inventory(&path).contains("vortex.zoned"));
        let dtype = prepared.output_dtype().unwrap();
        let rows = super::super::writer_tests::read_rows(&path, Format::Vortex, &dtype);
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(row["id"], i);
            if name == "computed" {
                assert_eq!(row["tag"], 7);
            }
        }
    }
}

#[test]
fn direct_vortex_import_retains_the_schema_for_an_empty_source() {
    let fixture = ParquetFixture::with_batch(
        RecordBatch::new_empty(lifecycle_tests::typed_batch().schema()),
        EnabledStatistics::Chunk,
    );
    let prepared = fixture.prepare(&fixture.scan(&[], None));
    let initial = prepared.snapshot().memory.reserved_bytes;
    let path = fixture.0.join("empty.vortex");
    let written = prepared.write(&path, Format::Vortex, false).unwrap();
    assert_eq!(written.output.rows_written, 0);
    assert_eq!(
        written
            .output
            .evidence
            .native_array_sink
            .as_ref()
            .unwrap()
            .native_arrays_submitted,
        0
    );
    drop(written);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(&path).unwrap();
    assert_eq!(source.dtype(), &prepared.output_dtype().unwrap());
    assert_eq!(source.file().row_count(), 0);
}

#[test]
fn direct_vortex_import_denied_metadata_releases_the_writer_and_discards_staging() {
    use crate::local_primitives::native_sink::{NativeSinkPlan, ProducerShape};

    let output = Indexed::new();
    let path = output.0.join("limited.vortex");
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let before = session.snapshot().memory;
    let array = keyed(&[Some(42); 512], &[7; 512]);
    let plan = NativeSinkPlan::produced_sources(
        session.clone(),
        array.dtype().clone(),
        u64::MAX,
        None,
        Vec::new(),
    )
    .unwrap()
    .with_producer_shape(ProducerShape::LocalScan);
    let request = VortexQueryPrimitiveRequest::project(
        DatasetUri::new(output.0.display().to_string()).unwrap(),
        ProjectionRequest::All,
    );
    let mut submitted = 0;
    let mut producer = |context: &NativeExecutionContext<'_>,
                        _: usize,
                        consume: &mut dyn FnMut(ArrayRef) -> Result<bool>| {
        assert!(consume(array.clone())?);
        submitted += 1;
        let live = context.memory().snapshot();
        let _held = context
            .memory()
            .reserve(live.limit_bytes - live.reserved_bytes - 8192)?;
        assert!(consume(array.clone())?);
        submitted += 1;
        Ok(())
    };
    let error = crate::local_primitives::completed_result::write_stream(
        plan,
        &request,
        &path,
        Format::Vortex,
        false,
        policy(),
        &mut producer,
        &CancellationToken::default(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("memory reservation denied"),
        "{error}"
    );
    assert_eq!(submitted, 1);
    let after = session.snapshot().memory;
    assert!(after.denied_reservations > before.denied_reservations);
    assert_eq!(after.reserved_bytes, before.reserved_bytes);
    assert_eq!(fs::read_dir(&output.0).unwrap().count(), 0);
}

#[test]
fn direct_vortex_import_never_publishes_a_partial_columnar_file() {
    let fixture = ParquetFixture::with_batch_rows(plain(0, 4096), EnabledStatistics::Chunk, 1024);
    fixture.corrupt_chunk(3, 0);
    let prepared = fixture.prepare(&fixture.scan(&[], None));
    let initial = prepared.snapshot().memory.reserved_bytes;
    let output = Indexed::new();
    let path = output.0.join("preserved.vortex");
    fs::write(&path, b"original").unwrap();
    assert!(prepared.write(&path, Format::Vortex, true).is_err());
    assert_eq!(fs::read(&path).unwrap(), b"original");
    assert_eq!(fs::read_dir(&output.0).unwrap().count(), 1);
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}
