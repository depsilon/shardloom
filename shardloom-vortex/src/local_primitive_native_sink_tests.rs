use super::super::{
    ColumnRef, ComparisonOp, DatasetUri, PredicateExpr, ProjectionRequest, ScalarValue, StatValue,
    VortexLocalPrimitiveRowExportFormat, execute_vortex_local_primitive_row_export_with_policy,
    local_field_names, local_vortex_runtime, row_export_columns_from_chunk,
    stat_value_to_json_value,
};
use super::*;
use crate::VortexStructuredProjectionRequest;
use vortex::array::IntoArray as _;
use vortex::{
    VortexSessionDefault as _,
    array::{
        arrays::{PrimitiveArray, StructArray, VarBinViewArray},
        iter::ArrayIteratorAdapter,
        validity::Validity,
    },
    file::WriteOptionsSessionExt as _,
    io::session::RuntimeSessionExt as _,
    session::VortexSession,
};

struct Fixture(PathBuf);

#[test]
fn primitive_text_exports_share_source_and_sink_admission() {
    use VortexLocalPrimitiveRowExportFormat as Format;
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};

    let fixture = Fixture::new();
    let source = fixture.source(20);
    let uri = DatasetUri::new(source.display().to_string()).unwrap();
    let columns = ProjectionRequest::columns(vec![ColumnRef::new("shipment_sequence").unwrap()]);
    let predicate = PredicateExpr::Compare {
        column: ColumnRef::new("shipment_sequence").unwrap(),
        op: ComparisonOp::GtEq,
        value: StatValue::UInt64(17),
    };
    let requests = [
        VortexQueryPrimitiveRequest::project(uri.clone(), columns.clone())
            .with_source_order_limit(3),
        VortexQueryPrimitiveRequest::filter(uri.clone(), predicate.clone()),
        VortexQueryPrimitiveRequest::filter_and_project(uri.clone(), predicate, columns.clone()),
        VortexQueryPrimitiveRequest::filter_and_project(
            uri,
            PredicateExpr::StringContains {
                column: ColumnRef::new("destination").unwrap(),
                needle: "1".into(),
                negated: false,
            },
            columns,
        )
        .with_source_order_limit(3),
    ];
    for (index, request) in requests.iter().enumerate() {
        for format in [Format::Json, Format::Jsonl, Format::Csv] {
            let stem = format!("text-{index}-{}", format.as_str());
            let existing = fixture.0.join(format!("{stem}-existing"));
            fs::write(&existing, b"keep original").unwrap();
            let absent = fixture.0.join(format!("{stem}-absent")).join("output");
            let denied = VortexLocalPrimitiveExecutionPolicy::from_resources(
                ExecutionResources::from_bytes(1, 1, ExecutionResourceOrigin::ExecutionCall)
                    .unwrap(),
            )
            .unwrap();
            for output in [&existing, &absent] {
                let error = execute_vortex_local_primitive_row_export_with_policy(
                    request, output, format, true, denied,
                )
                .unwrap_err();
                assert!(error.to_string().contains("memory"), "{error}");
                assert_eq!(fs::read(&existing).unwrap(), b"keep original");
                assert!(!absent.parent().unwrap().exists());
            }
            let output = fixture.0.join(stem);
            let report = execute_vortex_local_primitive_row_export_with_policy(
                request,
                &output,
                format,
                false,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap(),
            )
            .unwrap();
            assert_eq!(report.rows_written, 3);
            assert_eq!(report.primitive_kind, request.kind);
            assert!(report.evidence.native_array_sink.is_some());
            assert!(!report.evidence.side_effects.fallback_attempted);
            let expected = match index {
                0 => vec![0, 1, 2],
                1 | 2 => vec![17, 18, 19],
                _ => vec![1, 10, 11],
            };
            let actual = fs::read_to_string(output).unwrap();
            if format == Format::Csv {
                let ids = actual
                    .lines()
                    .skip(1)
                    .map(|row| row.split(',').next().unwrap().parse::<u64>().unwrap())
                    .collect::<Vec<_>>();
                assert_eq!(ids, expected);
            } else {
                let rows: Vec<serde_json::Value> = if format == Format::Json {
                    serde_json::from_str(&actual).unwrap()
                } else {
                    actual
                        .lines()
                        .map(|row| serde_json::from_str(row).unwrap())
                        .collect()
                };
                assert_eq!(
                    rows.iter()
                        .map(|row| row["shipment_sequence"].as_u64().unwrap())
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }
}

#[test]
fn target_created_after_preflight_never_becomes_an_overwrite_admission() {
    use std::io::Write as _;
    for allow_overwrite in [false, true] {
        let fixture = Fixture::new();
        let target = fixture.0.join("raced-target.vortex");
        let mut output = OwnedOutput::new_with_after_preflight(&target, allow_overwrite, || {
            fs::write(&target, b"independent creator bytes").map_err(vortex_error)
        })
        .unwrap();
        let temporary = output.temporary.clone();
        output.file.write_all(b"candidate bytes").unwrap();
        output.checksum().unwrap();
        assert!(output.commit().is_err());
        assert_eq!(fs::read(&target).unwrap(), b"independent creator bytes");
        drop(output);
        assert!(!temporary.exists());
        assert_eq!(fs::read(&target).unwrap(), b"independent creator bytes");
    }
}

#[test]
fn existing_targets_are_rejected_without_staging_even_with_overwrite_permission() {
    for allow_overwrite in [false, true] {
        let fixture = Fixture::new();
        let target = fixture.0.join("existing.vortex");
        fs::write(&target, b"independent writer bytes").unwrap();
        let before = fs::metadata(&target).unwrap();
        let error = OwnedOutput::new(&target, allow_overwrite).err().unwrap();
        assert!(
            error
                .to_string()
                .contains("atomic generation-conditional replacement is unavailable")
        );
        assert!(error.to_string().contains("choose a new output path"));
        assert_eq!(fs::read(&target).unwrap(), b"independent writer bytes");
        assert_eq!(
            fs::metadata(&target).unwrap().modified().unwrap(),
            before.modified().unwrap()
        );
        assert!(!temporary_output_path(&target).unwrap().exists());
    }
}

#[test]
fn overwrite_permission_still_allows_atomic_creation_of_an_absent_target() {
    use std::io::Write as _;
    let fixture = Fixture::new();
    let target = fixture.0.join("new.vortex");
    let mut output = OwnedOutput::new(&target, true).unwrap();
    output.file.write_all(b"complete output").unwrap();
    let temporary = output.temporary.clone();
    output.checksum().unwrap();
    output.commit().unwrap();
    drop(output);
    assert_eq!(fs::read(target).unwrap(), b"complete output");
    assert!(!temporary.exists());
}

impl Fixture {
    fn new() -> Self {
        static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "shardloom-native-sink-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn source(&self, rows: usize) -> PathBuf {
        self.source_with_padding(rows, 0)
    }
    fn source_with_padding(&self, rows: usize, padding: usize) -> PathBuf {
        let path = self.0.join("source.vortex");
        let runtime = local_vortex_runtime(
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
        );
        let session = VortexSession::default().with_handle(runtime.handle());
        let suffix = "x".repeat(padding);
        let array = StructArray::new(
            ["shipment_sequence", "priority", "destination"].into(),
            vec![
                PrimitiveArray::from_iter(0..u64::try_from(rows).unwrap()).into_array(),
                PrimitiveArray::from_iter(
                    (0..rows).map(|index| i64::try_from(index % 97).unwrap() - 48),
                )
                .into_array(),
                VarBinViewArray::from_iter_nullable_str((0..rows).map(|index| {
                    (!index.is_multiple_of(7)).then(|| format!("港-{index}{suffix}"))
                }))
                .into_array(),
            ],
            rows,
            Validity::NonNullable,
        )
        .into_array();
        session
            .write_options()
            .blocking(&runtime)
            .write(
                fs::File::create(&path).unwrap(),
                ArrayIteratorAdapter::new(array.dtype().clone(), [Ok(array)].into_iter()),
            )
            .unwrap();
        path
    }
    fn request(path: &Path) -> VortexQueryPrimitiveRequest {
        VortexQueryPrimitiveRequest::project(
            DatasetUri::new(path.display().to_string()).unwrap(),
            ProjectionRequest::All,
        )
    }
}

#[path = "local_primitive_native_sink_overlap_screen.rs"]
mod overlap_screen;
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn read_complete(path: &Path) -> (DType, Vec<serde_json::Value>) {
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let file = runtime
        .block_on(session.open_options().open_path(path))
        .unwrap();
    let names = local_field_names(file.dtype(), VortexQueryPrimitiveKind::ProjectColumns).unwrap();
    let mut rows = Vec::new();
    for chunk in file
        .scan()
        .unwrap()
        .with_ordered(true)
        .into_array_iter(&runtime)
        .unwrap()
    {
        let chunk = chunk.unwrap();
        let columns = row_export_columns_from_chunk(
            &chunk,
            &names,
            &mut vortex::array::VortexSessionExecute::create_execution_ctx(
                &vortex::session::VortexSession::empty(),
            ),
        )
        .unwrap();
        for index in 0..chunk.len() {
            let mut row = serde_json::Map::new();
            for (name, values) in names.iter().zip(&columns) {
                row.insert(
                    name.clone(),
                    stat_value_to_json_value(&values[index]).unwrap(),
                );
            }
            rows.push(serde_json::Value::Object(row));
        }
    }
    (file.dtype().clone(), rows)
}

#[test]
fn public_native_sink_streams_nullable_filter_projection_and_ordered_limit_exactly() {
    const ROWS: usize = 40_000;
    let fixture = Fixture::new();
    let source = fixture.source(ROWS);
    let output = fixture.0.join("selected.vortex");
    let request = VortexQueryPrimitiveRequest::filter_and_project(
        DatasetUri::new(source.display().to_string()).unwrap(),
        PredicateExpr::Compare {
            column: ColumnRef::new("priority").unwrap(),
            op: ComparisonOp::GtEq,
            value: StatValue::Int64(0),
        },
        ProjectionRequest::columns(vec![
            ColumnRef::new("destination").unwrap(),
            ColumnRef::new("shipment_sequence").unwrap(),
        ]),
    )
    .with_source_order_limit(10_003);
    let report = execute_vortex_local_primitive_row_export_with_policy(
        &request,
        &output,
        VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    assert_eq!(report.status, VortexLocalPrimitiveExecutionStatus::Executed);
    let evidence = report.evidence.native_array_sink.as_ref().unwrap();
    assert!(evidence.native_arrays_submitted > 1);
    assert_eq!(evidence.scalar_values_materialized, 0);
    assert_eq!(evidence.adapter_payload_bytes_copied, 0);
    assert!(!report.evidence.side_effects.row_read);
    assert!(!report.evidence.side_effects.arrow_converted);
    assert!(!report.evidence.side_effects.fallback_attempted);
    assert!(evidence.source_generation_validated && evidence.dtype_and_row_count_validated);
    assert_eq!(evidence.output_sha256.len(), 64);
    assert!(!evidence.pre_limit_result_row_count_exact);
    assert!(evidence.pre_limit_result_row_count >= 10_003);
    let expected = (0..ROWS).filter(|index| index % 97 >= 48).take(10_003).map(|index| serde_json::json!({"shipment_sequence":index,"destination":(!index.is_multiple_of(7)).then(|| format!("港-{index}"))})).collect::<Vec<_>>();
    let (dtype, actual) = read_complete(&output);
    assert_eq!(actual, expected);
    let DType::Struct(fields, _) = &dtype else {
        panic!("struct dtype expected")
    };
    assert_eq!(
        fields.field("destination"),
        Some(DType::Utf8(Nullability::Nullable))
    );
    assert_eq!(report.rows_written, 10_003);
    assert!(!temporary_output_path(&output).unwrap().exists());
}

#[test]
fn persisted_output_statistics_prune_against_the_new_output_range() {
    let fixture = Fixture::new();
    let source = fixture.source(40_000);
    let written_path = fixture.0.join("limited.vortex");
    let request = Fixture::request(&source).with_source_order_limit(10_003);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    let written = execute_vortex_local_primitive_row_export_with_policy(
        &request,
        &written_path,
        VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        policy,
    )
    .unwrap();
    assert_eq!(written.rows_written, 10_003);
    drop(written);
    let reopened_path = fixture.0.join("moved.vortex");
    fs::rename(written_path, &reopened_path).unwrap();
    fs::remove_file(source).unwrap();
    let request = VortexQueryPrimitiveRequest::filter(
        DatasetUri::new(reopened_path.display().to_string()).unwrap(),
        PredicateExpr::Compare {
            column: ColumnRef::new("shipment_sequence").unwrap(),
            op: ComparisonOp::Gt,
            value: StatValue::UInt64(10_002),
        },
    );
    let result = crate::execute_vortex_local_primitive_with_policy(&request, policy).unwrap();
    assert_eq!(result.rows_selected, Some(0));
    assert!(result.embedded_layout.metadata_pruned_entire_input);
    assert_eq!(result.arrays_read_count, 0);
    assert!(!result.data_read && !result.data_decoded && !result.data_materialized);
    assert!(!result.fallback_execution_allowed && !result.external_effects_executed);
    // The source had larger keys. Copying its original max would miss this prune.
    let (_, rows) = read_complete(&reopened_path);
    assert_eq!(rows.len(), 10_003);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["shipment_sequence"], index);
        assert_eq!(row["priority"], i64::try_from(index % 97).unwrap() - 48);
        assert_eq!(
            row["destination"],
            serde_json::json!((!index.is_multiple_of(7)).then(|| format!("港-{index}")))
        );
    }
}

#[test]
fn persisted_statistics_prevent_resident_projection_payload_requests() {
    use crate::resident_session::{
        ResidentVortexSession, file_pruning_tests::check_native_predicate,
    };
    use vortex::array::expr::{get_item, gt, gt_eq, lit, root};

    let fixture = Fixture::new();
    let original = fixture.source(40_000);
    let output = fixture.0.join("projected.vortex");
    let request = Fixture::request(&original).with_source_order_limit(10_003);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    execute_vortex_local_primitive_row_export_with_policy(
        &request,
        &output,
        VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        policy,
    )
    .unwrap();
    let moved = fixture.0.join("independent.vortex");
    fs::rename(output, &moved).unwrap();
    fs::remove_file(original).unwrap();

    let names = ["shipment_sequence", "priority", "destination"];
    let expected = StructArray::new(
        names.into(),
        vec![
            PrimitiveArray::from_iter(0..10_003_u64).into_array(),
            PrimitiveArray::from_iter((0..10_003_i64).map(|index| index % 97 - 48)).into_array(),
            VarBinViewArray::from_iter_nullable_str(
                (0..10_003_usize)
                    .map(|index| (!index.is_multiple_of(7)).then(|| format!("港-{index}"))),
            )
            .into_array(),
        ],
        10_003,
        Validity::NonNullable,
    )
    .into_array();
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let source = session.prepare_file(&moved).unwrap();
    let sequence = get_item("shipment_sequence", root());
    let (pruned, requests) = check_native_predicate(
        &source,
        &expected,
        &names,
        &gt(sequence.clone(), lit(10_002_u64)),
        &[],
        "moved persisted output with disjoint range",
    );
    assert!(pruned);
    assert_eq!(requests, 0);
    let (pruned, requests) = check_native_predicate(
        &source,
        &expected,
        &names,
        &gt_eq(sequence, lit(10_000_u64)),
        &[10_000, 10_001, 10_002],
        "moved persisted output with surviving range",
    );
    assert!(!pruned);
    assert!(requests > 0);
}

#[test]
fn native_sink_preserves_source_alias_schema_and_empty_typed_output() {
    for rows in [0, 37] {
        let fixture = Fixture::new();
        let source = fixture.source(rows);
        let mut request = VortexQueryPrimitiveRequest::expression_project_rows(
            DatasetUri::new(source.display().to_string()).unwrap(),
            ProjectionRequest::All,
            VortexExpressionProjectionRequest::new(Vec::new()),
        );
        request.structured_projection = Some(VortexStructuredProjectionRequest::new(vec![
            crate::VortexStructuredProjectionColumn::new(
                "renamed_port".into(),
                VortexStructuredProjectionExpr::SourceColumn(
                    ColumnRef::new("destination").unwrap(),
                ),
            ),
        ]));
        let output = fixture.0.join("aliases.vortex");
        let report = execute_vortex_local_primitive_row_export_with_policy(
            &request,
            &output,
            VortexLocalPrimitiveRowExportFormat::Vortex,
            false,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
        )
        .unwrap();
        assert!(report.evidence.native_array_sink.is_some());
        let evidence = report.evidence.native_array_sink.as_ref().unwrap();
        assert!(evidence.pre_limit_result_row_count_exact);
        assert_eq!(evidence.pre_limit_result_row_count, rows as u64);
        let (dtype, actual) = read_complete(&output);
        let DType::Struct(fields, _) = &dtype else {
            panic!("struct dtype")
        };
        assert_eq!(
            fields
                .names()
                .iter()
                .map(std::convert::AsRef::as_ref)
                .collect::<Vec<_>>(),
            vec!["renamed_port"]
        );
        assert_eq!(
            fields.field("renamed_port"),
            Some(DType::Utf8(Nullability::Nullable))
        );
        assert_eq!(actual, (0..rows).map(|index| serde_json::json!({"renamed_port":(!index.is_multiple_of(7)).then(|| format!("港-{index}"))})).collect::<Vec<_>>());
    }
}

#[test]
fn native_sink_admits_wide_source_aliases_and_footer_before_writing() {
    const WIDTH: usize = 4097;
    let fixture = Fixture::new();
    let source = fixture.source(3);
    let mut request = VortexQueryPrimitiveRequest::expression_project_rows(
        DatasetUri::new(source.display().to_string()).unwrap(),
        ProjectionRequest::All,
        VortexExpressionProjectionRequest::new(Vec::new()),
    );
    let names = (0..WIDTH)
        .map(|index| format!("field{index}"))
        .collect::<Vec<_>>();
    request.structured_projection = Some(VortexStructuredProjectionRequest::new(
        names
            .iter()
            .map(|name| {
                crate::VortexStructuredProjectionColumn::new(
                    name.clone(),
                    VortexStructuredProjectionExpr::SourceColumn(
                        ColumnRef::new("destination").unwrap(),
                    ),
                )
            })
            .collect(),
    ));
    let output = fixture.0.join("wide-aliases.vortex");
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    policy.resource_envelope.memory_budget_bytes = 128 << 20;
    let report = try_execute(&request, &source, &output, false, policy)
        .unwrap()
        .unwrap();
    assert_eq!(report.rows_written, 3);
    assert!(
        report
            .evidence
            .native_array_sink
            .unwrap()
            .metadata_reserved_bytes
            > (WIDTH as u64) * 4096
    );
    let (dtype, actual) = read_complete(&output);
    assert_eq!(
        dtype
            .as_struct_fields()
            .names()
            .iter()
            .map(AsRef::as_ref)
            .collect::<Vec<_>>(),
        names.iter().map(String::as_str).collect::<Vec<_>>()
    );
    let expected = (0..3)
        .map(|index| {
            serde_json::Value::Object(
                names
                    .iter()
                    .map(|name| {
                        (
                            name.clone(),
                            serde_json::json!((index != 0).then(|| format!("港-{index}"))),
                        )
                    })
                    .collect(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    policy.resource_envelope.memory_budget_bytes = 2 << 20;
    let denied = fixture.0.join("denied-wide-aliases.vortex");
    let error = try_execute(&request, &source, &denied, false, policy)
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("memory reservation denied"),
        "{error}"
    );
    assert!(!denied.exists() && !temporary_output_path(&denied).unwrap().exists());
}

#[test]
fn native_sink_schema_admission_preserves_top_level_primitive_files() {
    let fixture = Fixture::new();
    let source = fixture.0.join("primitive.vortex");
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let array =
        PrimitiveArray::from_option_iter([Some(i64::MIN), None, Some(i64::MAX)]).into_array();
    let dtype = array.dtype().clone();
    session
        .write_options()
        .blocking(&runtime)
        .write(
            fs::File::create(&source).unwrap(),
            ArrayIteratorAdapter::new(dtype.clone(), [Ok(array)].into_iter()),
        )
        .unwrap();
    let target = fixture.0.join("primitive-output.vortex");
    let report = try_execute(
        &Fixture::request(&source),
        &source,
        &target,
        false,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap()
    .unwrap();
    assert_eq!(report.rows_written, 3);
    let (actual_dtype, rows) = read_complete(&target);
    assert_eq!(actual_dtype, dtype);
    assert_eq!(
        rows,
        [
            serde_json::json!({"value":i64::MIN}),
            serde_json::json!({"value":null}),
            serde_json::json!({"value":i64::MAX})
        ]
    );
}

#[test]
fn pre_limit_count_is_exact_when_filter_scan_exhausts_or_footer_proves_it() {
    let fixture = Fixture::new();
    let source = fixture.source(37);
    let request = VortexQueryPrimitiveRequest::filter_and_project(
        DatasetUri::new(source.display().to_string()).unwrap(),
        PredicateExpr::Compare {
            column: ColumnRef::new("priority").unwrap(),
            op: ComparisonOp::GtEq,
            value: StatValue::Int64(-45),
        },
        ProjectionRequest::All,
    )
    .with_source_order_limit(100);
    for (name, request, expected) in [
        ("exhausted", request, 34),
        (
            "footer",
            Fixture::request(&source).with_source_order_limit(7),
            37,
        ),
    ] {
        let report = try_execute(
            &request,
            &source,
            &fixture.0.join(format!("{name}.vortex")),
            false,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
        )
        .unwrap()
        .unwrap();
        let evidence = report.evidence.native_array_sink.unwrap();
        assert!(evidence.pre_limit_result_row_count_exact);
        assert_eq!(evidence.pre_limit_result_row_count, expected);
        assert_eq!(report.pre_limit_result_row_count, expected);
    }
}

#[test]
fn source_generation_failure_and_output_failures_preserve_destination() {
    let fixture = Fixture::new();
    let source = fixture.source(37);
    let request = Fixture::request(&source);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    let prepared = prepare(&request, &source, policy).unwrap().unwrap();
    let output = fixture.0.join("existing.vortex");
    fs::write(&output, b"existing destination").unwrap();
    fs::rename(&source, fixture.0.join("old-source.vortex")).unwrap();
    fixture.source(38);
    assert!(prepared.write(&request, &output, true, policy).is_err());
    assert_eq!(fs::read(&output).unwrap(), b"existing destination");
    assert!(!temporary_output_path(&output).unwrap().exists());
    assert!(try_execute(&request, &source, &output, false, policy).is_err());
    assert!(try_execute(&request, &source, &source, true, policy).is_err());
    let prepared = prepare(&request, &source, policy).unwrap().unwrap();
    let _pressure = prepared
        .session
        .memory()
        .reserve(
            policy.resource_envelope().memory_budget_bytes
                - prepared.session.snapshot().memory.reserved_bytes,
        )
        .unwrap();
    assert!(prepared.write(&request, &output, true, policy).is_err());
    assert_eq!(fs::read(&output).unwrap(), b"existing destination");
    assert!(!temporary_output_path(&output).unwrap().exists());
}

#[test]
fn failed_temporary_unlink_never_removes_the_published_destination() {
    use std::io::Write as _;
    let fixture = Fixture::new();
    let target = fixture.0.join("unlink-failure.vortex");
    let mut output = OwnedOutput::new(&target, false).unwrap();
    output.file.write_all(b"complete output").unwrap();
    let temporary = output.temporary.clone();
    output.checksum().unwrap();
    let error = output
        .commit_with_unlink(|_| Err(std::io::Error::other("injected unlink failure")))
        .unwrap_err();
    assert!(error.to_string().contains("output was published"));
    assert!(error.to_string().contains("destination preserved"));
    assert_eq!(fs::read(&target).unwrap(), b"complete output");
    drop(output);
    assert!(!temporary.exists());

    let target = fixture.0.join("replaced-after-publication.vortex");
    let mut output = OwnedOutput::new(&target, false).unwrap();
    let temporary = output.temporary.clone();
    let replacement = fixture.0.join("replacement.vortex");
    fs::write(&replacement, b"another writer's output").unwrap();
    output.checksum().unwrap();
    let error = output
        .commit_with_unlink(|_| {
            fs::rename(&replacement, &target)?;
            Err(std::io::Error::other(
                "injected unlink failure after replacement",
            ))
        })
        .unwrap_err();
    assert!(error.to_string().contains("destination preserved"));
    assert_eq!(fs::read(&target).unwrap(), b"another writer's output");
    drop(output);
    assert!(!temporary.exists());
    assert_eq!(fs::read(&target).unwrap(), b"another writer's output");
}

#[test]
fn final_source_generation_failure_discards_staged_output_before_commit() {
    let fixture = Fixture::new();
    let source = fixture.source(17);
    let session = ResidentVortexSession::new(8 * 1024 * 1024, 1).unwrap();
    let prepared = session.prepare_file(&source).unwrap();
    let output = fixture.0.join("new.vortex");
    let staged = prepared.with_native_execution(|_, _, _| {
        let output = OwnedOutput::new(&output, true)?;
        fs::rename(&source, fixture.0.join("old-source.vortex")).unwrap();
        fixture.source(18);
        Ok(output)
    });
    assert!(staged.is_err());
    assert!(!output.exists());
    assert!(!temporary_output_path(&output).unwrap().exists());
}

#[test]
fn source_read_reservation_failure_cleans_staging_after_writer_admission() {
    let fixture = Fixture::new();
    let source = fixture.source(40_000);
    let request = Fixture::request(&source);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    let prepared = prepare(&request, &source, policy).unwrap().unwrap();
    let statistics = crate::native_file_statistics::FileStatisticsReservation::reserve(
        &prepared.dtype,
        prepared.session.memory(),
    )
    .unwrap();
    let encoded_schema = crate::native_payload_schema::reserve_encoded_schema(
        &prepared.dtype,
        prepared.session.memory(),
    )
    .unwrap();
    let metadata = prepared
        .metadata_reservation_bytes(40_000_usize.div_ceil(SCAN_ROWS), encoded_schema.bytes())
        .unwrap()
        + statistics.bytes();
    drop(encoded_schema);
    drop(statistics);
    let available = policy.resource_envelope().memory_budget_bytes
        - prepared.session.snapshot().memory.reserved_bytes;
    // Admit the complete metadata lease, leaving one byte for the source read.
    // The actual provider allocator must reject data buffers after staging begins.
    let _pressure = prepared
        .session
        .memory()
        .reserve(available - metadata - 1)
        .unwrap();
    let output = fixture.0.join("new.vortex");
    let error = prepared.write(&request, &output, true, policy).unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    assert!(!output.exists());
    assert!(!temporary_output_path(&output).unwrap().exists());
}

#[test]
fn wide_nested_footer_admission_fails_before_staging_and_releases_schema_credit() {
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};
    use vortex::array::dtype::{PType, StructFields};

    let fixture = Fixture::new();
    let fields = DType::Struct(
        StructFields::from_iter((0..850).map(|index| {
            (
                format!("value_{index}"),
                DType::Primitive(PType::I64, Nullability::Nullable),
            )
        })),
        Nullability::Nullable,
    );
    let payload = DType::Struct(
        StructFields::from_iter((0..10).map(|index| (format!("branch_{index}"), fields.clone()))),
        Nullability::Nullable,
    );
    let dtype = DType::Struct(
        StructFields::from_iter([("payload", payload)]),
        Nullability::NonNullable,
    );
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let prepared = NativeSinkPlan::produced(session, dtype, 1, None, None).unwrap();
    let request = Fixture::request(&fixture.0.join("unused-source.vortex"));
    let policy = VortexLocalPrimitiveExecutionPolicy::from_resources(
        ExecutionResources::from_bytes(1 << 20, 1, ExecutionResourceOrigin::ExecutionCall).unwrap(),
    )
    .unwrap();
    let target = fixture.0.join("wide.vortex");
    let error = prepared
        .write(&request, &target, false, policy)
        .unwrap_err();
    assert!(error.to_string().contains("memory"), "{error}");
    assert!(memory.snapshot().denied_reservations > 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert!(!target.exists());
    assert!(!temporary_output_path(&target).unwrap().exists());
}

#[test]
fn false_filter_sink_writes_typed_empty_output_without_scanning_data() {
    let fixture = Fixture::new();
    let source = fixture.source(37);
    let request = VortexQueryPrimitiveRequest::filter_and_project(
        DatasetUri::new(source.display().to_string()).unwrap(),
        PredicateExpr::AlwaysFalse,
        ProjectionRequest::columns(vec![ColumnRef::new("destination").unwrap()]),
    );
    let output = fixture.0.join("empty.vortex");
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
        .expect("explicit fixture allocation");
    let prepared = prepare(&request, &source, policy).unwrap().unwrap();
    // The 0.90 pruning expression proves the constant-false predicate before
    // scanning. Keep that stronger metadata-only behavior in the evidence.
    assert!(prepared.metadata_pruned);
    let report = prepared.write(&request, &output, false, policy).unwrap();
    assert_eq!(report.rows_written, 0);
    assert!(!report.evidence.upstream_scan_called);
    assert_eq!(report.arrays_read_count, 0);
    assert!(!report.evidence.side_effects.data_read);
    assert!(!report.evidence.side_effects.data_decoded);
    assert!(!report.evidence.side_effects.data_materialized);
    assert!(report.evidence.side_effects.write_io);
    let (dtype, rows) = read_complete(&output);
    let DType::Struct(fields, _) = &dtype else {
        panic!("struct dtype")
    };
    assert_eq!(
        fields.field("destination"),
        Some(DType::Utf8(Nullability::Nullable))
    );
    assert_eq!(rows, [] as [serde_json::Value; 0]);
}

#[test]
fn empty_completed_result_writes_native_schema_after_source_owner_drops() {
    let fixture = Fixture::new();
    let source_path = fixture.source(37);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let source = session.prepare_file(&source_path).unwrap();
    let projection = source
        .prepare_filtered_projection(
            &["destination", "priority"],
            Some(vortex::expr::lit(false)),
            37,
            4096,
        )
        .unwrap();
    let result = projection.execute().unwrap();
    assert_eq!(result.row_count(), 0);
    assert!(result.arrays().is_empty());
    let expected_dtype = result.dtype().clone();
    drop(projection);
    drop(source);
    drop(session);
    fs::remove_file(&source_path).unwrap();
    let plan = NativeSinkPlan::completed(result).unwrap();
    assert_eq!(plan.dtype, expected_dtype);
    let output = fixture.0.join("completed-empty.vortex");
    let report = plan
        .write(
            &Fixture::request(&source_path),
            &output,
            false,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
        )
        .unwrap();
    assert_eq!(report.rows_written, 0);
    assert_eq!(report.arrays_read_count, 0);
    let (dtype, rows) = read_complete(&output);
    assert_eq!(dtype, expected_dtype);
    assert_eq!(rows, [] as [serde_json::Value; 0]);
    // The retained schema still owns the serialized file DType.
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(expected_dtype);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn owned_staging_rejects_new_destination_and_preserves_replaced_temporary() {
    let fixture = Fixture::new();
    let target = fixture.0.join("target.vortex");
    let mut output = OwnedOutput::new(&target, false).unwrap();
    output.checksum().unwrap();
    fs::write(&target, b"concurrent destination").unwrap();
    assert!(output.commit().is_err());
    let saved = fixture.0.join("saved-temporary");
    fs::rename(&output.temporary, &saved).unwrap();
    fs::write(&output.temporary, b"unrelated temporary").unwrap();
    let temporary = output.temporary.clone();
    drop(output);
    assert_eq!(fs::read(target).unwrap(), b"concurrent destination");
    assert_eq!(fs::read(temporary).unwrap(), b"unrelated temporary");
}

#[test]
fn native_source_alias_export_filters_source_fields_before_projection_and_limit() {
    let fixture = Fixture::new();
    let source = fixture.source(257);
    for threshold in [0, 1000] {
        let mut request = VortexQueryPrimitiveRequest::structured_project_rows(
            DatasetUri::new(source.display().to_string()).unwrap(),
            VortexStructuredProjectionRequest::new(vec![
                crate::VortexStructuredProjectionColumn::new(
                    "renamed_port".into(),
                    VortexStructuredProjectionExpr::SourceColumn(
                        ColumnRef::new("destination").unwrap(),
                    ),
                ),
                crate::VortexStructuredProjectionColumn::new(
                    "position".into(),
                    VortexStructuredProjectionExpr::SourceColumn(
                        ColumnRef::new("shipment_sequence").unwrap(),
                    ),
                ),
            ]),
        )
        .with_source_order_limit(17);
        // priority is a source-only field, absent from the projected aliases.
        request.predicate = Some(PredicateExpr::Compare {
            column: ColumnRef::new("priority").unwrap(),
            op: ComparisonOp::GtEq,
            value: StatValue::Int64(threshold),
        });
        let output = fixture.0.join(format!("source-filter-{threshold}.vortex"));
        let report = execute_vortex_local_primitive_row_export_with_policy(
            &request,
            &output,
            VortexLocalPrimitiveRowExportFormat::Vortex,
            false,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation"),
        )
        .unwrap();
        assert!(report.evidence.native_array_sink.is_some());
        let expected = (0..257_usize)
            .filter(|index| i64::try_from(index % 97).unwrap() - 48 >= threshold)
            .take(17)
            .map(|index| {
                serde_json::json!({
                    "renamed_port":(!index.is_multiple_of(7)).then(|| format!("港-{index}")),
                    "position":index,
                })
            })
            .collect::<Vec<_>>();
        assert_eq!(read_complete(&output).1, expected);
        assert_eq!(report.rows_written, u64::try_from(expected.len()).unwrap());
        assert!(!temporary_output_path(&output).unwrap().exists());
    }
}

#[test]
fn native_sink_declines_complex_structured_expressions_without_effects() {
    let fixture = Fixture::new();
    let source = fixture.source(3);
    let mut request = VortexQueryPrimitiveRequest::expression_project_rows(
        DatasetUri::new(source.display().to_string()).unwrap(),
        ProjectionRequest::All,
        VortexExpressionProjectionRequest::new(Vec::new()),
    );
    request.structured_projection = Some(VortexStructuredProjectionRequest::new(vec![
        crate::VortexStructuredProjectionColumn::new(
            "array".into(),
            VortexStructuredProjectionExpr::ArrayLiteral(vec![ScalarValue::Int64(1)]),
        ),
    ]));
    let output = fixture.0.join("not-created.vortex");
    assert!(
        try_execute(
            &request,
            &source,
            &output,
            false,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
                .expect("explicit fixture allocation")
        )
        .unwrap()
        .is_none()
    );
    assert!(!output.exists());
    request.predicate = Some(PredicateExpr::AlwaysTrue);
    let error = try_execute(
        &request,
        &source,
        &output,
        false,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .err()
    .unwrap();
    assert!(
        error
            .to_string()
            .contains("filtered expression output requires source-column projections")
    );
    assert!(!output.exists());
    assert!(!temporary_output_path(&output).unwrap().exists());
}

#[test]
fn native_sink_plan_supports_explicit_durable_sync_opt_out() {
    let fixture = Fixture::new();
    let source = fixture.source(6);
    let request = VortexQueryPrimitiveRequest::project(
        DatasetUri::new(source.display().to_string()).unwrap(),
        ProjectionRequest::columns(vec![ColumnRef::new("shipment_sequence").unwrap()]),
    );
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 2).unwrap();

    let default_plan = prepare(&request, &source, policy).unwrap().unwrap();
    assert!(default_plan.durable_sync);
    let durable_out = fixture.0.join("durable.vortex");
    let durable_report = default_plan
        .write(&request, &durable_out, false, policy)
        .unwrap();
    assert_eq!(durable_report.rows_written, 6);

    let opt_out_plan = prepare(&request, &source, policy)
        .unwrap()
        .unwrap()
        .with_durable_sync(false);
    assert!(!opt_out_plan.durable_sync);
    let nondurable_out = fixture.0.join("nondurable.vortex");
    let nondurable_report = opt_out_plan
        .write(&request, &nondurable_out, false, policy)
        .unwrap();
    assert_eq!(nondurable_report.rows_written, 6);
    assert_eq!(read_complete(&durable_out), read_complete(&nondurable_out));
}

#[test]
fn native_sink_writes_compressed_multi_zone_layout_and_prunes_filters() {
    let fixture = Fixture::new();
    let rows = 24_576_usize;
    let source = fixture.0.join("multi-zone-source.vortex");
    let runtime = local_vortex_runtime(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    );
    let session = VortexSession::default().with_handle(runtime.handle());
    let array = StructArray::new(
        ["zone_key", "repeated_code"].into(),
        vec![
            PrimitiveArray::from_iter(0..u64::try_from(rows).unwrap()).into_array(),
            PrimitiveArray::from_iter((0..rows).map(|index| i64::try_from(index % 4).unwrap()))
                .into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .into_array();
    session
        .write_options()
        .blocking(&runtime)
        .write(
            fs::File::create(&source).unwrap(),
            ArrayIteratorAdapter::new(array.dtype().clone(), [Ok(array)].into_iter()),
        )
        .unwrap();

    let request = Fixture::request(&source);
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4).unwrap();
    let output = fixture.0.join("multi-zone-out.vortex");
    let report = execute_vortex_local_primitive_row_export_with_policy(
        &request,
        &output,
        VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        policy,
    )
    .unwrap();
    assert_eq!(report.rows_written, rows as u64);
    let evidence = report.evidence.native_array_sink.unwrap();
    assert!(
        evidence
            .metadata_fidelity
            .contains("native_btrblocks_compression_and_zoned_layout_enabled")
    );
    // Two 8-byte columns * 24,576 rows = 393,216 logical bytes; BtrBlocks
    // delta/RLE/dictionary encoding should compress well below raw logical size.
    let output_bytes = fs::metadata(&output).unwrap().len();
    assert!(
        output_bytes < 150_000,
        "expected BtrBlocks compressed output < 150KB, got {output_bytes}"
    );

    let file = runtime
        .block_on(session.open_options().open_path(&output))
        .unwrap();
    assert!(
        format!("{:?}", file.footer().layout()).contains("vortex.zoned"),
        "expected zoned layout in output footer, got {:?}",
        file.footer().layout()
    );

    let filter_request = VortexQueryPrimitiveRequest::filter_and_project(
        DatasetUri::new(output.display().to_string()).unwrap(),
        PredicateExpr::Compare {
            column: ColumnRef::new("zone_key").unwrap(),
            op: ComparisonOp::GtEq,
            value: StatValue::UInt64(20_000),
        },
        ProjectionRequest::columns(vec![ColumnRef::new("zone_key").unwrap()]),
    );
    let filtered_output = fixture.0.join("multi-zone-filtered.vortex");
    let filtered = execute_vortex_local_primitive_row_export_with_policy(
        &filter_request,
        &filtered_output,
        VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        policy,
    )
    .unwrap();
    assert_eq!(filtered.rows_written, 4_576);
}

#[test]
fn publication_generation_does_not_create_staging_in_a_replaced_parent() {
    let fixture = Fixture::new();
    let parent = fixture.0.join("approved");
    fs::create_dir(&parent).unwrap();
    let target = parent.join("output.vortex");
    let result = OwnedOutput::new_with_after_preflight(&target, false, || {
        fs::rename(&parent, fixture.0.join("previous")).unwrap();
        fs::create_dir(&parent).unwrap();
        Ok(())
    });
    let error = result.err().expect("directory changed before creation");
    assert!(
        error
            .to_string()
            .contains("parent directory identity changed")
    );
    assert_eq!(fs::read_dir(&parent).unwrap().count(), 0);
    assert_eq!(fs::read_dir(fixture.0.join("previous")).unwrap().count(), 0);
}

#[test]
fn publication_generation_does_not_publish_unverified_or_multiply_linked_files() {
    let fixture = Fixture::new();
    let target = fixture.0.join("unverified");
    let mut output = OwnedOutput::new(&target, false).unwrap();
    let path = output.temporary.clone();
    assert!(
        output
            .commit()
            .unwrap_err()
            .to_string()
            .contains("unverified")
    );
    output.checksum().unwrap();
    let alias = fixture.0.join("alias");
    fs::hard_link(&path, &alias).unwrap();
    let error = output.commit().unwrap_err();
    assert!(error.to_string().contains("single link"), "{error}");
    drop(output);
    assert!(!path.exists());
    assert!(!target.exists());
    assert!(alias.exists());
}

#[test]
fn publication_generation_requires_the_same_bytes_through_readback_and_checksum() {
    let fixture = Fixture::new();
    let target = fixture.0.join("validated.vortex");
    let mut output = OwnedOutput::new(&target, false).unwrap();
    fs::write(&output.temporary, "original").unwrap();
    let readback = output.before_readback().unwrap();
    fs::write(&output.temporary, "changed").unwrap();
    let error = output.checksum_for(readback).unwrap_err().to_string();
    assert!(error.contains("generation changed"), "{error}");
    assert!(output.commit().is_err());
    drop(output);
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 0);
}

#[test]
fn publication_generation_rejects_changes_after_checksum() {
    use std::io::Write as _;
    for same_length in [false, true] {
        let fixture = Fixture::new();
        let target = fixture.0.join("verified.vortex");
        let mut output = OwnedOutput::new(&target, false).unwrap();
        output.file.write_all(b"good").unwrap();
        let _digest = output.checksum().unwrap();
        let path = output.temporary.clone();
        let mut editor = fs::OpenOptions::new().write(true).open(&path).unwrap();
        if same_length {
            let modified = editor.metadata().unwrap().modified().unwrap();
            editor.write_all(b"oops").unwrap();
            editor
                .set_modified(modified + std::time::Duration::from_secs(5))
                .unwrap();
        } else {
            editor.set_len(2).unwrap();
        }
        let failure = output.commit().unwrap_err().to_string();
        assert!(failure.contains("generation changed"), "{failure}");
        drop(output);
        assert!(!target.exists());
        assert!(!path.exists());
    }
}

#[test]
fn publication_generation_rechecks_successful_unlink_before_reporting_a_file() {
    use std::io::Write as _;
    for replace in [false, true] {
        let fixture = Fixture::new();
        let target = fixture.0.join("published.vortex");
        let mut output = OwnedOutput::new(&target, false).unwrap();
        output.file.write_all(b"verified").unwrap();
        output.checksum().unwrap();
        let failure = output
            .commit_with_unlink(|temporary| {
                fs::remove_file(temporary)?;
                if replace {
                    fs::remove_file(&target)?;
                }
                fs::write(&target, b"foreign")
            })
            .unwrap_err()
            .to_string();
        assert!(failure.contains("published"), "{failure}");
        assert!(failure.contains(target.to_str().unwrap()), "{failure}");
        drop(output);
        assert_eq!(fs::read(target).unwrap(), b"foreign");
        assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
    }
}
