//! Check the physical offsets on disk, then consume the same files via ordinary ranking.
use super::*;
use crate::physical_encoding_inventory::{
    PhysicalEncodingInspectionLimits, inspect_physical_encodings,
};
use crate::vortex_ingest::{
    VortexPreparedStateColumnarStreamWriteRequest,
    write_flat_columnar_vortex_prepared_state_streaming,
};
use std::path::Path;

fn inventory(path: &Path) -> Value {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(path).unwrap();
    source
        .with_native_execution_controlled(&CancellationToken::default(), |file, context| {
            context
                .runtime()
                .block_on(inspect_physical_encodings(
                    file,
                    PhysicalEncodingInspectionLimits::default(),
                ))
                .map_err(crate::local_primitives::vortex_error)
        })
        .unwrap()
}

fn write_source(input: &Indexed, path: &Path, direct: bool) {
    if direct {
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        let plan = input.with_policy(policy, |scan| scan);
        let before = plan.snapshot().memory.reserved_bytes;
        plan.write(path, Format::Vortex, false).unwrap();
        assert_eq!(plan.snapshot().memory.reserved_bytes, before);
    } else {
        let stream =
            crate::stream_flat_arrow_ipc_columnar_source(&input.0.join("source.arrow"), 10_000)
                .unwrap();
        let request = VortexPreparedStateColumnarStreamWriteRequest::new(
            path,
            stream,
            shardloom_core::ExecutionResources::from_gib(
                1,
                1,
                shardloom_core::ExecutionResourceOrigin::ExecutionCall,
            )
            .unwrap(),
        )
        .shared_native_memory_budget_bytes(64 << 20);
        let report = write_flat_columnar_vortex_prepared_state_streaming(request).unwrap();
        assert!(
            report
                .writer_layout_strategy_applied
                .contains("nested_offset_policy=budgeted_resident_width")
        );
        assert_eq!(report.shared_native_memory.unwrap().final_reserved_bytes, 0);
    }
}

fn assert_offset_type(inventory: &Value, column: &str, child: &Value, dtype: &str) {
    let mut count = 0;
    for leaf in inventory["flat_references"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|leaf| {
            leaf["column_path"] == json!([column]) && leaf["auxiliary_path"] == json!([])
        })
    {
        let nodes = leaf["stored_array_nodes"].as_array().unwrap();
        let offset = nodes
            .iter()
            .find(|node| node["physical_child_path"] == *child)
            .unwrap();
        assert_eq!(offset["encoding_id"], "vortex.primitive");
        assert_eq!(offset["dtype"], dtype, "{column}: {child}");
        count += 1;
    }
    assert!(count > 0);
}

#[test]
fn native_list_offsets_keep_validity_and_resident_top_k_values_for_both_origins() {
    let input = Indexed::new();
    let output = Indexed::new();
    let batches = (0..4).map(|i| batch(i * 2048, 2048)).collect::<Vec<_>>();
    input.write("source.arrow", &batches, None);
    for direct in [true, false] {
        let path = output.0.join(format!("list-{direct}.vortex"));
        write_source(&input, &path, direct);
        assert_offset_type(&inventory(&path), "items", &json!(["offsets"]), "u16");
        let mut scan = native_scan(&path);
        let VortexRelationalPlan::Scan(source) = &mut scan else {
            unreachable!()
        };
        source.projection = ProjectionRequest::Columns(
            ["id", "key", "tie", "items"]
                .map(|field| ColumnRef::new(field).unwrap())
                .to_vec(),
        );
        let plan = limit(
            sorted(
                scan,
                vec![
                    key("key", true, NullOrder::Last),
                    key("tie", true, NullOrder::Last),
                ],
            ),
            3,
            31,
        );
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        let prepared = prepare_relational(&plan, policy).unwrap();
        #[cfg(debug_assertions)]
        let work = crate::local_primitives::native_relational_observation::Session::start();
        let actual = native_rows(prepared, 1, 8192);
        #[cfg(debug_assertions)]
        {
            let calls = work.finish();
            assert_eq!(calls.payload_validation_scalar_calls, 0);
            assert_eq!(calls.sort_streaming_prefix_rows_validated, 8192);
            assert_eq!(calls.sort_streaming_prefix_rows_copied, 34);
        }
        let mut expected = reference((0..8192).collect(), true, NullOrder::Last, 3, 31);
        for row in &mut expected {
            row.as_object_mut()
                .unwrap()
                .retain(|key, _| matches!(key.as_str(), "id" | "key" | "tie" | "items"));
        }
        assert_eq!(actual, expected);
    }
}

#[test]
fn committed_record_preserves_parent_and_child_nulls_and_text_ownership() {
    const ROWS: i64 = 1024;
    let input = Indexed::new();
    let output = Indexed::new();
    let score = |row| (row % 7 != 0).then_some(row * 3);
    let label = |row| match row % 5 {
        0 => None,
        1 => Some(""),
        2 => Some("東京"),
        3 => Some("a'b"),
        _ => Some("a-δ"),
    };
    let detail = ArrowStructArray::new(
        vec![
            Field::new("score", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
        ]
        .into(),
        vec![
            Arc::new(Int64Array::from_iter((0..ROWS).map(score))),
            Arc::new(StringArray::from_iter((0..ROWS).map(label))),
        ],
        Some(NullBuffer::from(
            (0..ROWS).map(|i| i % 3 != 0).collect::<Vec<_>>(),
        )),
    );
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..ROWS)) as arrow_array::ArrayRef,
        ),
        ("detail", Arc::new(detail)),
    ])
    .unwrap();
    input.write("source.arrow", &[batch], None);
    for direct in [true, false] {
        let path = output.0.join(format!("record-{direct}.vortex"));
        write_source(&input, &path, direct);
        assert_offset_type(
            &inventory(&path),
            "detail",
            &json!(["label", "offsets"]),
            "u16",
        );
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
        let prepared = prepare_relational(&native_scan(&path), policy).unwrap();
        let pool = prepared.session.shared_memory_pool();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        let actual = json_rows(&result);
        let expected = (0..ROWS).map(|i| json!({
            "id": i, "detail": (i % 3 != 0).then(|| json!({"score": score(i), "label": label(i)})),
        })).collect::<Vec<_>>();
        assert_eq!(actual, expected);
        drop((result, prepared));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}
