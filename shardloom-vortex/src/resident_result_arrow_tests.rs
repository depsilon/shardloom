use super::*;
use crate::{
    VortexLocalPrimitiveExecutionPolicy,
    local_primitives::prepared_relational::prepare_relational_with_schema_in_session,
    relational_query::{VortexRelationalPlan, VortexRelationalScan},
    resident_memory_source::ResidentMemorySource,
    resident_session::ResidentVortexSession,
};
use arrow_array::{
    BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float64Array, Int8Array, Int16Array,
    Int64Array, ListArray, StringArray, TimestampMicrosecondArray, UInt64Array, types::Int16Type,
};
use shardloom_core::{DatasetUri, ExecutionResourceOrigin, ExecutionResources};
use shardloom_plan::ProjectionRequest;

#[path = "resident_variant_lifecycle_tests.rs"]
mod variant_lifecycle;

#[path = "resident_uuid_lifecycle_tests.rs"]
mod uuid_lifecycle;

fn batch(columns: Vec<(&str, ArrowArrayRef)>, nullable: bool) -> RecordBatch {
    let fields = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), nullable))
        .collect::<Vec<_>>();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns.into_iter().map(|(_, array)| array).collect(),
    )
    .unwrap()
}

fn native(input: RecordBatch, bytes: u64) -> (Arc<OwnedVortexResultBatch>, ResidentVortexSession) {
    let session = ResidentVortexSession::new(bytes, 1).unwrap();
    let source = ResidentMemorySource::from_arrow_record_batch(
        &session,
        input,
        &CancellationToken::default(),
    )
    .unwrap();
    let resources =
        ExecutionResources::from_bytes(bytes, 1, ExecutionResourceOrigin::ExecutionCall).unwrap();
    let policy = VortexLocalPrimitiveExecutionPolicy::from_resources(resources).unwrap();
    let uri = DatasetUri::new("memory://native-arrow-result").unwrap();
    let prepared = prepare_relational_with_schema_in_session(policy, &session, |schemas| {
        schemas.register_memory_source(uri.clone(), |_| Ok(source.clone()))?;
        Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: uri,
            projection: ProjectionRequest::All,
            predicate: None,
        }))
    })
    .unwrap();
    let completed = prepared
        .execute_native(&CancellationToken::default())
        .unwrap();
    assert_eq!(completed.execution.runtime.prepared_source_opens, 0);
    (Arc::new(completed.result), session)
}

#[test]
fn native_variant_arrow_result_preserves_identity_encoded_values_and_final_child_owner() {
    use parquet_variant::{Variant, VariantBuilder};
    let encoded = [
        Variant::Int64(i64::MIN),
        Variant::Null,
        Variant::Double(-0.0),
    ]
    .into_iter()
    .map(|value| VariantBuilder::new().with_value(value).finish())
    .collect::<Vec<_>>();
    let metadata: ArrowArrayRef = Arc::new(BinaryArray::from_iter_values(
        encoded.iter().map(|(metadata, _)| metadata.as_slice()),
    ));
    let values: ArrowArrayRef = Arc::new(BinaryArray::from_iter_values(
        encoded.iter().map(|(_, value)| value.as_slice()),
    ));
    let field = crate::native_variant::arrow::field("payload", true);
    let DataType::Struct(fields) = field.data_type() else {
        unreachable!()
    };
    let payload: ArrowArrayRef = Arc::new(arrow_array::StructArray::new(
        fields.clone(),
        vec![metadata, values],
        Some(vec![true, true, false].into()),
    ));
    let input = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![payload]).unwrap();
    let (result, session) = native(input.clone(), 32 << 20);
    let memory = session.memory().clone();
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    assert_eq!(stream.schema(), input.schema());
    let output = stream.next_batch().unwrap().unwrap();
    assert_eq!(output, input);
    assert!(stream.next_batch().unwrap().is_none());
    let retained = output.column(0).as_struct().column(1).clone();
    drop((stream, output, result, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    assert_eq!(retained.as_binary::<i32>().value(1), &[0]);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_variant_shredded_objects_keep_raw_residuals_and_floating_bits() {
    use parquet_variant::{Variant, VariantBuilder};
    let bits = 0x7ff8_0000_0000_0042;
    let mut builder = VariantBuilder::new().with_field_names(["score", "extra"]);
    let mut object = builder.new_object();
    object.insert("extra", Variant::Int64(7));
    object.finish();
    let (metadata, residual) = builder.finish();
    let row_count = 5;
    let schema_fields = |items: Vec<(&str, ArrowArrayRef)>| {
        let fields = items
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect::<Vec<_>>();
        (
            fields.into(),
            items
                .into_iter()
                .map(|(_, array)| array)
                .collect::<Vec<_>>(),
        )
    };
    let (fields, columns) = schema_fields(vec![
        (
            "value",
            Arc::new(BinaryArray::from(vec![None::<&[u8]>; row_count])),
        ),
        (
            "typed_value",
            Arc::new(Float64Array::from(vec![
                Some(1.5),
                Some(-0.0),
                Some(f64::from_bits(bits)),
                None,
                None,
            ])),
        ),
    ]);
    let score: ArrowArrayRef = Arc::new(arrow_array::StructArray::new(fields, columns, None));
    let (fields, columns) = schema_fields(vec![("score", score)]);
    let typed: ArrowArrayRef = Arc::new(arrow_array::StructArray::new(
        fields,
        columns,
        Some(vec![true, true, true, false, false].into()),
    ));
    let metadata: ArrowArrayRef =
        Arc::new(BinaryArray::from_vec(vec![metadata.as_slice(); row_count]));
    let raw: ArrowArrayRef = Arc::new(BinaryArray::from(vec![
        None,
        Some(residual.as_slice()),
        None,
        None,
        Some(&[255][..]),
    ]));
    let fields = vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, true),
        Field::new("typed_value", typed.data_type().clone(), true),
    ];
    let payload: ArrowArrayRef = Arc::new(arrow_array::StructArray::new(
        fields.into(),
        vec![metadata, raw, typed],
        Some(vec![true, true, true, true, false].into()),
    ));
    let field = crate::native_variant::arrow::field("payload", true)
        .with_data_type(payload.data_type().clone());
    let input = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![payload]).unwrap();
    let (result, session) = native(input, 32 << 20);
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    let output = stream.next_batch().unwrap().unwrap();
    let payload = output.column(0).as_struct();
    for (row, expected) in [1.5_f64.to_bits(), (-0.0_f64).to_bits(), bits]
        .into_iter()
        .enumerate()
    {
        let value = Variant::try_new(
            payload.column(0).as_binary::<i32>().value(row),
            payload.column(1).as_binary::<i32>().value(row),
        )
        .unwrap();
        let object = value.as_object().unwrap();
        let Variant::Double(score) = object.get("score").unwrap() else {
            panic!("expected a double")
        };
        assert_eq!(score.to_bits(), expected);
        assert_eq!(object.get("extra"), (row == 1).then_some(Variant::Int64(7)));
    }
    assert!(payload.is_valid(3));
    // An absent raw value with no shredded value denotes Variant null. Its
    // outer struct is still valid, unlike the SQL-null row immediately after it.
    assert_eq!(
        Variant::try_new(
            payload.column(0).as_binary::<i32>().value(3),
            payload.column(1).as_binary::<i32>().value(3),
        )
        .unwrap(),
        Variant::Null
    );
    assert!(payload.is_null(4));
    drop((stream, output, result));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn native_arrow_export_keeps_rich_types_and_full_domain_values_without_rows() {
    let input = rich_type_arrow_fixture();
    let (result, session) = native(input.clone(), 64 << 20);
    let memory = session.memory().clone();
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    assert_eq!(stream.schema(), input.schema());
    let exported = stream.next_batch().unwrap().unwrap();
    assert_eq!(exported, input);
    assert!(stream.next_batch().unwrap().is_none());
    let report = stream.report();
    assert!(report.complete && report.shared_native_buffer_bytes > 0);
    assert_eq!(report.output_rows, 3);
    assert_eq!(report.output_batches, 1);
    assert!(report.converted_buffer_capacity_bytes > 0);
    drop((stream, result, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    assert_eq!(exported, input);
    assert_eq!(
        exported
            .column(4)
            .as_primitive::<arrow_array::types::Float64Type>()
            .value(0)
            .to_bits(),
        (-0.0_f64).to_bits()
    );
    drop(exported);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_variant_dictionary_arrow_import_preserves_extension_nulls_and_order() {
    use arrow_array::{DictionaryArray, types::Int8Type};
    use parquet_variant::{Variant, VariantBuilder};
    let encoded = [Variant::from("first"), Variant::Null, Variant::Int64(42)]
        .into_iter()
        .map(|value| VariantBuilder::new().with_value(value).finish())
        .collect::<Vec<_>>();
    let field = crate::native_variant::arrow::field("payload", true);
    let DataType::Struct(fields) = field.data_type() else {
        unreachable!()
    };
    let values: ArrowArrayRef = Arc::new(arrow_array::StructArray::new(
        fields.clone(),
        vec![
            Arc::new(BinaryArray::from_iter_values(
                encoded.iter().map(|row| row.0.as_slice()),
            )),
            Arc::new(BinaryArray::from_iter_values(
                encoded.iter().map(|row| row.1.as_slice()),
            )),
        ],
        None,
    ));
    let dictionary: ArrowArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(2), None, Some(1), Some(0), Some(2)]),
            values,
        )
        .unwrap(),
    );
    let field = field.with_data_type(dictionary.data_type().clone());
    let input = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![dictionary]).unwrap();
    let (result, session) = native(input, 32 << 20);
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    assert_eq!(
        stream
            .schema()
            .field(0)
            .metadata()
            .get("ARROW:extension:name")
            .unwrap(),
        "arrow.parquet.variant"
    );
    let output = stream.next_batch().unwrap().unwrap();
    let values = output.column(0).as_struct();
    for (row, expected) in [
        Some(Variant::Int64(42)),
        None,
        Some(Variant::Null),
        Some(Variant::from("first")),
        Some(Variant::Int64(42)),
    ]
    .into_iter()
    .enumerate()
    {
        if let Some(expected) = expected {
            assert!(values.is_valid(row));
            assert_eq!(
                Variant::try_new(
                    values.column(0).as_binary::<i32>().value(row),
                    values.column(1).as_binary::<i32>().value(row)
                )
                .unwrap(),
                expected
            );
        } else {
            assert!(values.is_null(row));
        }
    }
    drop((stream, output, result));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn rich_type_arrow_fixture() -> RecordBatch {
    let long_text = "λ".repeat(65_537);
    let long_name = "exact_nested_field_".repeat(20);
    let structure = arrow_array::StructArray::new(
        vec![Field::new(&long_name, DataType::Int16, true)].into(),
        vec![Arc::new(Int16Array::from(vec![
            Some(i16::MIN),
            Some(i16::MAX),
            None,
        ]))],
        Some(vec![true, true, false].into()),
    );
    batch(
        vec![
            (
                "i8",
                Arc::new(Int8Array::from(vec![Some(i8::MIN), Some(i8::MAX), None])),
            ),
            (
                "i64",
                Arc::new(Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX), None])),
            ),
            (
                "u64",
                Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(0), None])),
            ),
            (
                "flag",
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
            ),
            (
                "real",
                Arc::new(Float64Array::from(vec![
                    Some(-0.0),
                    Some(f64::MIN_POSITIVE),
                    None,
                ])),
            ),
            (
                "text",
                Arc::new(StringArray::from(vec![
                    Some(long_text.as_str()),
                    Some("\0猫"),
                    None,
                ])),
            ),
            (
                "binary",
                Arc::new(BinaryArray::from(vec![
                    Some(&b"\0\xffA"[..]),
                    Some(&b""[..]),
                    None,
                ])),
            ),
            (
                "amount",
                Arc::new(
                    Decimal128Array::from(vec![
                        Some(10_i128.pow(38) - 1),
                        Some(1 - 10_i128.pow(38)),
                        None,
                    ])
                    .with_precision_and_scale(38, 6)
                    .unwrap(),
                ),
            ),
            (
                "date",
                Arc::new(Date32Array::from(vec![
                    Some(i32::MIN),
                    Some(i32::MAX),
                    None,
                ])),
            ),
            (
                "time",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(i64::MIN),
                    Some(i64::MAX),
                    None,
                ])),
            ),
            (
                "list",
                Arc::new(ListArray::from_iter_primitive::<Int16Type, _, _>([
                    Some(vec![Some(i16::MIN), None, Some(i16::MAX)]),
                    Some(vec![]),
                    None,
                ])),
            ),
            ("record", Arc::new(structure)),
        ],
        true,
    )
}

#[test]
fn native_arrow_export_shares_large_primitive_results_and_checks_every_value() {
    let rows = 131_073_i64;
    let names = (0..9)
        .map(|column| format!("value_{column}"))
        .collect::<Vec<_>>();
    let fields = names
        .iter()
        .enumerate()
        .map(|(column, name)| {
            (
                name.as_str(),
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|row| row * 17 - i64::try_from(column).unwrap()),
                )) as ArrowArrayRef,
            )
        })
        .collect::<Vec<_>>();
    let (result, session) = native(batch(fields, false), 128 << 20);
    assert!(result.logical_buffer_bytes() > 8 << 20);
    let memory = session.memory().clone();
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    let mut all = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        all.push(batch);
    }
    let report = stream.report();
    assert!(report.complete);
    assert_eq!(report.output_rows, u64::try_from(rows).unwrap());
    assert_eq!(report.converted_buffer_capacity_bytes, 0);
    assert_eq!(
        report.shared_native_buffer_bytes,
        u64::try_from(rows).unwrap() * 9 * 8
    );
    assert_eq!(
        report.referenced_arrow_buffer_bytes,
        report.shared_native_buffer_bytes
    );
    drop((stream, result, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    let mut row = 0_i64;
    for batch in &all {
        for (column, array) in batch.columns().iter().enumerate() {
            let values = array.as_primitive::<arrow_array::types::Int64Type>();
            for (offset, value) in values.values().iter().enumerate() {
                assert_eq!(
                    *value,
                    (row + i64::try_from(offset).unwrap()) * 17 - i64::try_from(column).unwrap()
                );
            }
        }
        row += i64::try_from(batch.num_rows()).unwrap();
    }
    assert_eq!(row, rows);
    drop(all);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_arrow_export_empty_slices_keep_metadata_and_buffer_owners() {
    for rows in [0, 11] {
        for boolean in [false, true] {
            let input: ArrowArrayRef = if boolean {
                Arc::new(BooleanArray::from_iter(
                    (0..rows).map(|row| Some(row % 2 == 0)),
                ))
            } else {
                Arc::new(Int64Array::from_iter_values(0..rows))
            };
            let (result, session) = native(batch(vec![("value", input)], false), 1 << 20);
            let memory = session.memory().clone();
            let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
            let output = stream.next_batch().unwrap().unwrap();
            assert_eq!(output.num_rows(), usize::try_from(rows).unwrap());
            assert!(stream.next_batch().unwrap().is_none());
            let field = output.column(0).slice(0, 0);
            let hidden = field.to_data().buffers()[0].clone();
            drop((field, output, stream, result, session));
            assert!(
                memory.snapshot().reserved_bytes > 0,
                "rows={rows}, boolean={boolean}"
            );
            drop(hidden);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn native_arrow_export_resource_denial_and_cancellation_allow_new_export() {
    let (result, session) = native(
        batch(
            vec![("n", Arc::new(Int64Array::from_iter_values(0..4099)))],
            false,
        ),
        2 << 20,
    );
    let memory = session.memory().clone();
    let baseline = memory.snapshot().reserved_bytes;
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    let available = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
    let occupied = memory.reserve(available).unwrap();
    assert!(stream.next_batch().is_err());
    assert_eq!(stream.report().output_batches, 0);
    assert!(stream.next_batch().is_err());
    drop((stream, occupied));
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
    let token = CancellationToken::default();
    let mut stream = result.arrow_batches(token.clone()).unwrap();
    let first = stream.next_batch().unwrap().unwrap();
    token.cancel();
    assert!(stream.next_batch().is_err());
    assert!(!stream.report().complete);
    drop((stream, first));
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
    let mut retry = result.arrow_batches(CancellationToken::default()).unwrap();
    let mut rows = 0;
    while let Some(batch) = retry.next_batch().unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 4099);
    assert!(retry.report().complete);
    drop((retry, result, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_arrow_borrowed_export_rejects_a_foreign_execution_owner() {
    let (result, session) = native(
        batch(
            vec![("n", Arc::new(Int64Array::from(vec![1, 2, 3])))],
            false,
        ),
        2 << 20,
    );
    let foreign = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let mut stream = result.arrow_batches(CancellationToken::default()).unwrap();
    let error = foreign
        .with_native_execution_context(&CancellationToken::default(), |context| {
            stream.next_batch_in_context(context)
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("different session"));
    assert_eq!(stream.report().output_batches, 0);
    assert_eq!(session.snapshot().completed_executions, 1);
    assert_eq!(foreign.shared_memory_pool().snapshot().reserved_bytes, 0);
}

#[test]
fn native_arrow_ipc_stream_roundtrips_batches_empty_and_cancels_cleanly() {
    let input = batch(
        vec![
            ("id", Arc::new(Int64Array::from(vec![10, 20, 30]))),
            (
                "label",
                Arc::new(StringArray::from(vec![Some("a"), None, Some("c")])),
            ),
        ],
        true,
    );
    let (result, session) = native(input.clone(), 16 << 20);
    let memory = session.memory().clone();
    let mut encoded = Vec::new();
    let bytes = result
        .write_arrow_ipc_stream(&mut encoded, &CancellationToken::default())
        .unwrap();
    assert_eq!(bytes, u64::try_from(encoded.len()).unwrap());
    let reader = arrow_ipc::reader::StreamReader::try_new(encoded.as_slice(), None).unwrap();
    assert_eq!(reader.schema(), input.schema());
    let decoded = reader.collect::<std::result::Result<Vec<_>, _>>().unwrap();
    assert_eq!(decoded, vec![input]);

    let cancelled = CancellationToken::default();
    cancelled.cancel();
    let mut canceled_buf = Vec::new();
    assert!(
        result
            .write_arrow_ipc_stream(&mut canceled_buf, &cancelled)
            .is_err()
    );
    assert_eq!(canceled_buf, [] as [u8; 0]);
    drop((result, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let empty_input = batch(
        vec![("n", Arc::new(Int64Array::from(Vec::<i64>::new())))],
        false,
    );
    let (empty_result, empty_session) = native(empty_input.clone(), 8 << 20);
    let empty_memory = empty_session.memory().clone();
    let mut empty_encoded = Vec::new();
    let empty_bytes = empty_result
        .write_arrow_ipc_stream(&mut empty_encoded, &CancellationToken::default())
        .unwrap();
    assert_eq!(empty_bytes, u64::try_from(empty_encoded.len()).unwrap());
    let empty_reader =
        arrow_ipc::reader::StreamReader::try_new(empty_encoded.as_slice(), None).unwrap();
    assert_eq!(empty_reader.schema(), empty_input.schema());
    let empty_batches = empty_reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    let total_rows: usize = empty_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total_rows, 0);
    drop((empty_result, empty_session));
    assert_eq!(empty_memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bounded_ipc_vec_accounts_for_capacity_and_reallocation_overlap() {
    use std::io::Write as _;

    let pool = LiveMemoryPool::new(512).unwrap();
    let mut vec_sink = BoundedIpcVec {
        bytes: Vec::new(),
        lease: pool.reserve(0).unwrap(),
        max_bytes: 256,
    };
    vec_sink.write_all(&[1_u8; 60]).unwrap();
    let first_cap = vec_sink.bytes.capacity() as u64;
    assert!(first_cap >= 60);
    assert_eq!(vec_sink.lease.bytes(), first_cap);
    assert_eq!(pool.snapshot().reserved_bytes, first_cap);

    // Growing requires reserving old + new capacity during reallocation, which is bounded
    // against max_bytes and the shared LiveMemoryPool peak.
    vec_sink.write_all(&[2_u8; 60]).unwrap();
    let second_cap = vec_sink.bytes.capacity() as u64;
    assert!(second_cap >= 120);
    assert_eq!(vec_sink.lease.bytes(), second_cap);
    assert!(pool.snapshot().peak_reserved_bytes >= first_cap + second_cap);

    // Tight pool denies growth whose reallocation overlap would exceed pool capacity.
    let occupied = pool
        .reserve(pool.snapshot().limit_bytes - pool.snapshot().reserved_bytes)
        .unwrap();
    assert!(vec_sink.write_all(&[3_u8; 100]).is_err());
    assert_eq!(vec_sink.lease.bytes(), second_cap);
    drop((vec_sink, occupied));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}
