use super::*;
use crate::{
    VortexLocalPrimitiveExecutionPolicy,
    local_primitives::prepared_relational::prepare_relational_with_schema_in_session,
    relational_query::{VortexRelationalPlan, VortexRelationalScan},
    resident_memory_source::MemoryBatchSourceBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array,
    Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray, StringArray,
    TimestampMicrosecondArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array, types::Int16Type,
};
use arrow_schema::{DataType, Field, Schema};
use shardloom_core::{DatasetUri, ExecutionResourceOrigin, ExecutionResources};
use shardloom_plan::ProjectionRequest;
use vortex::array::arrays::PrimitiveArray;

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let schema = Schema::new(
        columns
            .iter()
            .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
            .collect::<Vec<_>>(),
    );
    RecordBatch::try_new(
        Arc::new(schema),
        columns.into_iter().map(|(_, array)| array).collect(),
    )
    .unwrap()
}

#[test]
fn local_file_dictionary_intake_preserves_float_bits_and_owned_credits() {
    use arrow_array::{DictionaryArray, types::Int8Type};
    use shardloom_core::FloatPolicy;
    use vortex::array::{
        VortexSessionExecute as _,
        arrays::{Struct, struct_::StructArraySlotsExt as _},
    };
    let bits = [0xfff0_0000_0000_0042_u64, 0x8000_0000_0000_0000, 0];
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![Some(0), Some(1), Some(2), None, Some(3)]),
            Arc::new(Float64Array::from(vec![
                Some(f64::from_bits(bits[0])),
                Some(f64::from_bits(bits[1])),
                Some(f64::from_bits(bits[2])),
                None,
            ])),
        )
        .unwrap(),
    );
    let input = batch(vec![("value", dictionary)]);
    let session =
        ResidentVortexSession::new_with_float_policy(4 << 20, 1, FloatPolicy::Extended).unwrap();
    let source = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            ResidentMemorySource::from_local_arrow_with_ownership(
                &session,
                input.clone(),
                context,
                arrow_ownership::ArrowOwnershipPolicy::ValidatedCopy,
            )
        })
        .unwrap();
    assert!(source.intake_columnar_buffer_bytes_copied() > 0);
    drop(input);
    session
        .with_native_session(|native, _| {
            let mut execution = native.create_execution_ctx();
            let field = source.0.array.as_::<Struct>().fields()[0].clone();
            assert_eq!(field.encoding_id().as_str(), "vortex.dict");
            for (row, expected) in bits.into_iter().enumerate() {
                let actual =
                    f64::try_from(&field.execute_scalar(row, &mut execution).unwrap()).unwrap();
                assert_eq!(actual.to_bits(), expected);
            }
            for row in [3, 4] {
                assert!(field.execute_scalar(row, &mut execution).unwrap().is_null());
            }
            Ok(())
        })
        .unwrap();
    assert!(session.snapshot().memory.reserved_bytes > 0);
    drop(source);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn local_file_dictionary_intake_preserves_strict_domain_and_schema_refusals() {
    use arrow_array::{DictionaryArray, types::Int8Type};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    // Ingest's strict contract validates the complete dictionary value domain,
    // including a nonfinite value that no row references.
    let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::INFINITY]));
    let dictionary: ArrayRef =
        Arc::new(DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0]), values).unwrap());
    let error = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            ResidentMemorySource::from_local_arrow_with_ownership(
                &session,
                batch(vec![("value", dictionary)]),
                context,
                arrow_ownership::ArrowOwnershipPolicy::ValidatedCopy,
            )
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("non-finite"));
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    for dtype in [
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean)),
        DataType::Dictionary(
            Box::new(DataType::Int8),
            Box::new(DataType::Decimal128(8, 2)),
        ),
        DataType::Struct(
            vec![Field::new(
                "child",
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Float64)),
                true,
            )]
            .into(),
        ),
    ] {
        let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let field = Field::new("value", dtype.clone(), true);
                assert!(schema_metadata_bytes(&field, Origin::LocalFile, context).is_err());
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn direct_columnar_intake_keeps_exact_types_nulls_and_endpoint_values() {
    let input = rich_columnar_intake_fixture();
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let source = ResidentMemorySource::from_arrow_record_batch(
        &session,
        input.clone(),
        &CancellationToken::default(),
    )
    .unwrap();
    assert_eq!(source.intake_payload_bytes_copied(), 0);
    assert_eq!(
        source.intake_columnar_buffer_bytes_copied(),
        arrow_ownership::batch_copy_buffer_bytes(&input).unwrap()
    );
    let expected_dtype = session
        .with_native_session(|native, _| {
            native
                .arrow()
                .from_arrow_schema(input.schema().as_ref())
                .map_err(native_error)
        })
        .unwrap();
    assert_eq!(source.dtype(), &expected_dtype);
    let names = input
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let names = names.iter().map(String::as_str).collect::<Vec<_>>();
    let result = source
        .prepare_projection(&names, None, None)
        .unwrap()
        .execute()
        .unwrap();
    let values: serde_json::Value = serde_json::from_str(result.values_json.value()).unwrap();
    assert_eq!(
        values[0],
        serde_json::json!({
            "i8":i8::MIN,"i16":i16::MIN,"i32":i32::MIN,"i64":i64::MIN,
            "u8":u8::MAX,"u16":u16::MAX,"u32":u32::MAX,"u64":u64::MAX,
            "f32":-0.0,"f64":1.25,"flag":true,"text":"λ\0猫","binary":"00ff41",
            "decimal":"decimal128(38,2):12345678901234567890123456789012345678",
            "date":i32::MIN,"instant":i64::MAX,"items":[i16::MIN,null,i16::MAX]
        })
    );
    assert!(
        values[1]
            .as_object()
            .unwrap()
            .values()
            .all(serde_json::Value::is_null)
    );
    drop((source, result));
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

fn rich_columnar_intake_fixture() -> RecordBatch {
    batch(vec![
        ("i8", Arc::new(Int8Array::from(vec![Some(i8::MIN), None]))),
        (
            "i16",
            Arc::new(Int16Array::from(vec![Some(i16::MIN), None])),
        ),
        (
            "i32",
            Arc::new(Int32Array::from(vec![Some(i32::MIN), None])),
        ),
        (
            "i64",
            Arc::new(Int64Array::from(vec![Some(i64::MIN), None])),
        ),
        ("u8", Arc::new(UInt8Array::from(vec![Some(u8::MAX), None]))),
        (
            "u16",
            Arc::new(UInt16Array::from(vec![Some(u16::MAX), None])),
        ),
        (
            "u32",
            Arc::new(UInt32Array::from(vec![Some(u32::MAX), None])),
        ),
        (
            "u64",
            Arc::new(UInt64Array::from(vec![Some(u64::MAX), None])),
        ),
        ("f32", Arc::new(Float32Array::from(vec![Some(-0.0), None]))),
        ("f64", Arc::new(Float64Array::from(vec![Some(1.25), None]))),
        ("flag", Arc::new(BooleanArray::from(vec![Some(true), None]))),
        (
            "text",
            Arc::new(StringArray::from(vec![Some("λ\0猫"), None])),
        ),
        (
            "binary",
            Arc::new(BinaryArray::from(vec![Some(&b"\0\xffA"[..]), None])),
        ),
        (
            "decimal",
            Arc::new(
                Decimal128Array::from(vec![
                    Some(12_345_678_901_234_567_890_123_456_789_012_345_678_i128),
                    None,
                ])
                .with_precision_and_scale(38, 2)
                .unwrap(),
            ),
        ),
        (
            "date",
            Arc::new(Date32Array::from(vec![Some(i32::MIN), None])),
        ),
        (
            "instant",
            Arc::new(TimestampMicrosecondArray::from(vec![Some(i64::MAX), None])),
        ),
        (
            "items",
            Arc::new(ListArray::from_iter_primitive::<Int16Type, _, _>([
                Some(vec![Some(i16::MIN), None, Some(i16::MAX)]),
                None,
            ])),
        ),
    ])
}

#[test]
fn direct_columnar_large_batches_execute_all_values_with_one_resource_owner() {
    let rows = 131_073_i64;
    let resources =
        ExecutionResources::from_bytes(64 << 20, 1, ExecutionResourceOrigin::ExecutionCall)
            .unwrap();
    let policy = VortexLocalPrimitiveExecutionPolicy::from_resources(resources).unwrap();
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let mut builder =
        MemoryBatchSourceBuilder::new(&session, CancellationToken::default()).unwrap();
    for range in [0..65_539, 65_539..rows] {
        let values = Int64Array::from_iter_values(range.map(|n| n * 17 - 9));
        builder
            .push_arrow(batch(vec![("n", Arc::new(values))]))
            .unwrap();
    }
    let source = builder.finish().unwrap();
    assert_eq!(source.row_count(), usize::try_from(rows).unwrap());
    assert_eq!(
        source.intake_columnar_buffer_bytes_copied(),
        u64::try_from(rows).unwrap() * 8
    );
    let uri = DatasetUri::new("memory://columnar-large").unwrap();
    let prepared = prepare_relational_with_schema_in_session(policy, &session, |schemas| {
        schemas.register_memory_source(uri.clone(), |_| Ok(source.clone()))?;
        Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: uri,
            projection: ProjectionRequest::All,
            predicate: None,
        }))
    })
    .unwrap();
    let result = prepared
        .execute_native(&CancellationToken::default())
        .unwrap();
    assert_eq!(result.result.row_count(), u64::try_from(rows).unwrap());
    assert_eq!(result.execution.runtime.prepared_source_opens, 0);
    let mut context = result.result.create_execution_ctx();
    let memory = session.memory().clone();
    drop((prepared, source, session));
    let mut row = 0_i64;
    for batch in result.result.arrays() {
        let values = crate::local_primitives::logical_field_from_native_array(batch, "n")
            .unwrap()
            .execute::<PrimitiveArray>(&mut context)
            .unwrap();
        for value in values.as_slice::<i64>() {
            assert_eq!(*value, row * 17 - 9);
            row += 1;
        }
    }
    assert_eq!(row, rows);
    drop((result, context));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn direct_columnar_slice_and_child_alias_retain_schema_and_buffer_credit() {
    for slice in [(1, 2), (1, 0)] {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let input = batch(vec![(
            "n",
            Arc::new(Int64Array::from(vec![Some(7), None, Some(9), Some(11)])),
        )])
        .slice(slice.0, slice.1);
        let input_pointer = input.column(0).to_data().buffers()[0].as_ptr();
        let source = ResidentMemorySource::from_arrow_record_batch(
            &session,
            input,
            &CancellationToken::default(),
        )
        .unwrap();
        let field = source.0.array.slots()[1].as_ref().unwrap().clone();
        assert_ne!(field.buffers()[0].as_ptr(), input_pointer);
        let hidden = field.buffers()[0].clone();
        let witness = Arc::downgrade(source.0.metadata.as_ref().unwrap());
        drop((source, field, session));
        assert!(witness.upgrade().is_some());
        assert!(memory.snapshot().reserved_bytes > 0);
        drop(hidden);
        assert!(witness.upgrade().is_none());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn direct_columnar_borrowed_context_rejects_another_session_before_intake() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let foreign = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let input = batch(vec![("n", Arc::new(Int64Array::from(vec![Some(7), None])))]);
    let error = foreign
        .with_native_execution_context(&CancellationToken::default(), |context| {
            ResidentMemorySource::from_arrow_in_context(&session, input, context, true)
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("different session"));
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    assert_eq!(foreign.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn direct_columnar_intake_validates_later_values_before_any_payload_admission() {
    use arrow_ownership::ArrowOwnershipPolicy::{
        ControlledOwnedReader, ControlledParquet, ValidatedCopy,
    };
    for policy in [ValidatedCopy, ControlledParquet, ControlledOwnedReader] {
        // Metadata fits, but either first-column copying or transfer would
        // exceed the grant. The later invalid value must remain the first error.
        let session = ResidentVortexSession::new(32 << 10, 1).unwrap();
        let input = batch(vec![
            ("first", Arc::new(Int64Array::from(vec![7; 32_768]))),
            (
                "later",
                Arc::new(Float64Array::from(vec![f64::INFINITY; 32_768])),
            ),
        ]);
        let error = session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                ResidentMemorySource::from_local_arrow_with_ownership(
                    &session, input, context, policy,
                )
            })
            .err()
            .unwrap();
        assert!(error.to_string().contains("non-finite"));
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

#[test]
fn direct_columnar_intake_snapshot_preserves_shared_buffer_ownership() {
    use arrow_ownership::ArrowOwnershipPolicy::{
        ControlledOwnedReader, ControlledParquet, ValidatedCopy,
    };
    for policy in [ValidatedCopy, ControlledParquet, ControlledOwnedReader] {
        for retain_producer in [false, true] {
            let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
            let original: ArrayRef = Arc::new(Int64Array::from_iter_values(0..16));
            let pointer = original.to_data().buffers()[0].as_ptr();
            let producer = retain_producer.then(|| Arc::clone(&original));
            let input = batch(vec![("left", Arc::clone(&original)), ("right", original)]);
            let source = session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    ResidentMemorySource::from_local_arrow_with_ownership(
                        &session, input, context, policy,
                    )
                })
                .unwrap();
            // The first alias always needs a copy. Only the last remaining
            // private reference can prove the standard allocation is unique.
            let transfer_last = policy.allows_zero_copy_transfer() && !retain_producer;
            assert_eq!(
                source.intake_columnar_buffer_bytes_copied(),
                if transfer_last { 128 } else { 256 }
            );
            assert_eq!(
                source.intake_columnar_buffer_bytes_transferred(),
                if transfer_last { 128 } else { 0 }
            );
            let left = source.0.array.slots()[1].as_ref().unwrap();
            let right = source.0.array.slots()[2].as_ref().unwrap();
            assert_ne!(left.buffers()[0].as_ptr(), pointer);
            assert_eq!(right.buffers()[0].as_ptr() == pointer, transfer_last);
            for field in [left, right] {
                session
                    .with_native_session(|native, _| {
                        use vortex::array::VortexSessionExecute as _;
                        let values = field
                            .clone()
                            .execute::<PrimitiveArray>(&mut native.create_execution_ctx())
                            .unwrap();
                        assert!(values.as_slice::<i64>().iter().copied().eq(0..16));
                        Ok(())
                    })
                    .unwrap();
            }
            drop((source, producer));
            assert_eq!(session.snapshot().memory.reserved_bytes, 0);
        }
    }
}

#[test]
fn flat_intake_has_no_traversal_workspace_and_keeps_view_credit() {
    use arrow_array::builder::StringViewBuilder;
    let mut views = StringViewBuilder::new();
    for value in ["a non-inline view", "a second distinct view"] {
        let buffer = arrow_buffer::Buffer::from_vec(value.as_bytes().to_vec());
        let index = views.append_block(buffer);
        views
            .try_append_view(index, 0, u32::try_from(value.len()).unwrap())
            .unwrap();
    }
    let views = views.finish();
    let ids = Int32Array::from(vec![3, 4]);
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let pool = context.memory();
            let state = pool.snapshot();
            let full = pool.reserve(state.limit_bytes - state.reserved_bytes)?;
            assert_eq!(variadic_metadata_bytes(&ids, context)?, 0);
            assert_eq!(variadic_metadata_bytes(&views, context)?, 2 * 512);
            assert_eq!(
                pool.snapshot().denied_reservations,
                state.denied_reservations
            );
            drop(full);
            assert_eq!(pool.snapshot().reserved_bytes, state.reserved_bytes);
            Ok(())
        })
        .unwrap();
    let input = batch(vec![("ids", Arc::new(ids)), ("views", Arc::new(views))]);
    let columns = input.columns().as_ptr();
    let checked = nested::provider_batch(input, None, &|| Ok(())).unwrap();
    assert_eq!(checked.columns().as_ptr(), columns);
    assert_eq!(checked.num_rows(), 2);
    assert_eq!(
        checked.column(1).as_string_view().value(1),
        "a second distinct view"
    );
    let token = CancellationToken::default();
    token.cancel();
    assert!(nested::provider_batch(checked, None, &|| token.check()).is_err());
}

#[test]
fn columnar_view_metadata_is_admitted_before_vectors_and_follows_last_buffer() {
    use arrow_array::builder::StringViewBuilder;
    use arrow_ownership::ArrowOwnershipPolicy::{ControlledParquet, ValidatedCopy};
    let make_input = || {
        let mut builder = StringViewBuilder::new();
        for n in 0..257 {
            let text = format!("separate backing {n:03} λ");
            let length = u32::try_from(text.len()).unwrap();
            let block = builder.append_block(arrow_buffer::Buffer::from_vec(text.into_bytes()));
            builder.try_append_view(block, 0, length).unwrap();
        }
        batch(vec![("views", Arc::new(builder.finish()))])
    };
    for policy in [ValidatedCopy, ControlledParquet] {
        // Existing copied payloads include 256-byte alignment capacity per
        // backing buffer. This grant admits those copies, but not the new
        // controlled transfer's additional per-buffer structural allowance.
        let limited = ResidentVortexSession::new(96 << 10, 1).unwrap();
        let result =
            limited.with_native_execution_context(&CancellationToken::default(), |context| {
                ResidentMemorySource::from_arrow_with_ownership(
                    &limited,
                    make_input(),
                    context,
                    true,
                    policy,
                )
            });
        if policy == ControlledParquet {
            assert!(
                result
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("memory reservation denied")
            );
        } else {
            // Public Arrow retains its prior copy and schema-metadata budget.
            let source = result.unwrap();
            assert_eq!(source.row_count(), 257);
            assert_eq!(source.intake_columnar_buffer_bytes_transferred(), 0);
            drop(source);
        }
        assert_eq!(limited.snapshot().memory.reserved_bytes, 0);
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let source = session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                ResidentMemorySource::from_arrow_with_ownership(
                    &session,
                    make_input(),
                    context,
                    true,
                    policy,
                )
            })
            .unwrap();
        let metadata_bytes = source.0.metadata.as_ref().unwrap().bytes();
        if policy == ControlledParquet {
            assert!(metadata_bytes >= 257 * 512);
        } else {
            assert!(metadata_bytes < 257 * 512);
        }
        let result = source
            .prepare_projection(&["views"], None, None)
            .unwrap()
            .execute()
            .unwrap();
        let values: serde_json::Value = serde_json::from_str(result.values_json.value()).unwrap();
        assert_eq!(
            values,
            serde_json::Value::Array(
                (0..257)
                    .map(|n| serde_json::json!({"views":format!("separate backing {n:03} λ")}))
                    .collect()
            )
        );
        let witness = source.batch_release_witness().unwrap();
        let field = source.0.array.slots()[1].as_ref().unwrap();
        let retained = field.buffers()[0].clone();
        drop((result, source, session));
        assert!(witness.upgrade().is_some());
        assert!(memory.snapshot().reserved_bytes >= metadata_bytes);
        drop(retained);
        assert!(witness.upgrade().is_none());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn controlled_columnar_intake_retains_floating_decimal_and_metadata_validation() {
    use arrow_ownership::ArrowOwnershipPolicy::ControlledParquet;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    for input in [
        batch(vec![(
            "invalid",
            Arc::new(Float64Array::from(vec![f64::NAN])),
        )]),
        batch(vec![(
            "invalid",
            Arc::new(
                Decimal128Array::from(vec![999])
                    .with_precision_and_scale(2, 0)
                    .unwrap(),
            ),
        )]),
        batch(vec![(
            "invalid",
            Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone("ShardLoom/Invalid")),
        )]),
    ] {
        let result =
            session.with_native_execution_context(&CancellationToken::default(), |context| {
                ResidentMemorySource::from_arrow_with_ownership(
                    &session,
                    input,
                    context,
                    true,
                    ControlledParquet,
                )
            });
        assert!(result.is_err());
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
    let source = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            ResidentMemorySource::from_arrow_with_ownership(
                &session,
                batch(vec![("valid", Arc::new(Int64Array::from(vec![7])))]),
                context,
                true,
                ControlledParquet,
            )
        })
        .unwrap();
    assert_eq!(source.row_count(), 1);
    drop(source);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn direct_columnar_denial_and_cancellation_release_credits_and_allow_retry() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let valid = || batch(vec![("n", Arc::new(Int64Array::from(vec![Some(7), None])))]);
    let invalid = [
        batch(vec![(
            "n",
            Arc::new(Float64Array::from(vec![f64::INFINITY])),
        )]),
        batch(vec![(
            "n",
            Arc::new(
                Decimal128Array::from(vec![123])
                    .with_precision_and_scale(2, 0)
                    .unwrap(),
            ),
        )]),
        batch(vec![(
            "n",
            Arc::new(TimestampMicrosecondArray::from(vec![1]).with_timezone("ShardLoom/Invalid")),
        )]),
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, true)
                    .with_metadata([("ARROW:extension:name", "unsupported")]),
            ])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap(),
    ];
    for input in invalid {
        assert!(
            ResidentMemorySource::from_arrow_record_batch(
                &session,
                input,
                &CancellationToken::default()
            )
            .is_err()
        );
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(ResidentMemorySource::from_arrow_record_batch(&session, valid(), &cancelled).is_err());
    let occupied = session.memory().reserve(1 << 20).unwrap();
    assert!(
        ResidentMemorySource::from_arrow_record_batch(
            &session,
            valid(),
            &CancellationToken::default()
        )
        .is_err()
    );
    drop(occupied);
    let source = ResidentMemorySource::from_arrow_record_batch(
        &session,
        valid(),
        &CancellationToken::default(),
    )
    .unwrap();
    assert_eq!(source.row_count(), 2);
    drop(source);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn direct_columnar_decimal_validation_ignores_unreachable_nested_values() {
    let values = Decimal128Array::from(vec![123, 9, -12])
        .with_precision_and_scale(2, 0)
        .unwrap();
    let structure = arrow_array::StructArray::new(
        vec![Field::new("amount", DataType::Decimal128(2, 0), false)].into(),
        vec![Arc::new(values)],
        Some(vec![false, true, true].into()),
    );
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let source = ResidentMemorySource::from_arrow_record_batch(
        &session,
        batch(vec![("record", Arc::new(structure))]),
        &CancellationToken::default(),
    )
    .unwrap();
    assert_eq!(source.row_count(), 3);
    drop(source);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn arrow_ipc_stream_enforces_raw_plus_decoded_overlap_without_buffering_all_batches() {
    let batch1 = batch(vec![("k", Arc::new(Int64Array::from(vec![1, 2, 3])))]);
    let batch2 = batch(vec![("k", Arc::new(Int64Array::from(vec![4, 5, 6])))]);
    let mut ipc_bytes = Vec::new();
    {
        let mut writer =
            arrow_ipc::writer::StreamWriter::try_new(&mut ipc_bytes, &batch1.schema()).unwrap();
        writer.write(&batch1).unwrap();
        writer.write(&batch2).unwrap();
        writer.finish().unwrap();
    }

    let generous = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let raw_lease = generous
        .memory()
        .reserve(u64::try_from(ipc_bytes.capacity()).unwrap())
        .unwrap();
    let loaded = generous
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            ResidentMemorySource::from_arrow_ipc_stream_in_context(&generous, &ipc_bytes, ctx, true)
        })
        .unwrap();
    assert_eq!(loaded.row_count(), 6);
    drop(raw_lease);
    drop((loaded, generous));

    // Tiny pool fails cleanly during streaming batch decode while raw IPC reservation is held,
    // returning all credits to zero after release.
    let tight = ResidentVortexSession::new(1024, 1).unwrap();
    let held = tight.memory().reserve(512).unwrap();
    let err = tight.with_native_execution_context(&CancellationToken::default(), |ctx| {
        ResidentMemorySource::from_arrow_ipc_stream_in_context(&tight, &ipc_bytes, ctx, true)
    });
    assert!(err.is_err());
    drop(held);
    assert_eq!(tight.snapshot().memory.reserved_bytes, 0);
}
