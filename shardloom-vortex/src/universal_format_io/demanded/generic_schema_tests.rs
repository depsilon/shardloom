use super::*;
use arrow_array::{Array, Int64Array};

#[test]
fn source_binding_whole_arrow_ownership_survives_a_dropped_batch_and_denies_an_unowned_claim() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let batch = owned_input(&memory);
    let target = batch.schema();
    let column = Arc::clone(batch.column(0));
    let snapshot = memory.snapshot();
    let pressure = memory
        .reserve(snapshot.limit_bytes - snapshot.reserved_bytes)
        .unwrap();
    let output = align(batch, target.clone(), &[], &memory, Handoff::OwnedArrow).unwrap();
    assert!(Arc::ptr_eq(output.column(0), &column));
    drop((output, pressure));
    assert_eq!(memory.snapshot().reserved_bytes, snapshot.reserved_bytes);
    let plain = RecordBatch::try_new(target.clone(), vec![column]).unwrap();
    let error = align(plain.into(), target, &[], &memory, Handoff::OwnedArrow).unwrap_err();
    assert!(error.to_string().contains("no allocation owner"), "{error}");
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_binding_sizing_uses_the_same_logical_fields_without_materializing_a_physical_schema() {
    use crate::universal_format_io::demanded::batch_work;
    let fields = ["a", "b", "c"].map(|name| Field::new(name, DataType::Int64, true));
    let physical = Arc::new(Schema::new(fields.to_vec()));
    let partitions = [("part".to_owned(), Some("region".repeat(17)))];
    for roots in [&[1, 0][..], &[0, 1, 2], &[], &[2, 2]] {
        let selected = Arc::new(physical.project(roots).unwrap());
        let cost = batch_work::cost(&selected, &selected, &[]).unwrap();
        assert_eq!(
            batch_work::projected_cost(&physical, roots, None, &[]).unwrap(),
            cost
        );
        let logical = with_partitions(&physical, &partitions).unwrap();
        let cost = batch_work::cost(&selected, &logical, &partitions).unwrap();
        assert_eq!(
            batch_work::projected_cost(&physical, roots, Some(&logical), &partitions).unwrap(),
            cost
        );
    }
    assert!(batch_work::projected_cost(&physical, &[3], None, &[]).is_err());
}

#[test]
fn source_binding_preserves_physical_order_under_missing_repeated_and_reordered_names() {
    let fields = |names: &[&str]| {
        Arc::new(Schema::new(
            names
                .iter()
                .map(|name| Field::new(*name, DataType::Int64, false))
                .collect::<Vec<_>>(),
        ))
    };
    let logical = fields(&["a", "b", "c", "p"]);
    for local in [
        fields(&["a", "b", "c"]),
        fields(&["c", "a", "b"]),
        fields(&["c", "b"]),
        fields(&[]),
    ] {
        for wanted in [
            &[2, 0, 2][..],
            &[0, 2],
            &[3],
            &[1, 2],
            &[],
            &[0, 1, 2],
            &[0, 1, 2, 3],
        ] {
            let mut expected = local
                .fields()
                .iter()
                .enumerate()
                .filter_map(|(i, field)| {
                    wanted
                        .iter()
                        .any(|&j| field.name() == logical.field(j).name())
                        .then_some(i)
                })
                .collect::<Vec<_>>();
            if expected.is_empty() && !local.fields().is_empty() {
                expected.push(0);
            }
            assert_eq!(local_projection(&local, &logical, wanted), expected);
        }
    }
}

#[test]
fn columnar_identity_projection_reuses_the_admitted_schema_without_new_capacity() {
    let memory = LiveMemoryPool::new(1).unwrap();
    let held = memory.reserve(1).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
    let (projected, credit) = project(&schema, &[0], &memory).unwrap();
    assert!(Arc::ptr_eq(&schema, &projected));
    assert!(credit.is_none());
    drop((held, projected));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn columnar_projection_admits_retained_metadata_and_preserves_field_order_and_sharing() {
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, true),
        ],
        [("large", "x".repeat(64 << 10))],
    ));
    let denied = LiveMemoryPool::new(32 << 10).unwrap();
    let error = project(&schema, &[1, 0], &denied).unwrap_err();
    assert!(
        error.to_string().contains("memory reservation denied"),
        "{error}"
    );
    assert_eq!(denied.snapshot().reserved_bytes, 0);

    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let (projected, credit) = project(&schema, &[1, 0, 1], &memory).unwrap();
    assert_eq!(projected.metadata(), schema.metadata());
    assert!(Arc::ptr_eq(
        projected.metadata().as_arc().unwrap(),
        schema.metadata().as_arc().unwrap(),
    ));
    assert!(Arc::ptr_eq(&projected.fields()[0], &schema.fields()[1]));
    assert!(Arc::ptr_eq(&projected.fields()[1], &schema.fields()[0]));
    assert!(Arc::ptr_eq(&projected.fields()[2], &schema.fields()[1]));
    assert!(memory.snapshot().reserved_bytes > 64 << 10);
    drop((projected, credit));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert!(project(&schema, &[2], &memory).is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn owned_input(memory: &LiveMemoryPool) -> OwnedBatch {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from_iter_values(0..4096))],
    )
    .unwrap();
    let credit = memory
        .reserve(batch.get_array_memory_size() as u64)
        .unwrap();
    crate::universal_format_io::text_stream::credited_batch(batch, credit).unwrap()
}

#[test]
fn source_binding_reuses_an_aligned_private_batch_under_its_retained_grant() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    for handoff in [Handoff::PrivateRanges, Handoff::PrivateParquet] {
        let batch = owned_input(&memory);
        let rows = batch.num_rows();
        let fields = batch.columns().as_ptr();
        let target = Arc::new(batch.schema_ref().as_ref().clone());
        let credited = if handoff == Handoff::PrivateRanges {
            batch.column(0).get_buffer_memory_size()
        } else {
            0
        };
        let retained = u64::try_from(batch.get_array_memory_size() - credited).unwrap();
        let before = memory.snapshot();
        let pressure = memory
            .reserve(before.limit_bytes - before.reserved_bytes - retained)
            .unwrap();
        let aligned = align(batch, target.clone(), &[], &memory, handoff).unwrap();
        assert_eq!(aligned.columns().as_ptr(), fields);
        assert!(Arc::ptr_eq(aligned.schema_ref(), &target));
        assert_eq!(aligned.num_rows(), rows);
        assert_eq!(memory.snapshot().reserved_bytes, before.limit_bytes);
        drop(pressure);
        assert_eq!(
            memory.snapshot().reserved_bytes,
            before.reserved_bytes + retained
        );
        drop(aligned);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn source_binding_reorders_columns_and_partition_values_still_override_physical_fields() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("part", DataType::Utf8, false),
    ]));
    let input = || {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![17, 12])),
                Arc::new(StringArray::from(vec!["old", "old"])),
            ],
        )
        .unwrap()
    };
    for order in [[0, 1], [1, 0]] {
        let target = Arc::new(schema.project(&order).unwrap());
        for parts in [vec![], vec![("part".to_owned(), Some("new".to_owned()))]] {
            let output = align(
                input().into(),
                target.clone(),
                &parts,
                &memory,
                Handoff::PrivateParquet,
            )
            .unwrap();
            assert_eq!(output.schema_ref(), &target);
            let names = output
                .column_by_name("part")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let expected = if parts.is_empty() { "old" } else { "new" };
            assert_eq!(names, &StringArray::from(vec![expected, expected]));
            let values = output
                .column_by_name("n")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(values, &Int64Array::from(vec![17, 12]));
            drop(output);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn columnar_adaptive_alignment_keeps_existing_credit_without_charging_payload_twice() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let input = owned_input(&memory);
    let before = memory.snapshot().reserved_bytes;
    let held_column = input.column(0).clone();
    let schema = input.schema();
    let output = align(input, schema, &[], &memory, Handoff::CreditedArrow).unwrap();
    let added = memory.snapshot().reserved_bytes - before;
    assert!(
        added < 4096,
        "alignment charged {added} bytes for already owned buffers"
    );
    drop(held_column);
    let values = output
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.values().as_ref(), &(0..4096).collect::<Vec<i64>>());
    let child = values.values().inner().clone();
    drop(output);
    assert!(memory.snapshot().reserved_bytes >= before);
    drop(child);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn columnar_adaptive_alignment_credits_new_null_and_partition_buffers_and_retains_owners() {
    let memory = LiveMemoryPool::new(2 << 20).unwrap();
    let input = owned_input(&memory);
    let before = memory.snapshot().reserved_bytes;
    let target = Arc::new(Schema::new(vec![
        Field::new("part", DataType::Utf8, false),
        Field::new("n", DataType::Int64, false),
        Field::new("missing", DataType::Int64, true),
    ]));
    let output = align(
        input,
        target,
        &[("part".into(), Some("東京/λ".into()))],
        &memory,
        Handoff::CreditedArrow,
    )
    .unwrap();
    assert!(memory.snapshot().reserved_bytes > before);
    let partition = output
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(partition.iter().all(|value| value == Some("東京/λ")));
    assert_eq!(output.column(2).null_count(), 4096);
    let retained = output
        .map(|batch| Ok::<_, arrow_schema::ArrowError>(batch.slice(4094, 2)))
        .unwrap();
    assert_eq!(
        retained
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[4094, 4095]
    );
    assert!(memory.snapshot().reserved_bytes > before);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn columnar_adaptive_alignment_does_not_spend_existing_credit_on_a_new_partition_allocation() {
    let memory = LiveMemoryPool::new(128 << 10).unwrap();
    let input = owned_input(&memory);
    let target = Arc::new(Schema::new(vec![Field::new("part", DataType::Utf8, false)]));
    let error = align(
        input,
        target,
        &[("part".into(), Some("x".repeat(1024)))],
        &memory,
        Handoff::CreditedArrow,
    )
    .unwrap_err();
    assert!(error.to_string().contains("memory reservation denied"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn align_owned_parquet_accepts_dictionary_utf8_for_utf8_and_utf8_view_targets() {
    use arrow_array::{DictionaryArray, Int32Array, types::Int32Type};

    let dict_values = Arc::new(StringArray::from(vec![Some("alpha"), Some("beta")]));
    let dict_keys = Int32Array::from(vec![Some(0), Some(1), None, Some(0)]);
    let dictionary =
        Arc::new(DictionaryArray::<Int32Type>::try_new(dict_keys, dict_values).unwrap())
            as ArrayRef;
    let dict_dtype = dictionary.data_type().clone();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("s", dict_dtype.clone(), true)])),
        vec![dictionary],
    )
    .unwrap();

    let memory = LiveMemoryPool::new(2 << 20).unwrap();
    for target_type in [DataType::Utf8, DataType::Utf8View] {
        let target = Arc::new(Schema::new(vec![Field::new("s", target_type, true)]));
        let aligned = align(
            OwnedBatch::from(batch.clone()),
            target,
            &[],
            &memory,
            Handoff::PrivateParquet,
        )
        .unwrap();
        assert_eq!(aligned.schema().field(0).data_type(), &dict_dtype);
        assert_eq!(aligned.num_rows(), 4);
    }

    let wrong_utf8_target = Arc::new(Schema::new(vec![Field::new(
        "s",
        DataType::LargeUtf8,
        true,
    )]));
    let large_err = align(
        OwnedBatch::from(batch.clone()),
        wrong_utf8_target,
        &[],
        &memory,
        Handoff::PrivateParquet,
    )
    .unwrap_err();
    assert!(
        large_err
            .to_string()
            .contains("decoded field type changed after source schema admission"),
        "{large_err}"
    );

    let view_target = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
    for handoff in [
        Handoff::Arrow,
        Handoff::CreditedArrow,
        Handoff::OwnedArrow,
        Handoff::PrivateRanges,
    ] {
        let error = align(
            OwnedBatch::from(batch.clone()),
            view_target.clone(),
            &[],
            &memory,
            handoff,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("decoded field type changed after source schema admission"),
            "{error}"
        );
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
