use super::*;
use vortex::{
    VortexSessionDefault as _,
    expr::{get_item, gt_eq, lit},
    session::VortexSession,
};

#[test]
fn owned_typed_columns_retain_the_schema_credit_with_the_last_slice() {
    use vortex::array::{
        arrays::{DecimalArray, ExtensionArray},
        dtype::DecimalDType,
    };
    use vortex::extension::datetime::{Date, TimeUnit, Timestamp};
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    for source in [
        DecimalArray::from_option_iter(
            [Some(-123_i128), None, Some(456)],
            DecimalDType::new(12, 2),
        )
        .into_array(),
        ExtensionArray::new(
            Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
            PrimitiveArray::from_option_iter([Some(-1_i32), None, Some(19_782)]).into_array(),
        )
        .into_array(),
        ExtensionArray::new(
            Timestamp::new(TimeUnit::Microseconds, Nullability::Nullable).erased(),
            PrimitiveArray::from_option_iter([Some(-1_i64), None, Some(1_000_000)]).into_array(),
        )
        .into_array(),
    ] {
        let credit = Arc::new(
            crate::native_payload_schema::reserve_names(session.memory(), 1, |_| "typed").unwrap(),
        );
        let retained = owned_intake::retain_metadata(&source, &credit).unwrap();
        assert_eq!(retained.dtype(), source.dtype());
        let slice = retained.slice(1..3).unwrap();
        let reserved = session.memory().snapshot().reserved_bytes;
        assert!(reserved > 0);
        drop((credit, retained));
        assert_eq!(session.memory().snapshot().reserved_bytes, reserved);
        assert_eq!(slice.len(), 2);
        drop(slice);
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn owned_numeric_slices_keep_full_capacity_credit_and_native_pointer() {
    use vortex::array::arrays::Primitive;
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let memory = session.memory().clone();
    let mut values = Vec::with_capacity(1024);
    values.extend([i64::MIN, 9_007_199_254_740_993_i64, i64::MAX]);
    let pointer = values.as_ptr();
    let capacity = values.capacity() * 8;
    let column = OwnedMemoryColumn::int64(&session, "exact", values, None).unwrap();
    assert_eq!(
        column
            .array()
            .as_opt::<Primitive>()
            .unwrap()
            .as_slice::<i64>()
            .as_ptr(),
        pointer
    );
    assert_eq!(memory.snapshot().reserved_bytes, capacity as u64);
    let slice = column.slice(1..2).unwrap();
    let hidden_backing_clone = slice.array().clone();
    drop(column);
    assert_eq!(memory.snapshot().reserved_bytes, capacity as u64);
    let source = ResidentMemorySource::from_owned_columns(
        &session,
        vec![slice],
        MemorySourceBounds::default(),
    )
    .unwrap();
    assert_eq!(source.intake_payload_bytes_copied(), 0);
    let operation = source.prepare_projection(&["exact"], None, None).unwrap();
    let result = operation.execute().unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        serde_json::json!([{"exact": 9_007_199_254_740_993_i64}])
    );
    drop(result);
    drop(operation);
    drop(source);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, capacity as u64);
    drop(hidden_backing_clone);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn owned_utf8_slice_and_hidden_clone_retain_both_full_backing_capacities() {
    use vortex::array::arrays::VarBin;
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let memory = session.memory().clone();
    let mut bytes = Vec::with_capacity(4096);
    bytes.extend_from_slice("é猫".as_bytes());
    let pointer = bytes.as_ptr();
    let mut offsets = Vec::with_capacity(128);
    offsets.extend([0_u64, 2, 5]);
    let capacity = bytes.capacity() + offsets.capacity() * 8;
    let column = OwnedMemoryColumn::utf8(&session, "label", offsets, bytes, None).unwrap();
    assert_eq!(
        column.array().as_opt::<VarBin>().unwrap().bytes().as_ptr(),
        pointer
    );
    let slice = column.slice(1..2).unwrap();
    let hidden = slice.array().clone();
    drop(column);
    let source = ResidentMemorySource::from_owned_columns(
        &session,
        vec![slice],
        MemorySourceBounds::default(),
    )
    .unwrap();
    let result = source
        .prepare_projection(&["label"], None, None)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        serde_json::json!([{"label":"猫"}])
    );
    drop(result);
    drop(source);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, capacity as u64);
    drop(hidden);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn owned_flat_columns_preserve_nullable_schema_and_full_values() {
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let valid = Some(vec![true, false, true]);
    let columns = vec![
        OwnedMemoryColumn::int64(
            &session,
            "id_alias",
            vec![i64::MIN, 0, i64::MAX],
            valid.clone(),
        )
        .unwrap(),
        OwnedMemoryColumn::float64(
            &session,
            "number_alias",
            vec![-0.0, f64::NAN, 1.25],
            valid.clone(),
        )
        .unwrap(),
        OwnedMemoryColumn::boolean(
            &session,
            "bool_alias",
            vec![true, true, false],
            valid.clone(),
        )
        .unwrap(),
        OwnedMemoryColumn::utf8(
            &session,
            "text_alias",
            vec![0, 2, 2, 5],
            "é猫".as_bytes().to_vec(),
            valid,
        )
        .unwrap(),
    ];
    let source =
        ResidentMemorySource::from_owned_columns(&session, columns, MemorySourceBounds::default())
            .unwrap();
    assert_eq!(
        source.dtype().as_struct_fields().field("text_alias"),
        Some(DType::Utf8(Nullability::Nullable))
    );
    let result = source
        .prepare_projection(
            &["text_alias", "id_alias", "bool_alias", "number_alias"],
            None,
            None,
        )
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        serde_json::json!([
            {"id_alias": i64::MIN, "number_alias": -0.0, "bool_alias": true, "text_alias": "é"},
            {"id_alias": null, "number_alias": null, "bool_alias": null, "text_alias": null},
            {"id_alias": i64::MAX, "number_alias": 1.25, "bool_alias": false, "text_alias": "猫"}
        ])
    );
    assert_eq!(source.intake_payload_bytes_copied(), 0);
}

#[test]
fn ordinary_boolean_intake_keeps_empty_and_nullable_buffer_schema_ownership() {
    fn buffers(array: &ArrayRef, output: &mut Vec<vortex::buffer::ByteBuffer>) {
        output.extend(array.buffers().iter().cloned());
        for child in array.slots().iter().flatten() {
            buffers(child, output);
        }
    }

    // Copy intake is nullable; owned intake also admits nonnullable columns.
    for (owned, nullable) in [(false, true), (true, true), (true, false)] {
        for empty in [true, false] {
            let mut index = 0;
            loop {
                let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
                let memory = session.memory().clone();
                let source = if owned {
                    let values = if empty {
                        vec![]
                    } else {
                        vec![true, false, true]
                    };
                    let valid = nullable.then(|| {
                        if empty {
                            vec![]
                        } else {
                            vec![true, false, true]
                        }
                    });
                    let column =
                        OwnedMemoryColumn::boolean(&session, "flag", values, valid).unwrap();
                    ResidentMemorySource::from_owned_columns(
                        &session,
                        vec![column],
                        MemorySourceBounds::default(),
                    )
                    .unwrap()
                } else {
                    let values = if empty {
                        vec![]
                    } else {
                        vec![Some(true), None, Some(true)]
                    };
                    ResidentMemorySource::from_batch_columns(
                        &session,
                        &[MemoryColumn {
                            name: "flag",
                            values: MemoryColumnValues::Bool(&values),
                        }],
                    )
                    .unwrap()
                };
                assert_eq!(
                    source.dtype().as_struct_fields().field("flag"),
                    Some(DType::Bool(Nullability::from(nullable)))
                );
                let witness = Arc::downgrade(source.0.metadata.as_ref().unwrap());
                let field = source.0.array.slots()[1].as_ref().unwrap();
                let mut all = Vec::new();
                buffers(field, &mut all);
                assert_eq!(all.len(), if empty || !nullable { 1 } else { 2 });
                if index == all.len() {
                    break;
                }
                let held = all.swap_remove(index);
                let alias = field.slice(0..field.len()).unwrap();
                drop(all);
                drop(source);
                drop(session);
                assert!(witness.upgrade().is_some());
                assert!(memory.snapshot().reserved_bytes > 0);
                drop(alias);
                assert!(
                    witness.upgrade().is_some(),
                    "owned={owned} nullable={nullable} empty={empty} buffer={index}"
                );
                drop(held);
                assert!(witness.upgrade().is_none());
                assert_eq!(memory.snapshot().reserved_bytes, 0);
                index += 1;
            }
        }
    }
}

#[test]
fn owned_intake_rejects_foreign_budgets_invalid_offsets_and_denial_without_leaks() {
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let other = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let column = OwnedMemoryColumn::int64(&session, "x", vec![7], None).unwrap();
    let live = session.snapshot().memory.reserved_bytes;
    assert!(
        ResidentMemorySource::from_owned_columns(
            &other,
            vec![column.clone()],
            MemorySourceBounds::default()
        )
        .is_err()
    );
    assert_eq!(session.snapshot().memory.reserved_bytes, live);
    assert_eq!(other.snapshot().memory.reserved_bytes, 0);
    assert!(column.slice(0..2).is_err());
    assert!(
        OwnedMemoryColumn::utf8(&session, "x", vec![0, 1, 2], "é".as_bytes().to_vec(), None)
            .is_err()
    );
    assert!(OwnedMemoryColumn::utf8(&session, "x", vec![0, 3, 2], b"ab".to_vec(), None).is_err());
    assert!(OwnedMemoryColumn::float64(&session, "x", vec![f64::NAN], None).is_err());
    assert!(OwnedMemoryColumn::int64(&session, "x", vec![1], Some(vec![])).is_err());
    let tiny = ResidentVortexSession::new(8, 1).unwrap();
    let mut oversized = Vec::with_capacity(100);
    oversized.push(7_i64);
    assert!(OwnedMemoryColumn::int64(&tiny, "x", oversized, None).is_err());
    assert_eq!(tiny.snapshot().memory.reserved_bytes, 0);
    drop(column);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

fn fixture(session: &ResidentVortexSession, bounds: MemorySourceBounds) -> ResidentMemorySource {
    ResidentMemorySource::from_columns(
        session,
        &[
            MemoryColumn {
                name: "identifier",
                values: MemoryColumnValues::Int64(&[Some(i64::MAX), None, Some(i64::MIN), Some(7)]),
            },
            MemoryColumn {
                name: "measurement",
                values: MemoryColumnValues::Float64(&[Some(1.25), None, Some(-0.0), Some(1.5)]),
            },
            MemoryColumn {
                name: "admitted",
                values: MemoryColumnValues::Bool(&[Some(true), None, Some(false), Some(false)]),
            },
            MemoryColumn {
                name: "label",
                values: MemoryColumnValues::Utf8(&[
                    Some("λ\"\n東京"),
                    None,
                    Some("kept"),
                    Some(""),
                ]),
            },
        ],
        bounds,
    )
    .unwrap()
}

#[test]
fn explicit_nonnullable_int64_preserves_dtype_values_and_separate_admission_bytes() {
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let values = [i64::MIN, 9_007_199_254_740_993, i64::MAX];
    let source = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "exact",
            values: MemoryColumnValues::Int64NonNullable(&values),
        }],
        MemorySourceBounds::default(),
    )
    .unwrap();
    assert_eq!(source.input_logical_bytes(), 3 * 8 + "exact".len());
    assert_eq!(
        source.dtype().as_struct_fields().field("exact"),
        Some(DType::Primitive(
            vortex::array::dtype::PType::I64,
            Nullability::NonNullable
        ))
    );
    let result = source
        .prepare_projection(&["exact"], None, None)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        serde_json::json!([{"exact": i64::MIN}, {"exact": 9_007_199_254_740_993_i64}, {"exact": i64::MAX}])
    );
    let nullable = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "exact",
            values: MemoryColumnValues::Int64(&[Some(i64::MAX)]),
        }],
        MemorySourceBounds::default(),
    )
    .unwrap();
    assert_eq!(
        nullable.dtype().as_struct_fields().field("exact"),
        Some(DType::Primitive(
            vortex::array::dtype::PType::I64,
            Nullability::Nullable
        ))
    );
    assert_eq!(nullable.input_logical_bytes(), 8 + 1 + "exact".len());
    let empty = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "exact",
            values: MemoryColumnValues::Int64NonNullable(&[]),
        }],
        MemorySourceBounds::default(),
    )
    .unwrap();
    assert_eq!(empty.row_count(), 0);
    assert_eq!(empty.dtype(), source.dtype());
}

#[test]
fn typed_snapshot_copies_borrowed_input_and_preserves_complete_scalar_values() {
    let session = ResidentVortexSession::new(2 * 1024 * 1024, 2).unwrap();
    let mut ids = vec![Some(i64::MAX), None, Some(i64::MIN)];
    let source = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "renamed",
            values: MemoryColumnValues::Int64(&ids),
        }],
        MemorySourceBounds::default(),
    )
    .unwrap();
    ids[0] = Some(1);
    drop(ids);
    let projection = source.prepare_projection(&["renamed"], None, None).unwrap();
    for _ in 0..3 {
        let result = projection.execute_arrays().unwrap();
        assert_eq!(result.row_count(), 3);
        let mut context = result.create_execution_ctx();
        let field = result.arrays()[0].named_children()[0].1.clone();
        assert_eq!(
            field.execute_scalar(0, &mut context).unwrap(),
            i64::MAX.into()
        );
        assert!(field.execute_scalar(1, &mut context).unwrap().is_null());
        assert_eq!(
            field.execute_scalar(2, &mut context).unwrap(),
            i64::MIN.into()
        );
    }
    assert_eq!(session.snapshot().prepared_source_opens, 0);
    assert_eq!(session.snapshot().completed_executions, 3);
}

#[cfg(feature = "vortex-write")]
#[test]
fn completed_selection_keeps_schema_order_and_owners_even_when_empty() {
    use shardloom_exec::compute_pool::CancellationToken;

    let session = ResidentVortexSession::new(2 << 20, 2).unwrap();
    let completed = fixture(&session, MemorySourceBounds::default())
        .prepare_projection(&["identifier", "label"], None, None)
        .unwrap()
        .execute_arrays()
        .unwrap();
    let cancellation = CancellationToken::default();
    let all = serde_json::json!([
        {"identifier": i64::MAX, "label": "λ\"\n東京"},
        {"identifier": null, "label": null},
        {"identifier": i64::MIN, "label": "kept"},
        {"identifier": 7, "label": ""}
    ]);
    for (flags, expected) in [
        ([1, 0, 1, 0], serde_json::json!([all[0], all[2]])),
        ([0, 1, 0, 1], serde_json::json!([all[1], all[3]])),
        ([0; 4], serde_json::json!([])),
        ([1; 4], all),
    ] {
        let selected =
            ResidentMemorySource::from_selected_result(&session, &completed, &flags, &cancellation)
                .unwrap();
        assert_eq!(selected.dtype(), completed.dtype());
        assert_eq!(selected.row_count(), expected.as_array().unwrap().len());
        let result = selected
            .prepare_projection(&["identifier", "label"], None, None)
            .unwrap()
            .execute()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
            expected
        );
    }
    drop(completed);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "vortex-write")]
#[test]
fn completed_selection_rejects_malformed_cross_session_and_unfunded_work() {
    use shardloom_exec::compute_pool::CancellationToken;

    let session = ResidentVortexSession::new(2 << 20, 2).unwrap();
    let other = ResidentVortexSession::new(2 << 20, 2).unwrap();
    let completed = fixture(&session, MemorySourceBounds::default())
        .prepare_projection(&["identifier"], None, None)
        .unwrap()
        .execute_arrays()
        .unwrap();
    let cancellation = CancellationToken::default();
    let before = session.memory().snapshot();
    let reject = |owner: &ResidentVortexSession, flags: &[u8]| {
        ResidentMemorySource::from_selected_result(owner, &completed, flags, &cancellation)
            .err()
            .expect("invalid selection was published")
            .to_string()
    };
    for flags in [&[1_u8; 3][..], &[0; 5]] {
        assert!(reject(&session, flags).contains("one flag per result row"));
    }
    assert!(reject(&session, &[1, 0, 1, 2]).contains("zero or one"));
    assert!(reject(&other, &[1; 4]).contains("another resource owner"));
    assert_eq!(other.snapshot().memory.reserved_bytes, 0);
    assert_eq!(
        session.snapshot().memory.reserved_bytes,
        before.reserved_bytes
    );
    let held = session
        .memory()
        .reserve(before.limit_bytes - before.reserved_bytes)
        .unwrap();
    assert!(reject(&session, &[1; 4]).contains("memory reservation denied"));
    drop(held);
    cancellation.cancel();
    assert!(
        reject(&session, &[1; 4])
            .to_ascii_lowercase()
            .contains("cancel")
    );
    assert_eq!(
        session.snapshot().memory.reserved_bytes,
        before.reserved_bytes
    );
    drop(completed);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn native_mask_truth_keeps_unaligned_valid_bits_and_their_grant() {
    use vortex::{
        array::arrays::{BoolArray, bool::BoolArrayExt as _},
        mask::{AllOr, Mask},
    };

    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let flags = (0_usize..160)
        .map(|i| Some(i.is_multiple_of(3)))
        .collect::<Vec<_>>();
    let source = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "flag",
            values: MemoryColumnValues::Bool(&flags),
        }],
        MemorySourceBounds::default(),
    )
    .unwrap();
    let result = {
        let slice = source.0.array.slice(11..151).unwrap();
        let bound = get_item("flag", root()).bind(source.dtype()).unwrap();
        let provider = VortexSession::default();
        let mut ctx = provider.create_execution_ctx();
        let values = slice
            .clone()
            .apply_bound(&bound)
            .unwrap()
            .execute::<BoolArray>(&mut ctx)
            .unwrap();
        let bits = values.to_bit_buffer();
        assert_ne!(bits.offset(), 0);
        let prior = Mask::new_true(slice.len());
        let state = memory.snapshot();
        let held = memory
            .reserve(state.limit_bytes - state.reserved_bytes)
            .unwrap();
        let result = crate::native_mask::bound_predicate(
            &slice,
            &bound,
            Some(&prior),
            &mut ctx,
            &session.native_allocator(),
            native_error,
        )
        .unwrap();
        let AllOr::Some(actual) = result.bit_buffer() else {
            panic!("mixed predicate lost its bits");
        };
        assert_eq!(actual.inner().as_ptr(), bits.inner().as_ptr());
        assert_eq!(actual.offset(), bits.offset());
        let none = Mask::new_false(slice.len());
        let empty = crate::native_mask::bound_predicate(
            &slice,
            &bound,
            Some(&none),
            &mut ctx,
            &session.native_allocator(),
            native_error,
        )
        .unwrap();
        assert!(empty.all_false());
        assert_eq!(empty.len(), slice.len());
        drop(held);
        result
    };
    drop(source);
    drop(session);
    assert!(memory.snapshot().reserved_bytes > 0);
    for i in 0..result.len() {
        assert_eq!(result.value(i), (11 + i).is_multiple_of(3));
    }
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_mask_truth_excludes_nulls_across_unaligned_word_and_tail_slices() {
    use vortex::array::arrays::struct_::StructArrayExt as _;

    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let values = (0_i64..150).collect::<Vec<_>>();
    let admitted = values
        .iter()
        .map(|row| match row % 5 {
            0 => None,
            2 | 4 => Some(false),
            _ => Some(true),
        })
        .collect::<Vec<_>>();
    let source = ResidentMemorySource::from_columns(
        &session,
        &[
            MemoryColumn {
                name: "id",
                values: MemoryColumnValues::Int64NonNullable(&values),
            },
            MemoryColumn {
                name: "flag",
                values: MemoryColumnValues::Bool(&admitted),
            },
        ],
        MemorySourceBounds::default(),
    )
    .unwrap();
    let bound = get_item("flag", root()).bind(source.dtype()).unwrap();
    let provider = VortexSession::default();
    let mut context = provider.create_execution_ctx();
    for offset in [0, 1, 3, 7, 8, 13] {
        for len in [0, 1, 7, 8, 9, 63, 64, 65, 127, 128, 129] {
            let range = offset..offset + len;
            let slice = source.0.array.slice(range.clone()).unwrap();
            let prior = vortex::mask::Mask::from_iter((0..len).map(|i| i % 3 != 0));
            let intersection = crate::native_mask::bound_predicate(
                &slice,
                &bound,
                Some(&prior),
                &mut context,
                &session.native_allocator(),
                native_error,
            )
            .unwrap();
            for row in 0..len {
                assert_eq!(
                    intersection.value(row),
                    row % 3 != 0 && admitted[offset + row] == Some(true)
                );
            }
            let wrong = vortex::mask::Mask::new_true(len + 1);
            assert!(
                crate::native_mask::bound_predicate(
                    &slice,
                    &bound,
                    Some(&wrong),
                    &mut context,
                    &session.native_allocator(),
                    native_error
                )
                .is_err()
            );
            let filtered =
                filter_bound_array(&slice, &bound, &mut context, &session.native_allocator())
                    .unwrap()
                    .execute::<StructArray>(&mut context)
                    .unwrap();
            let expected = range
                .filter(|&i| admitted[i] == Some(true))
                .collect::<Vec<_>>();
            assert_eq!(filtered.len(), expected.len(), "offset={offset} len={len}");
            let ids = filtered.unmasked_field_by_name("id").unwrap();
            for (i, row) in expected.into_iter().enumerate() {
                assert_eq!(
                    ids.execute_scalar(i, &mut context).unwrap(),
                    values[row].into()
                );
            }
        }
    }
    drop(source);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn nullable_native_filter_and_limit_keep_source_order_and_real_array_ownership() {
    let session = ResidentVortexSession::new(2 * 1024 * 1024, 2).unwrap();
    let memory = session.memory().clone();
    let source = fixture(&session, MemorySourceBounds::default());
    let fields = source.dtype().as_struct_fields();
    for (name, dtype) in [
        (
            "identifier",
            DType::Primitive(vortex::array::dtype::PType::I64, Nullability::Nullable),
        ),
        (
            "measurement",
            DType::Primitive(vortex::array::dtype::PType::F64, Nullability::Nullable),
        ),
        ("admitted", DType::Bool(Nullability::Nullable)),
        ("label", DType::Utf8(Nullability::Nullable)),
    ] {
        assert_eq!(fields.field(name), Some(dtype));
    }
    let projection = source
        .prepare_projection(
            &["label", "admitted", "measurement", "identifier"],
            Some(gt_eq(get_item("identifier", root()), lit(0_i64))),
            Some(1),
        )
        .unwrap();
    let result = projection.execute_arrays().unwrap();
    assert_eq!(result.row_count(), 1);
    let arrays = result.arrays().to_vec();
    drop(result);
    drop(projection);
    drop(source);
    drop(session);
    assert!(memory.snapshot().reserved_bytes > 0);
    let provider = VortexSession::default();
    let mut context = provider.create_execution_ctx();
    let fields = arrays[0]
        .named_children()
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        fields["identifier"]
            .execute_scalar(0, &mut context)
            .unwrap(),
        i64::MAX.into()
    );
    assert_eq!(
        fields["measurement"]
            .execute_scalar(0, &mut context)
            .unwrap(),
        1.25_f64.into()
    );
    assert_eq!(
        fields["admitted"].execute_scalar(0, &mut context).unwrap(),
        true.into()
    );
    assert_eq!(
        fields["label"].execute_scalar(0, &mut context).unwrap(),
        "λ\"\n東京".into()
    );
    drop(fields);
    drop(context);
    drop(arrays);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn invalid_input_releases_validation_and_partial_native_admission() {
    let session = ResidentVortexSession::new(1024 * 1024, 1).unwrap();
    let integers = [Some(1_i64), None];
    let one = MemoryColumn {
        name: "id",
        values: MemoryColumnValues::Int64(&integers),
    };
    for columns in [
        vec![one, one],
        vec![
            one,
            MemoryColumn {
                name: "other",
                values: MemoryColumnValues::Bool(&[]),
            },
        ],
        vec![MemoryColumn {
            name: "x",
            values: MemoryColumnValues::Float64(&[Some(f64::NAN)]),
        }],
    ] {
        assert!(
            ResidentMemorySource::from_columns(&session, &columns, MemorySourceBounds::default())
                .is_err()
        );
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
    for bounds in [
        MemorySourceBounds {
            max_input_rows: 1,
            ..MemorySourceBounds::default()
        },
        MemorySourceBounds {
            max_input_bytes: 1,
            ..MemorySourceBounds::default()
        },
    ] {
        assert!(ResidentMemorySource::from_columns(&session, &[one], bounds).is_err());
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
    let tight = ResidentVortexSession::new(270, 1).unwrap();
    assert!(
        ResidentMemorySource::from_columns(&tight, &[one], MemorySourceBounds::default()).is_err()
    );
    assert_eq!(tight.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn wide_copied_batch_and_owned_columns_preserve_every_value_and_escaped_metadata() {
    const WIDTH: usize = 1025;
    let names = (0..WIDTH)
        .map(|index| format!("c{index}"))
        .collect::<Vec<_>>();
    let integers = [Some(i64::MAX), None, Some(i64::MIN)];
    let columns = names
        .iter()
        .map(|name| MemoryColumn {
            name,
            values: MemoryColumnValues::Int64(&integers),
        })
        .collect::<Vec<_>>();
    for route in 0..3 {
        let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let source = match route {
            0 => ResidentMemorySource::from_columns(
                &session,
                &columns,
                MemorySourceBounds::default(),
            ),
            1 => ResidentMemorySource::from_batch_columns(&session, &columns),
            _ => {
                let owned = names
                    .iter()
                    .map(|name| {
                        OwnedMemoryColumn::int64(
                            &session,
                            name,
                            vec![i64::MAX, 0, i64::MIN],
                            Some(vec![true, false, true]),
                        )
                        .unwrap()
                    })
                    .collect();
                ResidentMemorySource::from_owned_columns(
                    &session,
                    owned,
                    MemorySourceBounds::default(),
                )
            }
        }
        .unwrap();
        assert_eq!(source.dtype().as_struct_fields().nfields(), WIDTH);
        assert_eq!(source.is_batch_source(), route == 1);
        let metadata = source.0.metadata.as_ref().unwrap().bytes();
        assert!(metadata > WIDTH as u64 * 4096);
        let escaped_buffer = source.0.array.slots()[WIDTH].as_ref().unwrap().buffers()[0].clone();
        let selected = names.iter().map(String::as_str).collect::<Vec<_>>();
        let projection = source.prepare_projection(&selected, None, None).unwrap();
        let result = projection.execute_arrays().unwrap();
        assert_wide_json_admission(&result, &names, &memory);
        let expected = integers
            .iter()
            .map(|value| {
                serde_json::Value::Object(
                    names
                        .iter()
                        .map(|name| (name.clone(), serde_json::json!(value)))
                        .collect(),
                )
            })
            .collect::<Vec<_>>();
        let json = result.to_bounded_json(&names, 1 << 20).unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<serde_json::Value>>(json.value()).unwrap(),
            expected,
        );
        drop(json);
        let collected = projection.execute().unwrap();
        assert_eq!(
            serde_json::from_str::<Vec<serde_json::Value>>(collected.values_json.value()).unwrap(),
            expected,
        );
        drop(collected);
        let arrays = result.arrays().to_vec();
        let mut context = result.create_execution_ctx();
        for (_, child) in arrays[0].named_children() {
            for (row, expected) in integers.iter().enumerate() {
                let scalar = child.execute_scalar(row, &mut context).unwrap();
                match expected {
                    Some(expected) => assert_eq!(scalar, (*expected).into()),
                    None => assert!(scalar.is_null()),
                }
            }
        }
        drop((context, result, projection, source, session));
        assert!(memory.snapshot().reserved_bytes >= metadata);
        drop(arrays);
        // A raw payload buffer cloned after source admission keeps the schema
        // reservation, independently of any result or source handles.
        assert!(memory.snapshot().reserved_bytes >= metadata);
        drop(escaped_buffer);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

fn assert_wide_json_admission(
    result: &crate::resident_session::OwnedVortexResultBatch,
    names: &[String],
    memory: &shardloom_exec::live_memory::LiveMemoryPool,
) {
    let before = memory.snapshot();
    let other = memory
        .reserve(before.limit_bytes - before.reserved_bytes - 1024)
        .unwrap();
    let occupied = memory.snapshot().reserved_bytes;
    let error = result.to_bounded_json(names, 1 << 20).err().unwrap();
    assert!(error.to_string().contains("memory reservation denied"));
    assert_eq!(memory.snapshot().reserved_bytes, occupied);
    drop(other);
    assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
}

#[test]
fn wide_schema_denial_and_duplicate_validation_preserve_other_owners() {
    let session = ResidentVortexSession::new(128 << 10, 1).unwrap();
    let held = session.memory().reserve(8192).unwrap();
    let names = (0..1025)
        .map(|index| format!("c{index}"))
        .collect::<Vec<_>>();
    let columns = names
        .iter()
        .map(|name| MemoryColumn {
            name,
            values: MemoryColumnValues::Int64(&[]),
        })
        .collect::<Vec<_>>();
    for batch in [false, true] {
        let outcome = if batch {
            ResidentMemorySource::from_batch_columns(&session, &columns)
        } else {
            ResidentMemorySource::from_columns(&session, &columns, MemorySourceBounds::default())
        };
        assert!(outcome.is_err());
        assert_eq!(session.memory().snapshot().reserved_bytes, held.bytes());
    }
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let mut columns = columns;
    columns[1024].name = columns[0].name;
    let error =
        ResidentMemorySource::from_columns(&session, &columns, MemorySourceBounds::default())
            .err()
            .unwrap();
    assert!(error.to_string().contains("distinct"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn output_bounds_and_nonboolean_filters_fail_explicitly() {
    let session = ResidentVortexSession::new(2 * 1024 * 1024, 1).unwrap();
    let source = fixture(
        &session,
        MemorySourceBounds {
            max_output_rows: 2,
            ..MemorySourceBounds::default()
        },
    );
    assert!(
        source
            .prepare_projection(&["identifier"], None, Some(3))
            .is_err()
    );
    assert!(source.prepare_projection(&["missing"], None, None).is_err());
    assert!(
        source
            .prepare_projection(&["identifier", "identifier"], None, None)
            .is_err()
    );
    assert!(
        source
            .prepare_projection(&["identifier"], Some(lit(1_i64)), None)
            .is_err()
    );
    let operation = source
        .prepare_projection(&["identifier"], None, None)
        .unwrap();
    assert!(operation.execute_arrays().is_err());
    let source = fixture(
        &session,
        MemorySourceBounds {
            max_output_bytes: 1,
            ..MemorySourceBounds::default()
        },
    );
    assert!(
        source
            .prepare_projection(&["identifier"], None, None)
            .unwrap()
            .execute_arrays()
            .is_err()
    );
}

#[test]
fn empty_typed_sources_and_empty_limits_return_empty_owned_arrays() {
    let session = ResidentVortexSession::new(2 * 1024 * 1024, 1).unwrap();
    let source = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "empty",
            values: MemoryColumnValues::Utf8(&[]),
        }],
        MemorySourceBounds::default(),
    )
    .unwrap();
    assert_eq!(source.row_count(), 0);
    assert_eq!(
        source
            .prepare_projection(&["empty"], None, None)
            .unwrap()
            .execute_arrays()
            .unwrap()
            .row_count(),
        0
    );
    let source = fixture(&session, MemorySourceBounds::default());
    assert_eq!(
        source
            .prepare_projection(&["label"], None, Some(0))
            .unwrap()
            .execute_arrays()
            .unwrap()
            .row_count(),
        0
    );
}

#[test]
fn completed_json_keeps_exact_nullable_values_and_owned_credits_after_source_drop() {
    let session = ResidentVortexSession::new(2 * 1024 * 1024, 1).unwrap();
    let memory = session.memory().clone();
    let source = fixture(&session, MemorySourceBounds::default());
    let projection = source
        .prepare_projection(
            &["identifier", "measurement", "admitted", "label"],
            None,
            None,
        )
        .unwrap();
    let result = projection.execute().unwrap();
    let expected = serde_json::json!([
        {"identifier": i64::MAX, "measurement": 1.25, "admitted": true, "label": "λ\"\n東京"},
        {"identifier": null, "measurement": null, "admitted": null, "label": null},
        {"identifier": i64::MIN, "measurement": -0.0, "admitted": false, "label": "kept"},
        {"identifier": 7, "measurement": 1.5, "admitted": false, "label": ""}
    ]);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        expected
    );
    assert_eq!(
        projection.execute().unwrap().values_json.value(),
        result.values_json.value()
    );
    let certificate = &result.native_io_certificate;
    assert_eq!(
        certificate.source_capability_report.source_kind,
        "typed_memory_batch"
    );
    assert!(!certificate.source_capability_report.range_read_capability);
    assert!(
        !certificate
            .source_capability_report
            .encoded_representation_preserved
    );
    assert!(!certificate.side_effects.write_io);
    assert!(!certificate.side_effects.fallback_attempted);
    drop(projection);
    drop(source);
    drop(session);
    assert!(memory.snapshot().reserved_bytes >= result.values_json.value().len() as u64);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        expected
    );
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn json_escape_expansion_obeys_output_cap_and_releases_failed_result() {
    let session = ResidentVortexSession::new(2 * 1024 * 1024, 1).unwrap();
    let escaped = "\n".repeat(128);
    let source = ResidentMemorySource::from_columns(
        &session,
        &[MemoryColumn {
            name: "label",
            values: MemoryColumnValues::Utf8(&[Some(&escaped)]),
        }],
        MemorySourceBounds {
            max_output_bytes: 200,
            ..MemorySourceBounds::default()
        },
    )
    .unwrap();
    let projection = source.prepare_projection(&["label"], None, None).unwrap();
    assert!(projection.execute_arrays().is_ok());
    let before = session.snapshot().memory.reserved_bytes;
    assert!(projection.execute().is_err());
    assert_eq!(session.snapshot().memory.reserved_bytes, before);
}
