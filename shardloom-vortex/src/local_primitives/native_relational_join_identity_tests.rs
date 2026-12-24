use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation;
use vortex::array::arrays::{Primitive, primitive::PrimitiveArrayExt as _};

fn left_only() -> Spec {
    let mut binding = signed_spec(Kind::Inner);
    binding.fields.truncate(1);
    binding.columns.truncate(1);
    binding
}

fn ids(context: &NativeExecutionContext<'_>, len: usize) -> ArrayRef {
    result_batch::build_column_with_float_policy(
        &DType::Primitive(PType::U32, Nullability::NonNullable),
        len,
        &context.native_session().host_allocator(),
        context.float_policy(),
        |row| Ok(result_batch::Value::UInt(row as u64 + 7)),
    )
    .unwrap()
}

fn probe(keys: &[Option<i64>], values: ArrayRef) -> ArrayRef {
    StructArray::new(
        FieldNames::from(["key", "id"]),
        vec![
            PrimitiveArray::from_option_iter(keys.iter().copied()).into_array(),
            values,
        ],
        keys.len(),
        Validity::NonNullable,
    )
    .into_array()
}

fn address(column: &ArrayRef) -> *const u8 {
    column
        .as_opt::<Primitive>()
        .unwrap()
        .buffer_handle()
        .as_host()
        .as_ptr()
}

fn dense() -> Vec<Option<i64>> {
    (0..128).map(Some).collect()
}

#[test]
fn complete_probe_positions_survive_build_payloads_and_left_misses() {
    for (kind, source_keys) in [
        (Kind::Inner, [Some(5), Some(1), Some(5), Some(9)]),
        (Kind::Left, [Some(5), None, Some(7), Some(9)]),
    ] {
        for sealed in [false, true] {
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            let memory = session.memory().clone();
            let build_keys = [Some(9), Some(1), None, Some(5)];
            let expected = reference(&source_keys, &build_keys, kind)
                .into_iter()
                .map(|(left, right)| (left.map(|v| v + 7), right.map(|v| v + 31)))
                .collect::<Vec<_>>();
            let mut retained = None;
            let mut allocation = 0;
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(kind);
                    let mut join = Join::new(&binding, context.memory())?;
                    join.build(signed_input(&build_keys, 31, 1), context, 4)?;
                    let before = memory.snapshot().reserved_bytes;
                    let values = ids(context, source_keys.len());
                    allocation = memory.snapshot().reserved_bytes - before;
                    let address_before = address(&values);
                    let input = probe(&source_keys, values);
                    let mut consume = |batch: ArrayRef| {
                        assert_eq!(pairs(&batch), expected);
                        let output = logical_field_from_native_array(&batch, "left_id")?;
                        assert_eq!(address(&output), address_before);
                        retained = Some(output);
                        Ok(())
                    };
                    #[cfg(debug_assertions)]
                    let work = native_relational_observation::Session::start();
                    let rows = if sealed {
                        let fields = [(
                            "key".to_owned(),
                            DType::Primitive(PType::I64, Nullability::Nullable),
                        )];
                        join.into_shared(&fields, context)?.consume_shared(
                            input,
                            context,
                            8,
                            &mut consume,
                        )?
                    } else {
                        join.consume(input, context, 4, &mut consume)?
                    };
                    assert_eq!(rows, 4);
                    #[cfg(debug_assertions)]
                    {
                        let work = work.finish();
                        assert_eq!(work.join_build_ordinal_writes, 4);
                        assert_eq!(work.join_probe_ordinal_writes, 0);
                        assert_eq!(work.join_forwarded_capacity, allocation);
                        assert_eq!(work.join_forwarded_columns, 1);
                    }
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert!(allocation > 0);
            assert_eq!(memory.snapshot().reserved_bytes, allocation);
            drop(retained);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn partial_and_repeated_probe_positions_preserve_every_pair_and_outer_tail() {
    let build = [Some(1), Some(2), None, Some(5), Some(5)];
    for kind in [
        Kind::Inner,
        Kind::Left,
        Kind::Right,
        Kind::Full,
        Kind::LeftSemi,
        Kind::LeftAnti,
    ] {
        for limit in [1, 2, 4, 7] {
            // Left 5 has two matches while left 6 has none. The inner join
            // has the original row count but it has no identity mapping.
            let left = [Some(1), Some(2), Some(5), Some(6)];
            let expected = reference(&left, &build, kind)
                .into_iter()
                .map(|(l, r)| (l.map(|v| v + 7), r.map(|v| v + 31)))
                .collect::<Vec<_>>();
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(kind);
                    let mut join = Join::new(&binding, context.memory())?;
                    join.build(signed_input(&build, 31, 2), context, limit)?;
                    let values = ids(context, left.len());
                    let before = address(&values);
                    let input = probe(&left, values.clone());
                    let mut actual = Vec::new();
                    let mut consume = |batch: ArrayRef| {
                        assert!(batch.len() <= limit);
                        if !matches!(kind, Kind::Right | Kind::Full) {
                            assert_ne!(
                                address(&logical_field_from_native_array(&batch, "left_id")?),
                                before
                            );
                        }
                        actual.extend(pairs(&batch));
                        Ok(())
                    };
                    join.consume(input, context, limit, &mut consume)?;
                    join.finish(context, limit, &mut consume)?;
                    assert_eq!(actual, expected, "{kind:?}, limit {limit}");
                    Ok(())
                })
                .unwrap();
            assert_eq!(session.memory().snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn probe_prefix_needs_no_second_allocation_and_declines_a_denied_tail_atomically() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let memory = context.memory();
            let capacity = memory.snapshot().reserved_bytes;
            let mut batch = Pairs::new(1024, memory)?;
            assert_eq!(
                memory.snapshot().reserved_bytes - capacity,
                1024 * size_of::<SourceRow>() as u64
            );
            let pressure =
                memory.reserve(memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes)?;
            for row in 0..1023 {
                batch.push(Some(row), Some(1023 - row), context)?;
            }
            assert!(batch.push(Some(3), None, context).is_err());
            assert_eq!((batch.len(), batch.right.values.len()), (1023, 1023));
            assert!(batch.left.values.is_empty());
            batch.push(Some(1023), None, context)?;
            assert!(batch.left_indices(1024, false, context)?.is_none());
            drop(pressure);
            assert!(batch.left_indices(1024, true, context)?.is_some());
            let mut partial = Pairs::new(1024, memory)?;
            for row in 0..1023 {
                partial.push(Some(row), Some(row), context)?;
            }
            partial.push(Some(1022), Some(1023), context)?;
            assert_eq!(partial.left.values.len(), 1);
            assert_eq!(partial.len(), 1024);
            assert!(partial.left_indices(1024, false, context)?.is_some());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn exact_dense_membership_forwards_the_whole_credited_column_until_last_use() {
    for sealed in [false, true] {
        let binding = left_only();
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let mut held = None;
        let mut capacity = 0;
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&binding, context.memory())?;
                for chunk in dense().chunks(27) {
                    join.build(signed_input(chunk, 0, 0), context, 4)?;
                }
                let before = memory.snapshot().reserved_bytes;
                let values = ids(context, 4);
                capacity = memory.snapshot().reserved_bytes - before;
                let original = address(&values);
                let input = probe(&[Some(127), Some(4), Some(4), Some(0)], values);
                #[cfg(debug_assertions)]
                let work = native_relational_observation::Session::start();
                let mut consume = |array: ArrayRef| {
                    assert_eq!(
                        pairs(&array),
                        vec![
                            (Some(7), None),
                            (Some(8), None),
                            (Some(9), None),
                            (Some(10), None)
                        ]
                    );
                    let output = logical_field_from_native_array(&array, "left_id")?;
                    assert_eq!(
                        address(&output),
                        original,
                        "complete mapping copied the probe buffer"
                    );
                    held = Some(output);
                    Ok(())
                };
                let rows = if sealed {
                    let fields = [(
                        "key".to_owned(),
                        DType::Primitive(PType::I64, Nullability::Nullable),
                    )];
                    let sealed = join.into_shared(&fields, context)?;
                    sealed.consume_shared(input, context, 4, &mut consume)?
                } else {
                    join.consume(input, context, 4, &mut consume)?
                };
                assert_eq!(rows, 4);
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    assert_eq!(work.join_exact_membership_rows, 4);
                    assert_eq!(work.join_build_ordinal_writes, 0);
                    assert_eq!(work.join_probe_ordinal_writes, 0);
                    assert_eq!(work.take_index_bytes, 0);
                    assert_eq!(work.numeric_gather_direct_rows, 0);
                    assert_eq!(work.numeric_output_copy_rows, 0);
                    assert_eq!(work.join_forwarded_columns, 1);
                    assert_eq!(work.join_forwarded_capacity, capacity);
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert!(capacity >= 16);
        assert_eq!(memory.snapshot().reserved_bytes, capacity);
        let alias = held.as_ref().unwrap().slice(1..3).unwrap();
        drop(held);
        assert_eq!(memory.snapshot().reserved_bytes, capacity);
        drop(alias);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn dense_match_count_cannot_prove_identity_and_a_partial_batch_never_pins_the_parent() {
    for (duplicate, keys, limit, expected) in [
        // A duplicate match for 4 and an absent 128 cancel in the row count.
        (true, [Some(4), Some(128), Some(7)], 3, vec![7, 7, 9]),
        (false, [Some(0), None, Some(4)], 3, vec![7, 9]),
        (false, [None, Some(1), Some(127)], 3, vec![8, 9]),
        (false, [Some(0), Some(1), Some(-1)], 3, vec![7, 8]),
        (false, [None, None, Some(128)], 1, vec![]),
        (false, [Some(2), Some(2), Some(1)], 2, vec![7, 8, 9]),
        (false, [Some(2), Some(2), Some(1)], 1, vec![7, 8, 9]),
    ] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let binding = left_only();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&binding, context.memory())?;
                join.build(signed_input(&dense(), 0, 0), context, limit)?;
                join.build(
                    signed_input(&[None, duplicate.then_some(4)], 128, 0),
                    context,
                    limit,
                )?;
                let values = ids(context, keys.len());
                let original = address(&values);
                let mut actual = Vec::new();
                #[cfg(debug_assertions)]
                let work = native_relational_observation::Session::start();
                let rows = join.consume(probe(&keys, values), context, limit, &mut |batch| {
                    assert!(batch.len() <= limit);
                    assert_ne!(
                        address(&logical_field_from_native_array(&batch, "left_id")?),
                        original
                    );
                    actual.extend(pairs(&batch).iter().map(|pair| pair.0.unwrap()));
                    Ok(())
                })?;
                assert_eq!(rows, expected.len() as u64);
                assert_eq!(actual, expected);
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    assert_eq!(work.join_forwarded_columns, 0);
                    assert_eq!(
                        work.join_exact_membership_rows,
                        if duplicate { 0 } else { 3 }
                    );
                    assert_eq!(
                        work.join_build_ordinal_writes,
                        if duplicate { rows } else { 0 }
                    );
                    assert_eq!(work.take_index_bytes, 2 * rows);
                    assert_eq!(work.raw_index_rows_validated, 0);
                    assert_eq!(work.bound_index_rows_reused, rows);
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn whole_probe_mapping_copies_an_unproved_slice_foreign_or_attached_owner() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let foreign = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let foreign_memory = foreign.memory().clone();
    let memory = session.memory().clone();
    let binding = left_only();
    let mut retained = Vec::new();
    let foreign_ids = foreign
        .with_native_execution_context(&CancellationToken::default(), |context| Ok(ids(context, 3)))
        .unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut join = Join::new(&binding, context.memory())?;
            join.build(signed_input(&dense(), 0, 0), context, 3)?;
            for values in [
                foreign_ids,
                {
                    let mut buffer = context
                        .native_session()
                        .host_allocator()
                        .allocate(12, vortex::buffer::Alignment::MAX_UNTRUSTED)
                        .unwrap();
                    for (slot, value) in buffer
                        .as_mut_slice()
                        .as_chunks_mut::<4>()
                        .0
                        .iter_mut()
                        .zip(7u32..10)
                    {
                        slot.copy_from_slice(&value.to_ne_bytes());
                    }
                    PrimitiveArray::from_byte_buffer(
                        buffer.freeze(),
                        PType::U32,
                        Validity::NonNullable,
                    )
                    .into_array()
                },
                PrimitiveArray::from_iter(7u32..10).into_array(),
                ids(context, 8192).slice(0..3).unwrap(),
                {
                    let source = ids(context, 3);
                    let leaf = source.as_opt::<Primitive>().unwrap();
                    let buffer = crate::owned_buffers::retain_credit(
                        leaf.buffer_handle().as_host().clone(),
                        memory.reserve(4096)?,
                    );
                    PrimitiveArray::from_byte_buffer(buffer, PType::U32, Validity::NonNullable)
                        .into_array()
                },
            ] {
                let original = address(&values);
                let rows =
                    join.consume(probe(&[Some(1); 3], values), context, 3, &mut |batch| {
                        assert_eq!(
                            pairs(&batch),
                            vec![(Some(7), None), (Some(8), None), (Some(9), None)]
                        );
                        assert_ne!(
                            address(&logical_field_from_native_array(&batch, "left_id")?),
                            original
                        );
                        retained.push(batch);
                        Ok(())
                    })?;
                assert_eq!(rows, 3);
            }
            Ok(())
        })
        .unwrap();
    drop((session, foreign));
    assert_eq!(foreign_memory.snapshot().reserved_bytes, 0);
    assert_eq!(retained.len(), 5);
    let one =
        crate::owned_buffers::allocation_capacity(12, vortex::buffer::Alignment::new(4)).unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 5 * one);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn hidden_join_payloads_still_validate_only_matched_rows_in_source_order() {
    for side in [Side::Left, Side::Right] {
        for bad_matches in [false, true] {
            let mut binding = left_only();
            binding.columns.push((side, "bad".into()));
            binding.fields.push((
                "bad".into(),
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ));
            binding.retained = Some(vec![true, false]);
            let with_bad = |array: ArrayRef, bad_row: usize| {
                StructArray::new(
                    FieldNames::from(["key", "id", "bad"]),
                    vec![
                        logical_field_from_native_array(&array, "key").unwrap(),
                        logical_field_from_native_array(&array, "id").unwrap(),
                        PrimitiveArray::from_iter(
                            (0..array.len())
                                .map(|row| if row == bad_row { f64::INFINITY } else { 0.0 }),
                        )
                        .into_array(),
                    ],
                    array.len(),
                    Validity::NonNullable,
                )
                .into_array()
            };
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            let memory = session.memory().clone();
            let mut observed = Vec::new();
            let result =
                session.with_native_execution_context(&CancellationToken::default(), |context| {
                    let mut join = Join::new(&binding, context.memory())?;
                    let right = signed_input(&dense(), 0, 0);
                    let right = if side == Side::Right {
                        with_bad(right, 31)
                    } else {
                        right
                    };
                    join.build(right, context, 4)?;
                    let keys = [Some(1), Some(if bad_matches { 31 } else { 128 }), Some(9)];
                    let left = probe(&keys, ids(context, keys.len()));
                    let left = if side == Side::Left {
                        with_bad(left, 1)
                    } else {
                        left
                    };
                    #[cfg(debug_assertions)]
                    let work = native_relational_observation::Session::start();
                    let result = join.consume(left, context, 4, &mut |batch| {
                        observed.extend(pairs(&batch));
                        Ok(())
                    });
                    #[cfg(debug_assertions)]
                    assert_eq!(
                        work.finish().join_exact_membership_rows,
                        if side == Side::Left { 3 } else { 0 }
                    );
                    result
                });
            if bad_matches {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("finite declared dtype")
                );
                assert_eq!(observed, Vec::<Pair>::new());
            } else {
                assert_eq!(result.unwrap(), 2);
                assert_eq!(observed, [(Some(7), None), (Some(9), None)]);
            }
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn composite_probe_filter_only_publishes_completed_keys_and_survives_worker_handoff() {
    use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;
    use std::sync::Arc;

    let mut binding = signed_spec(Kind::Inner);
    binding.left_keys.push("id".into());
    binding.right_keys.push("id".into());
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut join = Join::new(&binding, context.memory())?;
            let mut keys = dense();
            keys.push(None);
            join.build(signed_input(&keys, 0, 2), context, 32)?;
            assert!(join.probe_runtime_filters(context).is_err());
            join.build(signed_input(&[Some(0), Some(1)], 0, 1), context, 32)?;
            join.finish_build(None, context)?;
            assert_eq!(join.join_work()?.runtime_filter.build_keys, 128);
            assert!(
                join.probe_filters_for(binding.left_keys[..1].iter(), true, context)
                    .is_err()
            );
            assert!(
                join.probe_filters_for(binding.left_keys.iter(), false, context)?
                    .is_empty()
            );
            let source = join.probe_runtime_filters(context)?;
            assert!(source[0].key_predicate.is_none());
            let fields = [
                (
                    "key".to_owned(),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
                (
                    "id".to_owned(),
                    DType::Primitive(PType::U32, Nullability::NonNullable),
                ),
            ];
            let shared = join.into_shared(&fields, context)?;
            let worker = shared.probe_runtime_filters(context)?;
            assert!(Arc::ptr_eq(
                source[0].membership.as_ref().unwrap(),
                worker[0].membership.as_ref().unwrap(),
            ));
            let array = signed_input(&keys, 0, 0);
            let mask = apply_membership_mask(&array, &source, None, context)?.into_mask();
            assert_eq!(mask.true_count(), 128);
            assert!(!mask.value(128));
            let mut output = Vec::new();
            shared.consume_shared(array, context, 16, &mut |batch| {
                output.extend(pairs(&batch));
                Ok(())
            })?;
            let expected: Vec<_> = (0..128)
                .flat_map(|id| {
                    std::iter::repeat_n((Some(id), Some(id)), if id < 2 { 2 } else { 1 })
                })
                .collect();
            assert_eq!(output, expected);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn shared_join_probe_filter_reuses_hashes_under_pressure_for_ordinary_and_membership_builds() {
    use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;
    use std::sync::Arc;

    for kind in [Kind::Inner, Kind::Right, Kind::LeftSemi] {
        let binding = signed_spec(kind);
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut join = Join::new(&binding, context.memory())?;
                join.build(signed_input(&dense(), 0, 1), context, 32)?;
                join.build(
                    signed_input(&[Some(37), None, Some(127)], 128, 2),
                    context,
                    32,
                )?;
                join.finish_build(None, context)?;
                let work = join.join_work()?.runtime_filter;
                assert_eq!(
                    (work.build_keys, work.admitted, work.retained_bytes),
                    (128, 1, 256)
                );
                let before = memory.snapshot();
                let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
                let filters = join.probe_runtime_filters(context)?;
                let alias = ["renamed".to_owned()];
                let named = join.probe_filters_for(alias.iter(), true, context)?;
                assert_eq!(named[0].probe_columns, alias);
                assert!(Arc::ptr_eq(
                    filters[0]
                        .membership
                        .as_ref()
                        .expect("sealed build already paid for membership"),
                    named[0].membership.as_ref().unwrap()
                ));
                let bounds = join.probe_filters_for(alias.iter(), false, context)?;
                assert!(bounds[0].key_predicate.is_some() && bounds[0].membership.is_none());
                drop(pressure);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                let mut keys = dense();
                keys.push(None);
                let array = signed_input(&keys, 0, 0);
                let mask = apply_membership_mask(&array, &filters, None, context)?.into_mask();
                assert_eq!(mask.true_count(), 128);
                assert!(!mask.value(128));
                assert_eq!(join.join_work()?.runtime_filter.probe_rows, 0);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn shared_join_probe_filter_keeps_optional_small_build_admission() {
    let binding = signed_spec(Kind::Inner);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut join = Join::new(&binding, context.memory())?;
            join.build(signed_input(&dense()[..127], 0, 0), context, 32)?;
            join.finish_build(None, context)?;
            assert_eq!(join.join_work()?.runtime_filter.declined_small, 1);
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            #[cfg(debug_assertions)]
            let work = native_relational_observation::Session::start();
            let declined = join.probe_runtime_filters(context)?;
            assert!(declined[0].key_predicate.is_some() && declined[0].membership.is_none());
            drop(pressure);
            let admitted = join.probe_runtime_filters(context)?;
            assert!(admitted[0].membership.is_some());
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().source_bloom_builds, 1);
            assert_eq!(
                memory.snapshot().reserved_bytes,
                before.reserved_bytes + 256
            );
            drop(admitted);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn remapped_runtime_filter_keeps_one_credit_after_join_release() {
    use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;
    use std::sync::Arc;
    let binding = left_only();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let (last, bytes) = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let baseline = memory.snapshot().reserved_bytes;
            let mut join = Join::new(&binding, context.memory())?;
            join.build(signed_input(&dense(), 0, 0), context, 32)?;
            join.finish_build(None, context)?;
            let before = memory.snapshot().reserved_bytes;
            #[cfg(debug_assertions)]
            let work = native_relational_observation::Session::start();
            let bytes = join.join_work()?.runtime_filter.retained_bytes;
            assert_eq!(bytes, 256);
            let original = join.probe_runtime_filters(context)?;
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().source_bloom_builds, 0);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let remapped = original[0]
                .remap(|key| (key == "key").then(|| "alias".to_owned()))
                .unwrap();
            assert!(Arc::ptr_eq(
                original[0].membership.as_ref().unwrap(),
                remapped.membership.as_ref().unwrap()
            ));
            let last = remapped.clone();
            assert_eq!(memory.snapshot().reserved_bytes, before);
            drop((join, original));
            assert_eq!(memory.snapshot().reserved_bytes, baseline + bytes);
            let input = StructArray::new(
                FieldNames::from(["alias"]),
                vec![PrimitiveArray::from_option_iter([Some(1i64), Some(127), None]).into_array()],
                3,
                Validity::NonNullable,
            )
            .into_array();
            let mask = apply_membership_mask(&input, &[remapped], None, context)?.into_mask();
            assert!(mask.value(0) && mask.value(1) && !mask.value(2));
            assert_eq!(memory.snapshot().reserved_bytes, baseline + bytes + 1);
            drop(mask);
            assert_eq!(memory.snapshot().reserved_bytes, baseline + bytes);
            Ok((last, bytes))
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, bytes);
    drop(last);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn exact_dense_membership_stops_at_a_rejected_batch_boundary() {
    let binding = left_only();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.memory().clone();
    let result = session.with_native_execution_context(&token, |context| {
        let mut join = Join::new(&binding, context.memory())?;
        join.build(signed_input(&dense(), 0, 0), context, 3)?;
        let input = probe(&[Some(7); 8], ids(context, 8));
        #[cfg(debug_assertions)]
        let work = native_relational_observation::Session::start();
        let result = join.consume(input, context, 3, &mut |batch| {
            assert_eq!(batch.len(), 3);
            token.cancel();
            context.check_cancelled()
        });
        #[cfg(debug_assertions)]
        {
            let counts = work.finish();
            assert_eq!(counts.join_exact_membership_rows, 3);
            assert_eq!(counts.join_forwarded_columns, 0);
        }
        result
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
