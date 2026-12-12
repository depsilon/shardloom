use super::*;
use crate::{
    local_primitives::{logical_field_from_native_array, native_relational_batch},
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    VortexSessionDefault as _,
    array::{
        IntoArray as _, VortexSessionExecute as _,
        arrays::{ConstantArray, ListViewArray, PrimitiveArray, StructArray},
        validity::Validity,
    },
    session::VortexSession,
};

fn source(rows: usize) -> ArrayRef {
    StructArray::from_fields(&[(
        "n",
        PrimitiveArray::from_option_iter(
            (0..rows).map(|row| (!row.is_multiple_of(11)).then(|| u64::try_from(row).unwrap())),
        )
        .into_array(),
    )])
    .unwrap()
    .into_array()
}

fn fields(array: &ArrayRef) -> Vec<(String, DType)> {
    let fields = array.dtype().as_struct_fields();
    fields
        .names()
        .iter()
        .zip(fields.fields())
        .map(|(name, dtype)| (name.to_string(), dtype))
        .collect()
}

#[test]
fn compact_local_selection_masks_carry_full_and_empty_extents_without_ordinals() {
    for extent in [0, 1, 8192, 65_536, 65_537] {
        let input = source(extent);
        let schema = fields(&input);
        for keep in [true, false] {
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let before = context.memory().snapshot().reserved_bytes;
                    let mask = if keep {
                        Mask::new_true(extent)
                    } else {
                        Mask::new_false(extent)
                    };
                    let selection = LocalSelection::from_mask(&mask, context)?;
                    assert_eq!(context.memory().snapshot().reserved_bytes, before);
                    drop(mask);
                    let mut execution = context.native_session().create_execution_ctx();
                    for batch_rows in [8192, usize::MAX] {
                        let mut start = 0;
                        selection.for_each_batch(
                            &input,
                            &schema,
                            batch_rows,
                            context,
                            &mut |batch| {
                                assert!(keep);
                                assert_eq!(batch.len(), (extent - start).min(batch_rows));
                                assert_eq!(batch.dtype(), input.dtype());
                                assert_eq!(context.memory().snapshot().reserved_bytes, before);
                                for row in [0, batch.len() / 2, batch.len() - 1] {
                                    assert_eq!(
                                        batch.execute_scalar(row, &mut execution).unwrap(),
                                        input.execute_scalar(start + row, &mut execution).unwrap()
                                    );
                                }
                                start += batch.len();
                                Ok(())
                            },
                        )?;
                        assert_eq!(start, if keep { extent } else { 0 });
                    }
                    assert!(
                        selection
                            .for_each_batch(&input, &schema, 0, context, &mut |_| unreachable!())
                            .is_err()
                    );
                    assert!(
                        selection
                            .for_each_batch(
                                &source(extent + 1),
                                &schema,
                                1,
                                context,
                                &mut |_| unreachable!()
                            )
                            .is_err()
                    );
                    Ok(())
                })
                .unwrap();
            let snapshot = session.snapshot().memory;
            assert_eq!(snapshot.reserved_bytes, 0);
            // Only the projection's field metadata can need scratch. Even a
            // temporary U16 take on a complete batch would exceed this bound.
            assert!(snapshot.peak_reserved_bytes < 1024);
        }
    }
}

#[test]
fn compact_local_selection_masks_preserve_missing_rows_and_nonidentity_gathers() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            for extent in [3, 65_536, 65_537] {
                let input = source(extent);
                let missing = extent / 2;
                let mask = Mask::from_indices(extent, (0..extent).filter(|&i| i != missing));
                let mut selection = LocalSelection::from_mask(&mask, context)?;
                let mut seen = 0;
                selection.for_each_batch(&input, &fields(&input), 8191, context, &mut |batch| {
                    for row in [
                        0,
                        batch.len() - 1,
                        missing.saturating_sub(seen).min(batch.len() - 1),
                    ] {
                        let pos = seen + row;
                        assert_eq!(
                            batch.execute_scalar(row, &mut execution).unwrap(),
                            input
                                .execute_scalar(pos + usize::from(pos >= missing), &mut execution)
                                .unwrap()
                        );
                    }
                    seen += batch.len();
                    Ok(())
                })?;
                assert_eq!(seen, extent - 1);
                if extent == 3 {
                    selection = LocalSelection::new(extent, context)?;
                    for row in [1, 1, 0] {
                        selection.push(row)?;
                    }
                    let mut delivered = 0;
                    selection.for_each_batch(
                        &input,
                        &fields(&input),
                        3,
                        context,
                        &mut |batch| {
                            for row in [1, 1, 0] {
                                assert_eq!(
                                    batch.execute_scalar(delivered, &mut execution).unwrap(),
                                    input.execute_scalar(row, &mut execution).unwrap()
                                );
                                delivered += 1;
                            }
                            Ok(())
                        },
                    )?;
                    assert_eq!(delivered, 3);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_masks_stop_at_cancellation_including_the_final_batch() {
    for batch_rows in [2, 4] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let input = source(4);
        let mut calls = 0;
        let result =
            session.with_native_execution_context(&CancellationToken::default(), |context| {
                let selection = LocalSelection::from_mask(&Mask::new_true(4), context)?;
                let result = selection.for_each_batch(
                    &input,
                    &fields(&input),
                    batch_rows,
                    context,
                    &mut |_| {
                        calls += 1;
                        context.cancellation().cancel();
                        Ok(())
                    },
                );
                assert!(LocalSelection::from_mask(&Mask::new_false(4), context).is_err());
                assert!(result.is_err());
                result
            });
        assert_eq!(calls, 1);
        assert!(result.unwrap_err().to_string().contains("cancelled"));
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

#[test]
fn compact_local_selection_width_edges_preserve_ordinals_and_nulls() {
    for extent in [0, 1, 65_535, 65_536, 65_537] {
        let input = source(extent);
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut selection = LocalSelection::new(extent, context)?;
                assert_eq!(
                    matches!(selection.rows, AllOr::Some(Indices::Compact(_))),
                    extent <= 65_536
                );
                assert!(selection.push(extent).is_err());
                let rows = if extent == 0 {
                    vec![]
                } else {
                    vec![extent - 1, 0, extent / 2, extent - 1]
                };
                for &row in &rows {
                    selection.push(row)?;
                }
                let mut execution = context.native_session().create_execution_ctx();
                let mut position = 0;
                selection.for_each_batch(&input, &fields(&input), 2, context, &mut |batch| {
                    assert_eq!(batch.dtype(), input.dtype());
                    for row in 0..batch.len() {
                        assert_eq!(
                            batch.execute_scalar(row, &mut execution).unwrap(),
                            input
                                .execute_scalar(rows[position], &mut execution)
                                .unwrap(),
                        );
                        position += 1;
                    }
                    Ok(())
                })?;
                assert_eq!(position, rows.len());
                if extent == 0 {
                    let empty = select_compact_batch(&input, &fields(&input), &[], context)?;
                    assert_eq!(empty.dtype(), input.dtype());
                    assert_eq!(empty.len(), 0);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

#[test]
fn compact_local_selection_sliced_masks_predicates_and_ranked_rows_agree_exhaustively() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let input = source(8);
    let schema = fields(&input);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut exec = context.native_session().create_execution_ctx();
            for pattern in 0..=u8::MAX {
                let selected = |index: usize| pattern & (1 << index) != 0;
                let rows = (0..8).filter(|&i| selected(i)).collect::<Vec<_>>();
                let positions = rows.iter().map(|&i| 97 + i as u64).collect::<Vec<_>>();
                // Place non-selected neighbors and set bits outside the slice, so
                // the Vortex mask has a non-byte-aligned origin.
                let outer = Mask::from_indices(
                    14,
                    [0].into_iter()
                        .chain(rows.iter().map(|i| i + 3))
                        .chain([13]),
                );
                let mask = outer.slice(3..11);
                let contiguous = rows.windows(2).all(|pair| pair[1] == pair[0] + 1);
                let expected_run = rows
                    .first()
                    .and_then(|&first| contiguous.then_some(first..first + rows.len()));
                assert_eq!(mask_run(&mask), expected_run);
                for selection in [
                    LocalSelection::from_mask(&mask, context)?,
                    LocalSelection::from_predicate(8, context, |row| Ok(selected(row)))?,
                    LocalSelection::from_source_positions(8, 97, &positions, context)?,
                ] {
                    assert_eq!(
                        matches!(
                            selection.rows,
                            AllOr::None | AllOr::All | AllOr::Some(Indices::Run(_))
                        ),
                        contiguous
                    );
                    let mut cursor = 0;
                    selection.for_each_batch(&input, &schema, 3, context, &mut |batch| {
                        assert!((1..=3).contains(&batch.len()));
                        for index in 0..batch.len() {
                            assert_eq!(
                                batch.execute_scalar(index, &mut exec).unwrap(),
                                input.execute_scalar(rows[cursor], &mut exec).unwrap()
                            );
                            cursor += 1;
                        }
                        Ok(())
                    })?;
                    assert_eq!(cursor, rows.len());
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn ranked_positions_use_the_batch_origin_and_require_strict_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let extent = 65_537;
            let input = source(extent);
            let schema = fields(&input);
            let base = u64::MAX - extent as u64;
            let before = context.memory().snapshot().reserved_bytes;
            for invalid in [
                vec![base - 1],
                vec![base + 1, base + 1],
                vec![base + 6, base + 3],
                vec![base, base + 2, base + 1],
                vec![u64::MAX],
            ] {
                assert!(
                    LocalSelection::from_source_positions(extent, base, &invalid, context).is_err()
                );
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
            let rows = [3, 14, extent - 1];
            let winners = rows.map(|row| base + row as u64);
            let selected = LocalSelection::from_source_positions(extent, base, &winners, context)?;
            // The original extent still requires wide indices. Only three positions
            // are needed, so the owner fits in the allocator's minimum eight slots.
            assert_eq!(
                context.memory().snapshot().reserved_bytes - before,
                (8 * std::mem::size_of::<usize>()) as u64
            );
            let mut received = 0;
            let mut exec = context.native_session().create_execution_ctx();
            selected.for_each_batch(&input, &schema, 2, context, &mut |batch| {
                for row in 0..batch.len() {
                    assert_eq!(
                        batch.execute_scalar(row, &mut exec).unwrap(),
                        input.execute_scalar(rows[received], &mut exec).unwrap()
                    );
                    received += 1;
                }
                Ok(())
            })?;
            assert_eq!(received, rows.len());
            drop(selected);
            let mut visits = 0;
            let err = LocalSelection::from_predicate(extent, context, |row| {
                visits += 1;
                if row == extent - 1 {
                    return Err(failed("late predicate failure"));
                }
                Ok((3..7).contains(&row))
            })
            .err()
            .unwrap();
            assert_eq!(visits, extent);
            assert!(err.to_string().contains("late predicate failure"));
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
#[cfg(debug_assertions)]
fn compact_local_selection_typed_filter_uses_no_ordinal_storage_for_uniform_masks() {
    use crate::local_primitives::{
        native_relational_expression::{Expression, Kind},
        native_relational_observation,
    };
    use vortex::array::arrays::BoolArray;

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let extent = 8192;
    let flag = || {
        Expression::new(
            DType::Bool(Nullability::NonNullable),
            Kind::Column("keep".into()),
        )
    };
    let negated = Expression::new(
        DType::Bool(Nullability::NonNullable),
        Kind::Unary(shardloom_core::UnaryOp::Not, Box::new(flag())),
    );
    assert!(negated.filter_recipe().is_some());
    assert!(flag().filter_recipe().is_none());
    let values = source(extent);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (predicate, invert) in [(flag(), false), (negated, true)] {
                for step in [0, 1, 2] {
                    let keep = BoolArray::from_iter(
                        (0..extent).map(|i| (step > 0 && i.is_multiple_of(step)) != invert),
                    )
                    .into_array();
                    let input = StructArray::from_fields(&[
                        ("keep", keep),
                        ("n", logical_field_from_native_array(&values, "n")?),
                    ])
                    .unwrap()
                    .into_array();
                    let observation = native_relational_observation::Session::start();
                    let mut rows = 0;
                    super::super::transform::apply_filter(
                        &predicate,
                        &fields(&values),
                        &input,
                        context,
                        &mut |batch| {
                            assert_eq!(batch.dtype(), values.dtype());
                            rows += batch.len();
                            Ok(())
                        },
                    )?;
                    let counts = observation.finish();
                    let expected = extent.checked_div(step).unwrap_or(0);
                    assert_eq!(rows, expected);
                    // The alternating control needs both the local owner and a U16 take.
                    let bytes = if step == 2 { (2 * expected) as u64 } else { 0 };
                    let capacity = if step == 2 && !invert {
                        // By the first gap, the rejected row at index 1 can
                        // no longer require an ordinal.
                        2 * (extent - 1) as u64
                    } else {
                        bytes
                    };
                    assert_eq!(counts.local_selection_capacity_bytes, capacity);
                    assert_eq!(counts.take_index_bytes, bytes);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_preserves_contiguous_native_slices() {
    let input = StructArray::from_fields(&[("n", ConstantArray::new(37i64, 4096).into_array())])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut selection = LocalSelection::new(input.len(), context)?;
            for row in 17..2065 {
                selection.push(row)?;
            }
            let before = context.memory().snapshot().reserved_bytes;
            selection.for_each_batch(&input, &fields(&input), 2048, context, &mut |batch| {
                assert_eq!(batch.len(), 2048);
                let column = logical_field_from_native_array(&batch, "n")?;
                assert_eq!(column.encoding_id().as_ref(), "vortex.constant");
                assert_eq!(column.nchildren(), 0);
                Ok(())
            })?;
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_reserves_before_allocation_and_retries_after_denial() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = context.memory().snapshot().reserved_bytes;
            let occupied = context
                .memory()
                .reserve(context.memory().snapshot().limit_bytes - before)?;
            for extent in [8192, 65_537] {
                assert!(LocalSelection::new(extent, context).is_err());
                assert_eq!(
                    context.memory().snapshot().reserved_bytes,
                    before + occupied.bytes()
                );
            }
            drop(occupied);
            for extent in [8192, 65_537] {
                let mut selection = LocalSelection::new(extent, context)?;
                let width = if extent <= 65_536 {
                    2
                } else {
                    std::mem::size_of::<usize>()
                };
                assert_eq!(
                    context.memory().snapshot().reserved_bytes - before,
                    u64::try_from(extent * width).unwrap()
                );
                selection.push(extent - 1)?;
                assert!(selection.push(extent).is_err());
                drop(selection);
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.denied_reservations, 2);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_rejects_changed_extent_zero_batch_and_failed_consumer() {
    let input = source(4);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut selection = LocalSelection::new(4, context)?;
            selection.push(3)?;
            selection.push(1)?;
            let before = context.memory().snapshot().reserved_bytes;
            let mut calls = 0;
            let mut consumer = |_batch| {
                calls += 1;
                Err(failed("consumer rejected selection"))
            };
            assert!(
                selection
                    .for_each_batch(&input, &fields(&input), 0, context, &mut consumer)
                    .is_err()
            );
            assert!(
                selection
                    .for_each_batch(
                        &input.slice(0..3).unwrap(),
                        &fields(&input),
                        2,
                        context,
                        &mut consumer
                    )
                    .is_err()
            );
            assert!(
                selection
                    .for_each_batch(&input, &fields(&input), 2, context, &mut consumer)
                    .is_err()
            );
            assert_eq!(calls, 1);
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            let mut successful = 0;
            selection.for_each_batch(&input, &fields(&input), 2, context, &mut |batch| {
                successful += batch.len();
                Ok(())
            })?;
            assert_eq!(successful, 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_cancellation_releases_all_scratch() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let input = source(4096);
    let result = session.with_native_execution_context(&CancellationToken::default(), |context| {
        let mut selection = LocalSelection::new(input.len(), context)?;
        for row in [4000, 0, 17] {
            selection.push(row)?;
        }
        context.cancellation().cancel();
        assert!(LocalSelection::new(4, context).is_err());
        assert!(
            selection
                .for_each_batch(&input, &fields(&input), 2, context, &mut |_| {
                    panic!("cancelled selection reached consumer")
                })
                .is_err()
        );
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("cancelled"));
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_output_retains_payload_and_indices_after_owner_drop() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let column = result_batch::build_column(
                &DType::Primitive(PType::I64, Nullability::Nullable),
                4,
                &context.native_session().host_allocator(),
                |row| {
                    Ok(match row {
                        0 => result_batch::Value::Int(11),
                        1 => result_batch::Value::Null,
                        2 => result_batch::Value::Int(29),
                        _ => result_batch::Value::Int(41),
                    })
                },
            )?;
            let input = StructArray::from_fields(&[("n", column)])
                .unwrap()
                .into_array();
            let mut selection = LocalSelection::new(input.len(), context)?;
            for row in [3, 1, 3, 0] {
                selection.push(row)?;
            }
            let mut output = None;
            selection.for_each_batch(&input, &fields(&input), 4, context, &mut |batch| {
                output = Some(batch);
                Ok(())
            })?;
            Ok(output.unwrap())
        })
        .unwrap();
    let retained = output.clone();
    drop((output, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    let native = VortexSession::default();
    let mut execution = native.create_execution_ctx();
    let values = logical_field_from_native_array(&retained, "n").unwrap();
    for (row, expected) in [Some(41i64), None, Some(41), Some(11)]
        .into_iter()
        .enumerate()
    {
        let value = values.execute_scalar(row, &mut execution).unwrap();
        if let Some(expected) = expected {
            assert_eq!(value, expected.into());
        } else {
            assert!(value.is_null());
        }
    }
    drop((values, retained, execution, native));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn compact_local_selection_nested_sliced_bases_preserve_duplicates_and_validity() {
    let nested = ListViewArray::try_new(
        PrimitiveArray::from_option_iter([Some(9i64), None, Some(-4)]).into_array(),
        PrimitiveArray::from_iter([0u64, 2, 2, 2]).into_array(),
        PrimitiveArray::from_iter([2u64, 0, 0, 1]).into_array(),
        Validity::from_iter([true, true, false, true]),
        &mut vortex::array::VortexSessionExecute::create_execution_ctx(
            &vortex::session::VortexSession::empty(),
        ),
    )
    .unwrap()
    .into_array();
    let source = StructArray::from_fields(&[("items", nested)])
        .unwrap()
        .into_array();
    let input = source.slice(1..4).unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut selection = LocalSelection::new(input.len(), context)?;
            for row in [2, 0, 2, 1] {
                selection.push(row)?;
            }
            let mut output = None;
            selection.for_each_batch(&input, &fields(&input), 4, context, &mut |batch| {
                output = Some(batch);
                Ok(())
            })?;
            Ok(output.unwrap())
        })
        .unwrap();
    assert_eq!(output.dtype(), input.dtype());
    let native = VortexSession::default();
    let mut execution = native.create_execution_ctx();
    let expected = [3, 1, 3, 2].map(|row| source.execute_scalar(row, &mut execution).unwrap());
    drop((source, input, session));
    for (row, expected) in expected.into_iter().enumerate() {
        assert_eq!(
            output.execute_scalar(row, &mut execution).unwrap(),
            expected
        );
    }
}

#[cfg(target_pointer_width = "64")]
#[test]
fn compact_local_selection_leaves_wide_global_gathers_ordered_nullable_and_exact() {
    let large = usize::try_from(u64::from(u32::MAX) + 18).unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = native_relational_batch::Table::new(context.memory())?;
            for (value, count) in [(23i64, large), (71, 7)] {
                let input = StructArray::from_fields(&[(
                    "n",
                    ConstantArray::new(value, count).into_array(),
                )])
                .unwrap()
                .into_array();
                table.push(native_relational_batch::Batch::new(input, &[], context)?)?;
            }
            let positions = [
                Some(large + 2),
                None,
                Some(large - 1),
                Some(1),
                Some(large + 2),
            ];
            let indices =
                native_relational_batch::index_array(positions.len(), true, context, |row| {
                    Ok(positions[row])
                })?;
            assert_eq!(
                indices.dtype(),
                &DType::Primitive(PType::U64, Nullability::Nullable)
            );
            let mut execution = context.native_session().create_execution_ctx();
            assert_eq!(
                indices.execute_scalar(0, &mut execution).unwrap(),
                u64::try_from(large + 2).unwrap().into()
            );
            let output = table.gather(&positions, true, context)?.column(
                "n",
                &DType::Primitive(PType::I64, Nullability::Nullable),
                context,
            )?;
            for (row, expected) in [Some(71i64), None, Some(23), Some(23), Some(71)]
                .into_iter()
                .enumerate()
            {
                let value = output.execute_scalar(row, &mut execution).unwrap();
                if let Some(expected) = expected {
                    assert_eq!(value, expected.into());
                } else {
                    assert!(value.is_null());
                }
            }
            assert!(table.gather(&[Some(large + 7)], false, context).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn compact_local_selection_predicate_failure_drops_scan_scratch_and_allows_new_work() {
    use super::super::prepare_relational_with_schema_in_session;
    use crate::{
        relational_query::{VortexRelationalFilter, VortexRelationalPlan, VortexRelationalScan},
        resident_memory_source::{
            MemoryColumn, MemoryColumnValues, MemorySourceBounds, ResidentMemorySource,
        },
    };
    use shardloom_core::{
        ColumnRef, ComparisonOp, DatasetUri, ExprId, Expression, ExpressionKind, LogicalDType,
        ScalarValue,
    };
    let mut policy =
        super::super::super::VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    policy.resource_envelope.memory_budget_bytes = 32 << 20;
    let session =
        ResidentVortexSession::new(policy.resource_envelope.memory_budget_bytes, 1).unwrap();
    let memory = session.memory().clone();
    let uri = DatasetUri::new("memory://compact-predicate-failure").unwrap();
    let expr = |kind| Expression::new(ExprId::new("predicate").unwrap(), kind);
    let scan = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: uri.clone(),
        projection: shardloom_plan::ProjectionRequest::All,
        predicate: None,
    });
    let filter = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: scan.clone(),
        predicate: expr(ExpressionKind::Compare {
            left: Box::new(expr(ExpressionKind::Cast {
                expr: Box::new(expr(ExpressionKind::Column(ColumnRef::new("n").unwrap()))),
                target_dtype: LogicalDType::Int64,
            })),
            op: ComparisonOp::Gt,
            right: Box::new(expr(ExpressionKind::Literal(ScalarValue::Int64(0)))),
        }),
    }));
    for (plan, fails) in [(filter, true), (scan, false)] {
        let prepared = prepare_relational_with_schema_in_session(policy, &session, |schemas| {
            schemas.register_memory_source(uri.clone(), |session| {
                ResidentMemorySource::from_columns(
                    session,
                    &[MemoryColumn {
                        name: "n",
                        values: MemoryColumnValues::Utf8(&[Some("1"), Some("bad"), None]),
                    }],
                    MemorySourceBounds::default(),
                )
            })?;
            Ok(plan)
        })
        .unwrap();
        let baseline = memory.snapshot().reserved_bytes;
        let result = prepared.collect_jsonl(&CancellationToken::default());
        if fails {
            assert!(result.is_err());
            assert_eq!(prepared.snapshot().completed_executions, 0);
        } else {
            assert_eq!(result.as_ref().unwrap().execution.output_rows, 3);
        }
        drop(result);
        assert_eq!(memory.snapshot().reserved_bytes, baseline);
        drop(prepared);
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn compact_local_selection_single_run_needs_no_ordinals_under_pressure() {
    for extent in [8192, 65_536, 65_537] {
        let input = source(extent);
        let schema = fields(&input);
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let baseline = context.memory().snapshot();
                let held = context
                    .memory()
                    .reserve(baseline.limit_bytes - baseline.reserved_bytes - 1024)?;
                let mut exec = context.native_session().create_execution_ctx();
                for run in [0..17, 13..extent - 1, extent - 1..extent] {
                    let before = context.memory().snapshot().reserved_bytes;
                    let mask = Mask::from_indices(extent, run.clone());
                    let mut calls = 0;
                    for selection in [
                        LocalSelection::from_mask(&mask, context)?,
                        LocalSelection::from_predicate(extent, context, |row| {
                            assert_eq!(calls, row);
                            calls += 1;
                            Ok(run.contains(&row))
                        })?,
                    ] {
                        assert_eq!(before, context.memory().snapshot().reserved_bytes);
                        let mut cursor = run.start;
                        selection.for_each_batch(&input, &schema, 8191, context, &mut |batch| {
                            assert_eq!(batch.len(), 8191.min(run.end - cursor));
                            for row in [0, batch.len() / 2, batch.len() - 1] {
                                assert_eq!(
                                    batch.execute_scalar(row, &mut exec).unwrap(),
                                    input.execute_scalar(row + cursor, &mut exec).unwrap()
                                );
                            }
                            cursor += batch.len();
                            Ok(())
                        })?;
                        assert_eq!(cursor, run.end);
                    }
                    assert_eq!(calls, extent);
                }
                drop(held);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}
