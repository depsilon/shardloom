//! Exercise ownership and validation at the shared retained-table boundary.

use super::*;
use crate::{
    local_primitives::native_relational_batch::Batch, resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    arrays::{
        DictArray, Primitive, StructArray, VarBinViewArray, primitive::PrimitiveArrayExt as _,
    },
    dtype::{FieldNames, Nullability, PType},
    validity::Validity,
};

fn push(table: &mut Table, column: ArrayRef, context: &NativeExecutionContext<'_>) -> Result<()> {
    let len = column.len();
    let record = StructArray::new(
        FieldNames::from(["value"]),
        vec![column],
        len,
        Validity::NonNullable,
    )
    .into_array();
    table.push(Batch::new(record, &[], context)?)?;
    Ok(())
}

fn address(column: &ArrayRef) -> *const u8 {
    column
        .as_opt::<Primitive>()
        .unwrap()
        .buffer_handle()
        .as_host()
        .as_ptr()
}

#[test]
fn complete_source_range_reuses_only_a_whole_credited_integer_allocation() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let (capacity, output) = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            let dtype = DType::Primitive(PType::U64, Nullability::NonNullable);
            let before = memory.snapshot().reserved_bytes;
            let source = result_batch::build_column(
                &dtype,
                1024,
                &context.native_session().host_allocator(),
                |row| Ok(result_batch::Value::UInt(row as u64)),
            )?;
            let capacity = memory.snapshot().reserved_bytes - before;
            let original = address(&source);
            push(&mut table, source, context)?;
            push(
                &mut table,
                PrimitiveArray::from_iter(1024u64..1028).into_array(),
                context,
            )?;
            let output = table
                .source_range(0..1024)?
                .column("value", &dtype, context)?;
            assert_eq!(address(&output), original);

            let partial = table.source_range(0..2)?.column("value", &dtype, context)?;
            assert_ne!(address(&partial), original);
            let crossing = table
                .source_range(1023..1027)?
                .column("value", &dtype, context)?;
            assert_eq!(
                crossing.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                &[1023, 1024, 1025, 1026]
            );
            let from_second = table
                .source_range(1025..1028)?
                .column("value", &dtype, context)?;
            assert_eq!(
                from_second.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                &[1025, 1026, 1027]
            );

            assert!(table.source_range(0..0).is_err());
            assert!(table.source_range(1024..usize::MAX).is_err());
            assert!(table.source_range(1028..1029).is_err());
            Ok((capacity, output))
        })
        .unwrap();
    drop(session);
    assert!(capacity >= 8192);
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    let alias = output.slice(5..7).unwrap();
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    drop(alias);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn record_take_projects_the_same_codes_before_decimal_gather() {
    use crate::native_provider_memory::decimal::{Leaf, fixture};
    use vortex::{
        array::{
            arrays::{Dict, dict::DictArraySlotsExt as _},
            dtype::DecimalDType,
        },
        buffer::Buffer,
    };
    let session = ResidentVortexSession::new(4 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let amount = fixture(
                Buffer::from(vec![i128::MIN, 41, -5, 19, i128::MAX]),
                DecimalDType::new(2, 0),
                Validity::NonNullable,
            );
            let dtype = amount.dtype().clone();
            let records = StructArray::new(
                FieldNames::from(["id", "amount"]),
                vec![
                    PrimitiveArray::from_iter(0_i64..5).into_array(),
                    amount.clone(),
                ],
                5,
                Validity::NonNullable,
            )
            .into_array();
            let codes = PrimitiveArray::from_iter([0_u16, 3, 1, 3, 4, 2]).into_array();
            let selected = records.take(codes.clone()).map_err(vortex_error)?;
            let field = logical_field_from_native_array(&selected, "amount")?;
            let mapping = field.as_opt::<Dict>().expect("field carries the take");
            assert!(ArrayRef::ptr_eq(mapping.codes(), &codes));
            assert!(ArrayRef::ptr_eq(mapping.values(), &amount));
            assert!(logical_field_from_native_array(&selected, "unknown").is_err());
            let mut table = Table::new(context.memory())?;
            table.push(Batch::new(selected.clone(), &[], context)?)?;
            table.push(Batch::new(
                selected.slice(1..6).map_err(vortex_error)?,
                &[],
                context,
            )?)?;
            #[cfg(debug_assertions)]
            let seen = crate::local_primitives::native_relational_observation::Session::start();
            let read = |positions: &[usize]| {
                table
                    .gather(positions, false, context)?
                    .column("amount", &dtype, context)
            };
            let scalar = read(&[5, 2, 3, 2])?;
            assert_eq!(
                Leaf::bind(&scalar).unwrap().buffer::<i128>().as_slice(),
                &[-5, 41, 19, 41]
            );
            let multiple = read(&[7, 1, 10, 6, 7, 2])?;
            assert_eq!(
                Leaf::bind(&multiple).unwrap().buffer::<i128>().as_slice(),
                &[41, 19, -5, 19, 41, 41]
            );
            #[cfg(debug_assertions)]
            {
                let observed = seen.finish();
                assert_eq!(observed.decimal_dictionary_rows, 4);
                assert_eq!(observed.decimal_provider_calls, 0);
            }
            for positions in [[2, 0], [10, 9], [3, 4]] {
                let error = read(&positions).err().expect("selected precision error");
                assert!(error.to_string().contains("precision"), "{error}");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn record_take_preserves_parent_validity_and_opaque_ownership() {
    use std::sync::Arc;
    use vortex::array::arrays::Dict;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let make = |validity| {
                StructArray::new(
                    FieldNames::from(["value"]),
                    vec![PrimitiveArray::from_iter([1_i64, 2, 3]).into_array()],
                    3,
                    validity,
                )
                .into_array()
            };
            let mut execution = context.native_session().create_execution_ctx();
            let codes = PrimitiveArray::from_iter([1_u8, 2, 0]).into_array();
            let masked = make(Validity::from_iter([true, false, true]))
                .take(codes.clone())
                .map_err(vortex_error)?;
            let gaps = make(Validity::NonNullable)
                .take(PrimitiveArray::from_option_iter([None, Some(2_u8), Some(0)]).into_array())
                .map_err(vortex_error)?;
            for input in [masked, gaps] {
                let field = logical_field_from_native_array(&input, "value")?;
                assert!(field.dtype().is_nullable());
                for (i, expected) in [None, Some(3_i64), Some(1)].into_iter().enumerate() {
                    let scalar = field
                        .execute_scalar(i, &mut execution)
                        .map_err(vortex_error)?;
                    assert_eq!(scalar.as_primitive().as_::<i64>(), expected);
                }
            }
            for owner in ["record", "take", "slice"] {
                let before = memory.snapshot().reserved_bytes;
                let lease = Arc::new(memory.reserve(4096)?);
                let mut rows = make(Validity::NonNullable);
                if owner == "record" {
                    rows = rows
                        .with_retained_owner(lease.clone())
                        .map_err(vortex_error)?;
                }
                let mut selected = rows.take(codes.clone()).map_err(vortex_error)?;
                if owner == "slice" {
                    selected = selected.slice(1..3).map_err(vortex_error)?;
                }
                if owner != "record" {
                    selected = selected
                        .with_retained_owner(lease.clone())
                        .map_err(vortex_error)?;
                }
                let projected = logical_field_from_native_array(&selected, "value")?;
                assert!(!projected.is::<Dict>());
                drop((rows, selected, lease));
                assert_eq!(memory.snapshot().reserved_bytes, before + 4096);
                drop(projected);
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn all_contiguous_ranges_match_original_dictionary_and_nested_values() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut text = Table::new(context.memory())?;
            let mut nested = Table::new(context.memory())?;
            let mut execution = context.native_session().create_execution_ctx();
            let mut expected = Vec::new();
            // Different dictionaries and offsets in each batch; the short
            // interior batches rule out any constant-stride assumption.
            for (part, codes) in [&[1_u8, 0, 2][..], &[], &[0], &[1, 0, 1, 2], &[2, 1]]
                .into_iter()
                .enumerate()
            {
                let mut domain = [
                    Some("東京\0"),
                    Some("long text beyond an inline view"),
                    None,
                ];
                if part % 2 != 0 {
                    domain.swap(0, 1);
                }
                let dictionary = DictArray::try_new(
                    PrimitiveArray::from_iter(codes.iter().copied()).into_array(),
                    VarBinViewArray::from_iter_nullable_str(domain).into_array(),
                )
                .unwrap()
                .into_array();
                let record = StructArray::new(
                    FieldNames::from(["name"]),
                    vec![dictionary.clone()],
                    codes.len(),
                    Validity::from_iter((0..codes.len()).map(|row| (part + row) % 3 != 1)),
                )
                .into_array();
                for row in 0..codes.len() {
                    expected.push([
                        dictionary.execute_scalar(row, &mut execution).unwrap(),
                        record.execute_scalar(row, &mut execution).unwrap(),
                    ]);
                }
                push(&mut text, dictionary, context)?;
                push(&mut nested, record, context)?;
            }
            for (field, table) in [&text, &nested].into_iter().enumerate() {
                let dtype = expected[0][field].dtype();
                for start in 0..expected.len() {
                    for end in start + 1..=expected.len() {
                        let column = table
                            .source_range(start..end)?
                            .column("value", dtype, context)?;
                        assert_eq!(column.len(), end - start);
                        assert_eq!(column.dtype(), dtype);
                        for (row, values) in expected[start..end].iter().enumerate() {
                            assert_eq!(
                                column.execute_scalar(row, &mut execution).unwrap(),
                                values[field],
                                "field {field} in {start}..{end} at {row}"
                            );
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn retained_coordinates_resolve_each_adjacent_batch_once_with_missing_rows() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            for range in [0_u64..3, 3..5, 5..12, 12..13] {
                push(
                    &mut table,
                    PrimitiveArray::from_iter(range).into_array(),
                    context,
                )?;
            }
            let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
            let rows = [Some(10), Some(4), None, Some(9), Some(3), Some(3)]
                .into_iter()
                .cycle()
                .take(8193)
                .collect::<Vec<_>>();
            let before = memory.snapshot();
            // Enough for the final U16 positions and their validity, not one
            // extra machine word per requested row.
            let pressure =
                memory.reserve(before.limit_bytes - before.reserved_bytes - (24 << 10))?;
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let gather = table.gather(&rows, true, context)?;
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.row_location_searches, 2);
                assert_eq!(counts.row_location_binary_searches, 2);
                assert_eq!(counts.take_index_bytes, 2 * rows.len() as u64);
            }
            drop(pressure);
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            gather.validate_column("value", &dtype, context)?;
            let output = gather.column("value", &dtype, context)?;
            #[cfg(debug_assertions)]
            {
                let work = work.finish();
                assert_eq!(work.take_index_bytes, 0);
                assert_eq!(work.raw_index_rows_validated, 0);
                assert_eq!(work.bound_index_rows_reused, 2 * rows.len() as u64);
                assert_eq!(work.numeric_gather_segment_batches, 1);
            }
            let mut execution = context.native_session().create_execution_ctx();
            for (index, expected) in rows.into_iter().enumerate() {
                let actual = output
                    .execute_scalar(index, &mut execution)
                    .map_err(vortex_error)?;
                assert_eq!(actual.as_primitive().as_::<usize>(), expected);
            }
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn retained_coordinates_skip_untouched_batches_and_reject_late_invalid_positions() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            for range in [0_u64..2, 2..65540, 65540..65541, 65541..65543, 65543..65547] {
                push(
                    &mut table,
                    PrimitiveArray::from_iter(range).into_array(),
                    context,
                )?;
            }
            let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
            let mut execution = context.native_session().create_execution_ctx();
            // A skipped batch larger than U16 is never included. Different
            // orders also close gaps from either side, with missing rows.
            for rows in [
                &[
                    Some(65546),
                    Some(0),
                    Some(65540),
                    None,
                    Some(1),
                    Some(65546),
                ][..],
                &[Some(65540), Some(65543), None, Some(65541), Some(65542)],
                &[Some(65544), None, Some(65540), Some(65541), Some(65546)],
                &[None, None, None],
                &[],
            ] {
                let gathered = table.gather(rows, true, context)?;
                assert_eq!(
                    gathered.indices().unwrap().dtype(),
                    &DType::Primitive(PType::U16, Nullability::Nullable)
                );
                let output = gathered.column("value", &dtype, context)?;
                assert_eq!(output.len(), rows.len());
                for (index, expected) in rows.iter().enumerate() {
                    let actual = output
                        .execute_scalar(index, &mut execution)
                        .map_err(vortex_error)?;
                    assert_eq!(actual.as_primitive().as_::<usize>(), *expected);
                }
            }
            for invalid in [65547, usize::MAX] {
                let error = table
                    .gather(&[Some(65540), Some(1), None, Some(invalid)], true, context)
                    .err()
                    .expect("out-of-range retained row");
                assert!(
                    error
                        .to_string()
                        .contains("row ordinal exceeds retained native input")
                );
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn retained_coordinates_bound_separated_batches_and_sparse_selection_domains() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            let mut source = Vec::new();
            for segment in 0..67_u64 {
                let values = vec![segment; usize::try_from(1 + segment % 4).unwrap()];
                source.extend_from_slice(&values);
                push(
                    &mut table,
                    PrimitiveArray::from_iter(values).into_array(),
                    context,
                )?;
            }
            let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
            let mut execution = context.native_session().create_execution_ctx();
            // Requests shorter and longer than the segment count must admit
            // exactly the same source rows, including when gaps close late.
            for count in [1, 2, 7, 22, 66, 67, 68, 257, 8193] {
                let rows: Vec<_> = (0..count)
                    .map(|i| match i % 7 {
                        0 => Some(source.len() - 1),
                        1 => None,
                        2 => Some(0),
                        3 => Some(1),
                        4 => Some(25),
                        _ => Some((i * 43 + 15) % source.len()),
                    })
                    .collect();
                let before = memory.snapshot();
                let pressure =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - (24 << 10))?;
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                let gather = table.gather(&rows, true, context)?;
                #[cfg(debug_assertions)]
                assert!(
                    observation.finish().row_location_searches
                        <= rows.iter().flatten().count() as u64
                );
                drop(pressure);
                let output = gather.column("value", &dtype, context)?;
                for (i, row) in rows.into_iter().enumerate() {
                    let actual = output
                        .execute_scalar(i, &mut execution)
                        .map_err(vortex_error)?;
                    assert_eq!(actual.as_primitive().as_::<u64>(), row.map(|j| source[j]));
                }
            }
            assert_eq!(memory.snapshot().denied_reservations, 0);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn retained_coordinates_keep_missing_distinct_and_poll_during_an_all_missing_scan() {
    assert_eq!(size_of::<SourceRow>(), size_of::<usize>());
    for value in [None, Some(0), Some(1), Some(65535), Some(usize::MAX - 1)] {
        assert_eq!(SourceRow::new(value).unwrap().get(), value);
    }
    assert!(SourceRow::new(Some(usize::MAX)).is_err());
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let visited = std::cell::Cell::new(0);
    let result = session.with_native_execution_context(&token, |context| {
        let table = Table::new(context.memory())?;
        table
            .gather_positions(
                8193,
                true,
                |i| {
                    visited.set(i + 1);
                    if i == 1700 {
                        token.cancel();
                    }
                    None
                },
                context,
            )
            .map(drop)
    });
    assert!(result.is_err());
    assert_eq!(visited.get(), 2048);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn sparse_gather_reads_selected_patches_or_reuses_the_matching_key() {
    use vortex::{
        array::arrays::SliceArray, encodings::fastlanes::bitpack_compress::bitpack_encode,
    };
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let names = [String::from("other"), String::from("value")];
            let mut table = Table::new(context.memory())?;
            for (index, codes) in [vec![0u16, 2, 1], vec![1], vec![2, 1, 0, 2]]
                .into_iter()
                .enumerate()
            {
                let base = i64::try_from(index).unwrap() * 10;
                let values = PrimitiveArray::from_iter((0..2048).map(|i| match i {
                    1023 => base + 1,
                    1024 => 100_000 + base,
                    1025 => base + 3,
                    _ => 7,
                }));
                let packed = bitpack_encode(&values, 5, None, &mut execution)
                    .unwrap()
                    .into_array();
                let frame = |owner, base: i64| {
                    vortex::encodings::fastlanes::FoR::try_new(owner, base.into())
                        .unwrap()
                        .into_array()
                };
                let slice = |owner| SliceArray::try_new(owner, 1023..1026).unwrap().into_array();
                // Patch at 1024 becomes position 1 on both sides of a frame.
                let sliced = match index {
                    1 => slice(frame(packed, 1_000)),
                    2 => frame(slice(packed), -500),
                    _ => slice(packed),
                };
                let len = codes.len();
                let column =
                    DictArray::try_new(PrimitiveArray::from_iter(codes).into_array(), sliced)
                        .unwrap()
                        .into_array();
                let other =
                    PrimitiveArray::from_iter(std::iter::repeat_n(99_i64, len)).into_array();
                let record = StructArray::new(
                    FieldNames::from(["other", "value"]),
                    vec![other, column],
                    len,
                    Validity::NonNullable,
                )
                .into_array();
                table.push(Batch::new(record, &names, context)?)?;
            }
            let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
            for positions in [
                vec![Some(4), None, Some(6), Some(0), Some(5), Some(2), Some(5)],
                vec![Some(4), Some(3), Some(5), None, Some(2), Some(1), Some(0)],
            ] {
                let gather = table.gather(&positions, true, context)?;
                let before = memory.snapshot().reserved_bytes;
                for keyed in [false, true] {
                    #[cfg(debug_assertions)]
                    let work =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let column = if keyed {
                        gather.build_column("value", &dtype, &names, context)?
                    } else {
                        gather.column("value", &dtype, context)?
                    };
                    #[cfg(debug_assertions)]
                    {
                        let counts = work.finish();
                        assert_eq!(counts.numeric_gather_key_rows, if keyed { 6 } else { 0 });
                        assert_eq!(
                            counts.numeric_gather_encoded_rows,
                            if keyed { 0 } else { 6 }
                        );
                    }
                    let mask = column
                        .validity()
                        .unwrap()
                        .execute_mask(positions.len(), &mut execution)
                        .unwrap();
                    let data = column.as_::<Primitive>();
                    let values = data.as_slice::<i64>();
                    let expected = [1_i64, 3, 100_000, 101_010, -477, 99_520, -479, -477];
                    for (row, position) in positions.iter().enumerate() {
                        assert_eq!(
                            mask.value(row).then(|| values[row]),
                            position.map(|i| expected[i])
                        );
                    }
                }
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn date_gather_rewraps_the_selected_storage_with_its_original_unit() {
    use vortex::array::arrays::{Extension, ExtensionArray, extension::ExtensionArrayExt as _};
    use vortex::encodings::fastlanes::{FoR, bitpack_compress::bitpack_encode};
    use vortex::extension::datetime::{Date, TimeUnit};
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let mut table = Table::new(context.memory())?;
            let date = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
            for base in [-20_000_i32, 10_000] {
                let input = PrimitiveArray::from_iter(0..2048_i32);
                let packed = bitpack_encode(&input, 11, None, &mut execution)
                    .unwrap()
                    .into_array();
                let storage = FoR::try_new(packed, base.into()).unwrap().into_array();
                push(
                    &mut table,
                    ExtensionArray::try_new(date.clone(), storage)
                        .unwrap()
                        .into_array(),
                    context,
                )?;
            }
            let dtype = DType::Extension(Date::new(TimeUnit::Days, Nullability::Nullable).erased());
            let gather = table.gather(
                &[Some(4095), None, Some(1024), Some(2048), Some(4095)],
                true,
                context,
            )?;
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let output = gather.column("value", &dtype, context)?;
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().numeric_gather_encoded_rows, 4);
            assert_eq!(output.dtype(), &dtype);
            let storage = output.as_::<Extension>().storage_array().clone();
            for (row, expected) in [
                Some(12_047),
                None,
                Some(-18_976),
                Some(10_000),
                Some(12_047),
            ]
            .into_iter()
            .enumerate()
            {
                assert_eq!(
                    storage
                        .execute_scalar(row, &mut execution)
                        .unwrap()
                        .as_primitive()
                        .as_::<i32>(),
                    expected
                );
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn packed_code_must_be_inside_the_selected_slice_and_is_checked_on_demand() {
    use vortex::{
        array::arrays::SliceArray, encodings::fastlanes::bitpack_compress::bitpack_encode,
    };
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let cancellation = CancellationToken::default();
    let result = session.with_native_execution_context(&cancellation, |context| {
        let mut execution = context.native_session().create_execution_ctx();
        let values = PrimitiveArray::from_iter(0u32..1024);
        let packed = bitpack_encode(&values, 10, None, &mut execution)
            .unwrap()
            .into_array();
        let mut table = Table::new(context.memory())?;
        for start in [126, 732] {
            let slice = SliceArray::try_new(packed.clone(), start..start + 2)
                .unwrap()
                .into_array();
            let codes = PrimitiveArray::from_iter([0u16, 2, 1]).into_array();
            push(
                &mut table,
                DictArray::try_new(codes, slice).unwrap().into_array(),
                context,
            )?;
        }
        let dtype = DType::Primitive(PType::U32, Nullability::NonNullable);
        let gather = table.gather(&[Some(5), Some(0)], false, context)?;
        let before = memory.snapshot().reserved_bytes;
        let selected = gather.column("value", &dtype, context)?;
        assert_eq!(selected.as_::<Primitive>().as_slice::<u32>(), &[733, 126]);
        drop(selected);
        {
            let invalid = table.gather(&[Some(3), Some(1)], false, context)?;
            let error = invalid.column("value", &dtype, context).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("gather code exceeds its dictionary"),
                "{error}"
            );
        }
        assert_eq!(memory.snapshot().reserved_bytes, before);
        cancellation.cancel();
        assert!(matches!(
            gather.column("value", &dtype, context),
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        Ok(())
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn indexed_segment_copy_keeps_float_policy_extent_and_sparse_order() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            for values in [
                vec![Some(1.0_f64), Some(f64::NAN)],
                vec![Some(f64::INFINITY)],
                vec![None, Some(-0.0), Some(2.0)],
            ] {
                push(
                    &mut table,
                    PrimitiveArray::from_option_iter(values).into_array(),
                    context,
                )?;
            }
            let dtype = DType::Primitive(PType::F64, Nullability::Nullable);
            let rows = [Some(5), Some(0), None, Some(3), Some(4), Some(5)];
            let gather = table.gather(&rows, true, context)?;
            let before = memory.snapshot().reserved_bytes;
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let column = gather.column("value", &dtype, context)?;
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().numeric_gather_segment_batches, 1);
            let mut execution = context.native_session().create_execution_ctx();
            let mask = column
                .validity()
                .unwrap()
                .execute_mask(rows.len(), &mut execution)
                .unwrap();
            let data = column.as_::<Primitive>();
            for (i, value) in [Some(2.0_f64), Some(1.0), None, None, Some(-0.0), Some(2.0)]
                .into_iter()
                .enumerate()
            {
                assert_eq!(mask.value(i), value.is_some());
                if let Some(value) = value {
                    assert_eq!(data.as_slice::<f64>()[i].to_bits(), value.to_bits());
                }
            }
            drop((mask, column));
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let invalid = table.gather(&[Some(5), Some(1)], false, context)?;
            let error = invalid.column("value", &dtype, context).unwrap_err();
            assert!(error.to_string().contains("finite declared dtype"));
            let raw = invalid.column_with_policy(
                "value",
                &dtype,
                native_payload::CopyPolicy::PreserveUnobserved,
                context,
            )?;
            assert!(raw.as_::<Primitive>().as_slice::<f64>()[1].is_nan());
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_range_validates_only_selected_floats_and_never_reorders_explicit_indices() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            let dtype = DType::Primitive(PType::F64, Nullability::NonNullable);
            for part in [&[f64::NAN, 2.0, 3.0][..], &[4.0], &[5.0, f64::INFINITY]] {
                push(
                    &mut table,
                    PrimitiveArray::from_iter(part.iter().copied()).into_array(),
                    context,
                )?;
            }
            let before = memory.snapshot().reserved_bytes;
            let selected = table.source_range(1..5)?.column("value", &dtype, context)?;
            assert_eq!(
                selected.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                &[2.0, 3.0, 4.0, 5.0]
            );
            drop(selected);
            for range in [0..3, 1..6, 4..6] {
                let error = table
                    .source_range(range)?
                    .column("value", &dtype, context)
                    .unwrap_err();
                assert!(
                    error.to_string().contains("finite declared dtype"),
                    "{error}"
                );
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            // These batches come from a larger, disordered permutation.
            // The exact consecutive middle can use a range across segments.
            for positions in [
                Rows::Positions(&[1, 2, 3, 4]),
                Rows::U16(&[1, 2, 3, 4]),
                Rows::U32(&[1, 2, 3, 4]),
            ] {
                let ordered = table.gather_ordered(positions, context)?;
                assert!(ordered.indices().is_none());
                let selected = ordered.column("value", &dtype, context)?;
                assert_eq!(
                    selected.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                    &[2.0, 3.0, 4.0, 5.0]
                );
            }
            for (positions, expected) in [
                ([1, 3, 2, 4], [2.0, 4.0, 3.0, 5.0]),
                ([1, 2, 2, 4], [2.0, 3.0, 3.0, 5.0]),
            ] {
                let ordered = table.gather_ordered(Rows::Positions(&positions), context)?;
                assert!(ordered.indices().is_some());
                let selected = ordered.column("value", &dtype, context)?;
                assert_eq!(
                    selected.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                    &expected
                );
            }
            assert!(
                table
                    .gather(&[Some(1), None, Some(3)], true, context)?
                    .indices()
                    .is_some()
            );
            assert!(
                table
                    .gather(&[Some(1), Some(2)], false, context)?
                    .indices()
                    .is_none()
            );
            let explicit = table
                .gather(&[Some(3), Some(1), Some(3), Some(4)], false, context)?
                .column("value", &dtype, context)?;
            assert_eq!(
                explicit.as_opt::<Primitive>().unwrap().as_slice::<f64>(),
                &[4.0, 2.0, 4.0, 5.0]
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
