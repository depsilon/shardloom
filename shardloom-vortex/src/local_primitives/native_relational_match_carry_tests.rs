//! Immutable build domains are read in original row coordinates.

use super::*;
use crate::local_primitives::native_relational_keys::Cell;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{
        IntoArray as _,
        arrays::{
            ChunkedArray, ConstantArray, ExtensionArray, FilterArray, PrimitiveArray, SliceArray,
            StructArray,
        },
        dtype::Nullability,
    },
    encodings::fastlanes::{BitPackedData, FoR},
    extension::datetime::{Date, TimeUnit},
    mask::Mask,
};

fn field(values: ArrayRef) -> ArrayRef {
    StructArray::from_fields(&[("field", values)])
        .unwrap()
        .into_array()
}

fn source(arrays: &[ArrayRef], context: &NativeExecutionContext<'_>) -> Result<Source> {
    let dtype = arrays[0]
        .dtype()
        .as_struct_fields_opt()
        .unwrap()
        .field("field")
        .unwrap();
    Ok(Source::try_new(
        &[("field".to_owned(), dtype)],
        &arrays.iter(),
        context,
        |_| false,
    )?
    .unwrap())
}

#[test]
fn carried_domains_follow_filters_nulls_and_multiple_constant_runs() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let storage = PrimitiveArray::from_option_iter([
                Some(5_i32),
                None,
                Some(2),
                Some(6),
                None,
                Some(3),
            ])
            .into_array();
            let packed = BitPackedData::encode(&storage, 3, &mut execution)
                .unwrap()
                .into_array();
            let filtered = FilterArray::new(
                packed,
                Mask::from_iter([false, true, true, false, false, true]),
            )
            .into_array();
            let shifted = FoR::try_new(filtered, (-3_i32).into())
                .unwrap()
                .into_array();
            let day = ExtensionArray::new(
                Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
                shifted,
            )
            .into_array();
            let mut days = source(&[field(day.clone()), field(day)], context)?;
            assert!(days.validated(0, 6).is_none());
            assert!(!days.carry_key(0, 5, context)?);
            assert!(days.carry_key(0, 6, context)?);
            let before = context.memory().snapshot().reserved_bytes;
            assert!(days.carry_key(0, 6, context)?);
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            let segments = days.validated(0, 6).unwrap();
            for (row, expected) in [
                (5, Cell::Date(0)),
                (1, Cell::Date(-1)),
                (3, Cell::Null),
                (2, Cell::Date(0)),
                (0, Cell::Null),
                (1, Cell::Date(-1)),
            ] {
                let (key, position) = segments.locate(row)?;
                assert_eq!(key.cell(position)?, expected);
            }
            assert!(segments.locate(6).is_err());
            let constant = |value: i32, n| field(ConstantArray::new(value, n).into_array());
            let mut labels = source(
                &[constant(3, 10_000), constant(-7, 2), constant(4, 11)],
                context,
            )?;
            assert!(labels.carry_key(0, 10_013, context)?);
            let segments = labels.validated(0, 10_013).unwrap();
            assert_eq!(segments.columns().map(KeyColumn::len).sum::<usize>(), 3);
            for (i, expected) in [
                (10_001, Cell::NegativeInteger(-7)),
                (10_012, Cell::NonnegativeInteger(4)),
                (9_999, Cell::NonnegativeInteger(3)),
                (10_000, Cell::NegativeInteger(-7)),
            ] {
                let (key, position) = segments.locate(i)?;
                assert_eq!(position, 0);
                assert_eq!(key.cell(position)?, expected);
            }
            assert!(segments.locate(10_013).is_err());
            let mut one = source(&[constant(8, 1_000_000)], context)?;
            assert!(one.carry_key(0, 1_000_000, context)?);
            let run = one.validated(0, 1_000_000).unwrap();
            assert!(run.single().is_none());
            assert_eq!(run.locate(999_999)?.1, 0);
            assert!(run.locate(1_000_000).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_prove_decimal_precision_only_for_complete_immutable_keys() {
    use crate::native_provider_memory::decimal::option_fixture;
    use vortex::array::dtype::DecimalDType;

    let dtype = DecimalDType::new(10, 2);
    let column = |n| field(option_fixture([None, Some(n)], dtype));
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let valid = column(-9_999_999_999);
            let late_invalid = column(10_000_000_000);
            let mut partial = source(&[valid.clone(), late_invalid], ctx)?;
            let before = ctx.memory().snapshot().reserved_bytes;
            assert!(!partial.carry_key(0, 4, ctx)?);
            assert!(partial.validated(0, 4).is_none());
            assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
            // An unmatched out-of-range value cannot preempt a match error.
            let selected = crate::local_primitives::native_local_selection::Take::indexed(
                4,
                2,
                false,
                ctx,
                |i| Ok(Some(i)),
            )?;
            let hidden = partial.column(0)?;
            hidden.validate_hidden(&selected, true, ctx)?;
            // The same owner and initial coordinates do not prove the added row.
            let wider = crate::local_primitives::native_local_selection::Take::indexed(
                4,
                3,
                false,
                ctx,
                |i| Ok(Some([0, 1, 3][i])),
            )?;
            let error = hidden.validate_hidden(&wider, true, ctx).unwrap_err();
            assert!(error.to_string().contains("precision"), "{error}");
            assert!(partial.validated(0, 4).is_none());
            hidden.validate_hidden(&selected, false, ctx)?;

            let mut exact = source(&[valid, column(17)], ctx)?;
            assert!(!exact.carry_key(0, 3, ctx)?);
            assert!(exact.carry_key(0, 4, ctx)?);
            let retained = ctx.memory().snapshot().reserved_bytes;
            assert!(exact.carry_key(0, 4, ctx)?);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, retained);
            for (i, expected) in [
                (3, Cell::Decimal(17, dtype)),
                (2, Cell::Null),
                (1, Cell::Decimal(-9_999_999_999, dtype)),
                (0, Cell::Null),
            ] {
                let (key, row) = exact.validated(0, 4).unwrap().locate(i)?;
                assert_eq!(key.cell(row)?, expected);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_bind_widened_decimal_storage_only_for_selected_values() {
    use crate::local_primitives::native_local_selection::Take;
    use vortex::{
        array::{
            arrays::WidenArray,
            dtype::{DecimalDType, PType},
        },
        encodings::decimal_byte_parts::DecimalByteParts,
    };

    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let storage =
                PrimitiveArray::from_option_iter([Some(-57_i16), None, Some(95)]).into_array();
            let msp = WidenArray::from_stored_integer(
                storage,
                DType::Primitive(PType::I64, Nullability::Nullable),
            )
            .unwrap();
            let decimal = DecimalByteParts::try_new(msp.clone(), DecimalDType::new(18, 2))
                .unwrap()
                .into_array();
            let fields = [("field".to_owned(), decimal.dtype().clone())];
            let mut owner =
                Source::try_new(&fields, &[field(decimal)].iter(), ctx, |_| true)?.unwrap();
            assert!(owner.column(0)?.selected().is_some());
            assert!(!owner.carry_key(0, 3, ctx)?);
            let take = Take::indexed(3, 4, false, ctx, |i| Ok(Some([2, 0, 1, 2][i])))?;
            owner.column(0)?.validate_hidden(&take, false, ctx)?;
            assert!(owner.validated(0, 3).is_none());

            // Widening a decimal part does not grant an unrelated integer view.
            let fields = [("field".to_owned(), msp.dtype().clone())];
            assert!(Source::try_new(&fields, &[field(msp)].iter(), ctx, |_| true)?.is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_validate_numeric_dictionaries_before_publication() {
    use vortex::{array::arrays::DictArray, encodings::sequence::Sequence};
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let column = |base: i32, last: u8| {
                let values = Sequence::try_new_typed(base, 2, Nullability::NonNullable, 3)
                    .unwrap()
                    .into_array();
                let codes = PrimitiveArray::from_option_iter([
                    Some(1_u8),
                    None,
                    Some(0),
                    Some(2),
                    Some(last),
                ])
                .into_array();
                DictArray::try_new(codes, values).unwrap().into_array()
            };
            let first = column(-5, 2);
            for last in [3, 1] {
                let mut table = source(&[field(first.clone()), field(column(30, last))], ctx)?;
                let before = ctx.memory().snapshot().reserved_bytes;
                assert_eq!(table.carry_key(0, 10, ctx)?, last == 1);
                if last == 3 {
                    assert!(table.validated(0, 10).is_none());
                    assert!(table.column(0)?.selected().is_some());
                    assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
                    continue;
                }
                let keys = table.validated(0, 10).unwrap();
                for (i, v) in [
                    Some(-3_i64),
                    None,
                    Some(-5),
                    Some(-1),
                    Some(-1),
                    Some(32),
                    None,
                    Some(30),
                    Some(34),
                    Some(32),
                ]
                .into_iter()
                .enumerate()
                {
                    let (key, pos) = keys.locate(i)?;
                    assert_eq!(key.exact_i64(pos)?, v);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_keep_mask_coordinates_across_primitive_and_constant_children() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let values = parts(vec![
                PrimitiveArray::from_iter([-4_i64, -3, 2, 1, 0]).into_array(),
                ConstantArray::new(90_i64, 4).into_array(),
                PrimitiveArray::from_iter([13_i64, -15, 17, -19]).into_array(),
            ]);
            let selected = FilterArray::new(
                values,
                Mask::from_iter([
                    true, true, false, true, false, false, true, true, true, true, false, true,
                    true,
                ]),
            )
            .into_array();
            let rows = [-3_i64, 1, 90, 90, 90, 13, 17];
            let mut carried = source(&[field(view(selected, 1..8))], ctx)?;
            assert!(carried.carry_key(0, rows.len(), ctx)?);
            let segments = carried.validated(0, rows.len()).unwrap();
            for (r, value) in rows.into_iter().enumerate().rev() {
                let (owner, pos) = segments.locate(r)?;
                let expected = if value < 0 {
                    Cell::NegativeInteger(value)
                } else {
                    Cell::NonnegativeInteger(value.unsigned_abs())
                };
                assert_eq!(owner.cell(pos)?, expected);
            }
            assert_eq!(segments.locate(2)?.1, 0);
            assert_eq!(segments.locate(4)?.1, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_limit_total_nested_fragmentation_and_depth_before_publication() {
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let leaf = PrimitiveArray::from_iter([7_i64]).into_array();
            let half = parts(vec![leaf.clone(); 2049]);
            let too_many = parts(vec![half.clone(), half]);
            let before = ctx.memory().snapshot();
            assert!(native_payload::resident_segments(&too_many, ctx)?.is_none());
            let mut deep = leaf.clone();
            for _ in 0..17 {
                deep = view(deep, 0..1);
            }
            assert!(native_payload::resident_segments(&deep, ctx)?.is_none());
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            let good = parts(vec![leaf.clone(), leaf]);
            let proof = native_payload::resident_segments(&good, ctx)?.unwrap();
            assert_eq!(proof.values.len(), 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_decline_unsafe_late_values_and_tight_memory_without_publication() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&token, |context| {
        let date = ExtensionArray::new(
            Date::new(TimeUnit::Milliseconds, Nullability::NonNullable).erased(),
            PrimitiveArray::from_iter([0_i64, 86_400_000, 17]).into_array(),
        )
        .into_array();
        let mut invalid = source(&[field(date)], context)?;
        assert!(!invalid.carry_key(0, 3, context)?);
        assert!(invalid.validated(0, 3).is_none());
        let mut execution = context.native_session().create_execution_ctx();
        let mut pack = |late: bool| {
            let raw = PrimitiveArray::from_iter(
                (0..4096).map(|i| if late && i == 4095 { 1024_i64 } else { i % 29 }),
            )
            .into_array();
            field(
                BitPackedData::encode(&raw, 5, &mut execution)
                    .unwrap()
                    .into_array(),
            )
        };
        let mut patched = source(&[pack(false), pack(true)], context)?;
        assert!(!patched.carry_key(0, 8192, context)?);
        assert!(patched.column(0)?.selected().is_some());
        let mut valid = source(&[pack(false)], context)?;
        let memory = context.memory();
        let before = memory.snapshot();
        let used = memory.reserve(before.limit_bytes - before.reserved_bytes - 4096)?;
        assert!(!valid.carry_key(0, 4096, context)?);
        drop(used);
        assert_eq!(
            before.denied_reservations,
            memory.snapshot().denied_reservations
        );
        assert!(valid.column(0)?.selected().is_some());
        assert_eq!(before.reserved_bytes, memory.snapshot().reserved_bytes);
        token.cancel();
        let result = valid.carry_key(0, 4096, context);
        assert!(valid.validated(0, 4096).is_none());
        result
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn parts(children: Vec<ArrayRef>) -> ArrayRef {
    let dtype = children.first().unwrap().dtype().clone();
    ChunkedArray::try_new(children, dtype).unwrap().into_array()
}

fn view(array: ArrayRef, range: std::ops::Range<usize>) -> ArrayRef {
    SliceArray::try_new(array, range).unwrap().into_array()
}

#[test]
fn carried_domains_keep_temporal_units_offsets_and_multiplicity_across_nested_views() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let dates = |values: &[Option<i32>]| {
                ExtensionArray::new(
                    Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
                    PrimitiveArray::from_option_iter(values.iter().copied()).into_array(),
                )
                .into_array()
            };
            let first = dates(&[Some(999), Some(-3), None]);
            let empty = dates(&[]);
            let last = dates(&[None, Some(4), Some(7), Some(999)]);
            let pair = parts(vec![first, empty, last]);
            let middle = view(pair, 1..6);
            let repeated = parts(vec![middle.clone(), middle]);
            let input = view(repeated, 1..9);
            let mut days = source(&[field(input)], context)?;
            assert!(days.column(0)?.selected().is_some());
            assert!(days.carry_key(0, 8, context)?);
            let reserved = context.memory().snapshot().reserved_bytes;
            assert!(days.carry_key(0, 8, context)?);
            assert_eq!(context.memory().snapshot().reserved_bytes, reserved);
            let segments = days.validated(0, 8).unwrap();
            let expected = [
                Cell::Null,
                Cell::Null,
                Cell::Date(4),
                Cell::Date(7),
                Cell::Date(-3),
                Cell::Null,
                Cell::Null,
                Cell::Date(4),
            ];
            for (row, day) in expected.into_iter().enumerate().rev() {
                let (key, position) = segments.locate(row)?;
                assert_eq!(key.cell(position)?, day);
            }
            assert!(segments.locate(8).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn carried_domains_bound_underlying_pages_and_refuse_a_late_patch_atomically() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let mut page = |patched: bool| {
                let raw = PrimitiveArray::from_iter((0..4096).map(|i| {
                    if patched && i == 4095 {
                        1024_i32
                    } else {
                        i % 29
                    }
                }))
                .into_array();
                let packed = BitPackedData::encode(&raw, 5, &mut execution)
                    .unwrap()
                    .into_array();
                ExtensionArray::new(
                    Date::new(TimeUnit::Days, Nullability::NonNullable).erased(),
                    packed,
                )
                .into_array()
            };
            let valid = page(false);
            let mut unsafe_tail = source(
                &[field(view(
                    parts(vec![valid.clone(), page(true)]),
                    4095..8192,
                ))],
                context,
            )?;
            let pool = context.memory();
            let before = pool.snapshot();
            assert!(!unsafe_tail.carry_key(0, 4097, context)?);
            assert!(unsafe_tail.validated(0, 4097).is_none());
            assert!(unsafe_tail.column(0)?.selected().is_some());
            assert_eq!(pool.snapshot().reserved_bytes, before.reserved_bytes);
            let mut one = source(&[field(view(valid, 4001..4002))], context)?;
            let before = pool.snapshot();
            let pressure =
                pool.reserve(before.limit_bytes - before.reserved_bytes - (128 << 10))?;
            assert!(!one.carry_key(0, 1, context)?);
            drop(pressure);
            assert_eq!(
                pool.snapshot().denied_reservations,
                before.denied_reservations
            );
            assert_eq!(pool.snapshot().reserved_bytes, before.reserved_bytes);
            assert!(one.validated(0, 1).is_none());
            assert!(one.carry_key(0, 1, context)?);
            let (key, pos) = one.validated(0, 1).unwrap().locate(0)?;
            assert_eq!(key.cell(pos)?, Cell::Date(4001 % 29));
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
