//! One computation per logical input, including sparse and fragmented values.
use super::*;
use vortex::array::arrays::SliceArray;
use vortex::encodings::sparse::Sparse;

fn program(ptype: PType) -> Program {
    Program::new(spec(
        [
            Function::Sum,
            Function::Min,
            Function::Max,
            Function::Count,
            Function::Avg,
        ]
        .into_iter()
        .map(|function| {
            let mut measure = encoded_measure(function);
            measure.input_ptype = Some(ptype);
            if matches!(function, Function::Min | Function::Max) {
                measure.dtype = DType::Primitive(ptype, Nullability::Nullable);
            }
            measure
        })
        .collect(),
    ))
}

#[derive(Clone, Copy)]
struct Expected {
    valid: u64,
    sum: i128,
    min: Option<i64>,
    max: Option<i64>,
}

fn check(
    array: ArrayRef,
    expected: Expected,
    direct: bool,
    ctx: &NativeExecutionContext<'_>,
) -> Result<()> {
    let len = array.len();
    let ptype = array.dtype().as_ptype();
    let batch = StructArray::from_fields(&[("n", array)])
        .unwrap()
        .into_array();
    let mut aggregate = program(ptype).start(ctx.memory())?;
    let before = ctx.memory().snapshot().reserved_bytes;
    #[cfg(debug_assertions)]
    let observer = super::super::super::native_relational_observation::Session::start();
    aggregate.consume(&batch, ctx, 1024)?;
    #[cfg(debug_assertions)]
    {
        let stats = observer.finish();
        assert_eq!(
            stats.encoded_integer_rows,
            if direct { len as u64 } else { 0 }
        );
        assert_eq!(
            stats.encoded_integer_values,
            if direct { expected.valid } else { 0 }
        );
        if direct {
            assert_eq!(stats.aggregate_value_preparations, 0);
        }
    }
    assert!(expected.valid <= len as u64);
    if direct {
        assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
    }
    let states = &aggregate.states.values;
    assert_eq!(aggregate.canonical_slot(4), 0);
    assert!(states[..4].iter().all(|s| s.count == expected.valid));
    let cell = |v: i64| {
        if v < 0 {
            Cell::NegativeInteger(v)
        } else {
            Cell::NonnegativeInteger(v.cast_unsigned())
        }
    };
    assert_eq!(states[1].extreme, expected.min.map(cell));
    assert_eq!(states[2].extreme, expected.max.map(cell));
    if expected.valid != 0 {
        let NumericAggregateSum::ExactInteger(total) = states[0].sum else {
            panic!("integer contribution lost exactness")
        };
        assert_eq!(total.into_i128(), expected.sum);
    }
    Ok(())
}

fn nullable() -> DType {
    DType::Primitive(PType::I64, Nullability::Nullable)
}

fn mixed() -> ArrayRef {
    let constant = |value: i64, len| {
        ConstantArray::new(Scalar::from(value).cast(&nullable()).unwrap(), len).into_array()
    };
    let primitive =
        PrimitiveArray::from_option_iter([Some(900_i64), Some(-3), None, Some(4), Some(901)])
            .into_array();
    let labels = PrimitiveArray::from_option_iter([Some(i64::MAX), Some(-8_i64), None, Some(11)])
        .into_array();
    let codes = PrimitiveArray::from_option_iter([
        Some(0_u16),
        Some(3),
        None,
        Some(2),
        Some(1),
        Some(3),
        Some(0),
    ])
    .into_array();
    let dictionary = DictArray::try_new(codes.slice(1..6).unwrap(), labels)
        .unwrap()
        .into_array();
    let chunks = ChunkedArray::try_new(
        vec![
            constant(9000, 2),
            constant(7, 5),
            PrimitiveArray::from_option_iter(std::iter::empty::<Option<i64>>()).into_array(),
            primitive.slice(1..4).unwrap(),
            dictionary,
            constant(-9000, 2),
        ],
        nullable(),
    )
    .unwrap()
    .into_array();
    SliceArray::try_new(chunks, 2..15).unwrap().into_array()
}

#[test]
fn encoded_integer_sliced_segments_preserve_visible_values_and_late_refusal() {
    use vortex::encodings::fastlanes::BitPackedData;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    let input = mixed();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            // 5 times 7, -3, NULL, 4, 11, NULL code, NULL label, -8, 11.
            let expected = Expected {
                valid: 10,
                sum: 50,
                min: Some(-8),
                max: Some(11),
            };
            check(input.clone(), expected, true, ctx)?;
            let prefix = ConstantArray::new(Scalar::from(2_i64), 2).into_array();
            let plain = PrimitiveArray::from_iter(
                (0..2049).map(|row| if row == 2048 { i64::MAX } else { 3 }),
            )
            .into_array();
            let data =
                BitPackedData::encode(&plain, 3, &mut ctx.native_session().create_execution_ctx())
                    .unwrap()
                    .into_array();
            let dtype = prefix.dtype().clone();
            let column = ChunkedArray::try_new(vec![prefix, data], dtype)
                .unwrap()
                .into_array();
            check(
                column,
                Expected {
                    valid: 2051,
                    sum: i128::from(i64::MAX) + 6148,
                    min: Some(2),
                    max: Some(i64::MAX),
                },
                false,
                ctx,
            )?;
            let before = pool.snapshot();
            let held = pool.reserve(before.limit_bytes - before.reserved_bytes)?;
            assert!(native_payload::resident_segments(&input, ctx)?.is_none());
            drop(held);
            token.cancel();
            assert!(native_payload::resident_segments(&input, ctx).is_err());
            assert_eq!(pool.snapshot().reserved_bytes, before.reserved_bytes);
            ctx.check_cancelled()
        })
        .unwrap_err();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            check(
                input.clone(),
                Expected {
                    valid: 10,
                    sum: 50,
                    min: Some(-8),
                    max: Some(11),
                },
                true,
                ctx,
            )
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_filtered_spans_intersect_owner_validity_and_refuse_bad_final_codes() {
    use vortex::{array::arrays::FilterArray, mask::Mask};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let left = PrimitiveArray::from_option_iter(
                (0..2053_i64).map(|v| (v % 7 != 0).then_some(v - 555)),
            )
            .into_array();
            let right = ConstantArray::new(Scalar::from(-19_i64).cast(&nullable()).unwrap(), 67)
                .into_array();
            let source = ChunkedArray::try_new(vec![left, right], nullable())
                .unwrap()
                .into_array();
            let keep = |row: &usize| !row.is_multiple_of(5);
            let selected =
                FilterArray::try_new(source, Mask::from_iter((0..2120).map(|i| keep(&i))))
                    .unwrap()
                    .into_array();
            let window = SliceArray::try_new(selected, 2..1689).unwrap().into_array();
            let actual = (0_usize..2120)
                .filter(keep)
                .skip(2)
                .take(1687)
                .filter_map(|i| {
                    if i >= 2053 {
                        Some(-19_i64)
                    } else {
                        (!i.is_multiple_of(7)).then_some(i64::try_from(i).unwrap() - 555)
                    }
                })
                .collect::<Vec<_>>();
            check(
                window,
                Expected {
                    valid: actual.len() as u64,
                    sum: actual.iter().copied().map(i128::from).sum(),
                    min: actual.iter().copied().min(),
                    max: actual.iter().copied().max(),
                },
                true,
                ctx,
            )?;

            let left = ConstantArray::new(Scalar::from(3_i64), 40).into_array();
            let labels = PrimitiveArray::from_iter([-4_i64, 9]).into_array();
            let bad =
                DictArray::try_new(PrimitiveArray::from_iter([0_u8, 1, 2]).into_array(), labels)
                    .unwrap()
                    .into_array();
            let dtype = bad.dtype().clone();
            let input = ChunkedArray::try_new(vec![left, bad], dtype)
                .unwrap()
                .into_array();
            let batch = StructArray::from_fields(&[("n", input)])
                .unwrap()
                .into_array();
            let mut aggregate = program(PType::I64).start(ctx.memory())?;
            let held = pool.snapshot().reserved_bytes;
            let error = aggregate.consume(&batch, ctx, 128).unwrap_err();
            assert!(error.to_string().contains("dictionary code"), "{error}");
            assert!(aggregate.states.values.iter().all(|s| s.count == 0));
            assert_eq!(pool.snapshot().reserved_bytes, held);
            check(
                mixed(),
                Expected {
                    valid: 10,
                    sum: 50,
                    min: Some(-8),
                    max: Some(11),
                },
                true,
                ctx,
            )
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_sparse_fill_is_counted_only_at_visible_unpatched_positions() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            let indices = PrimitiveArray::from_iter([1_u64, 4, 6]).into_array();
            let values = PrimitiveArray::from_iter([i64::MIN, -1, i64::MIN]).into_array();
            let sparse =
                Sparse::try_new(indices, values, 8, Scalar::from(i64::MAX), &mut execution)
                    .unwrap()
                    .into_array();
            check(
                sparse,
                Expected {
                    valid: 8,
                    sum: 5 * i128::from(i64::MAX) + 2 * i128::from(i64::MIN) - 1,
                    min: Some(i64::MIN),
                    max: Some(i64::MAX),
                },
                true,
                ctx,
            )?;
            for fill in [None, Some(400_i64)] {
                let ids = PrimitiveArray::from_iter([0_u16, 2, 3, 4, 8]).into_array();
                let values = PrimitiveArray::from_option_iter([
                    Some(999_i64),
                    Some(5),
                    None,
                    Some(-9),
                    Some(-999),
                ])
                .into_array();
                let label = fill.map_or_else(
                    || Scalar::null(nullable()),
                    |v| Scalar::from(v).cast(&nullable()).unwrap(),
                );
                let source = Sparse::try_new(ids, values, 10, label, &mut execution)
                    .unwrap()
                    .into_array();
                let window = |a, b| {
                    SliceArray::try_new(source.clone(), a..b)
                        .unwrap()
                        .into_array()
                };
                check(
                    window(2, 5),
                    Expected {
                        valid: 2,
                        sum: -4,
                        min: Some(-9),
                        max: Some(5),
                    },
                    true,
                    ctx,
                )?;
                check(
                    window(1, 8),
                    Expected {
                        valid: if fill.is_some() { 6 } else { 2 },
                        sum: -4 + 4 * i128::from(fill.unwrap_or(0)),
                        min: Some(-9),
                        max: fill.or(Some(5)),
                    },
                    true,
                    ctx,
                )?;
                check(
                    window(5, 7),
                    Expected {
                        valid: if fill.is_some() { 2 } else { 0 },
                        sum: 2 * i128::from(fill.unwrap_or(0)),
                        min: fill,
                        max: fill,
                    },
                    true,
                    ctx,
                )?;
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn encoded_integer_narrow_labels_and_nonzero_patch_offsets_keep_original_widths() {
    use vortex::array::patches::Patches;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let pool = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let ids = PrimitiveArray::from_iter([10_u16, 12, 14]).into_array();
            let values = PrimitiveArray::from_iter([i16::MIN, 7, i16::MAX]).into_array();
            let patches = Patches::new(
                6,
                9,
                ids,
                values,
                None,
                &mut ctx.native_session().create_execution_ctx(),
            )
            .unwrap();
            let sparse = Sparse::try_new_from_patches(patches, Scalar::from(-5_i16))
                .unwrap()
                .into_array();
            let narrow = SliceArray::try_new(sparse, 1..5).unwrap().into_array();
            check(
                narrow,
                Expected {
                    valid: 4,
                    sum: i128::from(i16::MIN) - 3,
                    min: Some(-32768),
                    max: Some(7),
                },
                true,
                ctx,
            )?;
            let codes =
                PrimitiveArray::from_option_iter([Some(1_i8), None, Some(2), Some(1)]).into_array();
            let labels = PrimitiveArray::from_iter([i8::MAX, i8::MIN, 3]).into_array();
            let dictionary = DictArray::try_new(codes, labels).unwrap().into_array();
            check(
                dictionary,
                Expected {
                    valid: 3,
                    sum: -253,
                    min: Some(-128),
                    max: Some(3),
                },
                true,
                ctx,
            )
        })
        .unwrap();
    drop(session);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}
