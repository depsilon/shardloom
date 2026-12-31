//! A build dictionary may be shared only within one validated source.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{
        arrays::{DictArray, PrimitiveArray, VarBinArray, VarBinView},
        dtype::Nullability,
    },
    encodings::{
        fastlanes::BitPackedData,
        fsst::{fsst_compress, fsst_train_compressor},
    },
    layout::arrays::shared::{Shared, SharedArrayExt as _},
};

const PART: usize = 2048;
const LABELS: [&str; 8] = [
    "",
    "north",
    "π",
    "east",
    "south",
    "west",
    "中央",
    "long outlined label",
];

fn build_part(labels: &ArrayRef, shift: u16, context: &NativeExecutionContext<'_>) -> ArrayRef {
    let count = u16::try_from(labels.len()).unwrap();
    let codes = PrimitiveArray::from_iter((0..2048_u16).map(|i| (i + shift) % count)).into_array();
    let mut execution = context.native_session().create_execution_ctx();
    let packed = BitPackedData::encode(&codes, 3, &mut execution)
        .unwrap()
        .into_array();
    let column = DictArray::try_new(packed, labels.clone())
        .unwrap()
        .into_array();
    StructArray::new(["region"].into(), vec![column], PART, Validity::NonNullable).into_array()
}

fn shared_labels(labels: &[&str], context: &NativeExecutionContext<'_>) -> ArrayRef {
    let mut execution = context.native_session().create_execution_ctx();
    let labels = VarBinArray::from(labels.to_vec()).into_array();
    let compressor = fsst_train_compressor(&labels, &mut execution).unwrap();
    let encoded = fsst_compress(&labels, &compressor, &mut execution)
        .unwrap()
        .into_array();
    Shared::new(encoded).into_array()
}

fn source(batches: &[ArrayRef], context: &NativeExecutionContext<'_>) -> Result<Source> {
    let fields = [("region".into(), DType::Utf8(Nullability::NonNullable))];
    let source = Source::try_new(&fields, &batches.iter(), context, |_| false)?.unwrap();
    assert!(source.column(0)?.selected().is_some());
    Ok(source)
}

fn check(
    source: &Source,
    positions: &[usize],
    context: &NativeExecutionContext<'_>,
    expected: impl Fn(usize) -> &'static str,
) -> Result<bool> {
    let origin = Origin {
        source: 1,
        column: 0,
    };
    let keys = [origin];
    let frame = Frame::extend(None, positions, Some(positions), context)?;
    let mut input = Input::new(source, std::slice::from_ref(source), &frame, &keys, context)?;
    input.validate(&keys, &[], None, context)?;
    let view = input.view(origin)?;
    assert_eq!(view.len(), positions.len());
    for (row, &position) in positions.iter().enumerate() {
        let (KeyColumn::Variable(column), index) = view.at(row)? else {
            panic!("expected a variable key");
        };
        assert_eq!(column.utf8_at(index)?, Some(expected(position)));
    }
    Ok(matches!(view, KeyView::Matched { .. }))
}

#[cfg(debug_assertions)]
#[test]
fn repeated_integer_frames_reuse_a_checked_source_across_hidden_and_visible_roles() {
    use crate::local_primitives::native_relational_observation::Session;
    use vortex::{
        array::arrays::{ChunkedArray, SliceArray},
        encodings::fastlanes::FoR,
    };

    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            let make = |i: usize| (i % 19 != 7).then_some(i64::try_from(i % 29).unwrap());
            let data = PrimitiveArray::from_option_iter((0..PART + 27).map(make)).into_array();
            let encoded = BitPackedData::encode(&data, 5, &mut execution)
                .unwrap()
                .into_array();
            let shifted = FoR::try_new(encoded, (-17_i64).into())
                .map_err(vortex_error)?
                .into_array();
            let piece = |offset| {
                SliceArray::try_new(shifted.clone(), offset..offset + PART)
                    .map(IntoArray::into_array)
                    .map_err(vortex_error)
            };
            let dtype = shifted.dtype().clone();
            let nested = ChunkedArray::try_new(vec![piece(7)?, piece(21)?], dtype.clone())
                .map_err(vortex_error)?
                .into_array();
            let array =
                StructArray::new(["v"].into(), vec![nested], 2 * PART, Validity::NonNullable)
                    .into_array();
            let fields = [("v".into(), dtype)];
            let source =
                Source::try_new(&fields, &std::iter::once(&array), ctx, |_| false)?.unwrap();
            let dimensions = std::slice::from_ref(&source);
            let rows = (0..PART)
                .map(|i| (i * 71 + 11) % (2 * PART - 1))
                .collect::<Vec<_>>();
            let frame = Frame::extend(None, &rows, Some(&rows), ctx)?;
            let probe = Origin {
                source: 0,
                column: 0,
            };
            let build = Origin {
                source: 1,
                column: 0,
            };
            let observed = Session::start();
            let mut hidden = Input::new(&source, dimensions, &frame, &[], ctx)?;
            hidden.validate(&[probe, build, build], &[], None, ctx)?;
            let counts = observed.finish();
            assert_eq!(
                counts.join_selection_bindings, 0,
                "hidden integers need no gather"
            );
            assert_eq!(counts.join_validated_source_ordinals, (2 * PART) as u64);
            assert_eq!(counts.join_validated_storage_cells, (3 * PART) as u64);
            let mut earlier = None;
            for attempt in 0..3 {
                let mut input = Input::new(&source, dimensions, &frame, &[], ctx)?;
                input.validate(&[build], &[build], None, ctx)?;
                let view = input.view(build)?;
                assert_eq!(matches!(view, KeyView::Matched { .. }), attempt != 0);
                let (key, selection) = view.flat().unwrap();
                let KeyColumn::Numeric(values) = key else {
                    panic!("numeric values")
                };
                let (column, valid) = values.i64_values_with_validity().unwrap();
                if attempt > 0 {
                    assert_eq!(*earlier.get_or_insert(column.as_ptr()), column.as_ptr());
                }
                for (pos, &row) in rows.iter().enumerate() {
                    let i = selection.map_or(pos, |s| s[pos]);
                    let expected =
                        make(row % PART + if row < PART { 7 } else { 21 }).map(|n| n - 17);
                    assert_eq!(valid.value(i).then(|| column[i]), expected);
                }
            }
            let bad = [0, 1, 2 * PART];
            let frame = Frame::extend(None, &bad, Some(&bad), ctx)?;
            let mut input = Input::new(&source, dimensions, &frame, &[], ctx)?;
            assert!(input.validate(&[build], &[], None, ctx).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn repeated_integer_dictionary_keeps_nulls_codes_and_owners_independent() {
    let session = ResidentVortexSession::new(12 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            let codes = PrimitiveArray::from_option_iter((0..513).map(|i| {
                if i % 7 == 0 {
                    None
                } else {
                    Some(u8::try_from(i % 3).unwrap())
                }
            }))
            .into_array();
            let packed = BitPackedData::encode(&codes, 2, &mut execution)
                .map_err(vortex_error)?
                .into_array();
            let build = |codes: ArrayRef, offset: i64| -> Result<Source> {
                let values =
                    PrimitiveArray::from_option_iter([Some(-9 + offset), None, Some(7 + offset)])
                        .into_array();
                let column = DictArray::try_new(codes, values)
                    .map_err(vortex_error)?
                    .into_array();
                let fields = [("cost".into(), column.dtype().clone())];
                let batch = StructArray::new(
                    ["cost"].into(),
                    vec![column.clone()],
                    column.len(),
                    Validity::NonNullable,
                )
                .into_array();
                Ok(Source::try_new(&fields, &std::iter::once(&batch), ctx, |_| true)?.unwrap())
            };
            let positions = (0..PART).map(|i| (i * 17 + 53) % 513).collect::<Vec<_>>();
            let frame = Frame::extend(None, &positions, Some(&positions), ctx)?;
            let key = Origin {
                source: 1,
                column: 0,
            };
            for (codes, offset) in [(codes, 41_i64), (packed, 0)] {
                let owner = build(codes, offset)?;
                for (repeat, shared) in [false, true, true].into_iter().enumerate() {
                    let mut input =
                        Input::new(&owner, std::slice::from_ref(&owner), &frame, &[], ctx)?;
                    input.validate(&[key], &[key], None, ctx)?;
                    let view = input.view(key)?;
                    assert_eq!(
                        matches!(view, KeyView::Matched { .. }),
                        shared,
                        "attempt {repeat}"
                    );
                    let (KeyColumn::Numeric(values), selection) = view.flat().unwrap() else {
                        panic!("numeric")
                    };
                    let (values, valid) = values.i64_values_with_validity().unwrap();
                    for (i, &row) in positions.iter().enumerate() {
                        let at = selection.map_or(i, |rows| rows[i]);
                        let expected = if row % 7 == 0 {
                            None
                        } else {
                            [Some(-9 + offset), None, Some(7 + offset)][row % 3]
                        };
                        assert_eq!(valid.value(at).then(|| values[at]), expected);
                    }
                }
            }
            // No scan of an unreferenced, out-of-domain code can fail a sparse match.
            // A rejected whole-domain proof leaves the selected path responsible.
            for codes in [
                PrimitiveArray::from_iter([0i64, 2, -1]).into_array(),
                PrimitiveArray::from_iter([0u64, 2, u64::MAX]).into_array(),
            ] {
                let source = build(codes, 0)?;
                let rows = [0, 1, 1, 0];
                let frame = Frame::extend(None, &rows, Some(&rows), ctx)?;
                for _ in 0..3 {
                    let mut input =
                        Input::new(&source, std::slice::from_ref(&source), &frame, &[], ctx)?;
                    input.validate(&[key], &[key], None, ctx)?;
                    assert!(matches!(input.view(key)?, KeyView::Direct(_)));
                }
                assert!(!source.column(0)?.reusable_key(100, ctx)?);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn repeated_build_integers_share_one_measured_domain_after_the_first_frame() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let value =
                |i: usize| (!i.is_multiple_of(11)).then_some(i64::try_from(i % 29).unwrap());
            let mut execution = ctx.native_session().create_execution_ctx();
            let parts = (0..4)
                .map(|part| {
                    let values = PrimitiveArray::from_option_iter(
                        (0..PART).map(|row| value(row + part * PART)),
                    )
                    .into_array();
                    let packed = BitPackedData::encode(&values, 5, &mut execution)
                        .unwrap()
                        .into_array();
                    StructArray::new(["weight"].into(), vec![packed], PART, Validity::NonNullable)
                        .into_array()
                })
                .collect::<Vec<_>>();
            let fields = [(
                "weight".into(),
                DType::Primitive(vortex::array::dtype::PType::I64, Nullability::Nullable),
            )];
            let source = Source::try_new(&fields, &parts.iter(), ctx, |_| true)?.unwrap();
            let origin = Origin {
                source: 1,
                column: 0,
            };
            let selected = [origin];
            let rows = (0..PART)
                .map(|i| (i * 1051) % (4 * PART))
                .collect::<Vec<_>>();
            let frame = Frame::extend(None, &rows, Some(&rows), ctx)?;
            let run = || -> Result<_> {
                let mut input =
                    Input::new(&source, std::slice::from_ref(&source), &frame, &[], ctx)?;
                input.validate(&selected, &selected, None, ctx)?;
                Ok(input)
            };
            let first = run()?;
            let second = run()?;
            let third = run()?;
            for (input, shared) in [(&first, false), (&second, true), (&third, true)] {
                let view = input.view(origin)?;
                assert_eq!(matches!(view, KeyView::Matched { .. }), shared);
                let (key, selection) = view.flat().unwrap();
                let KeyColumn::Numeric(numbers) = key else {
                    panic!("integer domain")
                };
                let (values, valid) = numbers.i64_values_with_validity().unwrap();
                for (i, &row) in rows.iter().enumerate() {
                    let position = selection.map_or(i, |rows| rows[i]);
                    assert_eq!(valid.value(position).then(|| values[position]), value(row));
                }
            }
            let a = second.view(origin)?.flat().unwrap().0;
            let b = third.view(origin)?.flat().unwrap().0;
            assert!(std::ptr::eq(a, b));

            let tight = Source::try_new(&fields, &parts.iter(), ctx, |_| true)?.unwrap();
            let column = tight.column(0)?;
            assert!(!column.reusable_key(PART, ctx)?);
            let before = memory.snapshot();
            let used = memory.reserve(before.limit_bytes - before.reserved_bytes - (8 << 10))?;
            assert!(!column.reusable_key(PART, ctx)?);
            drop(used);
            assert!(!column.reusable_key(PART, ctx)?);
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn repeated_build_integers_decline_patches_and_check_every_new_selection() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut execution = ctx.native_session().create_execution_ctx();
            let mut part = |patched| {
                let values = PrimitiveArray::from_iter((0..PART).map(|row| {
                    if patched && row == PART - 1 {
                        321i32
                    } else {
                        3
                    }
                }))
                .into_array();
                let packed = BitPackedData::encode(&values, 3, &mut execution)
                    .unwrap()
                    .into_array();
                StructArray::new(["amount"].into(), vec![packed], PART, Validity::NonNullable)
                    .into_array()
            };
            let plain = part(false);
            let patched = part(true);
            let fields = [(
                "amount".into(),
                DType::Primitive(vortex::array::dtype::PType::I32, Nullability::NonNullable),
            )];
            let source = |parts: &[ArrayRef]| -> Result<Source> {
                Ok(Source::try_new(&fields, &parts.iter(), ctx, |_| true)?.unwrap())
            };
            let mixed = source(&[plain.clone(), patched])?;
            let cold = mixed.column(0)?;
            assert!(!cold.reusable_key(PART, ctx)?);
            assert!(!cold.reusable_key(PART, ctx)?);
            let shared = source(&[plain.clone(), plain])?;
            let column = shared.column(0)?;
            assert!(!column.reusable_key(1, ctx)?);
            assert!(!column.reusable_key(PART - 1, ctx)?);
            assert!(column.reusable_key(1, ctx)?);
            let rows = [2 * PART - 1, 0, 2 * PART];
            let frame = Frame::extend(None, &rows, Some(&rows), ctx)?;
            let mut input = Input::new(&shared, std::slice::from_ref(&shared), &frame, &[], ctx)?;
            let origin = [Origin {
                source: 1,
                column: 0,
            }];
            assert!(input.validate(&origin, &origin, None, ctx).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn repeated_build_dictionary_keeps_each_match_bound_to_its_own_domain() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut reversed = LABELS;
            reversed.reverse();
            let a = shared_labels(&LABELS, ctx);
            let b = shared_labels(&reversed, ctx);
            let dim = source(&[build_part(&a, 0, ctx), build_part(&b, 0, ctx)], ctx)?;
            let expected = |pos: usize| {
                if pos < PART {
                    LABELS[pos % 8]
                } else {
                    reversed[pos % 8]
                }
            };
            let bad = [0, 2 * PART, 1];
            let before = check(&dim, &bad, ctx, expected).unwrap_err().to_string();
            assert!(before.contains("gather index exceeds"), "{before}");

            // Hold one ordinary selected frame while another publishes the
            // dictionary. The first must keep its original coordinate system.
            let keys = [Origin {
                source: 1,
                column: 0,
            }];
            let rows = [PART + 5, 4, 4, PART + 2];
            let frame = Frame::extend(None, &rows, Some(&rows), ctx)?;
            let mut early = Input::new(&dim, std::slice::from_ref(&dim), &frame, &keys, ctx)?;
            early.validate(&keys, &[], None, ctx)?;
            let held = early.bind_keys()?;
            let hash = held.hash(0, true)?;
            let positions = (0..1024)
                .map(|i| (i * 259) % (2 * PART))
                .collect::<Vec<_>>();
            for index in 0..6 {
                assert_eq!(check(&dim, &positions, ctx, expected)?, index >= 4);
            }
            assert_eq!(held.hash(0, true)?, hash);
            let KeyView::Direct(KeyColumn::Variable(values)) = early.view(keys[0])? else {
                panic!("early selected frame was rebound");
            };
            for (index, &position) in rows.iter().enumerate() {
                assert_eq!(values.utf8_at(index)?, Some(expected(position)));
            }
            assert_eq!(
                check(&dim, &bad, ctx, expected).unwrap_err().to_string(),
                before
            );
            assert!(check(&dim, &[2 * PART - 1, 1, 7, 7, PART], ctx, expected)?);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn repeated_build_dictionary_declines_cold_values_weak_bounds_and_pressure() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let a = shared_labels(&LABELS, ctx);
            let pending = a.as_::<Shared>().current_array_ref().clone();
            let cold = source(&[build_part(&a, 0, ctx)], ctx)?;
            let column = cold.column(0)?;
            assert!(!column.reusable_key(PART, ctx)?);
            assert!(!column.reusable_key(PART, ctx)?);
            assert!(ArrayRef::ptr_eq(
                &pending,
                a.as_::<Shared>().current_array_ref()
            ));
            let mut execution = ctx.native_session().create_execution_ctx();
            a.clone()
                .execute::<VarBinViewArray>(&mut execution)
                .map_err(vortex_error)?;
            // One opportunity per immutable source. A failed admission
            // does not keep walking the column on subsequent frames.
            assert!(!column.reusable_key(PART, ctx)?);

            let weak = VarBinViewArray::from_iter_str(&LABELS[..7]).into_array();
            let weak = source(&[build_part(&weak, 0, ctx)], ctx)?;
            let column = weak.column(0)?;
            assert!(!column.reusable_key(PART, ctx)?);
            assert!(!column.reusable_key(PART, ctx)?);

            let tight = source(&[build_part(&a, 0, ctx)], ctx)?;
            let column = tight.column(0)?;
            assert!(!column.reusable_key(PART, ctx)?);
            let before = memory.snapshot();
            let used = memory.reserve(before.limit_bytes - before.reserved_bytes - (8 << 10))?;
            assert!(!column.reusable_key(PART, ctx)?);
            drop(used);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn repeated_build_dictionary_binds_packed_positions_to_resident_labels() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let labels = shared_labels(&LABELS, ctx);
            let shared = labels.as_::<Shared>();
            let source = source(
                &[build_part(&labels, 0, ctx), build_part(&labels, 3, ctx)],
                ctx,
            )?;
            assert!(!shared.current_array_ref().is::<VarBinView>());
            let expected = |at: usize| LABELS[(at + 3 * (at / PART)) % 8];
            for step in 0..8 {
                let rows = (0..1024)
                    .map(|i| (step * 131 + i * 1031) % (2 * PART))
                    .collect::<Vec<_>>();
                let borrowed = check(&source, &rows, ctx, expected)?;
                assert!(
                    shared.current_array_ref().is::<VarBinView>(),
                    "labels still deferred at {step}"
                );
                assert_eq!(borrowed, step >= 4, "frame {step}");
            }
            assert_eq!(ctx.memory().snapshot().denied_reservations, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn match_keys_keep_both_views_and_a_wider_tail_in_frame_order() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let values = VarBinViewArray::from_iter_str(LABELS).into_array();
            let batch = build_part(&values, 0, ctx);
            let dim = source(&[batch], ctx)?;
            let left = Origin {
                source: 0,
                column: 0,
            };
            let right = Origin {
                source: 1,
                column: 0,
            };
            let fact = [1, 1, 1, 2];
            let build = [2, 3, 2, 2];
            let frame = Frame::extend(None, &fact, Some(&build), ctx)?;
            for (keys, same) in [
                (&[left][..], true),
                (&[left, right][..], false),
                (&[left, left, right][..], false),
            ] {
                let mut input = Input::new(&dim, std::slice::from_ref(&dim), &frame, keys, ctx)?;
                input.validate(&[left, right], &[], None, ctx)?;
                let before = memory.snapshot();
                let rows = input.bind_keys()?;
                assert_eq!(rows.len(), fact.len());
                assert_eq!(rows.equal(0, 1, true)?, same);
                assert!(rows.equal(0, 2, true)?);
                assert!(!rows.equal(0, 3, true)?);
                assert_eq!(rows.hash(0, true)?, rows.hash(2, true)?);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
