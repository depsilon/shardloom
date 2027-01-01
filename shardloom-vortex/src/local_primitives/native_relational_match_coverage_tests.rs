// SPDX-License-Identifier: Apache-2.0
//! A hidden build field still owes each newly matched value in its original order.
use super::*;
use crate::{
    local_primitives::native_relational_observation::{Counts, Session},
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    ArrayParts,
    arrays::{VarBin, VarBinArray},
    dtype::Nullability,
};
use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};

#[path = "native_relational_match_onpair_tests.rs"]
mod onpair_tests;

fn record(label: ArrayRef) -> ArrayRef {
    let rows = label.len();
    StructArray::new(["label"].into(), vec![label], rows, Validity::NonNullable).into_array()
}

fn source(batches: &[ArrayRef], context: &NativeExecutionContext<'_>) -> Result<Source> {
    let fields = [("label".into(), DType::Utf8(Nullability::NonNullable))];
    let source = Source::try_new(&fields, &batches.iter(), context, |_| false)?.unwrap();
    assert!(source.column(0)?.selected().is_some());
    Ok(source)
}

fn validate(
    build: &Source,
    positions: &[usize],
    use_build: bool,
    keep: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<u64> {
    Ok(
        validate_observed(build, positions, use_build, keep, context)?
            .payload_validation_view_gather_rows,
    )
}

fn validate_observed(
    build: &Source,
    positions: &[usize],
    use_build: bool,
    keep: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<Counts> {
    let origin = Origin {
        source: usize::from(use_build),
        column: 0,
    };
    let key = [origin];
    let frame = Frame::extend(None, positions, Some(positions), context)?;
    let mut input = Input::new(
        build,
        std::slice::from_ref(build),
        &frame,
        if keep { &key } else { &[] },
        context,
    )?;
    let work = Session::start();
    let outcome = input.validate(&key, &[], None, context);
    let observed = work.finish();
    outcome?;
    if keep {
        let input = input.bind_keys()?;
        assert_eq!(input.first_key()?.len(), positions.len());
        for i in 0..positions.len() {
            assert!(input.hash(i, true)?.is_some());
        }
    }
    Ok(observed)
}

fn encoded(context: &NativeExecutionContext<'_>) -> ArrayRef {
    let labels = (0..129)
        .map(|i| format!("dimension label {i:06}"))
        .collect::<Vec<_>>();
    let values =
        VarBinArray::from(labels.iter().map(String::as_str).collect::<Vec<_>>()).into_array();
    let mut exec = context.native_session().create_execution_ctx();
    let compressor = fsst_train_compressor(&values, &mut exec).unwrap();
    fsst_compress(&values, &compressor, &mut exec)
        .unwrap()
        .into_array()
}

#[test]
fn borrowed_build_text_reuses_checked_coordinates_in_place_only_after_success() {
    use vortex::array::arrays::{DictArray, PrimitiveArray};
    let binary = VarBinArray::from(vec![&b"valid"[..], &b"\xff"[..]]);
    let slots = binary.slots().iter().cloned().collect();
    let domain = VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        2,
        binary.into_data(),
        slots,
    ))
    .unwrap()
    .into_array();
    let dictionary =
        DictArray::try_new(PrimitiveArray::from_iter([1_u8, 0, 0]).into_array(), domain)
            .unwrap()
            .into_array();
    let inputs = [record(dictionary.slice(1..3).unwrap()), record(dictionary)];
    let fields = [("label".to_owned(), DType::Utf8(Nullability::NonNullable))];
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let bind =
                || Source::try_new(&fields, &inputs.iter(), ctx, |_| false).map(Option::unwrap);
            let build = bind()?;
            assert!(build.column(0)?.selected().is_none());
            let first = validate_observed(&build, &[3, 0, 3], true, false, ctx)?;
            assert_eq!(first.join_build_value_visits, 3);
            // Both valid positions before and after a covered coordinate retain
            // their source offsets, even when the frame contains a later error.
            let bad = [3, 1, 0, 2, 4];
            let expected = validate(&build, &bad, false, false, ctx).unwrap_err();
            let observed = validate(&build, &bad, true, false, ctx).unwrap_err();
            assert_eq!(observed.to_string(), expected.to_string());
            let next = [3, 1, 0, 4, 0];
            let work = validate_observed(&build, &next, true, false, ctx)?;
            assert_eq!(work.join_reused_text_rows, 3);
            assert_eq!(work.join_build_value_visits, 2);
            let hit = validate_observed(&build, &next, true, false, ctx)?;
            assert_eq!(hit.join_reused_text_rows, 5);
            assert_eq!(hit.join_build_value_visits, 0);
            let probe = validate_observed(&build, &next, false, false, ctx)?;
            assert_eq!(probe.join_probe_value_visits, 5);
            assert_eq!(probe.join_reused_text_rows, 0);
            let fresh = validate_observed(&bind()?, &next, true, false, ctx)?;
            assert_eq!(fresh.join_build_value_visits, 5);
            assert!(validate(&build, &[0, 5], true, false, ctx).is_err());
            assert!(validate(&build, &[0, 2], true, false, ctx).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn checked_build_text_reuses_covered_suffixes_and_keeps_lookup_coordinates() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let values = encoded(ctx);
            let inputs = [record(values.clone()), record(values)];
            let build = source(&inputs, ctx)?;
            let baseline = memory.snapshot();
            let first = [64, 63, 128, 129, 257, 0, 64];
            assert_eq!(validate(&build, &first, true, false, ctx)?, 7);
            let repeated = [257, 128, 129, 63, 64, 0, 257];
            assert_eq!(validate(&build, &repeated, true, false, ctx)?, 0);
            // Keep the prefix ending with the last unseen position. A covered
            // prefix cannot change a later failure's offset in the gather.
            assert_eq!(validate(&build, &[128, 256, 63, 257], true, false, ctx)?, 2);
            assert_eq!(validate(&build, &[256, 256, 64], true, false, ctx)?, 0);
            // Output keys and a fresh source with identical input retain their
            // original obligations. The fact owner cannot borrow a build proof.
            validate(&build, &repeated, true, true, ctx)?;
            assert_eq!(validate(&build, &first, false, false, ctx)?, 7);
            assert_eq!(
                validate(&source(&inputs, ctx)?, &first, true, false, ctx)?,
                7
            );
            let bad = validate(&build, &[258, 257, 63], true, false, ctx).unwrap_err();
            assert!(bad.to_string().contains("gather index exceeds"), "{bad}");
            assert_eq!(
                memory.snapshot().denied_reservations,
                baseline.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn matched_signed_probe_keeps_its_segmented_owner_across_ordered_positions() {
    use vortex::array::arrays::PrimitiveArray;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let batches = [
                record(
                    PrimitiveArray::from_option_iter([Some(3_i64), None, Some(-7)]).into_array(),
                ),
                record(PrimitiveArray::from_option_iter([Some(9_i64), Some(12)]).into_array()),
            ];
            let fields = [(
                "label".into(),
                DType::Primitive(vortex::array::dtype::PType::I64, Nullability::Nullable),
            )];
            let source = Source::try_new(&fields, &batches.iter(), context, |_| false)?.unwrap();
            let origin = [Origin {
                source: 1,
                column: 0,
            }];
            let positions = [4, 1, 3, 2, 0, 3];
            let frame = Frame::extend(None, &positions, Some(&positions), context)?;
            let mut input = Input::new(
                &source,
                std::slice::from_ref(&source),
                &frame,
                &origin,
                context,
            )?;
            input.validate(&origin, &[], None, context)?;
            let bound = input.bind_keys()?;
            let before = memory.snapshot().reserved_bytes;
            let operand = Operand::probe(&bound)?.unwrap();
            assert!(matches!(operand, Operand::Segmented(..)));
            for (i, expected) in [Some(12), None, Some(9), Some(-7), Some(3), Some(9)]
                .into_iter()
                .enumerate()
            {
                assert_eq!(operand.value(i)?, expected);
                assert_eq!(
                    bound.hash(i, false)?,
                    expected.map(super::super::native_relational_keys::signed_key_hash)
                );
            }
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn selected_dictionary_matches_visit_codes_before_discarded_text() {
    use vortex::{
        array::arrays::{DictArray, PrimitiveArray},
        encodings::fastlanes::BitPackedData,
        layout::arrays::shared::Shared,
    };

    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let values = Shared::new(encoded(context)).into_array();
            let codes = PrimitiveArray::from_iter((0_u16..8192).map(|i| i % 129)).into_array();
            let mut execution = context.native_session().create_execution_ctx();
            let packed = BitPackedData::encode(&codes, 8, &mut execution)
                .unwrap()
                .into_array();
            let dictionary = DictArray::try_new(packed, values).unwrap().into_array();
            let batch = record(dictionary);
            let input = source(&[batch], context)?;
            // Consecutive frames arrive as a checked range, without an
            // index array. They owe exactly the same dictionary proof as
            // a permutation over the same source.
            let all: Vec<_> = (0..8192).collect();
            for positions in [all.as_slice(), &all[1024..7168]] {
                let counts = validate_observed(&input, positions, false, false, context)?;
                assert_eq!(
                    counts.payload_validation_dictionary_rows,
                    positions.len() as u64
                );
                assert_eq!(counts.payload_validation_gathered_codes, 0);
                assert_eq!(counts.payload_validation_referenced_codes, 129);
                assert!(counts.payload_validation_utf8_checks <= 129);
            }
            let mut positions = (0..8192).filter(|i| i % 53 != 0).collect::<Vec<_>>();
            for _ in 0..2 {
                let counts = validate_observed(&input, &positions, false, false, context)?;
                assert_eq!(counts.payload_validation_view_gather_rows, 0);
                assert_eq!(counts.payload_validation_dictionary_rows, 8037);
                assert_eq!(counts.payload_validation_gathered_codes, 0);
                assert_eq!(counts.payload_validation_referenced_codes, 129);
                assert!(counts.payload_validation_utf8_checks <= 129);
                positions.reverse();
            }
            validate(&input, &[1, 64, 128, 128, 0], false, true, context)?;
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn checked_build_text_masks_interior_hits_without_copying_the_positions() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let values = encoded(ctx);
            let inputs = [record(values.clone()), record(values)];
            let build = source(&inputs, ctx)?;
            let hot = [63, 64, 128, 129, 257, 1, 0];
            validate(&build, &hot, true, false, ctx)?;
            let before = memory.snapshot();
            let mut mixed = (0..257).map(|i| hot[i % hot.len()]).collect::<Vec<_>>();
            mixed[0] = 130;
            mixed[64] = 65;
            mixed[248] = 130;
            let plain = validate_observed(&build, &mixed, false, false, ctx)?;
            let selected = validate_observed(&build, &mixed, true, false, ctx)?;
            assert_eq!(plain.join_reused_text_rows, 0);
            assert_eq!(plain.join_masked_text_rows, 0);
            assert_eq!(selected.join_reused_text_rows, 8);
            assert_eq!(selected.join_masked_text_rows, 246);
            assert_eq!(
                selected.payload_validation_view_gather_rows - selected.join_masked_text_rows,
                3
            );
            assert_eq!(selected.take_index_bytes, plain.take_index_bytes);
            assert_eq!(selected.payload_validation_view_gather_rows, 249);
            // The covered suffix can now include every row. A hash key,
            // the probe, and an independent build still need their values.
            assert_eq!(validate(&build, &mixed, true, false, ctx)?, 0);
            validate(&build, &mixed, true, true, ctx)?;
            assert_eq!(validate(&build, &mixed, false, false, ctx)?, 257);
            assert_eq!(
                validate(&source(&inputs, ctx)?, &mixed, true, false, ctx)?,
                257
            );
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
fn masked_prefix_keeps_the_original_storage_and_yields_to_pressure() {
    use crate::local_primitives::{native_local_selection::Take, native_payload::Rows};
    use vortex::array::arrays::Primitive;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for bound in [257, 70_000, (u32::MAX as usize).saturating_add(2)] {
                let id = |i| bound - 1 - i;
                let selection = Take::indexed(bound, 137, false, ctx, |i| Ok(Some(id(i))))?;
                let original = selection.indices().unwrap();
                let start = memory.snapshot();
                let covered = |value: usize| (bound - 1 - value).is_multiple_of(3);
                let mask = original.try_masked_prefix(131, ctx, covered)?.unwrap();
                assert_eq!(mask.reused, 44);
                let filtered = mask.indices.unwrap();
                assert!(filtered.checked(bound - 1).is_err());
                let (owner, identity) = filtered.checked(bound)?;
                assert!(!identity);
                let positions = Rows::Native(owner);
                assert_eq!(positions.len(), 131);
                for i in 0..131 {
                    assert_eq!(positions.at(i), (!covered(id(i))).then_some(id(i)));
                }
                assert!(filtered.try_masked_prefix(120, ctx, covered)?.is_none());
                let all = filtered
                    .try_masked_prefix(120, ctx, |row| {
                        assert!(!covered(row));
                        true
                    })?
                    .unwrap();
                assert!(all.indices.is_none());
                assert_eq!(all.reused, 80);
                let bytes = |array: &ArrayRef| {
                    array
                        .as_::<Primitive>()
                        .buffer_handle()
                        .as_host_opt()
                        .unwrap()
                        .as_ptr()
                };
                assert_eq!(bytes(original.array()), bytes(filtered.array()));
                assert!(original.checked(bound)?.0.all_valid());
                assert!(original.try_masked_prefix(138, ctx, covered).is_err());
                drop(filtered);
                assert_eq!(memory.snapshot().reserved_bytes, start.reserved_bytes);
                let _held = memory.reserve(start.limit_bytes - start.reserved_bytes)?;
                let known = original.try_masked_prefix(131, ctx, |_| true)?.unwrap();
                assert_eq!(known.reused, 131);
                assert!(known.indices.is_none());
                assert!(original.try_masked_prefix(131, ctx, covered)?.is_none());
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    start.denied_reservations
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn nullable_masks_keep_holes_and_the_last_present_bit_in_source_order() {
    use crate::local_primitives::{native_local_selection::Take, native_payload::Rows};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let missing = [0, 7, 8, 63, 64, 65, 127, 129, 135];
            for bound in [257, 70_000, (u32::MAX as usize).saturating_add(2)] {
                let row = |i| (!missing.contains(&i)).then_some(bound - 1 - i);
                let take = Take::indexed(bound, 137, true, ctx, |i| Ok(row(i)))?;
                let checked = take.indices().unwrap();
                let before = Rows::Native(checked.checked(bound)?.0);
                let covered = |source| {
                    let i = bound - 1 - source;
                    assert!(i < 137 && !missing.contains(&i));
                    i % 5 != 1
                };
                for len in [2, 8, 9, 63, 64, 65, 66, 128, 130, 136, 137] {
                    let mask = checked.try_masked_prefix(len, ctx, covered)?;
                    let hits = (0..len).filter(|&i| row(i).is_some_and(covered)).count();
                    if hits == 0 {
                        assert!(mask.is_none());
                        continue;
                    }
                    let mask = mask.unwrap();
                    assert_eq!(mask.reused, hits);
                    let filtered = mask.indices.unwrap();
                    let after = Rows::Native(filtered.checked(bound)?.0);
                    assert_eq!(after.len(), len);
                    for i in 0..len {
                        assert_eq!(after.at(i), row(i).filter(|&id| !covered(id)));
                    }
                }
                for i in 0..137 {
                    assert_eq!(before.at(i), row(i));
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn sparse_build_without_bitmap_credit_validates_every_gather() {
    use vortex::array::arrays::ConstantArray;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            // A small frame in a large build must not spend the required grant
            // on an optional bitmap, or materialize an unrelated constant run.
            let values = [
                record(encoded(ctx)),
                record(ConstantArray::new("other", 1 << 23).into_array()),
            ];
            let build = source(&values, ctx)?;
            let before = memory.snapshot();
            for _ in 0..2 {
                assert_eq!(validate(&build, &[127, 0, 1, 127], true, false, ctx)?, 4);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn failed_text_selection_publishes_no_new_rows_and_preserves_the_error_position() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            // A separate encoded segment makes this a deferred native column.
            let binary = VarBinArray::from(vec![&b"good"[..], &b"\xff"[..], &b"later"[..]]);
            let slots = binary.slots().iter().cloned().collect();
            let text = VarBinArray::try_from_parts(ArrayParts::new(
                VarBin,
                DType::Utf8(Nullability::NonNullable),
                3,
                binary.into_data(),
                slots,
            ))
            .unwrap()
            .into_array();
            let input = [record(encoded(ctx)), record(text)];
            let build = source(&input, ctx)?;
            // The VarBin provider validates an entire byte heap when a
            // selected position first reaches that segment. Keep the first
            // proof on a different physical leaf of the same source.
            let valid = [127, 128, 1];
            assert_eq!(validate(&build, &valid, true, false, ctx)?, 3);
            let mut crossing = (0..257).map(|i| valid[i % 3]).collect::<Vec<_>>();
            crossing[3] = 126;
            crossing[191] = 130;
            crossing[204] = 125;
            let expected = validate(&build, &crossing, false, false, ctx).unwrap_err();
            let actual = validate(&build, &crossing, true, false, ctx).unwrap_err();
            assert_eq!(actual.to_string(), expected.to_string());
            assert_eq!(validate(&build, &[125, 1, 128], true, false, ctx)?, 1);
            let bad = [127, 126, 130, 1, 128];
            let ordinary = validate(&build, &bad, false, false, ctx).unwrap_err();
            let observed = validate(&build, &bad, true, false, ctx).unwrap_err();
            assert_eq!(observed.to_string(), ordinary.to_string());
            assert!(
                observed.to_string().to_lowercase().contains("utf"),
                "{observed}"
            );
            assert_eq!(validate(&build, &[126, 1, 128], true, false, ctx)?, 1);
            assert_eq!(validate(&build, &valid, true, false, ctx)?, 0);
            assert!(validate(&build, &bad, true, false, ctx).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
