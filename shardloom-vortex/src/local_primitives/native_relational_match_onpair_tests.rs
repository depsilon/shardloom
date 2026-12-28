// SPDX-License-Identifier: Apache-2.0
//! Native selected validation over sliced `OnPair` and mixed build owners.

use super::*;
use vortex::{
    array::{
        arrays::{ConstantArray, PrimitiveArray, slice::SliceReduce},
        buffer::BufferHandle,
    },
    buffer::ByteBuffer,
    encodings::fastlanes::BitPackedData,
};
use vortex_onpair::{OnPair, OnPairArraySlotsExt as _};

fn onpair(
    bytes: Vec<u8>,
    offsets: &[u16],
    codes: ArrayRef,
    starts: &[u16],
    lengths: ArrayRef,
) -> ArrayRef {
    OnPair::try_new(
        DType::Utf8(Nullability::NonNullable),
        BufferHandle::new_host(ByteBuffer::from(bytes)),
        PrimitiveArray::from_iter(offsets.iter().copied()).into_array(),
        codes,
        PrimitiveArray::from_iter(starts.iter().copied()).into_array(),
        lengths,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn packed(context: &NativeExecutionContext<'_>) -> ArrayRef {
    let raw = PrimitiveArray::from_iter((0..8211_u16).map(|i| i % 2)).into_array();
    let mut execution = context.native_session().create_execution_ctx();
    let codes = BitPackedData::encode(&raw, 9, &mut execution)
        .unwrap()
        .into_array();
    let mut tokens = b"ab\xff".to_vec();
    tokens.resize(19, 0);
    let starts = (0..=8211).collect::<Vec<u16>>();
    // An unused invalid token is outside every selected value.
    onpair(
        tokens,
        &[0, 1, 2, 3],
        codes,
        &starts,
        ConstantArray::new(1_u8, 8211).into_array(),
    )
}

#[test]
fn onpair_runs_only_prove_admitted_coordinates_and_keep_mixed_ordinals() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let labels = packed(ctx);
            // Exercise both deferred slice nodes and a physical OnPair
            // slice whose starts and lengths are themselves deferred.
            let reduced =
                <OnPair as SliceReduce>::slice(labels.as_opt::<OnPair>().unwrap(), 2048..4118)
                    .unwrap()
                    .unwrap();
            let segments = [
                record(labels.slice(7..2055).unwrap()),
                record(labels.slice(7..7).unwrap()),
                record(encoded(ctx)),
                record(reduced.slice(7..2063).unwrap()),
            ];
            let build = source(&segments, ctx)?;
            let seed = [11, 22, 13, 22, 91, 22];
            assert_eq!(validate(&build, &seed, true, false, ctx)?, 6);
            let first = (0..205)
                .map(|i| [11, 2047, 2177, 4232, 66][i % 5])
                .collect::<Vec<_>>();
            let before = memory.snapshot();
            let checks = validate_observed(&build, &first, true, false, ctx)?;
            assert_eq!(checks.join_token_segments, 2);
            assert_eq!(checks.join_masked_text_rows, 205);
            assert_eq!(checks.payload_validation_view_gather_rows, 0);
            let after = memory.snapshot();
            assert!(checks.join_token_bytes >= 4104 * 2);
            assert!(checks.join_token_bytes < 8211 * 2);
            assert_eq!(
                after.reserved_bytes - before.reserved_bytes,
                checks.join_token_bytes
            );
            let column = build.column(0)?;
            let known = column.known_text().unwrap();
            for row in [11, 22, 13, 91, 2047, 2177, 4232, 66] {
                assert!(known(row));
            }
            for row in [0, 12, 2046, 2048, 2077, 2176, 2178, 4231] {
                assert!(!known(row));
            }
            let mut mixed = first;
            mixed[70] = 2048;
            mixed[92] = 2077;
            mixed[137] = 2178;
            mixed[141] = 2048;
            mixed[180] = 4231;
            let checks = validate_observed(&build, &mixed, true, false, ctx)?;
            assert_eq!(checks.join_reused_text_rows, 24);
            assert_eq!(checks.join_token_segments, 0);
            assert_eq!(checks.join_masked_text_rows, 178);
            assert_eq!(checks.payload_validation_view_gather_rows, 181);
            assert_eq!(memory.snapshot().reserved_bytes, after.reserved_bytes);
            let replay = validate_observed(&build, &mixed, true, false, ctx)?;
            assert_eq!(replay.join_reused_text_rows, 205);
            assert_eq!(replay.payload_validation_view_gather_rows, 0);
            assert!(!known(2051));
            for (use_build, keep) in [(false, false), (true, true)] {
                let checks = validate_observed(&build, &mixed, use_build, keep, ctx)?;
                assert_eq!(checks.join_masked_text_rows, 0);
                assert_eq!(checks.join_token_segments, 0);
            }
            let fresh = validate_observed(&source(&segments, ctx)?, &mixed, true, false, ctx)?;
            assert_eq!(fresh.join_reused_text_rows + fresh.join_token_segments, 0);
            assert_eq!(fresh.payload_validation_view_gather_rows, 205);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn nullable(
    input: &Source,
    rows: &[Option<usize>],
    build: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<Counts> {
    let column = input.column(0)?;
    let source_len = column.selected().unwrap().len();
    let take = Take::indexed(source_len, rows.len(), true, context, |i| Ok(rows[i]))?;
    let observation = Session::start();
    let result = column.validate_hidden(&take, build, context);
    let counts = observation.finish();
    result?;
    Ok(counts)
}

#[test]
fn outer_hidden_text_reuses_only_present_build_positions() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let label = packed(ctx);
            let parts = [record(label), record(encoded(ctx))];
            let input = source(&parts, ctx)?;
            let column = input.column(0)?;
            nullable(&input, &[None; 77], true, ctx)?;
            assert!(column.known_text().is_none());
            let first = [Some(91), None, Some(8211), Some(91), None];
            nullable(&input, &first, true, ctx)?;
            let known = column.known_text().expect("present rows have a receipt");
            assert!(known(91) && known(8211) && !known(0));
            let mut next = [Some(123); 137];
            for i in [0, 1, 63, 64, 65, 122, 136] {
                next[i] = None;
            }
            next[127] = Some(91);
            let checked = nullable(&input, &next, true, ctx)?;
            assert_eq!(checked.join_token_segments, 1);
            assert_eq!(checked.join_masked_text_rows, 130);
            assert_eq!(checked.payload_validation_view_gather_rows, 0);
            assert!(known(123) && !known(0));
            // One unproved FSST coordinate stays at its original position.
            next[125] = Some(8212);
            let mixed = nullable(&input, &next, true, ctx)?;
            assert_eq!(mixed.join_reused_text_rows, 10);
            assert_eq!(mixed.join_masked_text_rows, 119);
            assert_eq!(mixed.payload_validation_view_gather_rows, 126);
            assert!(known(8212) && !known(0));
            let again = nullable(&input, &next, true, ctx)?;
            assert_eq!(again.join_reused_text_rows, 130);
            assert_eq!(again.payload_validation_view_gather_rows, 0);
            assert_eq!(
                nullable(&input, &next, false, ctx)?.payload_validation_view_gather_rows,
                137
            );
            let fresh = source(&parts, ctx)?;
            assert_eq!(
                nullable(&fresh, &next, true, ctx)?.payload_validation_view_gather_rows,
                137
            );
            assert!(nullable(&input, &[None, Some(8340)], true, ctx).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn onpair_tokens_keep_the_first_error_and_failed_frames_publish_nothing() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let label = packed(ctx);
            let view = label.as_opt::<OnPair>().unwrap();
            let mut raw = (0..8211_u16).map(|i| i % 2).collect::<Vec<_>>();
            raw[8077] = 2;
            let bad = OnPair::try_new(
                label.dtype().clone(),
                view.dict_bytes_handle().clone(),
                view.dict_offsets().clone(),
                PrimitiveArray::from_iter(raw).into_array(),
                view.codes_offsets().clone(),
                view.uncompressed_lengths().clone(),
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let input = source(&[record(label), record(bad)], ctx)?;
            validate(&input, &[3, 7, 6], true, false, ctx)?;
            let first = (0..129).map(|i| 8211 + 2 * i).collect::<Vec<_>>();
            let checks = validate_observed(&input, &first, true, false, ctx)?;
            assert_eq!(checks.join_masked_text_rows, 129);
            assert_eq!(checks.join_token_segments, 2);
            assert_eq!(checks.payload_validation_view_gather_rows, 0);
            let mut later = (0..171).map(|row| row * 11).collect::<Vec<_>>();
            later[21] = 8211 + 910;
            later[90] = 8211 + 8077;
            later[157] = 8211 + 8077;
            let plain = validate(&input, &later, false, false, ctx).unwrap_err();
            let checked = validate(&input, &later, true, false, ctx).unwrap_err();
            assert_eq!(plain.to_string(), checked.to_string());
            assert!(plain.to_string().to_lowercase().contains("utf"), "{plain}");
            let known = input.column(0)?.known_text().unwrap();
            assert!(known(8211) && known(3));
            assert!(!known(11) && !known(9121) && !known(8211 + 8077));
            let mut outer = later.iter().copied().map(Some).collect::<Vec<_>>();
            for row in [0, 3, 64, 156, 170] {
                outer[row] = None;
            }
            let plain = nullable(&input, &outer, false, ctx).unwrap_err();
            let checked = nullable(&input, &outer, true, ctx).unwrap_err();
            assert_eq!(plain.to_string(), checked.to_string());
            assert!(plain.to_string().to_lowercase().contains("utf"), "{plain}");
            assert!(!known(11) && !known(9121) && !known(8211 + 8077));
            later[90] = 12;
            later[157] = 11;
            let next = validate_observed(&input, &later, true, false, ctx)?;
            assert_eq!(next.join_masked_text_rows, 171);
            assert_eq!(next.payload_validation_view_gather_rows, 0);
            assert!(known(11) && known(9121) && !known(8211 + 8077));
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn onpair_run_proofs_decline_invalid_keys_sizes_and_split_characters() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let bytes = |s: &[u8]| {
                let mut v = s.to_vec();
                v.resize(v.len() + 16, 0);
                v
            };
            let case = |data, codes: [u16; 2], starts: [u16; 3], size| {
                onpair(
                    data,
                    &[0, 1, 2],
                    PrimitiveArray::from_iter(codes).into_array(),
                    &starts,
                    ConstantArray::new(size, 2).into_array(),
                )
            };
            let labels = [
                case(bytes(b"ab"), [0, 1], [0, 1, 2], 1_u8),
                case(bytes(b"ab"), [0, 2], [0, 1, 2], 1),
                case(bytes(b"ab"), [1, 0], [0, 1, 2], 2),
                case(bytes(b"ab"), [0, 1], [0, 2, 1], 2),
                case(bytes(b"ab"), [0, 1], [0, 1, 3], 1),
                case(b"ab".to_vec(), [0, 1], [0, 1, 2], 1),
                case(bytes(b"a\xff"), [1, 0], [0, 1, 2], 1),
                case(bytes("é".as_bytes()), [0, 1], [0, 2, 2], 2),
                onpair(
                    bytes("é".as_bytes()),
                    &[0, 2],
                    PrimitiveArray::from_iter([0_u16, 0]).into_array(),
                    &[0, 1, 2],
                    ConstantArray::new(2_u8, 2).into_array(),
                ),
            ];
            let batches = labels.map(record);
            let input = source(&batches, ctx)?;
            let column = input.column(0)?;
            let dir = super::super::source::onpair::Repeated::default();
            let slots = dir.directory(column.selected().unwrap(), ctx)?.unwrap();
            for i in 0..=18 {
                assert_eq!(
                    slots.proves(i),
                    matches!(i, 0 | 1 | 2 | 13 | 16 | 17),
                    "row {i}"
                );
            }
            assert!(column.known_text().is_none());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn onpair_token_grant_declines_pressure_and_observes_cancellation() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let cancel = CancellationToken::default();
    let cancelled = session
        .with_native_execution_context(&cancel, |ctx| {
            let batches = [record(packed(ctx)), record(packed(ctx))];
            let input = source(&batches, ctx)?;
            let array = input.column(0)?.selected().unwrap();
            let before = memory.snapshot();
            let directory = || super::super::source::onpair::Repeated::default();
            let cold = directory();
            {
                let _held = memory.reserve(before.limit_bytes - before.reserved_bytes - 512)?;
                assert!(cold.directory(array, ctx)?.is_none());
            }
            assert!(cold.directory(array, ctx)?.is_none());
            {
                let funded = directory();
                let shared = funded.directory(array, ctx)?.unwrap();
                assert!(shared.proves(8211));
                assert!(std::ptr::eq(shared, funded.directory(array, ctx)?.unwrap()));
            }
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            cancel.cancel();
            assert!(directory().directory(array, ctx).is_err());
            Ok(())
        })
        .unwrap_err();
    assert!(cancelled.to_string().contains("execution cancelled"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn onpair_concurrent_readers_share_one_immutable_directory() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let label = packed(ctx);
            let input = source(
                &[
                    record(label.slice(3..2011).unwrap()),
                    record(label.slice(2011..8211).unwrap()),
                ],
                ctx,
            )?;
            let array = input.column(0)?.selected().unwrap();
            let limit = memory.snapshot();
            let gate = std::sync::Barrier::new(4);
            let directory = super::super::source::onpair::Repeated::default();
            std::thread::scope(|scope| {
                for lane in 0..4 {
                    let (gate, directory) = (&gate, &directory);
                    scope.spawn(move || {
                        gate.wait();
                        // Publication may still be in flight. Each reader that
                        // sees the object must see complete, immutable runs.
                        let first = directory.directory(array, ctx);
                        gate.wait();
                        if let Some(view) = first.unwrap() {
                            assert!(view.proves(2007) && view.proves(2008));
                        }
                        let view = directory.directory(array, ctx).unwrap().unwrap();
                        for i in (lane..8208).step_by(4) {
                            assert!(view.proves(i));
                        }
                        assert!(!view.proves(8208));
                    });
                }
            });
            assert!(memory.snapshot().reserved_bytes > limit.reserved_bytes);
            drop(directory);
            assert_eq!(memory.snapshot().reserved_bytes, limit.reserved_bytes);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
