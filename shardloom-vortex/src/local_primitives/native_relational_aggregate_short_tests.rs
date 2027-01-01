//! A small delivery retains its place in encounter order. Only exact
//! identities already admitted by this group's real index can be reused.
use super::*;
use crate::local_primitives::native_relational_aggregate::Program;

#[test]
fn shared_short_groups_reuse_only_completed_exact_ordinals_across_spans() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let program = Program::new(binding(&dtype, false));
    let mut expected = Vec::<(i128, u64)>::new();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = program.start(ctx.memory())?;
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            for span in 0..800 {
                let data = (0..=(span % 4))
                    .map(|i| match span {
                        403 => i64::MIN,
                        533 => i64::MAX,
                        _ => i64::from((span * 11 + i) % 23) - 10,
                    })
                    .collect::<Vec<_>>();
                for &id in &data {
                    if let Some((_, n)) =
                        expected.iter_mut().find(|(old, _)| *old == i128::from(id))
                    {
                        *n += 1;
                    } else {
                        expected.push((i128::from(id), 1));
                    }
                }
                let array = input(PrimitiveArray::from_iter(data).into_array());
                state.consume_range_batch(&array, ctx, 32, false, 2000)?;
            }
            #[cfg(debug_assertions)]
            {
                let observed = observation.finish();
                assert_eq!(observed.group_input_batches, 800);
                assert_eq!(observed.group_ordinal_rows, 2000);
                assert_eq!(observed.short_group_tiles, 2);
                assert_eq!(observed.short_group_allocations, 2);
                assert!(observed.short_group_direct_rows > 1500);
                assert!(observed.short_group_direct_spans > 600);
                assert!(
                    observed.key_exact_lookups < 500,
                    "{} exact lookups",
                    observed.key_exact_lookups
                );
            }
            let finished = program.seal_range(state, ctx, 32)?;
            assert_eq!(values(&finished, ctx)?, expected);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn short_groups_gather_dictionary_and_packed_labels_in_their_visible_domain() {
    use vortex::{
        array::VortexSessionExecute as _, encodings::fastlanes::bitpack_compress::bitpack_encode,
    };
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let program = Program::new(binding(&dtype, false));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = program.start(ctx.memory())?;
            let warm = input(PrimitiveArray::from_iter([5_i64, 4, 5, 4]).into_array());
            for _ in 0..20 {
                state.consume_range_batch(&warm, ctx, 32, false, 96)?;
            }
            let mut execution = ctx.native_session().create_execution_ctx();
            let data =
                PrimitiveArray::from_iter((0..2061).map(|i| if i % 2 == 0 { 4_i64 } else { 5 }));
            let packed = bitpack_encode(&data, 3, None, &mut execution)
                .unwrap()
                .into_array();
            let labels = packed.slice(1023..1026).unwrap();
            let plain = PrimitiveArray::from_iter([4_i64, 5, 4]).into_array();
            #[cfg(debug_assertions)]
            let snapshot = crate::local_primitives::native_relational_observation::Session::start();
            for values in [plain, labels] {
                let codes = PrimitiveArray::from_iter([0_u16, 0, 1, 2, 1]).into_array();
                let encoded = DictArray::try_new(codes, values).unwrap().into_array();
                state.consume_range_batch(&input(encoded), ctx, 32, false, 96)?;
            }
            state.consume_range_batch(
                &input(packed.slice(1023..1027).unwrap()),
                ctx,
                32,
                false,
                96,
            )?;
            #[cfg(debug_assertions)]
            {
                let seen = snapshot.finish();
                assert_eq!(seen.short_group_direct_rows, 14);
                assert_eq!(seen.short_group_dictionary_rows, 10);
                assert_eq!(seen.short_group_direct_spans, 3);
                assert_eq!(seen.key_exact_lookups, 0);
                assert!(seen.membership_key_preparations.is_empty());
            }
            let finished = program.seal_range(state, ctx, 32)?;
            assert_eq!(values(&finished, ctx)?, [(5, 47), (4, 47)]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn short_groups_reuse_prepared_values_across_rotated_dictionaries_and_misses() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let program = Program::new(binding(&dtype, false));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = program.start(ctx.memory())?;
            let plain = input(PrimitiveArray::from_iter([5_i64, -4, 5, -4]).into_array());
            for _ in 0..20 {
                state.consume_range_batch(&plain, ctx, 32, false, 96)?;
            }
            #[cfg(debug_assertions)]
            let snapshot = crate::local_primitives::native_relational_observation::Session::start();
            for labels in [[5_i64, -4], [-4, 5], [5, 7], [7, 5]] {
                let codes = PrimitiveArray::from_iter([0_u8, 0, 1]).into_array();
                // Neither child alone covers the two-label domain.
                let values = ChunkedArray::try_new(
                    labels
                        .into_iter()
                        .map(|n| PrimitiveArray::from_iter([n]).into_array()),
                    dtype.clone(),
                )
                .unwrap()
                .into_array();
                let encoded = DictArray::try_new(codes, values).unwrap().into_array();
                state.consume_range_batch(&input(encoded), ctx, 32, false, 96)?;
            }
            #[cfg(debug_assertions)]
            {
                let seen = snapshot.finish();
                assert_eq!(seen.short_group_prepared_spans, 3);
                assert_eq!(seen.short_group_prepared_rows, 9);
                assert_eq!(seen.group_ordinal_rows, 12);
                assert_eq!(seen.group_input_batches, 4);
                assert_eq!(seen.key_exact_lookups, 1);
                assert_eq!(
                    seen.membership_key_preparations
                        .iter()
                        .filter(|p| p.rows == 3)
                        .count(),
                    4
                );
            }
            let finished = program.seal_range(state, ctx, 32)?;
            assert_eq!(values(&finished, ctx)?, [(5, 46), (-4, 43), (7, 3)]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn short_groups_bind_by_field_and_drop_before_pressure_cancellation_and_reuse() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let program = Program::new(binding(&dtype, false));
    let populate = input(PrimitiveArray::from_iter([9_i64, -8, 9, -8]).into_array());
    let shifted = StructArray::from_fields(&[
        (
            "v",
            PrimitiveArray::from_iter([9_i64, 9, 9, 9]).into_array(),
        ),
        (
            "g",
            PrimitiveArray::from_iter([33_i64, -8, -8, 44]).into_array(),
        ),
    ])
    .unwrap()
    .into_array()
    .slice(1..3)
    .unwrap();
    let missing =
        StructArray::from_fields(&[("v", PrimitiveArray::from_iter([9_i64]).into_array())])
            .unwrap()
            .into_array();
    let token = CancellationToken::default();
    let baseline = memory.snapshot().reserved_bytes;
    session
        .with_native_execution_context(&token, |ctx| {
            let mut state = program.start(ctx.memory())?;
            for _ in 0..20 {
                state.consume_range_batch(&populate, ctx, 32, false, 96)?;
            }
            state.consume_range_batch(&shifted, ctx, 32, false, 96)?;
            token.cancel();
            state.consume_range_batch(&populate, ctx, 32, false, 96)
        })
        .unwrap_err();
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = program.start(ctx.memory())?;
            for _ in 0..20 {
                state.consume_range_batch(&populate, ctx, 32, false, 96)?;
            }
            state.consume_range_batch(&missing, ctx, 32, false, 96)
        })
        .unwrap_err();
    assert_eq!(memory.snapshot().reserved_bytes, baseline);
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut state = program.start(ctx.memory())?;
            for _ in 0..20 {
                state.consume_range_batch(&populate, ctx, 32, false, 96)?;
            }
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            state.consume_range_batch(&shifted, ctx, 32, false, 96)?;
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - 131_072)?;
            state.consume_range_batch(&populate, ctx, 32, false, 96)?;
            drop(pressure);
            assert!(memory.snapshot().reserved_bytes < before.reserved_bytes);
            #[cfg(debug_assertions)]
            assert_eq!(observation.finish().short_group_direct_rows, 2);
            let miss = input(PrimitiveArray::from_iter([9_i64, -8, -9]).into_array());
            state.consume_range_batch(&miss, ctx, 32, false, 96)?;
            let finished = program.seal_range(state, ctx, 32)?;
            assert_eq!(values(&finished, ctx)?, [(9, 43), (-8, 45), (-9, 1)]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
