//! A partial may use another partial's progress, never its completion order.

use super::*;
use crate::local_primitives::logical_field_from_native_array;
use vortex::array::arrays::Primitive;

fn scores(values: &[i64], start: u64) -> ArrayRef {
    let mut page = vec![i64::MIN; 64];
    page[..values.len()].copy_from_slice(values);
    readings(page, vec![Some(5); 64], start)
}

fn ids(prefix: StreamingPrefix<'_>, ctx: &NativeExecutionContext<'_>) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    prefix.finish(ctx, 2, &mut |batch| {
        let column = logical_field_from_native_array(&batch, "id")?;
        ids.extend_from_slice(column.as_::<Primitive>().as_slice::<u64>());
        Ok(())
    })?;
    Ok(ids)
}

#[test]
fn combined_bound_protects_early_ties_and_never_counts_a_winner_twice() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let first = scores(&[100, 1, 0], 256);
            let mut binding = spec(&first, &["score", "secondary"]);
            binding.keys[0].descending = true;
            let mut merged = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
            let program = merged.share(ctx)?;
            let mut later = program.start(ctx)?;
            assert_eq!(later.build(first, ctx)?.rows, 3);
            later.build(scores(&[80], 320), ctx)?;
            later.build(scores(&[70], 384), ctx)?;
            let mut middle = program.start(ctx)?;
            // Counting the 100 again during each compaction would exclude both.
            assert_eq!(middle.build(scores(&[90, 85, 20], 128), ctx)?.rows, 2);
            let mut early = program.start(ctx)?;
            // Neither range alone proves that 84 loses.
            assert_eq!(early.build(scores(&[84], 0), ctx)?.rows, 0);
            assert_eq!(early.build(scores(&[85], 64), ctx)?.rows, 1);
            merged.merge_range(early, None, ctx)?;
            merged.merge_range(middle, None, ctx)?;
            merged.merge_range(later, None, ctx)?;
            assert_eq!(ids(merged, ctx)?, [256, 128, 64]);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn short_filtered_pages_share_one_bound_before_any_range_compacts() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let page = |scores: &[i64], start| {
                readings(scores.to_vec(), vec![Some(5); scores.len()], start)
            };
            let first = page(&[95, 100, 90], 100);
            let mut binding = spec(&first, &["score", "secondary"]);
            binding.keys[0].descending = true;
            let mut merged = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
            let program = merged.share(ctx)?;
            let mut later = program.start(ctx)?;
            let mut early = program.start(ctx)?;
            assert_eq!(later.build(first, ctx)?.rows, 3);
            let rejected = early.build(page(&[1, 2, 3, 4], 0), ctx)?;
            assert_eq!(
                (
                    rejected.rows,
                    rejected.buffer_bytes,
                    rejected.retained_buffer_bytes
                ),
                (0, 0, 0)
            );
            // Preserve equal primary keys. The early 95 wins the stable tie
            // even though the later range finished before this one.
            let mixed = early.build(page(&[80, 95, 0, 101, 90], 4), ctx)?;
            assert_eq!(mixed.rows, 2);
            let skipped = early.build(page(&[0, 90], 10), ctx)?;
            assert_eq!(
                (skipped.rows, skipped.retained_buffer_bytes),
                (0, mixed.retained_buffer_bytes)
            );
            merged.merge_range(early, None, ctx)?;
            merged.merge_range(later, None, ctx)?;
            assert_eq!(ids(merged, ctx)?, [7, 101, 5]);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn a_short_losing_page_checks_the_same_payload_as_detachment() {
    use vortex::{array::dtype::DecimalDType, buffer::Buffer};

    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let page = |score: i64, amount: i128| {
                StructArray::new(
                    FieldNames::from(["score", "amount"]),
                    vec![
                        PrimitiveArray::from_iter([score]).into_array(),
                        crate::native_provider_memory::decimal::fixture(
                            Buffer::from(vec![amount]),
                            DecimalDType::new(2, 0),
                            Validity::NonNullable,
                        ),
                    ],
                    1,
                    Validity::NonNullable,
                )
                .into_array()
            };
            let first = page(1, 42);
            let binding = spec(&first, &["score"]);
            let mut merged = StreamingPrefix::try_new(&binding, Some(1), ctx)?.unwrap();
            let program = merged.share(ctx)?;
            let mut later = program.start(ctx)?;
            assert_eq!(later.build(first, ctx)?.rows, 1);
            let mut early = program.start(ctx)?;
            assert_eq!(early.build(page(2, 99), ctx)?.rows, 0);
            let invalid = page(3, 100);
            let expected = native_payload::detach(&invalid, ctx).unwrap_err();
            let error = early.build(invalid, ctx).err().unwrap();
            assert_eq!(error.to_string(), expected.to_string());
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn a_pending_winner_is_never_offered_again_during_compaction() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let first = readings(vec![100], vec![Some(5)], 20);
            let mut binding = spec(&first, &["score"]);
            binding.keys[0].descending = true;
            let mut merged = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
            let program = merged.share(ctx)?;
            let mut a = program.start(ctx)?;
            let mut b = program.start(ctx)?;
            a.build(first, ctx)?;
            a.build(scores(&[90, 2], 21), ctx)?;
            // If the same 100 counted twice, the 80 would now lose.
            assert_eq!(b.build(readings(vec![80], vec![Some(0)], 85), ctx)?.rows, 1);
            merged.merge_range(a, None, ctx)?;
            merged.merge_range(b, None, ctx)?;
            assert_eq!(ids(merged, ctx)?, [20, 21, 85]);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn optional_cutoff_releases_its_credit_and_does_not_require_a_grant() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let first = scores(&[100, 99, 98], 0);
            let mut binding = spec(&first, &["score"]);
            binding.keys[0].descending = true;
            let mut merged = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
            let before = ctx.memory().snapshot();
            let guard = ctx
                .memory()
                .reserve(before.limit_bytes - before.reserved_bytes - 1)?;
            let program = merged.share(ctx)?;
            drop(guard);
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            let mut a = program.start(ctx)?;
            let mut b = program.start(ctx)?;
            a.build(first, ctx)?;
            assert_eq!(b.build(scores(&[1], 100), ctx)?.rows, 3);
            merged.merge_range(a, None, ctx)?;
            merged.merge_range(b, None, ctx)?;
            assert_eq!(ids(merged, ctx)?, [0, 1, 2]);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn cutoff_does_not_mask_late_key_errors_or_apply_to_another_sort() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let first = scores(&[i64::MAX; 3], 0);
            let mut binding = spec(&first, &["score", "secondary"]);
            binding.keys[0].descending = true;
            binding.keys[1].nulls = None;
            let mut merged = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
            let program = merged.share(ctx)?;
            let mut winner = program.start(ctx)?;
            winner.build(first, ctx)?;
            let mut earlier = program.start(ctx)?;
            let short_error = earlier
                .build(readings(vec![0, 1], vec![Some(5), None], 8), ctx)
                .err()
                .unwrap();
            assert!(
                short_error
                    .to_string()
                    .contains("ORDER BY requires explicit NULLS")
            );
            let mut keys = vec![Some(5); 4097];
            keys[4096] = None;
            let error = earlier
                .build(readings(vec![i64::MIN; 4097], keys, 10), ctx)
                .err()
                .unwrap();
            assert!(
                error
                    .to_string()
                    .contains("ORDER BY requires explicit NULLS")
            );
            let mut fresh = StreamingPrefix::try_new(&binding, Some(3), ctx)?.unwrap();
            let mut lane = fresh.share(ctx)?.start(ctx)?;
            assert_eq!(lane.build(scores(&[i64::MIN; 3], 100), ctx)?.rows, 3);
            fresh.merge_range(lane, None, ctx)?;
            assert_eq!(ids(fresh, ctx)?, [100, 101, 102]);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn cutoff_matches_stable_order_across_nullable_keys_tiny_batches_and_reversed_ranges() {
    let session = ResidentVortexSession::new(16 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for descending in [true, false] {
                for nulls in [NullOrder::First, NullOrder::Last] {
                    for cap in [0, 1, 7, 20] {
                        let mut parts = Vec::new();
                        let mut serial = Vec::new();
                        let mut start = 0u64;
                        for _ in 0..5 {
                            let mut inputs = Vec::new();
                            for len in [1, 321, 3, 129, 2] {
                                let rows = start..start + len;
                                let scores = rows
                                    .clone()
                                    .map(|id| i64::try_from((id * 31) % 11).unwrap() - 5)
                                    .collect();
                                let keys = rows
                                    .map(|id| match id % 29 {
                                        0 => None,
                                        1 => Some(u64::MAX),
                                        n => Some(n % 7),
                                    })
                                    .collect();
                                inputs.push(readings(scores, keys, start));
                                start += len;
                            }
                            serial.extend(inputs.iter().cloned());
                            parts.push(inputs);
                        }
                        let mut binding = spec(&serial[0], &["secondary", "score"]);
                        binding.keys[0].descending = descending;
                        binding.keys[0].nulls = Some(nulls);
                        let mut reference =
                            StreamingPrefix::try_new(&binding, Some(cap), ctx)?.unwrap();
                        for batch in serial {
                            reference.build(batch, ctx)?;
                        }
                        let expected = ids(reference, ctx)?;
                        let mut merged =
                            StreamingPrefix::try_new(&binding, Some(cap), ctx)?.unwrap();
                        let program = merged.share(ctx)?;
                        let mut lanes = Vec::new();
                        for inputs in parts.into_iter().rev() {
                            let mut lane = program.start(ctx)?;
                            for batch in inputs {
                                lane.build(batch, ctx)?;
                            }
                            lanes.push(lane);
                        }
                        for lane in lanes.into_iter().rev() {
                            merged.merge_range(lane, None, ctx)?;
                        }
                        assert_eq!(ids(merged, ctx)?, expected);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
