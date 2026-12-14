// SPDX-License-Identifier: Apache-2.0
//! Compare split decoder windows to independent physical positions.

use super::*;
use shardloom_exec::compute_pool::CancellationToken;

fn check_windows(matches: impl Fn(usize) -> bool, packed: bool) -> Result<()> {
    const ROWS: usize = 16_409;
    const BASE: u64 = 90_001;
    let session = ResidentVortexSession::new(1 << 20, 1)?;
    let memory = session.shared_memory_pool();
    session.with_native_execution_context(&CancellationToken::default(), |ctx| {
        let mut group = GroupRows::new(ROWS as u64, ctx)?;
        let expected = (0..ROWS)
            .filter(|&i| matches(i))
            .map(|i| BASE + i as u64)
            .collect::<Vec<_>>();
        let mut start = 0;
        for end in [5, 73, 131, 207, 1025, 3013, 8029, 12077, 16000, ROWS] {
            // Deliberately keep distinct input and destination bit offsets.
            let source = BitBuffer::from_iter(
                (0..end - start + 11)
                    .map(|i| i >= 3 && i < end - start + 3 && matches(start + i - 3)),
            );
            let mask = Mask::from_buffer(source.slice(3..end - start + 3));
            group.append(start, &mask, &session, ctx)?;
            start = end;
        }
        let selection = group.finish()?;
        assert_eq!(selection.count(), expected.len() as u64);
        let (decoder, mut cursor) = selection.into_reader(BASE, ROWS as u64)?;
        assert_eq!(decoder.row_count(), expected.len());
        assert_eq!(decoder.as_mask().is_some(), packed);
        drop(decoder);
        let mut seen = 0;
        let mut lower = 0;
        let mut windows = Vec::new();
        for n in [1, 19, 37, 2, 530, 1023, 121].into_iter().cycle() {
            if seen == expected.len() {
                break;
            }
            let size = n.min(expected.len() - seen);
            let window = cursor.take(size)?;
            let stop = seen + size;
            assert_eq!(window.first_row(), expected[seen]);
            window.advance(size, &mut lower)?;
            assert_eq!(lower, expected[stop - 1] + 1);
            assert!(window.advance(size, &mut lower).is_err());
            assert_eq!(lower, expected[stop - 1] + 1);
            windows.push((window, seen..stop));
            seen = stop;
        }
        assert!(cursor.take(1).is_err());
        drop(cursor);
        assert!(memory.snapshot().reserved_bytes > 0);
        for (window, slice) in windows {
            assert_eq!(window.positions(), expected[slice]);
        }
        Ok(())
    })?;
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    Ok(())
}

#[test]
fn original_positions_outlive_sparse_windows_and_preserve_unaligned_masks() {
    check_windows(
        |i| (5..90).contains(&i) || (120..149).contains(&i) || i == 16_408,
        false,
    )
    .unwrap();
    check_windows(
        |i| match i {
            0..73 | 131..207 | 3013..8029 => true,
            73..131 | 12077..16000 => false,
            _ => i % 3 != 1,
        },
        true,
    )
    .unwrap();
}

#[test]
fn original_positions_share_one_complete_mask_and_reject_overlapping_key_windows() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let source = BitBuffer::from_iter((0..4159).map(|i| i % 7 < 3)).slice(7..4123);
            let mask = Mask::from_buffer(source.clone());
            let before = memory.snapshot().reserved_bytes;
            let mut group = GroupRows::new(mask.len() as u64, ctx)?;
            assert!(group.append(1, &mask, &session, ctx).is_err());
            group.append(0, &mask, &session, ctx)?;
            assert!(group.append(0, &mask, &session, ctx).is_err());
            let selection = group.finish()?;
            assert_eq!(selection.count(), mask.true_count() as u64);
            let Positions::Bits(bits) = &selection.positions else {
                panic!("expected shared positions")
            };
            assert_eq!(
                bits.inner().as_slice().as_ptr(),
                source.inner().as_slice().as_ptr()
            );
            let (decoder, mut cursor) = selection.into_reader(29, mask.len() as u64)?;
            let first = cursor.take(17)?;
            assert_eq!(
                first.positions(),
                source
                    .set_indices()
                    .take(17)
                    .map(|i| 29 + i as u64)
                    .collect::<Vec<_>>()
            );
            assert_eq!(memory.snapshot().reserved_bytes, before);
            assert!(first.contiguous_first().is_err());
            drop(decoder);
            let mut lower = 30;
            assert!(first.advance(17, &mut lower).is_err());
            assert_eq!(lower, 30);
            Ok(())
        })
        .unwrap();
}

#[test]
fn original_positions_release_every_credit_when_bitmap_admission_fails() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let before = memory.snapshot();
            // Enough to grow to 128 disjoint ranges with replacement overlap.
            // Not enough to replace that list with a 4 KiB bitmap.
            let held = memory.reserve(before.limit_bytes - before.reserved_bytes - 3900)?;
            let mut group = GroupRows::new(32_768, ctx)?;
            let mask = Mask::from_indices(8192, (0..8192).step_by(2));
            let error = group.append(0, &mask, &session, ctx).unwrap_err();
            assert!(
                error.to_string().contains("memory reservation denied"),
                "{error}"
            );
            assert_eq!(group.consumed, 0);
            assert_eq!(group.selected, 0);
            drop((group, held));
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
}

#[test]
fn original_positions_fail_before_overflow_missing_keys_or_reordered_delivery() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut missing = GroupRows::new(500, ctx)?;
            missing.append(0, &Mask::new(13, false), &session, ctx)?;
            assert!(missing.finish().is_err());
            let mut group = GroupRows::new(500, ctx)?;
            group.append(0, &Mask::new(500, true), &session, ctx)?;
            assert!(group.finish()?.into_reader(u64::MAX - 1, 500).is_err());
            let mut lower = 43;
            let batch = BatchRowSelection::contiguous(50, 16);
            assert!(batch.advance(15, &mut lower).is_err());
            assert_eq!(lower, 43);
            batch.advance(16, &mut lower)?;
            assert_eq!(lower, 66);
            assert!(
                BatchRowSelection::contiguous(61, 8)
                    .advance(8, &mut lower)
                    .is_err()
            );
            assert!(
                BatchRowSelection::contiguous(u64::MAX, 1)
                    .advance(1, &mut lower)
                    .is_err()
            );
            assert_eq!(lower, 66);
            Ok(())
        })
        .unwrap();
}
