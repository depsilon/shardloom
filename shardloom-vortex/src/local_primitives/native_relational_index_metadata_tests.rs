//! Exact screening, original probe order, and charged replacement lifetimes.

use super::*;

fn scalar_group(values: &[u8], fingerprint: u8) -> (u64, usize) {
    let end = values
        .iter()
        .position(|value| *value == EMPTY_CONTROL)
        .unwrap_or(GROUP_BYTES);
    let matches = values[..end]
        .iter()
        .enumerate()
        .fold(0, |mask, (lane, value)| {
            mask | if *value == fingerprint {
                0x80u64 << (8 * lane)
            } else {
                0
            }
        });
    (matches, end)
}

#[test]
fn exact_byte_masks_match_every_fingerprint_byte_and_lane() {
    for fingerprint in 0..128 {
        for value in 0..=255 {
            for lane in 0..GROUP_BYTES {
                let mut bytes = [0x55; GROUP_BYTES];
                bytes[lane] = value;
                let expected = bytes.iter().enumerate().fold(0, |mask, (lane, value)| {
                    mask | if *value == fingerprint {
                        0x80u64 << (8 * lane)
                    } else {
                        0
                    }
                });
                assert_eq!(
                    matching_controls(u64::from_le_bytes(bytes), fingerprint),
                    expected,
                    "fingerprint {fingerprint}, byte {value}, lane {lane}"
                );
            }
        }
    }
}

#[test]
fn every_occupancy_pattern_and_wraparound_stops_at_the_first_empty_lane() {
    for mut pattern in 0..3usize.pow(8) {
        let mut values = [0; GROUP_BYTES];
        for value in &mut values {
            *value = [EMPTY_CONTROL, 45, 44][pattern % 3];
            pattern /= 3;
        }
        assert_eq!(probe_group(&values, 0, 45), scalar_group(&values, 45));
    }
    for capacity in [16, 32, 128, 256] {
        for start in 0..capacity {
            for values in [
                [45, 45, 45, 45, 45, 45, 45, EMPTY_CONTROL],
                [44, 45, 44, EMPTY_CONTROL, 45, 45, 45, 45],
                [EMPTY_CONTROL, 45, 45, 45, 45, 45, 45, 45],
                [45; GROUP_BYTES],
            ] {
                let mut controls = vec![EMPTY_CONTROL; capacity + GROUP_BYTES - 1];
                for (lane, value) in values.iter().copied().enumerate() {
                    controls[(start + lane) & (capacity - 1)] = value;
                }
                controls.copy_within(..GROUP_BYTES - 1, capacity);
                assert_eq!(probe_group(&controls, start, 45), scalar_group(&values, 45));
            }
        }
    }
}

#[test]
fn wrapped_tables_keep_exact_equality_order_and_duplicate_links() {
    let active = CancellationToken::default();
    for start in 0..128u64 {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let mut index = RowIndex::new(&memory).unwrap();
        // All keys share a bucket. Some share fingerprints but differ in their
        // full hash; some share the full hash and require the caller's equality.
        let hash = |row: usize| ((row % 5) as u64) << 57 | (((row / 5) % 2) as u64) << 32 | start;
        for row in 0..40 {
            assert_eq!(
                index
                    .insert(hash(row), row, &active, |_| Ok(false))
                    .unwrap(),
                row
            );
        }
        assert_eq!(index.buckets.len(), 128);
        let controls = &index.controls.as_ref().unwrap().values;
        assert_eq!(&controls[128..], &controls[..GROUP_BYTES - 1]);
        for row in 0..40 {
            assert_eq!(
                index
                    .insert(hash(row), 1000 + row, &active, |old| Ok(old == row))
                    .unwrap(),
                row
            );
            let mut comparisons = Vec::new();
            assert_eq!(
                index
                    .find(hash(row), &active, |old| {
                        comparisons.push(old);
                        Ok(old == row)
                    })
                    .unwrap(),
                Some(row)
            );
            assert_eq!(
                comparisons,
                (0..=row)
                    .filter(|old| hash(*old) == hash(row))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                index.rows(row).unwrap().collect::<Vec<_>>(),
                [row, 1000 + row]
            );
        }
        #[cfg(debug_assertions)]
        let observation = super::super::native_relational_observation::Session::start();
        assert_eq!(
            index
                .find((127 << 57) | start, &active, |_| panic!(
                    "full hash differs"
                ))
                .unwrap(),
            None
        );
        #[cfg(debug_assertions)]
        {
            let counts = observation.finish();
            assert_eq!(counts.row_index_probe_slots, 41);
            assert_eq!(counts.row_index_bucket_reads, 0);
            assert_eq!(counts.row_index_entry_reads, 0);
            assert_eq!(counts.row_index_equality_calls, 0);
            assert_eq!(counts.row_index_metadata_groups, 6);
        }
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn replacement_uses_the_first_empty_control_even_across_a_wraparound_cluster() {
    let token = CancellationToken::default();
    for compact in [false, true] {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let mut index = if compact {
            RowIndex::for_set(&memory)
        } else {
            RowIndex::new(&memory)
        }
        .unwrap();
        for row in 0..64 {
            index
                .insert_unique(u64::MAX, row, &token, |_| Ok(false))
                .unwrap();
        }
        assert_eq!(index.buckets.len(), 128);
        #[cfg(debug_assertions)]
        let session = super::super::native_relational_observation::Session::start();
        assert_eq!(
            index
                .insert_unique(u64::MAX, 64, &token, |_| Ok(false))
                .unwrap(),
            (64, true)
        );
        #[cfg(debug_assertions)]
        {
            let work = session.finish();
            assert_eq!(work.row_index_rehash_entries, 64);
            assert_eq!(work.row_index_vacancy_reads, 0);
            // Every eighth position needs one more eight-byte read.
            assert_eq!(
                work.row_index_vacancy_groups,
                (0..=64u64).map(|i| 1 + i / 8).sum::<u64>()
            );
        }
        assert_eq!(index.buckets.len(), 256);
        for row in 0..=64 {
            assert_eq!(index.buckets.position((row + 255) % 256), row);
            let found = index.find(u64::MAX, &token, |old| Ok(old == row)).unwrap();
            assert_eq!(found, Some(row));
        }
        assert!(
            index
                .find(u64::MAX, &token, |_| Ok(false))
                .unwrap()
                .is_none()
        );
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn growth_admits_or_declines_metadata_at_the_frozen_credit_boundary() {
    const GRANT: u64 = 1 << 20;
    let active = CancellationToken::default();
    for decline in [true, false] {
        let memory = LiveMemoryPool::new(GRANT).unwrap();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..64 {
            assert_eq!(index.insert(7, row, &active, |_| Ok(false)).unwrap(), row);
        }
        index.insert(7, 1003, &active, |old| Ok(old == 3)).unwrap();
        assert_eq!(index.buckets.len(), 128);
        assert_eq!(index.controls.as_ref().unwrap().values.len(), 135);
        assert_eq!(index.controls.as_ref().unwrap().values.capacity(), 135);
        // Pre-admit entry growth. The next snapshot must include the old bucket
        // and control owners AND the replacement bucket reservation.
        index.entries.reserve_one().unwrap();
        let reserved = memory.snapshot().reserved_bytes;
        let replacement_bytes = u64::try_from(256 * size_of::<u16>()).unwrap();
        let remaining = 16 * 263 - u64::from(decline);
        let hold = memory
            .reserve(GRANT - reserved - replacement_bytes - remaining)
            .unwrap();
        assert_eq!(index.insert(7, 64, &active, |_| Ok(false)).unwrap(), 64);
        assert_eq!(index.buckets.len(), 256);
        assert_eq!(index.controls.is_none(), decline);
        if let Some(controls) = &index.controls {
            assert_eq!(controls.values.len(), 263);
            assert_eq!(controls.values.capacity(), 263);
            assert_eq!(&controls.values[256..], &controls.values[..GROUP_BYTES - 1]);
        }
        assert_eq!(memory.snapshot().denied_reservations, 0);
        assert_eq!(
            memory.snapshot().peak_reserved_bytes,
            GRANT - remaining + if decline { 0 } else { 263 }
        );
        for row in 0..65 {
            assert_eq!(
                index.find(7, &active, |old| Ok(old == row)).unwrap(),
                Some(row)
            );
            let expected = if row == 3 { vec![3, 1003] } else { vec![row] };
            assert_eq!(index.rows(row).unwrap().collect::<Vec<_>>(), expected);
        }
        drop(hold);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn batched_probes_poll_long_collisions_and_cannot_publish_after_cancellation() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let active = CancellationToken::default();
    let mut index = RowIndex::for_set(&memory).unwrap();
    for row in 0..2049 {
        index.insert_unique(0, row, &active, |_| Ok(false)).unwrap();
    }
    let before = memory.snapshot().reserved_bytes;
    for scalar in [false, true] {
        if scalar {
            index.controls = None;
        }
        let token = CancellationToken::default();
        let mut calls = 0;
        assert!(
            index
                .find_in_batch(0, &token, |_| {
                    calls += 1;
                    token.cancel();
                    Ok(false)
                })
                .is_err()
        );
        assert_eq!(calls, 1024);
        let token = CancellationToken::default();
        let insertion = index
            .prepare_insert_in_batch(1, &token, |_| Ok(false))
            .unwrap();
        token.cancel();
        assert!(
            insertion
                .insert_unique(2049, |_| panic!("published a cancelled key"))
                .is_err()
        );
        assert_eq!(index.unique_rows(), 2049);
        assert!(index.find(1, &active, |_| Ok(true)).unwrap().is_none());
        let expired = active.with_deadline(std::time::Instant::now());
        assert!(matches!(
            index.find(0, &expired, |_| panic!("expired lookup reached equality")),
            Err(ShardLoomError::Timeout(_))
        ));
        assert_eq!(
            index
                .find_in_batch(0, &active, |old| Ok(old == 2047))
                .unwrap(),
            Some(2047)
        );
    }
    assert!(memory.snapshot().reserved_bytes <= before);
    drop(index);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn metadata_lookup_errors_and_final_cancellation_do_not_publish_rows() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let active = CancellationToken::default();
    let mut index = RowIndex::new(&memory).unwrap();
    for row in 0..40 {
        index.insert(7, row, &active, |_| Ok(false)).unwrap();
    }
    let buckets = index.buckets.snapshot();
    let controls = index.controls.as_ref().unwrap().values.clone();
    let reserved = memory.snapshot().reserved_bytes;
    let mut comparisons = 0;
    assert!(
        index
            .insert(7, 40, &active, |_| {
                comparisons += 1;
                if comparisons == 17 {
                    Err(failed())
                } else {
                    Ok(false)
                }
            })
            .is_err()
    );
    assert_eq!(comparisons, 17);
    for matches in [false, true] {
        let cancelled = CancellationToken::default();
        assert!(
            index
                .insert(7, 40, &cancelled, |_| {
                    cancelled.cancel();
                    Ok(matches)
                })
                .is_err()
        );
        assert_eq!(index.buckets.snapshot(), buckets);
        assert_eq!(index.controls.as_ref().unwrap().values, controls);
        assert_eq!(index.unique_rows(), 40);
        assert!(index.links.values.is_empty());
        assert_eq!(memory.snapshot().reserved_bytes, reserved);
    }
    assert_eq!(index.insert(7, 40, &active, |_| Ok(false)).unwrap(), 40);
    drop(index);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn insert_probes_keep_only_vacancies_from_the_current_directory() {
    let active = CancellationToken::default();
    // Both the scalar and control-byte owners cross the last bucket.
    // A full hash collision must visit the same keys in the same order.
    for size in [7, 40] {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..size {
            index.insert(u64::MAX, row, &active, |_| Ok(false)).unwrap();
        }
        assert_eq!(index.controls.is_some(), size == 40);
        let capacity = index.buckets.len();
        let mut visited = Vec::new();
        #[cfg(debug_assertions)]
        let observation = super::super::native_relational_observation::Session::start();
        let inserted = index
            .prepare_insert(u64::MAX, &active, |old| {
                visited.push(old);
                Ok(false)
            })
            .unwrap()
            .insert_unique(size, |_| Ok(()))
            .unwrap();
        #[cfg(debug_assertions)]
        let counts = observation.finish();
        assert_eq!(inserted, (size, true));
        assert_eq!(visited, (0..size).collect::<Vec<_>>());
        assert_eq!(index.buckets.len(), capacity);
        assert_eq!(index.buckets.position(size - 1), size);
        assert_eq!(
            index
                .find(u64::MAX, &active, |old| Ok(old == size))
                .unwrap(),
            Some(size)
        );
        #[cfg(debug_assertions)]
        {
            assert_eq!(counts.row_index_probe_slots, size as u64 + 1);
            assert_eq!(counts.row_index_vacancy_reads, 0);
        }
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn insert_growth_recomputes_a_miss_before_publishing_a_coordinate() {
    let active = CancellationToken::default();
    for (size, deny) in [(8, false), (32, false), (64, false), (64, true)] {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..size {
            index
                .insert(row as u64, row, &active, |_| Ok(false))
                .unwrap();
        }
        let before = index.buckets.len();
        assert_eq!(before, 2 * size);
        // Probe in the old last bucket, then grow into a different bucket.
        let hash = (2 * before - 1) as u64;
        let insert = index.prepare_insert(hash, &active, |_| Ok(false)).unwrap();
        if deny {
            assert!(insert.insert_unique(size, |_| Err(failed())).is_err());
            assert_eq!(index.unique_rows(), size);
            assert_eq!(index.buckets.position(before - 1), EMPTY);
            assert_eq!(index.buckets.position(2 * before - 1), EMPTY);
            assert!(index.find(hash, &active, |_| Ok(true)).unwrap().is_none());
            assert_eq!(
                index.insert(hash, size, &active, |_| Ok(false)).unwrap(),
                size
            );
        } else {
            assert_eq!(
                insert.insert_unique(size, |_| Ok(())).unwrap(),
                (size, true)
            );
        }
        assert_eq!(index.buckets.len(), 2 * before);
        assert_eq!(index.buckets.position(before - 1), EMPTY);
        assert_eq!(index.buckets.position(2 * before - 1), size);
        assert_eq!(
            index.find(hash, &active, |old| Ok(old == size)).unwrap(),
            Some(size)
        );
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
