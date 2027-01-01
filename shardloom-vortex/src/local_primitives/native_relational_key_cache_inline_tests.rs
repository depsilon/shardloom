//! The optional cache cannot invent equality or retain uncredited state.

use super::*;
use vortex::{
    array::{
        ArrayRef, IntoArray as _, VortexSessionExecute as _,
        arrays::varbinview::BinaryView,
        arrays::{BoolArray, DictArray, PrimitiveArray, StructArray, VarBinViewArray},
        dtype::{DType, FieldNames, Nullability},
        validity::Validity,
    },
    buffer::Buffer,
};

fn keys(arrays: &[ArrayRef], memory: &LiveMemoryPool) -> Vec<KeyColumn> {
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    arrays
        .iter()
        .map(|array| {
            KeyColumn::values(array, &mut execution, memory, &CancellationToken::default()).unwrap()
        })
        .collect()
}

#[test]
fn matched_dictionary_positions_use_logical_bytes_across_epochs_and_selected_keys() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let dictionary = |codes: [u8; 4], labels: [Option<&str>; 4]| {
        DictArray::try_new(
            PrimitiveArray::from_iter(codes).into_array(),
            VarBinViewArray::from_iter_nullable_str(labels).into_array(),
        )
        .unwrap()
        .into_array()
    };
    let mut bound = keys(
        &[
            dictionary([0, 1, 2, 3], [Some("A"), Some("B"), None, Some("A")]),
            dictionary(
                [0, 1, 2, 3],
                [Some("B"), None, Some("A"), Some("much longer than 12")],
            ),
            PrimitiveArray::from_iter((0..1024).map(|i| if i == 7 { 11_i32 } else { -1 }))
                .into_array(),
        ],
        &memory,
    );
    let direct = bound.pop().unwrap();
    assert!(
        bound
            .iter()
            .all(|key| matches!(key, KeyColumn::Variable(values) if values.codes.is_some()))
    );
    let mut segments = SegmentedKeys::try_with_capacity(&memory, bound.len())
        .unwrap()
        .unwrap();
    // Both sides have already crossed the match validator. Equal codes can
    // mean different labels and different codes can mean the same label.
    for (i, values) in bound.into_iter().enumerate() {
        for row in 0..4 {
            values.validate_at(row).unwrap();
        }
        segments.push(i * 4, values).unwrap();
    }
    let mut positions = vec![0; 1024];
    positions[..9].copy_from_slice(&[0, 4, 6, 2, 5, 3, 7, 0, 1]);
    let before = memory.snapshot().reserved_bytes;
    let view = KeyView::Matched {
        segments: &segments,
        positions: &positions,
    };
    let mut cache = Cache::from_views(KeyView::Direct(&direct), Some(view), &memory, &token)
        .unwrap()
        .unwrap();
    let first = cache.probe(0).unwrap().unwrap();
    assert_eq!(first.group(), None);
    cache.insert(first, 21);
    assert_eq!(cache.probe(1).unwrap().unwrap().group(), None);
    assert_eq!(cache.probe(2).unwrap().unwrap().group(), Some(21));
    assert_eq!(cache.probe(5).unwrap().unwrap().group(), Some(21));
    assert!(cache.probe(6).unwrap().is_none());
    assert_eq!(cache.probe(7).unwrap().unwrap().group(), None);
    let null = cache.probe(3).unwrap().unwrap();
    assert_eq!(null.group(), None);
    cache.insert(null, 5);
    assert_eq!(cache.probe(4).unwrap().unwrap().group(), Some(5));
    let b = cache.probe(1).unwrap().unwrap();
    cache.insert(b, 14);
    assert_eq!(cache.probe(8).unwrap().unwrap().group(), Some(14));
    drop(cache);
    assert_eq!(memory.snapshot().reserved_bytes, before);
    positions[1023] = 8;
    let view = KeyView::Matched {
        segments: &segments,
        positions: &positions,
    };
    let fresh = Cache::from_views(view, None, &memory, &token)
        .unwrap()
        .unwrap();
    assert_eq!(fresh.probe(0).unwrap().unwrap().group(), None);
    assert!(fresh.probe(1023).is_err());
    assert!(fresh.probe(1024).is_err());
    drop(fresh);
    drop((segments, direct));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn inline_cache_sample_is_not_proof_and_bucket_collision_is_only_a_miss() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let mut seen = vec![None; SLOTS];
    let (left, right) = (0..=SLOTS)
        .find_map(|value| {
            let text = format!("k{value}");
            let slot = bucket([BinaryView::new_inlined(text.as_bytes()).as_u128(), 0]);
            seen[slot].replace(text.clone()).map(|prior| (prior, text))
        })
        .expect("more different keys than slots must collide");
    let source = VarBinViewArray::from_iter_str((0..1024).map(|row| {
        if row == 512 {
            right.as_str()
        } else {
            left.as_str()
        }
    }))
    .into_array();
    let keys = keys(&[source], &memory);
    let prior = memory.snapshot().reserved_bytes;
    let mut cache = KeyLookupCache::for_columns(&keys, &memory, &token)
        .unwrap()
        .unwrap();
    assert_eq!(
        memory.snapshot().reserved_bytes - prior,
        bytes::<Entry>(SLOTS).unwrap()
    );
    let first = cache.probe(0).unwrap().unwrap();
    assert_eq!(
        first.group(),
        None,
        "sampling has not proved a RowIndex group"
    );
    cache.insert(first, 17);
    assert_eq!(cache.probe(511).unwrap().unwrap().group(), Some(17));
    let collision = cache.probe(512).unwrap().unwrap();
    assert_eq!(
        bucket(first.exact.unwrap()),
        bucket(collision.exact.unwrap())
    );
    assert_eq!((first.slot + 1) % SLOTS, collision.slot);
    assert_ne!(first.exact, collision.exact);
    assert_eq!(collision.group(), None);
    cache.insert(collision, 29);
    assert_eq!(cache.probe(512).unwrap().unwrap().group(), Some(29));
    assert_eq!(cache.probe(513).unwrap().unwrap().group(), Some(17));
    drop(cache);
    assert_eq!(memory.snapshot().reserved_bytes, prior);
    let fresh = KeyLookupCache::for_columns(&keys, &memory, &token)
        .unwrap()
        .unwrap();
    assert_eq!(fresh.probe(0).unwrap().unwrap().group(), None);
    assert!(fresh.probe(1024).is_err());
    drop(fresh);
    drop(keys);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn neighboring_probe_wraps_at_the_last_slot_and_checks_a_third_collision() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let collisions = (0..=u16::MAX)
        .filter(|&number| bucket([u128::from(number), 0]) == SLOTS - 1)
        .take(3)
        .collect::<Vec<_>>();
    assert_eq!(collisions.len(), 3);
    let source = PrimitiveArray::from_iter((0..1024).map(|row| {
        collisions[match row {
            0..=511 => 0,
            512 => 1,
            _ => 2,
        }]
    }))
    .into_array();
    let bound = keys(&[source], &memory);
    let before = memory.snapshot().reserved_bytes;
    let mut cache = Cache::from_views(KeyView::Direct(&bound[0]), None, &memory, &token)
        .unwrap()
        .unwrap();
    let first = cache.probe(0).unwrap().unwrap();
    assert_eq!((first.slot, first.group()), (SLOTS - 1, None));
    cache.insert(first, 73);
    let second = cache.probe(512).unwrap().unwrap();
    assert_eq!((second.slot, second.group()), (0, None));
    cache.insert(second, 79);
    let third = cache.probe(513).unwrap().unwrap();
    assert_eq!((third.slot, third.group()), (0, None));
    assert_eq!(cache.probe(512).unwrap().unwrap().group(), Some(79));
    cache.insert(third, 83);
    assert_eq!(cache.probe(512).unwrap().unwrap().group(), None);
    assert_eq!(cache.probe(1).unwrap().unwrap().group(), Some(73));
    assert_eq!(cache.probe(1023).unwrap().unwrap().group(), Some(83));
    assert_eq!(
        memory.snapshot().reserved_bytes - before,
        bytes::<Entry>(SLOTS).unwrap()
    );
    drop(cache);
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_i64_matched_and_source_operands_keep_original_coordinates() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    use crate::local_primitives::native_relational_matches::{IntegerKey, Operand};

    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let mut segments = SegmentedKeys::try_with_capacity(&memory, 2)
        .unwrap()
        .unwrap();
    let direct = keys(
        &[PrimitiveArray::from_option_iter([Some(3_i64), None, Some(-7)]).into_array()],
        &memory,
    )
    .pop()
    .unwrap();
    segments.push(0, direct).unwrap();
    let constant = keys(&[PrimitiveArray::from_iter([9_i64]).into_array()], &memory)
        .pop()
        .unwrap();
    segments.push_constant(3, 3, constant).unwrap();

    let selected = [5, 1, 3, 2, 0, 3];
    let matched = KeyView::Matched {
        segments: &segments,
        positions: &selected,
    };
    assert!(
        IntegerKey::from_view(matched, selected.len())
            .unwrap()
            .is_none()
    );
    let selected_operand = Operand::new(matched, selected.len()).unwrap();
    let selected_values = (0..selected.len())
        .map(|row| selected_operand.value(row))
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        selected_values,
        [Some(9), None, Some(9), Some(-7), Some(3), Some(9)]
    );

    let source_operand = Operand::source(&segments, 6).unwrap().unwrap();
    let source_values = (0..6)
        .map(|row| source_operand.value(row))
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        source_values,
        [Some(3), None, Some(-7), Some(9), Some(9), Some(9)]
    );
    drop((selected_operand, source_operand));
    drop(segments);
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let mut control = SegmentedKeys::try_with_capacity(&memory, 1)
        .unwrap()
        .unwrap();
    let i32_owner = keys(&[PrimitiveArray::from_iter([9_i32]).into_array()], &memory)
        .pop()
        .unwrap();
    control.push(0, i32_owner).unwrap();
    assert!(!control.signed_i64());
    assert!(Operand::source(&control, 1).unwrap().is_none());
    drop(control);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_nullable_view_preserves_null_extension_repetition_and_bounds() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    use crate::local_primitives::{
        native_relational_batch::SourceRow, native_relational_matches::Operand,
    };

    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let mut segments = SegmentedKeys::try_with_capacity(&memory, 2)
        .unwrap()
        .unwrap();
    let nullable = keys(
        &[PrimitiveArray::from_option_iter([Some(-5_i64), None]).into_array()],
        &memory,
    )
    .pop()
    .unwrap();
    segments.push(0, nullable).unwrap();
    let constant = keys(&[PrimitiveArray::from_iter([9_i64]).into_array()], &memory)
        .pop()
        .unwrap();
    segments.push_constant(2, 4, constant).unwrap();

    let positions = [
        SourceRow::new(None).unwrap(),
        SourceRow::new(Some(1)).unwrap(),
        SourceRow::new(Some(2)).unwrap(),
        SourceRow::new(Some(5)).unwrap(),
        SourceRow::new(Some(0)).unwrap(),
        SourceRow::new(Some(3)).unwrap(),
        SourceRow::new(Some(6)).unwrap(),
    ];
    let view = KeyView::Nullable {
        segments: &segments,
        positions: &positions,
    };
    let operand = Operand::new(view, positions.len()).unwrap();
    let actual = (0..6)
        .map(|row| operand.value(row))
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(actual, [None, None, Some(9), Some(9), Some(-5), Some(9)]);
    assert!(operand.value(6).is_err());
    drop(operand);
    drop(segments);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn neighboring_probe_retains_both_sides_of_repeating_matched_pairs() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let mut values = (0..=u16::MAX).map(|i| format!("tag-{i:05}"));
    let mut first = vec![None; SLOTS];
    let pair = values
        .find_map(|value| {
            let tag = BinaryView::new_inlined(value.as_bytes()).as_u128();
            let slot = bucket([17, tag]);
            first[slot]
                .replace(value.clone())
                .map(|earlier| [earlier, value])
        })
        .unwrap();
    let mut bound = keys(
        &[
            VarBinViewArray::from_iter_str([pair[0].as_str()]).into_array(),
            VarBinViewArray::from_iter_str([pair[1].as_str()]).into_array(),
            PrimitiveArray::from_iter(std::iter::repeat_n(17_i64, 4096)).into_array(),
        ],
        &memory,
    );
    let left = bound.pop().unwrap();
    let mut segments = SegmentedKeys::try_with_capacity(&memory, 2)
        .unwrap()
        .unwrap();
    for (start, column) in bound.into_iter().enumerate() {
        column.validate_at(0).unwrap();
        segments.push(start, column).unwrap();
    }
    let visits = (0..4096).map(|n| n % 2).collect::<Vec<_>>();
    let right = KeyView::Matched {
        segments: &segments,
        positions: &visits,
    };
    let mut cache =
        KeyLookupCache::for_validated_matches(KeyView::Direct(&left), Some(right), &memory, &token)
            .unwrap()
            .unwrap();
    let mut exact = 0;
    for (row, &ordinal) in visits.iter().enumerate() {
        let probe = cache.probe(row).unwrap().unwrap();
        if let Some(group) = probe.group() {
            assert_eq!(group, ordinal);
        } else {
            exact += 1;
            cache.insert(probe, ordinal);
        }
    }
    assert_eq!(exact, 2);
    drop(cache);
    drop((segments, left));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn neighboring_probe_resolves_repeated_integer_text_domains_without_false_hits() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let labels = (0..8).map(|i| format!("region-{i}")).collect::<Vec<_>>();
    let group = |row: usize| (row * 37 + 3) % 80;
    let visits = (0..2048).map(|row| group(row) % 8).collect::<Vec<_>>();
    let mut bound = keys(
        &[
            VarBinViewArray::from_iter_str(labels.iter().map(String::as_str)).into_array(),
            PrimitiveArray::from_iter(
                (0..visits.len()).map(|row| i64::try_from(group(row) / 8).unwrap()),
            )
            .into_array(),
        ],
        &memory,
    );
    let left = bound.pop().unwrap();
    let right = bound.pop().unwrap();
    let mut segments = SegmentedKeys::try_with_capacity(&memory, 1)
        .unwrap()
        .unwrap();
    for row in 0..labels.len() {
        right.validate_at(row).unwrap();
    }
    segments.push(0, right).unwrap();
    let view = KeyView::Matched {
        segments: &segments,
        positions: &visits,
    };
    let mut cache = Cache::from_views(KeyView::Direct(&left), Some(view), &memory, &token)
        .unwrap()
        .unwrap();
    let KeyLookupCache::Inline(inline) = &cache else {
        panic!("mixed text keys must retain inline identities")
    };
    let mut occupancy = [0_usize; SLOTS];
    for row in 0..80 {
        occupancy[bucket(inline.identity(row).unwrap().unwrap())] += 1;
    }
    let mut misses = 0;
    for row in 0..visits.len() {
        let probe = cache.probe(row).unwrap().unwrap();
        if let Some(index) = probe.group() {
            assert_eq!(index, group(row));
        } else {
            misses += 1;
            cache.insert(probe, group(row));
        }
    }
    // Bucket positions can change across targets. When every collision
    // has a free neighbor only the first visit to each pair may miss.
    if occupancy
        .iter()
        .enumerate()
        .all(|(i, &count)| count < 2 || (count == 2 && occupancy[(i + 1) % SLOTS] == 0))
    {
        assert_eq!(misses, 80);
    }
    assert!((80..visits.len()).contains(&misses));
    drop(cache);
    drop((segments, left));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn inline_cache_masks_padding_and_distinguishes_empty_null_and_binary_lengths() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    for dtype in [
        DType::Utf8(Nullability::NonNullable),
        DType::Binary(Nullability::NonNullable),
    ] {
        for value in [
            b"".as_slice(),
            b"a",
            b"a\0",
            b"abcdefghijk",
            b"abcdefghijkl",
        ] {
            let raw = BinaryView::new_inlined(value).as_u128();
            let bits = 32 + value.len() * 8;
            let padding = if bits == 128 { 0 } else { u128::MAX << bits };
            let views = Buffer::from_iter(
                (0..512).map(|row| BinaryView::from(raw | if row % 2 == 0 { 0 } else { padding })),
            );
            let source = VarBinViewArray::try_new(
                views,
                Vec::new().into(),
                dtype.clone(),
                Validity::NonNullable,
                &mut execution,
            )
            .unwrap()
            .into_array();
            let bound = keys(&[source], &memory);
            assert_eq!(identity(&bound[0], 0).unwrap(), Some(raw));
            assert_eq!(identity(&bound[0], 1).unwrap(), Some(raw));
            let mut cache =
                KeyLookupCache::for_columns(&bound, &memory, &CancellationToken::default())
                    .unwrap()
                    .unwrap();
            let first = cache.probe(0).unwrap().unwrap();
            cache.insert(first, 3);
            assert_eq!(cache.probe(1).unwrap().unwrap().group(), Some(3));
        }
    }
    let array = VarBinViewArray::from_iter_nullable_str([
        None,
        Some(""),
        Some("\0"),
        Some("\0\0"),
        Some("é"),
        Some("abcdefghijkl"),
        Some("abcdefghijklm"),
    ])
    .into_array();
    let bound = keys(&[array], &memory);
    let values = (0..6)
        .map(|row| identity(&bound[0], row).unwrap().unwrap())
        .collect::<Vec<_>>();
    for (index, value) in values.iter().enumerate() {
        assert!(!values[..index].contains(value));
    }
    assert_eq!(identity(&bound[0], 6).unwrap(), None);
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn paired_dictionaries_reuse_only_exact_visits_and_charge_the_product() {
    let pool = LiveMemoryPool::new(2 << 20).unwrap();
    let token = CancellationToken::default();
    let make = |width: u8, divisor: u16| {
        let codes =
            PrimitiveArray::from_iter((0..2048_u16).map(|n| (n / divisor) % u16::from(width)))
                .into_array();
        let values = VarBinViewArray::from_iter_str(
            (0..width).map(|i| format!("a long dictionary label {i}")),
        )
        .into_array();
        DictArray::try_new(codes, values).unwrap().into_array()
    };
    let columns = keys(&[make(15, 1), make(31, 15)], &pool);
    let before = pool.snapshot().reserved_bytes;
    let needed = bytes::<usize>(512).unwrap();
    {
        let pressure = pool
            .reserve(pool.snapshot().limit_bytes - before - 16 * needed + 1)
            .unwrap();
        assert!(
            KeyLookupCache::for_columns(&columns, &pool, &token)
                .unwrap()
                .is_none()
        );
        drop(pressure);
        let mut cache = KeyLookupCache::for_columns(&columns, &pool, &token)
            .unwrap()
            .unwrap();
        assert!(matches!(cache, KeyLookupCache::Directory(_)));
        assert_eq!(pool.snapshot().reserved_bytes - before, needed);
        for row in 0..2048 {
            let probe = cache.probe(row).unwrap().unwrap();
            if row < 15 * 31 {
                assert!(probe.group().is_none());
                cache.insert(probe, row);
            } else {
                assert_eq!(probe.group(), Some(row % (15 * 31)));
            }
        }
        assert!(cache.probe(2048).is_err());
    }
    assert_eq!(pool.snapshot().reserved_bytes, before);
    let too_large = keys(&[make(15, 1), make(32, 15)], &pool);
    assert!(
        KeyLookupCache::for_columns(&too_large, &pool, &token)
            .unwrap()
            .is_none()
    );
    token.cancel();
    assert!(KeyLookupCache::for_columns(&columns, &pool, &token).is_err());
    drop((columns, too_large));
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn boolean_directory_borrows_unaligned_bits_and_separates_null_from_false() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    for offset in 0..8 {
        let make = |row: usize| [None, Some(false), Some(true)][row % 3];
        let array = BoolArray::from_iter((0..1032).map(make))
            .into_array()
            .slice(offset..offset + 1024)
            .unwrap();
        let bound = keys(&[array], &memory);
        let initial = memory.snapshot().reserved_bytes;
        let mut cache = KeyLookupCache::for_columns(&bound, &memory, &token)
            .unwrap()
            .unwrap();
        assert_eq!(
            memory.snapshot().reserved_bytes - initial,
            bytes::<usize>(8).unwrap()
        );
        for row in 0..1024 {
            let value = make(row + offset);
            let code = value.map_or(0, |bit| 1 + usize::from(bit));
            let probe = cache.probe(row).unwrap().unwrap();
            assert!(probe.exact.is_none());
            assert_eq!(probe.slot, code);
            if row < 3 {
                assert_eq!(probe.group(), None);
                cache.insert(probe, 10 + code);
            } else {
                assert_eq!(probe.group(), Some(10 + code));
            }
            assert_eq!(
                cache.probe_with_nulls(row, false).unwrap().is_some(),
                value.is_some()
            );
        }
        assert!(cache.probe(1024).is_err());
        drop(cache);
        assert_eq!(memory.snapshot().reserved_bytes, initial);
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn boolean_directory_tuple_slots_follow_key_order_and_all_null_domains() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let left = BoolArray::from_iter((0..1024).map(|i| [None, Some(false), Some(true)][i % 3]))
        .into_array();
    let right =
        BoolArray::from_iter((0..1024).map(|i| [None, Some(false), Some(true)][(i / 3) % 3]))
            .into_array();
    let bound = keys(&[left, right], &memory);
    let missing = KeyColumn::Null(1024);
    for (fields, expected) in [
        (vec![&bound[0], &bound[1]], 9),
        (vec![&bound[0], &missing], 3),
        (vec![&missing, &bound[0]], 3),
        (vec![&missing], 1),
    ] {
        let before = memory.snapshot().reserved_bytes;
        let mut cache = KeyLookupCache::for_columns(fields, &memory, &token)
            .unwrap()
            .unwrap();
        for row in 0..1024 {
            let probe = cache.probe(row).unwrap().unwrap();
            assert!(probe.exact.is_none());
            if row < expected {
                assert_eq!(probe.group(), None);
                cache.insert(probe, row);
            } else {
                assert_eq!(probe.group(), Some(row % expected));
            }
        }
        assert!(cache.probe(1024).is_err());
        drop(cache);
        assert_eq!(memory.snapshot().reserved_bytes, before);
    }
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn boolean_directory_spends_only_admitted_credit_and_drops_prior_bindings() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let source = BoolArray::from_iter((0..512).map(|i| i % 2 == 0)).into_array();
    let bound = keys(std::slice::from_ref(&source), &memory);
    let before = memory.snapshot().reserved_bytes;
    let hold = memory
        .reserve(memory.snapshot().limit_bytes - before - 64)
        .unwrap();
    assert!(
        KeyLookupCache::for_columns(&bound, &memory, &token)
            .unwrap()
            .is_none()
    );
    drop(hold);
    assert_eq!(memory.snapshot().reserved_bytes, before);
    for reversal in [false, true] {
        let mut cache = KeyLookupCache::for_columns(&bound, &memory, &token)
            .unwrap()
            .unwrap();
        for row in 0..2 {
            let probe = cache.probe(row).unwrap().unwrap();
            assert_eq!(probe.group(), None);
            cache.insert(probe, row ^ usize::from(reversal));
        }
        assert_eq!(
            cache.probe(17).unwrap().unwrap().group(),
            Some(usize::from(!reversal))
        );
    }
    let small = keys(&[source.slice(0..63).unwrap()], &memory);
    assert!(
        KeyLookupCache::for_columns(&small, &memory, &token)
            .unwrap()
            .is_none()
    );
    drop(small);
    token.cancel();
    assert!(KeyLookupCache::for_columns(&bound, &memory, &token).is_err());
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn key_directory_pairs_retain_nulls_and_both_integer_extremes_under_one_credit() {
    // The first 256 pairs are all distinct. Bounded domains still prove
    // that there can be at most 512 different pairs in the whole batch.
    let left = PrimitiveArray::from_option_iter((0..2048_i64).map(|i| {
        let code = i % 16;
        (code != 0).then(|| i64::MIN + (code - 1))
    }))
    .into_array();
    let right = PrimitiveArray::from_option_iter((0..2048_u64).map(|i| {
        let code = (i / 16) % 32;
        (code != 0).then(|| u64::MAX - (code - 1))
    }))
    .into_array();
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let bound = keys(&[left, right], &memory);
    let before = memory.snapshot().reserved_bytes;
    let required = bytes::<usize>(512).unwrap();
    let pressure = memory
        .reserve(memory.snapshot().limit_bytes - before - 16 * required + 1)
        .unwrap();
    assert!(
        KeyLookupCache::for_columns(&bound, &memory, &token)
            .unwrap()
            .is_none()
    );
    drop(pressure);
    let mut cache = KeyLookupCache::for_columns(&bound, &memory, &token)
        .unwrap()
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes - before, required);
    for row in 0..2048 {
        let probe = cache.probe(row).unwrap().unwrap();
        assert!(probe.exact.is_none());
        if row < 512 {
            assert_eq!(probe.group(), None);
            cache.insert(probe, row);
        } else {
            assert_eq!(probe.group(), Some(row % 512));
        }
    }
    assert!(cache.probe(2048).is_err());
    drop(cache);
    assert_eq!(memory.snapshot().reserved_bytes, before);
    token.cancel();
    assert!(KeyLookupCache::for_columns(&bound, &memory, &token).is_err());
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn key_directory_pairs_decline_late_extremes_and_products_over_the_bound() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    for late in [16_i64, i64::MAX] {
        let bound = keys(
            &[
                PrimitiveArray::from_iter((0..2048_i64).map(|row| row % 30)).into_array(),
                PrimitiveArray::from_iter(
                    (0..2048_i64).map(|row| if row == 2047 { late } else { 0 }),
                )
                .into_array(),
            ],
            &memory,
        );
        // 31 * 18 slots exceeds the cap even when both sides fit alone.
        let mut cache = KeyLookupCache::for_columns(&bound, &memory, &token)
            .unwrap()
            .unwrap();
        let first = cache.probe(7).unwrap().unwrap();
        assert!(first.exact.is_some());
        cache.insert(first, 23);
        assert_eq!(cache.probe(37).unwrap().unwrap().group(), Some(23));
        assert_eq!(cache.probe(2047).unwrap().unwrap().group(), None);
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn nullable_cache_missing_positions_equal_stored_nulls_and_only_nulls() {
    use crate::local_primitives::{
        native_relational_batch::SourceRow, native_relational_keys::SegmentedKeys,
    };
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let positions = (0..1024)
        .map(|i| SourceRow::new([None, Some(0), Some(1), Some(2)][i % 4]).unwrap())
        .collect::<Vec<_>>();
    let array = PrimitiveArray::from_iter((0..1024).map(|_| 7_i32)).into_array();
    let constant = keys(&[array], &memory).pop().unwrap();
    let columns = keys(
        &[
            PrimitiveArray::from_option_iter([Some(0_i64), None, Some(-1)]).into_array(),
            PrimitiveArray::from_option_iter([Some(0_u64), None, Some(u64::MAX)]).into_array(),
            BoolArray::from_iter([Some(false), None, Some(true)]).into_array(),
            VarBinViewArray::from_iter_nullable_str([Some(""), None, Some("\0")]).into_array(),
            VarBinViewArray::from_iter_nullable_bin([Some(&b""[..]), None, Some(&b"\x00"[..])])
                .into_array(),
        ],
        &memory,
    );
    for key in columns {
        let mut segments = SegmentedKeys::try_with_capacity(&memory, 1)
            .unwrap()
            .unwrap();
        segments.push(0, key).unwrap();
        let view = KeyView::Nullable {
            segments: &segments,
            positions: &positions,
        };
        let fixed = KeyView::Direct(&constant);
        let before = memory.snapshot().reserved_bytes;
        for (first, second) in [(view, None), (view, Some(fixed)), (fixed, Some(view))] {
            let mut cache = KeyLookupCache::for_validated_matches(first, second, &memory, &token)
                .unwrap()
                .unwrap();
            let absent = cache.probe(0).unwrap().unwrap();
            cache.insert(absent, 17);
            assert_eq!(cache.probe(1).unwrap().unwrap().group(), None);
            assert_eq!(cache.probe(2).unwrap().unwrap().group(), Some(17));
            assert_eq!(cache.probe(3).unwrap().unwrap().group(), None);
            let zero = cache.probe(1).unwrap().unwrap();
            cache.insert(zero, 24);
            assert_eq!(cache.probe(5).unwrap().unwrap().group(), Some(24));
            // Bucket collisions can evict a group but never change its identity.
            assert_ne!(cache.probe(4).unwrap().unwrap().group(), Some(24));
        }
        assert_eq!(memory.snapshot().reserved_bytes, before);
    }
    drop(constant);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn sampled_integer_range_too_wide_for_a_null_slot_keeps_exact_identities() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let positions: Vec<usize> = (0..1024).map(|i| i % 2).collect();
    for values in [[1_u64, u64::MAX], [0_u64, u64::MAX]] {
        let mut segments = SegmentedKeys::try_with_capacity(&memory, 1)
            .unwrap()
            .unwrap();
        let owner = keys(&[PrimitiveArray::from_iter(values).into_array()], &memory)
            .pop()
            .unwrap();
        segments.push(0, owner).unwrap();
        let view = KeyView::Matched {
            segments: &segments,
            positions: &positions,
        };
        let mut cache = KeyLookupCache::for_validated_matches(view, None, &memory, &token)
            .unwrap()
            .unwrap();
        assert!(matches!(&cache, KeyLookupCache::Inline(_)));
        for (row, &group) in positions.iter().enumerate() {
            let p = cache.probe(row).unwrap().unwrap();
            if let Some(found) = p.group() {
                assert_eq!(found, group);
            } else {
                cache.insert(p, group);
            }
        }
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn sampled_integer_offsets_are_guarded_on_both_edges_and_release_the_sample() {
    use crate::local_primitives::native_relational_keys::SegmentedKeys;
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let mut segments = SegmentedKeys::try_with_capacity(&memory, 2)
        .unwrap()
        .unwrap();
    let arrays = [
        PrimitiveArray::from_option_iter([None, Some(-4_i64), Some(-2)]).into_array(),
        PrimitiveArray::from_option_iter([Some(-5_i64), Some(-1), Some(-3)]).into_array(),
    ];
    for (i, column) in keys(&arrays, &memory).into_iter().enumerate() {
        segments.push(i * 3, column).unwrap();
    }
    for all_missing in [false, true] {
        let mut positions: Vec<_> = (0..1024)
            .map(|i| if all_missing { 0 } else { i % 3 })
            .collect();
        positions[SAMPLE_ROWS..SAMPLE_ROWS + 6].copy_from_slice(&[3, 4, 5, 1, 0, 6]);
        let view = KeyView::Matched {
            segments: &segments,
            positions: &positions,
        };
        let before = memory.snapshot().reserved_bytes;
        let build = || KeyLookupCache::for_validated_matches(view, None, &memory, &token);
        let pressure = memory
            .reserve(memory.snapshot().limit_bytes - before - bytes::<Entry>(SLOTS).unwrap())
            .unwrap();
        assert!(build().unwrap().is_none());
        drop(pressure);
        let mut cache = build().unwrap().unwrap();
        assert!(matches!(&cache, KeyLookupCache::Directory(_)));
        assert_eq!(
            memory.snapshot().reserved_bytes - before,
            bytes::<usize>(8).unwrap()
        );
        assert!(cache.probe_with_nulls(0, false).unwrap().is_none());
        let absent = cache.probe(0).unwrap().unwrap();
        assert_eq!(absent.group(), None);
        cache.insert(absent, 0);
        // min - 1 cannot use the NULL slot. max + 1 cannot move to
        // the next coordinate. A hole inside the span is an unused slot.
        assert!(cache.probe(SAMPLE_ROWS).unwrap().is_none());
        assert!(cache.probe(SAMPLE_ROWS + 1).unwrap().is_none());
        for offset in [2, 3] {
            let p = cache.probe(SAMPLE_ROWS + offset).unwrap();
            assert_eq!(p.is_none(), all_missing);
            assert!(p.is_none_or(|p| p.group().is_none()));
        }
        assert_eq!(
            cache.probe(SAMPLE_ROWS + 4).unwrap().unwrap().group(),
            Some(0)
        );
        assert!(cache.probe(SAMPLE_ROWS + 5).is_err());
        drop(cache);
        assert_eq!(memory.snapshot().reserved_bytes, before);
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(KeyLookupCache::for_validated_matches(view, None, &memory, &cancelled).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, before);
    }
    drop(segments);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn nullable_cache_first_absence_cannot_admit_a_floating_domain() {
    use crate::local_primitives::{
        native_relational_batch::SourceRow, native_relational_keys::SegmentedKeys,
    };
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let mut segments = SegmentedKeys::try_with_capacity(&memory, 1)
        .unwrap()
        .unwrap();
    let values = keys(
        &[PrimitiveArray::from_iter([1.25_f64]).into_array()],
        &memory,
    );
    segments
        .push(0, values.into_iter().next().unwrap())
        .unwrap();
    let before = memory.snapshot().reserved_bytes;
    for first_present in [1, SAMPLE_ROWS, 1023] {
        let mut positions = vec![SourceRow::default(); 1024];
        positions[first_present] = SourceRow::new(Some(0)).unwrap();
        let view = KeyView::Nullable {
            segments: &segments,
            positions: &positions,
        };
        assert!(
            KeyLookupCache::for_validated_matches(view, None, &memory, &token)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(memory.snapshot().reserved_bytes, before);
}

#[test]
fn bound_identity_preserves_sign_and_width_without_observing_missing_values() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    macro_rules! check {
        ($($ty:ty),+) => { $(
            let source = PrimitiveArray::from_iter([1 as $ty, <$ty>::MIN, 0, <$ty>::MAX, 1]).into_array().slice(1..5).unwrap();
            let bound = keys(&[source], &memory);
            let reader = Input::bind(KeyView::Direct(&bound[0]));
            assert!(matches!(reader, Input::Integers(_)));
            for row in 0..4 {
                assert_eq!(reader.at(row).unwrap(), identity(&bound[0], row).unwrap());
            }
            assert_eq!(reader.at(4).unwrap_err().to_string(), identity(&bound[0],4).unwrap_err().to_string());
            let nullable = PrimitiveArray::from_option_iter([Some(<$ty>::MIN),None,Some(<$ty>::MAX)]).into_array();
            let nullable = keys(&[nullable],&memory);
            let reader = Input::bind(KeyView::Direct(&nullable[0]));
            assert!(matches!(reader,Input::Other(_)));
            assert_eq!(reader.at(1).unwrap(),Some(NULL));
        )+ };
    }
    check!(u8, u16, u32, u64, i8, i16, i32, i64);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bound_identity_borrows_sliced_views_and_preserves_long_values_as_misses() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let input = VarBinViewArray::from_iter_nullable_str([
        Some("ignored"),
        Some(""),
        None,
        Some("abcdefghijkl"),
        Some("abcdefghijklm"),
        Some("ß"),
        Some("\0"),
    ])
    .into_array()
    .slice(1..7)
    .unwrap();
    let bound = keys(&[input], &memory);
    let reader = Input::bind(KeyView::Direct(&bound[0]));
    let Input::Views(values, _) = &reader else {
        panic!("direct variable inputs must borrow their views")
    };
    let KeyColumn::Variable(column) = &bound[0] else {
        unreachable!()
    };
    assert_eq!(
        values.as_ptr(),
        column.values.views().unwrap().views().as_ptr()
    );
    for row in 0..6 {
        assert_eq!(reader.at(row).unwrap(), identity(&bound[0], row).unwrap());
    }
    assert_eq!(reader.at(0).unwrap(), Some(0));
    assert_eq!(reader.at(1).unwrap(), Some(NULL));
    assert_eq!(reader.at(3).unwrap(), None);
    assert!(reader.at(6).is_err());
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bound_identity_sample_never_seeds_the_pair_and_the_second_key_still_matters() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let numbers =
        PrimitiveArray::from_iter((0..8192).map(|i| if i == 8191 { i64::MIN } else { -1 }))
            .into_array();
    let text = VarBinViewArray::from_iter_str((0..8192).map(|i| match i {
        8190 => "a different key",
        8189 => "β",
        _ => "a",
    }))
    .into_array();
    let bound = keys(&[numbers, text], &memory);
    let prior = memory.snapshot().reserved_bytes;
    for swap in [false, true] {
        let order = if swap {
            [&bound[1], &bound[0]]
        } else {
            [&bound[0], &bound[1]]
        };
        let mut cache = KeyLookupCache::for_columns(order, &memory, &CancellationToken::default())
            .unwrap()
            .unwrap();
        assert!(matches!(&cache, KeyLookupCache::Inline(_)));
        let first = cache.probe(0).unwrap().unwrap();
        assert_eq!(first.group(), None);
        cache.insert(first, 17);
        assert_eq!(cache.probe(8188).unwrap().unwrap().group(), Some(17));
        assert_eq!(cache.probe(8189).unwrap().unwrap().group(), None);
        assert!(cache.probe(8190).unwrap().is_none());
        assert_eq!(cache.probe(8191).unwrap().unwrap().group(), None);
        drop(cache);
        assert_eq!(memory.snapshot().reserved_bytes, prior);
    }
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn inline_cache_integer_boolean_and_null_identities_are_exact() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    macro_rules! check {
        ($($ty:ty),+) => { $(
            let source = PrimitiveArray::from_option_iter([
                Some(<$ty>::MIN), Some(<$ty>::MAX), None, Some(0), Some(<$ty>::MAX),
            ]).into_array();
            let bound = keys(&[source], &memory);
            let values = (0..5).map(|row| identity(&bound[0], row).unwrap().unwrap()).collect::<Vec<_>>();
            for left in 0..5 {
                for right in 0..5 {
                    assert_eq!(values[left] == values[right], bound[0].cell(left).unwrap() == bound[0].cell(right).unwrap());
                }
            }
        )+ };
    }
    check!(u8, u16, u32, u64, i8, i16, i32, i64);
    let bound = keys(
        &[BoolArray::from_iter([Some(false), None, Some(true), Some(false)]).into_array()],
        &memory,
    );
    assert_eq!(
        (0..4)
            .map(|row| identity(&bound[0], row).unwrap())
            .collect::<Vec<_>>(),
        vec![Some(0), Some(NULL), Some(1), Some(0)]
    );
    assert_eq!(identity(&KeyColumn::Null(1), 0).unwrap(), Some(NULL));
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn inline_cache_declines_unsupported_sparse_tiny_and_pressure_domains() {
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let repeated = VarBinViewArray::from_iter_str(std::iter::repeat_n("short", 512)).into_array();
    let nested = StructArray::try_new(
        FieldNames::from(["child"]),
        vec![repeated.clone()],
        512,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_iter(std::iter::repeat_n(0u8, 512)).into_array(),
        VarBinViewArray::from_iter_str(["short"]).into_array(),
    )
    .unwrap()
    .into_array();
    let cases = [
        vec![VarBinViewArray::from_iter_str((0..512).map(|row| format!("key-{row}"))).into_array()],
        vec![repeated.slice(0..511).unwrap()],
        vec![
            VarBinViewArray::from_iter_str(std::iter::repeat_n("more-than-twelve-bytes", 512))
                .into_array(),
        ],
        vec![
            PrimitiveArray::from_iter(std::iter::repeat_n(1.0_f64, 512)).into_array(),
            repeated.clone(),
        ],
        vec![nested, repeated.clone()],
        vec![dictionary, repeated.clone()],
        vec![repeated.clone(), repeated.clone(), repeated.clone()],
    ];
    for arrays in cases {
        let bound = keys(&arrays, &memory);
        let before = memory.snapshot().reserved_bytes;
        assert!(
            KeyLookupCache::for_columns(&bound, &memory, &token)
                .unwrap()
                .is_none()
        );
        assert_eq!(memory.snapshot().reserved_bytes, before);
    }
    let bound = keys(&[repeated], &memory);
    let prior = memory.snapshot().reserved_bytes;
    let required = bytes::<Entry>(SLOTS).unwrap();
    let pressure = memory
        .reserve(memory.snapshot().limit_bytes - prior - required * 16 + 1)
        .unwrap();
    assert!(
        KeyLookupCache::for_columns(&bound, &memory, &token)
            .unwrap()
            .is_none()
    );
    drop(pressure);
    assert_eq!(memory.snapshot().reserved_bytes, prior);
    token.cancel();
    assert!(KeyLookupCache::for_columns(&bound, &memory, &token).is_err());
    assert_eq!(memory.snapshot().reserved_bytes, prior);
    drop(bound);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
