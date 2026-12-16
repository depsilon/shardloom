//! Cross-check active window ordinals and resident value ranks independently.
use super::*;
use std::collections::BTreeSet;

fn validate<const COUNTED: bool>(arena: &RankIndex<COUNTED>, root: Root) -> (u64, u8) {
    let Some(index) = root else {
        return (0, 0);
    };
    let node = &arena.nodes.values[index];
    let (left, lh) = validate(arena, node.left);
    let (right, rh) = validate(arena, node.right);
    assert!(node.frequency > 0);
    if !COUNTED {
        assert_eq!(node.frequency, 1);
    }
    assert_eq!(node.count, left + right + u64::from(node.frequency));
    assert_eq!(node.height, lh.max(rh) + 1);
    assert!(lh.abs_diff(rh) <= 1);
    (node.count, node.height)
}

#[test]
fn exact_quantile_index_matches_sorted_reference_and_reuses_departed_slots() {
    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let cancellation = CancellationToken::default();
    let mut arena = Arena::new(&memory).unwrap();
    let mut root = None;
    let mut expected = BTreeSet::new();
    for ordinal in 0..8192usize {
        let value = u64::try_from((ordinal * 541) % 127).unwrap();
        root = arena
            .insert(
                root,
                Cell::NonnegativeInteger(value),
                ordinal,
                &cancellation,
            )
            .unwrap();
        expected.insert((value, ordinal));
        if ordinal >= 96 {
            let departed = ordinal - 96;
            let value = u64::try_from((departed * 541) % 127).unwrap();
            root = arena
                .remove(
                    root,
                    &Cell::NonnegativeInteger(value),
                    departed,
                    &cancellation,
                )
                .unwrap();
            assert!(expected.remove(&(value, departed)));
        }
        validate(&arena, root);
        for (rank, &(value, ordinal)) in expected.iter().enumerate() {
            let (actual, observed) = arena
                .select(root, u64::try_from(rank).unwrap(), &cancellation)
                .unwrap();
            assert_eq!(actual, &Cell::NonnegativeInteger(value));
            assert_eq!(observed, ordinal);
        }
    }
    assert!(arena.nodes.values.len() <= 97);
    for (value, ordinal) in expected {
        root = arena
            .remove(
                root,
                &Cell::NonnegativeInteger(value),
                ordinal,
                &cancellation,
            )
            .unwrap();
        validate(&arena, root);
    }
    assert_eq!(root, None);
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn exact_quantile_index_denies_growth_and_cancel_without_losing_existing_ranks() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let cancellation = CancellationToken::default();
    let mut arena = Arena::new(&memory).unwrap();
    let mut root = None;
    let mut count = 0;
    while let Ok(next) = arena.insert(
        root,
        Cell::NonnegativeInteger(count),
        usize::try_from(count).unwrap(),
        &cancellation,
    ) {
        root = next;
        count += 1;
    }
    assert!(count > 0 && count < 128);
    assert_eq!(arena.count(root), count);
    validate(&arena, root);
    for rank in 0..count {
        assert_eq!(
            arena.select(root, rank, &cancellation).unwrap().0,
            &Cell::NonnegativeInteger(rank)
        );
    }
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(
        arena
            .insert(root, Cell::NonnegativeInteger(0), 999, &cancelled)
            .is_err()
    );
    assert!(
        arena
            .remove(root, &Cell::NonnegativeInteger(0), 0, &cancelled)
            .is_err()
    );
    assert!(arena.select(root, 0, &cancelled).is_err());
    assert_eq!(arena.count(root), count);
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_collection_index_matches_native_comparator_order_and_reuses_departed_slots() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancellation = CancellationToken::default();
    let mut arena = Arena::new(&memory).unwrap();
    let mut root = None;
    let key = |row: usize| std::cmp::Reverse((row * 541) % 127);
    let compare = |left, right| Ok(key(left).cmp(&key(right)));
    let mut expected = BTreeSet::new();
    for ordinal in 0..4096 {
        if ordinal >= 64 {
            let departed = ordinal - 64;
            root = arena
                .remove_by(root, departed, &cancellation, compare)
                .unwrap();
            assert!(expected.remove(&(key(departed), departed)));
        }
        root = arena
            .insert_by(root, ordinal, &cancellation, compare)
            .unwrap();
        expected.insert((key(ordinal), ordinal));
        validate(&arena, root);
        let mut actual = Vec::new();
        arena
            .visit(root, &cancellation, &mut |row| {
                actual.push(row);
                Ok(())
            })
            .unwrap();
        assert_eq!(
            actual,
            expected.iter().map(|(_, row)| *row).collect::<Vec<_>>()
        );
    }
    assert_eq!(arena.nodes.values.len(), 64);
    let count = arena.count(root);
    let fail = |_, _| Err(failed("injected native comparator failure"));
    assert!(arena.insert_by(root, 9999, &cancellation, fail).is_err());
    assert!(arena.remove_by(root, 4095, &cancellation, fail).is_err());
    assert_eq!(arena.count(root), count);
    validate(&arena, root);
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(
        arena
            .visit(root, &cancelled, &mut |_| unreachable!())
            .is_err()
    );
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn exact_quantile_frequencies_preserve_every_grouped_rank_under_a_small_grant() {
    use shardloom_core::FloatPolicy;
    use vortex::array::dtype::DecimalDType;
    // Interleaved groups share the arena. Exact duplicates within a group
    // must fit without charging one node per observation.
    let memory = LiveMemoryPool::new(128 << 10).unwrap();
    let cancel = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let mut roots = [None; 9];
    let mut references: [Vec<i64>; 9] = std::array::from_fn(|_| Vec::new());
    let cell = |group: usize, n: i64| match group % 3 {
        0 if n < 0 => Cell::NegativeInteger(n),
        0 => Cell::NonnegativeInteger(n.cast_unsigned()),
        1 => Cell::NonnegativeInteger(u64::MAX - u64::try_from(26 - n).unwrap()),
        _ => Cell::Decimal(i128::from(n) * 1001, DecimalDType::new(12, 3)),
    };
    for i in 0..65_537_usize {
        let group = i % roots.len();
        let value = i64::try_from((i * 17 + i / 197) % 53).unwrap() - 26;
        roots[group] = arena
            .insert_with_policy(
                roots[group],
                cell(group, value),
                i,
                &cancel,
                FloatPolicy::Strict,
            )
            .unwrap();
        references[group].push(value);
    }
    assert_eq!(arena.nodes.values.len(), 9 * 53);
    for (group, values) in references.iter_mut().enumerate() {
        let root = roots[group];
        assert_eq!(validate(&arena, root).0, values.len() as u64);
        values.sort_unstable();
        for (rank, value) in values.iter().enumerate() {
            assert_eq!(
                arena.select_value(root, rank as u64, &cancel).unwrap(),
                &cell(group, *value)
            );
        }
        assert!(
            arena
                .select_value(root, values.len() as u64, &cancel)
                .is_err()
        );
    }
    let existing = memory.snapshot().reserved_bytes;
    let pressure = memory
        .reserve(memory.snapshot().limit_bytes - existing)
        .unwrap();
    let root = roots[0];
    let old = arena.count(root);
    assert_eq!(
        arena
            .insert_with_policy(root, cell(0, -26), 65_537, &cancel, FloatPolicy::Strict)
            .unwrap(),
        root
    );
    assert_eq!(validate(&arena, root).0, old + 1);
    cancel.cancel();
    assert!(
        arena
            .insert_with_policy(root, cell(0, -26), 65_538, &cancel, FloatPolicy::Strict)
            .is_err()
    );
    assert!(arena.select_value(root, 0, &cancel).is_err());
    assert_eq!(validate(&arena, root).0, old + 1);
    drop(pressure);
    assert_eq!(memory.snapshot().reserved_bytes, existing);
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn exact_quantile_frequencies_keep_float_bits_and_reject_invalid_observations() {
    use shardloom_core::FloatPolicy;
    use vortex::array::dtype::DecimalDType;
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancel = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    // NaN payloads and signed zeros compare equal within each pair. Their
    // discrete representatives must still follow input order.
    let nan_a = 0x7ff8_0000_0000_0001_u64;
    let nan_b = 0xfff8_0000_0000_0002_u64;
    let zeros = [(-0.0f64).to_bits(), 0.0f64.to_bits()];
    let mut root = None;
    for (i, bits) in [nan_a, zeros[0], nan_b, zeros[1], zeros[0]]
        .into_iter()
        .enumerate()
    {
        root = arena
            .insert_with_policy(root, Cell::Float(bits), i, &cancel, FloatPolicy::Extended)
            .unwrap();
    }
    assert_eq!(arena.nodes.values.len(), 5);
    for (rank, bits) in [zeros[0], zeros[1], zeros[0], nan_a, nan_b]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            arena.select_value(root, rank as u64, &cancel).unwrap(),
            &Cell::Float(bits)
        );
    }
    for invalid in [
        Cell::Null,
        Cell::Float(nan_a),
        Cell::Decimal(100, DecimalDType::new(2, 0)),
    ] {
        assert!(
            arena
                .insert_with_policy(root, invalid, 6, &cancel, FloatPolicy::Strict)
                .is_err()
        );
        assert_eq!(validate(&arena, root).0, 5);
    }
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn exact_quantile_frequency_saturation_splits_the_run_and_preserves_the_rank_boundary() {
    use shardloom_core::FloatPolicy;
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancel = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let mut root = arena
        .insert_with_policy(
            None,
            Cell::NonnegativeInteger(7),
            0,
            &cancel,
            FloatPolicy::Strict,
        )
        .unwrap();
    let first = root.unwrap();
    // Reach the physical boundary without constructing billions of rows.
    let n = u64::from(u32::MAX);
    arena.nodes.values[first].frequency = u32::MAX;
    arena.nodes.values[first].count = n;
    for (ordinal, value) in [7, 2, 9, 7, 7].into_iter().enumerate() {
        root = arena
            .insert_with_policy(
                root,
                Cell::NonnegativeInteger(value),
                ordinal + 1,
                &cancel,
                FloatPolicy::Strict,
            )
            .unwrap();
    }
    assert_eq!(arena.nodes.values.len(), 4);
    assert_eq!(validate(&arena, root).0, n + 5);
    for (rank, value) in [(0, 2), (1, 7), (n, 7), (n + 1, 7), (n + 3, 7), (n + 4, 9)] {
        assert_eq!(
            arena.select_value(root, rank, &cancel).unwrap(),
            &Cell::NonnegativeInteger(value)
        );
    }
    arena.nodes.values[root.unwrap()].count = u64::MAX;
    let err = arena
        .insert_with_policy(
            root,
            Cell::NonnegativeInteger(7),
            6,
            &cancel,
            FloatPolicy::Strict,
        )
        .unwrap_err();
    assert!(err.to_string().contains("count overflow"));
    assert_eq!(arena.nodes.values.len(), 4);
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
