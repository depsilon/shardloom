//! Cross-check active window ordinals and resident value ranks independently.
use super::*;
use std::collections::BTreeSet;

trait VerifyWeight {
    fn verify_weight(&self, frequency: u64);
}

impl VerifyWeight for Cell {
    fn verify_weight(&self, frequency: u64) {
        assert_eq!(frequency, 1);
    }
}

impl VerifyWeight for frequencies::Entry {
    fn verify_weight(&self, frequency: u64) {
        match self {
            Self::Integers { counts, .. } => {
                let inline: u64 = counts.iter().copied().map(u64::from).sum();
                match counts.iter().filter(|&&n| n == u16::MAX).count() {
                    0 => assert_eq!(inline, frequency),
                    1 => assert!(inline <= frequency),
                    _ => panic!("multiple hot keys need full-width counts"),
                }
            }
            Self::Dense(blocks) => frequencies::dense::Block::verify(&blocks.values, frequency),
            Self::Wide(block) => {
                assert_eq!(block.values.len(), 1);
                assert_eq!(block.values[0].counts.iter().sum::<u64>(), frequency);
            }
            Self::Scalar(Cell::Float(_)) => assert_eq!(frequency, 1),
            Self::Scalar(value) => assert!(matches!(value, Cell::Decimal(..))),
        }
    }
}

fn validate<T: VerifyWeight>(arena: &RankIndex<T>, root: Root) -> (u64, u8) {
    let Some(index) = root else {
        return (0, 0);
    };
    let node = &arena.nodes.values[index];
    let (left, lh) = validate(arena, node.left);
    let (right, rh) = validate(arena, node.right);
    assert!(node.frequency > 0);
    node.value.verify_weight(node.frequency);
    assert_eq!(node.count, left + right + node.frequency);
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
                &Cell::NonnegativeInteger(value),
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
fn packed_rank_second_hot_key_admits_one_block_atomically() {
    use shardloom_core::FloatPolicy;
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancel = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let insert = |arena: &mut AggregateRanks, root, ordinal, n, token: &CancellationToken| {
        arena.insert_with_policy(
            root,
            &Cell::NonnegativeInteger(n),
            ordinal,
            token,
            FloatPolicy::Strict,
            &memory,
        )
    };
    let mut root = insert(&mut arena, None, 0, 4, &cancel).unwrap();
    let used = memory.snapshot().reserved_bytes;
    let pressure = memory
        .reserve(memory.snapshot().limit_bytes - used)
        .unwrap();
    let limit = usize::from(u16::MAX);
    let first = limit + 61;
    let next = first + limit - 1;
    for ordinal in 1..next {
        let key = if ordinal < first { 4 } else { 11 };
        root = insert(&mut arena, root, ordinal, key, &cancel).unwrap();
    }
    let blocked = CancellationToken::default();
    blocked.cancel();
    for token in [&blocked, &cancel] {
        assert!(insert(&mut arena, root, next, 11, token).is_err());
        assert_eq!(validate(&arena, root).0, next as u64);
        for rank in 0..next {
            let n = if rank < first { 4 } else { 11 };
            assert_eq!(
                arena.select_value(root, rank as u64, &cancel).unwrap(),
                Cell::NonnegativeInteger(n)
            );
        }
    }
    drop(pressure);
    assert_eq!(memory.snapshot().reserved_bytes, used);
    root = insert(&mut arena, root, next, 11, &cancel).unwrap();
    assert_eq!(
        memory.snapshot().reserved_bytes,
        used + size_of::<frequencies::WideBlock>() as u64
    );
    assert!(matches!(
        arena.nodes.values[root.unwrap()].value,
        frequencies::Entry::Wide(_)
    ));
    assert!(insert(&mut arena, root, next, 3, &cancel).is_err());
    for (i, n) in [11, 4, 3, 12].into_iter().enumerate() {
        root = insert(&mut arena, root, next + 1 + i, n, &cancel).unwrap();
    }
    assert_eq!(validate(&arena, root).0, next as u64 + 5);
    for rank in 0..next + 5 {
        let n = if rank == 0 {
            3
        } else if rank <= first + 1 {
            4
        } else if rank <= next + 3 {
            11
        } else {
            12
        };
        assert_eq!(
            arena.select_value(root, rank as u64, &cancel).unwrap(),
            Cell::NonnegativeInteger(n)
        );
    }
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn packed_rank_interleaved_integer_neighbours_share_only_their_own_ordered_node() {
    use shardloom_core::FloatPolicy;

    let memory = LiveMemoryPool::new(16 << 20).unwrap();
    let cancel = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let mut roots = [None; 5];
    let mut expected: [Vec<i128>; 5] = std::array::from_fn(|_| Vec::new());
    let cell = |value: i128| {
        if value < 0 {
            Cell::NegativeInteger(i64::try_from(value).unwrap())
        } else {
            Cell::NonnegativeInteger(u64::try_from(value).unwrap())
        }
    };
    let bases = [
        i128::from(i64::MIN),
        -512,
        0,
        1 << 54,
        i128::from(u64::MAX) - 511,
    ];
    for ordinal in 0..41_027usize {
        let group = ordinal % roots.len();
        let offset = (ordinal * 199) % 512;
        let value = bases[group] + i128::try_from(offset).unwrap();
        roots[group] = arena
            .insert_with_policy(
                roots[group],
                &cell(value),
                ordinal,
                &cancel,
                FloatPolicy::Strict,
                &memory,
            )
            .unwrap();
        expected[group].push(value);
    }
    for (root, mut values) in roots.into_iter().zip(expected) {
        assert_eq!(validate(&arena, root).0, values.len() as u64);
        values.sort_unstable();
        for (rank, value) in values.into_iter().enumerate() {
            assert_eq!(
                arena.select_value(root, rank as u64, &cancel).unwrap(),
                cell(value)
            );
        }
    }
    assert_eq!(arena.nodes.values.len(), 5 * 32);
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
        &Cell::NonnegativeInteger(count),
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
            .insert(root, &Cell::NonnegativeInteger(0), 999, &cancelled)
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
                &cell(group, value),
                i,
                &cancel,
                FloatPolicy::Strict,
                &memory,
            )
            .unwrap();
        references[group].push(value);
    }
    // Each integer domain spans four ordered groups of sixteen. Decimal
    // domains continue to count identical exact coefficients.
    assert_eq!(arena.nodes.values.len(), 6 * 4 + 3 * 53);
    for (group, values) in references.iter_mut().enumerate() {
        let root = roots[group];
        assert_eq!(validate(&arena, root).0, values.len() as u64);
        values.sort_unstable();
        for (rank, value) in values.iter().enumerate() {
            assert_eq!(
                arena.select_value(root, rank as u64, &cancel).unwrap(),
                cell(group, *value)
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
            .insert_with_policy(
                root,
                &cell(0, -26),
                65_537,
                &cancel,
                FloatPolicy::Strict,
                &memory
            )
            .unwrap(),
        root
    );
    assert_eq!(validate(&arena, root).0, old + 1);
    cancel.cancel();
    assert!(
        arena
            .insert_with_policy(
                root,
                &cell(0, -26),
                65_538,
                &cancel,
                FloatPolicy::Strict,
                &memory
            )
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
fn packed_rank_integer_runs_stay_inline_and_retry_after_a_denied_split() {
    use shardloom_core::FloatPolicy;
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancel = CancellationToken::default();
    assert!(size_of::<Node<frequencies::Entry>>() <= size_of::<Node<Cell>>());
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let mut root = None;
    for i in 0..8 {
        root = arena
            .insert_with_policy(
                root,
                &Cell::NonnegativeInteger(i * 16),
                usize::try_from(i).unwrap(),
                &cancel,
                FloatPolicy::Strict,
                &memory,
            )
            .unwrap();
    }
    let used = memory.snapshot().reserved_bytes;
    let hold = memory
        .reserve(memory.snapshot().limit_bytes - used)
        .unwrap();
    for (ordinal, value) in [1, 3, 2].into_iter().enumerate() {
        assert_eq!(
            arena
                .insert_with_policy(
                    root,
                    &Cell::NonnegativeInteger(value),
                    ordinal + 8,
                    &cancel,
                    FloatPolicy::Strict,
                    &memory
                )
                .unwrap(),
            root
        );
    }
    assert_eq!(validate(&arena, root).0, 11);
    for value in [Cell::NonnegativeInteger(128), Cell::Float(0.0f64.to_bits())] {
        assert!(
            arena
                .insert_with_policy(root, &value, 11, &cancel, FloatPolicy::Strict, &memory)
                .is_err()
        );
        assert_eq!(validate(&arena, root).0, 11);
    }
    drop(hold);
    assert_eq!(memory.snapshot().reserved_bytes, used);
    root = arena
        .insert_with_policy(
            root,
            &Cell::NonnegativeInteger(128),
            11,
            &cancel,
            FloatPolicy::Strict,
            &memory,
        )
        .unwrap();
    for (rank, n) in [0, 1, 2, 3, 16, 32, 48, 64, 80, 96, 112, 128]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            arena.select_value(root, rank as u64, &cancel).unwrap(),
            Cell::NonnegativeInteger(n)
        );
    }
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
            .insert_with_policy(
                root,
                &Cell::Float(bits),
                i,
                &cancel,
                FloatPolicy::Extended,
                &memory,
            )
            .unwrap();
    }
    assert_eq!(arena.nodes.values.len(), 5);
    for (rank, bits) in [zeros[0], zeros[1], zeros[0], nan_a, nan_b]
        .into_iter()
        .enumerate()
    {
        assert_eq!(
            arena.select_value(root, rank as u64, &cancel).unwrap(),
            Cell::Float(bits)
        );
    }
    for invalid in [
        Cell::Null,
        Cell::Float(nan_a),
        Cell::Decimal(100, DecimalDType::new(2, 0)),
    ] {
        assert!(
            arena
                .insert_with_policy(root, &invalid, 6, &cancel, FloatPolicy::Strict, &memory)
                .is_err()
        );
        assert_eq!(validate(&arena, root).0, 5);
    }
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn packed_rank_frequency_crosses_the_word_boundary_and_preserves_both_ranks() {
    use shardloom_core::FloatPolicy;
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancel = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let mut root = arena
        .insert_with_policy(
            None,
            &Cell::NonnegativeInteger(7),
            0,
            &cancel,
            FloatPolicy::Strict,
            &memory,
        )
        .unwrap();
    let first = root.unwrap();
    // Reach the physical boundary without constructing billions of rows.
    let n = u64::from(u32::MAX);
    let frequencies::Entry::Integers { counts, .. } = &mut arena.nodes.values[first].value else {
        panic!("integer frequency was not retained");
    };
    counts[7] = u16::MAX;
    arena.nodes.values[first].frequency = n;
    arena.nodes.values[first].count = n;
    for (ordinal, value) in [7, 2, 9, 7, 7].into_iter().enumerate() {
        root = arena
            .insert_with_policy(
                root,
                &Cell::NonnegativeInteger(value),
                ordinal + 1,
                &cancel,
                FloatPolicy::Strict,
                &memory,
            )
            .unwrap();
    }
    assert_eq!(arena.nodes.values.len(), 1);
    assert_eq!(validate(&arena, root).0, n + 5);
    for (rank, value) in [(0, 2), (1, 7), (n, 7), (n + 1, 7), (n + 3, 7), (n + 4, 9)] {
        assert_eq!(
            arena.select_value(root, rank, &cancel).unwrap(),
            Cell::NonnegativeInteger(value)
        );
    }
    arena.nodes.values[root.unwrap()].count = u64::MAX;
    let err = arena
        .insert_with_policy(
            root,
            &Cell::NonnegativeInteger(7),
            6,
            &cancel,
            FloatPolicy::Strict,
            &memory,
        )
        .unwrap_err();
    assert!(err.to_string().contains("count overflow"));
    assert_eq!(arena.nodes.values.len(), 1);
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
