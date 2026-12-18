use super::*;
use crate::local_primitives::native_order_statistic::AggregateRanks;
use shardloom_core::FloatPolicy;

fn cell(value: i128) -> Cell {
    if value < 0 {
        Cell::NegativeInteger(i64::try_from(value).unwrap())
    } else {
        Cell::NonnegativeInteger(u64::try_from(value).unwrap())
    }
}

fn add(
    arena: &mut AggregateRanks,
    root: Root,
    ordinal: usize,
    value: i128,
    cancel: &CancellationToken,
    memory: &LiveMemoryPool,
) -> Root {
    arena
        .insert_with_policy(
            root,
            &cell(value),
            ordinal,
            cancel,
            FloatPolicy::Strict,
            memory,
        )
        .unwrap()
}

#[test]
fn dense_quantile_preserves_all_adjacent_ranks_across_holes_tails_and_recycled_nodes() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let token = CancellationToken::default();
    let mut arena = AggregateRanks::new(&memory).unwrap();
    let mut roots = [None; 3];
    let mut wanted: [Vec<i128>; 3] = std::array::from_fn(|_| Vec::new());
    let minimum = i128::from(i64::MIN);
    let maximum = i128::from(u64::MAX);
    let bases = [minimum, -1024, maximum - 2047];
    let mut ordinal = 0;
    for row in 0..4096 {
        for (group, root) in roots.iter_mut().enumerate() {
            // Leave holes in the sample, then populate them and add remote
            // blocks in both directions, forcing rotations around the range.
            let value = if row < 512 {
                bases[group] + i128::from((row % 128) * 16 + row % 15)
            } else {
                match row % 19 {
                    0 => minimum + i128::from(row * 23),
                    1 => maximum - i128::from(row * 37),
                    2 => 0,
                    _ => bases[group] + i128::from((row * 67) % 2048),
                }
            };
            let value = if row < 512 && row % 8 == 3 {
                bases[group]
            } else {
                value
            };
            *root = add(&mut arena, *root, ordinal, value, &token, &memory);
            wanted[group].push(value);
            ordinal += 1;
        }
        if row == 512 {
            for root in roots.into_iter().flatten() {
                assert!(matches!(arena.nodes.values[root].value, Entry::Dense(_)));
            }
            assert!(arena.free.is_some());
        }
    }
    for (root, mut sorted) in roots.into_iter().zip(wanted) {
        sorted.sort_unstable();
        assert_eq!(arena.count(root), sorted.len() as u64);
        for (rank, pair) in sorted.windows(2).enumerate() {
            let rank = rank as u64;
            assert_eq!(
                arena.select_pair(root, rank, rank + 1, &token).unwrap(),
                (cell(pair[0]), cell(pair[1]))
            );
            assert_eq!(
                arena.select_pair(root, rank, rank, &token).unwrap(),
                (cell(pair[0]), cell(pair[0]))
            );
        }
        assert!(arena.select_pair(root, 1, 0, &token).is_err());
        assert!(
            arena
                .select_pair(root, 0, sorted.len() as u64, &token)
                .is_err()
        );
    }
    drop(arena);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dense_quantile_declines_sparse_or_tight_domains_and_preserves_cancellation() {
    for stride in [16_i128, 48, 50_000_000] {
        let memory = LiveMemoryPool::new(2 << 20).unwrap();
        let mut arena = AggregateRanks::new(&memory).unwrap();
        let token = CancellationToken::default();
        let mut root = None;
        for i in 0..512 {
            root = add(
                &mut arena,
                root,
                i,
                i128::try_from(i % 128).unwrap() * stride,
                &token,
                &memory,
            );
        }
        let before = memory.snapshot().reserved_bytes;
        let pressure = if stride == 16 {
            Some(
                memory
                    .reserve(memory.snapshot().limit_bytes - before)
                    .unwrap(),
            )
        } else {
            None
        };
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(
            arena
                .insert_with_policy(
                    root,
                    &cell(0),
                    512,
                    &cancelled,
                    FloatPolicy::Strict,
                    &memory
                )
                .is_err()
        );
        assert_eq!(arena.count(root), 512);
        root = add(&mut arena, root, 512, 0, &token, &memory);
        drop(pressure);
        assert_eq!(memory.snapshot().reserved_bytes, before);
        assert!(!matches!(
            arena.nodes.values[root.unwrap()].value,
            Entry::Dense(_)
        ));
        assert_eq!(
            arena.select_pair(root, 4, 5, &token).unwrap(),
            (cell(0), cell(stride))
        );
        assert!(arena.select_pair(root, 0, 1, &cancelled).is_err());
        drop(arena);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
