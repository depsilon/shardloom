//! Exercise the same directory, collision and publication rules for both
//! kinds of retained entry. The width follows the entry bound, not row IDs.
use super::*;
use crate::local_primitives::native_relational_index::{JoinKeys, RowIndex};
use shardloom_exec::compute_pool::CancellationToken;

fn hash(row: usize) -> u64 {
    (row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)
}

#[test]
fn compact_index_widens_only_when_the_next_entry_domain_needs_it() {
    assert_eq!(Buckets::capacity_for(32_768).unwrap(), 1 << 16);
    assert_eq!(Buckets::capacity_for(32_769).unwrap(), 1 << 17);
    assert!(Buckets::capacity_for(usize::MAX / 2).is_err());
    assert!(Buckets::capacity_for(usize::MAX).is_err());
    assert_eq!(Buckets::width(1 << 16), PType::U16);
    assert_eq!(Buckets::width(1 << 17), PType::U32);
    #[cfg(target_pointer_width = "64")]
    {
        assert_eq!(Buckets::width(1 << 32), PType::U32);
        assert_eq!(Buckets::width(1 << 33), PType::U64);
    }
    let memory = LiveMemoryPool::new(32 << 20).unwrap();
    let token = CancellationToken::default();
    let mut index = RowIndex::for_set(&memory).unwrap();
    let n = 32_768;
    for row in 0..n {
        assert_eq!(
            index
                .insert_unique(hash(row), row, &token, |_| Ok(false))
                .unwrap(),
            (row, true)
        );
    }
    assert_eq!(index.buckets.len(), 2 * n);
    assert_eq!(index.buckets.bytes(), 2 * n * size_of::<u16>());
    let controls = 2 * n + super::super::GROUP_BYTES - 1;
    assert_eq!(index.controls.as_ref().unwrap().values.len(), controls);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        (n * size_of::<u64>() + index.buckets.bytes() + controls) as u64
    );
    assert_eq!(index.links.values.capacity(), 0);
    // Leave one byte less than the new directory needs, with the old
    // entries, directory and control bytes still live and charged.
    index.entries.reserve_one().unwrap();
    let before = index.buckets.snapshot();
    let state = memory.snapshot();
    let new_bytes = (4 * n * size_of::<u32>()) as u64;
    let hold = memory
        .reserve(state.limit_bytes - state.reserved_bytes - (new_bytes - 1))
        .unwrap();
    let probe = index
        .prepare_insert(hash(n), &token, |_| Ok(false))
        .unwrap();
    assert!(
        probe
            .insert_unique(n, |_| panic!("failed growth published an entry"))
            .is_err()
    );
    assert_eq!(index.unique_rows(), n);
    assert_eq!(index.buckets.snapshot(), before);
    assert!(index.find(hash(n), &token, |_| Ok(true)).unwrap().is_none());
    drop(hold);
    assert_eq!(memory.snapshot().reserved_bytes, state.reserved_bytes);
    assert_eq!(
        index
            .insert_unique(hash(n), n, &token, |_| Ok(false))
            .unwrap(),
        (n, true)
    );
    assert_eq!(index.buckets.bytes() as u64, new_bytes);
    assert_eq!(index.representative_rows().len(), n + 1);
    index.seal_join(JoinKeys::Membership(None), &token).unwrap();
    for row in 0..=n {
        assert_eq!(index.entry_hash(row), Some(hash(row)));
        assert_eq!(
            index.find(hash(row), &token, |old| Ok(old == row)).unwrap(),
            Some(row)
        );
        assert!(index.rows(row).unwrap().eq([row]));
    }
    assert!(
        index
            .insert_unique(hash(n + 1), n + 1, &token, |_| Ok(false))
            .is_err()
    );
    drop(index);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn compact_index_checks_ordinal_and_exact_equality_before_publication() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let mut index = RowIndex::for_set(&memory).unwrap();
    let fail = index.prepare_insert(7, &token, |_| Ok(false)).unwrap();
    assert!(
        fail.insert_unique(1, |_| panic!("unproved ordinal was published"))
            .is_err()
    );
    assert!(index.find(7, &token, |_| Ok(true)).unwrap().is_none());
    for row in 0..137 {
        assert_eq!(
            index.insert_unique(7, row, &token, |_| Ok(false)).unwrap(),
            (row, true)
        );
    }
    // One probe through colliding hashes must return the original entry.
    for row in (0..137).rev() {
        assert_eq!(
            index
                .insert_unique(7, 137, &token, |old| Ok(old == row))
                .unwrap(),
            (row, false)
        );
    }
    assert!(index.insert(7, 137, &token, |_| Ok(true)).is_err());
    assert!(!index.has_duplicates());
    let seed = index.buckets.snapshot();
    let failed = index.prepare_insert(7, &token, |_| Ok(false)).unwrap();
    assert!(failed.insert_unique(137, |_| Err(super::failed())).is_err());
    assert_eq!(index.buckets.snapshot(), seed);
    assert_eq!(index.unique_rows(), 137);
    assert_eq!(
        index.insert_unique(7, 137, &token, |_| Ok(false)).unwrap(),
        (137, true)
    );
    assert!(index.representative_rows().eq((0..138).map(|i| (i, i))));
    drop(index);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn compact_index_preserves_wide_and_out_of_order_join_rows() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let token = CancellationToken::default();
    let mut index = RowIndex::new(&memory).unwrap();
    let wide = usize::MAX - 1;
    for row in [wide, 0, 99, wide - 1] {
        assert_eq!(
            index
                .insert(17, row, &token, |prior| Ok(prior == wide))
                .unwrap(),
            0
        );
    }
    assert_eq!(index.buckets.bytes(), 16 * size_of::<u16>());
    assert!(index.rows(0).unwrap().eq([wide, 0, 99, wide - 1]));
    assert!(index.representative_rows().eq([(0, wide)]));
    drop(index);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
