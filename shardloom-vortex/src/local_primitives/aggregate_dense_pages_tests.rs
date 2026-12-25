use super::super::compound_count_partial::failed;
use super::*;

#[test]
fn optional_dense_state_declines_only_budget_denial() {
    let memory = LiveMemoryPool::new(8).unwrap();
    assert!(try_allocate::<u64>(2, &memory, failed).unwrap().is_none());
    assert_eq!(memory.snapshot().denied_reservations, 1);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let error = allocate::<u64>(2, &memory, failed).unwrap_err();
    assert_eq!(error, memory.reserve(16).unwrap_err());
    assert_eq!(
        error.to_diagnostic().code.as_str(),
        "SL_RESOURCE_BUDGET_EXCEEDED"
    );
    assert!(matches!(
        try_allocate::<u64>(usize::MAX, &memory, failed),
        Err(ShardLoomError::InvalidOperation(_))
    ));
    for error in [
        ShardLoomError::Cancelled("cancelled".into()),
        ShardLoomError::Timeout("deadline".into()),
        failed("poisoned allocation policy"),
    ] {
        assert_eq!(optional::<()>(Err(error.clone())).unwrap_err(), error);
    }
    let (values, lease) = try_allocate::<u64>(1, &memory, failed).unwrap().unwrap();
    assert_eq!(values.capacity(), 1);
    assert_eq!(memory.snapshot().reserved_bytes, 8);
    drop((values, lease));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn contiguous_binding_borrows_only_a_complete_single_page_without_new_credit() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let mut values = DensePages::new(&memory).unwrap();
    for len in [0, 1, 16, 17, 512, 1024, 1025, 2049] {
        while values.len() < len {
            values.reserve_one(&memory, failed).unwrap();
            values.push(values.len() as u64);
        }
        let before = memory.snapshot().reserved_bytes;
        let pressure = memory.reserve((1 << 20) - before).unwrap();
        let mut last = [u64::MAX; 3];
        let n = len.min(last.len());
        values.copy_into(len - n, &mut last[..n]);
        for (i, value) in last[..n].iter().enumerate() {
            assert_eq!(*value, (len - n + i) as u64);
        }
        let pointer = values.pages.first().map(|page| page.values.as_ptr());
        if let Some(slice) = values.single_page_mut() {
            assert!(len <= PAGE_ITEMS);
            assert_eq!(slice.len(), len);
            if len != 0 {
                assert_eq!(Some(slice.as_ptr()), pointer);
                slice[len - 1] += 7;
                assert_eq!(values[len - 1], (len - 1) as u64 + 7);
                values[len - 1] -= 7;
            }
        } else {
            assert!(len > PAGE_ITEMS);
        }
        assert_eq!(memory.snapshot().reserved_bytes, 1 << 20);
        assert_eq!(
            values.iter().copied().collect::<Vec<_>>(),
            (0..len as u64).collect::<Vec<_>>()
        );
        drop(pressure);
        assert_eq!(memory.snapshot().reserved_bytes, before);
    }
    values.release().unwrap();
    assert_eq!(values.single_page_mut().unwrap(), [0_u64; 0]);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dense_ordinals_survive_first_page_growth_and_multiple_pages() {
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let mut values = DensePages::new(&memory).unwrap();
    for i in 0..(PAGE_ITEMS * 3 + 17) {
        values.reserve_one(&memory, failed).unwrap();
        values.push(i as u64);
        assert_eq!(values[i], i as u64);
    }
    for i in 0..values.len() {
        assert_eq!(values[i], i as u64);
        values[i] += 7;
    }
    assert_eq!(
        values.iter().copied().collect::<Vec<_>>(),
        (7..(PAGE_ITEMS * 3 + 24) as u64).collect::<Vec<_>>()
    );
    let mut output = [0u64; PAGE_ITEMS + 15];
    values.copy_into(PAGE_ITEMS - 3, &mut output);
    for (row, value) in output.iter().enumerate() {
        assert_eq!(*value, (PAGE_ITEMS + 4 + row) as u64);
    }
    let charged = values.metadata.bytes()
        + values
            .pages
            .iter()
            .map(|p| (p.values.capacity() * size_of::<u64>()) as u64)
            .sum::<u64>();
    assert_eq!(memory.snapshot().reserved_bytes, charged);
    assert!(charged < 40_000);
    values.release().unwrap();
    assert_eq!(values.len(), 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dense_capacity_denials_preserve_payloads_and_release_every_owner() {
    // Empty metadata, first payload, first-page replacement, second page,
    // and outer page-directory replacement are distinct admission boundaries.
    for (len, remaining) in [(0, 0), (0, 80), (16, 0), (1024, 0), (2048, 0)] {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let mut values = DensePages::new(&memory).unwrap();
        for i in 0..len {
            values.reserve_one(&memory, failed).unwrap();
            values.push(i as u64);
        }
        let before = memory.snapshot().reserved_bytes;
        let held = memory.reserve((1 << 20) - before - remaining).unwrap();
        let error = values.reserve_one(&memory, failed).unwrap_err();
        assert!(matches!(error, ShardLoomError::MemoryReservationDenied(_)));
        assert!(error.to_string().contains("requested="));
        assert!(!values.try_reserve_one(&memory, failed).unwrap());
        assert_eq!(values.len(), len);
        assert_eq!(
            values.iter().copied().collect::<Vec<_>>(),
            (0..len as u64).collect::<Vec<_>>()
        );
        drop(held);
        values.reserve_one(&memory, failed).unwrap();
        values.push(len as u64);
        assert_eq!(values[len], len as u64);
        drop(values);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
