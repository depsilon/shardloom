use super::*;
use crate::resident_session::segment_reuse::{ScanSegmentReuse, SegmentReusePolicy};
use futures::FutureExt as _;
use vortex::buffer::Alignment;
use vortex::io::runtime::{BlockingRuntime as _, current::CurrentThreadRuntime};
use vortex::layout::segments::{SegmentFuture, SegmentSource};

#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
#[test]
fn delimited_discovery_grants_are_shared_and_retire_per_held_identity() {
    #[derive(Debug, Default)]
    struct Owner(AtomicBool);

    impl OptionalMemoryReclaimer for Owner {
        fn reclaim_optional_memory(&self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let memory = LiveMemoryPool::new(32 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let register = |file, owner: &Arc<Owner>, limit| {
        let endpoint: Arc<dyn OptionalMemoryReclaimer> = owner.clone();
        store.register_discovery(file, Arc::downgrade(&endpoint), limit)
    };
    let sources: Vec<_> = (0..9).map(|_| source()).collect();
    let owners: Vec<_> = (0..9).map(|_| Arc::new(Owner::default())).collect();
    let granted = register(&sources[0], &owners[0], 4096).unwrap();
    let first = granted.reserve(3072).unwrap();
    assert!(register(&sources[0], &owners[1], 4096).is_none());
    assert!(register(&sources[1], &owners[1], 2048).is_none());
    for i in 1..8 {
        let grant = register(&sources[i], &owners[i], 4096).unwrap();
        assert!(grant.owns_same_pool(&granted));
        assert!(grant.try_reserve(1025).unwrap().is_none());
    }
    assert!(register(&sources[8], &owners[8], 4096).is_none());
    // Even identical paths belong to independent held generations.
    store.invalidate_source(&sources[0], false);
    assert!(owners[0].0.load(Ordering::Acquire));
    assert!(owners[1..].iter().all(|p| !p.0.load(Ordering::Acquire)));
    drop(first);
    let grant = register(&sources[8], &owners[8], 2048).unwrap();
    assert_eq!(grant.snapshot().limit_bytes, 2048);
    store.reclaim_optional_memory();
    assert!(owners.iter().all(|p| p.0.load(Ordering::Acquire)));
    assert_eq!(granted.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_empty_call_drop_revokes_pending_copy_admission() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    let epoch = miss(&store, &source, 0, 1);
    // Operation 1 has admitted the table and its retained-copy capacity, but
    // has not published an entry. An unrelated metadata/empty serving call
    // may finish while that copy is outside the cache lock.
    let pending = store
        .reserve_copy(&source, SegmentId::from(0), 1, epoch, 1088)
        .unwrap()
        .unwrap();
    assert!(store.snapshot().table_reserved_bytes > 0);
    store.discard_uncompleted_operation(2);
    assert_eq!(store.snapshot().retained_entries, 0);
    assert_eq!(store.snapshot().table_reserved_bytes, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(store.snapshot().retained_capacity_bytes, 1088);
    let stale = store
        .retain(&source, SegmentId::from(0), 1, epoch, &input(1024))
        .unwrap();
    assert!(
        !stale.stored,
        "refunded table ownership must revoke every pending copy admission"
    );
    assert_eq!(stale.copied_bytes, 0);
    drop(pending);
    assert_eq!(store.snapshot().retained_capacity_bytes, 0);
    retain(&store, &source, 0, 3);
    store.complete_operation(3).unwrap();
    let current = store.snapshot();
    assert_eq!(current.retained_entries, 1);
    assert!(current.table_reserved_bytes > 0);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        current.table_reserved_bytes + current.retained_capacity_bytes
    );
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn source() -> Arc<SourceIdentity> {
    Arc::new(
        SourceIdentity::capture(&crate::test_vortex_fixture(
            "local_primitive_struct_five.vortex",
        ))
        .unwrap(),
    )
}

fn input(bytes: usize) -> BufferHandle {
    BufferHandle::new_host(ByteBuffer::copy_from_aligned(
        vec![37; bytes],
        Alignment::of::<u64>(),
    ))
}

fn miss(store: &Store, source: &Arc<SourceIdentity>, segment: u32, operation: u64) -> u64 {
    match store
        .lookup(source, SegmentId::from(segment), operation)
        .unwrap()
    {
        Lookup::Miss { epoch } => epoch,
        _ => panic!("expected a cold segment"),
    }
}

fn retain(store: &Store, source: &Arc<SourceIdentity>, segment: u32, operation: u64) {
    let epoch = miss(store, source, segment, operation);
    let outcome = store
        .retain(
            source,
            SegmentId::from(segment),
            operation,
            epoch,
            &input(1024),
        )
        .unwrap();
    assert!(outcome.stored);
    assert_eq!(outcome.copied_bytes, 1024);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn source_segment_cache_private_overflow_never_publishes_or_outlives_the_call() {
    let memory = LiveMemoryPool::new(32 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    let other = source();
    let overflow = u32::try_from(MAX_ENTRIES).unwrap();
    let count = MAX_ENTRIES + 1;
    store.admit_repeated(&owner, 0, count).unwrap();
    let directory = memory.snapshot().reserved_bytes;
    assert!(directory > 0);
    store.admit_repeated(&owner, 0, count).unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, directory);
    for id in 0..=overflow {
        retain(&store, &owner, id, 0);
    }
    let borrow = |id: u32| {
        let Lookup::Hit { buffer, cross_call } = store.lookup(&owner, id.into(), 0).unwrap() else {
            panic!("missing privately staged segment {id}");
        };
        assert!(!cross_call);
        assert_eq!(buffer.as_slice(), &[37; 1024]);
        buffer
    };
    drop(borrow(0));
    let held = borrow(overflow);
    // Neither path equivalence nor a second call may cross the publication barrier.
    store.admit_repeated(&other, 0, count).unwrap();
    store.admit_repeated(&owner, 1, count).unwrap();
    for id in [0, overflow] {
        miss(&store, &owner, id, 1);
        miss(&store, &other, id, 0);
    }
    store.discard_uncompleted_operation(1);
    drop(borrow(overflow));
    assert_eq!(store.snapshot().retained_entries, MAX_ENTRIES as u64);
    store.complete_operation(0).unwrap();
    assert!(matches!(
        store.lookup(&owner, 0.into(), 2).unwrap(),
        Lookup::Hit {
            cross_call: true,
            ..
        }
    ));
    miss(&store, &owner, overflow, 2);
    store.invalidate_source(&owner, true);
    assert_eq!(store.snapshot().table_reserved_bytes, 0);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        store.snapshot().retained_capacity_bytes
    );
    assert!(memory.snapshot().reserved_bytes >= 1024);
    assert_eq!(held.as_slice(), &[37; 1024]);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn source_segment_cache_denies_unfunded_staging_and_reclaims_private_capacity() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    for invalid in [0, usize::MAX, 131_072] {
        store.admit_repeated(&owner, 1, invalid).unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    let mandatory = memory.reserve((8 << 20) - 4096).unwrap();
    store.admit_repeated(&owner, 1, 256).unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, mandatory.bytes());
    drop(mandatory);
    for operation in 1..=3 {
        store.admit_repeated(&owner, operation, 256).unwrap();
        for id in 0..200 {
            retain(&store, &owner, id, operation);
        }
        let before = store.snapshot();
        assert_eq!(before.retained_entries, MAX_ENTRIES as u64);
        assert!(before.retained_capacity_bytes <= before.retention_limit_bytes);
        let old = miss(&store, &owner, 225, operation);
        match operation {
            1 => drop(memory.reserve(8 << 20).unwrap()),
            2 => store.invalidate_source(&owner, true),
            _ => store.discard_uncompleted_operation(operation),
        }
        let stale = store
            .retain(&owner, 225.into(), operation, old, &input(1024))
            .unwrap();
        assert!(!stale.stored && stale.copied_bytes == 0);
        miss(&store, &owner, 199, operation);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn source_segment_cache_requires_completed_call_and_exact_prepared_owner() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    retain(&store, &source, 0, 1);
    miss(&store, &source, 0, 1);
    miss(&store, &source, 0, 2);
    store.complete_operation(1).unwrap();
    miss(&store, &source, 0, 1);
    let independent = self::source();
    miss(&store, &independent, 0, 2);
    let Lookup::Hit { buffer, cross_call } = store.lookup(&source, SegmentId::from(0), 2).unwrap()
    else {
        panic!("completed call must supply the held generation");
    };
    assert!(cross_call);
    assert_eq!(buffer.as_slice(), &[37; 1024]);
    assert_eq!(buffer.alignment(), Alignment::of::<u64>());
    assert!(buffer.alignment().is_ptr_aligned(buffer.as_ptr()));
    store.invalidate_source(&source, true);
    assert_eq!(store.snapshot().retained_entries, 0);
    assert_eq!(store.snapshot().invalidations, 1);
    assert!(
        memory.snapshot().reserved_bytes > 0,
        "held hit keeps full capacity credit"
    );
    drop(buffer);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_scan_requires_exact_recent_hit_not_matching_contents() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    let id = SegmentId::from(0);
    let scan = ScanHits::new(&store, &owner, 2);
    retain(&store, &owner, 0, 1);
    let capacity = store.snapshot().retained_capacity_bytes;
    let candidate = store.lock().unwrap().entries[0].buffer.clone();
    let share = |hits: &ScanHits, id, buffer: &ByteBuffer, bytes, pool: &LiveMemoryPool| {
        hits.whole_buffer(id, buffer, bytes, pool).unwrap()
    };
    assert!(share(&scan, id, &candidate, capacity, &memory).is_none());
    store.complete_operation(1).unwrap();
    // A prior entry alone is insufficient until this operation has hit it.
    assert!(share(&scan, id, &candidate, capacity, &memory).is_none());
    let Lookup::Hit { buffer, .. } = store.lookup(&owner, id, 2).unwrap() else {
        panic!()
    };
    let shared = share(&scan, id, &buffer, capacity, &memory).unwrap();
    assert_eq!(shared.as_ptr(), buffer.as_ptr());
    assert_eq!(shared.alignment(), buffer.alignment());
    assert!(share(&scan, id, &buffer.slice(0..512), capacity, &memory).is_none());
    assert!(share(&scan, id, &buffer.slice(512..1024), capacity, &memory).is_none());
    assert!(share(&scan, id, input(1024).as_host(), capacity, &memory).is_none());
    assert!(share(&scan, id, &buffer, capacity - 1, &memory).is_none());
    assert!(share(&scan, 1.into(), &buffer, capacity, &memory).is_none());
    let other = source();
    for scope in [
        ScanHits::new(&store, &other, 2),
        ScanHits::new(&store, &owner, 1),
        ScanHits::new(&store, &owner, 3),
    ] {
        assert!(share(&scope, id, &buffer, capacity, &memory).is_none());
    }
    let different = LiveMemoryPool::new(8 << 20).unwrap();
    assert!(share(&scan, id, &buffer, capacity, &different).is_none());
    store.invalidate_source(&owner, true);
    assert!(share(&scan, id, &buffer, capacity, &memory).is_none());
    drop((shared, buffer, candidate));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn optional_read_ahead_cannot_evict_the_generation_it_would_borrow() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    retain(&store, &owner, 0, 1);
    let before = store.snapshot();
    let remaining = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
    let held = memory.reserve(remaining).unwrap();
    let cache = ScanSegmentReuse::try_new(
        Arc::new(ReturnedSegment(ByteBuffer::from(vec![99; 1024]))),
        memory.clone(),
        SegmentReusePolicy::default(),
        Some(ScanHits::new(&store, &owner, 1)),
        || Ok(()),
    )
    .unwrap();
    assert!(cache.is_none());
    assert_eq!(store.snapshot(), before);
    drop((held, owner, store));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn staged_sort_segment_only_serves_its_own_operation_and_whole_allocation() {
    let runtime = CurrentThreadRuntime::new();
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    let other = source();
    let id = SegmentId::from(0);
    let scope = ScanHits::new(&store, &owner, 7);
    retain(&store, &owner, 0, 7);
    let original = scope.staged_segment(id, &memory).unwrap().unwrap();
    // Ordinary lookups never expose a pending call, including its own.
    miss(&store, &owner, 0, 7);
    miss(&store, &owner, 0, 8);
    for wrong in [
        ScanHits::new(&store, &owner, 8),
        ScanHits::new(&store, &other, 7),
    ] {
        assert!(wrong.staged_segment(id, &memory).unwrap().is_none());
    }
    let separate = LiveMemoryPool::new(8 << 20).unwrap();
    assert!(scope.staged_segment(id, &separate).unwrap().is_none());
    assert!(scope.staged_segment(1.into(), &memory).unwrap().is_none());
    let capacity = store.snapshot().retained_capacity_bytes;
    for wrong in [original.slice(0..512), input(1024).unwrap_host()] {
        assert!(
            scope
                .whole_buffer(id, &wrong, capacity, &memory)
                .unwrap()
                .is_none()
        );
    }

    let scan = ScanSegmentReuse::try_new(
        Arc::new(ReturnedSegment(ByteBuffer::from(vec![99; 1024]))),
        memory.clone(),
        SegmentReusePolicy::default(),
        Some(scope),
        || Ok(()),
    )
    .unwrap()
    .unwrap();
    let before = memory.snapshot().reserved_bytes;
    runtime
        .block_on(scan.prefetch(std::iter::once(id)))
        .unwrap();
    let result = runtime.block_on(scan.request(id)).unwrap();
    assert_eq!(result.as_host().as_ptr(), original.as_ptr());
    assert_eq!(memory.snapshot().reserved_bytes, before);
    let counts = scan.snapshot().unwrap().counters;
    assert_eq!(counts.shared_session_bytes, 1024);
    assert_eq!(counts.copied_bytes, 0);
    assert_eq!(counts.downstream_requests, 0);
    let held = result.as_host().slice(8..9);
    drop((result, original));
    scan.close().unwrap();
    drop(scan);
    store.discard_uncompleted_operation(7);
    miss(&store, &owner, 0, 8);
    assert_eq!(store.snapshot().retained_entries, 0);
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    assert_eq!(held.as_slice(), &[37]);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

struct ReturnedSegment(ByteBuffer);
impl SegmentSource for ReturnedSegment {
    fn request(&self, _id: SegmentId) -> SegmentFuture {
        futures::future::ready(Ok(BufferHandle::new_host(self.0.clone()))).boxed()
    }
}

fn admitted_scan(
    store: &Arc<Store>,
    owner: &Arc<SourceIdentity>,
    buffer: ByteBuffer,
    limit: u64,
    validate: impl Fn() -> VortexResult<()> + Send + Sync + 'static,
) -> ScanSegmentReuse {
    ScanSegmentReuse::try_new(
        Arc::new(ReturnedSegment(buffer)),
        store.memory.clone(),
        SegmentReusePolicy {
            max_retained_bytes: limit,
            max_segment_bytes: 1024,
            max_entries: 1,
        },
        Some(ScanHits::new(store, owner, 2)),
        validate,
    )
    .unwrap()
    .unwrap()
}

#[test]
fn source_segment_cache_whole_scan_hit_shares_one_charge_until_last_evicted_slice() {
    let runtime = CurrentThreadRuntime::new();
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    retain(&store, &owner, 0, 1);
    store.complete_operation(1).unwrap();
    let id = SegmentId::from(0);
    let Lookup::Hit { buffer, .. } = store.lookup(&owner, id, 2).unwrap() else {
        panic!()
    };
    let capacity = store.snapshot().retained_capacity_bytes;
    let original = buffer.as_ptr();
    let scan = admitted_scan(&store, &owner, buffer, capacity, || Ok(()));
    let before = memory.snapshot().reserved_bytes;
    let first = runtime.block_on(scan.request(id)).unwrap();
    let second = runtime.block_on(scan.request(id)).unwrap();
    assert_eq!(first.as_host().as_ptr(), original);
    assert_eq!(second.as_host().as_ptr(), original);
    assert_eq!(memory.snapshot().reserved_bytes, before);
    let snapshot = scan.snapshot().unwrap();
    assert_eq!(snapshot.counters.hits, 1);
    assert_eq!(snapshot.counters.shared_session_bytes, 1024);
    assert_eq!(snapshot.counters.copied_bytes, 0);
    assert_eq!(snapshot.retention.reserved_bytes, capacity);
    let held = first.as_host().slice(8..9);
    drop((first, second));
    store.reclaim_optional_memory();
    assert_eq!(store.snapshot().retained_entries, 0);
    assert_eq!(store.snapshot().retained_capacity_bytes, capacity);
    let closed = scan.close().unwrap();
    assert_eq!(closed.retained_entries, 0);
    assert_eq!(closed.retention.reserved_bytes, capacity);
    drop((scan, owner, store));
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    assert_eq!(held.as_slice(), &[37]);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_cancel_before_scan_publication_refunds_only_scan_credit() {
    use shardloom_exec::compute_pool::CancellationToken;
    use std::sync::atomic::AtomicUsize;
    let runtime = CurrentThreadRuntime::new();
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    retain(&store, &owner, 0, 1);
    store.complete_operation(1).unwrap();
    let id = SegmentId::from(0);
    let Lookup::Hit { buffer, .. } = store.lookup(&owner, id, 2).unwrap() else {
        panic!()
    };
    let capacity = store.snapshot().retained_capacity_bytes;
    let cancellation = CancellationToken::default();
    let calls = AtomicUsize::new(0);
    let scan = admitted_scan(&store, &owner, buffer, capacity, move || {
        // Validate admission, before and after the request, then immediately
        // before publishing the completed buffer to this scan's consumers.
        if calls.fetch_add(1, Ordering::SeqCst) == 3 {
            cancellation.cancel();
        }
        cancellation.check().map_err(|e| vortex_err!("{e}"))
    });
    let err = runtime.block_on(scan.request(id)).unwrap_err();
    assert!(err.to_string().contains("cancel"));
    let snapshot = scan.snapshot().unwrap();
    assert!(snapshot.closed);
    assert_eq!(snapshot.in_flight, 0);
    assert_eq!(snapshot.counters.shared_session_bytes, 1024);
    assert_eq!(snapshot.retained_entries, 0);
    assert_eq!(snapshot.retention.reserved_bytes, 0);
    assert_eq!(store.snapshot().retained_capacity_bytes, capacity);
    store.discard_uncompleted_operation(2);
    assert!(matches!(
        store.lookup(&owner, id, 3).unwrap(),
        Lookup::Hit { .. }
    ));
    drop((scan, store, owner));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_scan_bounds_are_independent_and_partial_views_copy() {
    let runtime = CurrentThreadRuntime::new();
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let owner = source();
    retain(&store, &owner, 0, 1);
    store.complete_operation(1).unwrap();
    let id = SegmentId::from(0);
    let Lookup::Hit { buffer, .. } = store.lookup(&owner, id, 2).unwrap() else {
        panic!()
    };
    let capacity = store.snapshot().retained_capacity_bytes;
    let denied = admitted_scan(&store, &owner, buffer.clone(), capacity - 1, || Ok(()));
    let served = runtime.block_on(denied.request(id)).unwrap();
    assert_eq!(served.as_host().as_ptr(), buffer.as_ptr());
    let snapshot = denied.close().unwrap();
    assert_eq!(snapshot.counters.pressure_bypasses, 1);
    assert_eq!(snapshot.counters.shared_session_bytes, 0);
    assert_eq!(snapshot.counters.copied_bytes, 0);
    assert_eq!(snapshot.retention.reserved_bytes, 0);
    drop((denied, served));
    let part = buffer.slice(256..512);
    let bounded = admitted_scan(&store, &owner, part.clone(), capacity, || Ok(()));
    let copy = runtime.block_on(bounded.request(id)).unwrap();
    assert_ne!(copy.as_host().as_ptr(), part.as_ptr());
    assert_eq!(copy.as_host().as_slice(), part.as_slice());
    let snapshot = bounded.close().unwrap();
    assert_eq!(snapshot.counters.shared_session_bytes, 0);
    assert_eq!(snapshot.counters.copied_bytes, 256);
    assert_eq!(
        snapshot.retention.reserved_bytes,
        allocation_capacity(part.len(), part.alignment()).unwrap()
    );
    drop((bounded, part, buffer, store, owner));
    assert_eq!(
        memory.snapshot().reserved_bytes,
        snapshot.retention.reserved_bytes
    );
    drop(copy);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_pressure_does_not_refund_held_slices_or_overcommit() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    retain(&store, &source, 0, 1);
    store.complete_operation(1).unwrap();
    let Lookup::Hit { buffer, .. } = store.lookup(&source, SegmentId::from(0), 2).unwrap() else {
        panic!()
    };
    let held = buffer.slice(0..1);
    drop(buffer);
    let capacity = store.snapshot().retained_capacity_bytes;
    assert!(capacity > 1024);
    assert!(memory.reserve(8 << 20).is_err());
    let snapshot = store.snapshot();
    assert_eq!(snapshot.retained_entries, 0);
    assert_eq!(snapshot.table_reserved_bytes, 0);
    assert_eq!(snapshot.retained_capacity_bytes, capacity);
    assert_eq!(snapshot.pressure_reclamations, 1);
    assert_eq!(memory.snapshot().reserved_bytes, capacity);
    let mandatory = memory.reserve((8 << 20) - capacity).unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 8 << 20);
    assert_eq!(held.as_slice(), &[37]);
    drop((mandatory, held));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_stale_copy_and_failed_call_cannot_publish() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    let epoch = miss(&store, &source, 0, 1);
    store.reclaim_optional_memory();
    let stale = store
        .retain(&source, SegmentId::from(0), 1, epoch, &input(1024))
        .unwrap();
    assert!(!stale.stored);
    assert_eq!(stale.copied_bytes, 0);
    retain(&store, &source, 0, 2);
    store.discard_uncompleted_operation(2);
    assert_eq!(store.snapshot().retained_entries, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    miss(&store, &source, 0, 3);
    retain(&store, &source, 0, 3);
    store.complete_operation(3).unwrap();
    store.discard_uncompleted_operation(3);
    assert_eq!(store.snapshot().retained_entries, 1);
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_bounds_entries_and_evicts_least_recent_segment() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    for id in 0..u32::try_from(MAX_ENTRIES).unwrap() {
        retain(&store, &source, id, 1);
    }
    store.complete_operation(1).unwrap();
    drop(store.lookup(&source, SegmentId::from(0), 2).unwrap());
    retain(&store, &source, u32::try_from(MAX_ENTRIES).unwrap(), 2);
    assert_eq!(store.snapshot().retained_entries, MAX_ENTRIES as u64);
    assert_eq!(store.snapshot().evictions, 1);
    miss(&store, &source, 1, 3);
    assert!(matches!(
        store.lookup(&source, SegmentId::from(0), 3).unwrap(),
        Lookup::Hit { .. }
    ));
    let snapshot = store.snapshot();
    assert!(snapshot.retained_capacity_bytes <= snapshot.retention_limit_bytes);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        snapshot.table_reserved_bytes + snapshot.retained_capacity_bytes
    );
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_concurrent_duplicate_completion_retains_one_copy() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    let epoch = miss(&store, &source, 0, 1);
    let barrier = Arc::new(std::sync::Barrier::new(5));
    let workers = (0..4)
        .map(|_| {
            let (store, source, barrier) = (store.clone(), source.clone(), barrier.clone());
            std::thread::spawn(move || {
                let input = input(1024);
                barrier.wait();
                store
                    .retain(&source, SegmentId::from(0), 1, epoch, &input)
                    .unwrap()
                    .stored
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let stored = workers
        .into_iter()
        .map(|worker| usize::from(worker.join().unwrap()))
        .sum::<usize>();
    assert_eq!(stored, 1);
    let snapshot = store.snapshot();
    assert_eq!(snapshot.retained_entries, 1);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        snapshot.table_reserved_bytes + snapshot.retained_capacity_bytes
    );
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_optional_admission_and_weak_registration_are_bounded() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let first = Store::new(&memory).unwrap();
    let second = Store::new(&memory).unwrap();
    let source = source();
    assert!(first.snapshot().enabled);
    assert!(!second.snapshot().enabled);
    assert!(matches!(
        second.lookup(&source, SegmentId::from(0), 1).unwrap(),
        Lookup::Disabled
    ));
    assert!(
        !second
            .retain(&source, SegmentId::from(0), 1, 0, &input(1024))
            .unwrap()
            .stored
    );
    let epoch = miss(&first, &source, 0, 1);
    let too_large = first
        .retain(
            &source,
            SegmentId::from(0),
            1,
            epoch,
            &input(MAX_SEGMENT_BYTES + 1),
        )
        .unwrap();
    assert!(!too_large.stored);
    let mandatory = memory.reserve((8 << 20) - 1024).unwrap();
    assert!(
        !first
            .retain(&source, SegmentId::from(0), 1, epoch, &input(1024))
            .unwrap()
            .stored
    );
    assert_eq!(memory.snapshot().reserved_bytes, mandatory.bytes());
    drop((mandatory, first));
    let replacement = Store::new(&memory).unwrap();
    assert!(replacement.snapshot().enabled);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_byte_limit_includes_evicted_buffers_held_by_callers() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    let payload = input(192 << 10);
    for id in 0..2_u32 {
        let epoch = miss(&store, &source, id, 1);
        assert!(
            store
                .retain(&source, id.into(), 1, epoch, &payload)
                .unwrap()
                .stored
        );
    }
    store.complete_operation(1).unwrap();
    let Lookup::Hit { buffer: first, .. } = store.lookup(&source, 0.into(), 2).unwrap() else {
        panic!()
    };
    let Lookup::Hit { buffer: second, .. } = store.lookup(&source, 1.into(), 2).unwrap() else {
        panic!()
    };
    let held_capacity = store.snapshot().retained_capacity_bytes;
    let epoch = miss(&store, &source, 2, 3);
    assert!(
        !store
            .retain(&source, 2.into(), 3, epoch, &payload)
            .unwrap()
            .stored
    );
    let snapshot = store.snapshot();
    assert_eq!(snapshot.retained_entries, 0);
    assert_eq!(snapshot.retained_capacity_bytes, held_capacity);
    assert!(snapshot.retained_capacity_bytes <= snapshot.retention_limit_bytes);
    drop((first, second));
    assert_eq!(store.snapshot().retained_capacity_bytes, 0);
    let epoch = miss(&store, &source, 2, 4);
    assert!(
        store
            .retain(&source, 2.into(), 4, epoch, &payload)
            .unwrap()
            .stored
    );
    drop(store);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_allocation_shrink_releases_optional_owners_even_when_they_fit() {
    let memory = LiveMemoryPool::configurable(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    retain(&store, &source, 0, 1);
    store.complete_operation(1).unwrap();
    assert!(memory.snapshot().reserved_bytes < 1 << 20);
    memory.set_limit_bytes(1 << 20).unwrap();
    assert_eq!(store.snapshot().retained_entries, 0);
    assert_eq!(store.snapshot().retention_limit_bytes, 1 << 16);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn source_segment_cache_larger_scans_preserve_a_reusable_bounded_prefix() {
    for (segment_bytes, segments, admitted) in [(1024, 140_u32, 128), (192 << 10, 4, 2)] {
        let memory = LiveMemoryPool::new(8 << 20).unwrap();
        let store = Store::new(&memory).unwrap();
        let source = source();
        let input = input(segment_bytes);
        for id in 0..segments {
            let epoch = miss(&store, &source, id, 1);
            let outcome = store.retain(&source, id.into(), 1, epoch, &input).unwrap();
            assert_eq!(outcome.stored, id < admitted);
            if id >= admitted {
                assert_eq!(outcome.copied_bytes, 0);
            }
        }
        store.complete_operation(1).unwrap();
        let mut hits = 0;
        for id in 0..segments {
            match store.lookup(&source, id.into(), 2).unwrap() {
                Lookup::Hit { buffer, .. } => {
                    assert_eq!(buffer.as_slice(), input.as_host().as_slice());
                    hits += 1;
                }
                Lookup::Miss { epoch } => {
                    let outcome = store.retain(&source, id.into(), 2, epoch, &input).unwrap();
                    assert!(!outcome.stored);
                    assert_eq!(outcome.copied_bytes, 0);
                }
                Lookup::Disabled => panic!(),
            }
        }
        assert_eq!(hits, admitted);
        let snapshot = store.snapshot();
        assert_eq!(snapshot.retained_entries, u64::from(admitted));
        assert_eq!(snapshot.evictions, 0);
        assert!(snapshot.retained_capacity_bytes <= snapshot.retention_limit_bytes);
        drop(store);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn source_segment_cache_contended_reclamation_declines_and_overflow_fails_explicitly() {
    let memory = LiveMemoryPool::new(8 << 20).unwrap();
    let store = Store::new(&memory).unwrap();
    let source = source();
    retain(&store, &source, 0, 1);
    let guard = store.state.lock().unwrap();
    assert!(memory.reserve(8 << 20).is_err());
    drop(guard);
    let mandatory = memory.reserve(8 << 20).unwrap();
    drop(mandatory);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    store.state.lock().unwrap().clock = u64::MAX;
    assert!(store.lookup(&source, SegmentId::from(0), 2).is_err());
    store.state.lock().unwrap().epoch = u64::MAX;
    store.reclaim_optional_memory();
    assert!(store.validate_evidence().is_err());
}
