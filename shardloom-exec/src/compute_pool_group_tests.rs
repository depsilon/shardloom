use super::*;

const TIMEOUT: Duration = Duration::from_secs(5);

#[test]
fn only_a_narrower_group_needs_live_credit() {
    let memory = LiveMemoryPool::new(128).unwrap();
    let pool = Arc::new(ComputePool::new(2, 4, 128, memory.clone()).unwrap());
    let held = memory.reserve(128).unwrap();
    assert!(ComputePoolGroup::new(pool.clone(), 0).is_err());
    assert!(ComputePoolGroup::new(pool.clone(), 1).is_err());
    let wide = ComputePoolGroup::new(pool.clone(), 2).unwrap();
    assert!(Arc::ptr_eq(&wide.into_pool(), &pool));
    drop(held);
    let narrow = ComputePoolGroup::new(pool, 1).unwrap();
    assert_eq!(
        memory.snapshot().reserved_bytes,
        size_of::<GroupLimit>() as u64
    );
    drop(narrow);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn parked_jobs_keep_fifo_and_credits_while_another_group_makes_progress() {
    let memory = LiveMemoryPool::new(2048).unwrap();
    let pool =
        Arc::new(ComputePool::with_wait_observation(2, 4, 128, memory.clone(), true).unwrap());
    let initial = memory.snapshot().reserved_bytes;
    let narrow = ComputePoolGroup::new(pool.clone(), 1).unwrap();
    let other = ComputePoolGroup::new(pool.clone(), 1).unwrap();
    let (entered, started) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let active = narrow
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| {
                    entered.send(()).unwrap();
                    resume.recv_timeout(TIMEOUT).unwrap();
                    Ok(())
                },
                memory.reserve(8).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    started.recv_timeout(TIMEOUT).unwrap();
    let (sent, received) = mpsc::channel();
    let submit = |group: &ComputePoolGroup, value: u8| {
        let sent = sent.clone();
        group
            .submit(
                Budgeted::new(
                    move |_: &WorkerContext, _: &mut MemoryLease| {
                        sent.send(value).unwrap();
                        Ok(value)
                    },
                    memory.reserve(16).unwrap(),
                ),
                CancellationToken::default(),
            )
            .unwrap()
    };
    let first = submit(&narrow, 1);
    let second = submit(&narrow, 2);
    drop(narrow);
    assert_eq!(pool.worker_observation().unwrap().queued_at_limit, 2);
    let ceiling = pool.scope_work(1, None);
    let sibling = submit(&other, 3);
    drop(other);
    assert_eq!(pool.worker_observation().unwrap().queued_at_limit, 3);
    assert_eq!(pool.snapshot().queued_bytes, 48);
    drop(ceiling);
    assert_eq!(received.recv_timeout(TIMEOUT).unwrap(), 3);
    let retained = sibling.join().unwrap();
    assert_eq!(pool.snapshot().queued_bytes, 32);
    assert_eq!(pool.worker_observation().unwrap().queued_at_limit, 2);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        initial + size_of::<GroupLimit>() as u64 + 56
    );
    release.send(()).unwrap();
    drop(active.join().unwrap());
    assert_eq!(received.recv_timeout(TIMEOUT).unwrap(), 1);
    assert_eq!(received.recv_timeout(TIMEOUT).unwrap(), 2);
    drop(first.join().unwrap());
    drop(second.join().unwrap());
    assert_eq!(memory.snapshot().reserved_bytes, initial + 16);
    let (snapshot, observation) = Arc::try_unwrap(pool).ok().unwrap().close_and_observe();
    assert_eq!(snapshot.completed_jobs, 4);
    assert_eq!(snapshot.peak_active_workers, 2);
    let observation = observation.unwrap();
    assert_eq!(observation.peak_queued_at_limit, 3);
    assert_eq!(observation.completed_limited_intervals, 3);
    assert_eq!(*retained.value(), 3);
    assert_eq!(memory.snapshot().reserved_bytes, 16);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn panic_and_queued_cancellation_return_the_grant_before_publication() {
    let memory = LiveMemoryPool::new(512).unwrap();
    let pool = Arc::new(ComputePool::new(2, 4, 128, memory.clone()).unwrap());
    let group = ComputePoolGroup::new(pool.clone(), 1).unwrap();
    let (entered, started) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let token = CancellationToken::default();
    let panicking = group
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| -> Result<()> {
                    entered.send(()).unwrap();
                    resume.recv_timeout(TIMEOUT).unwrap();
                    panic!("grouped failure")
                },
                memory.reserve(8).unwrap(),
            ),
            token.clone(),
        )
        .unwrap();
    started.recv_timeout(TIMEOUT).unwrap();
    let (sent, received) = mpsc::channel();
    let submit = |token: CancellationToken, value: u8| {
        let sent = sent.clone();
        group
            .submit(
                Budgeted::new(
                    move |_: &WorkerContext, _: &mut MemoryLease| {
                        sent.send(value).unwrap();
                        Ok(())
                    },
                    memory.reserve(8).unwrap(),
                ),
                token,
            )
            .unwrap()
    };
    let cancelled = submit(token.clone(), 1);
    let fresh = submit(CancellationToken::default(), 2);
    drop(group);
    assert_eq!(pool.snapshot().queued_bytes, 16);
    release.send(()).unwrap();
    assert_eq!(received.recv_timeout(TIMEOUT).unwrap(), 2);
    assert!(panicking.join().is_err());
    assert!(token.is_cancelled());
    assert!(cancelled.join().is_err());
    drop(fresh.join().unwrap());
    assert_eq!(pool.snapshot().completed_jobs, 3);
    assert_eq!(pool.snapshot().active_workers, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
