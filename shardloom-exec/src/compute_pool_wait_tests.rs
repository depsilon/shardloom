use super::*;

fn until(mut observed: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !observed() {
        assert!(Instant::now() < deadline, "worker state was not reached");
        thread::yield_now();
    }
}

#[test]
fn disabled_observation_stays_unavailable_after_worker_closure() {
    let memory = LiveMemoryPool::new(1024).unwrap();
    let pool = ComputePool::new(2, 2, 128, memory.clone()).unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert!(pool.snapshot().waits.is_none());
    assert!(pool.worker_observation().is_none());
    let snapshot = pool.close_and_snapshot();
    assert!(snapshot.queue_closed);
    assert_eq!(snapshot.workers_created, 2);
    assert_eq!(snapshot.active_workers, 0);
    assert_eq!(snapshot.queued_jobs, 0);
    assert!(snapshot.waits.is_none());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn observed_empty_queue_waits_finish_before_closed_snapshot_and_refund() {
    let memory = LiveMemoryPool::new(1024).unwrap();
    let pool = ComputePool::with_wait_observation(2, 2, 128, memory.clone(), true).unwrap();
    assert_eq!(
        memory.snapshot().reserved_bytes,
        WaitStats::bytes(2).unwrap()
    );
    until(|| pool.snapshot().waits.unwrap().waiting_workers == 2);
    assert!(!pool.snapshot().queue_closed);
    let (snapshot, worker) = pool.close_and_observe();
    let worker = worker.unwrap();
    assert_eq!(worker.workers_with_work, 0);
    assert_eq!(worker.min_worker_jobs, 0);
    assert_eq!(worker.max_worker_jobs, 0);
    assert_eq!(worker.min_worker_busy_nanos, 0);
    assert_eq!(worker.max_worker_busy_nanos, 0);
    assert_eq!(worker.completed_limit_waits, 0);
    assert_eq!(worker.completed_limited_intervals, 0);
    assert_eq!(worker.peak_queued_at_limit, 0);
    let waits = snapshot.waits.unwrap();
    assert!(snapshot.queue_closed);
    assert_eq!(snapshot.workers_created, 2);
    assert_eq!(snapshot.active_workers, 0);
    assert_eq!(snapshot.queued_jobs, 0);
    assert_eq!(snapshot.queued_bytes, 0);
    assert_eq!(waits.waiting_workers, 0);
    assert!(waits.completed_empty_queue_waits >= 2);
    assert!(waits.empty_queue_wait_nanos > 0);
    assert_eq!(waits.completed_capacity_waits, 0);
    assert_eq!(waits.capacity_wait_nanos, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn observed_worker_exit_does_not_refund_a_retained_result() {
    let memory = LiveMemoryPool::new(1024).unwrap();
    let pool = ComputePool::with_wait_observation(1, 2, 128, memory.clone(), true).unwrap();
    until(|| pool.snapshot().waits.unwrap().waiting_workers == 1);
    let result = pool
        .submit(
            Budgeted::new(
                |_: &WorkerContext, _: &mut MemoryLease| Ok(vec![7_u8; 64]),
                memory.reserve(64).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap()
        .join()
        .unwrap();
    let (snapshot, worker) = pool.close_and_observe();
    let worker = worker.unwrap();
    assert_eq!(worker.workers_with_work, 1);
    assert_eq!(worker.min_worker_jobs, 1);
    assert_eq!(worker.max_worker_jobs, 1);
    assert_eq!(worker.min_worker_busy_nanos, snapshot.worker_busy_nanos);
    assert_eq!(worker.max_worker_busy_nanos, snapshot.worker_busy_nanos);
    assert_eq!(snapshot.completed_jobs, 1);
    assert_eq!(snapshot.active_workers, 0);
    assert_eq!(snapshot.queued_jobs, 0);
    assert_eq!(snapshot.waits.unwrap().completed_capacity_waits, 0);
    assert_eq!(snapshot.waits.unwrap().capacity_wait_nanos, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 64);
    assert_eq!(result.value().as_slice(), &[7_u8; 64]);
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn capacity_waits_include_cancelled_admission_but_not_successful_dispatch_overhead() {
    let memory = LiveMemoryPool::new(1024).unwrap();
    let pool = ComputePool::with_wait_observation(1, 2, 32, memory.clone(), true).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let active = pool
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(())
                },
                memory.reserve(16).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let queued = pool
        .submit(
            Budgeted::new(
                |_: &WorkerContext, _: &mut MemoryLease| Ok(()),
                memory.reserve(32).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    assert_eq!(pool.snapshot().waits.unwrap().completed_capacity_waits, 0);
    let cancel = CancellationToken::default();
    thread::scope(|scope| {
        let pool = &pool;
        let memory = &memory;
        let token = cancel.clone();
        let producer = scope.spawn(move || {
            pool.submit(
                Budgeted::new(
                    |_: &WorkerContext, _: &mut MemoryLease| Ok(()),
                    memory.reserve(1).unwrap(),
                ),
                token,
            )
        });
        until(|| pool.snapshot().waiting_producers == 1);
        cancel.cancel();
        assert!(producer.join().unwrap().is_err());
    });
    let blocked = pool.snapshot();
    assert_eq!(blocked.waiting_producers, 0);
    assert_eq!(blocked.queued_bytes, 32);
    // A fully busy pool has no spare worker for a wider grant.
    let worker = pool.worker_observation().unwrap();
    assert_eq!(worker.queued_at_limit, 0);
    assert_eq!(worker.peak_queued_at_limit, 0);
    assert!(blocked.waits.unwrap().completed_capacity_waits >= 1);
    assert!(blocked.waits.unwrap().capacity_wait_nanos > 0);
    release_tx.send(()).unwrap();
    drop(active.join().unwrap());
    drop(queued.join().unwrap());
    let final_snapshot = pool.close_and_snapshot();
    assert_eq!(final_snapshot.completed_jobs, 2);
    assert_eq!(final_snapshot.active_workers, 0);
    assert_eq!(final_snapshot.queued_jobs, 0);
    assert_eq!(final_snapshot.waiting_producers, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn waiting_for_a_scoped_worker_grant_is_not_an_empty_queue_wait() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let pool = ComputePool::with_wait_observation(2, 2, 128, memory.clone(), true).unwrap();
    let block = || {
        let (entered, started) = mpsc::sync_channel(1);
        let (release, resume) = mpsc::sync_channel(1);
        let task = pool
            .submit(
                Budgeted::new(
                    move |worker: &WorkerContext, _: &mut MemoryLease| {
                        entered.send(worker.worker_index).unwrap();
                        resume.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(())
                    },
                    memory.reserve(16).unwrap(),
                ),
                CancellationToken::default(),
            )
            .unwrap();
        (task, started, release)
    };
    let (first, first_started, finish_first) = block();
    let (second, second_started, finish_second) = block();
    let first_id = first_started.recv_timeout(Duration::from_secs(5)).unwrap();
    let second_id = second_started.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(first_id, second_id);
    let scope = pool.scope_active_worker_limit(1);
    let (third, third_started, finish_third) = block();
    let before = pool.snapshot().waits.unwrap();
    finish_first.send(()).unwrap();
    drop(first.join().unwrap());
    until(|| {
        let snapshot = pool.snapshot();
        snapshot.active_workers == 1
            && snapshot.queued_jobs == 1
            && snapshot.waits.unwrap().waiting_workers == 1
    });
    assert_eq!(third_started.try_recv(), Err(mpsc::TryRecvError::Empty));
    let active = pool.worker_observation().unwrap();
    assert_eq!(active.active_worker_limit, 1);
    assert_eq!(active.queued_at_limit, 1);
    assert_eq!(active.completed_limited_intervals, 0);
    assert_eq!(active.limited_queue_nanos, 0);
    drop(scope);
    assert_eq!(
        third_started.recv_timeout(Duration::from_secs(5)).unwrap(),
        first_id
    );
    // Both workers are held. No wait during this interval began with an empty queue.
    let after = pool.snapshot().waits.unwrap();
    finish_second.send(()).unwrap();
    finish_third.send(()).unwrap();
    drop(second.join().unwrap());
    drop(third.join().unwrap());
    let (end, worker) = pool.close_and_observe();
    let worker = worker.unwrap();
    assert_eq!(worker.active_worker_limit, 2);
    assert_eq!(worker.queued_at_limit, 0);
    assert_eq!(worker.peak_queued_at_limit, 1);
    assert_eq!(worker.completed_limited_intervals, 1);
    assert!(worker.limited_queue_nanos > 0);
    assert!(worker.completed_limit_waits >= 1);
    assert!(worker.limit_wait_nanos > 0);
    assert_eq!(worker.workers_with_work, 2);
    assert_eq!(worker.min_worker_jobs, 1);
    assert_eq!(worker.max_worker_jobs, 2);
    assert_eq!(
        worker.min_worker_busy_nanos + worker.max_worker_busy_nanos,
        end.worker_busy_nanos
    );
    assert_eq!(end.completed_jobs, 3);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(
        after.completed_empty_queue_waits,
        before.completed_empty_queue_waits
    );
    assert_eq!(after.empty_queue_wait_nanos, before.empty_queue_wait_nanos);
    assert_eq!(after.completed_capacity_waits, 0);
}

#[test]
fn grant_intervals_include_backlog_arriving_while_workers_already_sleep() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let pool = ComputePool::with_wait_observation(3, 2, 128, memory.clone(), true).unwrap();
    let limit = pool.scope_active_worker_limit(1);
    until(|| pool.snapshot().waits.unwrap().waiting_workers == 3);
    let (entered, started) = mpsc::sync_channel(1);
    let (release, resume) = mpsc::sync_channel(1);
    let running = pool
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| {
                    entered.send(()).unwrap();
                    resume.recv_timeout(Duration::from_secs(5)).unwrap();
                    Ok(())
                },
                memory.reserve(8).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(pool.worker_observation().unwrap().queued_at_limit, 0);
    let submit = |value: u64| {
        pool.submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| Ok(value),
                memory.reserve(8).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap()
    };
    let first = submit(7);
    let second = submit(9);
    let worker = pool.worker_observation().unwrap();
    assert_eq!(pool.snapshot().waits.unwrap().waiting_workers, 2);
    assert_eq!(worker.queued_at_limit, 2);
    assert_eq!(worker.peak_queued_at_limit, 2);
    assert_eq!(worker.completed_limited_intervals, 0);
    assert_eq!(worker.limited_queue_nanos, 0);
    // Releasing one of two equal grants leaves the same interval open.
    let next = pool.scope_active_worker_limit(1);
    drop(limit);
    let still_blocked = pool.worker_observation().unwrap();
    assert_eq!(still_blocked.queued_at_limit, 2);
    assert_eq!(still_blocked.completed_limited_intervals, 0);
    drop(next);
    assert_eq!(*first.join().unwrap().value(), 7);
    assert_eq!(*second.join().unwrap().value(), 9);
    let after = pool.worker_observation().unwrap();
    assert_eq!(after.queued_at_limit, 0);
    assert_eq!(after.completed_limited_intervals, 1);
    assert!(after.limited_queue_nanos > 0);
    release.send(()).unwrap();
    drop(running.join().unwrap());
    let (snapshot, worker) = pool.close_and_observe();
    assert_eq!(snapshot.completed_jobs, 3);
    let worker = worker.unwrap();
    assert_eq!(worker.completed_limited_intervals, 1);
    assert_eq!(worker.peak_queued_at_limit, 2);
    assert!((2..=3).contains(&worker.workers_with_work));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn closing_a_limited_pool_finishes_the_interval_and_drains_cancelled_work() {
    let memory = LiveMemoryPool::new(4096).unwrap();
    let pool = ComputePool::with_wait_observation(2, 1, 128, memory.clone(), true).unwrap();
    assert_eq!(pool.set_active_worker_limit(1), 2);
    let (entered, started) = mpsc::sync_channel(1);
    let running = pool
        .submit(
            Budgeted::new(
                move |worker: &WorkerContext, _: &mut MemoryLease| {
                    entered.send(()).unwrap();
                    until(|| worker.check_cancelled().is_err());
                    Ok(())
                },
                memory.reserve(8).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    started.recv_timeout(Duration::from_secs(5)).unwrap();
    let (ran, observed) = mpsc::sync_channel(1);
    let pending = pool
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| {
                    ran.send(()).unwrap();
                    Ok(())
                },
                memory.reserve(8).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    assert_eq!(pool.worker_observation().unwrap().queued_at_limit, 1);
    let (snapshot, worker) = pool.close_and_observe();
    let worker = worker.unwrap();
    assert_eq!(worker.queued_at_limit, 0);
    assert_eq!(worker.completed_limited_intervals, 1);
    assert_eq!(snapshot.queued_jobs, 0);
    assert_eq!(snapshot.completed_jobs, 2);
    assert!(running.join().is_err());
    assert!(pending.join().is_err());
    assert_eq!(observed.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn observation_credit_refusal_precedes_worker_startup() {
    let memory = LiveMemoryPool::new(WaitStats::bytes(3).unwrap() - 1).unwrap();
    let error = ComputePool::with_wait_observation(3, 1, 1, memory.clone(), true)
        .err()
        .unwrap();
    assert!(error.to_string().contains("memory reservation denied"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 1);
    assert!(
        ComputePool::with_wait_observation(usize::MAX, 1, 1, memory.clone(), true)
            .err()
            .unwrap()
            .to_string()
            .contains("observation size overflow")
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let ordinary = ComputePool::new(1, 1, 1, memory.clone()).unwrap();
    assert!(ordinary.close_and_snapshot().waits.is_none());
}

#[test]
fn single_submission_wakes_one_idle_worker_without_thundering_herd() {
    let memory = LiveMemoryPool::new(1024).unwrap();
    let pool = ComputePool::with_wait_observation(4, 4, 256, memory.clone(), true).unwrap();
    until(|| pool.snapshot().waits.unwrap().waiting_workers == 4);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let task = pool
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(42_u64)
                },
                memory.reserve(32).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let mid = pool.snapshot();
    let waits = mid.waits.unwrap();
    assert_eq!(mid.active_workers, 1);
    assert_eq!(waits.waiting_workers, 3);
    assert_eq!(waits.completed_empty_queue_waits, 1);
    release_tx.send(()).unwrap();
    assert_eq!(*task.join().unwrap().value(), 42);
    let done = pool.close_and_snapshot();
    assert_eq!(done.completed_jobs, 1);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dropping_unjoined_task_releases_worker_credits_after_completion() {
    let memory = LiveMemoryPool::new(1024).unwrap();
    let pool = ComputePool::new(1, 2, 256, memory.clone()).unwrap();
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let task = pool
        .submit(
            Budgeted::new(
                move |_: &WorkerContext, _: &mut MemoryLease| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                    Ok(vec![9_u8; 64])
                },
                memory.reserve(64).unwrap(),
            ),
            CancellationToken::default(),
        )
        .unwrap();
    entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    drop(task);
    release_tx.send(()).unwrap();
    let done = pool.close_and_snapshot();
    assert_eq!(done.completed_jobs, 1);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
