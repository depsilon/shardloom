//! Cancellation and ownership across the public prepared source boundary.

use super::*;

fn expired_while_held<T>(
    run: impl FnOnce(&CancellationToken) -> Result<T> + Send,
    held: NativeExecutionContext<'_>,
) {
    let (res, recv) = mpsc::channel();
    let outcome = thread::scope(|scope| {
        let worker = scope.spawn(move || {
            let token = CancellationToken::default()
                .with_deadline(Instant::now() + Duration::from_millis(150));
            let error = run(&token).err().map(|error| error.to_diagnostic().code);
            res.send(error).unwrap();
        });
        // Always release the holder and join before asserting. A broken wait must
        // fail this test without stranding a worker behind its own deadline.
        let first = recv.recv_timeout(Duration::from_secs(5));
        drop(held);
        worker.join().unwrap();
        first
    });
    assert_eq!(
        outcome
            .expect("deadline must finish before holder release")
            .unwrap()
            .as_str(),
        "SL_TIMEOUT"
    );
}

#[test]
fn mixed_admission_exclusive_deadline_finishes_before_active_operation() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(fixture.path()).unwrap();
    let count = source.prepare_count();
    let held = session
        .0
        .enter(CallClass::General, CancellationToken::default())
        .unwrap();
    expired_while_held(|token| count.execute_with_cancellation(token), held);
    assert_eq!(session.snapshot().completed_executions, 0);
    assert_eq!(count.execute().unwrap(), 4096);
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

#[test]
fn mixed_admission_serving_deadline_refunds_a_queued_ticket_and_stays_typed() {
    let fixture = Fixture::new();
    let session =
        ResidentVortexSession::with_serving_policy(32 << 20, 1, ResidentServingPolicy::default())
            .unwrap();
    let source = session.prepare_file(fixture.path()).unwrap();
    let projection = source
        .prepare_projection(&["renamed_exact_key"], 4096, 1 << 20)
        .unwrap();
    let held = session
        .0
        .enter(CallClass::General, CancellationToken::default())
        .unwrap();
    let io = session.io_snapshot().unwrap();
    expired_while_held(|token| projection.execute_with_cancellation(token), held);
    let after = session.admission_snapshot().unwrap();
    assert_eq!(after.cancelled_queued_calls, 1);
    assert_eq!(
        (
            after.queued_calls,
            after.queued_call_bytes,
            after.active_calls
        ),
        (0, 0, 0)
    );
    assert_eq!(session.io_snapshot().unwrap(), io);
    assert_eq!(session.snapshot().completed_executions, 0);
    exact(&projection.execute().unwrap(), &fixture);
}

#[test]
fn mixed_admission_serving_close_cancels_queued_work_without_revoking_the_holder() {
    let fixture = Fixture::new();
    let session =
        ResidentVortexSession::with_serving_policy(32 << 20, 1, ResidentServingPolicy::default())
            .unwrap();
    let source = session.prepare_file(fixture.path()).unwrap();
    let held = session
        .0
        .enter(CallClass::General, CancellationToken::default())
        .unwrap();
    let count = source.prepare_count();
    let (send, result) = mpsc::channel();
    let queued = thread::scope(|scope| {
        let worker = scope.spawn(|| send.send(count.execute()).unwrap());
        wait_for(|| session.admission_snapshot().unwrap().queued_calls == 1);
        session.close_admission();
        let outcome = result.recv_timeout(DEADLINE);
        let during = session.admission_snapshot().unwrap();
        drop(held);
        worker.join().unwrap();
        assert_eq!(
            (
                during.active_calls,
                during.queued_calls,
                during.queued_call_bytes
            ),
            (1, 0, 0)
        );
        outcome.unwrap().unwrap_err()
    });
    assert_eq!(queued.to_diagnostic().code.as_str(), "SL_CANCELLED");
    assert_eq!(
        session.admission_snapshot().unwrap().cancelled_queued_calls,
        1
    );
    assert_eq!(session.snapshot().completed_executions, 0);
    assert!(count.execute().unwrap_err().to_string().contains("closed"));
}

fn cancel_during_scan(
    session: &ResidentVortexSession,
    source: &PreparedVortexSource,
    projection: &PreparedVortexProjection,
) {
    let memory = session.memory();
    let before = session.snapshot();
    let (scanned, entered) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let parent = CancellationToken::default();
    let child = CancellationToken::from_shared_flag_with_parent(
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        &parent,
    );
    let (cancelled, result) = mpsc::channel();
    let (finished, count_result) = mpsc::channel();
    thread::scope(|scope| {
        let active = source;
        let held = scope.spawn(move || {
            active.with_native_execution_controlled(
                &CancellationToken::default(),
                |file, context| {
                    let array = file
                        .scan()
                        .map_err(native_error)?
                        .with_concurrency(1)
                        .into_array_iter(context.runtime())
                        .map_err(native_error)?
                        .next()
                        .unwrap()
                        .map_err(native_error)?;
                    scanned.send(()).unwrap();
                    receive(&released);
                    assert!(!array.is_empty());
                    Ok(())
                },
            )
        });
        receive(&entered);
        let first = scope.spawn(|| {
            let error = projection.execute_with_cancellation(&child).err();
            cancelled.send(error).unwrap();
        });
        let next = scope.spawn(|| {
            finished.send(source.prepare_count().execute()).unwrap();
        });
        wait_for(|| session.0.admission.waiting() == 2);
        // A denied increase cannot displace a running scan, an already
        // returned result, or the cancellation owner for either waiter.
        let busy = memory.snapshot();
        let free = busy.limit_bytes - busy.reserved_bytes;
        let mut pressure = memory.reserve(free).unwrap();
        // Optional caches can be reclaimed on demand, so one byte beyond
        // the current headroom might still fit. A whole grant cannot fit
        // alongside the non-evictable scan and result.
        let denial = pressure.resize(busy.limit_bytes);
        let remaining = pressure.bytes();
        parent.cancel();
        let stopped = result.recv_timeout(DEADLINE);
        let still_waiting = session.0.admission.waiting();
        let contended = count_result.try_recv();
        let after_cancellation = session.snapshot();
        drop(pressure);
        release.send(()).unwrap();
        held.join().unwrap().unwrap();
        first.join().unwrap();
        next.join().unwrap();
        assert!(
            denial
                .unwrap_err()
                .to_string()
                .contains("memory reservation denied")
        );
        assert_eq!(remaining, free);
        assert!(after_cancellation.memory.denied_reservations > busy.denied_reservations);
        let error = stopped.unwrap().expect("cancelled call cannot execute");
        assert_eq!(error.to_diagnostic().code.as_str(), "SL_CANCELLED");
        assert_eq!(still_waiting, 1);
        assert!(matches!(contended, Err(mpsc::TryRecvError::Empty)));
        assert_eq!(
            after_cancellation.completed_executions,
            before.completed_executions
        );
        assert_eq!(
            after_cancellation.prepared_source_opens,
            before.prepared_source_opens
        );
        assert_eq!(count_result.recv().unwrap().unwrap(), 4096);
    });
    assert_eq!(session.0.admission.waiting(), 0);
}

#[test]
fn mixed_admission_batch_waiters_cancel_independently_then_retry_under_pressure() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(fixture.path()).unwrap();
    let projection = source
        .prepare_projection(&["renamed_exact_key"], 4096, 1 << 20)
        .unwrap();
    let retained = projection.execute().unwrap();
    let memory = session.memory().clone();
    let before = session.snapshot();
    cancel_during_scan(&session, &source, &projection);

    // The retained payload is still live, even if optional source copies go away.
    session.reclaim_optional_memory();
    let live = memory.snapshot();
    let pressure = memory
        .reserve(live.limit_bytes - live.reserved_bytes)
        .unwrap();
    let error = projection
        .execute()
        .err()
        .expect("no room for a second result");
    assert!(
        error.to_string().contains("memory reservation denied"),
        "{error}"
    );
    assert!(memory.snapshot().denied_reservations > live.denied_reservations);
    assert_eq!(source.prepare_count().execute().unwrap(), 4096);
    assert_eq!(session.snapshot().completed_executions, 4);
    drop(pressure);
    let retry = projection.execute().unwrap();
    let after = session.snapshot();
    assert_eq!(
        (after.prepared_source_opens, after.completed_executions),
        (1, 5)
    );
    assert_eq!(
        after.provider_background_workers,
        before.provider_background_workers
    );
    assert!(after.memory.peak_reserved_bytes <= after.memory.limit_bytes);
    drop((projection, source, session));
    exact(&retry, &fixture);
    drop(retry);
    exact(&retained, &fixture);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn mixed_admission_batch_recursion_refuses_without_poisoning_the_next_call() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let source = session.prepare_file(fixture.path()).unwrap();
    let count = source.prepare_count();
    source
        .with_native_execution(|file, _, _| {
            assert_eq!(file.row_count(), 4096);
            let bounded = CancellationToken::default().with_deadline(Instant::now() + DEADLINE);
            let error = count.execute_with_cancellation(&bounded).unwrap_err();
            assert!(error.to_string().contains("recursive calls"));
            Ok(())
        })
        .unwrap();
    assert_eq!(count.execute().unwrap(), 4096);
    assert_eq!(session.snapshot().completed_executions, 2);
}
