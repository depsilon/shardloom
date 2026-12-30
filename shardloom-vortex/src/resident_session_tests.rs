use super::*;
use std::{
    fs::File,
    io::{Seek as _, SeekFrom, Write as _},
    path::PathBuf,
    sync::atomic::AtomicUsize,
    time::{Duration, Instant},
};
use vortex::{
    array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray},
        dtype::FieldNames,
        validity::Validity,
    },
    file::WriteOptionsSessionExt as _,
};

static NEXT_FIXTURE: AtomicUsize = AtomicUsize::new(0);

#[cfg(feature = "vortex-local-primitives")]
#[path = "resident_cross_query_tests.rs"]
mod cross_query_tests;

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        Self::with_first_value(393_081)
    }

    fn with_first_value(first: u32) -> Self {
        let path = std::env::temp_dir().join(format!(
            "shardloom-resident-{}-{}",
            std::process::id(),
            NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        let values = PrimitiveArray::new(
            vec![first, 912_778, 5_719, 194_797, 616_489],
            Validity::NonNullable,
        )
        .into_array();
        let metric = PrimitiveArray::new(
            vec![-519_i64, 418_982, -719, 765_741, 832_761],
            Validity::NonNullable,
        )
        .into_array();
        let array = StructArray::try_new(
            FieldNames::from(["value", "metric"]),
            vec![values, metric],
            5,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();
        let runtime = CurrentThreadRuntime::new();
        let session = VortexSession::default().with_handle(runtime.handle());
        let mut bytes = Vec::new();
        runtime
            .block_on(
                session
                    .write_options()
                    .write(&mut bytes, array.to_array_stream()),
            )
            .unwrap();
        std::fs::write(path.join("input.vortex"), bytes).unwrap();
        Self(path)
    }

    fn input(&self) -> PathBuf {
        self.0.join("input.vortex")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}

#[test]
fn unpolled_file_requests_share_one_operation_owner() {
    use super::read_observer::ReadObservationLimits;
    use vortex::layout::segments::SegmentId;

    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let (source, observer) = session
        .prepare_observed_file(&fixture.input(), ReadObservationLimits::default())
        .unwrap();
    let opened = observer.snapshot().unwrap();
    let identity = source.0.identity.as_ref().unwrap();
    let owners = Arc::strong_count(identity);
    source
        .with_native_execution(|file, _native, _runtime| {
            let segments = file.segment_source();
            let before = Arc::strong_count(identity);
            // A wide projection may be registered before its mask resolves.
            // Neither the physical read nor one identity per column is needed yet.
            let pending = (0..32)
                .map(|_| segments.request(SegmentId::from(0)))
                .collect::<Vec<_>>();
            assert_eq!(Arc::strong_count(identity), before);
            drop(pending);
            assert_eq!(Arc::strong_count(identity), before);
            Ok(())
        })
        .unwrap();
    assert_eq!(Arc::strong_count(identity), owners);
    assert_eq!(
        observer.snapshot().unwrap().completed_read_calls,
        opened.completed_read_calls
    );
}

#[test]
fn admitted_file_segments_share_live_requests_without_caching_completed_answers() {
    use super::read_observer::ReadObservationLimits;
    use vortex::layout::segments::SegmentId;

    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let (source, observer) = session
        .prepare_observed_file(&fixture.input(), ReadObservationLimits::default())
        .unwrap();
    let opened = observer.snapshot().unwrap();
    let memory = session.memory().clone();
    let baseline = memory.snapshot().reserved_bytes;
    let buffers = source
        .with_native_execution(|file, _native, runtime| {
            let segments = file.segment_source();
            let id = SegmentId::from(0);
            let mut first = segments.request(id);
            runtime.block_on(async { assert!(futures::poll!(first.as_mut()).is_pending()) });
            // Finish the physical read before polling its consumer again.
            // The second request cannot join the same coalesced I/O batch.
            let deadline = Instant::now() + Duration::from_secs(5);
            runtime.block_on(futures::future::poll_fn(|context| {
                assert!(Instant::now() < deadline, "segment read did not complete");
                if observer.snapshot().is_ok_and(|observed| {
                    observed.completed_read_calls == opened.completed_read_calls + 1
                }) {
                    std::task::Poll::Ready(())
                } else {
                    context.waker().wake_by_ref();
                    std::task::Poll::Pending
                }
            }));
            let mut second = segments.request(id);
            let first_buffer = runtime.block_on(first.as_mut()).unwrap().unwrap_host();
            let second_buffer = runtime.block_on(second.as_mut()).unwrap().unwrap_host();
            assert_eq!(first_buffer.as_ptr(), second_buffer.as_ptr());
            assert_eq!(first_buffer, second_buffer);
            assert_eq!(
                observer.snapshot().unwrap().completed_read_calls,
                opened.completed_read_calls + 1
            );
            drop(first);
            drop(second);
            // Retained values alone must not turn request sharing into an
            // answer cache. A new request uses the same admitted descriptor.
            let third = runtime
                .block_on(segments.request(id))
                .unwrap()
                .unwrap_host();
            assert_eq!(first_buffer, third);
            assert_ne!(first_buffer.as_ptr(), third.as_ptr());
            Ok((first_buffer, second_buffer, third))
        })
        .unwrap();
    let observed = observer.snapshot().unwrap();
    assert_eq!(
        observed.completed_read_calls,
        opened.completed_read_calls + 2
    );
    assert_eq!(observed.pending_jobs, 0);
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    assert!(memory.snapshot().reserved_bytes > baseline);
    drop(buffers);
    let cache = session.snapshot().source_segment_cache.unwrap();
    assert!(cache.retained_entries > 0);
    assert_eq!(
        memory.snapshot().reserved_bytes,
        baseline + cache.table_reserved_bytes + cache.retained_capacity_bytes
    );
    drop(source);
    drop(observer);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn completed_result_validation_checks_authoritative_schema_and_row_total() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = session.prepare_file(fixture.input()).unwrap();
    let mut result = source
        .prepare_projection(&["value"], 3, 4096)
        .unwrap()
        .execute()
        .unwrap();
    result.validate_schema_and_rows().unwrap();
    let dtype = result.dtype().clone();
    result.dtype = DType::Bool(vortex::array::dtype::Nullability::NonNullable);
    assert!(
        result
            .validate_schema_and_rows()
            .unwrap_err()
            .to_string()
            .contains("disagree on dtype")
    );
    result.dtype = dtype;
    result.rows = 2;
    assert!(
        result
            .validate_schema_and_rows()
            .unwrap_err()
            .to_string()
            .contains("disagree on row count")
    );
    result.rows = 3;
    result.validate_schema_and_rows().unwrap();
    drop(result);
    drop(source);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "universal-format-io")]
#[test]
fn repeated_local_readers_hold_one_identity_per_run_across_worker_boundaries() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let path = fixture.input();
    let token = CancellationToken::default();
    let bound = Arc::new(SourceIdentity::capture(&path).unwrap());
    let independent = Arc::new(SourceIdentity::capture(&path).unwrap());
    let open = |context: &NativeExecutionContext<'_>, identity: &Arc<SourceIdentity>| {
        context
            .local_source_reader(Arc::clone(identity), Arc::new(LocalReadMetrics::default()))
            .map(drop)
    };
    session
        .with_native_execution_context(&token, |context| {
            let held = || context.memory().snapshot().reserved_bytes;
            open(context, &bound)?;
            let first = held();
            assert_eq!(Arc::strong_count(&bound), 2);
            open(context, &bound)?;
            assert_eq!(held(), first);
            let scope = session.worker_execution_scope(context, token.clone())?;
            for _ in 0..3 {
                let ((), delta) = scope.with_context(|worker| {
                    open(worker, &bound)?;
                    open(worker, &bound)
                })?;
                assert_eq!(Arc::strong_count(&bound), 3);
                context.merge_worker_delta(delta)?;
                assert_eq!(held(), first);
                assert_eq!(Arc::strong_count(&bound), 2);
            }
            // Equal paths are not identity proof. The second descriptor must
            // survive even when the preceding worker boundary can be coalesced.
            let ((), delta) = scope.with_context(|worker| {
                open(worker, &bound)?;
                open(worker, &independent)
            })?;
            context.merge_worker_delta(delta)?;
            let both = held();
            assert!(both > first);
            assert_eq!(Arc::strong_count(&bound), 2);
            assert_eq!(Arc::strong_count(&independent), 2);
            open(context, &independent)?;
            assert_eq!(held(), both);
            Ok(())
        })
        .unwrap();
    assert_eq!(Arc::strong_count(&bound), 1);
    assert_eq!(Arc::strong_count(&independent), 1);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "universal-format-io")]
#[test]
fn repeated_local_readers_respect_worker_directory_credit() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let path = fixture.input();
    let token = CancellationToken::default();
    let first = Arc::new(SourceIdentity::capture(&path).unwrap());
    let second = Arc::new(SourceIdentity::capture(&path).unwrap());
    session
        .with_native_execution_context(&token, |context| {
            let scope = session.worker_execution_scope(context, token.clone())?;
            let read = |identity: &Arc<SourceIdentity>| {
                scope.with_context(|worker| {
                    worker
                        .local_source_reader(
                            Arc::clone(identity),
                            Arc::new(LocalReadMetrics::default()),
                        )
                        .map(drop)
                })
            };
            let memory = context.memory();
            let leave = |bytes| {
                let snapshot = memory.snapshot();
                memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - bytes)
            };
            // The whole worker directory can move without any new reservation.
            let ((), delta) = read(&first)?;
            let pressure = leave(0)?;
            context.merge_worker_delta(delta)?;
            drop(pressure);
            let held = memory.snapshot().reserved_bytes;

            // One free slot cannot pay for the two-slot replacement while
            // both prior directories still exist. The parent remains intact.
            let ((), delta) = read(&second)?;
            let slot = std::mem::size_of::<(
                Arc<SourceIdentity>,
                shardloom_exec::live_memory::MemoryLease,
            )>();
            let pressure = leave(u64::try_from(slot).unwrap())?;
            assert!(context.merge_worker_delta(delta).is_err());
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, held);
            assert_eq!(Arc::strong_count(&first), 2);
            assert_eq!(Arc::strong_count(&second), 1);
            let ((), delta) = read(&second)?;
            context.merge_worker_delta(delta)?;
            assert_eq!(Arc::strong_count(&second), 2);

            // Under pressure grow exactly. The three old slots (parent
            // and worker) pay for the three required slots after transfer.
            let third = Arc::new(SourceIdentity::capture(&path)?);
            let ((), delta) = read(&third)?;
            let room = u64::try_from(4 * slot).unwrap();
            let pressure = leave(room)?;
            context.merge_worker_delta(delta)?;
            let after = memory.snapshot();
            assert_eq!(after.limit_bytes - after.reserved_bytes, room);
            drop(pressure);
            assert_eq!(Arc::strong_count(&third), 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "universal-format-io")]
#[test]
fn repeated_local_readers_reject_changes_on_open_and_final_delivery() {
    for reopen in [false, true] {
        let fixture = Fixture::new();
        let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
        let path = fixture.input();
        let token = CancellationToken::default();
        let bound = Arc::new(SourceIdentity::capture(&path).unwrap());
        let result = session.with_native_execution_context(&token, |context| {
            let scope = session.worker_execution_scope(context, token.clone())?;
            let open = |worker: &NativeExecutionContext<'_>| {
                worker
                    .local_source_reader(Arc::clone(&bound), Arc::new(LocalReadMetrics::default()))
            };
            for _ in 0..2 {
                let ((), delta) = scope.with_context(|worker| open(worker).map(drop))?;
                context.merge_worker_delta(delta)?;
            }
            let replacement = fixture.0.join("replacement.vortex");
            std::fs::copy(&path, &replacement).unwrap();
            std::fs::rename(replacement, &path).unwrap();
            if reopen {
                assert!(open(context).is_err());
            }
            Ok(())
        });
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("prepare the source again")
        );
        assert_eq!(Arc::strong_count(&bound), 1);
        assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    }
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn construction_context_reuses_source_owner_without_nested_admission_or_query_count() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let foreign = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = session.prepare_file(fixture.input()).unwrap();
    let retained = source.retained_session();
    let rows = retained
        .with_native_execution_context(&CancellationToken::default(), |context| {
            session.validate_execution_context(context)?;
            assert!(foreign.validate_execution_context(context).is_err());
            source.with_admitted_native_execution(context, |file, _| Ok(file.row_count()))
        })
        .unwrap();
    assert_eq!(rows, 5);
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    assert_eq!(session.snapshot().completed_executions, 0);
    drop(session);
    assert_eq!(source.prepare_count().execute().unwrap(), 5);
    assert_eq!(retained.snapshot().completed_executions, 1);
    drop(source);
    assert_eq!(retained.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn native_relational_sources_share_one_admission_and_one_completed_call() {
    let left = Fixture::new();
    let right = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let sources = [
        session.prepare_file(left.input()).unwrap(),
        session.prepare_file(right.input()).unwrap(),
    ];
    let rows = session
        .with_sources_execution(&sources, &CancellationToken::default(), |context| {
            sources.iter().try_fold(0, |rows, source| {
                source
                    .with_admitted_native_execution(context, |file, _| Ok(rows + file.row_count()))
            })
        })
        .unwrap();
    assert_eq!(rows, 10);
    assert_eq!(session.snapshot().prepared_source_opens, 2);
    assert_eq!(session.snapshot().completed_executions, 1);
    drop(sources);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn native_relational_sources_reject_foreign_owners_before_the_consumer() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let foreign = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let sources = [
        session.prepare_file(fixture.input()).unwrap(),
        foreign.prepare_file(fixture.input()).unwrap(),
    ];
    let entered = std::cell::Cell::new(false);
    let error = session
        .with_sources_execution(&sources, &CancellationToken::default(), |_| {
            entered.set(true);
            Ok(())
        })
        .unwrap_err();
    assert!(error.to_string().contains("different session"));
    assert!(!entered.get());
    assert_eq!(session.snapshot().completed_executions, 0);
    drop(sources);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
    assert_eq!(foreign.snapshot().memory.reserved_bytes, 0);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn native_relational_sources_validate_the_second_generation_after_consumption() {
    let left = Fixture::new();
    let right = Fixture::new();
    let replacement = right.0.join("replacement.vortex");
    std::fs::copy(right.input(), &replacement).unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let sources = [
        session.prepare_file(left.input()).unwrap(),
        session.prepare_file(right.input()).unwrap(),
    ];
    assert!(
        session
            .with_sources_execution(&sources, &CancellationToken::default(), |_| {
                std::fs::rename(&replacement, right.input()).unwrap();
                Ok(())
            })
            .is_err()
    );
    sources[0].validate_generation().unwrap();
    assert!(sources[1].validate_generation().is_err());
    assert_eq!(session.snapshot().completed_executions, 0);
    drop(sources);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn construction_context_rejects_cancellation_before_and_after_callback() {
    let session =
        ResidentVortexSession::with_serving_policy(8 << 20, 1, ResidentServingPolicy::default())
            .unwrap();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    let entered = std::cell::Cell::new(false);
    assert!(
        session
            .with_native_execution_context(&cancelled, |_| {
                entered.set(true);
                Ok(())
            })
            .is_err()
    );
    assert!(!entered.get());
    let cancellation = CancellationToken::default();
    assert!(
        session
            .with_native_execution_context(&cancellation, |context| {
                session.validate_execution_context(context)?;
                cancellation.cancel();
                Ok(())
            })
            .is_err()
    );
    assert_eq!(session.snapshot().completed_executions, 0);
    let admission = session.admission_snapshot().unwrap();
    assert_eq!(admission.active_cpu_lanes, 0);
    assert_eq!(admission.queued_calls, 0);
    session
        .with_native_execution_context(&CancellationToken::default(), |_| Ok(()))
        .unwrap();
    assert_eq!(session.snapshot().completed_executions, 0);
    let memory = session.memory().clone();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn prepared_file_metadata_admission_checks_the_held_provider_without_execution() {
    let fixture = Fixture::new();
    let expected = std::fs::metadata(fixture.input()).unwrap();
    let other = fixture.0.join("other.vortex");
    std::fs::copy(fixture.input(), &other).unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = session.prepare_file(&other).unwrap();
    assert!(source.validate_file_metadata(&expected).is_err());
    let actual = std::fs::metadata(&other).unwrap();
    for _ in 0..3 {
        source.validate_file_metadata(&actual).unwrap();
        source
            .prepare_count()
            .validate_file_metadata(&actual)
            .unwrap();
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(session.snapshot().completed_executions, 0);
    }
    assert!(
        source
            .validate_file_metadata(&std::fs::metadata(&fixture.0).unwrap())
            .is_err()
    );
    let memory_source = session.prepare_immutable_file(source.file().clone());
    assert!(
        memory_source
            .validate_file_metadata(&actual)
            .unwrap_err()
            .to_string()
            .contains("in-memory source")
    );
    std::fs::rename(fixture.input(), &other).unwrap();
    assert!(source.validate_file_metadata(&actual).is_err());
    assert_eq!(session.snapshot().completed_executions, 0);
}

#[test]
fn prepared_file_metadata_admission_rejects_actual_provider_after_symlink_aba() {
    let fixture = Fixture::new();
    let expected = std::fs::metadata(fixture.input()).unwrap();
    let second = fixture.0.join("second.vortex");
    std::fs::copy(fixture.input(), &second).unwrap();
    let link = fixture.0.join("selected.vortex");
    std::os::unix::fs::symlink(&second, &link).unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = session.prepare_file(&link).unwrap();
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(fixture.input(), &link).unwrap();
    assert_eq!(
        FileGeneration::read(&std::fs::metadata(&link).unwrap()).unwrap(),
        FileGeneration::read(&expected).unwrap()
    );
    let failure = source.validate_file_metadata(&expected).unwrap_err();
    assert!(
        failure
            .to_string()
            .contains("does not match the admitted file generation")
    );
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    assert_eq!(session.snapshot().completed_executions, 0);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn an_alias_is_held_through_the_last_consumer_without_reopening_or_poisoning_the_reader() {
    let fixture = Fixture::new();
    let first = fixture.input();
    let other = Fixture::with_first_value(123);
    let link = fixture.0.join("alias.vortex");
    std::os::unix::fs::symlink(&first, &link).unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = session.prepare_file(&first).unwrap();
    let baseline = session.memory().snapshot().reserved_bytes;
    let bound = source.clone().bind_file_path(&link, None).unwrap();
    assert!(session.memory().snapshot().reserved_bytes > baseline);
    let count = bound.prepare_count();
    assert_eq!(count.execute().unwrap(), 5);
    let result = session.with_sources_execution(
        std::slice::from_ref(&bound),
        &CancellationToken::default(),
        |_| {
            std::fs::remove_file(&link).unwrap();
            std::os::unix::fs::symlink(other.input(), &link).unwrap();
            Ok(())
        },
    );
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("prepared source changed")
    );
    assert!(source.clone().bind_file_path(&link, None).is_err());
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&first, &link).unwrap();
    assert!(count.execute().is_err());
    drop(count);
    drop(bound);
    assert_eq!(session.memory().snapshot().reserved_bytes, baseline);
    assert_eq!(source.prepare_count().execute().unwrap(), 5);
    assert_eq!(session.snapshot().completed_executions, 2);
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

#[test]
fn prepared_calls_reuse_reader_and_workers_without_caching_answers() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 * 1024 * 1024, 2).unwrap();
    let source = session.prepare_file(fixture.input()).unwrap();
    let count = source.prepare_count();
    let projection = source
        .prepare_projection(&["metric", "value"], 3, 65536)
        .unwrap();
    for _ in 0..20 {
        assert_eq!(count.execute().unwrap(), 5);
        let result = projection.execute().unwrap();
        assert_eq!(result.row_count(), 3);
        assert!(!result.arrays().is_empty());
        assert!(result.logical_buffer_bytes() > 0);
    }
    let snapshot = session.snapshot();
    assert_eq!(snapshot.prepared_source_opens, 1);
    assert_eq!(snapshot.completed_executions, 40);
    assert!(snapshot.provider_background_workers <= 1);
    assert!(snapshot.memory.peak_reserved_bytes <= snapshot.memory.limit_bytes);
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn external_compute_sessions_create_no_provider_cpu_drivers_and_retain_one_generation() {
    let fixture = Fixture::new();
    for workers in [1, 2, 4, 8, 12] {
        let session =
            ResidentVortexSession::for_external_cpu_pool(8 * 1024 * 1024, workers).unwrap();
        assert_eq!(session.snapshot().provider_background_workers, 0);
        let source = session.prepare_file(fixture.input()).unwrap();
        let rows = source
            .with_native_execution(|file, _, runtime| {
                let mut rows = 0;
                for chunk in file
                    .scan()
                    .map_err(native_error)?
                    .into_array_iter(runtime)
                    .map_err(native_error)?
                {
                    rows += chunk.map_err(native_error)?.len();
                }
                Ok(rows)
            })
            .unwrap();
        assert_eq!(rows, 5);
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(session.snapshot().completed_executions, 1);
    }
}

#[cfg(feature = "vortex-local-primitives")]
#[test]
fn native_execution_rejects_result_if_source_changes_after_its_last_read() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::for_external_cpu_pool(8 * 1024 * 1024, 4).unwrap();
    let source = session.prepare_file(fixture.input()).unwrap();
    let replacement = fixture.0.join("replacement.vortex");
    std::fs::copy(fixture.input(), &replacement).unwrap();
    let result = source.with_native_execution(|file, _, _| {
        let answer = file.row_count();
        // The last scan can finish before ordered merge/refinement does. The
        // final boundary must validate after all work, including metadata reads.
        std::fs::rename(&replacement, fixture.input()).unwrap();
        Ok(answer)
    });
    assert!(result.is_err());
    assert_eq!(session.snapshot().completed_executions, 0);
    assert!(source.prepare_count().execute().is_err());
}

#[test]
fn executable_array_result_outlives_source_and_session() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 * 1024 * 1024, 2).unwrap();
    let memory = session.0.memory.clone();
    let source = session.prepare_file(fixture.input()).unwrap();
    let projection = source.prepare_projection(&["value"], 5, 65536).unwrap();
    let result = projection.execute().unwrap();
    drop(projection);
    drop(source);
    drop(session);
    let arrays = result.arrays().to_vec();
    drop(result);
    let native_session = VortexSession::default();
    let mut context = native_session.create_execution_ctx();
    let mut values = Vec::new();
    for array in &arrays {
        for index in 0..array.len() {
            values.push(
                array
                    .execute_scalar(index, &mut context)
                    .unwrap()
                    .to_string(),
            );
        }
    }
    assert_eq!(values.len(), 5);
    assert_ne!(values[0], values[4]);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(arrays);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn replace_mutate_truncate_and_recreate_invalidate_prepared_handles() {
    for change in ["replace", "mutate", "truncate", "recreate"] {
        let fixture = Fixture::new();
        let session = ResidentVortexSession::new(8 * 1024 * 1024, 1).unwrap();
        let source = session.prepare_file(fixture.input()).unwrap();
        let count = source.prepare_count();
        let projection = source.prepare_projection(&["value"], 5, 65536).unwrap();
        let backup = fixture.0.join("backup.vortex");
        std::fs::copy(fixture.input(), &backup).unwrap();
        match change {
            "replace" => std::fs::rename(&backup, fixture.input()).unwrap(),
            "recreate" => {
                std::fs::remove_file(fixture.input()).unwrap();
                std::fs::copy(&backup, fixture.input()).unwrap();
            }
            "mutate" => {
                let original = std::fs::metadata(fixture.input()).unwrap();
                let mut file = File::options().write(true).open(fixture.input()).unwrap();
                file.seek(SeekFrom::Start(8)).unwrap();
                file.write_all(&[42]).unwrap();
                file.set_times(
                    std::fs::FileTimes::new().set_modified(original.modified().unwrap()),
                )
                .unwrap();
            }
            "truncate" => File::options()
                .write(true)
                .open(fixture.input())
                .unwrap()
                .set_len(12)
                .unwrap(),
            _ => unreachable!(),
        }
        assert!(count.execute().is_err(), "{change}");
        assert!(projection.execute().is_err(), "{change}");
        assert!(count.execute().is_err(), "invalidation must be sticky");
    }
}

#[test]
fn invalid_projection_and_memory_limits_fail_explicitly() {
    let fixture = Fixture::new();
    let tiny = ResidentVortexSession::new(8, 1).unwrap();
    assert!(tiny.prepare_file(fixture.input()).is_err());
    assert_eq!(tiny.snapshot().memory.reserved_bytes, 0);
    let session = ResidentVortexSession::new(8 * 1024 * 1024, 1).unwrap();
    let source = session.prepare_file(fixture.input()).unwrap();
    assert!(source.prepare_projection(&["missing"], 5, 1024).is_err());
    assert!(source.prepare_projection_expr(root, None, 5, 1024).is_err());
    assert!(
        source
            .prepare_projection_expr(
                || select(vec!["value"], vortex::expr::get_item("value", root())),
                None,
                5,
                1024
            )
            .is_err()
    );
    assert!(
        source
            .prepare_projection(&["value", "value"], 5, 1024)
            .is_err()
    );
    assert!(source.prepare_projection(&["value"], 0, 1024).is_err());
    assert!(
        source
            .prepare_projection(&["value"], 5, 1)
            .unwrap()
            .execute()
            .is_err()
    );
    assert_eq!(source.prepare_count().execute().unwrap(), 5);
}

#[test]
fn concurrent_prepared_calls_share_one_session_admission_boundary() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 * 1024 * 1024, 2).unwrap();
    let source = session.prepare_file(fixture.input()).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let source = &source;
            scope.spawn(move || {
                let count = source.prepare_count();
                for _ in 0..32 {
                    assert_eq!(count.execute().unwrap(), 5);
                }
            });
        }
    });
    assert_eq!(session.snapshot().completed_executions, 256);
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

fn write_zoned_slot_fixture(path: &std::path::Path, total_rows_i64: i64) {
    use std::num::NonZeroUsize;
    use vortex::aggregates::{max::Max, min::Min, null_count::NullCount};
    use vortex::{
        array::aggregate_fn::{AggregateFnVTableExt as _, NumericalAggregateOpts},
        layout::{
            LayoutStrategy,
            layouts::{
                chunked::writer::ChunkedLayoutStrategy,
                flat::writer::FlatLayoutStrategy,
                repartition::{RepartitionStrategy, RepartitionWriterOptions},
                zoned::writer::{ZonedLayoutOptions, ZonedStrategy},
            },
        },
    };

    let total_rows = usize::try_from(total_rows_i64).unwrap();
    let keys = PrimitiveArray::new(
        (0..total_rows_i64).collect::<Vec<_>>(),
        Validity::NonNullable,
    )
    .into_array();
    let payload = PrimitiveArray::new(
        (0..total_rows_i64).map(|v| v * 10).collect::<Vec<_>>(),
        Validity::NonNullable,
    )
    .into_array();
    let data = StructArray::try_new(
        FieldNames::from(["key", "payload"]),
        vec![keys, payload],
        total_rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();

    let flat: Arc<dyn LayoutStrategy> = Arc::new(FlatLayoutStrategy::default());
    let functions = vec![
        NullCount.bind(vortex::array::aggregate_fn::EmptyOptions),
        Min.bind(NumericalAggregateOpts::skip_nans()),
        Max.bind(NumericalAggregateOpts::skip_nans()),
    ];
    let strategy: Arc<dyn LayoutStrategy> = Arc::new(RepartitionStrategy::new(
        ZonedStrategy::new(
            ChunkedLayoutStrategy::new(flat.clone()),
            flat,
            ZonedLayoutOptions {
                block_size: NonZeroUsize::new(128).unwrap(),
                concurrency: NonZeroUsize::new(1).unwrap(),
                aggregate_fns: Some(functions.into()),
            },
        ),
        RepartitionWriterOptions {
            block_size_minimum: 0,
            block_len_multiple: 128,
            block_size_target: None,
            canonicalize: false,
        },
    ));
    let rt = CurrentThreadRuntime::new();
    let write_session = VortexSession::default().with_handle(rt.handle());
    write_session
        .write_options()
        .with_strategy(strategy)
        .with_file_statistics(Vec::new())
        .blocking(&rt)
        .write(
            std::fs::File::create(path).unwrap(),
            data.to_array_iterator(),
        )
        .unwrap();
}

fn scan_zoned_key_gt_count(
    file: &VortexFile,
    runtime: &CurrentThreadRuntime,
    threshold: i64,
) -> Result<(usize, usize)> {
    use futures::TryStreamExt as _;
    use vortex::expr::{get_item, gt, lit, root};

    let reader = file.layout_reader().map_err(native_error)?;
    let ptr = Arc::as_ptr(&reader).cast::<()>() as usize;
    let filter = gt(get_item("key", root()), lit(threshold))
        .bind(file.dtype())
        .map_err(native_error)?;
    let count = runtime
        .block_on(
            file.scan()
                .map_err(native_error)?
                .with_filter(filter)
                .with_concurrency(1)
                .into_array_stream()
                .map_err(native_error)?
                .try_collect::<Vec<_>>(),
        )
        .map_err(native_error)?
        .iter()
        .map(vortex::array::ArrayRef::len)
        .sum::<usize>();
    Ok((ptr, count))
}

#[test]
fn layout_reader_cache_persists_across_queries_and_zoned_maps_are_not_reread() {
    let dir = std::env::temp_dir().join(format!(
        "shardloom-zoned-slot-{}-{}",
        std::process::id(),
        NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("zoned.vortex");
    write_zoned_slot_fixture(&path, 1024);

    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let (source, observer) = session
        .prepare_observed_file(
            &path,
            super::read_observer::ReadObservationLimits::default(),
        )
        .unwrap();

    // Q1 loads ZonedLayout zone maps and reads the matching chunk.
    let q1_ptr = source
        .with_native_execution(|file, _vsession, runtime| {
            let (ptr, count) = scan_zoned_key_gt_count(file, runtime, 950)?;
            assert_eq!(count, 73);
            Ok(ptr)
        })
        .unwrap();
    let snap_after_q1 = observer.snapshot().unwrap();

    // Q2 cannot be pruned by file stats (written empty); it prunes strictly via
    // the cached ZonedReader zone_map without triggering ANY new segment reads.
    let q2_ptr = source
        .with_native_execution(|file, _vsession, runtime| {
            let (ptr, count) = scan_zoned_key_gt_count(file, runtime, 10_000)?;
            assert_eq!(count, 0);
            Ok(ptr)
        })
        .unwrap();
    let snap_after_q2 = observer.snapshot().unwrap();
    assert_eq!(
        q1_ptr, q2_ptr,
        "persistent slot must reuse the cached LayoutReader tree across queries"
    );
    assert_eq!(
        snap_after_q2.completed_read_calls, snap_after_q1.completed_read_calls,
        "second query must prune via already-cached zone maps without reading segments"
    );
    assert_eq!(
        snap_after_q2.completed_read_bytes, snap_after_q1.completed_read_bytes,
        "second query must read 0 additional bytes when cached zone maps prune all zones"
    );

    // Q3 reads a disjoint threshold and still reuses the exact cached LayoutReader.
    let q3_ptr = source
        .with_native_execution(|file, _vsession, runtime| {
            let (ptr, count) = scan_zoned_key_gt_count(file, runtime, 1000)?;
            assert_eq!(count, 23);
            Ok(ptr)
        })
        .unwrap();
    assert_eq!(q1_ptr, q3_ptr);

    #[cfg(feature = "vortex-local-primitives")]
    {
        let policy = super::segment_reuse::SegmentReusePolicy::default();
        let (q4_ptr, _reuse) = source
            .with_native_execution_cached_retry_with_drivers(
                policy,
                false,
                |file, _, runtime, _| {
                    let (ptr, count) = scan_zoned_key_gt_count(file, runtime, 980)?;
                    assert_eq!(count, 43);
                    Ok(ptr)
                },
            )
            .unwrap();
        assert_eq!(
            q1_ptr, q4_ptr,
            "SegmentReuse delegate swap must not reset VortexFile::layout_reader_cache"
        );
    }

    drop((source, observer, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cancelled_or_failed_operation_discards_layout_slot_without_poisoning_next_query() {
    let fixture = Fixture::new();
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    let source = session.prepare_file(fixture.input()).unwrap();
    let token = CancellationToken::default();
    token.cancel();
    assert!(
        source
            .with_native_execution_controlled(&token, |_, _| Ok(()))
            .is_err()
    );
    let failed = source.with_native_execution(|_, _, _| Err::<(), _>(resident_error("boom")));
    assert!(failed.is_err());
    let rows = source
        .prepare_projection(&["value"], 5, 65536)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(rows.row_count(), 5);
    drop((rows, source, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn concurrent_serving_layout_slots_stress_preserves_isolation_and_zero_leak() {
    let fixture = Fixture::new();
    let session =
        ResidentVortexSession::with_serving_policy(16 << 20, 4, ResidentServingPolicy::default())
            .unwrap();
    let memory = session.memory().clone();
    let source = session.prepare_file(fixture.input()).unwrap();
    std::thread::scope(|scope| {
        for thread_idx in 0..4 {
            let source = &source;
            scope.spawn(move || {
                let proj = source.prepare_projection(&["value"], 5, 65536).unwrap();
                for iter in 0..16 {
                    if (thread_idx + iter) % 2 == 0 {
                        let batch = proj.execute().unwrap();
                        assert_eq!(batch.row_count(), 5);
                    } else {
                        assert_eq!(source.prepare_count().execute().unwrap(), 5);
                    }
                }
            });
        }
    });
    assert_eq!(session.io_snapshot().unwrap().active_requests, 0);
    assert_eq!(session.admission_snapshot().unwrap().active_cpu_lanes, 0);
    drop((source, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
