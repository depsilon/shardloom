//! Serialized complete-operation configuration over one retained native owner.

use super::{
    ResidentVortexSession,
    exclusive_admission::{ExclusiveAdmission, ExclusivePermit},
    resident_error,
};
use shardloom_core::{
    ExecutionResourceRequest, ExecutionResources, FloatPolicy, RecursionLimit, Result,
};
use shardloom_exec::{
    compute_pool::{CancellationToken, bounded_cpu_parallelism},
    live_memory::LiveMemoryPool,
};
use std::cell::Cell;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct Owner {
    session: ResidentVortexSession,
    configured: ExecutionResources,
    operations: ExclusiveAdmission,
}

struct OperationThread;

thread_local! {
    // Lock ordering only: never stores data, resource grants or session owners.
    static OPERATION_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// Lock-order dependency captured before a caller synchronously joins another
/// thread. It carries no allocation or session ownership. Work on the joined
/// thread must not wait for a session while its caller holds an operation.
#[derive(Clone, Copy)]
pub struct ResidentOperationDependency {
    nested: bool,
}

impl ResidentOperationDependency {
    /// Capture whether this thread holds an operation or inherited dependency.
    #[must_use]
    pub fn capture() -> Self {
        Self {
            nested: OPERATION_DEPTH.with(|depth| depth.get() != 0),
        }
    }

    /// Preserve the caller's lock-order constraint while running joined work.
    /// Resource-free work and admission to an available other owner remain valid.
    pub fn run<T>(self, operation: impl FnOnce() -> T) -> T {
        struct RestoreDepth(usize);
        impl Drop for RestoreDepth {
            fn drop(&mut self) {
                OPERATION_DEPTH.with(|depth| depth.set(self.0));
            }
        }
        let previous = OPERATION_DEPTH.with(|depth| {
            let previous = depth.get();
            if self.nested {
                depth.set(previous + 1);
            }
            previous
        });
        let _restore = RestoreDepth(previous);
        operation()
    }
}

impl Drop for OperationThread {
    fn drop(&mut self) {
        OPERATION_DEPTH.with(|depth| depth.set(depth.get() - 1));
    }
}

/// An opt-in controller for callers that permit resource overrides between
/// complete operations. It keeps the same runtime, arrays and memory leases.
/// Fixed and concurrent-serving sessions retain their existing allocation model.
///
/// Use this controller for every allocating operation on its derived plans,
/// sources, results and columnar streams. The callback may call existing session
/// methods but must not recursively enter this controller. Returned data remains
/// valid after the controller is dropped because it retains its native owners.
#[derive(Clone)]
pub struct ConfigurableResidentSession(Arc<Owner>);

/// A complete operation's admitted allocation and exclusive controller access.
/// Keep this guard alive through preparation, execution, output and reporting.
/// Retained arrays keep their memory ownership after the guard is released.
pub struct ResidentOperationAdmission<'a> {
    // Clear recursion/lock-order tracking before releasing exclusive admission.
    _thread: OperationThread,
    _operation: ExclusivePermit<'a>,
    session: &'a ResidentVortexSession,
    resources: ExecutionResources,
}

impl ResidentOperationAdmission<'_> {
    /// The retained native owner admitted for this complete operation.
    #[must_use]
    pub fn session(&self) -> &ResidentVortexSession {
        self.session
    }

    /// The declaration after intersecting the controller's authorization limits.
    #[must_use]
    pub fn resources(&self) -> ExecutionResources {
        self.resources
    }
}

impl ConfigurableResidentSession {
    /// Create one explicit allocation without persistent background CPU drivers.
    /// Admitted native operations create/join their drivers within their grant.
    /// # Errors
    /// Returns native runtime or resource-admission errors.
    pub fn new(configured: ExecutionResources) -> Result<Self> {
        Self::new_with_float_policy(configured, FloatPolicy::Strict)
    }

    /// Create an owner with immutable floating semantics across resource overrides.
    /// # Errors
    /// Returns native runtime or resource-admission errors.
    pub fn new_with_float_policy(
        configured: ExecutionResources,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        Self::new_with_policies(configured, float_policy, RecursionLimit::default())
    }

    /// Create an owner with immutable semantics and recursive-work bounds.
    /// # Errors
    /// Returns native runtime or resource-admission errors.
    pub fn new_with_policies(
        configured: ExecutionResources,
        float_policy: FloatPolicy,
        recursion_limit: RecursionLimit,
    ) -> Result<Self> {
        let memory = LiveMemoryPool::configurable(configured.memory_bytes())?;
        let mut session = ResidentVortexSession::with_memory_pool_and_policies(
            memory,
            configured.max_parallelism(),
            true,
            float_policy,
            recursion_limit,
        )?;
        let owner = Arc::get_mut(&mut session.0)
            .ok_or_else(|| resident_error("new configurable session is not uniquely owned"))?;
        owner.configured_parallelism = Some(AtomicUsize::new(owner.parallelism));
        Ok(Self(Arc::new(Owner {
            session,
            configured,
            operations: ExclusiveAdmission::default(),
        })))
    }

    /// The initial declaration is the inheritance source for each new call.
    /// A previous call's override does not become an implicit session default.
    #[must_use]
    pub fn configured_resources(&self) -> ExecutionResources {
        self.0.configured
    }

    /// Immutable floating semantics inherited by every operation on this owner.
    #[must_use]
    pub fn float_policy(&self) -> FloatPolicy {
        self.0.session.float_policy()
    }

    /// Recursive-work bound inherited unchanged by every admitted operation.
    #[must_use]
    pub fn recursion_limit(&self) -> RecursionLimit {
        self.0.session.recursion_limit()
    }

    /// Whether two controllers share the same runtime, operation admission and
    /// retained memory owner. This does not compare numeric allocation values.
    #[must_use]
    pub fn has_same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Inspect existing counters without changing allocation or entering work.
    #[must_use]
    pub fn snapshot(&self) -> super::ResidentSessionSnapshot {
        self.0.session.snapshot()
    }

    /// Release optional session-retained caches without acquiring operation
    /// admission or affecting caller-owned retained results.
    pub fn reclaim_optional_memory(&self) {
        self.0.session.reclaim_optional_memory();
    }

    /// Resolve an already explicit declaration against the controller's
    /// administrator ceilings, then hold it through the complete callback.
    /// Preparation, retained state, execution and export share the same pool.
    /// A new lower allocation is rejected if retained owners cannot fit; a
    /// higher authorized allocation never creates a second memory grant.
    ///
    /// The last admitted limit stays with retained results after return. Each
    /// subsequent operation explicitly admits its own resolved declaration.
    /// # Errors
    /// Rejects authorization violations, cancellation, poisoned admission, and
    /// allocations smaller than retained ownership, before invoking the callback.
    pub fn with_resources<T>(
        &self,
        resources: ExecutionResources,
        cancellation: &CancellationToken,
        operation: impl FnOnce(&ResidentVortexSession, ExecutionResources) -> Result<T>,
    ) -> Result<T> {
        let admission = self.admit(resources, cancellation)?;
        operation(admission.session(), admission.resources())
    }

    /// Admit an operation whose caller needs a scoped guard around an existing
    /// command handler. Uses exactly the same ownership as `with_resources`.
    /// # Errors
    /// Rejects unauthorized resources, cancelled work, recursive admission,
    /// poisoned state or a grant smaller than retained native ownership.
    pub fn admit(
        &self,
        resources: ExecutionResources,
        cancellation: &CancellationToken,
    ) -> Result<ResidentOperationAdmission<'_>> {
        crate::application_batch::check_application_callback_reentry()?;
        let resources = self.authorized(resources)?;
        let nested = ResidentOperationDependency::capture().nested;
        let operation = self.0.operations.acquire(cancellation, nested)?;
        OPERATION_DEPTH.with(|depth| depth.set(depth.get() + 1));
        let thread = OperationThread;
        cancellation.check()?;
        {
            // Also exclude any already-entered native operation while changing
            // the pool and CPU limits. Retained array drops need no admission.
            let _native = self.0.session.0.admission.acquire(cancellation, nested)?;
            cancellation.check()?;
            self.0
                .session
                .0
                .memory
                .set_limit_bytes(resources.memory_bytes())?;
            self.0
                .session
                .0
                .configured_parallelism
                .as_ref()
                .ok_or_else(|| {
                    resident_error("operation resource controller lost its CPU configuration")
                })?
                .store(
                    bounded_cpu_parallelism(resources.max_parallelism()),
                    Ordering::Release,
                );
        }
        cancellation.check()?;
        Ok(ResidentOperationAdmission {
            _thread: thread,
            _operation: operation,
            session: &self.0.session,
            resources,
        })
    }

    /// Mark a held operation as waiting for caller demand. Reentrant work from
    /// the consumer's thread then fails explicitly instead of waiting for the
    /// same caller to advance its stream. This does not release the allocation.
    /// # Errors
    /// Requires this thread to hold the controller's admitted operation.
    pub fn with_consumer_wait<T>(&self, wait: impl FnOnce() -> Result<T>) -> Result<T> {
        self.0.operations.with_consumer_wait(wait)
    }

    fn authorized(&self, resources: ExecutionResources) -> Result<ExecutionResources> {
        let checked = ExecutionResources::resolve(
            ExecutionResourceRequest {
                memory_gb: None,
                memory_bytes: Some(resources.memory_bytes()),
                max_parallelism: Some(resources.max_parallelism()),
                origin: resources.memory_origin(),
            },
            Some(self.0.configured),
            resources.limits(),
        )?;
        ExecutionResources::from_declaration(
            checked.memory_bytes(),
            checked.max_parallelism(),
            resources.memory_origin(),
            resources.parallelism_origin(),
            checked.limits(),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_core::{ExecutionResourceLimits, ExecutionResourceOrigin};
    use std::sync::atomic::{AtomicBool, Ordering};

    fn resources(bytes: u64, lanes: usize) -> ExecutionResources {
        ExecutionResources::from_bytes(bytes, lanes, ExecutionResourceOrigin::ExecutionCall)
            .unwrap()
    }

    #[test]
    fn scoped_admission_keeps_the_same_owner_and_releases_recursion_state() {
        let configured = resources(1024, 2);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let cancellation = CancellationToken::default();
        let retained = {
            let admission = controller.admit(configured, &cancellation).unwrap();
            assert_eq!(admission.resources(), configured);
            let retained = admission
                .session()
                .shared_memory_pool()
                .reserve(768)
                .unwrap();
            assert!(controller.admit(configured, &cancellation).is_err());
            retained
        };
        assert!(controller.admit(resources(767, 1), &cancellation).is_err());
        let admission = controller.admit(resources(1024, 1), &cancellation).unwrap();
        assert!(admission.session().shared_memory_pool().owns(&retained));
        assert_eq!(admission.resources().max_parallelism(), 1);
        drop(admission);
        drop(retained);
        let admission = controller.admit(resources(1, 1), &cancellation).unwrap();
        assert_eq!(admission.session().snapshot().memory.reserved_bytes, 0);
    }

    #[test]
    fn operation_overrides_keep_one_pool_and_refuse_to_disown_retained_results() {
        let configured = resources(1024 * 1024, 3);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let cancellation = CancellationToken::default();
        let (pool, retained) = controller
            .with_resources(configured, &cancellation, |session, grant| {
                assert_eq!(grant, configured);
                assert_eq!(session.snapshot().provider_background_workers, 0);
                let pool = session.shared_memory_pool();
                let retained = pool.reserve(800 * 1024)?;
                Ok((pool, retained))
            })
            .unwrap();
        let invoked = AtomicBool::new(false);
        let rejected =
            controller.with_resources(resources(512 * 1024, 1), &cancellation, |_, _| {
                invoked.store(true, Ordering::Relaxed);
                Ok(())
            });
        assert!(
            rejected
                .unwrap_err()
                .to_string()
                .contains("retained owners")
        );
        assert!(!invoked.load(Ordering::Relaxed));
        assert_eq!(pool.snapshot().limit_bytes, configured.memory_bytes());
        controller
            .with_resources(
                resources(2 * 1024 * 1024, 1),
                &cancellation,
                |session, _| {
                    assert!(session.shared_memory_pool().owns(&retained));
                    assert_eq!(session.snapshot().admitted_max_parallelism, 1);
                    assert_eq!(session.snapshot().memory.reserved_bytes, 800 * 1024);
                    let extra = session.shared_memory_pool().reserve(1024 * 1024)?;
                    assert!(pool.owns(&extra));
                    Ok(())
                },
            )
            .unwrap();
        assert_eq!(controller.configured_resources(), configured);
        drop(retained);
        controller
            .with_resources(resources(1, 2), &cancellation, |session, _| {
                assert_eq!(session.snapshot().memory.limit_bytes, 1);
                assert_eq!(
                    session.snapshot().admitted_max_parallelism,
                    bounded_cpu_parallelism(2)
                );
                assert!(session.shared_memory_pool().reserve(2).is_err());
                Ok(())
            })
            .unwrap();
        drop(controller);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
        assert_eq!(
            pool.snapshot().peak_reserved_bytes,
            800 * 1024 + 1024 * 1024
        );
    }

    #[test]
    fn complete_operation_peaks_preserve_retained_ownership_and_lifetime_history() {
        let controller = ConfigurableResidentSession::new(resources(4096, 1)).unwrap();
        let cancellation = CancellationToken::default();
        let retained = controller
            .with_resources(resources(4096, 1), &cancellation, |session, _| {
                let mut retained = session.shared_memory_pool().reserve(3072)?;
                retained.resize(256)?;
                Ok(retained)
            })
            .unwrap();
        let before = controller.snapshot().memory;
        assert_eq!(before.allocation_peak_reserved_bytes, 3072);
        assert!(controller.admit(resources(255, 1), &cancellation).is_err());
        assert_eq!(controller.snapshot().memory, before);
        for _ in 0..2 {
            controller
                .with_resources(resources(1024, 1), &cancellation, |session, _| {
                    let pool = session.shared_memory_pool();
                    assert!(pool.owns(&retained));
                    assert_eq!(pool.snapshot().allocation_peak_reserved_bytes, 256);
                    drop(pool.reserve(512)?);
                    let observed = session.snapshot().memory;
                    assert_eq!(observed.reserved_bytes, 256);
                    assert_eq!(observed.allocation_peak_reserved_bytes, 768);
                    assert_eq!(observed.peak_reserved_bytes, 3072);
                    assert_eq!(observed.limit_bytes, 1024);
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                controller.snapshot().memory.allocation_peak_reserved_bytes,
                768
            );
        }
        drop(retained);
        assert_eq!(controller.snapshot().memory.reserved_bytes, 0);
        assert_eq!(controller.snapshot().memory.peak_reserved_bytes, 3072);
    }

    #[test]
    fn operation_resource_ceilings_and_per_field_origins_survive_overrides() {
        let limits = ExecutionResourceLimits::new(Some(4096), Some(4)).unwrap();
        let configured = ExecutionResources::from_declaration(
            2048,
            2,
            ExecutionResourceOrigin::Platform,
            ExecutionResourceOrigin::Platform,
            Some(limits),
        )
        .unwrap();
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let cancellation = CancellationToken::default();
        for denied in [resources(4097, 1), resources(2048, 5)] {
            let result: Result<()> = controller.with_resources(denied, &cancellation, |_, _| {
                panic!("an unauthorized operation must not inspect input")
            });
            assert_eq!(
                result.unwrap_err().to_diagnostic().code,
                shardloom_core::DiagnosticCode::ConfigurationError
            );
        }
        let override_resources = ExecutionResources::from_declaration(
            3072,
            2,
            ExecutionResourceOrigin::ExecutionCall,
            ExecutionResourceOrigin::Platform,
            None,
        )
        .unwrap();
        controller
            .with_resources(override_resources, &cancellation, |session, admitted| {
                assert_eq!(admitted.limits(), Some(limits));
                assert_eq!(
                    admitted.memory_origin(),
                    ExecutionResourceOrigin::ExecutionCall
                );
                assert_eq!(
                    admitted.parallelism_origin(),
                    ExecutionResourceOrigin::Platform
                );
                assert_eq!(session.snapshot().memory.limit_bytes, 3072);
                Ok(())
            })
            .unwrap();
        assert_eq!(controller.configured_resources(), configured);
    }

    #[test]
    fn mixed_admission_deadline_waiting_for_native_access_preserves_the_current_grant() {
        use std::time::{Duration, Instant};

        let configured = resources(1 << 20, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let token = CancellationToken::default();
        let session = controller
            .with_resources(configured, &token, |session, _| Ok(session.clone()))
            .unwrap();
        let held = session
            .0
            .enter(super::super::CallClass::General, token.clone())
            .unwrap();
        let (done, completed) = std::sync::mpsc::channel();
        let smaller = resources(1 << 19, 1);
        let first = std::thread::scope(|scope| {
            let attempt = scope.spawn(|| {
                let deadline = token.with_deadline(Instant::now() + Duration::from_millis(150));
                done.send(controller.with_resources(smaller, &deadline, |_, _| Ok(())))
                    .unwrap();
            });
            let outcome = completed.recv_timeout(Duration::from_secs(5));
            drop(held);
            attempt.join().unwrap();
            outcome
        });
        let error = first
            .expect("deadline must finish before native grant release")
            .unwrap_err();
        assert_eq!(error.to_diagnostic().code.as_str(), "SL_TIMEOUT");
        assert_eq!(
            controller.snapshot().memory.limit_bytes,
            configured.memory_bytes()
        );
        controller
            .with_resources(smaller, &token, |session, grant| {
                assert_eq!(grant, smaller);
                assert_eq!(
                    session.snapshot().memory.limit_bytes,
                    smaller.memory_bytes()
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn mixed_admission_nested_worker_cannot_wait_to_reconfigure_a_busy_native_session() {
        let configured = resources(1 << 20, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let other = ConfigurableResidentSession::new(configured).unwrap();
        let token = CancellationToken::default();
        let session = controller
            .with_resources(configured, &token, |session, _| Ok(session.clone()))
            .unwrap();
        let held = session
            .0
            .enter(super::super::CallClass::General, token.clone())
            .unwrap();
        let outer = other.admit(configured, &token).unwrap();
        let dependency = ResidentOperationDependency::capture();
        let smaller = resources(1 << 19, 1);
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let bounded = token.with_deadline(
                        std::time::Instant::now() + std::time::Duration::from_secs(5),
                    );
                    let attempt = dependency
                        .run(|| controller.with_resources(smaller, &bounded, |_, _| Ok(())));
                    assert!(
                        attempt
                            .unwrap_err()
                            .to_string()
                            .contains("nested operation cannot wait")
                    );
                    assert!(!ResidentOperationDependency::capture().nested);
                })
                .join()
                .unwrap();
        });
        assert_eq!(
            controller.snapshot().memory.limit_bytes,
            configured.memory_bytes()
        );
        drop((outer, held));
        controller
            .with_resources(smaller, &token, |_, _| Ok(()))
            .unwrap();
    }

    #[test]
    fn mixed_admission_controller_waiters_notice_consumer_demand_and_leave_the_grant_intact() {
        let configured = resources(1 << 20, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let token = CancellationToken::default();
        let held = controller.admit(configured, &token).unwrap();
        let (sent, received) = std::sync::mpsc::channel();
        let before = controller.snapshot().memory;
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                let result =
                    controller.with_resources(resources(1 << 19, 1), &token, |_, _| Ok(()));
                sent.send(result).unwrap();
            });
            let end = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while controller.0.operations.waiting() == 0 && std::time::Instant::now() < end {
                std::thread::yield_now();
            }
            let queued = controller.0.operations.waiting();
            let refused = controller.with_consumer_wait(|| {
                controller.with_consumer_wait(|| Ok(()))?;
                // The inner guard must restore the outer wait. A caller
                // arriving now also has to get an immediate refusal.
                scope
                    .spawn(|| {
                        let bounded = token.with_deadline(
                            std::time::Instant::now() + std::time::Duration::from_secs(5),
                        );
                        let later = controller.with_resources(configured, &bounded, |_, _| Ok(()));
                        assert!(
                            later
                                .unwrap_err()
                                .to_string()
                                .contains("incremental consumer")
                        );
                    })
                    .join()
                    .unwrap();
                Ok(received.recv_timeout(std::time::Duration::from_secs(5)))
            });
            let during = controller.snapshot().memory;
            drop(held);
            worker.join().unwrap();
            assert_eq!(queued, 1);
            let error = refused.unwrap().unwrap().unwrap_err();
            assert!(error.to_string().contains("incremental consumer"));
            assert_eq!(during, before);
        });
        assert_eq!(controller.0.operations.waiting(), 0);
        assert!(!ResidentOperationDependency::capture().nested);
        controller
            .with_resources(configured, &token, |_, _| Ok(()))
            .unwrap();
    }

    #[test]
    fn mixed_admission_controller_unwind_does_not_leave_thread_state_or_admit_more_work() {
        let configured = resources(4096, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let token = CancellationToken::default();
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _running = controller.admit(configured, &token).unwrap();
            panic!("operation fixture unwind");
        }));
        assert!(unwound.is_err());
        assert!(!ResidentOperationDependency::capture().nested);
        assert!(
            controller
                .admit(configured, &token)
                .err()
                .unwrap()
                .to_string()
                .contains("admission poisoned")
        );
        let next = ConfigurableResidentSession::new(configured).unwrap();
        next.with_resources(configured, &token, |_, _| Ok(()))
            .unwrap();
    }

    #[test]
    fn queued_operation_cancels_without_waiting_for_the_running_call() {
        let configured = resources(1024, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let cancellation = CancellationToken::default();
        let _running = controller
            .0
            .operations
            .enter(&CancellationToken::default())
            .unwrap();
        std::thread::scope(|scope| {
            let (started, waiting) = std::sync::mpsc::channel();
            let (done, completed) = std::sync::mpsc::channel();
            let controller = controller.clone();
            let queued_cancellation = cancellation.clone();
            let queued = scope.spawn(move || {
                started.send(()).unwrap();
                let result: Result<()> =
                    controller.with_resources(configured, &queued_cancellation, |_, _| {
                        panic!("a cancelled queued operation must not consume input")
                    });
                done.send(result.is_err()).unwrap();
            });
            waiting.recv().unwrap();
            cancellation.cancel();
            assert!(
                completed
                    .recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap()
            );
            queued.join().unwrap();
        });
    }

    #[test]
    fn recursive_operation_refuses_and_releases_thread_ownership() {
        let configured = resources(1024, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        let cancellation = CancellationToken::default();
        assert!(controller.has_same_owner(&controller.clone()));
        assert!(!controller.has_same_owner(&ConfigurableResidentSession::new(configured).unwrap()));
        controller
            .with_resources(configured, &cancellation, |_, _| {
                let error = controller
                    .with_resources(configured, &cancellation, |_, _| -> Result<()> {
                        panic!("recursive producer callback must never execute");
                    })
                    .unwrap_err();
                assert!(error.to_string().contains("recursive calls"));
                Ok(())
            })
            .unwrap();
        controller
            .with_resources(configured, &cancellation, |_, _| Ok(()))
            .unwrap();
    }

    #[test]
    fn consumer_demand_wait_refuses_interleaved_work_and_releases_its_guard() {
        let configured = resources(1024, 1);
        let controller = ConfigurableResidentSession::new(configured).unwrap();
        assert!(controller.with_consumer_wait(|| Ok(())).is_err());
        std::thread::scope(|scope| {
            let (started, ready) = std::sync::mpsc::channel();
            let (release, released) = std::sync::mpsc::channel();
            let held = controller.clone();
            let worker = scope.spawn(move || {
                held.with_resources(configured, &CancellationToken::default(), |_, _| {
                    held.with_consumer_wait(|| {
                        started.send(()).unwrap();
                        released.recv().unwrap();
                        Err::<(), _>(resident_error("test consumer failure"))
                    })
                })
            });
            ready
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap();
            let (reported, result) = std::sync::mpsc::channel();
            let queued = controller.clone();
            let attempted = scope.spawn(move || {
                let outcome =
                    queued.with_resources(configured, &CancellationToken::default(), |_, _| Ok(()));
                reported.send(outcome).unwrap();
            });
            let outcome = result.recv_timeout(std::time::Duration::from_secs(5));
            // Release even on timeout so the test never strands its own worker.
            release.send(()).unwrap();
            attempted.join().unwrap();
            let error = outcome.unwrap().unwrap_err();
            assert!(error.to_string().contains("incremental consumer"));
            assert!(worker.join().unwrap().is_err());
        });
        controller
            .with_resources(configured, &CancellationToken::default(), |_, _| Ok(()))
            .unwrap();
    }

    #[test]
    fn crossed_session_callbacks_never_wait_while_holding_each_others_grants() {
        let configured = resources(1024, 1);
        let left = ConfigurableResidentSession::new(configured).unwrap();
        let right = ConfigurableResidentSession::new(configured).unwrap();
        let cancellation = CancellationToken::default();
        std::thread::scope(|scope| {
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let (reported, results) = std::sync::mpsc::channel();
            let workers = [(left.clone(), right.clone()), (right.clone(), left.clone())]
                .into_iter()
                .map(|(outer, inner)| {
                    let barrier = Arc::clone(&barrier);
                    let reported = reported.clone();
                    let cancellation = cancellation.clone();
                    scope.spawn(move || {
                        outer.with_resources(configured, &cancellation, |_, _| {
                            barrier.wait();
                            let outcome =
                                inner.with_resources(configured, &cancellation, |_, _| Ok(()));
                            reported.send(outcome).unwrap();
                            // Both outer grants remain held until both attempts end.
                            barrier.wait();
                            Ok(())
                        })
                    })
                })
                .collect::<Vec<_>>();
            let first = results.recv_timeout(std::time::Duration::from_secs(5));
            let second = results.recv_timeout(std::time::Duration::from_secs(5));
            if first.is_err() || second.is_err() {
                cancellation.cancel();
            }
            for worker in workers {
                worker.join().unwrap().unwrap();
            }
            for outcome in [first.unwrap(), second.unwrap()] {
                assert!(
                    outcome
                        .unwrap_err()
                        .to_string()
                        .contains("nested operation cannot wait")
                );
            }
        });
        left.with_resources(configured, &CancellationToken::default(), |_, _| {
            right.with_resources(configured, &CancellationToken::default(), |_, _| Ok(()))
        })
        .unwrap();
    }
}
