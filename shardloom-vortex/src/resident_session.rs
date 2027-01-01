//! Caller-owned native readers, prepared operations, and actual array results.
//!
//! This initial resident surface supports metadata count and bounded projection.
//! It does not cache query answers or imply resident support for other operators.

use std::{
    fs::Metadata,
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

use futures::{FutureExt as _, future::BoxFuture};

// Bound each added local extent by useful request bytes while preserving
// adjacent reads. The allocator and operation grant own the resulting backing.
const COALESCING_AMPLIFICATION_LIMIT: std::num::NonZeroU64 = std::num::NonZeroU64::new(4).unwrap();
#[cfg(all(feature = "vortex-local-primitives", unix))]
use shardloom_core::native_file_scan::NativeFileScanEvidence;
use shardloom_core::{FloatPolicy, RecursionLimit, Result, ShardLoomError};
use shardloom_exec::compute_pool::{CancellationToken, ComputePool};
use shardloom_exec::live_memory::{Budgeted, LiveMemoryPool, LiveMemorySnapshot, MemoryLease};
use vortex::{
    VortexSessionDefault as _,
    array::{
        ArrayRef, VortexSessionExecute as _,
        dtype::DType,
        memory::{HostAllocatorRef, HostMemorySessionExt as _},
    },
    buffer::Alignment,
    error::{VortexResult, vortex_err},
    expr::{root, select},
    file::{OpenOptionsSessionExt as _, VortexFile},
    io::{
        CoalesceConfig, VortexReadAt,
        runtime::{BlockingRuntime as _, Handle, current::CurrentThreadRuntime},
        session::RuntimeSessionExt as _,
    },
    session::VortexSession,
};

use crate::owned_buffers::ReservedHostAllocator;

use crate::resident_worker_group::ResidentWorkerGroup;
use crate::source_identity::FileGeneration;
pub(crate) use crate::source_identity::SourceIdentity;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
#[path = "resident_columnar_coverage.rs"]
pub(crate) mod columnar_coverage;
#[path = "resident_exclusive_admission.rs"]
mod exclusive_admission;
#[path = "resident_execution_context.rs"]
mod execution_context;
#[cfg(all(unix, feature = "vortex-local-primitives"))]
pub(crate) use execution_context::WorkerContextScope;
#[cfg(unix)]
pub(crate) use execution_context::WorkerExecutionDelta;
#[path = "resident_io_ownership.rs"]
mod io_ownership;
#[path = "resident_admission.rs"]
mod serving_admission;
#[cfg(unix)]
#[path = "resident_source_segment_cache.rs"]
mod source_segment_cache;
pub use execution_context::{NativeExecutionContext, ResidentCallTiming};
/// A borrowed native batch consumer, keeping upstream array details inside the
/// Vortex adapter while sharing the producer's admitted resource context.
pub type NativeBatchConsumer<'a> =
    dyn FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()> + 'a;
pub use io_ownership::ResidentIoSnapshot;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
#[path = "resident_local_read.rs"]
mod local_read;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
pub(crate) use local_read::{LocalReadMetrics, OwnedLocalRead};
use serving_admission::CallClass;
pub use serving_admission::{ResidentAdmissionSnapshot, ResidentServingPolicy};

#[path = "resident_operation_resources.rs"]
mod operation_resources;
pub use operation_resources::{
    ConfigurableResidentSession, ResidentOperationAdmission, ResidentOperationDependency,
};

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "resident_result_json.rs"]
mod result_json;

#[cfg(all(
    feature = "vortex-local-primitives",
    feature = "vortex-write",
    feature = "universal-format-io",
    unix
))]
#[path = "resident_result_arrow.rs"]
mod result_arrow;
#[cfg(all(
    feature = "vortex-local-primitives",
    feature = "vortex-write",
    feature = "universal-format-io",
    unix
))]
pub(crate) use result_arrow::serialize_array_arrow_ipc;
#[cfg(all(
    feature = "vortex-local-primitives",
    feature = "vortex-write",
    feature = "universal-format-io",
    unix
))]
pub use result_arrow::{
    NativeArrowBatchDelivery, NativeArrowBatchStream, NativeArrowExportReport,
    SerializedArrowIpcBatch,
};

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "resident_segment_prefetch.rs"]
pub(crate) mod segment_prefetch;
#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "resident_segment_reuse.rs"]
pub(crate) mod segment_reuse;

/// Only the terminal native error boundary may request an uncached replay.
/// Counter deltas or error-message contents are never used to classify it.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) struct SegmentReuseAttempt {
    enabled: bool,
    retry_requested: bool,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl SegmentReuseAttempt {
    pub(crate) fn request_uncached_retry(&mut self, error: &vortex::error::VortexError) -> bool {
        if self.enabled && crate::owned_buffers::is_owned_reservation_denial(error) {
            self.retry_requested = true;
            true
        } else {
            false
        }
    }
}

struct RuntimeOwner {
    session: VortexSession,
    float_policy: FloatPolicy,
    recursion_limit: RecursionLimit,
    runtime: CurrentThreadRuntime,
    _workers: ResidentWorkerGroup,
    admission: exclusive_admission::ExclusiveAdmission,
    serving: Option<Arc<serving_admission::Admission>>,
    io_budget: Option<Arc<io_ownership::IoBudget>>,
    memory: LiveMemoryPool,
    parallelism: usize,
    configured_parallelism: Option<AtomicUsize>,
    compute_pool: Mutex<Option<Arc<ComputePool>>>,
    provider_background_workers: usize,
    opens: AtomicU64,
    executions: AtomicU64,
    next_operation: AtomicU64,
    #[cfg(unix)]
    source_segments: Arc<source_segment_cache::Store>,
}

impl RuntimeOwner {
    fn cpu_limit(&self) -> usize {
        self.configured_parallelism
            .as_ref()
            .map_or(self.parallelism, |limit| limit.load(Ordering::Acquire))
    }

    #[cfg(feature = "vortex-local-primitives")]
    pub(super) fn shared_compute_pool(
        &self,
        requested_parallelism: usize,
    ) -> Result<Option<Arc<ComputePool>>> {
        let target = requested_parallelism.min(self.cpu_limit());
        if target <= 1 {
            return Ok(None);
        }
        let needed_workers = target - 1;
        let required_bytes = self.memory.snapshot().limit_bytes;
        if required_bytes == 0 {
            return Ok(None);
        }
        let mut guard = self
            .compute_pool
            .lock()
            .map_err(|_| resident_error("session compute pool lock poisoned"))?;
        if let Some(existing) = guard.as_ref()
            && existing.worker_count() >= needed_workers
            && required_bytes <= existing.queue_byte_limit()
            && !existing.snapshot().queue_closed
        {
            return Ok(Some(Arc::clone(existing)));
        }
        let workers = self.cpu_limit().saturating_sub(1).max(needed_workers);
        let queue_limit = workers.saturating_mul(16).clamp(32, 256);
        let pool = Arc::new(ComputePool::new(
            workers,
            queue_limit,
            required_bytes,
            self.memory.clone(),
        )?);
        *guard = Some(Arc::clone(&pool));
        Ok(Some(pool))
    }
}

/// A session shares provider registries and runtime workers across prepared calls.
/// Ordinary sessions serialize calls. Explicit serving sessions admit concurrent
/// work within shared CPU, queue and I/O limits; there is no hidden global.
#[derive(Clone)]
pub struct ResidentVortexSession(Arc<RuntimeOwner>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResidentSessionSnapshot {
    pub prepared_source_opens: u64,
    pub completed_executions: u64,
    pub provider_background_workers: usize,
    /// Actual executor grant, not measured concurrent lane utilization.
    pub admitted_max_parallelism: usize,
    pub memory: LiveMemorySnapshot,
    /// First live balance of the reported configurable allocation, when admitted.
    pub allocation_admission: Option<shardloom_exec::live_memory::AllocationAdmission>,
    /// Shared optional source state; its credits are included in `memory`.
    pub source_segment_cache:
        Option<shardloom_core::native_file_scan::NativeSourceSegmentCacheSnapshot>,
    #[cfg(test)]
    pub(crate) columnar_coverage_bytes: u64,
}

#[cfg(all(test, feature = "vortex-write"))]
impl ResidentSessionSnapshot {
    /// Query-lifetime checks exclude only the separately credited optional
    /// session source caches. Total reservations, pressure tests and final
    /// teardown still use `memory.reserved_bytes`; cache lifecycle tests
    /// verify these owners directly.
    pub(crate) fn reserved_without_source_segment_cache(self) -> u64 {
        let cache_bytes = self
            .source_segment_cache
            .map_or(0, |cache| {
                assert!(!cache.counters_overflowed);
                cache
                    .table_reserved_bytes
                    .checked_add(cache.retained_capacity_bytes)
                    .expect("cache ownership overflow")
            })
            .checked_add(self.columnar_coverage_bytes)
            .expect("cache ownership overflow");
        self.memory
            .reserved_bytes
            .checked_sub(cache_bytes)
            .expect("cache ownership exceeds total reservation")
    }
}

impl ResidentVortexSession {
    #[cfg(all(feature = "native-binary-objects", unix))]
    pub(crate) fn binary_object_arena(&self) -> Result<crate::binary_object::Arena> {
        crate::binary_object::Arena::get(&self.0.session)
    }

    /// Immutable semantics shared by this owner's prepared plans and results.
    #[must_use]
    pub fn float_policy(&self) -> FloatPolicy {
        self.0.float_policy
    }

    /// Immutable recursive-work bound, independent of the session's memory grant.
    #[must_use]
    pub fn recursion_limit(&self) -> RecursionLimit {
        self.0.recursion_limit
    }

    pub(crate) fn memory(&self) -> &LiveMemoryPool {
        &self.0.memory
    }

    /// Share the existing reservation owner with an input/output adapter. The
    /// returned handle grants no additional capacity and retains the same pool.
    #[must_use]
    pub fn shared_memory_pool(&self) -> LiveMemoryPool {
        self.0.memory.clone()
    }

    /// Reserve temporary input framing/conversion storage under this session's
    /// grant before demanding or allocating it. The adapter must retain the
    /// returned lease until its temporary storage is released. This does not
    /// execute a query, admit another operation or account for caller memory.
    /// # Errors
    /// Rejects a reservation that exceeds the remaining shared grant.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub fn reserve_input_scratch(
        &self,
        bytes: u64,
    ) -> Result<shardloom_exec::live_memory::MemoryLease> {
        self.0.memory.reserve(bytes)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn parallelism(&self) -> usize {
        self.0.cpu_limit()
    }

    /// Report-based primitive paths call this only after successful native work,
    /// final source validation and I/O drain. A blocked report is not completion.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn record_completed_execution(&self) {
        self.0.executions.fetch_add(1, Ordering::Relaxed);
    }

    /// Array-backed queries share the same outer admission and completion
    /// accounting as file queries, without asserting a filesystem generation.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_owned_execution<T>(
        &self,
        cancellation: &CancellationToken,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        let result = self.with_native_execution_context(cancellation, execute)?;
        self.0.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_owned_execution_drivers<T>(
        &self,
        context: &NativeExecutionContext<'_>,
        restore_drivers: bool,
        execute: impl FnOnce() -> Result<T>,
    ) -> Result<(T, usize)> {
        self.validate_execution_context(context)?;
        context.check_general_execution()?;
        let (workers, assigned) = context.provider_drivers(restore_drivers)?;
        let result = execute();
        drop(workers);
        context.check_cancelled()?;
        Ok((result?, assigned))
    }

    /// Package an array already completed inside this session's admitted source
    /// execution. Its producer reserved metadata before allocation and attached
    /// payload credits through our allocator. This does not execute or lock.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn own_completed_array(
        &self,
        array: ArrayRef,
        ownership: shardloom_exec::live_memory::MemoryLease,
    ) -> Result<OwnedVortexResultBatch> {
        let rows = u64::try_from(array.len()).map_err(native_error)?;
        let logical_buffer_bytes = array.nbytes();
        if rows > 65_536
            || logical_buffer_bytes > 8 * 1024 * 1024
            || ownership.bytes() < std::mem::size_of::<ArrayRef>() as u64
        {
            return Err(resident_error(
                "completed aggregate exceeds output ownership admission",
            ));
        }
        Ok(OwnedVortexResultBatch {
            dtype: array.dtype().clone(),
            arrays: Budgeted::new(vec![array], ownership),
            runtime: Arc::clone(&self.0),
            rows,
            logical_buffer_bytes,
            file_scan_evidence: NativeFileScanEvidence::default(),
            _file_scan_metadata: None,
        })
    }

    /// Retain already completed batches without combining or copying their buffers.
    /// Output size is admitted by the buffers' existing credits; a small-result
    /// consumer applies its own row and representation bounds before this transfer.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn own_completed_arrays(
        &self,
        arrays: Vec<ArrayRef>,
        ownership: shardloom_exec::live_memory::MemoryLease,
    ) -> Result<OwnedVortexResultBatch> {
        let dtype = arrays
            .first()
            .ok_or_else(|| resident_error("completed result has no schema"))?
            .dtype()
            .clone();
        let mut rows = 0_u64;
        let mut logical_buffer_bytes = 0_u64;
        for array in &arrays {
            if array.dtype() != &dtype {
                return Err(resident_error("completed result batch schemas differ"));
            }
            rows = rows
                .checked_add(u64::try_from(array.len()).map_err(native_error)?)
                .ok_or_else(|| resident_error("completed result row count overflow"))?;
            logical_buffer_bytes = logical_buffer_bytes
                .checked_add(array.nbytes())
                .ok_or_else(|| resident_error("completed result byte count overflow"))?;
        }
        if !self.memory().owns(&ownership)
            || ownership.bytes() < (arrays.capacity() * std::mem::size_of::<ArrayRef>()) as u64
        {
            return Err(resident_error(
                "completed result exceeds output ownership admission",
            ));
        }
        Ok(OwnedVortexResultBatch {
            dtype,
            arrays: Budgeted::new(arrays, ownership),
            runtime: Arc::clone(&self.0),
            rows,
            logical_buffer_bytes,
            file_scan_evidence: NativeFileScanEvidence::default(),
            _file_scan_metadata: None,
        })
    }

    /// A scalar count remains an encoded constant, with its schema, wrappers and
    /// one-element array container reserved before construction. The reservation
    /// follows the result even after its source and prepared operation are gone.
    /// # Errors
    /// Rejects cancellation and insufficient shared capacity. This performs no
    /// query and does not certify the origin of the supplied scalar value.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub fn own_count_result(
        &self,
        count: u64,
        cancellation: &CancellationToken,
    ) -> Result<OwnedVortexResultBatch> {
        use vortex::array::{
            IntoArray as _,
            arrays::{ConstantArray, StructArray},
            dtype::FieldNames,
            validity::Validity,
        };
        cancellation.check()?;
        let ownership =
            crate::native_payload_schema::reserve_names(self.memory(), 1, |_| "count_all")?;
        let array = StructArray::try_new(
            FieldNames::from(vec!["count_all"]),
            vec![ConstantArray::new(count, 1).into_array()],
            1,
            Validity::NonNullable,
        )
        .map_err(native_error)?
        .into_array();
        cancellation.check()?;
        self.own_completed_arrays(vec![array], ownership)
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(crate) fn with_native_session<T>(
        &self,
        execute: impl FnOnce(&VortexSession, &CurrentThreadRuntime) -> Result<T>,
    ) -> Result<T> {
        let _context = self
            .0
            .enter(CallClass::General, CancellationToken::default())?;
        execute(&self.0.session, &self.0.runtime)
    }

    /// Admit construction work without recording a completed query. Nested
    /// operators borrow the supplied context instead of reacquiring admission.
    #[cfg(all(
        any(feature = "vortex-write", feature = "vortex-local-primitives"),
        unix
    ))]
    pub(crate) fn with_native_execution_context<T>(
        &self,
        cancellation: &CancellationToken,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        let context = self.0.enter(CallClass::General, cancellation.clone())?;
        Self::finish_construction(&context, execute)
    }

    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        feature = "universal-format-io",
        unix
    ))]
    pub(crate) fn try_with_input_workers(
        &self,
        cancellation: &CancellationToken,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<()> {
        if let Some(context) = self.0.try_enter_construction(cancellation)? {
            Self::finish_construction(&context, execute)?;
        }
        Ok(())
    }

    #[cfg(all(
        any(feature = "vortex-write", feature = "vortex-local-primitives"),
        unix
    ))]
    fn finish_construction<T>(
        context: &NativeExecutionContext<'_>,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        let result = execute(context);
        let completion = context.finish_opened_sources();
        let result = result?;
        completion?;
        context.complete_segment_reuse()?;
        Ok(result)
    }

    /// One call owns every source generation through the final consumer and I/O
    /// drain. A borrowed operator must use this same context for each file view.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_sources_execution<T>(
        &self,
        sources: &[PreparedVortexSource],
        cancellation: &CancellationToken,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        let result = self.with_native_execution_context(cancellation, |context| {
            let result = self.with_admitted_sources_execution(sources, context, execute)?;
            context.drain_io();
            self.validate_sources(sources, context)?;
            Ok(result)
        })?;
        self.0.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }

    pub(crate) fn with_admitted_sources_execution<T>(
        &self,
        sources: &[PreparedVortexSource],
        context: &NativeExecutionContext<'_>,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        self.validate_sources(sources, context)?;
        let result = execute(context)?;
        self.validate_sources(sources, context)?;
        Ok(result)
    }

    fn validate_sources(
        &self,
        sources: &[PreparedVortexSource],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.validate_execution_context(context)?;
        context.check_general_execution()?;
        for source in sources {
            context.check_cancelled()?;
            if !Arc::ptr_eq(&self.0, &source.0.runtime) {
                return Err(resident_error("source belongs to a different session"));
            }
            source.validate_generation()?;
        }
        Ok(())
    }

    /// Borrow the file views for an already admitted partitioned operation.
    /// Repeated declarations of one owner keep their logical positions while
    /// sharing its view. Distinct preparations (even of one path) stay separate.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_partition_file_views<T>(
        &self,
        sources: &[PreparedVortexSource],
        context: &NativeExecutionContext<'_>,
        execute: impl FnOnce(&[PartitionFileView<'_>]) -> Result<T>,
    ) -> Result<T> {
        self.validate_execution_context(context)?;
        context.check_general_execution()?;
        // Cover the temporary index, lease handles and ordered references.
        // Each checkout separately owns its runtime layout and segment credit.
        let _metadata = context.memory().reserve(
            (sources.len() as u64)
                .saturating_mul(512)
                .saturating_add(4096),
        )?;
        let mut slots = std::collections::HashMap::with_capacity(sources.len());
        let mut leases = Vec::with_capacity(sources.len());
        let mut positions = Vec::with_capacity(sources.len());
        for source in sources {
            context.check_cancelled()?;
            if !source.same_session_owner(self) {
                return Err(resident_error("source belongs to a different session"));
            }
            let key = Arc::as_ptr(&source.0);
            let (slot, first) = match slots.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => *entry.get(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    context.register_native_file_scan_source(source)?;
                    let position = (leases.len(), positions.len());
                    leases.push(context.checkout_file_view(
                        &source.0.layout_slots,
                        &source.0.file,
                        source.0.identity.as_ref(),
                    )?);
                    entry.insert(position);
                    position
                }
            };
            positions.push((source.held_file_path()?, slot, first));
        }
        let result = {
            let views = positions
                .into_iter()
                .map(|(path, slot, first)| PartitionFileView {
                    path,
                    file: leases[slot].file(),
                    first,
                })
                .collect::<Vec<_>>();
            execute(&views)
        };
        for lease in &mut leases {
            lease.detach_operation();
        }
        let validation = self.validate_sources(sources, context);
        if validation.is_ok() {
            for lease in &mut leases {
                if result.is_ok() {
                    lease.mark_completed();
                } else {
                    lease.preserve_if_previously_completed_and_healthy();
                }
            }
        }
        let value = result?;
        validation?;
        Ok(value)
    }

    /// Reject a borrowed grant from another session before construction or I/O.
    pub(crate) fn validate_execution_context(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !context.belongs_to(&self.0) {
            return Err(resident_error(
                "native execution context belongs to a different session",
            ));
        }
        context.check_cancelled()
    }

    #[cfg(unix)]
    pub(crate) fn worker_execution_scope(
        &self,
        context: &NativeExecutionContext<'_>,
        cancellation: CancellationToken,
    ) -> Result<execution_context::WorkerContextScope> {
        execution_context::WorkerContextScope::from_context(
            Arc::clone(&self.0),
            context,
            cancellation,
        )
    }

    /// Only engine-constructed immutable segment sources may enter here.
    #[cfg(all(feature = "vortex-write", unix))]
    pub(crate) fn prepare_immutable_file(&self, file: VortexFile) -> PreparedVortexSource {
        let layout_slots = Arc::new(execution_context::ResidentLayoutSlotPool::default());
        #[cfg(unix)]
        self.0
            .source_segments
            .register_layout_pool(Arc::downgrade(&layout_slots));
        PreparedVortexSource::new(Arc::new(PreparedSourceOwner {
            file,
            identity: None,
            runtime: Arc::clone(&self.0),
            layout_slots,
            #[cfg(all(feature = "universal-format-io", unix))]
            preparation: None,
        }))
    }

    #[cfg(unix)]
    pub(crate) fn native_allocator(&self) -> HostAllocatorRef {
        self.0.session.host_allocator()
    }

    /// Complete an admitted native array operation using this session's execution
    /// context. The producer must own its buffers through this session allocator;
    /// this is not an admission path for arbitrary externally allocated arrays.
    #[cfg(unix)]
    pub(crate) fn execute_owned_array(
        &self,
        max_rows: u64,
        max_output_bytes: u64,
        execute: impl FnOnce(&VortexSession) -> Result<ArrayRef>,
    ) -> Result<OwnedVortexResultBatch> {
        let _context = self
            .0
            .enter(CallClass::General, CancellationToken::default())?;
        let ownership = self
            .0
            .memory
            .reserve(std::mem::size_of::<ArrayRef>() as u64)?;
        let array = execute(&self.0.session)?;
        let rows = u64::try_from(array.len()).map_err(native_error)?;
        let logical_buffer_bytes = array.nbytes();
        if rows > max_rows || logical_buffer_bytes > max_output_bytes {
            return Err(resident_error("projection exceeds completed output bounds"));
        }
        let result = OwnedVortexResultBatch {
            dtype: array.dtype().clone(),
            arrays: Budgeted::new(vec![array], ownership),
            runtime: Arc::clone(&self.0),
            rows,
            logical_buffer_bytes,
            file_scan_evidence: NativeFileScanEvidence::default(),
            _file_scan_metadata: None,
        };
        self.0.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }

    /// Create a resident session. The same caller and background grant
    /// serves provider scans and relational workers in successive stages.
    /// # Errors
    /// Rejects empty memory or CPU budgets. File generation checks currently
    /// require Unix device/inode/change-time identity; other hosts fail explicitly.
    pub fn new(memory_bytes: u64, max_parallelism: usize) -> Result<Self> {
        Self::with_cpu_driver_policy(memory_bytes, max_parallelism, true)
    }

    /// Only operations which dedicate the entire session to provider work
    /// may retain drivers between calls. These lanes cannot be lent again.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn for_provider(memory_bytes: u64, max_parallelism: usize) -> Result<Self> {
        Self::with_cpu_driver_policy(memory_bytes, max_parallelism, false)
    }

    /// Create a session with an explicit immutable floating domain.
    /// # Errors
    /// Rejects invalid resource declarations or native runtime construction.
    pub fn new_with_float_policy(
        memory_bytes: u64,
        max_parallelism: usize,
        float_policy: FloatPolicy,
    ) -> Result<Self> {
        Self::new_with_policies(
            memory_bytes,
            max_parallelism,
            float_policy,
            RecursionLimit::default(),
        )
    }

    /// Create a session with explicit floating semantics and recursive-work policy.
    /// # Errors
    /// Rejects invalid resource declarations or native runtime construction.
    pub fn new_with_policies(
        memory_bytes: u64,
        max_parallelism: usize,
        float_policy: FloatPolicy,
        recursion_limit: RecursionLimit,
    ) -> Result<Self> {
        Self::with_memory_pool_and_policies(
            LiveMemoryPool::new(memory_bytes)?,
            max_parallelism,
            true,
            float_policy,
            recursion_limit,
        )
    }

    /// Create a concurrent session with bounded per-class FIFO admission.
    /// General calls own `general_cpu_lanes` including the caller. When P >= 2,
    /// one CPU lane can remain available to metadata calls during general work.
    /// Drivers used by general operations are per-operation and join before the
    /// CPU grant is returned; this constructor creates no persistent CPU drivers.
    ///
    /// # Errors
    /// Rejects invalid CPU, memory, queue and I/O envelopes.
    pub fn with_serving_policy(
        memory_bytes: u64,
        max_parallelism: usize,
        policy: ResidentServingPolicy,
    ) -> Result<Self> {
        let mut session = Self::with_cpu_driver_policy(memory_bytes, max_parallelism, true)?;
        let owner = Arc::get_mut(&mut session.0)
            .ok_or_else(|| resident_error("new serving session is not uniquely owned"))?;
        owner.serving = Some(serving_admission::Admission::new(
            policy,
            owner.parallelism,
            &owner.memory,
        )?);
        owner.io_budget = Some(io_ownership::IoBudget::new(
            policy.max_io_requests,
            policy.max_io_bytes,
        ));
        owner.parallelism = policy.general_cpu_lanes;
        Ok(session)
    }

    #[must_use]
    pub fn admission_snapshot(&self) -> Option<ResidentAdmissionSnapshot> {
        self.0
            .serving
            .as_ref()
            .map(|admission| admission.snapshot())
    }

    #[must_use]
    pub fn io_snapshot(&self) -> Option<ResidentIoSnapshot> {
        self.0.io_budget.as_ref().map(|io| io.snapshot())
    }

    /// Stop accepting serving calls and release queued callers with cancellation
    /// errors. Already active calls retain their owners until they finish/drain.
    /// Ordinary exclusive sessions are unaffected.
    pub fn close_admission(&self) {
        if let Some(admission) = &self.0.serving {
            admission.close();
        }
    }

    /// The caller and its dedicated compute pool own the CPU budget. Provider
    /// progress runs only while the caller drives the runtime; positional I/O
    /// concurrency remains separately bounded by `max_io_parallelism`.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn for_external_cpu_pool(
        memory_bytes: u64,
        max_io_parallelism: usize,
    ) -> Result<Self> {
        Self::new(memory_bytes, max_io_parallelism)
    }

    fn with_cpu_driver_policy(
        memory_bytes: u64,
        max_parallelism: usize,
        external_cpu_pool: bool,
    ) -> Result<Self> {
        if max_parallelism == 0 {
            return Err(resident_error("parallelism must be greater than zero"));
        }
        let memory = LiveMemoryPool::new(memory_bytes)?;
        Self::with_memory_pool(memory, max_parallelism, external_cpu_pool)
    }

    fn with_memory_pool(
        memory: LiveMemoryPool,
        max_parallelism: usize,
        external_cpu_pool: bool,
    ) -> Result<Self> {
        Self::with_memory_pool_and_policies(
            memory,
            max_parallelism,
            external_cpu_pool,
            FloatPolicy::Strict,
            RecursionLimit::default(),
        )
    }

    fn with_memory_pool_and_policies(
        memory: LiveMemoryPool,
        max_parallelism: usize,
        external_cpu_pool: bool,
        float_policy: FloatPolicy,
        recursion_limit: RecursionLimit,
    ) -> Result<Self> {
        if max_parallelism == 0 {
            return Err(resident_error("parallelism must be greater than zero"));
        }
        let parallelism = shardloom_exec::compute_pool::bounded_cpu_parallelism(max_parallelism);
        let runtime = CurrentThreadRuntime::new();
        let provider_background_workers = if external_cpu_pool {
            0
        } else {
            parallelism - 1
        };
        let workers = ResidentWorkerGroup::new(&runtime, provider_background_workers)
            .map_err(native_error)?;
        let session = VortexSession::default()
            .with_handle(runtime.handle())
            .with_host_allocator(Arc::new(ReservedHostAllocator::new(memory.clone())));
        crate::native_provider_memory::install(&session, memory.clone());
        // This fixed control marker holds only a weak operation pointer, like
        // other session registries. Counted state and its credit are call-owned.
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let _ = session.clone().with_some(
            vortex::array::scalar_fn::builtin::compare::observation::CompareWork::default(),
        );
        crate::native_extensions::register(&session);
        #[cfg(all(feature = "native-binary-objects", unix))]
        crate::binary_object::Arena::install(&session, memory.clone())?;
        Ok(Self(Arc::new(RuntimeOwner {
            session,
            float_policy,
            recursion_limit,
            runtime,
            _workers: workers,
            admission: exclusive_admission::ExclusiveAdmission::default(),
            serving: None,
            io_budget: None,
            #[cfg(unix)]
            source_segments: source_segment_cache::Store::new(&memory)?,
            memory,
            parallelism,
            configured_parallelism: None,
            compute_pool: Mutex::new(None),
            provider_background_workers,
            opens: AtomicU64::new(0),
            executions: AtomicU64::new(0),
            next_operation: AtomicU64::new(0),
        })))
    }

    #[cfg(all(test, feature = "vortex-local-primitives"))]
    pub(crate) fn shared_compute_pool(
        &self,
        max_parallelism: usize,
    ) -> Result<Option<Arc<ComputePool>>> {
        self.0.shared_compute_pool(max_parallelism)
    }

    #[must_use]
    pub fn snapshot(&self) -> ResidentSessionSnapshot {
        let (memory, allocation_admission) = self.0.memory.snapshot_with_admission();
        ResidentSessionSnapshot {
            prepared_source_opens: self.0.opens.load(Ordering::Relaxed),
            completed_executions: self.0.executions.load(Ordering::Relaxed),
            provider_background_workers: self.0.provider_background_workers,
            admitted_max_parallelism: self.0.cpu_limit(),
            memory,
            allocation_admission,
            source_segment_cache: {
                #[cfg(unix)]
                {
                    Some(self.0.source_segments.snapshot())
                }
                #[cfg(not(unix))]
                {
                    None
                }
            },
            #[cfg(test)]
            columnar_coverage_bytes: {
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
                {
                    self.0
                        .source_segments
                        .columnar_coverage()
                        .and_then(columnar_coverage::Store::retained_bytes)
                        .unwrap_or(0)
                }
                #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io", unix)))]
                {
                    0
                }
            },
        }
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(crate) fn invalidate_columnar_generation(&self, source: &SourceIdentity) {
        if let Some(store) = self.0.source_segments.columnar_coverage() {
            store.invalidate(source);
        }
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(crate) fn register_discovery(
        &self,
        source: &Arc<SourceIdentity>,
        owner: std::sync::Weak<dyn shardloom_exec::live_memory::OptionalMemoryReclaimer>,
        limit: u64,
    ) -> Option<LiveMemoryPool> {
        self.0
            .source_segments
            .register_discovery(source, owner, limit)
    }

    /// Release optional session-retained caches without blocking on lock
    /// contention or affecting caller-owned retained results.
    pub fn reclaim_optional_memory(&self) {
        self.0.memory.reclaim_optional_memory();
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    /// Whether both handles retain the same runtime and native allocation owner.
    /// Equal numeric grants do not establish shared ownership.
    #[must_use]
    pub fn same_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    /// Open and validate an immutable file generation, retaining the same OS
    /// handle used by subsequent Vortex positional reads.
    ///
    /// # Errors
    /// Rejects inaccessible/nonregular files, unsupported generation identity,
    /// concurrent mutation, invalid Vortex files, and memory admission failures.
    pub fn prepare_file(&self, path: impl AsRef<Path>) -> Result<PreparedVortexSource> {
        self.prepare_file_with_cancellation(path, &CancellationToken::default())
    }

    /// Open a retained file under the complete operation's cancellation owner.
    /// Native I/O drains before returning or releasing its allocation.
    /// # Errors
    /// Returns cancellation, generation, input or admission failures. A token
    /// already cancelled refuses before file inspection or provider work.
    pub fn prepare_file_with_cancellation(
        &self,
        path: impl AsRef<Path>,
        cancellation: &CancellationToken,
    ) -> Result<PreparedVortexSource> {
        cancellation.check()?;
        let context = self.0.enter(CallClass::General, cancellation.clone())?;
        let identity = Arc::new(SourceIdentity::capture(path.as_ref())?);
        self.prepare_admitted_file(identity, &context, None)
    }

    // Only an independent preparation owns the end of its I/O scope. A
    // running scan keeps that grant open until the final consumer returns.
    fn prepare_admitted_file(
        &self,
        identity: Arc<SourceIdentity>,
        context: &NativeExecutionContext<'_>,
        scan_reader: Option<Arc<io_ownership::ReaderOwner>>,
    ) -> Result<PreparedVortexSource> {
        let cancellation = context.cancellation();
        cancellation.check()?;
        let retained = scan_reader.is_none();
        let input = identity.reader_scoped(
            self.0.session.host_allocator(),
            self.0.runtime.handle(),
            context.cpu_lanes(),
            context.io_scope(),
            scan_reader,
        );
        #[cfg(all(feature = "native-binary-objects", unix))]
        let footer = crate::binary_object::catalog::read_footer(Arc::clone(&identity), context)?;
        let options = self
            .0
            .session
            .open_options()
            .with_coalescing_amplification_limit(COALESCING_AMPLIFICATION_LIMIT)
            .with_layout_reader_cache();
        #[cfg(all(feature = "native-binary-objects", unix))]
        let options = options.with_footer(footer);
        let file = self
            .0
            .runtime
            .block_on(options.open(input))
            .map_err(native_error)?;
        #[cfg(all(feature = "native-binary-objects", unix))]
        let objects = crate::binary_object::catalog::prepare(&file, &identity, context)?;
        if retained {
            context.drain_io();
        }
        context.check_cancelled()?;
        identity.validate()?;
        cancellation.check()?;
        #[cfg(all(feature = "native-binary-objects", unix))]
        self.binary_object_arena()?
            .insert_batch(objects.value(), cancellation)?;
        self.0.opens.fetch_add(1, Ordering::Relaxed);
        let layout_slots = Arc::new(execution_context::ResidentLayoutSlotPool::default());
        #[cfg(unix)]
        self.0
            .source_segments
            .register_layout_pool(Arc::downgrade(&layout_slots));
        Ok(PreparedVortexSource::new(Arc::new(PreparedSourceOwner {
            file,
            identity: Some(identity),
            runtime: Arc::clone(&self.0),
            layout_slots,
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
            preparation: None,
        })))
    }
}

struct PreparedSourceOwner {
    file: VortexFile,
    // Engine-owned immutable memory needs no external pathname validation.
    identity: Option<Arc<SourceIdentity>>,
    runtime: Arc<RuntimeOwner>,
    layout_slots: Arc<execution_context::ResidentLayoutSlotPool>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    preparation: Option<Box<PreparedSourceProvenance>>,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
struct PreparedSourceProvenance {
    sources: Vec<Arc<crate::prepared_source_binding::LocalPreparationIdentity>>,
    _metadata: shardloom_exec::live_memory::MemoryLease,
}

impl PreparedSourceOwner {
    fn validate(&self) -> Result<()> {
        let result = (|| {
            self.identity
                .as_ref()
                .map_or(Ok(()), |identity| identity.validate())?;
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
            if let Some(preparation) = &self.preparation {
                for source in &preparation.sources {
                    source.validate_generation()?;
                }
            }
            Ok(())
        })();
        #[cfg(unix)]
        if result.is_err() {
            self.layout_slots.clear();
            if let Some(identity) = &self.identity {
                self.runtime
                    .source_segments
                    .invalidate_source(identity, true);
            }
        }
        #[cfg(not(unix))]
        if result.is_err() {
            self.layout_slots.clear();
        }
        result
    }
}

impl Drop for PreparedSourceOwner {
    fn drop(&mut self) {
        self.layout_slots.clear();
        #[cfg(unix)]
        if let Some(identity) = &self.identity {
            self.runtime
                .source_segments
                .invalidate_source(identity, false);
        }
    }
}

#[derive(Clone)]
pub struct PreparedVortexSource(
    Arc<PreparedSourceOwner>,
    #[cfg(all(feature = "vortex-local-primitives", unix))] Option<Arc<SourceAlias>>,
);

/// A logical partition and the first position held by this exact owner.
/// Separate admissions of one path never establish shared row identity.
#[cfg(all(feature = "vortex-local-primitives", unix))]
#[derive(Clone, Copy)]
pub(crate) struct PartitionFileView<'a> {
    pub(crate) path: &'a Path,
    pub(crate) file: &'a VortexFile,
    pub(crate) first: usize,
}

// Keep alias validation local to the declaration. A changed alias invalidates
// that binding and its clones, without invalidating a different name that
// still refers to the original generation or opening a second reader.
#[cfg(all(feature = "vortex-local-primitives", unix))]
struct SourceAlias {
    name: crate::source_identity::GenerationPath,
    _metadata: MemoryLease,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "resident_file_evidence.rs"]
mod file_evidence;
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) use file_evidence::contract_bytes as native_scan_contract_bytes;

impl PreparedVortexSource {
    fn new(owner: Arc<PreparedSourceOwner>) -> Self {
        Self(
            owner,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            None,
        )
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn has_file_generation(&self) -> bool {
        self.0.identity.is_some()
    }

    /// Offer overlap only for one immutable file and its own generation.
    /// Explicit preparations have additional publication dependencies.
    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        feature = "universal-format-io",
        unix
    ))]
    pub(crate) fn complete_output_rows(&self) -> Option<usize> {
        (self.has_file_generation() && self.0.preparation.is_none())
            .then(|| usize::try_from(self.file().row_count()).ok())
            .flatten()
    }

    /// Retain explicit compatibility preparation generations on this native owner.
    /// Every clone shares their validation, writer alias checks and memory credit.
    /// Persisted Vortex inputs without this attachment remain independent sources.
    ///
    /// # Errors
    /// Rejects changed identities, more than 128 preparations, insufficient memory,
    /// and attachment after the source has already been shared or bound.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub fn with_preparation_sources(
        mut self,
        sources: Vec<Arc<crate::prepared_source_binding::LocalPreparationIdentity>>,
    ) -> Result<Self> {
        if sources.is_empty() {
            return Ok(self);
        }
        if sources.len() > 128 {
            return Err(resident_error(
                "source preparation exceeds 128 compatibility sources",
            ));
        }
        let owner = Arc::get_mut(&mut self.0).ok_or_else(|| {
            resident_error("source preparation must be attached before sharing the source")
        })?;
        if owner.preparation.is_some() {
            return Err(resident_error(
                "source preparation has already been attached",
            ));
        }
        owner.validate()?;
        // Bound each <=64-KiB binding, two digests, descriptor and owner metadata.
        let metadata = owner
            .runtime
            .memory
            .reserve(sources.len() as u64 * 131_072)?;
        for source in &sources {
            source.validate_generation()?;
        }
        owner.preparation = Some(Box::new(PreparedSourceProvenance {
            sources,
            _metadata: metadata,
        }));
        Ok(self)
    }

    /// Retain the source's existing owner without creating a second runtime.
    pub(crate) fn retained_session(&self) -> ResidentVortexSession {
        ResidentVortexSession(Arc::clone(&self.0.runtime))
    }

    /// Report whether this source shares the same native runtime owner as `session`.
    #[must_use]
    pub fn same_session_owner(&self, session: &ResidentVortexSession) -> bool {
        Arc::ptr_eq(&self.0.runtime, &session.0)
    }

    /// Match prior file admission to the generation held by this native reader,
    /// then validate both its descriptor and current path. This performs no
    /// payload read, provider open, or query execution.
    ///
    /// # Errors
    /// Rejects nonregular or mismatched metadata, changed source generations,
    /// in-memory sources, and poisoned session admission.
    pub fn validate_file_metadata(&self, expected: &Metadata) -> Result<()> {
        let _context = self
            .0
            .runtime
            .enter(CallClass::Metadata, CancellationToken::default())?;
        self.validate_file_metadata_held(expected)
    }

    /// Retain the exact name used to bind an already-open file, including
    /// symlinks. A metadata match at prepare time alone would let a retargeted
    /// symlink continue to read the old file on subsequent calls.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn bind_file_path(
        self,
        absolute: &Path,
        context: Option<&NativeExecutionContext<'_>>,
    ) -> Result<Self> {
        self.bind_file_path_controlled(absolute, context, &CancellationToken::default())
    }

    /// An ordinary open has already admitted this name. Only a loader that
    /// returned another name needs to acquire alias metadata and keep it.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn bind_loaded_path(
        self,
        absolute: &Path,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        if self.has_file_name(absolute)? {
            self.validate_generation()?;
            return Ok(self);
        }
        self.bind_file_path_controlled(absolute, None, cancellation)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn has_file_name(&self, absolute: &Path) -> Result<bool> {
        Ok(absolute == self.file_identity()?.path()
            || self
                .1
                .as_ref()
                .is_some_and(|alias| alias.name.path == absolute))
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn bind_file_path_controlled(
        mut self,
        absolute: &Path,
        context: Option<&NativeExecutionContext<'_>>,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record_file_path_binding();
        let owner = self.retained_session();
        let _admission = if let Some(context) = context {
            owner.validate_execution_context(context)?;
            None
        } else {
            Some(owner.0.enter(CallClass::Metadata, cancellation.clone())?)
        };
        let identity = self.file_identity()?;
        self.validate_generation()?;
        if self.has_file_name(absolute)? {
            return Ok(self);
        }
        let metadata = self.0.runtime.memory.reserve(
            (std::mem::size_of::<SourceAlias>()
                + std::mem::size_of::<usize>() * 2
                + absolute.as_os_str().len()) as u64,
        )?;
        let name = crate::source_identity::GenerationPath::new(absolute.to_path_buf());
        name.validate(&identity.generation, None)?;
        self.1 = Some(Arc::new(SourceAlias {
            name,
            _metadata: metadata,
        }));
        Ok(self)
    }

    /// Physical identity for tracked reads. A request alias is validated
    /// separately and must never be substituted for the checked-out owner.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn held_file_path(&self) -> Result<&Path> {
        Ok(self.file_identity()?.path())
    }

    fn file_identity(&self) -> Result<&SourceIdentity> {
        self.0.identity.as_deref().ok_or_else(|| {
            resident_error("file metadata admission is not available for an in-memory source")
        })
    }

    fn validate_file_metadata_held(&self, expected: &Metadata) -> Result<()> {
        let identity = self.file_identity()?;
        if !expected.is_file() || FileGeneration::read(expected)? != identity.generation {
            return Err(resident_error(
                "prepared source does not match the admitted file generation",
            ));
        }
        self.validate_generation()
    }

    #[cfg(unix)]
    pub(crate) fn resource_limits(&self) -> (u64, usize) {
        (
            self.0.runtime.memory.snapshot().limit_bytes,
            self.0.runtime.cpu_limit(),
        )
    }

    /// Recheck the retained generation without reopening its data provider.
    /// # Errors
    /// Rejects a replaced, modified or inaccessible source/preparation input.
    pub fn validate_generation(&self) -> Result<()> {
        self.0.validate()?;
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        if let Some(alias) = &self.1 {
            alias
                .name
                .validate(&self.file_identity()?.generation, None)?;
        }
        Ok(())
    }

    /// Include hard links and symlinks when rejecting an input as a write target.
    /// # Errors
    /// Rejects inaccessible destination metadata and preparation-input aliases.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub fn aliases_file(&self, path: &Path) -> Result<bool> {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let Some(preparation) = &self.0.preparation {
            for source in &preparation.sources {
                source.validate_destination(path)?;
            }
        }
        let Some(identity) = &self.0.identity else {
            return Ok(false);
        };
        let metadata = match std::fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(native_error(error)),
        };
        let generation = FileGeneration::read(&metadata)?;
        Ok(generation.device == identity.generation.device
            && generation.inode == identity.generation.inode)
    }

    /// Cheap immutable-metadata preflight before optional duplicate planning.
    /// This neither visits children nor replaces execution generation validation.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn has_segment_reuse_field_root(&self) -> bool {
        self.0
            .file
            .footer()
            .layout()
            .is::<vortex::layout::layouts::struct_::Struct>()
    }

    /// Query-local reuse admission uses the exact lowered filter/projection and
    /// only this retained file's root/schema. It does not open or execute a scan.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn segment_reuse_policy(
        &self,
        predicate: &shardloom_core::PredicateExpr,
        projected_columns: &[shardloom_core::ColumnRef],
    ) -> Result<Option<segment_reuse::SegmentReusePolicy>> {
        let source = &self.0;
        let context = source
            .runtime
            .enter(CallClass::Metadata, CancellationToken::default())?;
        self.segment_reuse_policy_in_context(&context, predicate, projected_columns)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn segment_reuse_policy_in_context(
        &self,
        context: &NativeExecutionContext<'_>,
        predicate: &shardloom_core::PredicateExpr,
        projected_columns: &[shardloom_core::ColumnRef],
    ) -> Result<Option<segment_reuse::SegmentReusePolicy>> {
        self.retained_session()
            .validate_execution_context(context)?;
        let source = &self.0;
        self.validate_generation()?;
        let policy = segment_reuse::SegmentReusePolicy::for_scan(
            predicate,
            projected_columns,
            source.file.footer().layout().as_ref(),
            source.runtime.memory.snapshot().limit_bytes,
        );
        self.validate_generation()?;
        Ok(policy)
    }

    /// Drive native work under one source generation, allocator, and admission
    /// gate. Callers drain borrowed work inside the closure and expose output
    /// only after this method's final generation validation succeeds.
    /// Completed arrays may escape; native file/reader/scan owners must not.
    #[cfg(all(
        unix,
        any(
            test,
            all(feature = "vortex-local-primitives", feature = "universal-format-io")
        )
    ))]
    pub(crate) fn with_native_execution<T>(
        &self,
        execute: impl FnOnce(&VortexFile, &VortexSession, &CurrentThreadRuntime) -> Result<T>,
    ) -> Result<T> {
        self.with_native_execution_controlled(&CancellationToken::default(), |file, context| {
            execute(file, context.native_session(), context.runtime())
        })
    }

    /// Admit once; composed operators borrow this context instead of reacquiring
    /// the same session. CPU jobs must be joined inside the callback. The context
    /// closes and drains its native I/O before returning its CPU grant.
    #[cfg(all(
        unix,
        any(
            test,
            all(feature = "vortex-local-primitives", feature = "universal-format-io")
        )
    ))]
    pub(crate) fn with_native_execution_controlled<T>(
        &self,
        cancellation: &CancellationToken,
        execute: impl FnOnce(&VortexFile, &NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        let source = &self.0;
        let context = source
            .runtime
            .enter(CallClass::General, cancellation.clone())?;
        let result = self.with_admitted_native_execution(&context, execute)?;
        context.drain_io();
        context.check_cancelled()?;
        self.validate_generation()?;
        context.complete_segment_reuse()?;
        source.runtime.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }

    /// Compose another source/operator under the current operation grant.
    /// This neither reacquires admission nor reports a second completed call.
    pub(crate) fn with_admitted_native_execution<T>(
        &self,
        context: &NativeExecutionContext<'_>,
        execute: impl FnOnce(&VortexFile, &NativeExecutionContext<'_>) -> Result<T>,
    ) -> Result<T> {
        context.check_general_execution()?;
        if !context.belongs_to(&self.0.runtime) {
            return Err(resident_error(
                "native execution context belongs to a different session",
            ));
        }
        context.check_cancelled()?;
        self.validate_generation()?;
        let mut lease = context.checkout_file_view(
            &self.0.layout_slots,
            &self.0.file,
            self.0.identity.as_ref(),
        )?;
        let result = execute(lease.file(), context);
        lease.detach_operation();
        let cancelled = context.check_cancelled();
        let validated = self.validate_generation();
        if result.is_ok() && cancelled.is_ok() && validated.is_ok() {
            lease.mark_completed();
        } else if cancelled.is_ok() && validated.is_ok() {
            lease.preserve_if_previously_completed_and_healthy();
        }
        drop(lease);
        let value = result?;
        cancelled?;
        validated?;
        Ok(value)
    }

    /// Drive provider tasks when the operation has no dedicated compute pool,
    /// including when schema admission rejected the aggregate CPU pool.
    /// The caller must not create a second compute pool inside this callback.
    #[cfg(all(test, feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_native_execution_temporary_drivers<T>(
        &self,
        execute: impl FnOnce(&VortexFile, &VortexSession, &CurrentThreadRuntime) -> Result<T>,
    ) -> Result<(T, usize)> {
        self.with_native_execution_temporary_drivers_controlled(
            &CancellationToken::default(),
            execute,
        )
    }

    /// Drive one complete operation under the caller's cancellation token.
    /// Temporary drivers are bounded by its current grant and joined on return.
    #[cfg(all(test, feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_native_execution_temporary_drivers_controlled<T>(
        &self,
        cancellation: &CancellationToken,
        execute: impl FnOnce(&VortexFile, &VortexSession, &CurrentThreadRuntime) -> Result<T>,
    ) -> Result<(T, usize)> {
        let source = &self.0;
        let context = source
            .runtime
            .enter(CallClass::General, cancellation.clone())?;
        let result = self.with_admitted_native_execution_temporary_drivers(&context, execute)?;
        context.drain_io();
        context.check_cancelled()?;
        self.validate_generation()?;
        context.complete_segment_reuse()?;
        source.runtime.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_admitted_native_execution_temporary_drivers<T>(
        &self,
        context: &NativeExecutionContext<'_>,
        execute: impl FnOnce(&VortexFile, &VortexSession, &CurrentThreadRuntime) -> Result<T>,
    ) -> Result<(T, usize)> {
        context.check_general_execution()?;
        self.retained_session()
            .validate_execution_context(context)?;
        let source = &self.0;
        self.validate_generation()?;
        let (workers, assigned) = context.provider_drivers(true)?;
        let mut lease = context.checkout_file_view(
            &source.layout_slots,
            &source.file,
            source.identity.as_ref(),
        )?;
        let result = execute(
            lease.file(),
            &source.runtime.session,
            &source.runtime.runtime,
        );
        lease.detach_operation();
        drop(workers);
        let cancelled = context.check_cancelled();
        let validated = self.validate_generation();
        if result.is_ok() && cancelled.is_ok() && validated.is_ok() {
            lease.mark_completed();
        } else if cancelled.is_ok() && validated.is_ok() {
            lease.preserve_if_previously_completed_and_healthy();
        }
        drop(lease);
        let value = result?;
        cancelled?;
        validated?;
        Ok((value, assigned))
    }

    /// Reuse compressed segments only within this admitted native operation.
    /// The returned snapshot follows cache close; result-owned slices may still
    /// retain payload credit until their last owner drops. No query answers or
    /// layout readers survive in the cache for a subsequent prepared execution.
    #[cfg(all(
        test,
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        unix
    ))]
    pub(crate) fn with_native_execution_cached<T>(
        &self,
        policy: segment_reuse::SegmentReusePolicy,
        mut execute: impl FnMut(&VortexFile, &VortexSession, &CurrentThreadRuntime) -> Result<T>,
    ) -> Result<(T, segment_reuse::SegmentReuseSnapshot)> {
        self.with_native_execution_cached_retry(policy, |file, session, runtime, _| {
            execute(file, session, runtime)
        })
    }

    #[cfg(all(
        test,
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        unix
    ))]
    pub(crate) fn with_native_execution_cached_retry<T>(
        &self,
        policy: segment_reuse::SegmentReusePolicy,
        execute: impl FnMut(
            &VortexFile,
            &VortexSession,
            &CurrentThreadRuntime,
            &mut SegmentReuseAttempt,
        ) -> Result<T>,
    ) -> Result<(T, segment_reuse::SegmentReuseSnapshot)> {
        self.with_native_execution_cached_retry_with_drivers(policy, false, execute)
    }

    /// Temporary provider drivers are permitted only when the caller has
    /// rejected its dedicated compute pool. All driver creation and teardown
    /// occurs inside the existing source/session execution gate.
    #[cfg(all(test, feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_native_execution_cached_retry_with_drivers<T>(
        &self,
        policy: segment_reuse::SegmentReusePolicy,
        restore_provider_drivers: bool,
        execute: impl FnMut(
            &VortexFile,
            &VortexSession,
            &CurrentThreadRuntime,
            &mut SegmentReuseAttempt,
        ) -> Result<T>,
    ) -> Result<(T, segment_reuse::SegmentReuseSnapshot)> {
        let source = &self.0;
        let context = source
            .runtime
            .enter(CallClass::General, CancellationToken::default())?;
        let result = self.with_admitted_native_execution_cached_retry_with_drivers(
            &context,
            policy,
            restore_provider_drivers,
            execute,
        )?;
        context.drain_io();
        context.check_cancelled()?;
        self.validate_generation()?;
        context.complete_segment_reuse()?;
        source.runtime.executions.fetch_add(1, Ordering::Relaxed);
        Ok(result)
    }

    /// Borrow the outer operation while owning only this stage's cache and
    /// provider drivers. Closing a stage never closes the outer I/O scope.
    #[allow(clippy::too_many_lines)]
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_admitted_native_execution_cached_retry_with_drivers<T>(
        &self,
        context: &NativeExecutionContext<'_>,
        policy: segment_reuse::SegmentReusePolicy,
        restore_provider_drivers: bool,
        mut execute: impl FnMut(
            &VortexFile,
            &VortexSession,
            &CurrentThreadRuntime,
            &mut SegmentReuseAttempt,
        ) -> Result<T>,
    ) -> Result<(T, segment_reuse::SegmentReuseSnapshot)> {
        context.check_general_execution()?;
        self.retained_session()
            .validate_execution_context(context)?;
        let source = &self.0;
        self.validate_generation()?;
        let mut lease = context.checkout_file_view(
            &source.layout_slots,
            &source.file,
            source.identity.as_ref(),
        )?;
        let (workers, provider_workers) = context.provider_drivers(restore_provider_drivers)?;
        let started = std::time::Instant::now();
        let generation = Arc::clone(source);
        let cancellation = context.cancellation().clone();
        let Some(cache) = segment_reuse::ScanSegmentReuse::try_new(
            lease.operation_segment_source(),
            source.runtime.memory.clone(),
            policy,
            source
                .identity
                .as_ref()
                .map(|identity| context.scan_hits(identity)),
            move || {
                cancellation
                    .check()
                    .and_then(|()| generation.validate())
                    .map_err(|error| vortex_err!("{error}"))
            },
        )?
        else {
            let mut attempt = SegmentReuseAttempt {
                enabled: false,
                retry_requested: false,
            };
            let result = execute(
                lease.file(),
                &source.runtime.session,
                &source.runtime.runtime,
                &mut attempt,
            );
            lease.detach_operation();
            drop(workers);
            let cancelled = context.check_cancelled();
            let validated = self.validate_generation();
            if result.is_ok() && cancelled.is_ok() && validated.is_ok() {
                lease.mark_completed();
            } else if cancelled.is_ok() && validated.is_ok() {
                lease.preserve_if_previously_completed_and_healthy();
            }
            drop(lease);
            let value = result?;
            cancelled?;
            validated?;
            let mut snapshot =
                segment_reuse::SegmentReuseSnapshot::skipped(policy, &source.runtime.memory);
            snapshot.provider_background_workers = provider_workers;
            return Ok((value, snapshot));
        };
        let mut attempt = SegmentReuseAttempt {
            enabled: true,
            retry_requested: false,
        };
        let (result, cached_file) = if lease.is_slot() {
            lease.set_delegate(Arc::new(cache.clone()));
            let result = execute(
                lease.file(),
                &source.runtime.session,
                &source.runtime.runtime,
                &mut attempt,
            );
            // Detach the cache delegate BEFORE closing `cache` so no subsequent use
            // or dropped future touches it, and discard this layout slot if the
            // attempt failed so any half-loaded layout cache cannot persist.
            lease.restore_operation_delegate();
            (result, None)
        } else {
            let cached_file = lease
                .file()
                .clone()
                .with_segment_source(Arc::new(cache.clone()));
            let result = execute(
                &cached_file,
                &source.runtime.session,
                &source.runtime.runtime,
                &mut attempt,
            );
            (result, Some(cached_file))
        };
        cache.close().map_err(native_error)?;
        drop(cached_file);
        let mut snapshot = cache.snapshot().map_err(native_error)?;
        snapshot.provider_background_workers = provider_workers;
        drop(cache);
        let first_validated = self.validate_generation();
        let (result, mut clean_lease, from_replay) =
            if first_validated.is_ok() && result.is_err() && attempt.retry_requested {
                drop(result);
                lease.detach_operation();
                drop(lease);
                context.check_cancelled()?;
                snapshot.uncached_replays = 1;
                snapshot.discarded_attempt_nanos =
                    u64::try_from(started.elapsed().as_nanos()).map_err(native_error)?;
                let replay_started = std::time::Instant::now();
                let mut attempt = SegmentReuseAttempt {
                    enabled: false,
                    retry_requested: false,
                };
                let mut replay_lease = context.checkout_file_view(
                    &source.layout_slots,
                    &source.file,
                    source.identity.as_ref(),
                )?;
                let replay_result = execute(
                    replay_lease.file(),
                    &source.runtime.session,
                    &source.runtime.runtime,
                    &mut attempt,
                );
                replay_lease.detach_operation();
                snapshot.uncached_replay_nanos =
                    u64::try_from(replay_started.elapsed().as_nanos()).map_err(native_error)?;
                snapshot.session = source.runtime.memory.snapshot();
                (replay_result, replay_lease, true)
            } else {
                lease.detach_operation();
                (result, lease, false)
            };
        drop(workers);
        let cancelled = context.check_cancelled();
        let tail_validated = if from_replay || source.runtime.serving.is_some() {
            self.validate_generation()
        } else {
            Ok(())
        };
        let all_valid = first_validated.is_ok() && cancelled.is_ok() && tail_validated.is_ok();
        if result.is_ok() && all_valid {
            clean_lease.mark_completed();
        } else if all_valid && !from_replay {
            clean_lease.preserve_if_previously_completed_and_healthy();
        }
        drop(clean_lease);
        first_validated?;
        let result = result?;
        cancelled?;
        tail_validated?;
        Ok((result, snapshot))
    }
    pub(crate) fn file(&self) -> &VortexFile {
        &self.0.file
    }
    #[must_use]
    pub fn dtype(&self) -> &DType {
        self.0.file.dtype()
    }

    #[must_use]
    pub fn prepare_count(&self) -> PreparedVortexCount {
        PreparedVortexCount(self.clone())
    }

    /// Bind a source-order projection once. Calls still read and execute; no
    /// result cache is populated. Limits apply to the completed result.
    ///
    /// # Errors
    /// Rejects empty/duplicate/unknown fields, zero bounds, and invalid generations.
    pub fn prepare_projection(
        &self,
        columns: &[&str],
        max_rows: u64,
        max_output_bytes: u64,
    ) -> Result<PreparedVortexProjection> {
        self.prepare_filtered_projection(columns, None, max_rows, max_output_bytes)
    }

    pub(crate) fn prepare_filtered_projection(
        &self,
        columns: &[&str],
        filter: Option<vortex::expr::Expression>,
        max_rows: u64,
        max_output_bytes: u64,
    ) -> Result<PreparedVortexProjection> {
        self.prepare_projection_expr(
            || {
                #[cfg(all(test, debug_assertions, unix, feature = "vortex-local-primitives"))]
                crate::local_primitives::native_relational_observation::record_projection_expression();
                select(columns.to_vec(), root())
            },
            filter, max_rows, max_output_bytes,
        )
    }

    /// A source validates and binds only a named selection over its own root.
    /// The relational binder can hand over the existing Vortex expression.
    pub(crate) fn prepare_projection_expr<P: std::borrow::Borrow<vortex::expr::Expression>>(
        &self,
        projection: impl FnOnce() -> P,
        filter: impl std::borrow::Borrow<Option<vortex::expr::Expression>>,
        max_rows: u64,
        max_output_bytes: u64,
    ) -> Result<PreparedVortexProjection> {
        use vortex::functions::select::{FieldSelection, Select};

        self.validate_generation()?;
        let projection = projection();
        let expression = projection.borrow();
        let Some(FieldSelection::Include(columns)) = expression.as_opt::<Select>() else {
            return Err(resident_error("expected a named projection"));
        };
        if !matches!(expression.children(), [root] if root.is_root()) {
            return Err(resident_error("projection must select the source root"));
        }
        if columns.is_empty() || max_rows == 0 || max_output_bytes == 0 {
            return Err(resident_error(
                "projection requires fields and positive row/byte bounds",
            ));
        }
        let mut seen = std::collections::HashSet::with_capacity(columns.len());
        if columns.iter().any(|column| !seen.insert(column.as_ref())) {
            return Err(resident_error("duplicate projection fields"));
        }
        let expressions = crate::local_primitives::BoundScanExpressions::bind_parts(
            self.dtype(),
            Some(expression),
            filter.borrow().as_ref(),
            (&self.0.runtime.memory).into(),
            native_error,
        )?;
        if expressions
            .filter
            .as_ref()
            .is_some_and(|expr| !matches!(expr.dtype(), DType::Bool(_)))
        {
            return Err(resident_error(
                "projection filter must return boolean values",
            ));
        }
        Ok(PreparedVortexProjection {
            source: self.clone(),
            expressions: Arc::new(expressions),
            row_range: None,
            max_rows,
            max_output_bytes,
        })
    }
}

pub struct PreparedVortexCount(PreparedVortexSource);

impl PreparedVortexCount {
    /// Validate file admission against this count's actual retained source.
    /// No count is executed and no provider is opened.
    ///
    /// # Errors
    /// Returns the source's metadata mismatch or generation validation error.
    pub fn validate_file_metadata(&self, expected: &Metadata) -> Result<()> {
        self.0.validate_file_metadata(expected)
    }

    /// Execute a native footer count with generation checks, without parsing SQL,
    /// opening another reader, creating workers, or formatting evidence strings.
    ///
    /// # Errors
    /// Rejects changed source generations and poisoned session admission.
    pub fn execute(&self) -> Result<u64> {
        self.execute_with_cancellation(&CancellationToken::default())
    }

    /// Execute a generation-validated footer count. Both batch and serving
    /// calls check cancellation and deadlines while waiting for admission.
    /// # Errors
    /// Rejects cancellation, source changes, or closed/full serving admission.
    pub fn execute_with_cancellation(&self, cancellation: &CancellationToken) -> Result<u64> {
        self.execute_timed(cancellation).map(|(result, _)| result)
    }

    /// Execute a footer count and retain its exact unsigned scalar natively.
    /// The source is validated around result construction; no payload scan or
    /// JSON representation is needed. Result credits use the retained session.
    /// # Errors
    /// Rejects cancellation, source changes or insufficient output credits.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub fn execute_native_result(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(u64, OwnedVortexResultBatch)> {
        let source = &self.0.0;
        let context = source
            .runtime
            .enter(CallClass::Metadata, cancellation.clone())?;
        context.check_cancelled()?;
        self.0.validate_generation()?;
        let count = source.file.row_count();
        let result = self
            .0
            .retained_session()
            .own_count_result(count, cancellation)?;
        self.0.validate_generation()?;
        context.check_cancelled()?;
        source.runtime.executions.fetch_add(1, Ordering::Relaxed);
        Ok((count, result))
    }

    /// Return the count and this call's admission/service timings.
    /// # Errors
    /// Returns the same cancellation, generation and admission errors as execute.
    pub fn execute_timed(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(u64, ResidentCallTiming)> {
        let source = &self.0.0;
        let context = source
            .runtime
            .enter(CallClass::Metadata, cancellation.clone())?;
        self.0.validate_generation()?;
        context.check_cancelled()?;
        let rows = source.file.row_count();
        self.0.validate_generation()?;
        context.check_cancelled()?;
        source.runtime.executions.fetch_add(1, Ordering::Relaxed);
        Ok((rows, context.timing()))
    }
}

pub struct PreparedVortexProjection {
    source: PreparedVortexSource,
    expressions: Arc<crate::local_primitives::BoundScanExpressions>,
    row_range: Option<std::ops::Range<u64>>,
    max_rows: u64,
    max_output_bytes: u64,
}

/// Executable native payload, separate from the report-only opaque descriptors.
/// Buffer credits remain attached even when arrays/slices outlive the session.
pub struct OwnedVortexResultBatch {
    dtype: DType,
    arrays: Budgeted<Vec<ArrayRef>>,
    runtime: Arc<RuntimeOwner>,
    rows: u64,
    logical_buffer_bytes: u64,
    file_scan_evidence: shardloom_core::native_file_scan::NativeFileScanEvidence,
    _file_scan_metadata: Option<MemoryLease>,
}

impl OwnedVortexResultBatch {
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn with_file_scan_evidence(
        self,
        file_scan_evidence: NativeFileScanEvidence,
        metadata: Option<MemoryLease>,
    ) -> Self {
        Self {
            file_scan_evidence,
            _file_scan_metadata: metadata,
            ..self
        }
    }

    /// Completed native-file work from a direct projection result. Results
    /// produced by composed operators carry their evidence in the accompanying
    /// execution certificate. Empty evidence does not establish zero reads.
    #[must_use]
    pub fn file_scan_evidence(&self) -> &shardloom_core::native_file_scan::NativeFileScanEvidence {
        &self.file_scan_evidence
    }

    /// Deliver already completed native batches under their retained resource
    /// owner. No query executes and buffers remain credited through the callback.
    /// An empty result still delivers its declared native schema once.
    /// # Errors
    /// Propagates cancellation, invalid completed rows/schema and consumer errors.
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub fn for_each_native_batch(
        &self,
        cancellation: &CancellationToken,
        mut consume: impl FnMut(vortex::array::ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<()> {
        self.validate_schema_and_rows()?;
        self.retained_session()
            .with_native_execution_context(cancellation, |context| {
                if self.arrays().is_empty() {
                    consume(
                        crate::local_primitives::native_payload::empty_record(
                            self.dtype(),
                            context,
                        )?,
                        context,
                    )?;
                } else {
                    for array in self.arrays() {
                        context.check_cancelled()?;
                        consume(array.clone(), context)?;
                    }
                }
                context.check_cancelled()
            })
    }

    /// Authoritative result schema, including results with no data arrays.
    #[must_use]
    pub const fn dtype(&self) -> &DType {
        &self.dtype
    }

    /// Validate the complete batch sequence before native composition or export.
    /// Empty results keep their schema and must still declare zero rows.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn validate_schema_and_rows(&self) -> Result<()> {
        let rows = self.arrays().iter().try_fold(0_u64, |rows, array| {
            if array.dtype() != &self.dtype {
                return Err(resident_error("completed result arrays disagree on dtype"));
            }
            rows.checked_add(u64::try_from(array.len()).map_err(native_error)?)
                .ok_or_else(|| resident_error("completed result row count overflow"))
        })?;
        if rows != self.rows {
            return Err(resident_error(
                "completed result arrays disagree on row count",
            ));
        }
        Ok(())
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(crate) fn retained_session(&self) -> ResidentVortexSession {
        ResidentVortexSession(Arc::clone(&self.runtime))
    }
    pub(crate) fn create_execution_ctx(&self) -> vortex::array::ExecutionCtx {
        self.runtime.session.create_execution_ctx()
    }
    #[must_use]
    pub fn arrays(&self) -> &[ArrayRef] {
        self.arrays.value()
    }

    #[must_use]
    pub const fn row_count(&self) -> u64 {
        self.rows
    }

    #[must_use]
    pub const fn logical_buffer_bytes(&self) -> u64 {
        self.logical_buffer_bytes
    }

    /// Promote these retained native arrays into an in-memory multi-split scan
    /// source without writing an intermediate file.
    ///
    /// # Errors
    /// Rejects schema/row mismatches, bounds violations, memory pressure, or
    /// cancellation.
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub fn into_owned_array_source(
        self,
        bounds: crate::owned_array_source::OwnedArraySourceBounds,
        cancellation: &CancellationToken,
    ) -> Result<crate::owned_array_source::OwnedArraySource> {
        crate::owned_array_source::OwnedArraySource::from_owned(self, bounds, cancellation)
    }

    /// Persist this completed native array batch directly to `path` in `format`
    /// without JSON or row materialization.
    ///
    /// # Errors
    /// Rejects cancellation, unsupported schemas or formats, existing targets
    /// when `overwrite` is false, memory exhaustion, or write errors.
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    pub fn write_to_path(
        self,
        path: impl AsRef<Path>,
        format: crate::local_primitives::VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
        cancellation: &CancellationToken,
    ) -> Result<crate::local_primitives::VortexLocalPrimitiveRowExportReport> {
        let session = self.retained_session();
        let resources = shardloom_core::ExecutionResources::from_bytes(
            session.memory().snapshot().limit_bytes,
            session.parallelism(),
            shardloom_core::ExecutionResourceOrigin::ExecutionCall,
        )?;
        let policy = crate::local_primitives::VortexLocalPrimitiveExecutionPolicy::from_resources(
            resources,
        )?;
        let uri = shardloom_core::DatasetUri::new("memory://owned-vortex-result-batch")?;
        let request = crate::VortexQueryPrimitiveRequest::project(
            uri,
            shardloom_plan::ProjectionRequest::All,
        );
        crate::local_primitives::completed_result::write_completed_controlled(
            self,
            &request,
            path.as_ref(),
            format,
            overwrite,
            policy,
            cancellation,
        )
    }
}

impl PreparedVortexProjection {
    pub(crate) fn output_dtype(&self) -> &DType {
        self.expressions
            .projection
            .as_ref()
            .expect("named projection admitted")
            .dtype()
    }

    #[cfg(unix)]
    pub(crate) fn expressions(&self) -> &Arc<crate::local_primitives::BoundScanExpressions> {
        &self.expressions
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn source_row_count(&self) -> u64 {
        self.source.file().row_count()
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(crate) fn with_row_range(mut self, range: std::ops::Range<u64>) -> Result<Self> {
        if range.start > range.end || range.end > self.source.0.file.row_count() {
            return Err(resident_error(
                "projection row range exceeds source generation",
            ));
        }
        self.row_range = Some(range);
        Ok(self)
    }

    /// Execute the native scan and return actual arrays, without rendering rows.
    ///
    /// # Errors
    /// Rejects source mutation, scan errors, or row/byte/memory bound violations.
    pub fn execute(&self) -> Result<OwnedVortexResultBatch> {
        self.execute_with_cancellation(&CancellationToken::default())
    }

    /// Complete this projection with the supplied operation cancellation flag.
    /// Queued calls can cancel before provider work. Active calls check at
    /// native array boundaries, then drain admitted I/O before releasing grants.
    /// # Errors
    /// Rejects cancellation, source changes, provider failures and resource bounds.
    pub fn execute_with_cancellation(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<OwnedVortexResultBatch> {
        self.execute_timed(cancellation).map(|(result, _)| result)
    }

    /// Return complete native arrays and this call's admission/service timings.
    /// Rendering, caller-owned transport and returned-result drop are separate.
    /// # Errors
    /// Returns the same generation, cancellation, scan and ownership errors as execute.
    pub fn execute_timed(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(OwnedVortexResultBatch, ResidentCallTiming)> {
        let source = &self.source.0;
        let runtime = &source.runtime;
        let context = runtime.enter(CallClass::General, cancellation.clone())?;
        let additional = context
            .cpu_lanes()
            .saturating_sub(1 + runtime.provider_background_workers);
        let mut arrays = Vec::new();
        let mut lease = runtime.memory.reserve(0)?;
        let scan_result = self.consume_projection(&context, additional, &mut |array| {
            if arrays.len() == arrays.capacity() {
                let capacity = arrays.capacity().saturating_mul(2).max(4);
                let bytes = capacity
                    .checked_mul(std::mem::size_of::<ArrayRef>())
                    .and_then(|bytes| u64::try_from(bytes).ok())
                    .ok_or_else(|| resident_error("result ownership capacity overflow"))?;
                lease.resize(bytes)?;
                arrays
                    .try_reserve_exact(capacity - arrays.len())
                    .map_err(native_error)?;
            }
            arrays.push(array);
            Ok(())
        });
        context.drain_io();
        let (rows, logical_bytes, _) = scan_result?;
        context.check_cancelled()?;
        self.source.validate_generation()?;
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let (file_scan_evidence, file_scan_metadata) = context.take_native_file_scan_evidence()?;
        #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
        let (file_scan_evidence, file_scan_metadata) = (Default::default(), None);
        #[cfg(unix)]
        context.complete_segment_reuse()?;
        runtime.executions.fetch_add(1, Ordering::Relaxed);
        Ok((
            OwnedVortexResultBatch {
                dtype: self.output_dtype().clone(),
                arrays: Budgeted::new(arrays, lease),
                runtime: Arc::clone(runtime),
                rows,
                logical_buffer_bytes: logical_bytes,
                file_scan_evidence,
                _file_scan_metadata: file_scan_metadata,
            },
            context.timing(),
        ))
    }

    /// Borrow the caller's single operation grant and deliver the same native
    /// ordered scan used by resident collection. The consumer determines result
    /// retention; source/reader owners cannot escape this execution boundary.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn consume_in_context(
        &self,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(u64, u64, bool)> {
        self.consume_projection(context, 0, consume)
    }

    fn consume_projection(
        &self,
        context: &NativeExecutionContext<'_>,
        additional_drivers: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(u64, u64, bool)> {
        context.check_general_execution()?;
        let session = self.source.retained_session();
        session.validate_execution_context(context)?;
        #[cfg(unix)]
        let observation = crate::local_primitives::native_file_scan_evidence::Observation::bound(
            &self.source,
            self.expressions.projection.as_ref(),
            self.expressions.filter.as_ref(),
            shardloom_core::native_file_scan::NativeFileScanRoute::Projection,
            context,
        )?;
        context.check_cancelled()?;
        let pruned = self
            .expressions
            .footer_filter()
            .map(|filter| {
                self.source
                    .file()
                    .can_prune_bound(filter)
                    .map_err(native_error)
            })
            .transpose()?;
        context.check_cancelled()?;
        if pruned == Some(true) {
            return session.with_admitted_sources_execution(
                std::slice::from_ref(&self.source),
                context,
                |_| {
                    #[cfg(unix)]
                    observation.complete(&self.source, context, 0, 0, 1, 1)?;
                    Ok((0, 0, true))
                },
            );
        }
        self.source
            .with_admitted_native_execution(context, |file, context| {
                let _workers =
                    ResidentWorkerGroup::new(&self.source.0.runtime.runtime, additional_drivers)
                        .map_err(native_error)?;
                let (rows, logical_bytes) = self.consume_scan(file, context, consume)?;
                #[cfg(unix)]
                observation.complete(
                    &self.source,
                    context,
                    rows,
                    1,
                    u64::from(pruned.is_some()),
                    0,
                )?;
                Ok((rows, logical_bytes, false))
            })
    }

    fn consume_scan(
        &self,
        file: &VortexFile,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(u64, u64)> {
        let scan = self
            .expressions
            .apply(file.scan().map_err(native_error)?)
            .with_ordered(true)
            .with_concurrency(context.cpu_lanes());
        let scan = if let Some(range) = &self.row_range {
            scan.with_row_range(range.clone())
        } else {
            scan
        };
        // Filtered inputs apply their source-order limit to returned array
        // slices below; unfiltered scans also cap provider row production.
        let scan = if self.expressions.filter.is_none() {
            scan.with_limit(self.max_rows)
        } else {
            scan
        };
        let mut scan = scan
            .into_array_iter(context.runtime())
            .map_err(native_error)?;
        let mut rows = 0_u64;
        let mut logical_bytes = 0_u64;
        for array in &mut scan {
            context.check_cancelled()?;
            let array = array.map_err(native_error)?;
            let remaining = usize::try_from(self.max_rows - rows).unwrap_or(usize::MAX);
            let array = if array.len() > remaining {
                array.slice(0..remaining).map_err(native_error)?
            } else {
                array
            };
            rows = rows
                .checked_add(u64::try_from(array.len()).unwrap_or(u64::MAX))
                .ok_or_else(|| resident_error("result row count overflow"))?;
            logical_bytes = logical_bytes
                .checked_add(array.nbytes())
                .ok_or_else(|| resident_error("result byte count overflow"))?;
            if rows > self.max_rows || logical_bytes > self.max_output_bytes {
                return Err(resident_error("projection exceeds completed output bounds"));
            }
            consume(array)?;
            if rows == self.max_rows {
                break;
            }
        }
        drop(scan);
        context.check_cancelled()?;
        Ok((rows, logical_bytes))
    }
}

pub(crate) const BOUNDED_ENVELOPE_HEAD_BYTES: usize = 4096;
pub(crate) const BOUNDED_ENVELOPE_TAIL_BYTES: usize = 65_536;

#[cfg(unix)]
fn hash_file_region(
    file: &std::fs::File,
    start: u64,
    len: u64,
    scratch: &mut [u8],
) -> Result<[u8; 32]> {
    use sha2::{Digest as _, Sha256};
    use std::os::unix::fs::FileExt as _;
    let mut digest = Sha256::new();
    let mut remaining = len;
    let mut offset = start;
    while remaining > 0 {
        let capacity =
            usize::try_from(remaining.min(scratch.len() as u64)).map_err(native_error)?;
        let count = file
            .read_at(&mut scratch[..capacity], offset)
            .map_err(native_error)?;
        if count == 0 {
            return Err(resident_error(
                "owned native file ended before its declared byte length",
            ));
        }
        digest.update(&scratch[..count]);
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(|| resident_error("owned native file verification offset overflowed"))?;
        remaining -= count as u64;
    }
    Ok(digest.finalize().into())
}

impl SourceIdentity {
    /// Verify bounded head and tail byte envelopes from the held descriptor
    /// used by native positional reads. Generation checks surround hashing; no
    /// pathname is reopened and large runs never trigger a full-file re-read.
    #[cfg(unix)]
    pub(crate) fn verify_bounded_envelope(
        &self,
        expected_identity: (u64, u64),
        expected_bytes: u64,
        expected_head_digest: &[u8; 32],
        expected_tail_digest: &[u8; 32],
        scratch: &mut [u8],
    ) -> Result<()> {
        self.validate()?;
        if (self.generation.device, self.generation.inode) != expected_identity
            || self.generation.len != expected_bytes
            || scratch.is_empty()
        {
            return Err(resident_error(
                "owned native file identity or byte length changed",
            ));
        }
        let head_len = expected_bytes.min(BOUNDED_ENVELOPE_HEAD_BYTES as u64);
        let head_actual = hash_file_region(&self.file, 0, head_len, scratch)?;
        let tail_len = expected_bytes.min(BOUNDED_ENVELOPE_TAIL_BYTES as u64);
        let tail_start = expected_bytes - tail_len;
        let tail_actual = hash_file_region(&self.file, tail_start, tail_len, scratch)?;
        self.validate()?;
        if &head_actual != expected_head_digest || &tail_actual != expected_tail_digest {
            return Err(resident_error("owned native file checksum changed"));
        }
        Ok(())
    }

    pub(crate) fn reader(
        self: &Arc<Self>,
        allocator: HostAllocatorRef,
        handle: Handle,
        concurrency: usize,
    ) -> Arc<dyn VortexReadAt> {
        self.reader_scoped(allocator, handle, concurrency, None, None)
    }

    fn reader_scoped(
        self: &Arc<Self>,
        allocator: HostAllocatorRef,
        handle: Handle,
        concurrency: usize,
        scope: Option<Arc<io_ownership::IoScope>>,
        reader_owner: Option<Arc<io_ownership::ReaderOwner>>,
    ) -> Arc<dyn VortexReadAt> {
        Arc::new(ResidentFileReadAt {
            identity: Arc::clone(self),
            allocator,
            handle,
            concurrency,
            scope,
            reader_owner,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            evidence: None,
        })
    }
}

#[derive(Clone)]
struct ResidentFileReadAt {
    identity: Arc<SourceIdentity>,
    allocator: HostAllocatorRef,
    handle: Handle,
    concurrency: usize,
    scope: Option<Arc<io_ownership::IoScope>>,
    reader_owner: Option<Arc<io_ownership::ReaderOwner>>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    evidence: Option<Arc<file_evidence::ReadWork>>,
}

impl VortexReadAt for ResidentFileReadAt {
    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        Some(CoalesceConfig::file())
    }
    fn concurrency(&self) -> usize {
        self.concurrency
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let identity = Arc::clone(&self.identity);
        async move {
            identity
                .validate()
                .map_err(|error| vortex_err!("{error}"))?;
            Ok(identity.generation.len)
        }
        .boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<vortex::array::buffer::BufferHandle>> {
        let identity = Arc::clone(&self.identity);
        let allocator = Arc::clone(&self.allocator);
        let handle = self.handle.clone();
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let evidence = self.evidence.clone();
        // An unpolled/cancelled read future must keep its provider reader alive.
        // Tuple field order releases the extra scope before the reader guard
        // can publish its final zero count to an operation waiting for cleanup.
        let ownership = (self.scope.clone(), self.reader_owner.clone());
        async move {
            let job = ownership
                .0
                .as_ref()
                .map(|scope| scope.admit(length))
                .transpose()
                .map_err(|error| vortex_err!("{error}"))?;
            // The admitted blocking job now owns the read lifetime. Do not keep
            // an untracked scope clone after that job signals completion.
            drop(ownership);
            let completion = handle
                .spawn_blocking(move || {
                    let result = (|| {
                        if let Some(job) = &job {
                            job.check_cancelled()
                                .map_err(|error| vortex_err!("{error}"))?;
                        }
                        identity
                            .validate()
                            .map_err(|error| vortex_err!("{error}"))?;
                        if offset
                            .checked_add(u64::try_from(length).unwrap_or(u64::MAX))
                            .is_none_or(|end| end > identity.generation.len)
                        {
                            return Err(vortex_err!(
                                "resident source read exceeds generation length"
                            ));
                        }
                        let mut buffer = allocator.allocate(length, alignment)?;
                        vortex::io::std_file::read_exact_at(
                            &identity.file,
                            buffer.as_mut_slice(),
                            offset,
                        )?;
                        #[cfg(all(feature = "vortex-local-primitives", unix))]
                        if let Some(evidence) = &evidence {
                            evidence
                                .read_completed(length)
                                .map_err(|error| vortex_err!("{error}"))?;
                        }
                        identity
                            .validate()
                            .map_err(|error| vortex_err!("{error}"))?;
                        Ok(vortex::array::buffer::BufferHandle::new_host(
                            buffer.freeze(),
                        ))
                    })();
                    io_ownership::ReadCompletion { result, _job: job }
                })
                .await;
            completion.result
        }
        .boxed()
    }
}

fn resident_error(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!("{message}; no fallback execution was attempted"))
}

// Both ordered projections and bounded relational reads expose the same
// source error, independent of the operation admitted for this file.
pub(crate) fn native_error(error: impl std::fmt::Display) -> ShardLoomError {
    resident_error(&error.to_string())
}

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "resident_session_read_observer.rs"]
pub(crate) mod read_observer;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "resident_session_tests.rs"]
mod tests;

#[cfg(all(test, unix, feature = "vortex-local-primitives"))]
#[path = "resident_fsst_matcher_tests.rs"]
mod fsst_matcher_tests;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "resident_file_serving_tests.rs"]
mod file_serving_tests;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "resident_concurrent_serving_tests.rs"]
mod concurrent_serving_tests;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "resident_source_reuse_bench.rs"]
mod source_reuse_bench;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "resident_file_pruning_tests.rs"]
pub(crate) mod file_pruning_tests;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "memory_file_composition_tests.rs"]
mod composition_tests;

#[cfg(all(test, unix, feature = "vortex-write"))]
#[path = "memory_file_composition_bench.rs"]
mod composition_bench;
