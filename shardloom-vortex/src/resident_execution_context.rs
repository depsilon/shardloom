//! A borrowed operation boundary; nested operators use this grant directly.

use super::{
    CallClass, RuntimeOwner, SourceIdentity,
    exclusive_admission::ExclusivePermit,
    io_ownership::{IoBudget, IoScope},
    resident_error,
    serving_admission::Permit,
};
use futures::FutureExt as _;
use shardloom_core::Result;
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::{
    sync::{
        Arc, Mutex, OnceLock, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use vortex::array::scalar_fn::builtin::compare::observation::{CompareWork, CompareWorkScope};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use vortex::encodings::fsst::matcher_reuse::{
    MatcherReuse, MatcherReuseScope, MatcherReuseSnapshot,
};
#[cfg(all(feature = "vortex-local-primitives", unix))]
use vortex::session::SessionExt as _;
use vortex::{
    array::memory::{HostAllocator, HostBufferMut, HostMemoryReservation, WritableHostBuffer},
    buffer::{Alignment, ByteBuffer},
    error::{SharedVortexResult, VortexResult, vortex_err},
    file::{
        OpenOptionsSessionExt as _, SegmentMap, VortexFile,
        segments::{FileSegmentSource, RequestMetrics},
    },
    io::{runtime::BlockingRuntime as _, segments::SharedSegmentSource},
    layout::segments::{SegmentFuture, SegmentId, SegmentSource},
    session::VortexSession,
};

enum Gate<'a> {
    Exclusive {
        _permit: ExclusivePermit<'a>,
        queue: Duration,
    },
    Serving(Permit),
    Worker {
        io_lanes: usize,
        queue_time: Duration,
        exclusive_coverage: bool,
    },
}

/// Per-call native timings. Service includes generation checks and scoped I/O
/// drain, but excludes caller-side result conversion and admission-guard drop.
#[derive(Debug, Clone, Copy)]
pub struct ResidentCallTiming {
    pub queue: Duration,
    pub service: Duration,
}

/// The caller always keeps one lane. Each lease covers only the other
/// lanes and lives until the corresponding jobs have joined.
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) struct BackgroundLanes<'a> {
    borrowed: &'a AtomicUsize,
    count: usize,
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
impl Drop for BackgroundLanes<'_> {
    fn drop(&mut self) {
        if self.count > 0 {
            self.borrowed.fetch_sub(self.count, Ordering::Release);
        }
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) struct ProviderDrivers<'a> {
    _drivers: super::ResidentWorkerGroup,
    _lanes: BackgroundLanes<'a>,
}

/// Borrowed CPU, cancellation and I/O ownership for one admitted native operation.
/// It cannot be constructed or cloned by an operator. Nested operators borrow it
/// rather than reacquiring request admission. A callback must join its own compute
/// jobs before returning. Running OS reads drain before this grant is released.
pub struct NativeExecutionContext<'a> {
    owner: &'a Arc<RuntimeOwner>,
    class: CallClass,
    operation: u64,
    cancellation: CancellationToken,
    io: OnceLock<Arc<IoScope>>,
    admitted: Instant,
    gate: Gate<'a>,
    #[cfg(feature = "vortex-local-primitives")]
    background_lanes: AtomicUsize,
    opened_sources: Mutex<OpenedSources>,
    adaptive_work: Mutex<crate::native_work_sizing::Reports>,
    capability_decisions: Mutex<shardloom_core::native_io_decisions::NativeIoCapabilityDecisions>,
    variant_expression_work: Mutex<crate::native_variant::ExpressionWork>,
    dictionary_expression_work: Mutex<crate::native_dictionary_expression::Work>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    compare_work: Option<CompareWorkScope>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    matcher_reuse: OnceLock<Option<MatcherReuseScope>>,
    join_work: Mutex<shardloom_core::native_join_work::NativeJoinWork>,
    #[cfg(all(feature = "native-plan-observation", unix))]
    physical_work: Mutex<crate::native_physical_observation::Work>,
    count_partial_work: Mutex<shardloom_core::native_count_partial_work::NativeCountPartialWork>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    file_evidence: Arc<Mutex<super::file_evidence::Evidence>>,
}

#[derive(Default)]
struct OpenedSources {
    // Held descriptors and their control credits survive all native reads.
    values: Vec<(Arc<SourceIdentity>, MemoryLease)>,
    capacity: Option<MemoryLease>,
}

impl OpenedSources {
    // Reader batches and adjacent worker ranges often share one descriptor.
    // Only the very same allocation proves that a final validation also
    // covers this reader. Comparing paths would conflate independent opens.
    fn holds_last(&self, identity: &Arc<SourceIdentity>) -> bool {
        self.values
            .last()
            .is_some_and(|(last, _)| Arc::ptr_eq(last, identity))
    }

    fn reserve(&mut self, memory: &LiveMemoryPool, additional: usize) -> Result<()> {
        let overflow = || resident_error("source generation capacity overflow");
        let needed = self
            .values
            .len()
            .checked_add(additional)
            .ok_or_else(overflow)?;
        if needed <= self.values.capacity() {
            return Ok(());
        }
        // The old allocation remains live until the replacement has been
        // admitted and installed. Avoid requesting spare slots under pressure.
        let slot = std::mem::size_of::<(Arc<SourceIdentity>, MemoryLease)>();
        let snapshot = memory.snapshot();
        let available = snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes);
        // Limit optional growth to the same fraction used for native
        // indexes. Leave room for the reader that requested this slot.
        let spare = usize::try_from(available / 16).unwrap_or(usize::MAX) / slot;
        let target = needed.max(self.values.capacity().saturating_mul(2).min(spare));
        let bytes = target
            .checked_mul(slot)
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(overflow)?;
        let credit = memory.reserve(bytes)?;
        let mut replacement = Vec::new();
        replacement
            .try_reserve_exact(target)
            .map_err(|error| resident_error(&error.to_string()))?;
        if replacement.capacity() > target {
            return Err(resident_error(
                "source generation allocation exceeded admission",
            ));
        }
        replacement.append(&mut self.values);
        self.values = replacement;
        self.capacity = Some(credit);
        Ok(())
    }

    fn absorb(&mut self, other: Self, memory: &LiveMemoryPool) -> Result<()> {
        if self.values.is_empty() {
            *self = other;
            return Ok(());
        }
        // Keep the worker's allocation credit until its iterator is dropped.
        let mut incoming = other.values.into_iter();
        if incoming
            .as_slice()
            .first()
            .is_some_and(|(first, _)| self.holds_last(first))
        {
            drop(incoming.next());
        }
        self.reserve(memory, incoming.len())?;
        self.values.extend(incoming);
        Ok(())
    }
}

impl RuntimeOwner {
    pub(super) fn enter(
        self: &Arc<Self>,
        class: CallClass,
        cancellation: CancellationToken,
    ) -> Result<NativeExecutionContext<'_>> {
        crate::application_batch::check_application_callback_reentry()?;
        cancellation.check()?;
        let queued = Instant::now();
        let gate = if let Some(admission) = &self.serving {
            Gate::Serving(admission.admit(class, 0, &cancellation)?)
        } else {
            let permit = self.admission.enter(&cancellation)?;
            Gate::Exclusive {
                _permit: permit,
                queue: queued.elapsed(),
            }
        };
        self.begin(class, cancellation, gate)
    }

    // Optional input work can run during another call's binding. Waiting for
    // the same exclusive gate here could wait for the caller itself.
    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        feature = "universal-format-io",
        unix
    ))]
    pub(super) fn try_enter_construction(
        self: &Arc<Self>,
        cancellation: &CancellationToken,
    ) -> Result<Option<NativeExecutionContext<'_>>> {
        cancellation.check()?;
        if self.serving.is_some() {
            return Ok(None);
        }
        let Some(permit) = self.admission.try_enter()? else {
            return Ok(None);
        };
        crate::application_batch::check_application_callback_reentry()?;
        self.begin(
            CallClass::General,
            cancellation.clone(),
            Gate::Exclusive {
                _permit: permit,
                queue: Duration::ZERO,
            },
        )
        .map(Some)
    }

    fn begin<'a>(
        self: &'a Arc<Self>,
        class: CallClass,
        cancellation: CancellationToken,
        gate: Gate<'a>,
    ) -> Result<NativeExecutionContext<'a>> {
        let admitted = Instant::now();
        cancellation.check()?;
        let operation = self
            .next_operation
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |value| value.checked_add(1),
            )
            .map_err(|_| resident_error("native operation identity overflow"))?;
        let io = if class == CallClass::General {
            self.io_budget
                .as_ref()
                .map(|budget| IoScope::new(Arc::clone(budget), &self.memory, cancellation.clone()))
                .transpose()?
        } else {
            None
        };
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let compare_work = if matches!(&gate, Gate::Exclusive { .. }) {
            self.memory.reserve(256).ok().and_then(|credit| {
                self.session
                    .get_opt::<CompareWork>()?
                    .begin(Arc::new(credit))
            })
        } else {
            None
        };
        Ok(NativeExecutionContext {
            owner: self,
            class,
            operation,
            cancellation,
            io: io.map_or_else(OnceLock::new, OnceLock::from),
            admitted,
            gate,
            #[cfg(feature = "vortex-local-primitives")]
            background_lanes: AtomicUsize::new(0),
            opened_sources: Mutex::new(OpenedSources::default()),
            adaptive_work: Mutex::default(),
            capability_decisions: Mutex::default(),
            variant_expression_work: Mutex::default(),
            dictionary_expression_work: Mutex::default(),
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            compare_work,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            matcher_reuse: OnceLock::new(),
            join_work: Mutex::default(),
            #[cfg(all(feature = "native-plan-observation", unix))]
            physical_work: Mutex::default(),
            count_partial_work: Mutex::default(),
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            file_evidence: Arc::default(),
        })
    }
}

impl NativeExecutionContext<'_> {
    /// Completed local-column reuse is initially limited to ordinary serialized
    /// operations. Serving calls preserve their existing independent readers.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(crate) fn columnar_coverage(&self) -> Option<(&super::columnar_coverage::Store, u64)> {
        (self.class == CallClass::General
            && matches!(
                &self.gate,
                Gate::Exclusive { .. }
                    | Gate::Worker {
                        exclusive_coverage: true,
                        ..
                    }
            ))
        .then(|| self.owner.source_segments.columnar_coverage())
        .flatten()
        .map(|store| (store, self.operation))
    }

    /// Only certificate-producing terminal owners opt into reuse. Nested
    /// operators share their enclosing scope; ordinary provider callers and
    /// report-only legacy operations keep the existing uncached route.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn enable_fsst_matcher_reuse(&self) {
        if self.class == CallClass::General && matches!(&self.gate, Gate::Exclusive { .. }) {
            self.matcher_reuse
                .get_or_init(|| MatcherReuse::begin_in(&self.owner.session));
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn fsst_matcher_work(&self) -> Option<MatcherReuseSnapshot> {
        self.matcher_reuse.get()?.as_ref()?.snapshot()
    }

    /// Only the outermost consumer may detach the operation's observations.
    /// Keep the scan credit with the returned certificate after all I/O drains.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn finish_file_certificate(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) -> Result<Option<MemoryLease>> {
        let (file_scans, metadata) = self.take_native_file_scan_evidence()?;
        certificate.file_scans = file_scans;
        self.append_encoded_compare_certificate(certificate);
        self.append_fsst_matcher_proof(&mut certificate.source_pushdown_report.proof_basis);
        Ok(metadata)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn append_fsst_matcher_proof(&self, proof: &mut String) {
        Self::append_fsst_matcher_work(proof, self.fsst_matcher_work());
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn append_fsst_matcher_work(proof: &mut String, work: Option<MatcherReuseSnapshot>) {
        use std::fmt::Write as _;
        let Some(work) = work else {
            proof.push_str(" native_fsst_matcher_scope=unavailable");
            return;
        };
        write!(proof, " native_fsst_matcher_scope=exclusive_operation;positive_case_sensitive_contains;exact_symbols_lengths_pattern;single_entry;no_result_cache;vortex_0.97.0 native_fsst_matcher_lookups={} native_fsst_matcher_hits={} native_fsst_matcher_misses={} native_fsst_matcher_admitted_constructions={} native_fsst_matcher_denied={} native_fsst_matcher_retained_capacity_bytes={} native_fsst_matcher_retained_reservation_bytes={} ",
            work.lookups, work.hits, work.misses, work.constructions, work.denied,
            work.retained_table_capacity_bytes, work.retained_reservation_bytes)
            .expect("String writes cannot fail");
    }

    /// Called by the terminal owner after execution and scoped I/O have drained.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn append_encoded_compare_certificate(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) {
        use std::fmt::Write as _;
        let proof = &mut certificate.source_pushdown_report.proof_basis;
        let delta = self
            .compare_work
            .as_ref()
            .and_then(CompareWorkScope::snapshot);
        let Some(delta) = delta else {
            proof.push_str(" native_encoded_compare_scope=unavailable");
            return;
        };
        proof.push_str(" native_encoded_compare_scope=exclusive_operation;successful_adaptor_dispatches;logical_operand_rows;not_unique_rows;decoder_bytes_unobserved;vortex_0.97.0");
        for (family, counts) in ["alp", "bitpacked", "for"]
            .into_iter()
            .zip(delta.as_chunks::<2>().0)
        {
            write!(
                proof,
                " native_encoded_compare_{family}_calls={} native_encoded_compare_{family}_rows={}",
                counts[0], counts[1]
            )
            .expect("String writes cannot fail");
        }
    }

    #[cfg(unix)]
    pub(crate) fn complete_segment_reuse(&self) -> Result<()> {
        self.check_cancelled()?;
        self.owner
            .source_segments
            .complete_operation(self.operation)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn native_file_read_evidence(
        &self,
        identity: &Arc<SourceIdentity>,
    ) -> Result<Arc<super::file_evidence::ReadWork>> {
        self.file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?
            .source(identity, self.memory())
            .map(|(_, work)| work)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn path_source_identity(
        &self,
        path: &std::path::Path,
    ) -> Result<Option<Arc<SourceIdentity>>> {
        let path = std::path::absolute(path).map_err(super::native_error)?;
        Ok(self
            .file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?
            .source_for_path(&path))
    }

    /// A hint inside the usual request. The actual reads still require
    /// generation and alias validation and a complete immutable segment.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn admit_repeated_scan(&self, source: &super::PreparedVortexSource) -> Result<()> {
        if let Some(identity) = &source.0.identity {
            self.owner.source_segments.admit_repeated(
                identity,
                self.operation,
                source.file().footer().segment_map().len(),
            )?;
        }
        Ok(())
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn finish_repeated_scans(&self) -> Result<()> {
        self.owner.source_segments.finish_reads(self.operation)
    }

    /// Record the completed logical contract at its execution owner. The caller
    /// credits temporary column vectors; this state credits retained metadata.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn record_native_file_scan(
        &self,
        source: &super::PreparedVortexSource,
        mut contract: shardloom_core::native_file_scan::NativeFileScanContract,
    ) -> Result<()> {
        let Some(identity) = &source.0.identity else {
            return Ok(());
        };
        let mut evidence = self
            .file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?;
        contract.source = evidence.source(identity, self.memory())?.0;
        evidence.record(contract, self.memory())
    }

    /// Admit source provenance at an executed owner that records by its path,
    /// including a successful pruning decision that requests no data segments.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn register_native_file_scan_source(
        &self,
        source: &super::PreparedVortexSource,
    ) -> Result<()> {
        if let Some(identity) = &source.0.identity {
            self.native_file_read_evidence(identity)?;
        }
        Ok(())
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn begin_native_file_scan(
        &self,
        source: &super::PreparedVortexSource,
        mut contract: shardloom_core::native_file_scan::NativeFileScanContract,
    ) -> Result<usize> {
        let identity = source.0.identity.as_ref().ok_or_else(|| {
            resident_error("native file scan evidence requires a held source generation")
        })?;
        let mut evidence = self
            .file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?;
        contract.source = evidence.source(identity, self.memory())?.0;
        evidence.begin(contract, self.memory())
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn begin_native_file_scan_path(
        &self,
        path: &std::path::Path,
        contract: shardloom_core::native_file_scan::NativeFileScanContract,
    ) -> Result<usize> {
        let _temporary = self.memory().reserve(
            (path.as_os_str().len() as u64)
                .checked_mul(4)
                .and_then(|bytes| bytes.checked_add(4096))
                .ok_or_else(|| resident_error("scan evidence path capacity overflow"))?,
        )?;
        let path = std::path::absolute(path).map_err(super::native_error)?;
        self.file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?
            .begin_path(&path, contract, self.memory())
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn add_native_file_scan_rows(&self, index: usize, rows: u64) -> Result<()> {
        self.file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?
            .add_rows(index, rows)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn take_native_file_scan_evidence(
        &self,
    ) -> Result<(
        shardloom_core::native_file_scan::NativeFileScanEvidence,
        Option<MemoryLease>,
    )> {
        self.drain_io();
        self.check_cancelled()?;
        let (mut report, lease) = self
            .file_evidence
            .lock()
            .map(|mut evidence| evidence.take())
            .map_err(|_| resident_error("native file execution evidence poisoned"))?;
        report.session_segment_cache = Some(self.owner.source_segments.validate_evidence()?);
        Ok((report, lease))
    }

    /// Connect an existing provider path to the held reader in this operation.
    /// This never reopens a source to manufacture provenance.
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn record_native_file_scan_path(
        &self,
        path: &std::path::Path,
        contract: shardloom_core::native_file_scan::NativeFileScanContract,
    ) -> Result<()> {
        let bytes = u64::try_from(path.as_os_str().len())
            .ok()
            .and_then(|bytes| bytes.checked_mul(4))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| resident_error("scan evidence path capacity overflow"))?;
        let _temporary = self.memory().reserve(bytes)?;
        let path = std::path::absolute(path).map_err(super::native_error)?;
        self.file_evidence
            .lock()
            .map_err(|_| resident_error("native file execution evidence poisoned"))?
            .record_path(&path, contract, self.memory())
    }

    pub(crate) fn record_variant_expression(
        &self,
        rows: u64,
        normalized: bool,
        format_bridge: bool,
    ) -> Result<()> {
        self.variant_expression_work
            .lock()
            .map_err(|_| resident_error("Variant expression evidence poisoned"))?
            .record(rows, normalized, format_bridge)
    }

    #[cfg(all(feature = "native-plan-observation", unix))]
    pub(crate) fn observe_physical(
        &self,
        update: impl FnOnce(&mut crate::native_physical_observation::Work),
    ) -> Result<()> {
        let mut work = self
            .physical_work
            .lock()
            .map_err(|_| resident_error("physical work evidence poisoned"))?;
        update(&mut work);
        Ok(())
    }

    pub(crate) fn record_native_join_work(
        &self,
        work: &shardloom_core::native_join_work::NativeJoinWork,
    ) -> Result<()> {
        self.join_work
            .lock()
            .map_err(|_| resident_error("native join work evidence poisoned"))?
            .merge(*work)
    }

    pub(crate) fn record_native_count_partial_work(
        &self,
        work: shardloom_core::native_count_partial_work::NativeCountPartialWork,
    ) -> Result<()> {
        self.count_partial_work
            .lock()
            .map_err(|_| resident_error("native grouped COUNT partial evidence poisoned"))?
            .merge(work)
    }

    pub(crate) fn append_native_count_partial_work(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) -> Result<()> {
        certificate.count_partial_work.merge(
            *self
                .count_partial_work
                .lock()
                .map_err(|_| resident_error("native grouped COUNT partial evidence poisoned"))?,
        )
    }

    pub(crate) fn append_native_join_work(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) -> Result<()> {
        certificate.join_work.merge(
            *self
                .join_work
                .lock()
                .map_err(|_| resident_error("native join work evidence poisoned"))?,
        )
    }

    pub(crate) fn append_variant_expression_certificate(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) -> Result<()> {
        self.variant_expression_work
            .lock()
            .map_err(|_| resident_error("Variant expression evidence poisoned"))?
            .append(certificate);
        Ok(())
    }

    pub(crate) fn record_dictionary_expression(
        &self,
        work: &crate::native_dictionary_expression::Work,
    ) -> Result<()> {
        self.dictionary_expression_work
            .lock()
            .map_err(|_| resident_error("dictionary expression evidence poisoned"))?
            .merge(work)
    }

    pub(crate) fn append_dictionary_expression_certificate(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) -> Result<()> {
        self.dictionary_expression_work
            .lock()
            .map_err(|_| resident_error("dictionary expression evidence poisoned"))?
            .append(certificate);
        Ok(())
    }

    /// Aggregate at owner boundaries only. No input values or per-row trace survive.
    pub(crate) fn record_capability_decision(
        &self,
        capability: shardloom_core::native_io_decisions::NativeIoCapability,
        outcome: shardloom_core::native_io_decisions::NativeIoDecisionOutcome,
        reason: shardloom_core::native_io_decisions::NativeIoDecisionReason,
        observed: shardloom_core::native_io_decisions::NativeIoObservedWork,
    ) -> Result<()> {
        self.record_capability_decisions(capability, 1, outcome, reason, observed)
    }

    pub(crate) fn record_capability_decisions(
        &self,
        capability: shardloom_core::native_io_decisions::NativeIoCapability,
        count: u64,
        outcome: shardloom_core::native_io_decisions::NativeIoDecisionOutcome,
        reason: shardloom_core::native_io_decisions::NativeIoDecisionReason,
        observed: shardloom_core::native_io_decisions::NativeIoObservedWork,
    ) -> Result<()> {
        self.capability_decisions
            .lock()
            .map_err(|_| resident_error("native capability decision evidence poisoned"))?
            .record_many(capability, count, outcome, reason, observed)
    }

    pub(crate) fn capability_decisions(
        &self,
    ) -> Result<shardloom_core::native_io_decisions::NativeIoCapabilityDecisions> {
        self.capability_decisions
            .lock()
            .map(|decisions| *decisions)
            .map_err(|_| resident_error("native capability decision evidence poisoned"))
    }

    pub(crate) fn append_capability_decisions(
        &self,
        certificate: &mut shardloom_core::NativeIoCertificate,
    ) -> Result<()> {
        certificate
            .capability_decisions
            .merge(&self.capability_decisions()?)
    }

    pub(crate) fn record_adaptive_work(
        &self,
        owner: crate::native_work_sizing::Owner,
        shape: shardloom_exec::adaptive_work::WorkShape,
    ) {
        self.adaptive_work
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record(owner, shape);
    }

    pub(crate) fn append_adaptive_work_certificate(&self, proof: &mut String) {
        self.adaptive_work
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .append_certificate(proof);
    }

    pub(crate) fn record_adaptive_work_decline(
        &self,
        owner: crate::native_work_sizing::Owner,
        denial: shardloom_exec::adaptive_work::WorkDenial,
    ) {
        self.adaptive_work
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .record_decline(owner, denial);
    }

    /// Immutable floating semantics of the admitted session, not a call override.
    #[must_use]
    pub fn float_policy(&self) -> shardloom_core::FloatPolicy {
        self.owner.float_policy
    }

    /// The fixed recursive-work bound of this admitted session.
    #[must_use]
    pub fn recursion_limit(&self) -> shardloom_core::RecursionLimit {
        self.owner.recursion_limit
    }

    /// Metadata-only admission cannot be expanded into scanning or construction.
    pub(crate) fn check_general_execution(&self) -> Result<()> {
        self.check_cancelled()?;
        if self.class != CallClass::General {
            return Err(resident_error(
                "native execution requires a general operation grant",
            ));
        }
        Ok(())
    }

    /// Effective CPU grant includes the calling thread.
    #[must_use]
    pub fn cpu_lanes(&self) -> usize {
        match &self.gate {
            Gate::Exclusive { .. } => self.owner.cpu_limit(),
            Gate::Serving(permit) => permit.lanes,
            // One range already occupies one lane of its parent. It cannot
            // recursively allocate the parent's grant to nested operators.
            Gate::Worker { .. } => 1,
        }
    }

    fn io_lanes(&self) -> usize {
        match &self.gate {
            Gate::Worker { io_lanes, .. } => *io_lanes,
            _ => self.cpu_lanes(),
        }
    }

    /// Lanes available to new CPU work at this point, including the caller.
    /// The operation's I/O admission can be wider than this CPU window.
    #[cfg(feature = "vortex-local-primitives")]
    pub(crate) fn compute_lanes(&self) -> usize {
        self.cpu_lanes()
            .saturating_sub(self.owner.provider_background_workers)
            .saturating_sub(self.background_lanes.load(Ordering::Acquire))
            .max(1)
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn lease_background(&self, count: usize) -> Result<BackgroundLanes<'_>> {
        self.check_general_execution()?;
        if count != 0 {
            let limit = self
                .cpu_lanes()
                .saturating_sub(1 + self.owner.provider_background_workers);
            self.background_lanes
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    used.checked_add(count).filter(|&next| next <= limit)
                })
                .map_err(|_| {
                    resident_error("native background workers exceed the available CPU grant")
                })?;
        }
        Ok(BackgroundLanes {
            borrowed: &self.background_lanes,
            count,
        })
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(crate) fn provider_drivers(&self, enabled: bool) -> Result<(ProviderDrivers<'_>, usize)> {
        let additional = if enabled { self.compute_lanes() - 1 } else { 0 };
        let lanes = self.lease_background(additional)?;
        let drivers = super::ResidentWorkerGroup::new(&self.owner.runtime, additional)
            .map_err(super::native_error)?;
        // Struct fields drop in order. Do not return lanes until threads join.
        Ok((
            ProviderDrivers {
                _drivers: drivers,
                _lanes: lanes,
            },
            additional + self.owner.provider_background_workers,
        ))
    }

    #[must_use]
    pub fn queue_time(&self) -> Duration {
        match &self.gate {
            Gate::Exclusive { queue, .. } => *queue,
            Gate::Serving(permit) => permit.queue_time,
            Gate::Worker { queue_time, .. } => *queue_time,
        }
    }

    #[must_use]
    pub fn timing(&self) -> ResidentCallTiming {
        ResidentCallTiming {
            queue: self.queue_time(),
            service: self.admitted.elapsed(),
        }
    }

    /// # Errors
    /// Returns the existing deterministic cooperative cancellation error.
    pub fn check_cancelled(&self) -> Result<()> {
        self.cancellation.check()
    }

    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    #[must_use]
    pub fn native_session(&self) -> &VortexSession {
        &self.owner.session
    }

    #[must_use]
    pub fn runtime(&self) -> &vortex::io::runtime::current::CurrentThreadRuntime {
        &self.owner.runtime
    }

    #[must_use]
    pub fn memory(&self) -> &shardloom_exec::live_memory::LiveMemoryPool {
        &self.owner.memory
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn scan_hits(
        &self,
        source: &Arc<SourceIdentity>,
    ) -> super::source_segment_cache::ScanHits {
        super::source_segment_cache::ScanHits::new(
            &self.owner.source_segments,
            source,
            self.operation,
        )
    }

    #[cfg(feature = "vortex-local-primitives")]
    pub(crate) fn shared_compute_pool(
        &self,
        requested_parallelism: usize,
    ) -> Result<Option<Arc<shardloom_exec::compute_pool::ComputePool>>> {
        self.owner
            .shared_compute_pool(requested_parallelism.min(self.compute_lanes()))
    }

    /// Prepare a source with this operation's session without entering its
    /// admission gate again. Keep the identity under the operation's credit
    /// and final generation check even if the scan drops its input first.
    #[cfg(unix)]
    pub(crate) fn with_scan_file<T>(
        &self,
        path: &std::path::Path,
        scan: impl FnOnce(&super::PreparedVortexSource) -> Result<T>,
    ) -> Result<T> {
        let identity = self.capture_opened_source(path)?;
        // The opening driver can outlive the last blocking read. Keep the
        // same reader guard as a segment scan until that driver is gone.
        let reader = self.file_io_scope()?.retain_reader(self.memory())?;
        let source = super::ResidentVortexSession(Arc::clone(self.owner)).prepare_admitted_file(
            identity,
            self,
            Some(reader),
        )?;
        scan(&source)
    }

    pub(super) fn belongs_to(&self, owner: &RuntimeOwner) -> bool {
        std::ptr::eq(self.owner.as_ref(), owner)
    }

    pub(crate) fn merge_worker_delta(&self, delta: WorkerExecutionDelta) -> Result<()> {
        if !delta.opened_sources.values.is_empty() {
            self.opened_sources
                .lock()
                .map_err(|_| resident_error("source generation ownership poisoned"))?
                .absorb(delta.opened_sources, self.memory())?;
        }
        self.adaptive_work
            .lock()
            .map_err(|_| resident_error("adaptive work evidence poisoned"))?
            .merge(&delta.adaptive_work);
        self.capability_decisions
            .lock()
            .map_err(|_| resident_error("native capability decision evidence poisoned"))?
            .merge(&delta.capability_decisions)?;
        self.join_work
            .lock()
            .map_err(|_| resident_error("native join work evidence poisoned"))?
            .merge(delta.join_work)?;
        #[cfg(all(feature = "native-plan-observation", unix))]
        self.observe_physical(|work| work.merge(delta.physical_work))?;
        self.count_partial_work
            .lock()
            .map_err(|_| resident_error("native grouped COUNT partial evidence poisoned"))?
            .merge(delta.count_partial_work)?;
        self.dictionary_expression_work
            .lock()
            .map_err(|_| resident_error("dictionary expression evidence poisoned"))?
            .merge(&delta.dictionary_expression_work)?;
        Ok(())
    }

    pub(super) fn io_scope(&self) -> Option<Arc<IoScope>> {
        self.io.get().cloned()
    }

    pub(super) fn drain_io(&self) {
        if let Some(scope) = self.io.get() {
            scope.close_and_drain(&self.owner.runtime);
        }
    }

    fn capture_opened_source(&self, path: &std::path::Path) -> Result<Arc<SourceIdentity>> {
        self.check_general_execution()?;
        // A conservative control estimate, distinct from provider buffer
        // accounting. Reserve before opening or copying the local pathname.
        let bytes = u64::try_from(path.as_os_str().len())
            .ok()
            .and_then(|bytes| bytes.checked_mul(2))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| resident_error("source identity capacity overflow"))?;
        let ownership = self.owner.memory.reserve(bytes)?;
        let mut sources = self
            .opened_sources
            .lock()
            .map_err(|_| resident_error("source generation ownership poisoned"))?;
        sources.reserve(self.memory(), 1)?;
        self.check_cancelled()?;
        let identity = Arc::new(SourceIdentity::capture(path)?);
        sources.values.push((Arc::clone(&identity), ownership));
        Ok(identity)
    }

    /// Synchronous primitive adapters can open another file under this same
    /// operation. Its generation stays held until the final I/O drain, without
    /// retaining every file's decoded footer or creating a second runtime.
    pub(crate) async fn open_local_file(
        &self,
        path: &std::path::Path,
    ) -> vortex::error::VortexResult<VortexFile> {
        self.open_local_file_with_identity(path)
            .await
            .map(|(file, _)| file)
    }

    /// The context owns the final generation check. A partition reader can
    /// also check that same handle before another occurrence uses the view.
    pub(crate) async fn open_local_file_with_identity(
        &self,
        path: &std::path::Path,
    ) -> vortex::error::VortexResult<(VortexFile, Arc<SourceIdentity>)> {
        #[cfg(all(test, debug_assertions, feature = "vortex-local-primitives", unix))]
        crate::local_primitives::native_relational_observation::record_local_file_open();
        let identity = self
            .capture_opened_source(path)
            .map_err(|error| vortex_err!("{error}"))?;
        let scope = self
            .file_io_scope()
            .map_err(|error| vortex_err!("{error}"))?;
        // Opening creates a provider read driver even for a footer-only count.
        // Track that driver's destruction before replacing its segment source;
        // the operation cannot return while it still owns the shared grant.
        let input = Arc::new(super::ResidentFileReadAt {
            identity: Arc::clone(&identity),
            allocator: self.owner.session.host_allocator(),
            handle: self.owner.runtime.handle(),
            concurrency: self.io_lanes(),
            scope: Some(Arc::clone(scope)),
            reader_owner: Some(
                scope
                    .retain_reader(&self.owner.memory)
                    .map_err(|error| vortex_err!("{error}"))?,
            ),
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            evidence: Some(
                self.native_file_read_evidence(&identity)
                    .map_err(|error| vortex_err!("{error}"))?,
            ),
        });
        #[cfg(all(feature = "native-binary-objects", unix))]
        let footer = crate::binary_object::catalog::read_footer(Arc::clone(&identity), self)
            .map_err(|error| vortex_err!("{error}"))?;
        let options = self
            .owner
            .session
            .open_options()
            .with_coalescing_amplification_limit(super::COALESCING_AMPLIFICATION_LIMIT)
            .with_layout_reader_cache();
        #[cfg(all(feature = "native-binary-objects", unix))]
        let options = options.with_footer(footer);
        let file = options.open(input).await?;
        #[cfg(all(feature = "native-binary-objects", unix))]
        let objects = crate::binary_object::catalog::prepare(&file, &identity, self)
            .map_err(|error| vortex_err!("{error}"))?;
        self.check_cancelled()
            .map_err(|error| vortex_err!("{error}"))?;
        identity
            .validate()
            .map_err(|error| vortex_err!("{error}"))?;
        let source = self
            .build_operation_segment_source(&file, &identity)
            .map_err(|error| vortex_err!("{error}"))?;
        let view = file.with_segment_source(source);
        #[cfg(all(feature = "native-binary-objects", unix))]
        {
            // Metadata reads completed synchronously. Keep this I/O scope live
            // for the following table scan; the caller owns the final drain.
            identity
                .validate()
                .map_err(|error| vortex_err!("{error}"))?;
            crate::binary_object::Arena::get(self.native_session())
                .and_then(|arena| arena.insert_batch(objects.value(), self.cancellation()))
                .map_err(|error| vortex_err!("{error}"))?;
        }
        Ok((view, identity))
    }

    pub(crate) fn finish_opened_sources(&self) -> Result<()> {
        self.drain_io();
        self.check_cancelled()?;
        let sources = self
            .opened_sources
            .lock()
            .map_err(|_| resident_error("source generation ownership poisoned"))?;
        for (identity, _) in &sources.values {
            self.check_cancelled()?;
            identity.validate()?;
        }
        Ok(())
    }

    /// Retain the already-bound compatibility generation through final delivery.
    /// Reader and range admission use the same operation as native file scans.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io", unix))]
    pub(crate) fn local_source_reader(
        &self,
        identity: Arc<SourceIdentity>,
        metrics: Arc<super::LocalReadMetrics>,
    ) -> Result<super::OwnedLocalRead> {
        self.check_general_execution()?;
        identity.validate()?;
        {
            let mut sources = self
                .opened_sources
                .lock()
                .map_err(|_| resident_error("source generation ownership poisoned"))?;
            if !sources.holds_last(&identity) {
                let ownership = self.memory().reserve(4096)?;
                sources.reserve(self.memory(), 1)?;
                sources.values.push((Arc::clone(&identity), ownership));
            }
        }
        super::OwnedLocalRead::new(
            identity,
            self.memory(),
            self.cancellation(),
            metrics,
            Some(Arc::clone(self.file_io_scope()?)),
        )
    }

    fn file_io_scope(&self) -> Result<&Arc<IoScope>> {
        if self.io.get().is_none() {
            // Ordinary calls need the same cancellation/drain boundary as
            // serving calls. Allocate it only for file execution: metadata and
            // retained in-memory results do not acquire an unused I/O owner.
            // Their reader concurrency and live allocator remain the limits;
            // this private budget adds lifetime tracking, not a serving policy.
            let budget = self
                .owner
                .io_budget
                .clone()
                .unwrap_or_else(|| IoBudget::new(usize::MAX, u64::MAX));
            let scope = IoScope::deferred(budget, &self.owner.memory, self.cancellation.clone())?;
            let _ = self.io.set(scope);
        }
        self.io
            .get()
            .ok_or_else(|| resident_error("native file execution has no I/O owner"))
    }

    pub(super) fn checkout_file_view<'a>(
        &self,
        slots: &Arc<ResidentLayoutSlotPool>,
        file: &'a VortexFile,
        identity: Option<&Arc<SourceIdentity>>,
    ) -> Result<FileViewLease<'a>> {
        let Some(identity) = identity else {
            return Ok(FileViewLease::Borrowed(file));
        };
        #[cfg(unix)]
        let retain_enabled = self.owner.source_segments.is_enabled();
        #[cfg(not(unix))]
        let retain_enabled = true;
        #[cfg(all(test, debug_assertions, feature = "vortex-local-primitives", unix))]
        crate::local_primitives::native_relational_observation::record_file_view_checkout();
        let operation_source = self.build_operation_segment_source(file, identity)?;
        let slot = slots.checkout(
            file,
            &self.owner.memory,
            Arc::clone(&operation_source),
            self.operation,
        );
        Ok(FileViewLease::Slot(Box::new(SlotGuard {
            pool: Arc::clone(slots),
            slot: Some(slot),
            operation_source: Some(operation_source),
            operation: self.operation,
            retain_enabled,
            clean: false,
        })))
    }

    fn build_operation_segment_source(
        &self,
        file: &VortexFile,
        identity: &Arc<SourceIdentity>,
    ) -> Result<Arc<dyn SegmentSource>> {
        self.check_general_execution()?;
        let scope = self.file_io_scope()?;
        // Keep the held descriptor, parsed footer and user metadata while giving
        // each operation an exact I/O lifetime; it never reopens or caches answers.
        let reader = super::ResidentFileReadAt {
            identity: Arc::clone(identity),
            allocator: self.owner.session.host_allocator(),
            handle: self.owner.runtime.handle(),
            concurrency: self.io_lanes(),
            scope: Some(Arc::clone(scope)),
            reader_owner: None,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            evidence: None,
        };
        let source = DeferredFileSegments {
            segments: file.footer().segment_map().clone(),
            reader,
            scope: Arc::clone(scope),
            memory: self.owner.memory.clone(),
            source: Arc::new(OnceLock::new()),
            operation: self.operation,
            cancellation: self.cancellation.clone(),
            #[cfg(unix)]
            cache: Arc::clone(&self.owner.source_segments),
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            evidence: Arc::clone(&self.file_evidence),
            #[cfg(all(test, unix, feature = "vortex-write"))]
            observation: super::read_observer::operation_observation(),
        };
        let source: Arc<dyn SegmentSource> = Arc::new(LazySharedFileSegments {
            inner: source,
            shared: OnceLock::new(),
        });
        #[cfg(all(test, unix, feature = "vortex-write"))]
        let source = super::file_pruning_tests::observe_operation_segments(source);
        Ok(source)
    }
}

const MAX_LAYOUT_SLOTS: usize = 16;

#[derive(Debug, Clone)]
struct SlotHostAllocator {
    inner: crate::owned_buffers::ReservedHostAllocator,
    external_live: Arc<AtomicU64>,
}

struct TrackedExternalReservation {
    _inner: HostMemoryReservation,
    bytes: u64,
    external_live: Arc<AtomicU64>,
}

impl Drop for TrackedExternalReservation {
    fn drop(&mut self) {
        self.external_live.fetch_sub(self.bytes, Ordering::Release);
    }
}

struct TrackedSlotAllocation {
    bytes: u64,
    external_live: Arc<AtomicU64>,
}

impl Drop for TrackedSlotAllocation {
    fn drop(&mut self) {
        self.external_live.fetch_sub(self.bytes, Ordering::Release);
    }
}

struct TrackedSlotWritableBuffer {
    buffer: WritableHostBuffer,
    allocation: TrackedSlotAllocation,
}

impl HostBufferMut for TrackedSlotWritableBuffer {
    fn len(&self) -> usize {
        self.buffer.len()
    }

    fn alignment(&self) -> Alignment {
        self.buffer.alignment()
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buffer.as_mut_slice()
    }

    fn freeze(self: Box<Self>) -> ByteBuffer {
        let Self { buffer, allocation } = *self;
        buffer.freeze().with_retained_owner(Arc::new(allocation))
    }
}

impl HostAllocator for SlotHostAllocator {
    fn allocate(&self, len: usize, alignment: Alignment) -> VortexResult<WritableHostBuffer> {
        let capacity = crate::owned_buffers::allocation_capacity(len, alignment)?;
        let buffer = self.inner.allocate(len, alignment)?;
        self.external_live.fetch_add(capacity, Ordering::Relaxed);
        Ok(WritableHostBuffer::new(Box::new(
            TrackedSlotWritableBuffer {
                buffer,
                allocation: TrackedSlotAllocation {
                    bytes: capacity,
                    external_live: Arc::clone(&self.external_live),
                },
            },
        )))
    }

    fn reserve_external(&self, len: usize) -> VortexResult<HostMemoryReservation> {
        let inner = self.inner.reserve_external(len)?;
        let bytes = u64::try_from(len)
            .map_err(|_| vortex_err!("native slot external reservation size overflow"))?;
        self.external_live.fetch_add(bytes, Ordering::Relaxed);
        Ok(HostMemoryReservation::new(TrackedExternalReservation {
            _inner: inner,
            bytes,
            external_live: Arc::clone(&self.external_live),
        }))
    }
}

#[derive(Default)]
struct SlotSegmentDispatch {
    active: RwLock<Option<Arc<dyn SegmentSource>>>,
    in_flight: Arc<AtomicUsize>,
    poisoned: Arc<AtomicBool>,
}

struct InFlightGuard {
    in_flight: Arc<AtomicUsize>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::Release);
    }
}

impl SlotSegmentDispatch {
    fn set(&self, delegate: Option<Arc<dyn SegmentSource>>) {
        let mut active = self
            .active
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *active = delegate;
    }

    fn has_inflight(&self) -> bool {
        self.in_flight.load(Ordering::Acquire) != 0
    }

    fn is_poisoned(&self) -> bool {
        self.poisoned.load(Ordering::Acquire)
    }
}

impl SegmentSource for SlotSegmentDispatch {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let delegate = self
            .active
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        if let Some(delegate) = delegate {
            self.in_flight.fetch_add(1, Ordering::AcqRel);
            let guard = InFlightGuard {
                in_flight: Arc::clone(&self.in_flight),
            };
            let poisoned = Arc::clone(&self.poisoned);
            let future = delegate.request(id);
            async move {
                let _guard = guard;
                let result = future.await;
                if result.is_err() {
                    poisoned.store(true, Ordering::Release);
                }
                result
            }
            .boxed()
        } else {
            self.poisoned.store(true, Ordering::Release);
            futures::future::ready(Err(vortex_err!("resident file segment dispatch is closed")))
                .boxed()
        }
    }
}

pub(super) struct ResidentLayoutSlot {
    file: VortexFile,
    dispatch: Arc<SlotSegmentDispatch>,
    published: bool,
    pending_operation: Option<u64>,
}

/// Pool of `VortexFile` handles whose persistent `SegmentSource` dispatch
/// preserves `LayoutReader` and V2 scan caches across queries while isolating
/// each operation's `IoScope`, cancellation, evidence, and segment-reuse hooks.
#[derive(Default)]
pub(super) struct ResidentLayoutSlotPool {
    idle: Mutex<Vec<ResidentLayoutSlot>>,
    external_live: Arc<AtomicU64>,
}

impl ResidentLayoutSlotPool {
    pub(super) fn retained_external_bytes(&self) -> u64 {
        self.external_live.load(Ordering::Acquire)
    }

    pub(super) fn clear(&self) {
        let drained = {
            let mut idle = self
                .idle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *idle)
        };
        drop(drained);
    }

    pub(super) fn try_clear(&self) {
        if let Ok(mut idle) = self.idle.try_lock() {
            idle.clear();
        }
    }

    #[cfg(unix)]
    pub(super) fn complete_operation(&self, operation: u64) {
        let mut idle = self
            .idle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for slot in &mut *idle {
            if !slot.published && slot.pending_operation == Some(operation) {
                slot.published = true;
                slot.pending_operation = None;
            }
        }
    }

    #[cfg(unix)]
    pub(super) fn discard_uncompleted_operation(&self, operation: u64) {
        let mut discarded = Vec::new();
        {
            let mut idle = self
                .idle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut index = 0;
            while index < idle.len() {
                if !idle[index].published && idle[index].pending_operation == Some(operation) {
                    discarded.push(idle.swap_remove(index));
                } else {
                    index += 1;
                }
            }
        }
        drop(discarded);
    }

    fn checkout(
        &self,
        base_file: &VortexFile,
        memory: &LiveMemoryPool,
        delegate: Arc<dyn SegmentSource>,
        operation: u64,
    ) -> ResidentLayoutSlot {
        let existing = {
            let mut idle = self
                .idle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            idle.iter()
                .rposition(|slot| slot.published || slot.pending_operation == Some(operation))
                .map(|index| idle.remove(index))
        };
        let slot = existing.unwrap_or_else(|| {
            let dispatch = Arc::new(SlotSegmentDispatch::default());
            let slot_allocator: vortex::array::memory::HostAllocatorRef =
                Arc::new(SlotHostAllocator {
                    inner: crate::owned_buffers::ReservedHostAllocator::new(memory.clone()),
                    external_live: Arc::clone(&self.external_live),
                });
            let reader_ctx =
                vortex::layout::LayoutReaderContext::new().with_storage_allocator(slot_allocator);
            let file = base_file
                .clone()
                .with_layout_reader_context(reader_ctx)
                .with_segment_source(Arc::clone(&dispatch) as Arc<dyn SegmentSource>);
            ResidentLayoutSlot {
                file,
                dispatch,
                published: false,
                pending_operation: Some(operation),
            }
        });
        slot.dispatch.set(Some(delegate));
        slot
    }

    fn checkin(&self, slot: ResidentLayoutSlot) {
        let overflow = {
            let mut idle = self
                .idle
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if idle.len() < MAX_LAYOUT_SLOTS {
                idle.push(slot);
                None
            } else {
                Some(slot)
            }
        };
        drop(overflow);
    }
}

pub(super) struct SlotGuard {
    pool: Arc<ResidentLayoutSlotPool>,
    slot: Option<ResidentLayoutSlot>,
    operation_source: Option<Arc<dyn SegmentSource>>,
    operation: u64,
    retain_enabled: bool,
    clean: bool,
}

impl Drop for SlotGuard {
    fn drop(&mut self) {
        self.operation_source = None;
        if let Some(slot) = self.slot.take() {
            slot.dispatch.set(None);
            if self.clean
                && self.retain_enabled
                && !slot.dispatch.has_inflight()
                && !slot.dispatch.is_poisoned()
            {
                self.pool.checkin(slot);
            }
        }
    }
}

pub(super) enum FileViewLease<'a> {
    Borrowed(&'a VortexFile),
    Slot(Box<SlotGuard>),
}

impl FileViewLease<'_> {
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn is_slot(&self) -> bool {
        matches!(self, Self::Slot(_))
    }

    pub(super) fn file(&self) -> &VortexFile {
        match self {
            Self::Borrowed(file) => file,
            Self::Slot(guard) => {
                &guard
                    .slot
                    .as_ref()
                    .expect("slot lease active until drop")
                    .file
            }
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn operation_segment_source(&self) -> Arc<dyn SegmentSource> {
        match self {
            Self::Borrowed(file) => file.segment_source(),
            Self::Slot(guard) => guard
                .operation_source
                .as_ref()
                .expect("operation segment source active")
                .clone(),
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn set_delegate(&self, delegate: Arc<dyn SegmentSource>) {
        if let Self::Slot(guard) = self
            && let Some(slot) = &guard.slot
        {
            slot.dispatch.set(Some(delegate));
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(super) fn restore_operation_delegate(&self) {
        if let Self::Slot(guard) = self
            && let Some(slot) = &guard.slot
        {
            slot.dispatch.set(guard.operation_source.clone());
        }
    }

    pub(super) fn detach_operation(&mut self) {
        if let Self::Slot(guard) = self {
            guard.operation_source = None;
            if let Some(slot) = &guard.slot {
                slot.dispatch.set(None);
                if slot.dispatch.has_inflight() || slot.dispatch.is_poisoned() {
                    guard.clean = false;
                    guard.slot = None;
                }
            }
        }
    }

    pub(super) fn mark_completed(&mut self) {
        if let Self::Slot(guard) = self
            && guard.retain_enabled
            && let Some(slot) = &mut guard.slot
            && slot.file.has_cached_layout_reader()
            && !slot.dispatch.has_inflight()
            && !slot.dispatch.is_poisoned()
        {
            #[cfg(unix)]
            if !slot.published {
                slot.pending_operation = Some(guard.operation);
            }
            #[cfg(not(unix))]
            {
                slot.published = true;
                slot.pending_operation = None;
            }
            guard.clean = true;
        }
    }

    pub(super) fn preserve_if_previously_completed_and_healthy(&mut self) {
        if let Self::Slot(guard) = self
            && guard.retain_enabled
            && let Some(slot) = &guard.slot
            && slot.published
            && !slot.dispatch.has_inflight()
            && !slot.dispatch.is_poisoned()
        {
            guard.clean = true;
        }
    }
}

/// Keep footer inspection and pruning ahead of reader admission. The first
/// actual segment request admits the existing native provider exactly once;
/// failures remain attached to this operation and never reopen/replay a source.
#[derive(Clone)]
struct DeferredFileSegments {
    segments: SegmentMap,
    reader: super::ResidentFileReadAt,
    scope: Arc<IoScope>,
    memory: shardloom_exec::live_memory::LiveMemoryPool,
    source: Arc<OnceLock<SharedVortexResult<AdmittedFileSegments>>>,
    operation: u64,
    cancellation: CancellationToken,
    #[cfg(unix)]
    cache: Arc<super::source_segment_cache::Store>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    evidence: Arc<Mutex<super::file_evidence::Evidence>>,
    #[cfg(all(test, unix, feature = "vortex-write"))]
    observation: Option<super::read_observer::OperationObservation>,
}

struct AdmittedFileSegments {
    source: FileSegmentSource<SegmentMap>,
}

/// Register live sharing when a future is constructed, before its first poll.
/// Deferring registration until polling loses a still-live first request when
/// a second future is constructed before that first future is consumed.
struct LazySharedFileSegments {
    inner: DeferredFileSegments,
    shared: OnceLock<SharedSegmentSource<DeferredFileSegments>>,
}

impl SegmentSource for LazySharedFileSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let request = self
            .shared
            .get_or_init(|| SharedSegmentSource::new(self.inner.clone()))
            .request(id);
        let source = self.inner.clone();
        async move {
            source
                .cancellation
                .check()
                .map_err(|error| vortex_err!("{error}"))?;
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            source
                .evidence
                .lock()
                .map_err(|_| vortex_err!("native file evidence poisoned"))?
                .source(&source.reader.identity, &source.memory)
                .map_err(|error| vortex_err!("{error}"))?
                .1
                .segment_requested()
                .map_err(|error| vortex_err!("{error}"))?;
            request.await
        }
        .boxed()
    }
}

impl SegmentSource for DeferredFileSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let source = self.clone();
        async move { source.read(id).await }.boxed()
    }
}

impl DeferredFileSegments {
    async fn read(
        &self,
        id: SegmentId,
    ) -> vortex::error::VortexResult<vortex::array::buffer::BufferHandle> {
        self.cancellation
            .check()
            .map_err(|error| vortex_err!("{error}"))?;
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let evidence = self
            .evidence
            .lock()
            .map_err(|_| vortex_err!("native file evidence poisoned"))?
            .source(&self.reader.identity, &self.memory)
            .map_err(|error| vortex_err!("{error}"))?
            .1;
        #[cfg(unix)]
        let epoch = match self
            .cache
            .lookup(&self.reader.identity, id, self.operation)?
        {
            super::source_segment_cache::Lookup::Disabled => None,
            super::source_segment_cache::Lookup::Hit { buffer, cross_call } => {
                self.cancellation
                    .check()
                    .map_err(|error| vortex_err!("{error}"))?;
                #[cfg(all(feature = "vortex-local-primitives", unix))]
                evidence
                    .cache_lookup(Some((buffer.len(), cross_call)))
                    .map_err(|error| vortex_err!("{error}"))?;
                #[cfg(not(feature = "vortex-local-primitives"))]
                let _ = cross_call;
                return Ok(vortex::array::buffer::BufferHandle::new_host(buffer));
            }
            super::source_segment_cache::Lookup::Miss { epoch } => {
                #[cfg(all(feature = "vortex-local-primitives", unix))]
                evidence
                    .cache_lookup(None)
                    .map_err(|error| vortex_err!("{error}"))?;
                Some(epoch)
            }
        };
        let source = self.source.get_or_init(|| {
            // Footer inspection may finish with no spare memory and no data
            // scan. Admit reader evidence only when a segment is requested.
            let reader = super::ResidentFileReadAt {
                reader_owner: Some(
                    self.scope
                        .retain_reader(&self.memory)
                        .map_err(|error| Arc::new(vortex_err!("{error}")))?,
                ),
                #[cfg(all(feature = "vortex-local-primitives", unix))]
                evidence: Some(Arc::clone(&evidence)),
                ..self.reader.clone()
            };
            #[cfg(all(test, unix, feature = "vortex-write"))]
            let reader =
                super::read_observer::observe_operation_reader(reader, self.observation.as_ref());
            // Live-request sharing wraps this lazy source, so it registers
            // requests before polling without admitting a reader prematurely.
            Ok(AdmittedFileSegments {
                source: FileSegmentSource::open_with_segments_and_coalescing_limit(
                    self.segments.clone(),
                    reader,
                    self.reader.handle.clone(),
                    RequestMetrics::new(
                        &vortex::metrics::DefaultMetricsRegistry::default(),
                        Vec::new(),
                    ),
                    super::COALESCING_AMPLIFICATION_LIMIT,
                ),
            })
        });
        let source = source.as_ref().map_err(vortex::error::VortexError::from)?;
        let result = source.source.request(id).await?;
        self.cancellation
            .check()
            .map_err(|error| vortex_err!("{error}"))?;
        #[cfg(unix)]
        if let Some(epoch) = epoch {
            let copied =
                self.cache
                    .retain(&self.reader.identity, id, self.operation, epoch, &result)?;
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            evidence
                .cache_copy(copied.copied_bytes, copied.stored)
                .map_err(|error| vortex_err!("{error}"))?;
            #[cfg(not(feature = "vortex-local-primitives"))]
            let _ = copied;
        }
        self.cancellation
            .check()
            .map_err(|error| vortex_err!("{error}"))?;
        Ok(result)
    }
}

impl Drop for NativeExecutionContext<'_> {
    fn drop(&mut self) {
        self.drain_io();
        if !matches!(self.gate, Gate::Worker { .. }) {
            #[cfg(unix)]
            self.owner
                .source_segments
                .discard_uncompleted_operation(self.operation);
            #[cfg(unix)]
            if let Ok(sources) = self.opened_sources.get_mut() {
                for (identity, _) in &sources.values {
                    self.owner
                        .source_segments
                        .invalidate_source(identity, false);
                }
            }
        }
        // Release the observer before field destruction unlocks admission.
        // Otherwise the next exclusive call can see the prior weak scope alive.
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        self.compare_work.take();
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        self.matcher_reuse.take();
    }
}

/// Owned, `Send + 'static` delta produced by a bounded worker context and
/// merged atomically back into its parent [`NativeExecutionContext`].
pub(crate) struct WorkerExecutionDelta {
    opened_sources: OpenedSources,
    adaptive_work: crate::native_work_sizing::Reports,
    capability_decisions: shardloom_core::native_io_decisions::NativeIoCapabilityDecisions,
    join_work: shardloom_core::native_join_work::NativeJoinWork,
    #[cfg(all(feature = "native-plan-observation", unix))]
    physical_work: crate::native_physical_observation::Work,
    count_partial_work: shardloom_core::native_count_partial_work::NativeCountPartialWork,
    dictionary_expression_work: crate::native_dictionary_expression::Work,
}

/// Bounded worker scope borrowing the parent session's `RuntimeOwner`,
/// `LiveMemoryPool`, operation identity, and linked child cancellation token
/// without reacquiring exclusive session admission.
#[derive(Clone)]
pub(crate) struct WorkerContextScope {
    owner: Arc<RuntimeOwner>,
    class: CallClass,
    operation: u64,
    cancellation: CancellationToken,
    io_lanes: usize,
    queue_time: Duration,
    exclusive_coverage: bool,
}

impl WorkerContextScope {
    pub(super) fn from_context(
        owner: Arc<RuntimeOwner>,
        context: &NativeExecutionContext<'_>,
        cancellation: CancellationToken,
    ) -> Result<Self> {
        if !context.belongs_to(&owner) {
            return Err(resident_error(
                "worker scope context belongs to a different session",
            ));
        }
        context.check_general_execution()?;
        Ok(Self {
            owner,
            class: context.class,
            operation: context.operation,
            cancellation,
            io_lanes: context.io_lanes(),
            queue_time: context.queue_time(),
            exclusive_coverage: matches!(
                &context.gate,
                Gate::Exclusive { .. }
                    | Gate::Worker {
                        exclusive_coverage: true,
                        ..
                    }
            ),
        })
    }

    pub(crate) fn with_context<R>(
        &self,
        execute: impl FnOnce(&NativeExecutionContext<'_>) -> Result<R>,
    ) -> Result<(R, WorkerExecutionDelta)> {
        self.cancellation.check()?;
        let worker_context = NativeExecutionContext {
            owner: &self.owner,
            class: self.class,
            operation: self.operation,
            cancellation: self.cancellation.clone(),
            io: OnceLock::new(),
            admitted: Instant::now(),
            gate: Gate::Worker {
                io_lanes: self.io_lanes,
                queue_time: self.queue_time,
                exclusive_coverage: self.exclusive_coverage,
            },
            #[cfg(feature = "vortex-local-primitives")]
            background_lanes: AtomicUsize::new(0),
            opened_sources: Mutex::new(OpenedSources::default()),
            adaptive_work: Mutex::default(),
            capability_decisions: Mutex::default(),
            variant_expression_work: Mutex::default(),
            dictionary_expression_work: Mutex::default(),
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            compare_work: None,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            matcher_reuse: OnceLock::new(),
            join_work: Mutex::default(),
            #[cfg(all(feature = "native-plan-observation", unix))]
            physical_work: Mutex::default(),
            count_partial_work: Mutex::default(),
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            file_evidence: Arc::default(),
        };
        #[cfg(all(feature = "native-plan-observation", unix))]
        let computation = crate::native_physical_observation::Scope::enter();
        let value = execute(&worker_context)?;
        worker_context.drain_io();
        worker_context.check_cancelled()?;
        let opened_sources = std::mem::take(
            &mut *worker_context
                .opened_sources
                .lock()
                .map_err(|_| resident_error("worker source generation ownership poisoned"))?,
        );
        let adaptive_work = *worker_context
            .adaptive_work
            .lock()
            .map_err(|_| resident_error("worker adaptive work evidence poisoned"))?;
        let capability_decisions = *worker_context
            .capability_decisions
            .lock()
            .map_err(|_| resident_error("worker capability decision evidence poisoned"))?;
        let join_work = *worker_context
            .join_work
            .lock()
            .map_err(|_| resident_error("worker join work evidence poisoned"))?;
        let count_partial_work = *worker_context
            .count_partial_work
            .lock()
            .map_err(|_| resident_error("worker count partial evidence poisoned"))?;
        let dictionary_expression_work = std::mem::take(
            &mut *worker_context
                .dictionary_expression_work
                .lock()
                .map_err(|_| resident_error("worker dictionary expression evidence poisoned"))?,
        );
        let delta = WorkerExecutionDelta {
            opened_sources,
            adaptive_work,
            capability_decisions,
            join_work,
            #[cfg(all(feature = "native-plan-observation", unix))]
            physical_work: {
                let mut work = *worker_context
                    .physical_work
                    .lock()
                    .map_err(|_| resident_error("worker physical work evidence poisoned"))?;
                computation.complete(&mut work);
                work
            },
            count_partial_work,
            dictionary_expression_work,
        };
        Ok((value, delta))
    }
}

use vortex::array::memory::HostMemorySessionExt as _;
