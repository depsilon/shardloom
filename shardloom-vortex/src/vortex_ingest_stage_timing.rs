//! Observed ingest scopes. Work spans overlap; they are not CPU or exclusive wall time.

#[derive(Clone, Copy)]
pub(crate) enum Stage {
    Validation,
    Projection,
    ArrowConversion,
    ReaderLockWait,
    OrderedHandoffWait,
    TextCanonicalize,
    TextZstd,
    NumericProbe,
    NumericCompress,
    NumericPreserve,
    TextDictionaryPreserve,
    ArrowOwnership,
}

impl Stage {
    const COUNT: usize = Self::ArrowOwnership as usize + 1;

    // Keep stable evidence order. The retired text compactor has no recorder
    // or counter. Historical consumers still get its five zero-valued fields.
    const EVIDENCE: [(&'static str, Option<Self>); Self::COUNT + 1] = [
        ("stream_validation", Some(Self::Validation)),
        ("stream_projection", Some(Self::Projection)),
        ("stream_arrow_conversion", Some(Self::ArrowConversion)),
        ("stream_reader_lock_wait", Some(Self::ReaderLockWait)),
        (
            "stream_ordered_handoff_wait",
            Some(Self::OrderedHandoffWait),
        ),
        ("text_canonicalize", Some(Self::TextCanonicalize)),
        ("text_compact", None),
        ("text_zstd", Some(Self::TextZstd)),
        ("numeric_probe", Some(Self::NumericProbe)),
        ("numeric_compress", Some(Self::NumericCompress)),
        ("numeric_preserve", Some(Self::NumericPreserve)),
        (
            "text_dictionary_preserve",
            Some(Self::TextDictionaryPreserve),
        ),
        ("stream_arrow_ownership", Some(Self::ArrowOwnership)),
    ];
}

/// First failed transfer condition at the existing Arrow ownership boundary.
#[derive(Clone, Copy)]
pub(super) enum ArrowCopyReason {
    CopyPolicy,
    EmptyRegion,
    NonzeroPointerOffset,
    UnknownAlignment,
    MisalignedPointer,
    UniqueStandardOwnerUnproved,
    ExcessCapacity,
}

impl ArrowCopyReason {
    const NAMED: [(Self, &'static str); 7] = [
        (Self::CopyPolicy, "policy_requires_copy"),
        (Self::EmptyRegion, "empty_region"),
        (Self::NonzeroPointerOffset, "nonzero_pointer_offset"),
        (Self::UnknownAlignment, "unknown_alignment"),
        (Self::MisalignedPointer, "misaligned_pointer"),
        (
            Self::UniqueStandardOwnerUnproved,
            "unique_standard_owner_unproved",
        ),
        (Self::ExcessCapacity, "capacity_exceeds_copy_charge"),
    ];
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct CopiedRegions {
    regions: u64,
    visible_bytes: u64,
}

/// Counts of successful copied regions grouped by the first failed transfer proof.
/// A shared or nonstandard owner can both fail the same Arrow uniqueness test.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ArrowCopyReasons([CopiedRegions; ArrowCopyReason::NAMED.len()]);

impl ArrowCopyReasons {
    /// Interpretation shared by the preparation and relational input reports.
    pub const SCOPE: &'static str = "completed_arrow_intake;first_failed_transfer_condition_per_copied_region;regions_and_visible_bytes;unobserved_reasons_omitted;shared_and_nonstandard_owners_indistinguishable_when_unique_standard_proof_fails";

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn record(&mut self, reason: ArrowCopyReason, bytes: u64) {
        // Whole-batch region and byte counters are checked before recording this subset.
        let volume = &mut self.0[reason as usize];
        volume.regions += 1;
        volume.visible_bytes += bytes;
    }

    #[cfg(any(
        all(feature = "vortex-write", any(test, feature = "universal-format-io")),
        all(feature = "vortex-local-primitives", unix)
    ))]
    pub(crate) fn merge(&mut self, other: &Self) {
        for (total, batch) in self.0.iter_mut().zip(&other.0) {
            total.regions = total.regions.saturating_add(batch.regions);
            total.visible_bytes = total.visible_bytes.saturating_add(batch.visible_bytes);
        }
    }

    /// Whether this boundary recorded no copied regions, including empty regions.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.iter().all(|volume| volume.regions == 0)
    }

    /// Bounded reason map for the completed intake, including zero-byte copies.
    #[must_use]
    pub fn evidence_json(&self) -> String {
        let mut observed = serde_json::Map::new();
        for (reason, name) in ArrowCopyReason::NAMED {
            let volume = &self.0[reason as usize];
            if volume.regions != 0 {
                observed.insert(
                    name.into(),
                    serde_json::json!({
                        "regions": volume.regions, "visible_bytes": volume.visible_bytes,
                    }),
                );
            }
        }
        serde_json::Value::Object(observed).to_string()
    }
}

/// Exact copied/transferred regions and allocation charges for one batch admission.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArrowOwnershipCounts {
    pub(crate) copy_reasons: ArrowCopyReasons,
    pub(crate) buffer_regions: u64,
    pub(crate) copied_buffer_bytes: u64,
    pub(crate) copied_allocation_bytes: u64,
    pub(crate) repeated_buffer_regions: u64,
    pub(crate) repeated_buffer_bytes: u64,
    pub(crate) transferred_buffer_regions: u64,
    pub(crate) transferred_buffer_bytes: u64,
    pub(crate) transferred_allocation_bytes: u64,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct WorkSpan {
    nanos: u64,
    calls: u64,
    rows: u64,
    input_bytes: u64,
    output_bytes: u64,
}

/// Successful selected-text packing, reconstructed from exact emitted frames.
/// These cumulative requested scratch extents are not live memory or codec totals.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct TextPackingCounts {
    completed_calls: u64,
    valid_values: u64,
    payload_bytes: u64,
    frame_index_entries: u64,
    frame_index_bytes: u64,
}

impl TextPackingCounts {
    fn append_fields(&self, fields: &mut Vec<(String, String)>) {
        fields.push((
            "vortex_ingest_text_packing_scope".into(),
            "successful_selected_text_zstd_calls;exact_completed_frame_metadata;payload_includes_length_prefixes;one_native_usize_index_per_frame;cumulative_requested_scratch_bytes_not_peak_memory_or_codec_total;failed_calls_excluded".into(),
        ));
        for (suffix, value) in [
            ("completed_calls", self.completed_calls),
            ("valid_values", self.valid_values),
            ("payload_bytes", self.payload_bytes),
            ("frame_index_entries", self.frame_index_entries),
            ("frame_index_bytes", self.frame_index_bytes),
        ] {
            fields.push((
                format!("vortex_ingest_text_packing_{suffix}"),
                value.to_string(),
            ));
        }
    }
}

/// Measured scopes inside the native ingest implementation, independent of wall totals.
/// Provider-stage bytes are logical estimates; the Arrow ownership span records actual
/// copied region bytes and full admitted allocation charges, not physical I/O traffic.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct VortexIngestStageReport {
    spans: [WorkSpan; Stage::COUNT],
    ownership_counts: ArrowOwnershipCounts,
    text_packing: TextPackingCounts,
    text_active_nanos: u64,
    identity_projection_batches: u64,
    conversion_prefetch: shardloom_exec::adaptive_work::AdaptiveWorkReport,
}

impl VortexIngestStageReport {
    /// Stable production evidence; no value here substitutes for end-to-end duration.
    #[must_use]
    pub fn evidence_fields(&self) -> Vec<(String, String)> {
        self.collect_fields(false)
    }

    /// Public projection keys, including evidence emitted only by active owners.
    pub fn evidence_field_names() -> impl Iterator<Item = String> {
        Self::default()
            .collect_fields(true)
            .into_iter()
            .map(|(key, _)| key)
    }

    fn collect_fields(&self, include_optional_names: bool) -> Vec<(String, String)> {
        let mut fields = vec![
            ("vortex_ingest_stage_time_scope".into(), "summed_monotonic_elapsed_work_spans_may_overlap_not_cpu_or_exclusive_wall".into()),
            ("vortex_ingest_stage_byte_scope".into(), "provider_stage_bytes_are_array_memory_size_estimates_may_share_storage_not_allocations_or_io_zero_where_not_measured;stream_arrow_ownership_input_bytes_are_actual_copied_regions;output_bytes_are_full_new_copy_allocation_charges_including_alignment".into()),
            ("vortex_ingest_ownership_scope".into(), "copies_include_values_validity_and_children;full_new_copy_charges_include_alignment;controlled_parquet_transfer_requires_unique_standard_allocation_zero_pointer_offset_typed_alignment_and_full_retained_credit;generic_external_owners_keep_copies;repeated_regions_are_exact_held_pointer_and_length_within_one_batch;unadmitted_original_owners_and_provider_allocations_excluded;observer_map_metadata_not_allocator_charged;ownership_work_includes_observation_allocation_copy_transfer_and_validation_not_pure_memcpy".into()),
            ("vortex_ingest_ownership_buffer_regions".into(), self.ownership_counts.buffer_regions.to_string()),
            ("vortex_ingest_ownership_copied_buffer_bytes".into(), self.ownership_counts.copied_buffer_bytes.to_string()),
            ("vortex_ingest_ownership_copied_allocation_bytes".into(), self.ownership_counts.copied_allocation_bytes.to_string()),
            ("vortex_ingest_ownership_repeated_buffer_regions".into(), self.ownership_counts.repeated_buffer_regions.to_string()),
            ("vortex_ingest_ownership_repeated_buffer_bytes".into(), self.ownership_counts.repeated_buffer_bytes.to_string()),
            ("vortex_ingest_ownership_transferred_buffer_regions".into(), self.ownership_counts.transferred_buffer_regions.to_string()),
            ("vortex_ingest_ownership_transferred_buffer_bytes".into(), self.ownership_counts.transferred_buffer_bytes.to_string()),
            ("vortex_ingest_ownership_transferred_allocation_bytes".into(), self.ownership_counts.transferred_allocation_bytes.to_string()),
            ("vortex_ingest_stage_coverage".into(), "stream_validation_projection_conversion_and_nested_ownership_reader_lock_ordered_wait_selected_text_codec_numeric_probe_and_post_coalescing_numeric_codec".into()),
            ("vortex_ingest_numeric_codec_scope".into(), "non_dict_primitive_data_after_coalescing;edition_admitted_btrblocks_without_integer_or_float_dict_selection;one_job_per_leaf;global_writer_concurrency_not_bounded_here;probe_result_not_reused".into()),
            ("vortex_ingest_dictionary_probe_scope".into(), "baseline_legacy_array_session_empty_edition_whitelist_preserved;canonical_primitive_probe_omitted_when_dict_not_admitted;probe_counters_count_actual_provider_calls;other_inputs_keep_built_in_canonical_or_constant_decisions;not_full_dictionary_or_text_scheme_selection".into()),
            ("vortex_ingest_text_dictionary_preserve_scope".into(), "economical_existing_utf8_dict_within_row_block_before_repartition;native_code_compression;unchanged_value_owner_and_dictionary_epoch;one_zone_per_input;counter_excludes_statistics_and_serialization".into()),
            ("vortex_ingest_legacy_encode_write_scope".into(), "measured_inclusive_provider_writer_wall_including_compression_not_exclusive_io".into()),
            ("vortex_ingest_legacy_encode_write_semantics".into(), "v2_inclusive_wall;historical_wall_minus_summed_compression_values_not_comparable".into()),
            ("vortex_ingest_legacy_stream_conversion_scope".into(), "validation_and_conversion_work_first_batch_also_includes_writer_admission_and_target_preparation".into()),
            ("vortex_ingest_legacy_stream_decode_scope".into(), "source_reader_pull_elapsed_minus_derived_build_includes_source_wait_not_decode_cpu".into()),
            ("vortex_ingest_text_active_scope".into(), "union_of_selected_text_canonicalize_zstd_scopes_not_cpu_time_not_all_writer_work".into()),
            ("vortex_ingest_text_active_nanos".into(), self.text_active_nanos.to_string()),
            ("vortex_ingest_identity_projection_batches".into(), self.identity_projection_batches.to_string()),
        ];
        for (name, stage) in Stage::EVIDENCE {
            let span = stage
                .map(|stage| self.spans[stage as usize])
                .unwrap_or_default();
            for (suffix, value) in [
                ("work_nanos", span.nanos),
                ("calls", span.calls),
                ("rows", span.rows),
                ("input_bytes", span.input_bytes),
                ("output_bytes", span.output_bytes),
            ] {
                fields.push((format!("vortex_ingest_{name}_{suffix}"), value.to_string()));
            }
        }
        self.text_packing.append_fields(&mut fields);
        if include_optional_names || self.ownership_counts.buffer_regions > 0 {
            fields.push((
                "vortex_ingest_ownership_copy_reasons".into(),
                self.ownership_counts.copy_reasons.evidence_json(),
            ));
            fields.push((
                "vortex_ingest_ownership_copy_reason_scope".into(),
                ArrowCopyReasons::SCOPE.into(),
            ));
        }
        let work = self.conversion_prefetch;
        if include_optional_names || work.completed_windows != 0 || work.declined_windows != 0 {
            fields.push((
                "vortex_ingest_conversion_prefetch_scope".into(),
                "completed_non_eof_task_admission_windows;task_credits_and_admitted_copy_overlap;retained_sources_and_outputs_share_pool;queue_ceiling_unchanged;not_provider_allocator_or_rss_bound".into(),
            ));
            for (suffix, value) in [
                ("completed_windows", work.completed_windows),
                ("deferred_windows", work.declined_windows),
                ("headroom_limited_windows", work.headroom_limited_windows),
                ("shrunk_windows", work.shrunk_windows),
                ("grown_windows", work.grown_windows),
                ("minimum_tasks", work.minimum_units),
                ("maximum_tasks", work.maximum_units),
                ("minimum_headroom_bytes", work.minimum_headroom_bytes),
                ("ceiling_bytes", work.ceiling_bytes),
                ("peak_estimated_bytes", work.peak_estimated_bytes_per_lane),
                (
                    "maximum_deferred_required_bytes",
                    work.maximum_declined_required_bytes,
                ),
            ] {
                fields.push((
                    format!("vortex_ingest_conversion_prefetch_{suffix}"),
                    value.to_string(),
                ));
            }
        }
        fields
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn with_stream(mut self, stream: &Self) -> Self {
        for stage in [
            Stage::Validation,
            Stage::Projection,
            Stage::ArrowConversion,
            Stage::ReaderLockWait,
            Stage::OrderedHandoffWait,
            Stage::ArrowOwnership,
        ] {
            self.spans[stage as usize] = stream.spans[stage as usize];
        }
        self.ownership_counts = stream.ownership_counts;
        self.identity_projection_batches = stream.identity_projection_batches;
        self.conversion_prefetch = stream.conversion_prefetch;
        self
    }
}

#[test]
fn legacy_writer_field_declares_corrected_inclusive_wall_semantics() {
    let fields = VortexIngestStageReport::default()
        .evidence_fields()
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        fields["vortex_ingest_legacy_encode_write_scope"],
        "measured_inclusive_provider_writer_wall_including_compression_not_exclusive_io"
    );
    assert!(
        fields["vortex_ingest_legacy_encode_write_semantics"]
            .contains("historical_wall_minus_summed_compression_values_not_comparable")
    );
}

#[cfg(feature = "vortex-write")]
mod measured {
    use super::{
        ArrowOwnershipCounts, Stage, TextPackingCounts, VortexIngestStageReport, WorkSpan,
    };
    use std::{
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, Ordering},
        },
        time::{Duration, Instant},
    };

    #[derive(Debug, Default)]
    struct Counter {
        nanos: AtomicU64,
        calls: AtomicU64,
        rows: AtomicU64,
        input_bytes: AtomicU64,
        output_bytes: AtomicU64,
    }

    fn add(counter: &AtomicU64, value: u64) {
        let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |old| {
            Some(old.saturating_add(value))
        });
    }

    #[derive(Debug, Default)]
    struct ActiveState {
        active: usize,
        since: Option<Instant>,
        nanos: u64,
    }

    impl ActiveState {
        fn begin(&mut self, now: Instant) {
            if self.active == 0 {
                self.since = Some(now);
            }
            self.active += 1;
        }
        fn end(&mut self, now: Instant) {
            self.active -= 1;
            if self.active == 0
                && let Some(start) = self.since.take()
            {
                self.nanos = self.nanos.saturating_add(nanos(now.duration_since(start)));
            }
        }
    }

    fn nanos(duration: Duration) -> u64 {
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
    }

    #[derive(Debug, Default, Clone)]
    pub(crate) struct IngestStageTimings {
        counters: Arc<[Counter; Stage::COUNT]>,
        active: Arc<Mutex<ActiveState>>,
        identities: Arc<AtomicU64>,
        ownership_counts: Arc<Mutex<ArrowOwnershipCounts>>,
        text_packing: Arc<Mutex<TextPackingCounts>>,
        conversion_prefetch: Arc<Mutex<shardloom_exec::adaptive_work::AdaptiveWorkReport>>,
    }

    impl IngestStageTimings {
        pub(crate) fn record_text_packing(&self, frames: &[vortex_zstd::ZstdFrameMetadata]) {
            let entries = u64::try_from(frames.len()).unwrap_or(u64::MAX);
            let mut counts = self
                .text_packing
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            counts.completed_calls = counts.completed_calls.saturating_add(1);
            counts.frame_index_entries = counts.frame_index_entries.saturating_add(entries);
            counts.frame_index_bytes = counts.frame_index_bytes.saturating_add(
                entries.saturating_mul(u64::try_from(size_of::<usize>()).unwrap_or(u64::MAX)),
            );
            for frame in frames {
                counts.valid_values = counts.valid_values.saturating_add(frame.num_values());
                counts.payload_bytes = counts
                    .payload_bytes
                    .saturating_add(frame.uncompressed_bytes());
            }
        }

        #[cfg(feature = "universal-format-io")]
        pub(crate) fn complete_conversion_prefetch(
            &self,
            shape: shardloom_exec::adaptive_work::WorkShape,
        ) {
            self.conversion_prefetch
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .record(shape);
        }

        #[cfg(feature = "universal-format-io")]
        pub(crate) fn defer_conversion_prefetch(
            &self,
            denial: shardloom_exec::adaptive_work::WorkDenial,
        ) {
            self.conversion_prefetch
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .record_decline(denial);
        }

        pub(crate) fn record(
            &self,
            stage: Stage,
            elapsed: Duration,
            rows: u64,
            input_bytes: u64,
            output_bytes: u64,
        ) {
            let counter = &self.counters[stage as usize];
            add(&counter.nanos, nanos(elapsed));
            add(&counter.calls, 1);
            add(&counter.rows, rows);
            add(&counter.input_bytes, input_bytes);
            add(&counter.output_bytes, output_bytes);
        }
        #[cfg(any(test, feature = "universal-format-io"))]
        pub(crate) fn record_ownership(
            &self,
            elapsed: Duration,
            rows: u64,
            counts: ArrowOwnershipCounts,
        ) {
            self.record(
                Stage::ArrowOwnership,
                elapsed,
                rows,
                counts.copied_buffer_bytes,
                counts.copied_allocation_bytes,
            );
            let mut total = self
                .ownership_counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            total.buffer_regions = total.buffer_regions.saturating_add(counts.buffer_regions);
            total.copy_reasons.merge(&counts.copy_reasons);
            total.copied_buffer_bytes = total
                .copied_buffer_bytes
                .saturating_add(counts.copied_buffer_bytes);
            total.copied_allocation_bytes = total
                .copied_allocation_bytes
                .saturating_add(counts.copied_allocation_bytes);
            total.repeated_buffer_regions = total
                .repeated_buffer_regions
                .saturating_add(counts.repeated_buffer_regions);
            total.repeated_buffer_bytes = total
                .repeated_buffer_bytes
                .saturating_add(counts.repeated_buffer_bytes);
            total.transferred_buffer_regions = total
                .transferred_buffer_regions
                .saturating_add(counts.transferred_buffer_regions);
            total.transferred_buffer_bytes = total
                .transferred_buffer_bytes
                .saturating_add(counts.transferred_buffer_bytes);
            total.transferred_allocation_bytes = total
                .transferred_allocation_bytes
                .saturating_add(counts.transferred_allocation_bytes);
        }
        #[cfg(feature = "universal-format-io")]
        pub(crate) fn identity_projection(&self) {
            add(&self.identities, 1);
        }
        pub(crate) fn text_scope(&self) -> ActiveGuard {
            self.active
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .begin(Instant::now());
            ActiveGuard(Arc::clone(&self.active))
        }
        pub(crate) fn snapshot(&self) -> VortexIngestStageReport {
            VortexIngestStageReport {
                spans: std::array::from_fn(|index| {
                    let counter = &self.counters[index];
                    WorkSpan {
                        nanos: counter.nanos.load(Ordering::Relaxed),
                        calls: counter.calls.load(Ordering::Relaxed),
                        rows: counter.rows.load(Ordering::Relaxed),
                        input_bytes: counter.input_bytes.load(Ordering::Relaxed),
                        output_bytes: counter.output_bytes.load(Ordering::Relaxed),
                    }
                }),
                ownership_counts: *self
                    .ownership_counts
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                text_packing: *self
                    .text_packing
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                text_active_nanos: self
                    .active
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .nanos,
                identity_projection_batches: self.identities.load(Ordering::Relaxed),
                conversion_prefetch: *self
                    .conversion_prefetch
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            }
        }
    }

    pub(crate) struct ActiveGuard(Arc<Mutex<ActiveState>>);
    impl Drop for ActiveGuard {
        fn drop(&mut self) {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .end(Instant::now());
        }
    }

    #[test]
    fn overlapping_work_is_not_subtracted_from_wall_time() {
        let now = Instant::now();
        let mut active = ActiveState::default();
        active.begin(now);
        active.begin(now + Duration::from_nanos(10));
        active.end(now + Duration::from_nanos(30));
        active.end(now + Duration::from_nanos(40));
        active.begin(now + Duration::from_nanos(70));
        active.end(now + Duration::from_nanos(80));
        assert_eq!(active.nanos, 50); // 40ns union plus 10ns; not 70ns summed work.
        assert_eq!(active.active, 0);
    }

    #[test]
    fn ownership_counts_aggregate_across_cloned_handles() {
        let timings = IngestStageTimings::default();
        let clone = timings.clone();
        timings.record_ownership(
            Duration::from_nanos(5),
            2,
            ArrowOwnershipCounts {
                buffer_regions: 3,
                copied_buffer_bytes: 40,
                copied_allocation_bytes: 48,
                repeated_buffer_regions: 1,
                repeated_buffer_bytes: 8,
                transferred_buffer_regions: 1,
                transferred_buffer_bytes: 16,
                transferred_allocation_bytes: 24,
                ..ArrowOwnershipCounts::default()
            },
        );
        clone.record_ownership(
            Duration::from_nanos(7),
            4,
            ArrowOwnershipCounts {
                buffer_regions: 2,
                copied_buffer_bytes: 12,
                copied_allocation_bytes: 16,
                repeated_buffer_regions: 2,
                repeated_buffer_bytes: 6,
                ..ArrowOwnershipCounts::default()
            },
        );

        let report = timings.snapshot();
        assert_eq!(report.ownership_counts.buffer_regions, 5);
        assert_eq!(report.ownership_counts.copied_buffer_bytes, 52);
        assert_eq!(report.ownership_counts.copied_allocation_bytes, 64);
        assert_eq!(report.ownership_counts.repeated_buffer_regions, 3);
        assert_eq!(report.ownership_counts.repeated_buffer_bytes, 14);
        assert_eq!(report.ownership_counts.transferred_buffer_regions, 1);
        assert_eq!(report.ownership_counts.transferred_buffer_bytes, 16);
        assert_eq!(report.ownership_counts.transferred_allocation_bytes, 24);
        assert_eq!(report.spans[Stage::ArrowOwnership as usize].calls, 2);
        assert_eq!(report.spans[Stage::ArrowOwnership as usize].rows, 6);
        assert_eq!(report.spans[Stage::ArrowOwnership as usize].input_bytes, 52);
        assert_eq!(
            report.spans[Stage::ArrowOwnership as usize].output_bytes,
            64
        );
    }

    #[test]
    fn completed_text_frames_report_sparse_packing_extents_across_handles() {
        use vortex::array::arrays::VarBinViewArray;
        use vortex::{VortexSessionDefault as _, array::VortexSessionExecute as _};

        let session = vortex::session::VortexSession::default();
        let mut ctx = session.create_execution_ctx();
        let timings = IngestStageTimings::default();
        for (input, owner) in [
            (
                VarBinViewArray::from_iter_str(std::iter::repeat_n("", 16_385)),
                timings.clone(),
            ),
            (
                VarBinViewArray::from_iter_str(std::iter::empty::<&str>()),
                timings.clone(),
            ),
        ] {
            let data =
                vortex_zstd::ZstdData::from_var_bin_view_without_dict(&input, 0, 8_192, &mut ctx)
                    .unwrap();
            owner.record_text_packing(data.frame_metadata());
        }
        let report = timings.snapshot();
        #[cfg(feature = "universal-format-io")]
        let report = report.with_stream(&VortexIngestStageReport::default());
        let fields = report
            .evidence_fields()
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(fields["vortex_ingest_text_packing_completed_calls"], "2");
        assert_eq!(fields["vortex_ingest_text_packing_valid_values"], "16385");
        assert_eq!(fields["vortex_ingest_text_packing_payload_bytes"], "65540");
        assert_eq!(
            fields["vortex_ingest_text_packing_frame_index_entries"],
            "3"
        );
        assert_eq!(
            fields["vortex_ingest_text_packing_frame_index_bytes"],
            (3 * size_of::<usize>()).to_string()
        );
        assert!(fields["vortex_ingest_text_packing_scope"].contains("failed_calls_excluded"));
    }

    #[cfg(feature = "universal-format-io")]
    #[test]
    fn with_stream_carries_ownership_without_replacing_writer_spans() {
        let writer = IngestStageTimings::default();
        writer.record(Stage::TextZstd, Duration::from_nanos(11), 9, 30, 20);
        let stream = IngestStageTimings::default();
        stream.record(Stage::Validation, Duration::from_nanos(3), 9, 10, 10);
        stream.record_ownership(
            Duration::from_nanos(5),
            9,
            ArrowOwnershipCounts {
                buffer_regions: 4,
                copied_buffer_bytes: 100,
                copied_allocation_bytes: 128,
                repeated_buffer_regions: 1,
                repeated_buffer_bytes: 16,
                ..ArrowOwnershipCounts::default()
            },
        );

        let report = writer.snapshot().with_stream(&stream.snapshot());
        assert_eq!(report.spans[Stage::Validation as usize].calls, 1);
        assert_eq!(report.spans[Stage::TextZstd as usize].calls, 1);
        assert_eq!(report.spans[Stage::TextZstd as usize].output_bytes, 20);
        let fields = report
            .evidence_fields()
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(fields["vortex_ingest_text_zstd_work_nanos"], "11");
        assert!(!fields["vortex_ingest_text_active_scope"].contains("compact"));
        for suffix in ["calls", "work_nanos", "rows", "input_bytes", "output_bytes"] {
            assert_eq!(fields[&format!("vortex_ingest_text_compact_{suffix}")], "0");
        }
        assert_eq!(report.spans[Stage::ArrowOwnership as usize].calls, 1);
        assert_eq!(
            report.spans[Stage::ArrowOwnership as usize].input_bytes,
            100
        );
        assert_eq!(
            report.spans[Stage::ArrowOwnership as usize].output_bytes,
            128
        );
        assert_eq!(report.ownership_counts.buffer_regions, 4);
        assert_eq!(report.ownership_counts.copied_buffer_bytes, 100);
        assert_eq!(report.ownership_counts.copied_allocation_bytes, 128);
        assert_eq!(report.ownership_counts.repeated_buffer_regions, 1);
        assert_eq!(report.ownership_counts.repeated_buffer_bytes, 16);
    }

    #[test]
    fn ownership_evidence_has_stable_values_and_scope() {
        let timings = IngestStageTimings::default();
        timings.record_ownership(
            Duration::from_nanos(5),
            1,
            ArrowOwnershipCounts {
                buffer_regions: 2,
                copied_buffer_bytes: 24,
                copied_allocation_bytes: 32,
                repeated_buffer_regions: 1,
                repeated_buffer_bytes: 8,
                ..ArrowOwnershipCounts::default()
            },
        );
        let fields = timings
            .snapshot()
            .evidence_fields()
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(fields["vortex_ingest_ownership_buffer_regions"], "2");
        assert_eq!(fields["vortex_ingest_ownership_copied_buffer_bytes"], "24");
        assert_eq!(
            fields["vortex_ingest_ownership_copied_allocation_bytes"],
            "32"
        );
        assert_eq!(
            fields["vortex_ingest_ownership_repeated_buffer_regions"],
            "1"
        );
        assert_eq!(fields["vortex_ingest_ownership_repeated_buffer_bytes"], "8");
        let scope = &fields["vortex_ingest_ownership_scope"];
        for token in [
            "copies_include_values_validity_and_children",
            "full_new_copy_charges_include_alignment",
            "repeated_regions_are_exact_held_pointer_and_length_within_one_batch",
            "original_owners_and_provider_allocations_excluded",
        ] {
            assert!(scope.contains(token));
        }
        assert!(fields["vortex_ingest_stage_byte_scope"].contains("actual_copied_regions"));
        assert!(
            fields["vortex_ingest_stage_byte_scope"]
                .contains("provider_stage_bytes_are_array_memory_size_estimates")
        );
    }
}

#[cfg(feature = "vortex-write")]
pub(super) use measured::IngestStageTimings;
