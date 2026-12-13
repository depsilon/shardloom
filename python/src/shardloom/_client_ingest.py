# SPDX-License-Identifier: Apache-2.0
"""Compatibility ingestion, source planning and readiness reports."""

from __future__ import annotations

from ._client_fields import (
    LOCAL_VORTEX_CERTIFIED_FIELDS,
    LOCAL_VORTEX_FALLBACK_ATTEMPTED_FIELDS,
    _all_bool_fields,
    _any_bool_field,
    _envelope_external_engine_invoked,
    _envelope_is_report_only_or_planned,
    _envelope_preserves_no_write,
    _envelope_reports_blocked_or_incomplete,
    _required_field,
)
from ._compat import dataclass
from .models import OutputEnvelope


@dataclass(frozen=True, slots=True)
class VortexIngestSmokeReport:
    """Typed view over a scoped local `vortex_ingest` prepare-once smoke."""

    envelope: OutputEnvelope

    @property
    def source_path(self) -> str:
        """Return the local source path admitted by UniversalIngress."""

        return _required_field(self.envelope, "source_path")

    @property
    def target_vortex_path(self) -> str:
        """Return the local Vortex artifact path written by the smoke."""

        return _required_field(self.envelope, "target_vortex_path")

    @property
    def workspace_path_safety_status(self) -> str | None:
        """Return the enforced workspace path safety status for the Vortex output."""

        return self.envelope.field("vortex_ingest_output_workspace_path_safety_status")

    @property
    def output_commit_status(self) -> str | None:
        """Return the local output commit status for the Vortex artifact."""

        return self.envelope.field("vortex_ingest_output_commit_status")

    @property
    def source_format(self) -> str:
        """Return the local source format."""

        return _required_field(self.envelope, "source_format")

    @property
    def source_adapter_id(self) -> str | None:
        """Return the selected local input adapter identifier."""

        return self.envelope.field("source_adapter_id")

    @property
    def source_adapter_registry_entry_id(self) -> str | None:
        """Return the selected local input adapter registry row."""

        return self.envelope.field("source_adapter_registry_entry_id")

    @property
    def source_adapter_feature_gate(self) -> str | None:
        """Return the feature gate required by the selected source adapter."""

        return self.envelope.field("source_adapter_feature_gate")

    @property
    def source_adapter_boundary(self) -> str | None:
        """Return the read/ingest boundary used by the selected source adapter."""

        return self.envelope.field("source_adapter_boundary")

    @property
    def vortex_ingest_status(self) -> str:
        """Return the `vortex_ingest` route status."""

        return _required_field(self.envelope, "vortex_ingest_status")

    @property
    def requested_memory_gb(self) -> int | None:
        """Return the requested Vortex preparation memory envelope."""

        return self.envelope.field_int("vortex_ingest_requested_memory_gb")

    @property
    def requested_max_parallelism(self) -> int | None:
        """Return the requested Vortex preparation parallelism envelope."""

        return self.envelope.field_int("vortex_ingest_requested_max_parallelism")

    @property
    def prepared_state_id(self) -> str:
        """Return the prepared-state identifier."""

        return _required_field(self.envelope, "prepared_state_id")

    @property
    def prepared_state_digest(self) -> str:
        """Return the prepared-state digest."""

        return _required_field(self.envelope, "prepared_state_digest")

    @property
    def vortex_artifact_digest(self) -> str:
        """Return the local Vortex artifact digest."""

        return _required_field(self.envelope, "vortex_artifact_digest")

    @property
    def input_row_count(self) -> int:
        """Return the input row count written into the prepared artifact."""

        return self.envelope.field_int("input_row_count", 0) or 0

    @property
    def writer_row_count(self) -> int:
        """Return the upstream Vortex writer row count."""

        return self.envelope.field_int("writer_row_count", 0) or 0

    @property
    def reopen_row_count(self) -> int:
        """Return the row count observed after reopening/scanning the artifact."""

        return self.envelope.field_int("reopen_row_count", 0) or 0

    @property
    def reopen_verification_status(self) -> str | None:
        """Return the Vortex reopen verification status."""

        return self.envelope.field("reopen_verification_status")

    @property
    def certification_level(self) -> str | None:
        """Return the requested ingest certification depth."""

        return self.envelope.field("certification_level")

    @property
    def certification_status(self) -> str | None:
        """Return the certification status for the prepare-once route."""

        return self.envelope.field("certification_status")

    @property
    def source_state_materialization_layout(self) -> str | None:
        """Return the SourceState materialization layout."""

        return self.envelope.field("source_state_materialization_layout")

    @property
    def source_state_parse_normalization(self) -> str | None:
        """Return the SourceState parse/normalization path."""

        return self.envelope.field("source_state_parse_normalization")

    @property
    def source_state_columnar_preserved(self) -> bool:
        """Whether the prepare-once route preserved a columnar SourceState."""

        return self.envelope.field_bool("source_state_columnar_preserved", False) is True

    @property
    def source_state_record_batch_count(self) -> int:
        """Return the number of columnar record batches in SourceState."""

        return self.envelope.field_int("source_state_record_batch_count", 0) or 0

    @property
    def source_to_columnar_millis(self) -> int:
        """Return source-to-columnar preparation time in milliseconds."""

        return self.envelope.field_int("source_to_columnar_millis", 0) or 0

    @property
    def vortex_array_build_millis(self) -> int:
        """Return Vortex array-build time in milliseconds."""

        return self.envelope.field_int("vortex_array_build_millis", 0) or 0

    @property
    def vortex_array_build_provider_kind(self) -> str | None:
        """Return the Vortex array-build provider kind."""

        return self.envelope.field("vortex_array_build_provider_kind")

    @property
    def vortex_array_build_provider_surface(self) -> str | None:
        """Return the Vortex array-build provider API surface."""

        return self.envelope.field("vortex_array_build_provider_surface")

    @property
    def vortex_array_build_strategy(self) -> str | None:
        """Return the Vortex array-build strategy."""

        return self.envelope.field("vortex_array_build_strategy")

    @property
    def vortex_array_build_input_layout(self) -> str | None:
        """Return the Vortex array-build input layout."""

        return self.envelope.field("vortex_array_build_input_layout")

    @property
    def vortex_array_build_record_batch_count(self) -> int:
        """Return the number of record batches handed to the Vortex provider."""

        return self.envelope.field_int("vortex_array_build_record_batch_count", 0) or 0

    @property
    def vortex_array_build_manual_scalar_copy_avoided(self) -> bool:
        """Whether the Vortex array build avoided the manual scalar-copy path."""

        return (
            self.envelope.field_bool(
                "vortex_array_build_manual_scalar_copy_avoided", False
            )
            is True
        )

    @property
    def vortex_preparation_spine_status(self) -> str | None:
        """Return the local Vortex preparation-spine status."""

        return self.envelope.field("vortex_preparation_spine_status")

    @property
    def vortex_preparation_spine_vortex_first_decision(self) -> str | None:
        """Return the Vortex-first provider decision for preparation."""

        return self.envelope.field("vortex_preparation_spine_vortex_first_decision")

    @property
    def vortex_preparation_spine_provider_kind(self) -> str | None:
        """Return the admitted preparation-spine provider kind."""

        return self.envelope.field("vortex_preparation_spine_provider_kind")

    @property
    def vortex_preparation_spine_provider_api_surface(self) -> str | None:
        """Return the provider API surface checked for preparation."""

        return self.envelope.field("vortex_preparation_spine_provider_api_surface")

    @property
    def vortex_preparation_spine_source_split_count(self) -> int:
        """Return the number of source splits recorded by the preparation spine."""

        return self.envelope.field_int(
            "vortex_preparation_spine_source_split_count", 0
        ) or 0

    @property
    def vortex_preparation_spine_source_split_refs(self) -> tuple[str, ...]:
        """Return source split refs recorded by the preparation spine."""

        value = self.envelope.field("vortex_preparation_spine_source_split_refs")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_preparation_spine_source_byte_range_refs(self) -> tuple[str, ...]:
        """Return source byte-range refs recorded by the preparation spine."""

        value = self.envelope.field("vortex_preparation_spine_source_byte_range_refs")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_preparation_spine_source_row_range_refs(self) -> tuple[str, ...]:
        """Return source row-range refs recorded by the preparation spine."""

        value = self.envelope.field("vortex_preparation_spine_source_row_range_refs")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_preparation_spine_native_io_certificate_status(self) -> str | None:
        """Return the Native I/O certificate posture for the preparation spine."""

        return self.envelope.field(
            "vortex_preparation_spine_native_io_certificate_status"
        )

    @property
    def vortex_scout_ingress_status(self) -> str | None:
        """Return scoped scout ingress and triage status."""

        return self.envelope.field("vortex_scout_ingress_status")

    @property
    def vortex_scout_ingress_anomaly_count(self) -> int:
        """Return the number of source anomalies reported by scout ingress."""

        return self.envelope.field_int("vortex_scout_ingress_anomaly_count", 0) or 0

    @property
    def vortex_scout_ingress_anomaly_families(self) -> tuple[str, ...]:
        """Return anomaly families reported by scout ingress."""

        value = self.envelope.field("vortex_scout_ingress_anomaly_families")
        return () if value in {None, "", "none"} else tuple(value.split(","))

    @property
    def vortex_scout_ingress_schema_drift_status(self) -> str | None:
        """Return schema-drift status reported by scout ingress."""

        return self.envelope.field("vortex_scout_ingress_schema_drift_status")

    @property
    def vortex_scout_ingress_unsupported_shape_status(self) -> str | None:
        """Return unsupported-shape status reported by scout ingress."""

        return self.envelope.field("vortex_scout_ingress_unsupported_shape_status")

    @property
    def vortex_scout_ingress_quarantine_required(self) -> bool:
        """Whether scout ingress requires quarantine planning."""

        return (
            self.envelope.field_bool(
                "vortex_scout_ingress_quarantine_required",
                False,
            )
            is True
        )

    @property
    def vortex_scout_ingress_quarantine_output_plan_status(self) -> str | None:
        """Return quarantine-output planning status."""

        return self.envelope.field("vortex_scout_ingress_quarantine_output_plan_status")

    @property
    def vortex_scout_ingress_unsupported_diagnostic_code(self) -> str | None:
        """Return the scout diagnostic code for blocked source admission."""

        return self.envelope.field("vortex_scout_ingress_unsupported_diagnostic_code")

    @property
    def vortex_scout_ingress_no_standalone_lane_status(self) -> str | None:
        """Return whether scout ingress stayed in the vortex_ingest route."""

        return self.envelope.field("vortex_scout_ingress_no_standalone_lane_status")

    @property
    def vortex_layout_write_advisor_status(self) -> str | None:
        """Return scoped layout/write advisor status."""

        return self.envelope.field("vortex_layout_write_advisor_status")

    @property
    def vortex_layout_write_advisor_strategy_admitted(self) -> bool:
        """Whether the layout/write advisor admitted the local strategy."""

        return (
            self.envelope.field_bool(
                "vortex_layout_write_advisor_strategy_admitted",
                False,
            )
            is True
        )

    @property
    def vortex_layout_write_advisor_runtime_decision_applied(self) -> bool:
        """Whether the admitted layout/write decision governed the writer path."""

        return (
            self.envelope.field_bool(
                "vortex_layout_write_advisor_runtime_decision_applied",
                False,
            )
            is True
        )

    @property
    def vortex_layout_write_advisor_selected_strategy(self) -> str | None:
        """Return the writer-validated layout/write strategy selection."""

        return self.envelope.field("vortex_layout_write_advisor_selected_strategy")

    @property
    def vortex_layout_write_advisor_strategy_decision_digest(self) -> str | None:
        """Return the stable digest for the writer-validated strategy decision."""

        return self.envelope.field(
            "vortex_layout_write_advisor_strategy_decision_digest"
        )

    @property
    def vortex_layout_write_advisor_provider_admitted(self) -> bool:
        """Whether the selected writer provider was admitted for the route."""

        return (
            self.envelope.field_bool(
                "vortex_layout_write_advisor_provider_admitted",
                False,
            )
            is True
        )

    @property
    def vortex_layout_write_advisor_blocker(self) -> str | None:
        """Return the layout/write runtime blocker, or ``none`` when applied."""

        return self.envelope.field("vortex_layout_write_advisor_blocker")

    @property
    def vortex_layout_write_advisor_layout_strategy(self) -> str | None:
        """Return the admitted or blocked layout strategy."""

        return self.envelope.field("vortex_layout_write_advisor_layout_strategy")

    @property
    def vortex_layout_write_advisor_no_standalone_lane_status(
        self,
    ) -> str | None:
        """Return whether layout/write advisor evidence stayed in vortex_ingest."""

        return self.envelope.field(
            "vortex_layout_write_advisor_no_standalone_lane_status"
        )

    @property
    def vortex_copy_budget_status(self) -> str | None:
        """Return scoped copy-budget and buffer-lifecycle status."""

        return self.envelope.field("vortex_copy_budget_status")

    @property
    def vortex_copy_budget_measurement_status(self) -> str | None:
        """Return copy-budget measurement completeness status."""

        return self.envelope.field("vortex_copy_budget_measurement_status")

    @property
    def vortex_copy_budget_buffer_reuse_status(self) -> str | None:
        """Return buffer-reuse admission or blocker status."""

        return self.envelope.field("vortex_copy_budget_buffer_reuse_status")

    @property
    def vortex_copy_budget_unsafe_lifetime_shortcut_status(self) -> str | None:
        """Return unsafe-lifetime shortcut policy status."""

        return self.envelope.field("vortex_copy_budget_unsafe_lifetime_shortcut_status")

    @property
    def vortex_copy_budget_no_standalone_lane_status(self) -> str | None:
        """Return whether copy-budget evidence stayed in vortex_ingest."""

        return self.envelope.field("vortex_copy_budget_no_standalone_lane_status")

    @property
    def vortex_capillary_preparation_status(self) -> str | None:
        """Return scoped capillary cold-preparation status."""

        return self.envelope.field("vortex_capillary_preparation_status")

    @property
    def vortex_capillary_preparation_activation_result(self) -> str | None:
        """Return whether capillary task planning was activated or skipped."""

        return self.envelope.field("vortex_capillary_preparation_activation_result")

    @property
    def vortex_capillary_preparation_activation_reason(self) -> str | None:
        """Return the deterministic capillary activation or skip reason."""

        return self.envelope.field("vortex_capillary_preparation_activation_reason")

    @property
    def vortex_capillary_preparation_activation_observed_split_count(self) -> int:
        """Return the split count observed by the capillary activation gate."""

        return (
            self.envelope.field_int(
                "vortex_capillary_preparation_activation_observed_split_count", 0
            )
            or 0
        )

    @property
    def vortex_capillary_preparation_task_count(self) -> int:
        """Return the number of cold-preparation capillary tasks."""

        return self.envelope.field_int("vortex_capillary_preparation_task_count", 0) or 0

    @property
    def vortex_capillary_preparation_task_roles(self) -> tuple[str, ...]:
        """Return the reported capillary task role sequence."""

        value = self.envelope.field("vortex_capillary_preparation_task_roles")
        return () if value in {None, "", "none"} else tuple(value.split(","))

    @property
    def vortex_capillary_preparation_execution_window_count(self) -> int:
        """Return the number of applied capillary execution windows."""

        return (
            self.envelope.field_int(
                "vortex_capillary_preparation_execution_window_count", 0
            )
            or 0
        )

    @property
    def vortex_capillary_preparation_execution_window_ids(self) -> tuple[str, ...]:
        """Return applied capillary execution-window IDs."""

        value = self.envelope.field("vortex_capillary_preparation_execution_window_ids")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_capillary_preparation_scheduler_applied(self) -> bool:
        """Whether capillary execution windows shaped the cold-preparation route."""

        return (
            self.envelope.field_bool(
                "vortex_capillary_preparation_scheduler_applied", False
            )
            is True
        )

    @property
    def vortex_capillary_preparation_scheduler_application_reason(self) -> str | None:
        """Return the capillary scheduler admission or block reason."""

        return self.envelope.field(
            "vortex_capillary_preparation_scheduler_application_reason"
        )

    @property
    def vortex_capillary_preparation_prewrite_status(self) -> str | None:
        """Return whether capillary control gated the local pre-write route."""

        return self.envelope.field("vortex_capillary_preparation_prewrite_status")

    @property
    def vortex_capillary_preparation_prewrite_task_manifest_admitted(self) -> bool | None:
        """Whether v2 preparation admitted role checks; unavailable in v1 reports."""

        return self.envelope.field_bool(
            "vortex_capillary_preparation_prewrite_task_manifest_admitted"
        )

    @property
    def vortex_capillary_preparation_prewrite_scheduler_applied(self) -> bool:
        """Whether the capillary scheduler was applied before local array build."""

        return (
            self.envelope.field_bool(
                "vortex_capillary_preparation_prewrite_scheduler_applied", False
            )
            is True
        )

    @property
    def vortex_capillary_preparation_prewrite_execution_window_count(self) -> int:
        """Return the number of pre-write capillary execution windows."""

        return (
            self.envelope.field_int(
                "vortex_capillary_preparation_prewrite_execution_window_count", 0
            )
            or 0
        )

    @property
    def vortex_capillary_preparation_prewrite_execution_window_ids(
        self,
    ) -> tuple[str, ...]:
        """Return pre-write capillary execution-window IDs."""

        value = self.envelope.field(
            "vortex_capillary_preparation_prewrite_execution_window_ids"
        )
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_capillary_preparation_prewrite_array_build_gate_status(
        self,
    ) -> str | None:
        """Return the pre-write capillary gate status for local array build."""

        return self.envelope.field(
            "vortex_capillary_preparation_prewrite_array_build_gate_status"
        )

    @property
    def vortex_capillary_preparation_prewrite_write_gate_status(self) -> str | None:
        """Return the pre-write capillary gate status for Vortex write."""

        return self.envelope.field(
            "vortex_capillary_preparation_prewrite_write_gate_status"
        )

    @property
    def vortex_capillary_preparation_prewrite_reopen_gate_status(self) -> str | None:
        """Return the pre-write capillary gate status for reopen verification."""

        return self.envelope.field(
            "vortex_capillary_preparation_prewrite_reopen_gate_status"
        )

    @property
    def vortex_capillary_preparation_prewrite_sink_evidence_gate_status(
        self,
    ) -> str | None:
        """Return the pre-write capillary gate status for sink evidence."""

        return self.envelope.field(
            "vortex_capillary_preparation_prewrite_sink_evidence_gate_status"
        )

    @property
    def vortex_capillary_preparation_prewrite_fallback_attempted(self) -> bool:
        """Whether pre-write capillary control attempted fallback execution."""

        return (
            self.envelope.field_bool(
                "vortex_capillary_preparation_prewrite_fallback_attempted", False
            )
            is True
        )

    @property
    def vortex_capillary_preparation_prewrite_external_engine_invoked(self) -> bool:
        """Whether pre-write capillary control invoked an external engine."""

        return (
            self.envelope.field_bool(
                "vortex_capillary_preparation_prewrite_external_engine_invoked",
                False,
            )
            is True
        )

    @property
    def vortex_capillary_preparation_native_io_certificate_status(
        self,
    ) -> str | None:
        """Return the Native I/O certificate posture for capillary preparation."""

        return self.envelope.field(
            "vortex_capillary_preparation_native_io_certificate_status"
        )

    @property
    def vortex_capillary_preparation_pulseweave_status(self) -> str | None:
        """Return PulseWeave status for capillary cold-preparation control."""

        return self.envelope.field("vortex_capillary_preparation_pulseweave_status")

    @property
    def vortex_capillary_preparation_pulseweave_runtime_decision_applied(
        self,
    ) -> bool:
        """Whether PulseWeave applied to capillary cold-preparation tasks."""

        return (
            self.envelope.field_bool(
                "vortex_capillary_preparation_pulseweave_runtime_decision_applied",
                False,
            )
            is True
        )

    @property
    def vortex_capillary_preparation_pulseweave_decision_digest(
        self,
    ) -> str | None:
        """Return the PulseWeave decision digest for capillary preparation."""

        return self.envelope.field(
            "vortex_capillary_preparation_pulseweave_decision_digest"
        )

    @property
    def vortex_capillary_preparation_proofbound_claim_allowed(self) -> bool:
        """Whether ProofBound admitted automatic capillary PulseWeave control."""

        return (
            self.envelope.field_bool(
                "vortex_capillary_preparation_proofbound_claim_allowed",
                False,
            )
            is True
        )

    @property
    def vortex_capillary_preparation_no_standalone_lane_status(
        self,
    ) -> str | None:
        """Return whether capillary evidence stayed in the vortex_ingest route."""

        return self.envelope.field(
            "vortex_capillary_preparation_no_standalone_lane_status"
        )

    @property
    def vortex_differential_preparation_status(self) -> str | None:
        """Return scoped differential-preparation overlay status when requested."""

        return self.envelope.field("vortex_differential_preparation_status")

    @property
    def vortex_differential_preparation_update_mode(self) -> str | None:
        """Return the requested differential-preparation update mode."""

        return self.envelope.field("vortex_differential_preparation_update_mode")

    @property
    def vortex_differential_preparation_delta_row_count(self) -> int:
        """Return the number of delta rows admitted into the overlay manifest."""

        return self.envelope.field_int(
            "vortex_differential_preparation_delta_row_count", 0
        ) or 0

    @property
    def vortex_differential_preparation_overlay_applied(self) -> bool:
        """Whether the differential-preparation overlay was applied."""

        return (
            self.envelope.field_bool(
                "vortex_differential_preparation_overlay_applied", False
            )
            is True
        )

    @property
    def vortex_differential_preparation_base_reprepare_performed(self) -> bool:
        """Whether the differential path rewrote the base prepared artifact."""

        return (
            self.envelope.field_bool(
                "vortex_differential_preparation_base_reprepare_performed", False
            )
            is True
        )

    @property
    def vortex_differential_preparation_delta_artifact_written(self) -> bool:
        """Whether the differential path wrote a delta-only Vortex artifact."""

        return (
            self.envelope.field_bool(
                "vortex_differential_preparation_delta_artifact_written", False
            )
            is True
        )

    @property
    def vortex_differential_preparation_native_io_certificate_status(
        self,
    ) -> str | None:
        """Return the Native I/O certificate posture for differential preparation."""

        return self.envelope.field(
            "vortex_differential_preparation_native_io_certificate_status"
        )

    @property
    def vortex_differential_preparation_no_standalone_lane_status(
        self,
    ) -> str | None:
        """Return whether differential evidence stayed in the vortex_ingest route."""

        return self.envelope.field(
            "vortex_differential_preparation_no_standalone_lane_status"
        )

    @property
    def vortex_differential_preparation_refinement_status(self) -> str | None:
        """Return automatic differential refinement admission status."""

        return self.envelope.field("vortex_differential_preparation_refinement_status")

    @property
    def vortex_differential_preparation_refinement_mode(self) -> str | None:
        """Return the differential refinement mode."""

        return self.envelope.field("vortex_differential_preparation_refinement_mode")

    @property
    def vortex_differential_preparation_automatic_detection_status(
        self,
    ) -> str | None:
        """Return automatic append-only detection status."""

        return self.envelope.field(
            "vortex_differential_preparation_automatic_detection_status"
        )

    @property
    def vortex_differential_preparation_blocker_id(self) -> str | None:
        """Return the deterministic differential/refinement blocker, when any."""

        return self.envelope.field("vortex_differential_preparation_blocker_id")

    @property
    def vortex_differential_preparation_refinement_manifest_path(
        self,
    ) -> str | None:
        """Return the automatic refinement manifest path, when emitted."""

        return self.envelope.field(
            "vortex_differential_preparation_refinement_manifest_path"
        )

    @property
    def vortex_differential_preparation_refinement_manifest_digest(
        self,
    ) -> str | None:
        """Return the automatic refinement manifest digest, when emitted."""

        return self.envelope.field(
            "vortex_differential_preparation_refinement_manifest_digest"
        )

    @property
    def vortex_differential_preparation_refinement_manifest_written(self) -> bool:
        """Whether the automatic refinement manifest was written."""

        return (
            self.envelope.field_bool(
                "vortex_differential_preparation_refinement_manifest_written",
                False,
            )
            is True
        )

    @property
    def vortex_differential_preparation_refined_prepared_state_id(
        self,
    ) -> str | None:
        """Return the logical refined prepared-state id."""

        return self.envelope.field(
            "vortex_differential_preparation_refined_prepared_state_id"
        )

    @property
    def vortex_differential_preparation_overlay_consumer_family(
        self,
    ) -> str | None:
        """Return the first admitted overlay consumer family."""

        return self.envelope.field(
            "vortex_differential_preparation_overlay_consumer_family"
        )

    @property
    def vortex_differential_preparation_overlay_consumer_status(
        self,
    ) -> str | None:
        """Return the overlay consumer admission status."""

        return self.envelope.field(
            "vortex_differential_preparation_overlay_consumer_status"
        )

    @property
    def vortex_differential_preparation_overlay_consumer_correctness_digest(
        self,
    ) -> str | None:
        """Return the overlay consumer correctness digest."""

        return self.envelope.field(
            "vortex_differential_preparation_overlay_consumer_correctness_digest"
        )

    @property
    def source_io_performed(self) -> bool:
        """Whether source I/O was performed by the smoke."""

        return self.envelope.field_bool("source_io_performed", False) is True

    @property
    def prepared_state_created(self) -> bool:
        """Whether this smoke created a local `VortexPreparedState`."""

        return self.envelope.field_bool("prepared_state_created", False) is True

    @property
    def prepared_state_reused(self) -> bool:
        """Whether this smoke reused a local `VortexPreparedState`."""

        return self.envelope.field_bool("prepared_state_reused", False) is True

    @property
    def prepared_state_reuse_hit(self) -> bool:
        """Whether artifact-adjacent prepared-state reuse hit for this smoke."""

        return self.envelope.field_bool("prepared_state_reuse_hit", False) is True

    @property
    def prepared_state_reuse_reason(self) -> str | None:
        """Return the prepared-state reuse hit, miss, or invalidation reason."""

        return self.envelope.field("prepared_state_reuse_reason")

    @property
    def prepared_state_reuse_manifest_digest(self) -> str | None:
        """Return the prepared-state reuse manifest digest when emitted."""

        return self.envelope.field("prepared_state_reuse_manifest_digest")

    @property
    def prepared_state_invalidation_reason(self) -> str | None:
        """Return the fail-closed prepared-state invalidation reason."""

        return self.envelope.field("prepared_state_invalidation_reason") or self.envelope.field(
            "invalidation_reason"
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether the smoke command attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the smoke command invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)

    @property
    def claim_gate_status(self) -> str:
        """Return the route claim-gate status."""

        return _required_field(self.envelope, "claim_gate_status")




@dataclass(frozen=True, slots=True)
class LocalVortexPrimitiveSmokeReport:
    """Result of the explicit local Vortex primitive smoke workflow."""

    count: OutputEnvelope
    count_where: OutputEnvelope
    filter: OutputEnvelope
    project: OutputEnvelope
    filter_project: OutputEnvelope

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return command envelopes in execution order."""

        return (
            self.count,
            self.count_where,
            self.filter,
            self.project,
            self.filter_project,
        )

    @property
    def commands(self) -> tuple[str, ...]:
        """Return the local primitive commands executed by the smoke workflow."""

        return tuple(
            envelope.field("public_workflow_resolved_internal_command") or envelope.command
            for envelope in self.envelopes
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any local primitive command reported attempted fallback execution."""

        return any(
            envelope.fallback.attempted
            or _any_bool_field(envelope, LOCAL_VORTEX_FALLBACK_ATTEMPTED_FIELDS)
            for envelope in self.envelopes
        )

    @property
    def all_certified(self) -> bool:
        """Whether every command emitted the expected certified local evidence fields."""

        return all(
            _all_bool_fields(envelope, LOCAL_VORTEX_CERTIFIED_FIELDS)
            for envelope in self.envelopes
        )

    @property
    def uncertified_commands(self) -> tuple[str, ...]:
        """Return commands that did not emit both Native I/O and correctness certification."""

        return tuple(
            envelope.field("public_workflow_resolved_internal_command") or envelope.command
            for envelope in self.envelopes
            if not _all_bool_fields(envelope, LOCAL_VORTEX_CERTIFIED_FIELDS)
        )


@dataclass(frozen=True, slots=True)
class CompatibilitySourcePlan:
    """One report-only compatibility-source input plan."""

    source_name: str
    dataset_uri: str
    plan: OutputEnvelope


@dataclass(frozen=True, slots=True)
class CompatibilitySourceSmokeReport:
    """Report-only compatibility-source planning smoke envelopes."""

    input_adapters: OutputEnvelope
    native_io_envelope: OutputEnvelope
    sources: tuple[CompatibilitySourcePlan, ...]

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return smoke envelopes in execution order."""

        return (
            self.input_adapters,
            self.native_io_envelope,
            *(source.plan for source in self.sources),
        )

    @property
    def commands(self) -> tuple[str, ...]:
        """Return commands executed by the compatibility-source smoke workflow."""

        return tuple(envelope.command for envelope in self.envelopes)

    @property
    def fallback_attempted(self) -> bool:
        """Whether any report-only command reported attempted fallback execution."""

        return any(
            envelope.fallback.attempted
            or envelope.field_bool("fallback_attempted", False) is True
            for envelope in self.envelopes
        )

    @property
    def all_plan_only(self) -> bool:
        """Whether every source plan stayed side-effect-free and report-only."""

        return all(
            source.plan.field_bool("plan_only", False) is True
            and source.plan.field_bool("data_read", True) is False
            and source.plan.field_bool("data_materialized", True) is False
            and source.plan.field_bool("write_io", True) is False
            and source.plan.field_bool("native_vortex", True) is False
            and source.plan.field_bool("fallback_execution_allowed", True) is False
            for source in self.sources
        )

    @property
    def compatibility_source_names(self) -> tuple[str, ...]:
        """Return source labels that planned as structured compatibility inputs."""

        return tuple(
            source.source_name
            for source in self.sources
            if source.plan.field_bool("compatibility_structured", False) is True
            and source.plan.field_bool("native_vortex", True) is False
        )

    @property
    def planned_source_names(self) -> tuple[str, ...]:
        """Return source labels that are visible but not certified for execution."""

        return tuple(
            source.source_name
            for source in self.sources
            if source.plan.field("capability_status") == "planned"
        )


@dataclass(frozen=True, slots=True)
class WorkflowReadinessPlan:
    """One named envelope in the no-write workflow readiness smoke."""

    name: str
    envelope: OutputEnvelope


@dataclass(frozen=True, slots=True)
class WorkflowReadinessSmokeReport:
    """No-write planning smoke for output, remote, and evidence readiness."""

    output_commit: tuple[WorkflowReadinessPlan, ...]
    table_remote: tuple[WorkflowReadinessPlan, ...]
    evidence: tuple[WorkflowReadinessPlan, ...]

    @property
    def plans(self) -> tuple[WorkflowReadinessPlan, ...]:
        """Return all readiness plans in execution order."""

        return (*self.output_commit, *self.table_remote, *self.evidence)

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return all readiness envelopes in execution order."""

        return tuple(plan.envelope for plan in self.plans)

    @property
    def plan_names(self) -> tuple[str, ...]:
        """Return stable readiness plan labels in execution order."""

        return tuple(plan.name for plan in self.plans)

    @property
    def commands(self) -> tuple[str, ...]:
        """Return CLI commands executed by the readiness smoke."""

        return tuple(envelope.command for envelope in self.envelopes)

    @property
    def fallback_attempted(self) -> bool:
        """Whether any readiness command reported attempted fallback execution."""

        return any(
            envelope.fallback.attempted
            or envelope.field_bool("fallback_attempted", False) is True
            for envelope in self.envelopes
        )

    @property
    def all_no_write(self) -> bool:
        """Whether every readiness envelope preserved the no-write/no-effect contract."""

        return all(_envelope_preserves_no_write(envelope) for envelope in self.envelopes)

    @property
    def all_report_only_or_planned(self) -> bool:
        """Whether every envelope stayed in a planning/report-only lifecycle."""

        return all(_envelope_is_report_only_or_planned(envelope) for envelope in self.envelopes)

    @property
    def blocked_plan_names(self) -> tuple[str, ...]:
        """Return readiness plans that report blockers or incomplete evidence."""

        return tuple(
            plan.name
            for plan in self.plans
            if _envelope_reports_blocked_or_incomplete(plan.envelope)
        )
