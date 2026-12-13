# SPDX-License-Identifier: Apache-2.0
"""Engine selection, optimization and certification reports."""

from __future__ import annotations

from ._client_fields import (
    _csv_values,
    _envelope_external_engine_invoked,
    _required_field,
)
from ._compat import dataclass
from .models import OutputEnvelope


@dataclass(frozen=True, slots=True)
class EngineSelectionPlan:
    """Typed convenience view over the CG-22 engine-selection report."""

    envelope: OutputEnvelope

    @property
    def requested_engine_mode(self) -> str | None:
        """Return the requested engine mode."""

        return self.envelope.field("requested_engine_mode")

    @property
    def selected_engine_mode(self) -> str | None:
        """Return the selected engine mode, or `none` when rejected."""

        return self.envelope.field("selected_engine_mode")

    @property
    def selection_status(self) -> str | None:
        """Return the engine-selection status."""

        return self.envelope.field("selection_status")

    @property
    def rejection_reasons(self) -> tuple[str, ...]:
        """Return deterministic engine rejection reasons."""

        value = self.envelope.field("rejection_reasons", "") or ""
        if value == "none":
            return ()
        return tuple(part.strip() for part in value.split(";") if part.strip())

    @property
    def fallback_attempted(self) -> bool:
        """Whether engine selection reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether engine selection invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)


@dataclass(frozen=True, slots=True)
class EngineCapabilityMatrix:
    """Typed convenience view over the CG-22 engine capability matrix."""

    envelope: OutputEnvelope

    @property
    def engine_modes(self) -> tuple[str, ...]:
        """Return engine modes represented in the matrix."""

        value = self.envelope.field("engine_modes", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def live_hybrid_claim_blocked_count(self) -> int:
        """Return the number of live/hybrid production claims still blocked."""

        return self.envelope.field_int("live_hybrid_claim_blocked_count", 0) or 0

    @property
    def streaming_capability_matrix_report_id(self) -> str | None:
        """Return the GAR-0013 streaming capability matrix report identifier."""

        return self.envelope.field("streaming_capability_matrix_report_id")

    @property
    def streaming_capability_rows(self) -> tuple[str, ...]:
        """Return streaming capability matrix row identifiers."""

        return _csv_values(self.envelope.field("streaming_capability_matrix_row_order"))

    @property
    def streaming_capability_blocked_row_count(self) -> int:
        """Return blocked rows in the streaming capability matrix."""

        return self.envelope.field_int("streaming_capability_matrix_blocked_row_count", 0) or 0

    @property
    def streaming_capability_diagnostic_codes(self) -> tuple[str, ...]:
        """Return deterministic diagnostics emitted for blocked streaming matrix rows."""

        return _csv_values(self.envelope.field("streaming_capability_matrix_diagnostic_code_order"))

    @property
    def streaming_capability_no_fallback_no_external_engine(self) -> bool:
        """Whether every streaming matrix row reports no fallback and no external engine."""

        return (
            self.envelope.field_bool(
                "streaming_capability_matrix_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
        )

    @property
    def live_hybrid_fabric_gate_schema_version(self) -> str | None:
        """Return the live/hybrid fabric gate schema version."""

        return self.envelope.field("live_hybrid_fabric_gate_schema_version")

    @property
    def live_hybrid_fabric_gate_report_id(self) -> str | None:
        """Return the live/hybrid fabric gate report identifier."""

        return self.envelope.field("live_hybrid_fabric_gate_report_id")

    @property
    def live_hybrid_fabric_gate_rows(self) -> tuple[str, ...]:
        """Return live/hybrid fabric gate row identifiers."""

        return _csv_values(self.envelope.field("live_hybrid_fabric_gate_row_order"))

    @property
    def live_hybrid_fabric_gate_blocked_row_count(self) -> int:
        """Return blocked rows in the live/hybrid fabric gate."""

        return self.envelope.field_int("live_hybrid_fabric_gate_blocked_row_count", 0) or 0

    @property
    def live_hybrid_fabric_gate_report_only_row_count(self) -> int:
        """Return report-only rows in the live/hybrid fabric gate."""

        return (
            self.envelope.field_int(
                "live_hybrid_fabric_gate_report_only_row_count",
                0,
            )
            or 0
        )

    @property
    def live_hybrid_fabric_gate_fixture_smoke_row_count(self) -> int:
        """Return fixture-smoke rows in the live/hybrid fabric gate."""

        return (
            self.envelope.field_int(
                "live_hybrid_fabric_gate_fixture_smoke_row_count",
                0,
            )
            or 0
        )

    @property
    def live_hybrid_fabric_gate_claim_gate_status(self) -> str | None:
        """Return the live/hybrid fabric gate claim-gate status."""

        return self.envelope.field("live_hybrid_fabric_gate_claim_gate_status")

    @property
    def live_hybrid_freshness_claim_allowed(self) -> bool:
        """Whether production live/hybrid freshness claims are allowed."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_freshness_claim_allowed",
                False,
            )
            is True
        )

    @property
    def live_hybrid_exactly_once_claim_allowed(self) -> bool:
        """Whether exactly-once live/hybrid claims are allowed."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_exactly_once_claim_allowed",
                False,
            )
            is True
        )

    @property
    def live_hybrid_production_live_claim_allowed(self) -> bool:
        """Whether production live-engine claims are allowed."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_production_live_claim_allowed",
                False,
            )
            is True
        )

    @property
    def live_hybrid_production_hybrid_claim_allowed(self) -> bool:
        """Whether production hybrid-engine claims are allowed."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_production_hybrid_claim_allowed",
                False,
            )
            is True
        )

    @property
    def live_hybrid_object_store_runtime_supported(self) -> bool:
        """Whether object-store runtime is supported by the live/hybrid gate."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_object_store_runtime_supported",
                False,
            )
            is True
        )

    @property
    def live_hybrid_broker_runtime_supported(self) -> bool:
        """Whether broker runtime is supported by the live/hybrid gate."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_broker_runtime_supported",
                False,
            )
            is True
        )

    @property
    def live_hybrid_state_store_runtime_supported(self) -> bool:
        """Whether durable state-store runtime is supported by the live/hybrid gate."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_state_store_runtime_supported",
                False,
            )
            is True
        )

    @property
    def live_hybrid_baseline_oracle_only(self) -> bool:
        """Whether external systems are baselines/oracles only."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_baseline_oracle_only",
                False,
            )
            is True
        )

    @property
    def live_hybrid_fabric_gate_fallback_attempted(self) -> bool:
        """Whether the live/hybrid fabric gate attempted fallback."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_fallback_attempted",
                False,
            )
            is True
        )

    @property
    def live_hybrid_fabric_gate_external_engine_invoked(self) -> bool:
        """Whether the live/hybrid fabric gate invoked an external engine."""

        return (
            self.envelope.field_bool(
                "live_hybrid_fabric_gate_external_engine_invoked",
                False,
            )
            is True
        )

    @property
    def live_hybrid_fabric_gate_no_fallback_no_external_engine(self) -> bool:
        """Whether the live/hybrid fabric gate preserved no-fallback evidence."""

        return (
            not self.live_hybrid_fabric_gate_fallback_attempted
            and not self.live_hybrid_fabric_gate_external_engine_invoked
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether matrix discovery reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether matrix discovery invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)


@dataclass(frozen=True, slots=True)
class WorkloadCertificationDossier:
    """Typed view over a workload-scoped certification dossier."""

    envelope: OutputEnvelope

    @property
    def scenario(self) -> str | None:
        """Return the deterministic dossier scenario."""

        return self.envelope.field("scenario")

    @property
    def workload_id(self) -> str:
        """Return the workload identifier represented by this dossier."""

        return _required_field(self.envelope, "workload_id")

    @property
    def overall_status(self) -> str:
        """Return the cross-CG dossier status."""

        return _required_field(self.envelope, "overall_status")

    @property
    def certificate_refs(self) -> tuple[str, ...]:
        """Return available certificate references."""

        return _csv_values(self.envelope.field("certificate_refs"))

    @property
    def blocker_ids(self) -> tuple[str, ...]:
        """Return stable blocker IDs preventing certification claims."""

        return _csv_values(self.envelope.field("blocker_ids"))

    @property
    def missing_evidence(self) -> tuple[str, ...]:
        """Return evidence surfaces not present for the workload."""

        return _csv_values(self.envelope.field("missing_evidence"))

    @property
    def blocked_evidence(self) -> tuple[str, ...]:
        """Return blocked evidence entries."""

        return _csv_values(self.envelope.field("blocked_evidence"))

    @property
    def unsupported_evidence(self) -> tuple[str, ...]:
        """Return unsupported evidence entries."""

        return _csv_values(self.envelope.field("unsupported_evidence"))

    @property
    def suggested_next_action(self) -> str | None:
        """Return the next action suggested by the dossier."""

        return self.envelope.field("suggested_next_action")

    @property
    def no_runtime(self) -> bool:
        """Whether the dossier avoided runtime execution."""

        return self.envelope.field_bool("no_runtime", False) is True

    @property
    def no_fallback(self) -> bool:
        """Whether the dossier declares and preserves no fallback execution."""

        return (
            self.envelope.field_bool("no_fallback", False) is True
            and not self.envelope.fallback.attempted
            and not self.envelope.fallback.allowed
        )

    @property
    def no_effects(self) -> bool:
        """Whether the dossier performed no external effects."""

        return self.envelope.field_bool("no_effects", False) is True


@dataclass(frozen=True, slots=True)
class ClaimGateCloseoutReport:
    """Typed view over the P7 claim-gate and release-readiness closeout report."""

    envelope: OutputEnvelope

    @property
    def claim_gate_status(self) -> str:
        """Return the broad claim gate status."""

        return _required_field(self.envelope, "claim_gate_status")

    @property
    def release_readiness_status(self) -> str:
        """Return the release-readiness status."""

        return _required_field(self.envelope, "release_readiness_status")

    @property
    def p7_closeout_status(self) -> str:
        """Return the Priority 7 closeout status."""

        return _required_field(self.envelope, "p7_closeout_status")

    @property
    def allowed_claims(self) -> tuple[str, ...]:
        """Return report/local claims allowed by the closeout gate."""

        return _csv_values(self.envelope.field("allowed_claims"))

    @property
    def blocked_claims(self) -> tuple[str, ...]:
        """Return claims blocked by missing evidence."""

        return _csv_values(self.envelope.field("blocked_claims"))

    @property
    def out_of_scope_claims(self) -> tuple[str, ...]:
        """Return claims explicitly outside the current release scope."""

        return _csv_values(self.envelope.field("out_of_scope_claims"))

    @property
    def blocker_ids(self) -> tuple[str, ...]:
        """Return stable blocker IDs for blocked broad claims."""

        return _csv_values(self.envelope.field("blocker_ids"))

    @property
    def no_runtime(self) -> bool:
        """Whether the closeout report avoided runtime execution."""

        return self.envelope.field_bool("no_runtime", False) is True

    @property
    def no_fallback(self) -> bool:
        """Whether the closeout report declares and preserves no fallback execution."""

        return (
            self.envelope.field_bool("no_fallback", False) is True
            and not self.envelope.fallback.attempted
            and not self.envelope.fallback.allowed
        )

    @property
    def no_effects(self) -> bool:
        """Whether the closeout report performed no external effects."""

        return self.envelope.field_bool("no_effects", False) is True


@dataclass(frozen=True, slots=True)
class EvidenceAwareOptimizerTraceReport:
    """Typed view over the report-only GAR-PERF-2B optimizer trace."""

    envelope: OutputEnvelope

    @property
    def optimizer_trace_id(self) -> str:
        """Return the stable optimizer trace identifier."""

        return _required_field(self.envelope, "optimizer_trace_id")

    @property
    def optimizer_registry_version(self) -> str:
        """Return the optimizer registry version."""

        return _required_field(self.envelope, "optimizer_registry_version")

    @property
    def optimizer_phase(self) -> str:
        """Return the optimizer phase represented by this report."""

        return _required_field(self.envelope, "optimizer_phase")

    @property
    def rule_order(self) -> tuple[str, ...]:
        """Return optimizer rule IDs in stable order."""

        return _csv_values(self.envelope.field("optimizer_rule_order"))

    @property
    def rule_status_vocabulary(self) -> tuple[str, ...]:
        """Return the stable rule status vocabulary."""

        return _csv_values(self.envelope.field("optimizer_rule_status_vocabulary"))

    @property
    def benchmark_trace_ref(self) -> str:
        """Return the benchmark trace reference for future timing rows."""

        return _required_field(self.envelope, "benchmark_optimizer_trace_ref")

    @property
    def claim_gate_status(self) -> str:
        """Return the optimizer trace claim-gate status."""

        return _required_field(self.envelope, "claim_gate_status")

    @property
    def no_runtime(self) -> bool:
        """Whether this report avoided runtime execution."""

        return self.envelope.field_bool("runtime_execution", True) is False

    @property
    def no_rewrite_applied(self) -> bool:
        """Whether this report applied no optimizer rewrites."""

        return (
            self.envelope.field_bool("optimizer_execution", True) is False
            and self.envelope.field_bool("plan_rewritten", True) is False
            and self.envelope.field("optimizer_rule_applied_count") == "0"
        )

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the trace preserves no fallback and no external engine execution."""

        return (
            self.envelope.field_bool("fallback_attempted", True) is False
            and self.envelope.field_bool("fallback_execution_allowed", True) is False
            and self.envelope.field_bool("external_engine_invoked", True) is False
            and (
                self.envelope.field_bool("all_no_fallback_no_external_engine", False)
                is True
            )
        )

    def rule_status(self, rule_id: str) -> str:
        """Return one optimizer rule status by ID."""

        normalized = rule_id.strip().lower().replace("-", "_")
        if normalized not in self.rule_order:
            raise KeyError(f"optimizer rule {rule_id!r} is not in the trace")
        return _required_field(self.envelope, f"optimizer_rule_{normalized}_status")

    def rule_applied(self, rule_id: str) -> bool:
        """Return whether one optimizer rule was applied."""

        normalized = rule_id.strip().lower().replace("-", "_")
        if normalized not in self.rule_order:
            raise KeyError(f"optimizer rule {rule_id!r} is not in the trace")
        return self.envelope.field_bool(f"optimizer_rule_{normalized}_applied", True) is True


@dataclass(frozen=True, slots=True)
class SessionCacheSmokeReport:
    """Typed view over the scoped GAR-4L/5I CLI session-cache smoke."""

    envelope: OutputEnvelope

    @property
    def session_id(self) -> str:
        """Return the scoped session identifier."""

        return _required_field(self.envelope, "session_id")

    @property
    def session_runtime_status(self) -> str:
        """Return the session-cache runtime status."""

        return _required_field(self.envelope, "session_runtime_status")

    @property
    def cache_artifact_order(self) -> tuple[str, ...]:
        """Return cache artifact families represented by this smoke."""

        return _csv_values(self.envelope.field("cache_artifact_order"))

    @property
    def invalidation_reason_order(self) -> tuple[str, ...]:
        """Return invalidation reasons exercised by this smoke."""

        return _csv_values(self.envelope.field("invalidation_reason_order"))

    @property
    def cache_hit_count(self) -> int:
        """Return the cache-hit count."""

        return self.envelope.field_int("cache_hit_count", 0) or 0

    @property
    def cache_miss_count(self) -> int:
        """Return the cache-miss count."""

        return self.envelope.field_int("cache_miss_count", 0) or 0

    @property
    def invalidation_count(self) -> int:
        """Return the invalidation count."""

        return self.envelope.field_int("invalidation_count", 0) or 0

    @property
    def buffer_reuse_count(self) -> int:
        """Return the scoped scratch-buffer reuse count."""

        return self.envelope.field_int("buffer_reuse_count", 0) or 0

    @property
    def source_state_id(self) -> str:
        """Return the SourceState id represented by the smoke."""

        return _required_field(self.envelope, "source_state_id")

    @property
    def prepared_state_id(self) -> str:
        """Return the prepared-state id represented by the smoke."""

        return _required_field(self.envelope, "prepared_state_id")

    @property
    def output_plan_id(self) -> str:
        """Return the OutputPlan id represented by the smoke."""

        return _required_field(self.envelope, "output_plan_id")

    @property
    def lifecycle_closed_and_cleaned(self) -> bool:
        """Whether explicit close and cleanup completed."""

        return self.envelope.field_bool("lifecycle_closed_and_cleaned", False) is True

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the smoke preserved no fallback and no external engine execution."""

        return (
            self.envelope.field_bool("fallback_attempted", True) is False
            and self.envelope.field_bool("fallback_execution_allowed", True) is False
            and self.envelope.field_bool("external_engine_invoked", True) is False
            and self.envelope.field_bool("no_fallback_no_external_engine", False) is True
        )

    @property
    def optimizer_trace_id(self) -> str:
        """Return the linked optimizer trace id."""

        return _required_field(self.envelope, "optimizer_trace_id")

    def optimizer_rule_status(self, rule_id: str) -> str:
        """Return one linked optimizer rule status."""

        normalized = rule_id.strip().lower().replace("-", "_")
        return _required_field(self.envelope, f"optimizer_rule_{normalized}_status")
