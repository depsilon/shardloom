# SPDX-License-Identifier: Apache-2.0
"""Capability, support and semantic conformance reports."""

from __future__ import annotations

from ._client_fields import (
    _csv_values,
    _required_field,
)
from ._compat import dataclass
from .models import OutputEnvelope


@dataclass(frozen=True, slots=True)
class ComputeCapabilityRow:
    """One row in the report-only compute capability matrix."""

    row_id: str
    surface: str
    family: str
    support_status: str
    engine_mode: str
    execution_mode: str
    provider_kind: str
    semantic_profile: str
    materialization_decode_requirement: str
    memory_spill_requirement: str
    correctness_refs: tuple[str, ...]
    benchmark_refs: tuple[str, ...]
    execution_certificate_refs: tuple[str, ...]
    native_io_refs: tuple[str, ...]
    unsupported_diagnostic_code: str
    blocker_id: str
    required_future_evidence: tuple[str, ...]
    claim_gate_status: str
    vortex_native_claim_allowed: bool
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class OperatorFamilyCoverageRow:
    """One operator-family coverage row in the compute matrix."""

    family_id: str
    support_status: str
    next_evidence: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class NativeVortexAdmissionLane:
    """One scoped native Vortex provider-admission lane."""

    lane_id: str
    source_surface: str
    operator_surface: str
    sink_surface: str
    admission_status: str
    support_status: str
    execution_mode: str
    provider_kind: str
    provider_api_surface: tuple[str, ...]
    provider_crate: str
    provider_version: str
    feature_gate: str
    shardloom_admission_policy: str
    compute_row_ref: str
    benchmark_ref: str
    correctness_refs: tuple[str, ...]
    execution_certificate_refs: tuple[str, ...]
    native_io_refs: tuple[str, ...]
    materialization_decode_refs: tuple[str, ...]
    policy_refs: tuple[str, ...]
    required_future_evidence: tuple[str, ...]
    claim_gate_status: str
    claim_boundary: str
    residual_executor: str
    vortex_native_claim_allowed: bool
    fallback_attempted: bool
    external_engine_invoked: bool
    object_store_io: bool
    write_io: bool


@dataclass(frozen=True, slots=True)
class PreparedVortexScanPushdownRow:
    """One prepared/native Vortex Scan pushdown capability row."""

    row_id: str
    scenario: str
    pushdown_status: str
    filter_required: bool
    projection_required: bool
    limit_required: bool
    filter_pushed_down: bool
    projection_pushed_down: bool
    limit_pushed_down: bool
    filter_status: str
    projection_status: str
    limit_status: str
    residual_limit_status: str
    residual_limit_executor: str
    filter_columns_read: tuple[str, ...]
    output_columns_read: tuple[str, ...]
    filter_only_columns_read: tuple[str, ...]
    blocker_id: str
    blocker_reason: str
    benchmark_refs: tuple[str, ...]
    claim_gate_status: str
    claim_boundary: str
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class NativeUnsupportedCoverageRow:
    """One deterministic unsupported native coverage row in the compute matrix."""

    row_id: str
    category: str
    surface: str
    support_status: str
    unsupported_diagnostic_code: str
    blocker_id: str
    required_future_evidence: tuple[str, ...]
    source_refs: tuple[str, ...]
    claim_gate_status: str
    execution_attempted: bool
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class PredicateDtypeCoverageRow:
    """One predicate/DType/null/nested coverage row in the compute matrix."""

    row_id: str
    category: str
    family: str
    surface: str
    support_status: str
    runtime_surface: tuple[str, ...]
    statistics_required: tuple[str, ...]
    fixture_status: str
    correctness_refs: tuple[str, ...]
    benchmark_refs: tuple[str, ...]
    execution_certificate_refs: tuple[str, ...]
    native_io_refs: tuple[str, ...]
    materialization_decode_refs: tuple[str, ...]
    unsupported_diagnostic_code: str
    blocker_id: str
    required_future_evidence: tuple[str, ...]
    claim_gate_status: str
    claim_boundary: str
    execution_attempted: bool
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class MaterializationPolicyRow:
    """One shared materialization/decode policy row."""

    row_id: str
    operator_execution_class: str
    support_status: str
    data_decoded: bool
    data_materialized: bool
    stayed_encoded: bool
    materialization_boundary_required: bool
    materialization_boundary_emitted: bool
    materialized_temporary_path: bool
    encoded_native_claim_allowed: bool
    materialization_decode_refs: tuple[str, ...]
    policy_refs: tuple[str, ...]
    unsupported_diagnostic_code: str
    blocker_id: str
    required_future_evidence: tuple[str, ...]
    claim_gate_status: str
    claim_boundary: str
    runtime_execution: bool
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class ProductionUnsupportedDiagnosticRow:
    """One production-family unsupported diagnostic row from `runs-today`."""

    row_id: str
    production_family: str
    user_surface: tuple[str, ...]
    entrypoint_kind: str
    support_status: str
    diagnostic_code: str
    blocker_id: str
    message: str
    next_action: str
    required_evidence: tuple[str, ...]
    claim_gate_status: str
    route_scope: str
    fallback_attempted: bool
    external_engine_invoked: bool
    side_effects_performed: bool


@dataclass(frozen=True, slots=True)
class RunsTodaySupportRow:
    """One current-support row from the `runs-today` matrix."""

    row_id: str
    family: str
    surface: tuple[str, ...]
    support_state: str
    feature_gate: str
    evidence_refs: tuple[str, ...]
    blocker_id: str
    claim_gate_status: str
    claim_boundary: str
    runtime_execution: bool
    data_read: bool
    write_io: bool
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class RunsTodaySupportMatrix:
    """Typed view over the generated current-support matrix."""

    envelope: OutputEnvelope

    @property
    def schema_version(self) -> str:
        """Return the generated matrix schema version."""

        return _required_field(self.envelope, "runs_today_schema_version")

    @property
    def matrix_id(self) -> str:
        """Return the generated matrix identifier."""

        return _required_field(self.envelope, "runs_today_matrix_id")

    @property
    def support_state_vocabulary(self) -> tuple[str, ...]:
        """Return the support-state vocabulary used by this matrix."""

        return _csv_values(self.envelope.field("runs_today_support_state_vocabulary"))

    @property
    def families(self) -> tuple[str, ...]:
        """Return support-row families in declared order."""

        return _csv_values(self.envelope.field("runs_today_family_order"))

    @property
    def row_ids(self) -> tuple[str, ...]:
        """Return support rows in declared order."""

        return _csv_values(self.envelope.field("runs_today_row_order"))

    @property
    def rows(self) -> tuple[RunsTodaySupportRow, ...]:
        """Return typed support rows in declared order."""

        rows: list[RunsTodaySupportRow] = []
        for row_id in self.row_ids:
            prefix = f"runs_today_row_{row_id}_"
            rows.append(
                RunsTodaySupportRow(
                    row_id=row_id,
                    family=_required_field(self.envelope, f"{prefix}family"),
                    surface=_csv_values(self.envelope.field(f"{prefix}surface")),
                    support_state=_required_field(self.envelope, f"{prefix}support_state"),
                    feature_gate=_required_field(self.envelope, f"{prefix}feature_gate"),
                    evidence_refs=_csv_values(
                        self.envelope.field(f"{prefix}evidence_refs")
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    claim_boundary=_required_field(
                        self.envelope,
                        f"{prefix}claim_boundary",
                    ),
                    runtime_execution=self.envelope.field_bool(
                        f"{prefix}runtime_execution",
                        False,
                    )
                    is True,
                    data_read=self.envelope.field_bool(f"{prefix}data_read", False) is True,
                    write_io=self.envelope.field_bool(f"{prefix}write_io", False) is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def executable_row_count(self) -> int:
        """Return executable row count."""

        return self.envelope.field_int("runs_today_executable_row_count", 0) or 0

    @property
    def feature_gated_row_count(self) -> int:
        """Return feature-gated row count."""

        return self.envelope.field_int("runs_today_feature_gated_row_count", 0) or 0

    @property
    def diagnostic_only_row_count(self) -> int:
        """Return diagnostic-only row count."""

        return self.envelope.field_int("runs_today_diagnostic_only_row_count", 0) or 0

    @property
    def report_only_row_count(self) -> int:
        """Return report-only row count."""

        return self.envelope.field_int("runs_today_report_only_row_count", 0) or 0

    @property
    def blocked_row_count(self) -> int:
        """Return blocked row count."""

        return self.envelope.field_int("runs_today_blocked_row_count", 0) or 0

    @property
    def future_row_count(self) -> int:
        """Return future row count."""

        return self.envelope.field_int("runs_today_future_row_count", 0) or 0

    @property
    def all_rows_no_fallback_no_external_engine(self) -> bool:
        """Whether all rows report no fallback and no external engine invocation."""

        return (
            self.envelope.field_bool(
                "runs_today_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
        )

    @property
    def performance_claim_allowed(self) -> bool:
        """Whether this matrix authorizes a performance claim."""

        return self.envelope.field_bool("runs_today_performance_claim_allowed", True) is True

    @property
    def package_publication_allowed(self) -> bool:
        """Whether this matrix authorizes package publication."""

        return self.envelope.field_bool("runs_today_package_publication_allowed", True) is True

    @property
    def production_unsupported_diagnostic_schema_version(self) -> str:
        """Return the production-family unsupported diagnostic catalog schema."""

        return _required_field(
            self.envelope,
            "production_unsupported_diagnostic_schema_version",
        )

    @property
    def production_unsupported_diagnostic_row_ids(self) -> tuple[str, ...]:
        """Return production unsupported diagnostic row identifiers."""

        return _csv_values(
            self.envelope.field("production_unsupported_diagnostic_row_order")
        )

    @property
    def production_unsupported_diagnostic_rows(
        self,
    ) -> tuple[ProductionUnsupportedDiagnosticRow, ...]:
        """Return production unsupported diagnostics in declared order."""

        rows: list[ProductionUnsupportedDiagnosticRow] = []
        for row_id in self.production_unsupported_diagnostic_row_ids:
            prefix = f"production_unsupported_diagnostic_row_{row_id}_"
            rows.append(
                ProductionUnsupportedDiagnosticRow(
                    row_id=row_id,
                    production_family=_required_field(
                        self.envelope,
                        f"{prefix}production_family",
                    ),
                    user_surface=_csv_values(
                        self.envelope.field(f"{prefix}user_surface")
                    ),
                    entrypoint_kind=_required_field(
                        self.envelope,
                        f"{prefix}entrypoint_kind",
                    ),
                    support_status=_required_field(
                        self.envelope,
                        f"{prefix}support_status",
                    ),
                    diagnostic_code=_required_field(
                        self.envelope,
                        f"{prefix}diagnostic_code",
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    message=_required_field(self.envelope, f"{prefix}message"),
                    next_action=_required_field(self.envelope, f"{prefix}next_action"),
                    required_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_evidence")
                    ),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    route_scope=_required_field(self.envelope, f"{prefix}route_scope"),
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                    side_effects_performed=self.envelope.field_bool(
                        f"{prefix}side_effects_performed",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def production_unsupported_diagnostic_all_rows_safe(self) -> bool:
        """Whether every production unsupported diagnostic is no-fallback/no-effect."""

        return (
            self.envelope.field_bool(
                "production_unsupported_diagnostic_all_rows_fallback_attempted_false",
                False,
            )
            is True
            and self.envelope.field_bool(
                "production_unsupported_diagnostic_all_rows_external_engine_invoked_false",
                False,
            )
            is True
            and self.envelope.field_bool(
                "production_unsupported_diagnostic_all_rows_side_effects_performed_false",
                False,
            )
            is True
        )

    def production_unsupported_diagnostic_row(
        self,
        row_id: str,
    ) -> ProductionUnsupportedDiagnosticRow:
        """Return a single production unsupported diagnostic row by id."""

        normalized = row_id.strip().replace("-", "_")
        for row in self.production_unsupported_diagnostic_rows:
            if row.row_id == normalized:
                return row
        raise KeyError(row_id)

    def rows_by_family(self, family: str) -> tuple[RunsTodaySupportRow, ...]:
        """Return rows matching one family."""

        return tuple(row for row in self.rows if row.family == family)

    def rows_by_support_state(self, support_state: str) -> tuple[RunsTodaySupportRow, ...]:
        """Return rows matching one support state."""

        return tuple(row for row in self.rows if row.support_state == support_state)

    def row(self, row_id: str) -> RunsTodaySupportRow:
        """Return a single support row by id."""

        for row in self.rows:
            if row.row_id == row_id:
                return row
        raise KeyError(row_id)


@dataclass(frozen=True, slots=True)
class ComputeCapabilityMatrix:
    """Typed view over the report-only compute capability coverage matrix."""

    envelope: OutputEnvelope

    @property
    def matrix_status(self) -> str:
        """Return the matrix report status."""

        return _required_field(self.envelope, "matrix_status")

    @property
    def claim_grade_status(self) -> str:
        """Return whether the matrix allows claim-grade compute-engine claims."""

        return _required_field(self.envelope, "claim_grade_status")

    @property
    def rows(self) -> tuple[ComputeCapabilityRow, ...]:
        """Return matrix rows in declared order."""

        rows: list[ComputeCapabilityRow] = []
        for row_id in _csv_values(self.envelope.field("compute_row_order")):
            prefix = f"compute_row_{row_id}_"
            rows.append(
                ComputeCapabilityRow(
                    row_id=row_id,
                    surface=_required_field(self.envelope, f"{prefix}surface"),
                    family=_required_field(self.envelope, f"{prefix}family"),
                    support_status=_required_field(self.envelope, f"{prefix}support_status"),
                    engine_mode=_required_field(self.envelope, f"{prefix}engine_mode"),
                    execution_mode=_required_field(self.envelope, f"{prefix}execution_mode"),
                    provider_kind=_required_field(self.envelope, f"{prefix}provider_kind"),
                    semantic_profile=_required_field(self.envelope, f"{prefix}semantic_profile"),
                    materialization_decode_requirement=_required_field(
                        self.envelope,
                        f"{prefix}materialization_decode_requirement",
                    ),
                    memory_spill_requirement=_required_field(
                        self.envelope,
                        f"{prefix}memory_spill_requirement",
                    ),
                    correctness_refs=_csv_values(self.envelope.field(f"{prefix}correctness_refs")),
                    benchmark_refs=_csv_values(self.envelope.field(f"{prefix}benchmark_refs")),
                    execution_certificate_refs=_csv_values(
                        self.envelope.field(f"{prefix}execution_certificate_refs")
                    ),
                    native_io_refs=_csv_values(self.envelope.field(f"{prefix}native_io_refs")),
                    unsupported_diagnostic_code=_required_field(
                        self.envelope,
                        f"{prefix}unsupported_diagnostic_code",
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    required_future_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_future_evidence")
                    ),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    vortex_native_claim_allowed=self.envelope.field_bool(
                        f"{prefix}vortex_native_claim_allowed",
                        False,
                    )
                    is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def operator_families(self) -> tuple[OperatorFamilyCoverageRow, ...]:
        """Return operator-family ladder rows in declared order."""

        rows: list[OperatorFamilyCoverageRow] = []
        for family_id in _csv_values(self.envelope.field("operator_family_order")):
            prefix = f"operator_family_{family_id}_"
            rows.append(
                OperatorFamilyCoverageRow(
                    family_id=family_id,
                    support_status=_required_field(self.envelope, f"{prefix}support_status"),
                    next_evidence=_csv_values(self.envelope.field(f"{prefix}next_evidence")),
                )
            )
        return tuple(rows)

    @property
    def native_vortex_admission_status(self) -> str:
        """Return the scoped native Vortex admission status."""

        return _required_field(self.envelope, "native_vortex_admission_status")

    @property
    def native_vortex_admission_lanes(self) -> tuple[NativeVortexAdmissionLane, ...]:
        """Return scoped native Vortex provider-admission lanes."""

        rows: list[NativeVortexAdmissionLane] = []
        for lane_id in _csv_values(self.envelope.field("native_vortex_admission_lane_order")):
            prefix = f"native_vortex_admission_lane_{lane_id}_"
            rows.append(
                NativeVortexAdmissionLane(
                    lane_id=lane_id,
                    source_surface=_required_field(self.envelope, f"{prefix}source_surface"),
                    operator_surface=_required_field(
                        self.envelope,
                        f"{prefix}operator_surface",
                    ),
                    sink_surface=_required_field(self.envelope, f"{prefix}sink_surface"),
                    admission_status=_required_field(
                        self.envelope,
                        f"{prefix}admission_status",
                    ),
                    support_status=_required_field(self.envelope, f"{prefix}support_status"),
                    execution_mode=_required_field(self.envelope, f"{prefix}execution_mode"),
                    provider_kind=_required_field(self.envelope, f"{prefix}provider_kind"),
                    provider_api_surface=_csv_values(
                        self.envelope.field(f"{prefix}provider_api_surface")
                    ),
                    provider_crate=_required_field(self.envelope, f"{prefix}provider_crate"),
                    provider_version=_required_field(self.envelope, f"{prefix}provider_version"),
                    feature_gate=_required_field(self.envelope, f"{prefix}feature_gate"),
                    shardloom_admission_policy=_required_field(
                        self.envelope,
                        f"{prefix}shardloom_admission_policy",
                    ),
                    compute_row_ref=_required_field(self.envelope, f"{prefix}compute_row_ref"),
                    benchmark_ref=_required_field(self.envelope, f"{prefix}benchmark_ref"),
                    correctness_refs=_csv_values(
                        self.envelope.field(f"{prefix}correctness_refs")
                    ),
                    execution_certificate_refs=_csv_values(
                        self.envelope.field(f"{prefix}execution_certificate_refs")
                    ),
                    native_io_refs=_csv_values(self.envelope.field(f"{prefix}native_io_refs")),
                    materialization_decode_refs=_csv_values(
                        self.envelope.field(f"{prefix}materialization_decode_refs")
                    ),
                    policy_refs=_csv_values(self.envelope.field(f"{prefix}policy_refs")),
                    required_future_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_future_evidence")
                    ),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    claim_boundary=_required_field(self.envelope, f"{prefix}claim_boundary"),
                    residual_executor=_required_field(
                        self.envelope,
                        f"{prefix}residual_executor",
                    ),
                    vortex_native_claim_allowed=self.envelope.field_bool(
                        f"{prefix}vortex_native_claim_allowed",
                        False,
                    )
                    is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                    object_store_io=self.envelope.field_bool(
                        f"{prefix}object_store_io",
                        True,
                    )
                    is True,
                    write_io=self.envelope.field_bool(f"{prefix}write_io", True) is True,
                )
            )
        return tuple(rows)

    @property
    def prepared_vortex_scan_pushdown_status(self) -> str:
        """Return the prepared/native Vortex Scan pushdown matrix status."""

        return _required_field(self.envelope, "prepared_vortex_scan_pushdown_status")

    @property
    def prepared_vortex_scan_pushdown_rows(self) -> tuple[PreparedVortexScanPushdownRow, ...]:
        """Return prepared/native Vortex Scan pushdown capability rows."""

        rows: list[PreparedVortexScanPushdownRow] = []
        for row_id in _csv_values(self.envelope.field("prepared_vortex_scan_pushdown_row_order")):
            prefix = f"prepared_vortex_scan_pushdown_row_{row_id}_"
            rows.append(
                PreparedVortexScanPushdownRow(
                    row_id=row_id,
                    scenario=_required_field(self.envelope, f"{prefix}scenario"),
                    pushdown_status=_required_field(
                        self.envelope,
                        f"{prefix}pushdown_status",
                    ),
                    filter_required=self.envelope.field_bool(
                        f"{prefix}filter_required",
                        False,
                    )
                    is True,
                    projection_required=self.envelope.field_bool(
                        f"{prefix}projection_required",
                        False,
                    )
                    is True,
                    limit_required=self.envelope.field_bool(
                        f"{prefix}limit_required",
                        False,
                    )
                    is True,
                    filter_pushed_down=self.envelope.field_bool(
                        f"{prefix}filter_pushed_down",
                        False,
                    )
                    is True,
                    projection_pushed_down=self.envelope.field_bool(
                        f"{prefix}projection_pushed_down",
                        False,
                    )
                    is True,
                    limit_pushed_down=self.envelope.field_bool(
                        f"{prefix}limit_pushed_down",
                        False,
                    )
                    is True,
                    filter_status=_required_field(self.envelope, f"{prefix}filter_status"),
                    projection_status=_required_field(
                        self.envelope,
                        f"{prefix}projection_status",
                    ),
                    limit_status=_required_field(self.envelope, f"{prefix}limit_status"),
                    residual_limit_status=_required_field(
                        self.envelope,
                        f"{prefix}residual_limit_status",
                    ),
                    residual_limit_executor=_required_field(
                        self.envelope,
                        f"{prefix}residual_limit_executor",
                    ),
                    filter_columns_read=_csv_values(
                        self.envelope.field(f"{prefix}filter_columns_read")
                    ),
                    output_columns_read=_csv_values(
                        self.envelope.field(f"{prefix}output_columns_read")
                    ),
                    filter_only_columns_read=_csv_values(
                        self.envelope.field(f"{prefix}filter_only_columns_read")
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    blocker_reason=_required_field(self.envelope, f"{prefix}blocker_reason"),
                    benchmark_refs=_csv_values(self.envelope.field(f"{prefix}benchmark_refs")),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    claim_boundary=_required_field(self.envelope, f"{prefix}claim_boundary"),
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def prepared_vortex_scan_pushdown_all_rows_no_fallback(self) -> bool:
        """Whether every scan pushdown row preserves no-fallback evidence."""

        return (
            self.envelope.field_bool(
                "prepared_vortex_scan_pushdown_all_rows_no_fallback",
                False,
            )
            is True
        )

    @property
    def prepared_vortex_scan_pushdown_all_rows_external_engine_free(self) -> bool:
        """Whether every scan pushdown row avoids external-engine execution."""

        return (
            self.envelope.field_bool(
                "prepared_vortex_scan_pushdown_all_rows_external_engine_invoked_false",
                False,
            )
            is True
        )

    @property
    def native_unsupported_coverage_status(self) -> str:
        """Return native unsupported coverage status for the current matrix."""

        return _required_field(self.envelope, "native_unsupported_coverage_status")

    @property
    def native_unsupported_coverage_rows(self) -> tuple[NativeUnsupportedCoverageRow, ...]:
        """Return deterministic unsupported source/sink/operator/workload rows."""

        rows: list[NativeUnsupportedCoverageRow] = []
        for row_id in _csv_values(self.envelope.field("native_unsupported_coverage_row_order")):
            prefix = f"native_unsupported_coverage_row_{row_id}_"
            rows.append(
                NativeUnsupportedCoverageRow(
                    row_id=row_id,
                    category=_required_field(self.envelope, f"{prefix}category"),
                    surface=_required_field(self.envelope, f"{prefix}surface"),
                    support_status=_required_field(self.envelope, f"{prefix}support_status"),
                    unsupported_diagnostic_code=_required_field(
                        self.envelope,
                        f"{prefix}unsupported_diagnostic_code",
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    required_future_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_future_evidence")
                    ),
                    source_refs=_csv_values(self.envelope.field(f"{prefix}source_refs")),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    execution_attempted=self.envelope.field_bool(
                        f"{prefix}execution_attempted",
                        True,
                    )
                    is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def native_unsupported_coverage_complete(self) -> bool:
        """Whether current source/sink/operator/workload coverage is explicit."""

        return (
            self.envelope.field_bool(
                "native_unsupported_coverage_current_matrix_complete",
                False,
            )
            is True
        )

    @property
    def predicate_dtype_coverage_rows(self) -> tuple[PredicateDtypeCoverageRow, ...]:
        """Return predicate, DType, null, nested, and statistics coverage rows."""

        rows: list[PredicateDtypeCoverageRow] = []
        for row_id in _csv_values(self.envelope.field("predicate_dtype_coverage_row_order")):
            prefix = f"predicate_dtype_coverage_row_{row_id}_"
            rows.append(
                PredicateDtypeCoverageRow(
                    row_id=row_id,
                    category=_required_field(self.envelope, f"{prefix}category"),
                    family=_required_field(self.envelope, f"{prefix}family"),
                    surface=_required_field(self.envelope, f"{prefix}surface"),
                    support_status=_required_field(self.envelope, f"{prefix}support_status"),
                    runtime_surface=_csv_values(self.envelope.field(f"{prefix}runtime_surface")),
                    statistics_required=_csv_values(
                        self.envelope.field(f"{prefix}statistics_required")
                    ),
                    fixture_status=_required_field(self.envelope, f"{prefix}fixture_status"),
                    correctness_refs=_csv_values(
                        self.envelope.field(f"{prefix}correctness_refs")
                    ),
                    benchmark_refs=_csv_values(self.envelope.field(f"{prefix}benchmark_refs")),
                    execution_certificate_refs=_csv_values(
                        self.envelope.field(f"{prefix}execution_certificate_refs")
                    ),
                    native_io_refs=_csv_values(self.envelope.field(f"{prefix}native_io_refs")),
                    materialization_decode_refs=_csv_values(
                        self.envelope.field(f"{prefix}materialization_decode_refs")
                    ),
                    unsupported_diagnostic_code=_required_field(
                        self.envelope,
                        f"{prefix}unsupported_diagnostic_code",
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    required_future_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_future_evidence")
                    ),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    claim_boundary=_required_field(self.envelope, f"{prefix}claim_boundary"),
                    execution_attempted=self.envelope.field_bool(
                        f"{prefix}execution_attempted",
                        True,
                    )
                    is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def predicate_dtype_coverage_complete(self) -> bool:
        """Whether current predicate/DType/null/nested coverage is explicit."""

        return (
            self.envelope.field_bool("predicate_dtype_coverage_current_matrix_complete", False)
            is True
        )

    @property
    def materialization_policy_report_ref(self) -> str:
        """Return the shared materialization/decode policy report ref."""

        return _required_field(self.envelope, "materialization_policy_report_ref")

    @property
    def materialization_policy_rows(self) -> tuple[MaterializationPolicyRow, ...]:
        """Return shared materialization/decode policy rows."""

        rows: list[MaterializationPolicyRow] = []
        for row_id in _csv_values(self.envelope.field("materialization_policy_row_order")):
            prefix = f"materialization_policy_row_{row_id}_"
            rows.append(
                MaterializationPolicyRow(
                    row_id=row_id,
                    operator_execution_class=_required_field(
                        self.envelope,
                        f"{prefix}operator_execution_class",
                    ),
                    support_status=_required_field(self.envelope, f"{prefix}support_status"),
                    data_decoded=self.envelope.field_bool(f"{prefix}data_decoded", True) is True,
                    data_materialized=self.envelope.field_bool(
                        f"{prefix}data_materialized",
                        True,
                    )
                    is True,
                    stayed_encoded=self.envelope.field_bool(
                        f"{prefix}stayed_encoded",
                        False,
                    )
                    is True,
                    materialization_boundary_required=self.envelope.field_bool(
                        f"{prefix}materialization_boundary_required",
                        False,
                    )
                    is True,
                    materialization_boundary_emitted=self.envelope.field_bool(
                        f"{prefix}materialization_boundary_emitted",
                        False,
                    )
                    is True,
                    materialized_temporary_path=self.envelope.field_bool(
                        f"{prefix}materialized_temporary_path",
                        False,
                    )
                    is True,
                    encoded_native_claim_allowed=self.envelope.field_bool(
                        f"{prefix}encoded_native_claim_allowed",
                        False,
                    )
                    is True,
                    materialization_decode_refs=_csv_values(
                        self.envelope.field(f"{prefix}materialization_decode_refs")
                    ),
                    policy_refs=_csv_values(self.envelope.field(f"{prefix}policy_refs")),
                    unsupported_diagnostic_code=_required_field(
                        self.envelope,
                        f"{prefix}unsupported_diagnostic_code",
                    ),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    required_future_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_future_evidence")
                    ),
                    claim_gate_status=_required_field(
                        self.envelope,
                        f"{prefix}claim_gate_status",
                    ),
                    claim_boundary=_required_field(self.envelope, f"{prefix}claim_boundary"),
                    runtime_execution=self.envelope.field_bool(
                        f"{prefix}runtime_execution",
                        True,
                    )
                    is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_engine_invoked=self.envelope.field_bool(
                        f"{prefix}external_engine_invoked",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def materialization_policy_all_rows_classified(self) -> bool:
        """Whether every materialization policy row has explicit decode/materialization flags."""

        return (
            self.envelope.field_bool("materialization_policy_all_rows_classified", False) is True
        )

    @property
    def no_runtime(self) -> bool:
        """Whether the matrix command avoided runtime execution."""

        return self.envelope.field_bool("no_runtime", False) is True

    @property
    def no_fallback(self) -> bool:
        """Whether the matrix declares and preserves no fallback execution."""

        return (
            self.envelope.field_bool("no_fallback", False) is True
            and self.envelope.field_bool("all_rows_fallback_attempted_false", False) is True
            and not self.envelope.fallback.attempted
            and not self.envelope.fallback.allowed
        )

    @property
    def no_effects(self) -> bool:
        """Whether the matrix command performed no external effects."""

        return self.envelope.field_bool("no_effects", False) is True


@dataclass(frozen=True, slots=True)
class SemanticConformanceRow:
    """One semantic dimension row in the ShardLoomNative conformance suite."""

    row_id: str
    dimension: str
    operator_family: str
    fixture_status: str
    current_support: str
    assertion: str
    blocker_id: str
    required_future_evidence: tuple[str, ...]
    fixture_executed: bool
    passed: bool
    fallback_attempted: bool
    external_oracle_used: bool


@dataclass(frozen=True, slots=True)
class SemanticConformanceSuite:
    """Typed view over the P7.4 semantic conformance suite report."""

    envelope: OutputEnvelope

    @property
    def suite_status(self) -> str:
        """Return the semantic suite status."""

        return _required_field(self.envelope, "suite_status")

    @property
    def semantic_profile(self) -> str:
        """Return the named semantic profile under test."""

        return _required_field(self.envelope, "semantic_profile")

    @property
    def rows(self) -> tuple[SemanticConformanceRow, ...]:
        """Return semantic rows in declared order."""

        rows: list[SemanticConformanceRow] = []
        for row_id in _csv_values(self.envelope.field("row_order")):
            prefix = f"semantic_row_{row_id}_"
            rows.append(
                SemanticConformanceRow(
                    row_id=row_id,
                    dimension=_required_field(self.envelope, f"{prefix}dimension"),
                    operator_family=_required_field(
                        self.envelope,
                        f"{prefix}operator_family",
                    ),
                    fixture_status=_required_field(self.envelope, f"{prefix}fixture_status"),
                    current_support=_required_field(self.envelope, f"{prefix}current_support"),
                    assertion=_required_field(self.envelope, f"{prefix}assertion"),
                    blocker_id=_required_field(self.envelope, f"{prefix}blocker_id"),
                    required_future_evidence=_csv_values(
                        self.envelope.field(f"{prefix}required_future_evidence")
                    ),
                    fixture_executed=self.envelope.field_bool(
                        f"{prefix}fixture_executed",
                        False,
                    )
                    is True,
                    passed=self.envelope.field_bool(f"{prefix}passed", False) is True,
                    fallback_attempted=self.envelope.field_bool(
                        f"{prefix}fallback_attempted",
                        True,
                    )
                    is True,
                    external_oracle_used=self.envelope.field_bool(
                        f"{prefix}external_oracle_used",
                        True,
                    )
                    is True,
                )
            )
        return tuple(rows)

    @property
    def executed_fixture_count(self) -> int:
        """Return the number of in-memory semantic fixtures executed."""

        return int(_required_field(self.envelope, "executed_fixture_count"))

    @property
    def passed_fixture_count(self) -> int:
        """Return the number of semantic fixtures that passed."""

        return int(_required_field(self.envelope, "passed_fixture_count"))

    @property
    def failed_fixture_count(self) -> int:
        """Return the number of semantic fixtures that failed."""

        return int(_required_field(self.envelope, "failed_fixture_count"))

    @property
    def no_runtime(self) -> bool:
        """Whether the suite avoided workload runtime execution."""

        return self.envelope.field_bool("no_runtime", False) is True

    @property
    def no_fallback(self) -> bool:
        """Whether the suite declares and preserves no fallback execution."""

        return (
            self.envelope.field_bool("no_fallback", False) is True
            and not self.envelope.fallback.attempted
            and not self.envelope.fallback.allowed
        )

    @property
    def no_effects(self) -> bool:
        """Whether the suite performed no external effects."""

        return self.envelope.field_bool("no_effects", False) is True
