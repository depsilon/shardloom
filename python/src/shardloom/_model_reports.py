# SPDX-License-Identifier: Apache-2.0
"""Optional immutable views of a completed ShardLoom execution envelope."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from ._compat import dataclass


@dataclass(frozen=True, slots=True)
class EvidenceSummary:
    """Compact user-facing summary of what a ShardLoom command proved."""

    command: str
    status: str
    execution_mode: str | None
    engine_mode: str | None
    source_format: str | None
    output_path: str | None
    output_row_count: int | None
    source_io_performed: bool | None
    output_io_performed: bool | None
    generated_source_kind: str | None
    generated_source_row_count: int | None
    output_native_io_certificate_status: str | None
    materialization_boundary: str | None
    fallback_attempted: bool
    external_engine_invoked: bool
    claim_gate_status: str | None

    def as_dict(self) -> dict[str, Any]:
        """Return this summary as a plain mapping for simple printing/JSON encoding."""

        return {
            "command": self.command,
            "status": self.status,
            "execution_mode": self.execution_mode,
            "engine_mode": self.engine_mode,
            "source_format": self.source_format,
            "output_path": self.output_path,
            "output_row_count": self.output_row_count,
            "source_io_performed": self.source_io_performed,
            "output_io_performed": self.output_io_performed,
            "generated_source_kind": self.generated_source_kind,
            "generated_source_row_count": self.generated_source_row_count,
            "output_native_io_certificate_status": self.output_native_io_certificate_status,
            "materialization_boundary": self.materialization_boundary,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "claim_gate_status": self.claim_gate_status,
        }


@dataclass(frozen=True, slots=True)
class RuntimeActivationSummary:
    """Compact user-facing summary of which runtime features were active."""

    schema_version: str
    command: str
    status: str
    runtime_execution: bool
    route_id: str | None
    route_runtime_status: str | None
    route_support_status: str | None
    execution_mode: str | None
    native_vortex_status: str
    native_vortex_enabled: bool
    native_vortex_required_feature_gate: str | None
    source_format: str | None
    vortex_read_path: str | None
    upstream_vortex_scan_called: bool | None
    filter_pushdown: bool | None
    projection_pushdown: bool | None
    limit_pushdown: bool | None
    pushdown_status: str | None
    source_state_reuse_allowed: bool | None
    source_state_reuse_hit: bool | None
    source_state_reuse_reason: str | None
    requested_parallelism: str | None
    detected_parallelism: int | None
    applied_parallelism: int | None
    data_decoded: bool | None
    data_materialized: bool | None
    write_io: bool | None
    sink_status: str | None
    fallback_attempted: bool
    external_engine_invoked: bool
    claim_gate_status: str | None
    blocker_id: str | None
    blocker_reason: str | None
    unsupported_diagnostics: tuple[Mapping[str, str | None], ...]

    def as_dict(self) -> dict[str, Any]:
        """Return this summary as a JSON-serializable mapping."""

        return {
            "schema_version": self.schema_version,
            "command": self.command,
            "status": self.status,
            "runtime_execution": self.runtime_execution,
            "route_id": self.route_id,
            "route_runtime_status": self.route_runtime_status,
            "route_support_status": self.route_support_status,
            "execution_mode": self.execution_mode,
            "native_vortex_status": self.native_vortex_status,
            "native_vortex_enabled": self.native_vortex_enabled,
            "native_vortex_required_feature_gate": self.native_vortex_required_feature_gate,
            "source_format": self.source_format,
            "vortex_read_path": self.vortex_read_path,
            "upstream_vortex_scan_called": self.upstream_vortex_scan_called,
            "filter_pushdown": self.filter_pushdown,
            "projection_pushdown": self.projection_pushdown,
            "limit_pushdown": self.limit_pushdown,
            "pushdown_status": self.pushdown_status,
            "source_state_reuse_allowed": self.source_state_reuse_allowed,
            "source_state_reuse_hit": self.source_state_reuse_hit,
            "source_state_reuse_reason": self.source_state_reuse_reason,
            "requested_parallelism": self.requested_parallelism,
            "detected_parallelism": self.detected_parallelism,
            "applied_parallelism": self.applied_parallelism,
            "data_decoded": self.data_decoded,
            "data_materialized": self.data_materialized,
            "write_io": self.write_io,
            "sink_status": self.sink_status,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "claim_gate_status": self.claim_gate_status,
            "blocker_id": self.blocker_id,
            "blocker_reason": self.blocker_reason,
            "unsupported_diagnostics": [dict(item) for item in self.unsupported_diagnostics],
        }


@dataclass(frozen=True, slots=True)
class ClaimSummary:
    """Compact user-facing summary of what may and may not be claimed."""

    status: str
    claim_gate_status: str | None
    support_status: str | None
    blocker_id: str | None
    fallback_attempted: bool
    external_engine_invoked: bool
    public_performance_claim_allowed: bool

    def as_dict(self) -> dict[str, Any]:
        """Return this summary as a plain mapping for simple printing/JSON encoding."""

        return {
            "status": self.status,
            "claim_gate_status": self.claim_gate_status,
            "support_status": self.support_status,
            "blocker_id": self.blocker_id,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "public_performance_claim_allowed": self.public_performance_claim_allowed,
        }


@dataclass(frozen=True, slots=True)
class RuntimeEnvelopeValidationIssue:
    """One runtime-envelope validation blocker."""

    code: str
    field: str
    message: str

    def as_dict(self) -> dict[str, str]:
        """Return this issue as a plain JSON-serializable mapping."""

        return {
            "code": self.code,
            "field": self.field,
            "message": self.message,
        }


@dataclass(frozen=True, slots=True)
class RuntimeEnvelopeValidationReport:
    """Versioned validation result for a runtime-claim envelope."""

    schema_version: str
    surface_id: str
    command: str
    status: str
    runtime_expected: bool
    execution_mode: str | None
    claim_gate_status: str | None
    fallback_attempted: bool
    external_engine_invoked: bool
    issues: tuple[RuntimeEnvelopeValidationIssue, ...]

    @property
    def passed(self) -> bool:
        """Whether the runtime envelope satisfied the required evidence contract."""

        return self.status == "passed"

    @property
    def blockers(self) -> tuple[str, ...]:
        """Return human-readable blockers for release gates and tests."""

        return tuple(issue.message for issue in self.issues)

    @property
    def missing_fields(self) -> tuple[str, ...]:
        """Return required fields or field groups that were missing."""

        return tuple(
            issue.field for issue in self.issues if issue.code == "missing_required_field"
        )

    @property
    def invalid_fields(self) -> tuple[str, ...]:
        """Return fields present with invalid or unsafe values."""

        return tuple(
            issue.field for issue in self.issues if issue.code != "missing_required_field"
        )

    @property
    def runtime_claim_allowed(self) -> bool:
        """Whether this envelope can support a production runtime claim."""

        return self.passed and self.claim_gate_status == "claim_grade"

    def as_dict(self) -> dict[str, Any]:
        """Return this validation report as a plain mapping."""

        return {
            "schema_version": self.schema_version,
            "surface_id": self.surface_id,
            "command": self.command,
            "status": self.status,
            "runtime_expected": self.runtime_expected,
            "execution_mode": self.execution_mode,
            "claim_gate_status": self.claim_gate_status,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "runtime_claim_allowed": self.runtime_claim_allowed,
            "missing_fields": self.missing_fields,
            "invalid_fields": self.invalid_fields,
            "blockers": self.blockers,
            "issues": [issue.as_dict() for issue in self.issues],
        }
