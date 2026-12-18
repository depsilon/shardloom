# SPDX-License-Identifier: Apache-2.0
"""Validate an explicit runtime report without executing a workload."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from .models import (
    EXECUTION_CERTIFICATE_REF_FIELDS,
    EXECUTION_CERTIFICATE_STATUS_FIELDS,
    PREPARED_VORTEX_SPLIT_OPERATOR_BOOLEAN_FIELDS,
    PREPARED_VORTEX_SPLIT_OPERATOR_REQUIRED_FIELDS,
    PULSEWEAVE_BOOLEAN_FIELDS,
    PULSEWEAVE_CORRECTNESS_OUTPUT_FIELDS,
    PULSEWEAVE_INTEGER_FIELDS,
    PULSEWEAVE_NONE_LITERAL_FIELDS,
    PULSEWEAVE_PLAN_BOOLEAN_FIELDS,
    PULSEWEAVE_PLAN_INTEGER_FIELDS,
    PULSEWEAVE_REQUIRED_FIELDS,
    PULSEWEAVE_UNOBSERVED_PLAN_FIELDS,
    RUNTIME_EXECUTION_ENVELOPE_VALIDATION_SCHEMA_VERSION,
    RUNTIME_MATERIALIZATION_OR_DECODE_FIELDS,
    RUNTIME_RESULT_REPLAY_REF_FIELDS,
    RUNTIME_RESULT_REPLAY_VERIFIED_FIELDS,
    RUNTIME_ROUTE_STATE_REF_FIELDS,
    OutputEnvelope,
    RuntimeEnvelopeValidationIssue,
    RuntimeEnvelopeValidationReport,
    _runtime_field,
    parse_field_bool_value,
)


def validate_runtime_execution_envelope(
    envelope: OutputEnvelope,
    *,
    surface_id: str = "runtime",
    runtime_expected: bool = True,
    execution_mode: str | None = None,
) -> RuntimeEnvelopeValidationReport:
    """Return a versioned no-fallback runtime evidence validation report."""

    issues: list[RuntimeEnvelopeValidationIssue] = []
    selected_execution_mode = (
        execution_mode
        or _runtime_field(envelope, "selected_execution_mode")
        or _runtime_field(envelope, "execution_mode")
    )
    if runtime_expected and envelope.status != "success":
        issues.append(
            RuntimeEnvelopeValidationIssue(
                code="invalid_runtime_status",
                field="status",
                message=(
                    "runtime validation expected a successful execution envelope, "
                    f"got status={envelope.status}"
                ),
            )
        )

    for field in ("fallback_attempted", "external_engine_invoked", "claim_gate_status"):
        if not _field_present(envelope, field):
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="missing_required_field",
                    field=field,
                    message=f"runtime envelope is missing required field {field}",
                )
            )
    for field in ("fallback_attempted", "external_engine_invoked"):
        if _field_present(envelope, field) and _safe_field_bool(envelope, field) is None:
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="invalid_runtime_field",
                    field=field,
                    message=f"runtime envelope field {field} must be true or false",
                )
            )

    fallback_attempted = envelope.fallback.attempted or (
        _safe_field_bool(envelope, "fallback_attempted") is True
    )
    external_engine_invoked = (
        _safe_field_bool(envelope, "external_engine_invoked") is True
    )
    if fallback_attempted:
        issues.append(
            RuntimeEnvelopeValidationIssue(
                code="unsafe_runtime_field",
                field="fallback_attempted",
                message="runtime envelope attempted fallback execution",
            )
        )
    if external_engine_invoked:
        issues.append(
            RuntimeEnvelopeValidationIssue(
                code="unsafe_runtime_field",
                field="external_engine_invoked",
                message="runtime envelope invoked an external execution engine",
            )
        )

    runtime_execution = (
        parse_field_bool_value(_runtime_field(envelope, "runtime_execution"), default=False)
        is True
    )
    support_classification = (
        _runtime_field(envelope, "support_state")
        or _runtime_field(envelope, "support_status")
        or _runtime_field(envelope, "row_classification")
    )
    if runtime_execution and support_classification in {
        "report_only",
        "diagnostic_only",
        "external_baseline_only",
    }:
        issues.append(
            RuntimeEnvelopeValidationIssue(
                code="invalid_runtime_field",
                field="runtime_execution",
                message="report-only or diagnostic row cannot masquerade as runtime support",
            )
        )

    evidence_level = (
        _runtime_field(envelope, "selected_evidence_level")
        or _runtime_field(envelope, "evidence_level")
        or _runtime_field(envelope, "ingress_certification_level")
    )
    claim_gate_status = _runtime_field(envelope, "claim_gate_status")
    if evidence_level == "minimal_runtime" and claim_gate_status == "claim_grade":
        issues.append(
            RuntimeEnvelopeValidationIssue(
                code="invalid_runtime_field",
                field="evidence_level",
                message="minimal_runtime evidence cannot be promoted to claim_grade",
            )
        )
    if claim_gate_status == "claim_grade":
        if _safe_field_bool(envelope, "claim_grade_requirements_met") is not True:
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="invalid_runtime_field",
                    field="claim_grade_requirements_met",
                    message=(
                        "claim_grade runtime evidence requires "
                        "claim_grade_requirements_met=true"
                    ),
                )
            )
        if not _execution_certificate_status_certified(envelope):
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="invalid_runtime_field",
                    field="execution_certificate_status",
                    message=(
                        "claim_grade runtime evidence requires a certified "
                        "execution certificate status"
                    ),
                )
            )

    if evidence_level in {"certified", "full_replay"} and not (
        _execution_certificate_status_certified(envelope)
    ):
        issues.append(
            RuntimeEnvelopeValidationIssue(
                code="invalid_runtime_field",
                field="execution_certificate_status",
                message=(
                    "certified and full_replay evidence levels require "
                    "execution_certificate_status=certified"
                ),
            )
        )
    if evidence_level == "full_replay":
        if not _result_replay_verified(envelope):
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="invalid_runtime_field",
                    field="result_sink_replay_verified",
                    message="full_replay evidence requires result-sink replay proof",
                )
            )
        _require_any_field(
            envelope,
            issues,
            field_group="result_sink_replay_ref",
            fields=RUNTIME_RESULT_REPLAY_REF_FIELDS,
        )

    if (
        envelope.field("prepared_vortex_scale_split_operator_runtime_status")
        == "local_split_operator_runtime_certified"
    ):
        _validate_prepared_vortex_split_operator_runtime(envelope, issues)

    if _field_present(envelope, "pulseweave_status"):
        _validate_pulseweave_runtime(envelope, issues)
    if (
        envelope.field("vortex_capillary_preparation_schema_version")
        == "shardloom.vortex_capillary_preparation.v2"
    ):
        _validate_capillary_policy_plan(envelope, issues)

    if runtime_expected and envelope.status == "success":
        _require_any_field(
            envelope,
            issues,
            field_group="route_state_ref",
            fields=RUNTIME_ROUTE_STATE_REF_FIELDS,
        )
        _require_any_field(
            envelope,
            issues,
            field_group="materialization_or_decode_evidence",
            fields=RUNTIME_MATERIALIZATION_OR_DECODE_FIELDS,
        )
        if not _execution_certificate_present(envelope):
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="missing_required_field",
                    field="execution_certificate",
                    message=(
                        "runtime envelope is missing execution_certificate_ref, "
                        "execution_certificate_refs, or a typed execution_certificate"
                    ),
                )
            )

    if selected_execution_mode == "prepared_vortex":
        for field in ("prepared_state_id", "prepared_state_digest"):
            if not _field_present(envelope, field):
                issues.append(
                    RuntimeEnvelopeValidationIssue(
                        code="missing_required_field",
                        field=field,
                        message=f"prepared_vortex envelope is missing {field}",
                    )
                )

    if selected_execution_mode == "compatibility_import_certified":
        if _runtime_field(envelope, "timing_scope") != "cold_certified_end_to_end":
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="invalid_runtime_field",
                    field="timing_scope",
                    message=(
                        "compatibility_import_certified envelope must disclose "
                        "timing_scope=cold_certified_end_to_end"
                    ),
                )
            )
        if _safe_field_bool(envelope, "preparation_included") is not True:
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="invalid_runtime_field",
                    field="preparation_included",
                    message=(
                        "compatibility_import_certified envelope must disclose "
                        "preparation_included=true"
                    ),
                )
            )

    status = "passed" if not issues else "blocked"
    return RuntimeEnvelopeValidationReport(
        schema_version=RUNTIME_EXECUTION_ENVELOPE_VALIDATION_SCHEMA_VERSION,
        surface_id=surface_id,
        command=envelope.command,
        status=status,
        runtime_expected=runtime_expected,
        execution_mode=selected_execution_mode,
        claim_gate_status=_runtime_field(envelope, "claim_gate_status"),
        fallback_attempted=fallback_attempted,
        external_engine_invoked=external_engine_invoked,
        issues=tuple(issues),
    )


def _field_present(envelope: OutputEnvelope, key: str) -> bool:
    value = _runtime_field(envelope, key)
    if value is None:
        return False
    return value.strip().lower() not in {
        "",
        "none",
        "not_applicable",
        "missing",
        "[]",
        "{}",
        "()",
    }


def _safe_field_bool(envelope: OutputEnvelope, key: str) -> bool | None:
    value = _runtime_field(envelope, key)
    if value is None:
        return None
    return parse_field_bool_value(value)


def _require_any_field(
    envelope: OutputEnvelope,
    issues: list[RuntimeEnvelopeValidationIssue],
    *,
    field_group: str,
    fields: tuple[str, ...],
) -> None:
    if any(_field_present(envelope, field) for field in fields):
        return
    issues.append(
        RuntimeEnvelopeValidationIssue(
            code="missing_required_field",
            field=field_group,
            message=(
                "runtime envelope is missing required evidence group "
                f"{field_group}: one of {','.join(fields)}"
            ),
        )
    )


def _execution_certificate_present(envelope: OutputEnvelope) -> bool:
    for field in EXECUTION_CERTIFICATE_REF_FIELDS:
        if _field_present(envelope, field):
            return True
    return any(_is_execution_certificate(certificate) for certificate in envelope.certificates)


def _is_execution_certificate(certificate: Mapping[str, Any]) -> bool:
    certificate_id = str(certificate.get("id", ""))
    return (
        str(certificate.get("kind", "")) == "execution_certificate"
        or certificate_id.startswith("execution.")
        or ".execution." in certificate_id
    )


def _execution_certificate_status_certified(envelope: OutputEnvelope) -> bool:
    for field in EXECUTION_CERTIFICATE_STATUS_FIELDS:
        value = envelope.field(field)
        if value is not None and value.strip().lower() == "certified":
            return True
    return any(
        _is_execution_certificate(certificate)
        and str(certificate.get("status", "")).strip().lower() == "certified"
        for certificate in envelope.certificates
    )


def _result_replay_verified(envelope: OutputEnvelope) -> bool:
    for field in RUNTIME_RESULT_REPLAY_VERIFIED_FIELDS:
        value = envelope.field(field)
        if value is None:
            continue
        normalized = value.strip().lower()
        if normalized == "true" or "replay_verified" in normalized:
            return True
    return False


def _evidence_tier_requires_result_sink_replay(envelope: OutputEnvelope) -> bool:
    explicit = _safe_field_bool(envelope, "evidence_tier_result_sink_replay_required")
    if explicit is not None:
        return explicit
    tier = (
        envelope.field("actual_evidence_tier")
        or envelope.field("selected_evidence_tier")
        or envelope.field("sink_tier")
    )
    normalized_tier = "" if tier is None else tier.strip().lower()
    if normalized_tier in {"runtime_minimal", "metadata_sink"}:
        return False
    if normalized_tier in {"full_vortex_replay", "publication_full"}:
        return True
    evidence_level = envelope.field("evidence_level")
    if evidence_level is not None:
        return evidence_level.strip().lower() == "full_replay"
    return True


def _add_invalid_issue(
    issues: list[RuntimeEnvelopeValidationIssue],
    field: str,
    message: str,
) -> None:
    issues.append(
        RuntimeEnvelopeValidationIssue(
            code="invalid_runtime_field",
            field=field,
            message=message,
        )
    )


def _validate_prepared_vortex_split_operator_runtime(
    envelope: OutputEnvelope,
    issues: list[RuntimeEnvelopeValidationIssue],
) -> None:
    for field in PREPARED_VORTEX_SPLIT_OPERATOR_REQUIRED_FIELDS:
        if not _field_present(envelope, field):
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="missing_required_field",
                    field=field,
                    message=(
                        "certified prepared Vortex split-operator runtime is "
                        f"missing {field}"
                    ),
                )
            )
    for field in PREPARED_VORTEX_SPLIT_OPERATOR_BOOLEAN_FIELDS:
        if _field_present(envelope, field) and _safe_field_bool(envelope, field) is None:
            _add_invalid_issue(
                issues,
                field,
                f"prepared Vortex split-operator field {field} must be true or false",
            )

    required_values = {
        "prepared_vortex_scale_split_operator_execution_certificate_status": "certified",
        "prepared_vortex_scale_split_operator_claim_gate_status": (
            "local_split_operator_runtime_certified"
        ),
        "prepared_vortex_scale_split_operator_source_replay_status": (
            "prepared_vortex_source_replay_verified"
        ),
        "prepared_vortex_scale_split_operator_memory_envelope_status": (
            "declared_local_memory_envelope_admitted"
        ),
        "prepared_vortex_scale_split_operator_backpressure_status": (
            "bounded_by_reader_chunk_scheduler_and_declared_parallelism"
        ),
    }
    for field, expected in required_values.items():
        value = envelope.field(field)
        if value is not None and value != expected:
            _add_invalid_issue(
                issues,
                field,
                f"certified prepared Vortex split-operator runtime requires {field}={expected}",
            )

    if _evidence_tier_requires_result_sink_replay(envelope):
        expected = "result_sink_replay_verified_for_split_operator"
        field = "prepared_vortex_scale_split_operator_output_commit_proof_status"
        value = envelope.field(field)
        if value is not None and value != expected:
            _add_invalid_issue(
                issues,
                field,
                f"certified prepared Vortex split-operator runtime requires {field}={expected}",
            )

    retry_replay_status = envelope.field(
        "prepared_vortex_scale_split_operator_retry_replay_status"
    )
    if retry_replay_status is not None and not retry_replay_status.startswith(
        "verified_idempotent"
    ):
        _add_invalid_issue(
            issues,
            "prepared_vortex_scale_split_operator_retry_replay_status",
            "certified prepared Vortex split-operator runtime requires idempotent replay proof",
        )
    if (
        _safe_field_bool(
            envelope, "prepared_vortex_scale_split_operator_fallback_attempted"
        )
        is True
    ):
        _add_invalid_issue(
            issues,
            "prepared_vortex_scale_split_operator_fallback_attempted",
            "certified prepared Vortex split-operator runtime cannot attempt fallback",
        )
    if (
        _safe_field_bool(
            envelope, "prepared_vortex_scale_split_operator_external_engine_invoked"
        )
        is True
    ):
        _add_invalid_issue(
            issues,
            "prepared_vortex_scale_split_operator_external_engine_invoked",
            "certified prepared Vortex split-operator runtime cannot invoke an external engine",
        )


def _validate_pulseweave_runtime(
    envelope: OutputEnvelope,
    issues: list[RuntimeEnvelopeValidationIssue],
) -> None:
    policy_plan = (
        envelope.field("pulseweave_schema_version")
        == "shardloom.pulseweave.runtime_control.v2"
    )
    required_fields = PULSEWEAVE_REQUIRED_FIELDS
    boolean_fields = PULSEWEAVE_BOOLEAN_FIELDS
    integer_fields = PULSEWEAVE_INTEGER_FIELDS
    if policy_plan:
        required_fields += (
            "pulseweave_evidence_kind",
            "proofbound_prerequisite_evidence_status",
            *PULSEWEAVE_PLAN_INTEGER_FIELDS,
            *PULSEWEAVE_PLAN_BOOLEAN_FIELDS,
        )
        boolean_fields = tuple(
            field for field in boolean_fields
            if field not in PULSEWEAVE_UNOBSERVED_PLAN_FIELDS
        ) + PULSEWEAVE_PLAN_BOOLEAN_FIELDS
        integer_fields = tuple(
            field for field in integer_fields
            if field not in PULSEWEAVE_UNOBSERVED_PLAN_FIELDS
        ) + PULSEWEAVE_PLAN_INTEGER_FIELDS
        _validate_pulseweave_policy_plan(envelope, issues)
    for field in required_fields:
        present = (
            _runtime_field(envelope, field) is not None
            if field in PULSEWEAVE_NONE_LITERAL_FIELDS
            else _field_present(envelope, field)
        )
        if not present:
            issues.append(
                RuntimeEnvelopeValidationIssue(
                    code="missing_required_field",
                    field=field,
                    message=f"PulseWeave runtime evidence is missing {field}",
                )
            )
    for field in boolean_fields:
        if _field_present(envelope, field) and _safe_field_bool(envelope, field) is None:
            _add_invalid_issue(
                issues,
                field,
                f"PulseWeave runtime field {field} must be true or false",
            )
    for field in integer_fields:
        value = envelope.field(field)
        if value is None or not _field_present(envelope, field):
            continue
        try:
            parsed = int(value)
        except ValueError:
            _add_invalid_issue(
                issues,
                field,
                f"PulseWeave runtime field {field} must be an integer",
            )
            continue
        if parsed < 0:
            _add_invalid_issue(
                issues,
                field,
                f"PulseWeave runtime field {field} must be non-negative",
            )

    if _safe_field_bool(envelope, "pulseweave_fallback_attempted") is True:
        _add_invalid_issue(
            issues,
            "pulseweave_fallback_attempted",
            "PulseWeave runtime cannot attempt fallback execution",
        )
    if _safe_field_bool(envelope, "pulseweave_external_engine_invoked") is True:
        _add_invalid_issue(
            issues,
            "pulseweave_external_engine_invoked",
            "PulseWeave runtime cannot invoke an external engine",
        )
    if _safe_field_bool(envelope, "endopulse_persistent_state_used") is True:
        _add_invalid_issue(
            issues,
            "endopulse_persistent_state_used",
            "PulseWeave first-slice EndoPulse evidence cannot use persistent state",
        )

    applied = _safe_field_bool(envelope, "pulseweave_runtime_decision_applied")
    if applied is True:
        expected_values = {
            "pulseweave_status": "applied",
            "pulseweave_blocker": "none",
            "pulseweave_claim_gate_status": "pulseweave_runtime_certified",
            "proofbound_pre_application_status": "admitted",
            "proofbound_post_application_status": "certified",
            "proofbound_certificate_status": "certified",
            "proofbound_no_fallback_status": "verified",
            "native_io_certificate_status": "certified",
        }
        for field, expected in expected_values.items():
            value = envelope.field(field)
            if value is not None and value != expected:
                _add_invalid_issue(
                    issues,
                    field,
                    f"PulseWeave applied runtime requires {field}={expected}",
                )
        if _safe_field_bool(envelope, "proofbound_claim_allowed") is not True:
            _add_invalid_issue(
                issues,
                "proofbound_claim_allowed",
                "PulseWeave applied runtime requires proofbound_claim_allowed=true",
            )
        if not _execution_certificate_status_certified(envelope):
            _add_invalid_issue(
                issues,
                "execution_certificate_status",
                "PulseWeave applied runtime requires a certified execution certificate",
            )
        _require_any_field(
            envelope,
            issues,
            field_group="pulseweave_correctness_output_digest",
            fields=PULSEWEAVE_CORRECTNESS_OUTPUT_FIELDS,
        )
    elif applied is False and envelope.field("pulseweave_status") == "applied":
        _add_invalid_issue(
            issues,
            "pulseweave_status",
            "PulseWeave status cannot be applied when runtime_decision_applied=false",
        )


def _validate_pulseweave_policy_plan(
    envelope: OutputEnvelope,
    issues: list[RuntimeEnvelopeValidationIssue],
) -> None:
    # v1 is retained for historical artifacts. v2 is explicitly a pure plan;
    # certificates supplied to that planner cannot establish control application.
    expected_values = {
        "pulseweave_evidence_kind": "policy_plan",
        "pulseweave_claim_gate_status": "not_pulseweave_claim_grade",
        "flow_inventory_schema_version": "shardloom.pulseweave.flow_inventory.v2",
        "endopulse_schema_version": "shardloom.pulseweave.endopulse.v2",
        "proofbound_schema_version": "shardloom.pulseweave.proofbound.v2",
        **{field: "unavailable" for field in PULSEWEAVE_UNOBSERVED_PLAN_FIELDS},
    }
    status = envelope.field("pulseweave_status")
    expected_values["proofbound_post_application_status"] = (
        "not_requested" if status == "not_requested" else "not_observed"
    )
    for field, expected in expected_values.items():
        value = envelope.field(field)
        if value is not None and value != expected:
            _add_invalid_issue(
                issues, field, f"PulseWeave policy plan requires {field}={expected}"
            )
    for field in (
        "pulseweave_runtime_decision_applied",
        "pulseweave_policy_mutated",
        "endopulse_adjustment_applied",
        "proofbound_claim_allowed",
    ):
        if _safe_field_bool(envelope, field) is True:
            _add_invalid_issue(
                issues, field, "A PulseWeave policy plan cannot claim executed control"
            )
    if status not in {"planned", "blocked", "report_only_blocked", "not_requested"}:
        _add_invalid_issue(issues, "pulseweave_status", "Invalid PulseWeave policy plan status")
    admitted = _safe_field_bool(envelope, "pulseweave_decision_admitted")
    if admitted is not None and admitted != (status == "planned"):
        _add_invalid_issue(
            issues, "pulseweave_decision_admitted", "Only an admitted proposal has planned status"
        )
    if admitted is True:
        for field, expected in (
            ("proofbound_pre_application_status", "admitted"),
            ("proofbound_prerequisite_evidence_status", "certified"),
            ("proofbound_missing_evidence", "runtime_application"),
            ("pulseweave_blocker", "runtime_application"),
        ):
            if envelope.field(field) != expected:
                _add_invalid_issue(
                    issues, field, f"Admitted PulseWeave proposal requires {field}={expected}"
                )


def _validate_capillary_policy_plan(
    envelope: OutputEnvelope,
    issues: list[RuntimeEnvelopeValidationIssue],
) -> None:
    prefix = "vortex_capillary_preparation_"
    fields = {
        key.removeprefix(prefix): value
        for key, value in envelope.field_map.items()
        if key.startswith(prefix)
    }
    plan = OutputEnvelope.from_field_mapping(fields, command=envelope.command)
    plan_issues: list[RuntimeEnvelopeValidationIssue] = []
    _validate_pulseweave_runtime(plan, plan_issues)
    expected_values = {
        "pulseweave_schema_version": "shardloom.pulseweave.runtime_control.v2",
        "scheduler_applied": "false",
        "execution_window_count": "0",
        "execution_window_size": "0",
        "execution_window_ids": "none",
        "execution_window_task_ids": "none",
        "execution_window_digests": "none",
        "peak_memory_bytes": "unavailable",
    }
    # Pure preparation reports also exist without the writer's prewrite fields.
    if plan.field("prewrite_status") is not None:
        expected_values.update({
            "prewrite_scheduler_applied": "false",
            "prewrite_execution_window_count": "0",
            "prewrite_execution_window_size": "0",
            "prewrite_execution_window_ids": "none",
        })
    for field, expected in expected_values.items():
        if plan.field(field) != expected:
            _add_invalid_issue(
                plan_issues, field, f"Capillary policy plan requires {field}={expected}"
            )
    for issue in plan_issues:
        issues.append(RuntimeEnvelopeValidationIssue(
            code=issue.code,
            field=prefix + issue.field,
            message=issue.message,
        ))
