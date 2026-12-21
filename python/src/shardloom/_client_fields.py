# SPDX-License-Identifier: Apache-2.0
"""Typed report accessors shared by the public command and diagnostic views."""

from __future__ import annotations

import json
from typing import Any, Mapping, Sequence

from .errors import ShardLoomProtocolError
from .models import OutputEnvelope, _typed_payload_field_map


def _required_field(envelope: OutputEnvelope, key: str, *, allow_empty: bool = False) -> str:
    value = envelope.field(key)
    if value is None or (value == "" and not allow_empty):
        raise ShardLoomProtocolError(
            f"ShardLoom command {envelope.command!r} did not emit required field {key!r}"
        )
    return value


def _jsonl_object_rows(value: str, *, field_name: str) -> tuple[Mapping[str, Any], ...]:
    rows: list[Mapping[str, Any]] = []
    for line_number, line in enumerate(value.splitlines(), start=1):
        text = line.strip()
        if not text:
            continue
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ShardLoomProtocolError(
                f"ShardLoom field {field_name} contains invalid JSONL at line {line_number}"
            ) from exc
        if not isinstance(payload, Mapping):
            raise ShardLoomProtocolError(
                f"ShardLoom field {field_name} line {line_number} is not a JSON object"
            )
        rows.append(dict(payload))
    return tuple(rows)


def _csv_values(value: str | None) -> tuple[str, ...]:
    if value is None or value == "" or value == "none":
        return ()
    import csv

    row = next(csv.reader([value]), [])
    return tuple(part.strip() for part in row if part.strip())


ABSENT_REFERENCE_VALUES = {
    "none",
    "null",
    "not_requested",
    "not_applicable",
    "not_available",
    "not_applicable_inline_result",
}


def _csv_key_value_map(value: str | None) -> dict[str, str]:
    fields: dict[str, str] = {}
    for part in _csv_values(value):
        if "=" not in part:
            continue
        key, item_value = part.split("=", 1)
        fields[key] = item_value
    return fields


LOCAL_VORTEX_FALLBACK_ATTEMPTED_FIELDS = (
    "local_count_native_io_fallback_attempted",
    "execution_certificate_fallback_attempted",
    "filtered_count_local_execution_fallback_attempted",
    "filter_local_execution_fallback_attempted",
    "project_local_execution_fallback_attempted",
    "filter_project_local_execution_fallback_attempted",
    "local_primitive_native_io_fallback_attempted",
    "local_primitive_execution_certificate_fallback_attempted",
)

LOCAL_VORTEX_CERTIFIED_FIELDS = (
    "local_primitive_native_io_certified",
    "local_primitive_execution_certificate_correctness_passed",
)

NO_WRITE_FALSE_FIELDS = (
    "fallback_attempted",
    "fallback_execution_allowed",
    "filesystem_probe",
    "network_probe",
    "catalog_probe",
    "adapter_probe",
    "runtime_execution",
    "query_execution",
    "external_engine_execution",
    "external_effects_executed",
    "data_read",
    "data_materialized",
    "read_io",
    "write_io",
    "object_store_io",
    "output_data_written",
    "manifest_written",
    "manifest_file_written",
    "draft_file_written",
    "commit_marker_written",
    "manifest_finalized",
    "manifest_committed",
    "commit_performed",
    "upstream_vortex_write_called",
    "recovery_action_executed",
    "rollback_executed",
    "cleanup_performed",
    "write_execution_allowed",
    "commit_execution_allowed",
    "payload_write_allowed",
    "marker_write_allowed",
    "finalization_execution_allowed",
    "snapshot_manifest_metadata_read_allowed",
    "catalog_resolution_allowed",
    "table_metadata_read_allowed",
    "catalog_io_allowed",
    "object_store_io_allowed",
    "data_io_allowed",
    "write_io_allowed",
    "external_table_format_dependency_allowed",
    "credential_resolution_allowed",
    "metadata_cache_runtime_allowed",
    "metadata_integration_claim_allowed",
    "performance_claim_allowed",
    "superiority_claim_allowed",
    "best_default_claim_allowed",
)

REPORT_ONLY_EXECUTION_VALUES = frozenset(
    {
        "not_performed",
        "local_commit_recovery_planning_only",
        "marker_write_or_not_performed",
        "commit_marker_write_or_not_performed",
        "payload_write_or_not_performed",
        "native_count_payload_write_or_not_performed",
    }
)

BLOCKER_FIELDS = (
    "claim_blocked",
    "runtime_promotions_blocked",
    "metadata_integration_claim_allowed",
    "performance_claim_allowed",
    "superiority_claim_allowed",
    "best_default_claim_allowed",
)


def _all_bool_fields(envelope: OutputEnvelope, keys: Sequence[str]) -> bool:
    return all(envelope.field_bool(key, False) is True for key in keys)


def _any_bool_field(envelope: OutputEnvelope, keys: Sequence[str]) -> bool:
    return any(
        envelope.field_bool(key, False) is True
        for key in keys
        if envelope.field(key) is not None
    )


def _envelope_external_engine_invoked(envelope: OutputEnvelope) -> bool:
    typed_policy = _typed_payload_field_bool(envelope.policy, "external_engine_invoked", None)
    if typed_policy is not None:
        return typed_policy is True
    return envelope.field_bool("external_engine_invoked", False) is True


def _artifact_payload_field_map(artifact: Mapping[str, Any]) -> dict[str, str]:
    payload = artifact.get("payload")
    if not isinstance(payload, Mapping):
        return {}
    return _typed_payload_field_map(payload)


def _typed_payload_field_bool(
    payload: Mapping[str, Any],
    key: str,
    default: bool | None = None,
) -> bool | None:
    value = _typed_payload_field_map(payload).get(key)
    if value is None:
        return default
    return _string_bool_value(value, key)


def _string_bool_value(value: str, key: str) -> bool:
    normalized = value.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    raise ValueError(f"typed payload field {key!r} is not a boolean value: {value!r}")


def _envelope_preserves_no_write(envelope: OutputEnvelope) -> bool:
    if envelope.fallback.attempted or envelope.fallback.allowed:
        return False
    return all(
        envelope.field_bool(key, False) is False
        for key in NO_WRITE_FALSE_FIELDS
        if envelope.field(key) is not None
    )


def _envelope_is_report_only_or_planned(envelope: OutputEnvelope) -> bool:
    execution = envelope.field("execution")
    if execution is not None and execution not in REPORT_ONLY_EXECUTION_VALUES:
        return False
    plan_only = envelope.field("plan_only")
    if plan_only is not None and envelope.field_bool("plan_only") is not True:
        return False
    return True


def _envelope_reports_blocked_or_incomplete(envelope: OutputEnvelope) -> bool:
    if envelope.is_error or envelope.has_error_diagnostics:
        return True
    for key in BLOCKER_FIELDS:
        if envelope.field(key) is None:
            continue
        value = envelope.field_bool(key)
        if key.endswith("_allowed"):
            if value is False:
                return True
        elif value is True:
            return True
    status = envelope.field("claim_evidence_status") or envelope.field("claim_gate_status")
    return status in {"needs_evidence", "evidence_missing", "blocked"}
