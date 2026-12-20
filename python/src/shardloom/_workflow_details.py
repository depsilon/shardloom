# SPDX-License-Identifier: Apache-2.0
"""Optional views over the existing public result and workflow envelopes.

These accessors only interpret existing evidence. They never open inputs,
execute a plan or request values from a retained native result.
"""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from . import models as _models
from ._client_fields import _csv_values, _envelope_external_engine_invoked, _required_field
from ._result_schema import python_rows, schema_fields
from .client import _jsonl_object_rows
from .errors import ShardLoomProtocolError
from .models import OutputEnvelope


def _first_string_field(envelope: OutputEnvelope, keys: Sequence[str]) -> str | None:
    for key in keys:
        value = envelope.field(key)
        if value is None:
            continue
        normalized = value.strip()
        if not normalized or normalized.lower() in {"none", "unknown"}:
            continue
        return normalized
    return None


def _first_int_field(envelope: OutputEnvelope, keys: Sequence[str]) -> int | None:
    for key in keys:
        value = envelope.field(key)
        if value is None:
            continue
        normalized = value.strip().lower()
        if not normalized or normalized in {"none", "unknown"}:
            continue
        try:
            return int(normalized)
        except ValueError:
            continue
    return None


def _any_true_field(envelope: OutputEnvelope, keys: Sequence[str]) -> bool:
    for key in keys:
        value = envelope.field(key)
        if value is not None and value.strip().lower() == "true":
            return True
    return False


class ResultDetails:
    __slots__ = ()
    envelope: OutputEnvelope

    @property
    def observations(self) -> Mapping[str, Mapping[str, Any]]:
        """Complete typed metrics from this action, without another input pass.

        Failed or cancelled actions expose no complete observations. A write
        exposes them only after publication; use its receipt for output status.
        """
        if self.envelope.status != "success" or not self.envelope.field_bool(
            "relational_observation_data_completed", False
        ):
            return {}
        count = self.envelope.field_int("relational_observation_count", 0)
        observations = {}
        for index in range(count):
            prefix = f"relational_observation_{index}"
            name = _required_field(self.envelope, prefix + "_name")
            schema = schema_fields(_required_field(self.envelope, prefix + "_schema_json"), "vortex.dtype.serde.v1")
            rows = _jsonl_object_rows(_required_field(self.envelope, prefix + "_result_jsonl"), field_name=prefix)
            if len(rows) != 1 or name in observations:
                raise ShardLoomProtocolError("observations require unique names and one completed metric row")
            observations[name] = tuple(python_rows(rows, schema))[0]
        return observations

    @property
    def output_path(self) -> str | None:
        """Return the primary artifact path reported by the native sink."""

        return self.envelope.field("native_vortex_result_export_path")

    @property
    def output_format(self) -> str | None:
        return self.envelope.field("native_vortex_result_export_format")

    @property
    def rows_written(self) -> int | None:
        return self.envelope.field_int("native_vortex_result_export_rows_written")

    @property
    def output_row_count(self) -> int | None:
        """Return the engine's complete output count when it was reported."""

        return _first_int_field(self.envelope, (
            "output_row_count", "native_vortex_result_export_rows_written",
            "rows_projected", "local_primitive_rows_selected",
        ))

    @property
    def output_sha256(self) -> str | None:
        """Return the native writer's digest when that writer reports one."""

        return self.envelope.field("native_vortex_array_sink_output_sha256")

    @property
    def output_commit_status(self) -> str | None:
        """Report completion only when every declared sink was committed."""

        committed = self.envelope.field_bool("native_vortex_result_export_all_targets_committed")
        if committed is None:
            return None
        return "committed" if committed else "not_committed"

    @property
    def native_io_certificate_status(self) -> str | None:
        return self.envelope.field("local_primitive_native_io_certificate_status")

    @property
    def output_replay_verified(self) -> bool:
        """A recorded row count or successful commit does not establish replay."""

        return self.envelope.field_bool("native_vortex_result_export_replay_verified", False) is True

    @property
    def command(self) -> str:
        """Return the CLI command used for the admitted Vortex primitive."""

        return self.envelope.field("public_workflow_resolved_internal_command") or self.envelope.command

    @property
    def status(self) -> str:
        """Return the CLI command status."""

        return self.envelope.status

    @property
    def mode(self) -> str | None:
        """Return the reported Vortex primitive mode."""

        return self.envelope.field("mode")

    @property
    def primitive(self) -> str | None:
        """Return the reported Vortex primitive name."""

        return self.envelope.field("primitive")

    @property
    def execution(self) -> str | None:
        """Return the reported execution path label."""

        return self.envelope.field("execution")

    @property
    def result_known(self) -> bool:
        """Whether the primitive emitted a known result cardinality."""

        return self.envelope.field_bool("result_known", False) is True or _any_true_field(
            self.envelope,
            (
                "filtered_count_local_execution_result_known",
                "project_local_execution_result_known",
                "filter_project_local_execution_result_known",
                "filter_local_execution_result_known",
            ),
        )

    @property
    def rows_scanned(self) -> int | None:
        """Return the reported local Vortex rows scanned, when present."""

        return _first_int_field(
            self.envelope,
            (
                "local_primitive_rows_scanned",
                "filtered_count_local_execution_rows_scanned",
                "filter_local_execution_rows_scanned",
                "project_local_execution_rows_scanned",
                "filter_project_local_execution_rows_scanned",
            ),
        )

    @property
    def rows_selected(self) -> int | None:
        """Return the reported selected row count, when present."""

        return _first_int_field(
            self.envelope,
            (
                "rows_selected",
                "local_primitive_rows_selected",
                "filtered_count_local_execution_rows_selected",
                "filter_local_execution_rows_selected",
                "filter_project_local_execution_rows_selected",
            ),
        )

    @property
    def rows_projected(self) -> int | None:
        """Return the reported projected row count, when present."""

        return _first_int_field(
            self.envelope,
            (
                "rows_projected",
                "project_local_execution_rows_projected",
                "filter_project_local_execution_rows_projected",
            ),
        )

    @property
    def projected_columns(self) -> tuple[str, ...]:
        """Return projected columns reported by the primitive."""

        value = _first_string_field(
            self.envelope,
            (
                "local_primitive_projected_columns",
                "project_local_execution_projected_columns",
                "filter_project_local_execution_projected_columns",
                "columns",
            ),
        )
        if not value:
            return ()
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def fallback_attempted(self) -> bool:
        """Whether this primitive path attempted fallback execution."""

        if self.envelope.fallback.attempted:
            return True
        return _any_true_field(
            self.envelope,
            (
                "fallback_attempted",
                "local_primitive_native_io_fallback_attempted",
                "local_primitive_execution_certificate_fallback_attempted",
                "filtered_count_local_execution_fallback_attempted",
                "filter_local_execution_fallback_attempted",
                "project_local_execution_fallback_attempted",
                "filter_project_local_execution_fallback_attempted",
            ),
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether this primitive path invoked an external execution engine."""

        return self.envelope.field_bool("external_engine_invoked", False) is True

    @property
    def runtime_execution(self) -> bool:
        """Whether the report represents actual local Vortex runtime execution."""

        return _any_true_field(
            self.envelope,
            (
                "runtime_execution",
                "local_primitive_report_present",
                "filtered_count_local_execution_result_known",
                "project_local_execution_result_known",
                "filter_project_local_execution_result_known",
                "filter_local_execution_result_known",
            ),
        )

    @property
    def data_read(self) -> bool:
        """Whether the primitive read Vortex data."""

        return _any_true_field(
            self.envelope,
            (
                "data_read",
                "data_io_performed",
                "filtered_count_local_execution_data_read",
                "filter_local_execution_data_read",
                "project_local_execution_data_read",
                "filter_project_local_execution_data_read",
            ),
        )

    @property
    def data_decoded(self) -> bool:
        """Whether the primitive reported decoded-data work."""

        return self.envelope.field_bool("data_decoded", False) is True

    @property
    def data_materialized(self) -> bool:
        """Whether the primitive reported materialized-data work."""

        return self.envelope.field_bool("data_materialized", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the primitive wrote data."""

        return self.output_io_performed or self.envelope.field_bool("write_io", False) is True

    @property
    def output_io_performed(self) -> bool:
        """Whether the primitive/export report wrote a local output artifact."""

        return self.envelope.field_bool("output_io_performed", False) is True

    @property
    def claim_gate_status(self) -> str | None:
        """Return the most specific claim gate status reported by the primitive."""

        return _first_string_field(
            self.envelope,
            (
                "filter_project_local_execution_claim_gate_status",
                "filter_local_execution_claim_gate_status",
                "project_local_execution_claim_gate_status",
                "why_claim_gate_status",
                "claim_gate_status",
            ),
        )

    @property
    def evidence_summary(self) -> _models.EvidenceSummary:
        """Return compact evidence from the backing Vortex primitive."""

        return self.envelope.evidence_summary

    @property
    def activation_summary(self) -> _models.RuntimeActivationSummary:
        """Return compact runtime activation evidence for this Vortex workflow."""

        return self.envelope.activation_summary

    @property
    def claim_summary(self) -> _models.ClaimSummary:
        """Return compact claim posture from the backing Vortex primitive."""

        return self.envelope.claim_summary

    @property
    def vortex_ingest_performed(self) -> bool:
        """Whether this execution used the source-preparation path.

        Inspect the preparation details to distinguish newly loaded data from
        reused data; this flag alone does not establish a fresh import.
        """

        return self.envelope.field_bool(
            "public_workflow_preparation_vortex_ingest_performed", False
        ) is True

    @property
    def prepared_vortex_path(self) -> str | None:
        """Return the Vortex file path for prepared source data, when present."""

        return self.envelope.field("public_workflow_local_source_prepared_vortex_path")

    @property
    def source_state_id(self) -> str | None:
        """Return the prepared input SourceState id, when the preparation reported one."""

        return self._preparation_field("source_state_id")

    @property
    def source_state_digest(self) -> str | None:
        """Return the prepared input SourceState digest, when available."""

        return self._preparation_field("source_state_digest")

    @property
    def source_state_contract_schema_version(self) -> str | None:
        """Return the prepared input SourceState contract version, when available."""

        return self._preparation_field("source_state_contract_schema_version")

    @property
    def source_state_read_plan(self) -> str | None:
        """Return the prepared input SourceState read plan, when available."""

        return self._preparation_field("source_state_read_plan")

    @property
    def source_state_projection_pushdown_status(self) -> str | None:
        """Return the prepared input SourceState projection status, when available."""

        return self._preparation_field("source_state_projection_pushdown_status")

    def _preparation_field(self, key: str) -> str | None:
        return self.envelope.field(f"public_workflow_preparation_{key}") or self.envelope.field(key)

    @property
    def parquet_parallel_workers(self) -> int | None:
        """Return bounded worker-pool lanes admitted for Parquet demand, when present."""

        return self.envelope.field_int("native_input_parquet_parallel_workers")

    @property
    def parquet_parallel_range_tasks(self) -> int | None:
        """Return row-group range tasks executed concurrently for Parquet demand, when present."""

        return self.envelope.field_int("native_input_parquet_parallel_range_tasks")

    @property
    def parquet_persistent_aggregate_states(self) -> int | None:
        """Return worker-local persistent aggregate states merged for Parquet demand, when present."""

        return self.envelope.field_int("native_input_parquet_persistent_aggregate_states")

    @property
    def parquet_aggregate_partial_groups_emitted(self) -> int | None:
        """Return worker partial groups emitted before range-order merging, when present."""

        return self.envelope.field_int("native_input_parquet_aggregate_partial_groups_emitted")

    @property
    def parquet_aggregate_partial_groups_merged(self) -> int | None:
        """Return worker partial groups processed during range-order merging, when present."""

        return self.envelope.field_int("native_input_parquet_aggregate_partial_groups_merged")

    @property
    def parquet_aggregate_final_groups(self) -> int | None:
        """Return final groups produced after ordered partial-state merge, when present."""

        return self.envelope.field_int("native_input_parquet_aggregate_final_groups")

    @property
    def parquet_key_filter_rows_decoded(self) -> int | None:
        """Return Stage-1 key/filter rows decoded for early runtime filtering, when present."""

        return self.envelope.field_int("native_input_parquet_key_filter_rows_decoded")

    @property
    def parquet_key_filter_rows_selected(self) -> int | None:
        """Return Stage-1 key/filter surviving rows passed to Stage-2 payload decode, when present."""

        return self.envelope.field_int("native_input_parquet_key_filter_rows_selected")

    @property
    def parquet_payload_rows_decoded(self) -> int | None:
        """Return Stage-2 payload rows decoded after early key filtering, when present."""

        return self.envelope.field_int("native_input_parquet_payload_rows_decoded")

    @property
    def parquet_payload_skipped_row_groups(self) -> int | None:
        """Return row groups whose payload chunks were skipped completely due to zero Stage-1 survivors."""

        return self.envelope.field_int("native_input_parquet_payload_skipped_row_groups")

    @property
    def source_workers(self) -> int | None:
        """Return native scan/source worker lanes admitted across all sources, when present."""

        return self.envelope.field_int("native_relational_source_workers")

    @property
    def operator_workers(self) -> int | None:
        """Return native operator worker lanes admitted across parallel operators, when present."""

        return self.envelope.field_int("native_relational_operator_workers")


class ExecutionDetails:
    __slots__ = ()
    envelope: OutputEnvelope

    @property
    def schema_version(self) -> str:
        """Return the public workflow facade schema version."""

        return _required_field(self.envelope, "public_workflow_facade_schema_version")

    @property
    def facade_command(self) -> str:
        """Return the high-level facade command that emitted the envelope."""

        return _required_field(self.envelope, "public_workflow_facade_command")

    @property
    def route_attached(self) -> bool:
        """Whether a public route envelope was attached to this execution."""

        return self.envelope.field_bool("public_workflow_route_attached", False) is True

    @property
    def route_id(self) -> str:
        """Return the public route identifier attached to execution."""

        return _required_field(self.envelope, "public_workflow_route_id")

    @property
    def route_status(self) -> str:
        """Return the attached route admission status."""

        return _required_field(self.envelope, "public_workflow_route_status")

    @property
    def resolved_internal_command(self) -> str:
        """Return the internal command selected by the route."""

        return _required_field(self.envelope, "public_workflow_resolved_internal_command")

    @property
    def vortex_normalization_point(self) -> str:
        """Return the attached Vortex normalization boundary."""

        return _required_field(self.envelope, "public_workflow_vortex_normalization_point")

    @property
    def execution_mode(self) -> str:
        """Return the attached execution mode."""

        return _required_field(self.envelope, "public_workflow_execution_mode")

    @property
    def runtime_execution(self) -> bool:
        """Whether the emitted envelope reports runtime execution."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def preparation_included(self) -> bool:
        """Whether route preparation is part of this facade request."""

        return (
            self.envelope.field_bool("public_workflow_preparation_included", False)
            is True
        )

    @property
    def fanout_output_count(self) -> int:
        """Return the number of fanout outputs declared on the public workflow."""

        return self.envelope.field_int("public_workflow_fanout_output_count", 0) or 0

    @property
    def fanout_outputs(self) -> tuple[str, ...]:
        """Return declared public workflow fanout targets as ``format=path`` entries."""

        value = self.envelope.field("public_workflow_fanout_outputs")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_primitive(self) -> str | None:
        """Return the declared public native Vortex primitive payload."""

        value = self.envelope.field("public_workflow_vortex_primitive")
        return None if value in {None, "", "none"} else value

    @property
    def vortex_predicate(self) -> str | None:
        """Return the declared public native Vortex predicate payload."""

        value = self.envelope.field("public_workflow_vortex_predicate")
        return None if value in {None, "", "none"} else value

    @property
    def vortex_columns(self) -> tuple[str, ...]:
        """Return declared public native Vortex projection columns."""

        value = self.envelope.field("public_workflow_vortex_columns")
        return () if value in {None, "", "none"} else _csv_values(value)

    @property
    def fallback_attempted(self) -> bool:
        """Whether fallback execution was attempted."""

        return self.envelope.field_bool("fallback_attempted", False) is True

    @property
    def external_engine_invoked(self) -> bool:
        """Whether an external engine was invoked."""

        return _envelope_external_engine_invoked(self.envelope)

    @property
    def public_workflow_fallback_attempted(self) -> bool:
        """Whether the attached public route reports fallback attempted."""

        return (
            self.envelope.field_bool("public_workflow_fallback_attempted", False)
            is True
        )

    @property
    def public_workflow_external_engine_invoked(self) -> bool:
        """Whether the attached public route reports external engine invocation."""

        return (
            self.envelope.field_bool("public_workflow_external_engine_invoked", False)
            is True
        )

    @property
    def blocker_id(self) -> str | None:
        """Return the attached route blocker ID when blocked."""

        value = self.envelope.field("public_workflow_blocker_id")
        if value in {None, "", "none"}:
            return None
        return value

    @property
    def activation_summary(self) -> _models.RuntimeActivationSummary:
        """Return compact runtime activation evidence for this public workflow."""

        return self.envelope.activation_summary

    def as_dict(self) -> dict[str, Any]:
        """Return a compact dictionary for notebooks and simple integrations."""

        return {
            "schema_version": self.schema_version,
            "facade_command": self.facade_command,
            "route_attached": self.route_attached,
            "route_id": self.route_id,
            "route_status": self.route_status,
            "resolved_internal_command": self.resolved_internal_command,
            "vortex_normalization_point": self.vortex_normalization_point,
            "execution_mode": self.execution_mode,
            "runtime_execution": self.runtime_execution,
            "preparation_included": self.preparation_included,
            "fanout_output_count": self.fanout_output_count,
            "fanout_outputs": self.fanout_outputs,
            "vortex_primitive": self.vortex_primitive,
            "vortex_predicate": self.vortex_predicate,
            "vortex_columns": self.vortex_columns,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "public_workflow_fallback_attempted": self.public_workflow_fallback_attempted,
            "public_workflow_external_engine_invoked": (
                self.public_workflow_external_engine_invoked
            ),
            "blocker_id": self.blocker_id,
            "activation_summary": self.activation_summary.as_dict(),
        }
