# SPDX-License-Identifier: Apache-2.0
"""Explicit object store and Foundry output operations and their reports."""

from __future__ import annotations

import json
import os
from pathlib import Path
from time import time_ns
from typing import Mapping, Sequence

from ._compat import dataclass
from ._context_reports import _split_csv
from .models import OutputEnvelope
from . import query as _query
from .execution_resources import ExecutionResources, resolve_resources
from .query import Result


@dataclass(frozen=True, slots=True)
class GeneratedObjectStoreOutputReport:
    """Typed view over generated rows staged into a local-emulator object-store write."""

    target_uri: str
    staging_path: str
    output_format: str
    provider_profile: str
    generated_report: Result
    object_store_report: OutputEnvelope
    object_store_recovery_report: OutputEnvelope | None = None

    @property
    def envelope(self) -> OutputEnvelope:
        """Return the final object-store write envelope."""

        return self.object_store_report

    @property
    def command(self) -> str:
        """Return the final object-store write command name."""

        return self.object_store_report.command

    @property
    def status(self) -> str:
        """Return the final object-store write status."""

        return self.object_store_report.status

    @property
    def generated_source_created(self) -> bool:
        """Whether the shared native writer committed the generated rows."""

        return self.generated_report.output_commit_status == "committed"

    @property
    def object_store_write_status(self) -> str | None:
        """Return the object-store write status field."""

        return self.object_store_report.field("object_store_write_status")

    @property
    def commit_protocol_status(self) -> str | None:
        """Return the object-store commit protocol status."""

        return self.object_store_report.field("commit_protocol_status")

    @property
    def rollback_status(self) -> str | None:
        """Return local-emulator rollback status when requested."""

        return self.object_store_report.field("rollback_status")

    @property
    def object_store_write_recovery_status(self) -> str | None:
        """Return the local-emulator write recovery status when replay was requested."""

        if self.object_store_recovery_report is None:
            return None
        return self.object_store_recovery_report.field("object_store_write_recovery_status")

    @property
    def recovery_replay_status(self) -> str | None:
        """Return the sidecar recovery replay status when present."""

        if self.object_store_recovery_report is None:
            return None
        return self.object_store_recovery_report.field("recovery_replay_status")

    @property
    def output_replay_verified(self) -> bool:
        """Whether committed local-emulator object output replay was verified."""

        return self.object_store_write_recovery_status == "recovered"

    @property
    def object_store_io(self) -> bool:
        """Whether the final route performed object-store IO."""

        return (
            self.object_store_report.field_bool("object_store_io", False) is True
            or (
                self.object_store_recovery_report is not None
                and self.object_store_recovery_report.field_bool(
                    "object_store_io",
                    False,
                )
                is True
            )
        )

    @property
    def object_store_read_io(self) -> bool:
        """Whether the route performed recovery read I/O."""

        return (
            self.object_store_recovery_report is not None
            and self.object_store_recovery_report.field_bool("object_store_read_io", False) is True
        )

    @property
    def object_store_write_io(self) -> bool:
        """Whether the final route performed object-store write IO."""

        return self.object_store_report.field_bool("object_store_write_io", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the route performed write IO."""

        return self.object_store_write_io

    @property
    def runtime_execution(self) -> bool:
        """Whether the scoped generated-output object-store route executed."""

        recovery_ok = (
            self.object_store_recovery_report is None
            or self.object_store_recovery_report.status == "success"
        )
        return self.generated_source_created and self.object_store_write_io and recovery_ok

    @property
    def fallback_attempted(self) -> bool:
        """Whether any route stage attempted fallback execution."""

        return (
            self.generated_report.fallback_attempted
            or self.object_store_report.fallback.attempted
            or self.object_store_report.field_bool("fallback_attempted", False) is True
            or (
                self.object_store_recovery_report is not None
                and (
                    self.object_store_recovery_report.fallback.attempted
                    or self.object_store_recovery_report.field_bool(
                        "fallback_attempted",
                        False,
                    )
                    is True
                )
            )
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether any route stage invoked an external engine."""

        return (
            self.generated_report.external_engine_invoked
            or self.object_store_report.field_bool("external_engine_invoked", False) is True
            or (
                self.object_store_recovery_report is not None
                and self.object_store_recovery_report.field_bool(
                    "external_engine_invoked",
                    False,
                )
                is True
            )
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the final object-store route claim-gate status."""

        return self.object_store_report.field("claim_gate_status")


@dataclass(frozen=True, slots=True)
class GeneratedPartitionedObjectStoreOutputReport:
    """Typed view over generated rows written to a partitioned local-emulator object-store path."""

    partition_root_uri: str
    partition_values: Mapping[str, str]
    partitioned_target_uri: str
    generated_object_store_report: GeneratedObjectStoreOutputReport
    partition_discovery_report: OutputEnvelope

    @property
    def envelope(self) -> OutputEnvelope:
        """Return the partition discovery envelope for the final proof step."""

        return self.partition_discovery_report

    @property
    def command(self) -> str:
        """Return the final proof command name."""

        return self.partition_discovery_report.command

    @property
    def status(self) -> str:
        """Return the final proof status."""

        return self.partition_discovery_report.status

    @property
    def generated_source_created(self) -> bool:
        """Whether generated-source staging evidence was emitted."""

        return self.generated_object_store_report.generated_source_created

    @property
    def object_store_write_status(self) -> str | None:
        """Return the object-store write status."""

        return self.generated_object_store_report.object_store_write_status

    @property
    def object_store_write_recovery_status(self) -> str | None:
        """Return the object-store write recovery status."""

        return self.generated_object_store_report.object_store_write_recovery_status

    @property
    def output_replay_verified(self) -> bool:
        """Whether committed object-store output replay was verified."""

        return self.generated_object_store_report.output_replay_verified

    @property
    def partition_discovery_status(self) -> str | None:
        """Return the partition discovery status."""

        return self.partition_discovery_report.field("partition_discovery_status")

    @property
    def discovered_partition_columns(self) -> tuple[str, ...]:
        """Return discovered partition columns from the local-emulator listing."""

        return _split_csv(self.partition_discovery_report.field("discovered_partition_columns"))

    @property
    def object_store_io(self) -> bool:
        """Whether any scoped local-emulator object-store I/O occurred."""

        return (
            self.generated_object_store_report.object_store_io
            or self.partition_discovery_report.field_bool("object_store_io", False) is True
        )

    @property
    def object_store_listing_io(self) -> bool:
        """Whether the partition discovery step listed local-emulator directories."""

        return self.partition_discovery_report.field_bool("object_store_listing_io", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the generated output route wrote local-emulator output."""

        return self.generated_object_store_report.write_io

    @property
    def runtime_execution(self) -> bool:
        """Whether the generated-output write and partition proof both executed."""

        return (
            self.generated_object_store_report.runtime_execution
            and self.partition_discovery_status == "succeeded"
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any route stage attempted fallback execution."""

        return (
            self.generated_object_store_report.fallback_attempted
            or self.partition_discovery_report.fallback.attempted
            or self.partition_discovery_report.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether any route stage invoked an external engine."""

        return (
            self.generated_object_store_report.external_engine_invoked
            or self.partition_discovery_report.field_bool("external_engine_invoked", False) is True
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the final partition discovery claim-gate status."""

        return self.partition_discovery_report.field("claim_gate_status")


@dataclass(frozen=True, slots=True)
class FoundryGeneratedOutputReport:
    """Typed view over the local Foundry-style generated-output dataset route."""

    output_ref: str
    result_dataset_path: str
    evidence_dataset_path: str
    generated_report: Result
    result_dataset_report: Mapping[str, object]
    evidence_dataset_report: Mapping[str, object]

    @property
    def envelope(self) -> OutputEnvelope:
        """Return the ShardLoom generated-source write envelope."""

        return self.generated_report.envelope

    @property
    def command(self) -> str:
        """Return the ShardLoom command used for generated rows."""

        return self.generated_report.envelope.command

    @property
    def status(self) -> str:
        """Return the generated-output status."""

        return self.generated_report.envelope.status

    @property
    def runtime_execution(self) -> bool:
        """Whether the local Foundry-style generated-output route executed."""

        return self.generated_report.envelope.status == "success"

    @property
    def generated_source_created(self) -> bool:
        """Whether the shared native writer committed the generated rows."""

        return self.generated_report.output_commit_status == "committed"

    @property
    def foundry_style_output_api_invoked(self) -> bool:
        """Whether the local Foundry-style output API boundary wrote datasets."""

        return (
            self.result_dataset_report.get("foundry_style_output_api_invoked") is True
            and self.evidence_dataset_report.get("foundry_style_output_api_invoked") is True
        )

    @property
    def foundry_runtime_invoked(self) -> bool:
        """Whether real Foundry runtime was invoked."""

        return False

    @property
    def foundry_output_api_invoked(self) -> bool:
        """Whether real Foundry output APIs were invoked."""

        return False

    @property
    def write_io(self) -> bool:
        """Whether the local Foundry-style route wrote output artifacts."""

        return self.foundry_style_output_api_invoked

    @property
    def fallback_attempted(self) -> bool:
        """Whether the route attempted fallback execution."""

        return self.generated_report.fallback_attempted

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the route invoked an external engine."""

        return self.generated_report.external_engine_invoked

    @property
    def claim_gate_status(self) -> str:
        """Return the generated-output claim-gate status."""

        if self.runtime_execution and self.foundry_style_output_api_invoked:
            return "not_claim_grade"
        return "not_claim_grade"


_OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS: tuple[Mapping[str, object], ...] = (
    {"value": 1},
)


class GeneratedOutputs:
    """Generated data targets on an explicit local context."""

    def generated_output_to_object_store(
        self,
        target_uri: str | os.PathLike[str],
        *,
        rows: Sequence[Mapping[str, object]] | None = None,
        staging_path: str | os.PathLike[str] | None = None,
        output_format: str = "jsonl",
        profile: str = "local-emulator",
        idempotency_key: str | None = None,
        allow_overwrite: bool = False,
        rollback_after_commit: bool = False,
        verify_recovery: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> GeneratedObjectStoreOutputReport | _query.UnsupportedWorkflowOperationReport:
        """Write generated rows through the scoped local-emulator object-store route."""

        target_ref = _require_non_empty_text("object-store target URI", target_uri)
        normalized_profile = _require_non_empty_text("object-store profile", profile)
        if _object_store_generated_output_requires_report_only(
            target_ref,
            normalized_profile,
        ):
            return self._source_free_unsupported(
                "object-store-generated-output",
                "object_store_generated_output",
                target_ref,
                check=check,
            )

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        normalized_format = _normalize_generated_object_store_output_format(output_format)
        staging_ref = (
            _require_non_empty_text("object-store generated-output staging path", staging_path)
            if staging_path is not None
            else _generated_object_store_staging_path(target_ref, normalized_format)
        )
        generated_rows = (
            _OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS if rows is None else rows
        )
        generated_report = _query.from_rows(
            generated_rows,
            client=self.client,
            resources=allocation,
        ).write(
            staging_ref,
            output_format=normalized_format,
            allow_overwrite=True,
            check=check,
        )
        object_store_report = self.client.object_store_write_smoke(
            generated_report.output_path,
            target_ref,
            profile=normalized_profile,
            idempotency_key=idempotency_key,
            allow_overwrite=allow_overwrite,
            rollback_after_commit=rollback_after_commit,
            resources=allocation,
            check=check,
        )
        object_store_recovery_report = None
        if (
            verify_recovery
            and object_store_report.status == "success"
            and object_store_report.field("object_store_write_status") == "committed"
        ):
            object_store_recovery_report = self.client.object_store_write_recovery_smoke(
                target_ref,
                profile=normalized_profile,
                idempotency_key=idempotency_key,
                resources=allocation,
                check=check,
            )
        return GeneratedObjectStoreOutputReport(
            target_uri=target_ref,
            staging_path=generated_report.output_path,
            output_format=normalized_format,
            provider_profile=normalized_profile,
            generated_report=generated_report,
            object_store_report=object_store_report,
            object_store_recovery_report=object_store_recovery_report,
        )

    def generated_output_to_partitioned_object_store(
        self,
        partition_root_uri: str | os.PathLike[str],
        *,
        partition_values: Mapping[str, object],
        rows: Sequence[Mapping[str, object]] | None = None,
        staging_path: str | os.PathLike[str] | None = None,
        output_format: str = "jsonl",
        profile: str = "local-emulator",
        output_file_name: str | os.PathLike[str] | None = None,
        idempotency_key: str | None = None,
        allow_overwrite: bool = False,
        rollback_after_commit: bool = False,
        verify_recovery: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> GeneratedPartitionedObjectStoreOutputReport | _query.UnsupportedWorkflowOperationReport:
        """Write generated rows into a local-emulator partition path and verify discovery."""

        root_ref = _require_non_empty_text(
            "partitioned object-store generated-output root URI",
            partition_root_uri,
        )
        normalized_profile = _require_non_empty_text("object-store profile", profile)
        if _object_store_generated_output_requires_report_only(root_ref, normalized_profile):
            return self._source_free_unsupported(
                "object-store-generated-output",
                "object_store_generated_output",
                root_ref,
                check=check,
            )

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        normalized_format = _normalize_generated_object_store_output_format(output_format)
        partition_segments = _normalize_generated_output_partition_segments(partition_values)
        file_name = _generated_partition_output_file_name(output_file_name, normalized_format)
        target_ref = str(Path(root_ref).joinpath(*partition_segments, file_name))
        generated_object_store_report = self.generated_output_to_object_store(
            target_ref,
            rows=rows,
            staging_path=staging_path,
            output_format=normalized_format,
            profile=normalized_profile,
            idempotency_key=idempotency_key,
            allow_overwrite=allow_overwrite,
            rollback_after_commit=rollback_after_commit,
            verify_recovery=verify_recovery,
            resources=allocation,
            check=check,
        )
        if isinstance(generated_object_store_report, _query.UnsupportedWorkflowOperationReport):
            return generated_object_store_report

        partition_discovery_report = self.object_store_partition_discovery_smoke(
            root_ref,
            profile=normalized_profile,
            partition_columns=tuple(
                segment.split("=", 1)[0] for segment in partition_segments
            ),
            resources=allocation,
            check=check,
        )
        return GeneratedPartitionedObjectStoreOutputReport(
            partition_root_uri=root_ref,
            partition_values={
                key: value
                for key, value in (
                    segment.split("=", 1) for segment in partition_segments
                )
            },
            partitioned_target_uri=target_ref,
            generated_object_store_report=generated_object_store_report,
            partition_discovery_report=partition_discovery_report,
        )

    def foundry_generated_output(
        self,
        output_ref: str | os.PathLike[str],
        *,
        rows: Sequence[Mapping[str, object]] | None = None,
        evidence_ref: str | os.PathLike[str] | None = None,
        allow_overwrite: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = False,
    ) -> FoundryGeneratedOutputReport | _query.UnsupportedWorkflowOperationReport:
        """Write generated rows through the local Foundry-style dataset proof route."""

        result_ref = _require_non_empty_text("Foundry output reference", output_ref)
        if _foundry_generated_output_requires_report_only(result_ref):
            return self._source_free_unsupported(
                "foundry-generated-output",
                "foundry_generated_output",
                result_ref,
                check=check,
            )

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        result_dataset = Path(result_ref)
        evidence_dataset = (
            Path(_require_non_empty_text("Foundry evidence dataset reference", evidence_ref))
            if evidence_ref is not None
            else _default_foundry_evidence_dataset_path(result_dataset)
        )
        generated_rows = _OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS if rows is None else rows
        result_part = result_dataset / "part-00000.jsonl"
        generated_report = _query.from_rows(
            generated_rows,
            client=self.client,
            resources=allocation,
        ).write(
            result_part,
            output_format="jsonl",
            allow_overwrite=allow_overwrite,
            check=check,
        )
        if (not isinstance(generated_report, Result)
                or generated_report.status != "success"
                or generated_report.rows_written is None):
            raise ValueError("generated result sink did not report a successful native write")
        result_dataset_report = _write_foundry_style_dataset_metadata(
            result_dataset,
            result_part,
            dataset_role="result_dataset",
            row_count=generated_report.rows_written,
            content_digest=generated_report.output_sha256,
            metadata={
                "source_kind": "memory_rows",
                "output_commit_status": generated_report.output_commit_status,
                "output_native_io_certificate_status": (
                    generated_report.native_io_certificate_status
                ),
            },
        )
        evidence_dataset_report = _write_foundry_style_dataset(
            evidence_dataset,
            (
                {
                    "proof_step": "generated_output",
                    "command": generated_report.envelope.command,
                    "status": generated_report.envelope.status,
                    "fields": generated_report.envelope.field_map,
                    "evidence_summary": generated_report.evidence_summary.as_dict(),
                    "claim_summary": generated_report.claim_summary.as_dict(),
                },
            ),
            dataset_role="evidence_dataset",
            metadata={
                "result_dataset_ref": str(result_dataset),
                "output_commit_status": generated_report.output_commit_status,
                "output_native_io_certificate_status": (
                    generated_report.native_io_certificate_status
                ),
            },
        )
        return FoundryGeneratedOutputReport(
            output_ref=result_ref,
            result_dataset_path=str(result_dataset),
            evidence_dataset_path=str(evidence_dataset),
            generated_report=generated_report,
            result_dataset_report=result_dataset_report,
            evidence_dataset_report=evidence_dataset_report,
        )


def _require_non_empty_text(label: str, value: object) -> str:
    text = str(value).strip()
    if not text:
        raise ValueError(f"{label} must not be empty")
    return text


def _object_store_generated_output_requires_report_only(
    target_ref: str,
    profile: str,
) -> bool:
    if profile != "local-emulator":
        return True
    _scheme, separator, _rest = target_ref.partition("://")
    return bool(separator)


def _normalize_generated_object_store_output_format(output_format: str) -> str:
    normalized = output_format.strip().lower()
    aliases = {
        "json-array": "json",
        "json-lines": "jsonl",
        "ndjson": "jsonl",
        "inline-jsonl": "jsonl",
        "arrow": "arrow-ipc",
        "arrow_ipc": "arrow-ipc",
        "ipc": "arrow-ipc",
        "feather": "arrow-ipc",
        "vtx": "vortex",
    }
    normalized = aliases.get(normalized, normalized)
    if normalized in {"json", "jsonl", "csv", "parquet", "arrow-ipc", "avro", "orc", "vortex"}:
        return normalized
    raise ValueError(
        "object-store generated output currently supports JSON arrays, JSONL, CSV, and "
        "feature-gated Parquet/Arrow IPC/Avro/ORC/Vortex staging formats"
    )


def _generated_object_store_staging_path(target_ref: str, output_format: str) -> str:
    from hashlib import sha256

    target_path = Path(target_ref)
    parent = target_path.parent
    staging_parent = (
        parent / ".shardloom-generated-output-staging"
        if str(parent) not in {"", "."}
        else Path(".shardloom-generated-output-staging")
    )
    target_name = target_path.name or "generated-output"
    digest = sha256(f"{target_ref}|{output_format}".encode("utf-8")).hexdigest()[:16]
    extension = {
        "json": "json",
        "jsonl": "jsonl",
        "csv": "csv",
        "parquet": "parquet",
        "arrow-ipc": "arrow",
        "avro": "avro",
        "orc": "orc",
        "vortex": "vortex",
    }[output_format]
    return str(staging_parent / f"{target_name}.{digest}.{extension}")


def _normalize_generated_output_partition_segments(
    partition_values: Mapping[str, object],
) -> tuple[str, ...]:
    if not partition_values:
        raise ValueError("partition_values must include at least one key=value partition")
    segments: list[str] = []
    for key, value in partition_values.items():
        normalized_key = _require_safe_partition_path_part("partition key", key)
        normalized_value = _require_safe_partition_path_part("partition value", value)
        if "=" in normalized_key:
            raise ValueError("partition key must not contain '='")
        segments.append(f"{normalized_key}={normalized_value}")
    return tuple(segments)


def _require_safe_partition_path_part(label: str, value: object) -> str:
    text = _require_non_empty_text(label, value)
    if any(separator in text for separator in ("/", "\\")):
        raise ValueError(f"{label} must not contain path separators")
    return text


def _generated_partition_output_file_name(
    output_file_name: str | os.PathLike[str] | None,
    output_format: str,
) -> str:
    if output_file_name is not None:
        return _require_safe_partition_path_part("partition output file name", output_file_name)
    extension = {
        "json": "json",
        "jsonl": "jsonl",
        "csv": "csv",
        "parquet": "parquet",
        "arrow-ipc": "arrow",
        "avro": "avro",
        "orc": "orc",
        "vortex": "vortex",
    }[output_format]
    return f"part-00000.{extension}"


def _foundry_generated_output_requires_report_only(output_ref: str) -> bool:
    _scheme, separator, _rest = output_ref.partition("://")
    return bool(separator)


def _default_foundry_evidence_dataset_path(result_dataset: Path) -> Path:
    if result_dataset.name == "result-dataset":
        return result_dataset.parent / "evidence-dataset"
    return result_dataset.parent / f"{result_dataset.name}-evidence"


def _write_foundry_style_dataset_metadata(
    dataset_path: Path,
    part_path: Path,
    *,
    dataset_role: str,
    row_count: int,
    content_digest: str | None,
    metadata: Mapping[str, object],
) -> Mapping[str, object]:
    dataset_path.mkdir(parents=True, exist_ok=True)
    report: dict[str, object] = {
        "schema_version": "shardloom.python.foundry_style_dataset_output.v1",
        "dataset_role": dataset_role,
        "dataset_api": "local_foundry_style_output_dataset_api",
        "dataset_path": str(dataset_path),
        "part_path": str(part_path),
        "row_count": row_count,
        "content_digest": content_digest,
        "foundry_runtime_invoked": False,
        "foundry_compute_invoked": False,
        "foundry_spark_invoked": False,
        "foundry_output_api_invoked": False,
        "foundry_style_output_api_invoked": True,
        "direct_s3_write_invoked": False,
        "object_store_write_invoked": False,
        "fallback_attempted": False,
        "external_engine_invoked": False,
        "claim_gate_status": "not_claim_grade",
        "metadata": dict(metadata),
    }
    _write_text_workspace_safe(
        dataset_path / "_dataset_metadata.json",
        json.dumps(report, indent=2, sort_keys=True) + "\n",
    )
    return report


def _write_foundry_style_dataset(
    dataset_path: Path,
    rows: Sequence[Mapping[str, object]],
    *,
    dataset_role: str,
    metadata: Mapping[str, object],
) -> Mapping[str, object]:
    from hashlib import sha256

    dataset_path.mkdir(parents=True, exist_ok=True)
    part_path = dataset_path / "part-00000.jsonl"
    normalized_rows = [dict(row) for row in rows]
    part_text = "".join(
        json.dumps(row, sort_keys=True) + "\n" for row in normalized_rows
    )
    _write_text_workspace_safe(part_path, part_text)
    digest = "sha256:" + sha256(part_text.encode("utf-8")).hexdigest()
    return _write_foundry_style_dataset_metadata(
        dataset_path,
        part_path,
        dataset_role=dataset_role,
        row_count=len(normalized_rows),
        content_digest=digest,
        metadata=metadata,
    )


def _write_text_workspace_safe(
    path: Path,
    content: str,
    *,
    allow_overwrite: bool = True,
) -> None:
    _reject_workspace_unsafe_path(path)
    if not allow_overwrite and (path.exists() or path.is_symlink()):
        raise FileExistsError(f"workspace-safe output target already exists: {path}")
    _ensure_workspace_safe_directory(path.parent)
    _reject_workspace_unsafe_path(path)
    staging_path = path.with_name(
        f".{path.name}.shardloom-tmp-{os.getpid()}-{time_ns()}"
    )
    _reject_workspace_unsafe_path(staging_path)
    try:
        fd = os.open(
            staging_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o666,
        )
        with os.fdopen(fd, "w", encoding="utf-8") as staged:
            staged.write(content)
            staged.flush()
            os.fsync(staged.fileno())
        _reject_workspace_unsafe_path(path)
        if not allow_overwrite and (path.exists() or path.is_symlink()):
            raise FileExistsError(f"workspace-safe output target already exists: {path}")
        os.replace(staging_path, path)
    except Exception:
        try:
            staging_path.unlink()
        except FileNotFoundError:
            pass
        raise


def _ensure_workspace_safe_directory(path: Path) -> None:
    _reject_workspace_unsafe_path(path)
    path.mkdir(parents=True, exist_ok=True)
    _reject_workspace_unsafe_path(path)
    if not path.is_dir():
        raise NotADirectoryError(f"workspace-safe output parent is not a directory: {path}")


def _reject_workspace_unsafe_path(path: Path) -> None:
    if ".." in path.parts:
        raise ValueError(f"workspace-safe output path must not contain '..': {path}")
    absolute = path if path.is_absolute() else Path.cwd() / path
    for candidate in (absolute, *absolute.parents):
        if candidate.is_symlink():
            raise ValueError(
                f"workspace-safe output path crosses symlink component: {candidate}"
            )
        if candidate.exists():
            break
    if path.exists() and not path.is_dir():
        stat_result = path.stat()
        if getattr(stat_result, "st_nlink", 1) > 1:
            raise ValueError(
                f"workspace-safe output target has multiple hardlinks: {path}"
            )
