# SPDX-License-Identifier: Apache-2.0
"""Reports for explicit object store and Foundry output operations."""

from __future__ import annotations

from typing import Mapping

from ._compat import dataclass
from ._context_reports import _split_csv
from .models import OutputEnvelope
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
