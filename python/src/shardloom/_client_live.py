# SPDX-License-Identifier: Apache-2.0
"""Live, hybrid and distributed fixture reports."""

from __future__ import annotations

from ._client_fields import (
    _csv_values,
    _envelope_external_engine_invoked,
)
from ._compat import dataclass
from .models import OutputEnvelope


@dataclass(frozen=True, slots=True)
class LiveChangeContractPlan:
    """Typed convenience view over the CG-22 live change contract."""

    envelope: OutputEnvelope

    @property
    def change_record_fields(self) -> tuple[str, ...]:
        """Return required `ChangeRecord` field names in contract order."""

        value = self.envelope.field("change_record_field_order", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def operations(self) -> tuple[str, ...]:
        """Return supported fixture change operations."""

        value = self.envelope.field("change_operation_vocabulary", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def fixture_operators(self) -> tuple[str, ...]:
        """Return supported in-memory live fixture operators."""

        value = self.envelope.field("fixture_operator_vocabulary", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def fallback_attempted(self) -> bool:
        """Whether the contract plan reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def runtime_execution(self) -> bool:
        """Whether the contract plan executed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True


@dataclass(frozen=True, slots=True)
class LiveFixtureRunReport:
    """Typed convenience view over the CG-22 in-memory live fixture run."""

    envelope: OutputEnvelope

    @property
    def operator(self) -> str | None:
        """Return the executed fixture operator."""

        return self.envelope.field("fixture_operator")

    @property
    def input_change_record_count(self) -> int:
        """Return the number of deterministic fixture change records."""

        return self.envelope.field_int("input_change_record_count", 0) or 0

    @property
    def active_state_key_count(self) -> int:
        """Return the active state key count after applying changes."""

        return self.envelope.field_int("active_state_key_count", 0) or 0

    @property
    def output_row_count(self) -> int:
        """Return the emitted fixture output row count."""

        return self.envelope.field_int("output_row_count", 0) or 0

    @property
    def output_rows(self) -> tuple[str, ...]:
        """Return deterministic output rows from the fixture report."""

        value = self.envelope.field("output_rows", "") or ""
        if value == "none":
            return ()
        return tuple(part.strip() for part in value.split("|") if part.strip())

    @property
    def all_certified(self) -> bool:
        """Whether live, execution, and Native I/O certificates are all certified."""

        return all(
            self.envelope.field(key) == "certified"
            for key in (
                "freshness_certificate_status",
                "state_certificate_status",
                "continuous_view_certificate_status",
                "execution_certificate_status",
                "native_io_certificate_status",
            )
        )

    @property
    def runtime_execution(self) -> bool:
        """Whether this explicit fixture command performed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether the fixture command reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the fixture command invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)

    @property
    def data_read(self) -> bool:
        """Whether the fixture command read external data."""

        return self.envelope.field_bool("data_read", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the fixture command wrote output or checkpoints."""

        return self.envelope.field_bool("write_io", False) is True


@dataclass(frozen=True, slots=True)
class HybridOverlayRunReport:
    """Typed convenience view over the CG-22 hybrid overlay fixture run."""

    envelope: OutputEnvelope

    @property
    def operator(self) -> str | None:
        """Return the executed fixture operator."""

        return self.envelope.field("fixture_operator")

    @property
    def base_row_count(self) -> int:
        """Return the declared local Vortex base row count."""

        return self.envelope.field_int("base_row_count", 0) or 0

    @property
    def hot_change_record_count(self) -> int:
        """Return the hot delta change-record count."""

        return self.envelope.field_int("hot_change_record_count", 0) or 0

    @property
    def merged_row_count(self) -> int:
        """Return the merged base-plus-hot row count."""

        return self.envelope.field_int("merged_row_count", 0) or 0

    @property
    def output_rows(self) -> tuple[str, ...]:
        """Return deterministic output rows from the hybrid fixture report."""

        value = self.envelope.field("output_rows", "") or ""
        if value == "none":
            return ()
        return tuple(part.strip() for part in value.split("|") if part.strip())

    @property
    def all_certified(self) -> bool:
        """Whether overlay, flush, freshness, execution, and Native I/O evidence is certified."""

        return all(
            self.envelope.field(key) == "certified"
            for key in (
                "delta_overlay_certificate_status",
                "micro_segment_flush_evidence_status",
                "freshness_certificate_status",
                "execution_certificate_status",
                "native_io_certificate_status",
            )
        )

    @property
    def layout_health_status(self) -> str | None:
        """Return the bundled layout-health status."""

        return self.envelope.field("layout_health_bundle_status")

    @property
    def runtime_execution(self) -> bool:
        """Whether this explicit fixture command performed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether the fixture command reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the fixture command invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)

    @property
    def data_read(self) -> bool:
        """Whether the fixture command read external data."""

        return self.envelope.field_bool("data_read", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the fixture command wrote output or checkpoints."""

        return self.envelope.field_bool("write_io", False) is True


@dataclass(frozen=True, slots=True)
class LiveHybridStateTransitionReport:
    """Typed view over the bounded live/hybrid state-transition fixture."""

    envelope: OutputEnvelope

    @property
    def selected_engine_mode(self) -> str | None:
        """Return the selected fixture engine mode."""

        return self.envelope.field("selected_engine_mode")

    @property
    def transition_kind(self) -> str | None:
        """Return the state-transition fixture kind."""

        return self.envelope.field("transition_kind")

    @property
    def snapshot_epoch(self) -> int:
        """Return the deterministic target snapshot epoch."""

        return self.envelope.field_int("snapshot_epoch", 0) or 0

    @property
    def attempt_count(self) -> int:
        """Return the number of simulated attempts."""

        return self.envelope.field_int("attempt_count", 0) or 0

    @property
    def attempt_outcomes(self) -> tuple[str, ...]:
        """Return attempt outcomes in deterministic order."""

        return _csv_values(self.envelope.field("attempt_outcome_order"))

    @property
    def all_certified(self) -> bool:
        """Whether freshness, state, and transition evidence is certified."""

        return all(
            self.envelope.field(key) == "certified"
            for key in (
                "freshness_certificate_status",
                "state_certificate_status",
                "state_transition_certificate_status",
            )
        )

    @property
    def cleanup_completed(self) -> bool:
        """Whether cooperative cancellation cleanup completed."""

        return self.envelope.field_bool("cancellation_cleanup_completed", False) is True

    @property
    def partial_output_committed(self) -> bool:
        """Whether the cancelled attempt committed partial output."""

        return self.envelope.field_bool("partial_output_committed", False) is True

    @property
    def durable_checkpoint_store_used(self) -> bool:
        """Whether a durable checkpoint store was used."""

        return self.envelope.field_bool("durable_checkpoint_store_used", False) is True

    @property
    def exactly_once_claim_allowed(self) -> bool:
        """Whether the fixture authorizes an exactly-once claim."""

        return self.envelope.field_bool("exactly_once_claim_allowed", False) is True

    @property
    def runtime_execution(self) -> bool:
        """Whether this explicit fixture command performed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether the fixture command reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the fixture command invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)


@dataclass(frozen=True, slots=True)
class LiveHybridDurableCheckpointReport:
    """Typed view over the bounded live/hybrid local checkpoint fixture."""

    envelope: OutputEnvelope

    @property
    def selected_engine_mode(self) -> str | None:
        """Return the selected fixture engine mode."""

        return self.envelope.field("selected_engine_mode")

    @property
    def checkpoint_store_kind(self) -> str | None:
        """Return the checkpoint store kind used by the fixture."""

        return self.envelope.field("checkpoint_store_kind")

    @property
    def checkpoint_dir(self) -> str | None:
        """Return the caller-provided checkpoint directory."""

        return self.envelope.field("checkpoint_dir")

    @property
    def checkpoint_path(self) -> str | None:
        """Return the checkpoint file path."""

        return self.envelope.field("checkpoint_path")

    @property
    def changelog_path(self) -> str | None:
        """Return the changelog file path."""

        return self.envelope.field("changelog_path")

    @property
    def state_store_path(self) -> str | None:
        """Return the durable local state-store file path."""

        return self.envelope.field("state_store_path")

    @property
    def micro_segment_path(self) -> str | None:
        """Return the local Vortex microsegment manifest path."""

        return self.envelope.field("micro_segment_path")

    @property
    def cold_vortex_segment_manifest_path(self) -> str | None:
        """Return the local cold-promotion manifest path."""

        return self.envelope.field("cold_vortex_segment_manifest_path")

    @property
    def partial_checkpoint_path(self) -> str | None:
        """Return the local partial-checkpoint recovery artifact path."""

        return self.envelope.field("partial_checkpoint_path")

    @property
    def input_change_record_count(self) -> int:
        """Return the number of fixture change records."""

        return self.envelope.field_int("input_change_record_count", 0) or 0

    @property
    def active_state_key_count(self) -> int:
        """Return the active state key count."""

        return self.envelope.field_int("active_state_key_count", 0) or 0

    @property
    def checkpoint_record_count(self) -> int:
        """Return the checkpoint record count."""

        return self.envelope.field_int("checkpoint_record_count", 0) or 0

    @property
    def restored_active_state_key_count(self) -> int:
        """Return the restored active state key count."""

        return self.envelope.field_int("restored_active_state_key_count", 0) or 0

    @property
    def micro_segment_record_count(self) -> int:
        """Return the local microsegment manifest record count."""

        return self.envelope.field_int("micro_segment_record_count", 0) or 0

    @property
    def micro_segment_delete_vector_entry_count(self) -> int:
        """Return the delete-vector-shaped entry count."""

        return self.envelope.field_int("micro_segment_delete_vector_entry_count", 0) or 0

    @property
    def micro_segment_tombstone_count(self) -> int:
        """Return the tombstone count recorded in the microsegment manifest."""

        return self.envelope.field_int("micro_segment_tombstone_count", 0) or 0

    @property
    def state_match(self) -> bool:
        """Whether checkpoint digest and restored key count matched."""

        return self.envelope.field_bool("state_match", False) is True

    @property
    def durable_checkpoint_store_used(self) -> bool:
        """Whether the local durable checkpoint store was used."""

        return self.envelope.field_bool("durable_checkpoint_store_used", False) is True

    @property
    def durable_checkpoint_write_performed(self) -> bool:
        """Whether the checkpoint write was performed."""

        return self.envelope.field_bool("durable_checkpoint_write_performed", False) is True

    @property
    def durable_checkpoint_restore_performed(self) -> bool:
        """Whether the checkpoint restore/readback was performed."""

        return self.envelope.field_bool("durable_checkpoint_restore_performed", False) is True

    @property
    def durable_changelog_write_performed(self) -> bool:
        """Whether the changelog write was performed."""

        return self.envelope.field_bool("durable_changelog_write_performed", False) is True

    @property
    def durable_state_store_used(self) -> bool:
        """Whether the local durable state store was used."""

        return self.envelope.field_bool("durable_state_store_used", False) is True

    @property
    def durable_state_store_write_performed(self) -> bool:
        """Whether the local durable state-store write was performed."""

        return self.envelope.field_bool("durable_state_store_write_performed", False) is True

    @property
    def durable_state_store_restore_performed(self) -> bool:
        """Whether the local durable state-store readback was performed."""

        return self.envelope.field_bool("durable_state_store_restore_performed", False) is True

    @property
    def micro_segment_persistence_performed(self) -> bool:
        """Whether the local microsegment manifest was persisted."""

        return self.envelope.field_bool("micro_segment_persistence_performed", False) is True

    @property
    def micro_segment_restore_performed(self) -> bool:
        """Whether the local microsegment manifest was read back."""

        return self.envelope.field_bool("micro_segment_restore_performed", False) is True

    @property
    def cold_vortex_segment_promotion_performed(self) -> bool:
        """Whether the cold-promotion manifest was persisted."""

        return self.envelope.field_bool("cold_vortex_segment_promotion_performed", False) is True

    @property
    def cold_vortex_segment_manifest_restore_performed(self) -> bool:
        """Whether the cold-promotion manifest was read back."""

        return (
            self.envelope.field_bool(
                "cold_vortex_segment_manifest_restore_performed", False
            )
            is True
        )

    @property
    def restart_restore_performed(self) -> bool:
        """Whether local restart restore evidence was emitted."""

        return self.envelope.field_bool("restart_restore_performed", False) is True

    @property
    def partial_checkpoint_detected(self) -> bool:
        """Whether a partial checkpoint was detected."""

        return self.envelope.field_bool("partial_checkpoint_detected", False) is True

    @property
    def partial_checkpoint_committed(self) -> bool:
        """Whether the partial checkpoint was committed."""

        return self.envelope.field_bool("partial_checkpoint_committed", False) is True

    @property
    def partial_checkpoint_cleanup_completed(self) -> bool:
        """Whether partial checkpoint cleanup completed."""

        return self.envelope.field_bool("partial_checkpoint_cleanup_completed", False) is True

    @property
    def duplicate_replay_protection_performed(self) -> bool:
        """Whether duplicate replay protection evidence was emitted."""

        return self.envelope.field_bool("duplicate_replay_protection_performed", False) is True

    @property
    def state_restore_status(self) -> str | None:
        """Return the deterministic restore status."""

        return self.envelope.field("state_restore_status")

    @property
    def restart_restore_status(self) -> str | None:
        """Return the deterministic restart-restore status."""

        return self.envelope.field("restart_restore_status")

    @property
    def duplicate_replay_protection_status(self) -> str | None:
        """Return the duplicate replay protection status."""

        return self.envelope.field("duplicate_replay_protection_status")

    @property
    def retry_idempotency_key(self) -> str | None:
        """Return the retry idempotency key."""

        return self.envelope.field("retry_idempotency_key")

    @property
    def vortex_micro_segment_persistence_status(self) -> str | None:
        """Return the local microsegment persistence status."""

        return self.envelope.field("vortex_micro_segment_persistence_status")

    @property
    def cold_vortex_segment_promotion_status(self) -> str | None:
        """Return the local cold-promotion status."""

        return self.envelope.field("cold_vortex_segment_promotion_status")

    @property
    def upstream_vortex_file_write_performed(self) -> bool:
        """Whether an upstream Vortex file write was performed."""

        return self.envelope.field_bool("upstream_vortex_file_write_performed", False) is True

    @property
    def vortex_micro_segment_manifest_only(self) -> bool:
        """Whether the microsegment artifact is a manifest-only fixture."""

        return self.envelope.field_bool("vortex_micro_segment_manifest_only", False) is True

    @property
    def cold_vortex_promotion_manifest_only(self) -> bool:
        """Whether the cold-promotion artifact is a manifest-only fixture."""

        return self.envelope.field_bool("cold_vortex_promotion_manifest_only", False) is True

    @property
    def all_certified(self) -> bool:
        """Whether freshness, state, execution, and Native I/O evidence is certified."""

        return all(
            self.envelope.field(key) == "certified"
            for key in (
                "freshness_certificate_status",
                "state_certificate_status",
                "execution_certificate_status",
                "native_io_certificate_status",
            )
        )

    @property
    def runtime_execution(self) -> bool:
        """Whether this explicit fixture command performed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def write_io(self) -> bool:
        """Whether this fixture wrote local checkpoint/changelog files."""

        return self.envelope.field_bool("write_io", False) is True

    @property
    def object_store_io(self) -> bool:
        """Whether this fixture touched object storage."""

        return self.envelope.field_bool("object_store_io", False) is True

    @property
    def exactly_once_claim_allowed(self) -> bool:
        """Whether the fixture authorizes an exactly-once claim."""

        return self.envelope.field_bool("exactly_once_claim_allowed", False) is True

    @property
    def broker_replay_supported(self) -> bool:
        """Whether broker replay is supported by this fixture."""

        return self.envelope.field_bool("broker_replay_supported", False) is True

    @property
    def production_claim_allowed(self) -> bool:
        """Whether the fixture authorizes a production live/hybrid claim."""

        return self.envelope.field_bool("production_claim_allowed", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether the fixture command reported fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the fixture command invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)


@dataclass(frozen=True, slots=True)
class LocalDistributedFixtureRunReport:
    """Typed view over the scoped local distributed fixture run."""

    envelope: OutputEnvelope

    @property
    def distributed_runtime_status(self) -> str | None:
        """Return the distributed runtime support status."""

        return self.envelope.field("distributed_runtime_status")

    @property
    def distributed_claim_gate_status(self) -> str | None:
        """Return the distributed claim-gate status."""

        return self.envelope.field("distributed_claim_gate_status")

    @property
    def worker_count(self) -> int:
        """Return the requested local worker-slot count."""

        return self.envelope.field_int("worker_count", 0) or 0

    @property
    def split_unit_count(self) -> int:
        """Return the number of capillary split units executed."""

        return self.envelope.field_int("split_unit_count", 0) or 0

    @property
    def task_attempt_count(self) -> int:
        """Return task-attempt evidence count."""

        return self.envelope.field_int("task_attempt_count", 0) or 0

    @property
    def task_attempt_outcomes(self) -> tuple[str, ...]:
        """Return task-attempt outcomes in deterministic order."""

        return _csv_values(self.envelope.field("task_attempt_outcome_order"))

    @property
    def result_fragment_count(self) -> int:
        """Return result-fragment evidence count."""

        return self.envelope.field_int("result_fragment_count", 0) or 0

    @property
    def merged_row_count(self) -> int:
        """Return deterministic merged output row count."""

        return self.envelope.field_int("merged_row_count", 0) or 0

    @property
    def merged_rows(self) -> tuple[str, ...]:
        """Return deterministic merged rows."""

        value = self.envelope.field("merged_rows", "") or ""
        if value == "none":
            return ()
        return tuple(part.strip() for part in value.split("|") if part.strip())

    @property
    def merge_digest(self) -> str | None:
        """Return the deterministic merged-output digest."""

        return self.envelope.field("merge_digest")

    @property
    def retry_performed(self) -> bool:
        """Whether the fixture performed a retry."""

        return self.envelope.field_bool("retry_performed", False) is True

    @property
    def duplicate_attempt_rejected(self) -> bool:
        """Whether duplicate task attempts were rejected."""

        return self.envelope.field_bool("duplicate_attempt_rejected", False) is True

    @property
    def stale_lease_rejected(self) -> bool:
        """Whether stale worker leases were rejected."""

        return self.envelope.field_bool("stale_lease_rejected", False) is True

    @property
    def cancellation_cleanup_completed(self) -> bool:
        """Whether cancellation cleanup completed."""

        return self.envelope.field_bool("cancellation_cleanup_completed", False) is True

    @property
    def partial_output_committed(self) -> bool:
        """Whether partial output was committed."""

        return self.envelope.field_bool("partial_output_committed", False) is True

    @property
    def repartition_performed(self) -> bool:
        """Whether scoped local repartition ran."""

        return self.envelope.field_bool("repartition_performed", False) is True

    @property
    def remote_shuffle_performed(self) -> bool:
        """Whether remote shuffle ran."""

        return self.envelope.field_bool("remote_shuffle_performed", False) is True

    @property
    def skew_detected(self) -> bool:
        """Whether fixture skew detection identified a skewed key."""

        return self.envelope.field_bool("skew_detected", False) is True

    @property
    def memory_budget_exceeded(self) -> bool:
        """Whether the scoped memory budget was exceeded."""

        return self.envelope.field_bool("memory_budget_exceeded", False) is True

    @property
    def spill_required(self) -> bool:
        """Whether spill was required."""

        return self.envelope.field_bool("spill_required", False) is True

    @property
    def all_certified(self) -> bool:
        """Whether execution and Native I/O certificates are certified."""

        return all(
            self.envelope.field(key) == "certified"
            for key in ("execution_certificate_status", "native_io_certificate_status")
        )

    @property
    def runtime_execution(self) -> bool:
        """Whether the explicit fixture command performed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def production_claim_allowed(self) -> bool:
        """Whether the fixture authorizes a production distributed claim."""

        return self.envelope.field_bool("production_claim_allowed", False) is True

    @property
    def distributed_performance_claim_allowed(self) -> bool:
        """Whether the fixture authorizes a distributed performance claim."""

        return self.envelope.field_bool("distributed_performance_claim_allowed", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether fallback execution was attempted."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether an external engine was invoked."""

        return _envelope_external_engine_invoked(self.envelope)


@dataclass(frozen=True, slots=True)
class PythonClientSmokeReport:
    """No-dataset Python client smoke-check envelopes."""

    binary_command: tuple[str, ...]
    python_package_version: str
    platform: str
    status: OutputEnvelope
    python_capabilities: OutputEnvelope
    deployment_capabilities: OutputEnvelope
    input_adapters: OutputEnvelope

    @property
    def fallback_attempted(self) -> bool:
        """Whether any smoke-check command reported attempted fallback execution."""

        return (
            self.status.fallback.attempted
            or self.python_capabilities.fallback.attempted
            or self.deployment_capabilities.fallback.attempted
            or self.input_adapters.fallback.attempted
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether any smoke-check command reported external engine execution."""

        return (
            _envelope_external_engine_invoked(self.status)
            or _envelope_external_engine_invoked(self.python_capabilities)
            or _envelope_external_engine_invoked(self.deployment_capabilities)
            or _envelope_external_engine_invoked(self.input_adapters)
        )

    @property
    def commands(self) -> tuple[str, ...]:
        """Return the commands executed by the smoke check."""

        return (
            self.status.command,
            self.python_capabilities.command,
            self.deployment_capabilities.command,
            self.input_adapters.command,
        )

    @property
    def protocol_version(self) -> str:
        """Return the parsed ShardLoom output protocol version."""

        return self.status.schema_version

    @property
    def cli_version(self) -> str | None:
        """Return the CLI version field when the status surface exposes it."""

        return self.status.field("cli_binary_version") or self.status.field("version")

    @property
    def resolved_cli_path(self) -> str | None:
        """Return the resolved CLI executable path or command head."""

        return self.binary_command[0] if self.binary_command else None

    @property
    def feature_gates(self) -> tuple[str, ...]:
        """Return feature-gate-like runtime fields exposed by smoke envelopes."""

        values: list[str] = []
        for envelope in (
            self.status,
            self.python_capabilities,
            self.deployment_capabilities,
            self.input_adapters,
        ):
            for key in (
                "feature_gates",
                "enabled_feature_gates",
                "disabled_feature_gates",
                "surface_components",
            ):
                value = envelope.field(key)
                if value:
                    values.extend(part.strip() for part in value.split(",") if part.strip())
        return tuple(dict.fromkeys(values))
