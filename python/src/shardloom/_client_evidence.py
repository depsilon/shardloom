# SPDX-License-Identifier: Apache-2.0
"""Command metadata, schema registry and execution envelope views."""

from __future__ import annotations

from typing import Mapping

from ._client_fields import (
    _artifact_payload_field_map,
    _csv_key_value_map,
    _csv_values,
    _envelope_external_engine_invoked,
    _required_field,
    _string_bool_value,
)
from ._compat import dataclass
from .models import OutputEnvelope


@dataclass(frozen=True, slots=True)
class CommandMetadataReport:
    """Typed view over the side-effect-free CLI command registry metadata."""

    envelope: OutputEnvelope

    @property
    def schema_version(self) -> str:
        """Return the command registry metadata schema version."""

        return _required_field(self.envelope, "command_registry_schema_version")

    @property
    def registered_command_count(self) -> int:
        """Return the number of commands in the registry."""

        return self.envelope.field_int("registered_command_count", 0) or 0

    @property
    def support_state_vocabulary(self) -> tuple[str, ...]:
        """Return the registry support-state vocabulary."""

        return _csv_values(self.envelope.field("command_registry_support_state_vocabulary"))

    @property
    def user_surface_graduation_posture_vocabulary(self) -> tuple[str, ...]:
        """Return the user-surface graduation posture vocabulary."""

        return _csv_values(
            self.envelope.field(
                "command_registry_user_surface_graduation_posture_vocabulary"
            )
        )

    @property
    def registered_commands(self) -> tuple[str, ...]:
        """Return registered CLI command names in usage order."""

        return _csv_values(self.envelope.field("registered_commands"))

    @property
    def registered_command_families(self) -> Mapping[str, str]:
        """Return command name to command-family mappings."""

        return _csv_key_value_map(self.envelope.field("registered_command_families"))

    @property
    def registered_command_support_states(self) -> Mapping[str, str]:
        """Return command name to support-state mappings."""

        return _csv_key_value_map(self.envelope.field("registered_command_support_states"))

    @property
    def registered_command_user_surface_graduation_postures(self) -> Mapping[str, str]:
        """Return command name to user-surface graduation posture mappings."""

        return _csv_key_value_map(
            self.envelope.field("registered_command_user_surface_graduation_postures")
        )

    @property
    def registered_command_side_effect_levels(self) -> Mapping[str, str]:
        """Return command name to side-effect-level mappings."""

        return _csv_key_value_map(
            self.envelope.field("registered_command_side_effect_levels")
        )

    @property
    def registered_command_feature_gate_statuses(self) -> Mapping[str, str]:
        """Return command name to feature-gate status mappings."""

        return _csv_key_value_map(
            self.envelope.field("registered_command_feature_gate_statuses")
        )

    @property
    def registered_command_input_contracts(self) -> Mapping[str, str]:
        """Return command name to registry input-contract mappings."""

        return _csv_key_value_map(
            self.envelope.field("registered_command_input_contracts")
        )

    @property
    def registered_command_output_contracts(self) -> Mapping[str, str]:
        """Return command name to registry output-contract mappings."""

        return _csv_key_value_map(
            self.envelope.field("registered_command_output_contracts")
        )

    @property
    def registered_command_owning_phase_items(self) -> Mapping[str, str]:
        """Return command name to owning phase or gate mappings."""

        return _csv_key_value_map(
            self.envelope.field("registered_command_owning_phase_items")
        )

    @property
    def selected_command(self) -> str | None:
        """Return the selected command, when the CLI request targeted one command."""

        return self.envelope.field("selected_command")

    @property
    def selected_command_family(self) -> str | None:
        """Return the selected command family, when present."""

        return self.envelope.field("selected_command_family")

    @property
    def selected_command_support_state(self) -> str | None:
        """Return the selected command support state, when present."""

        return self.envelope.field("selected_command_support_state")

    @property
    def selected_command_user_surface_graduation_posture(self) -> str | None:
        """Return the selected command user-surface graduation posture, when present."""

        return self.envelope.field("selected_command_user_surface_graduation_posture")

    @property
    def selected_command_side_effect_level(self) -> str | None:
        """Return the selected command side-effect level, when present."""

        return self.envelope.field("selected_command_side_effect_level")

    @property
    def selected_command_usage_fragment(self) -> str | None:
        """Return the selected command usage fragment, when present."""

        return self.envelope.field("selected_command_usage_fragment")

    @property
    def selected_command_feature_gate_status(self) -> str | None:
        """Return the selected command feature-gate status, when present."""

        return self.envelope.field("selected_command_feature_gate_status")

    @property
    def selected_command_input_contract(self) -> str | None:
        """Return the selected command input contract, when present."""

        return self.envelope.field("selected_command_input_contract")

    @property
    def selected_command_output_contract(self) -> str | None:
        """Return the selected command output contract, when present."""

        return self.envelope.field("selected_command_output_contract")

    @property
    def selected_command_evidence_fields(self) -> tuple[str, ...]:
        """Return the selected command evidence fields, when present."""

        return _csv_values(
            (self.envelope.field("selected_command_evidence_fields") or "").replace(
                "|", ","
            )
        )

    @property
    def selected_command_owning_phase_item(self) -> str | None:
        """Return the selected command owning phase or gate, when present."""

        return self.envelope.field("selected_command_owning_phase_item")

    @property
    def fallback_attempted(self) -> bool:
        """Whether command metadata attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether command metadata invoked an external execution engine."""

        return _envelope_external_engine_invoked(self.envelope)

    def family_for(self, command: str) -> str:
        """Return the registered family for a command."""

        return self.registered_command_families[command]

    def support_state_for(self, command: str) -> str:
        """Return the registered support state for a command."""

        return self.registered_command_support_states[command]

    def user_surface_graduation_posture_for(self, command: str) -> str:
        """Return the registered user-surface graduation posture for a command."""

        return self.registered_command_user_surface_graduation_postures[command]

    def side_effect_level_for(self, command: str) -> str:
        """Return the registered side-effect level for a command."""

        return self.registered_command_side_effect_levels[command]

    def feature_gate_status_for(self, command: str) -> str:
        """Return the registered feature-gate status for a command."""

        return self.registered_command_feature_gate_statuses[command]

    def input_contract_for(self, command: str) -> str:
        """Return the registered input contract for a command."""

        return self.registered_command_input_contracts[command]

    def output_contract_for(self, command: str) -> str:
        """Return the registered output contract for a command."""

        return self.registered_command_output_contracts[command]

    def owning_phase_item_for(self, command: str) -> str:
        """Return the registered owning phase or gate for a command."""

        return self.registered_command_owning_phase_items[command]


@dataclass(frozen=True, slots=True)
class EvidenceSchemaRegistryReport:
    """Typed view over the side-effect-free evidence field schema registry."""

    envelope: OutputEnvelope

    @property
    def schema_version(self) -> str:
        """Return the evidence field registry schema version."""

        return _required_field(
            self.envelope, "evidence_schema_registry_schema_version"
        )

    @property
    def surface_count(self) -> int:
        """Return the number of registered evidence surfaces."""

        return (
            self.envelope.field_int("evidence_schema_registry_surface_count", 0)
            or 0
        )

    @property
    def field_count(self) -> int:
        """Return the total registered evidence field count."""

        return (
            self.envelope.field_int("evidence_schema_registry_field_count", 0) or 0
        )

    @property
    def surface_order(self) -> tuple[str, ...]:
        """Return registered evidence surfaces in deterministic order."""

        return _csv_values(
            self.envelope.field("evidence_schema_registry_surface_order")
        )

    @property
    def dtype_vocabulary(self) -> tuple[str, ...]:
        """Return the registry dtype vocabulary."""

        return _csv_values(
            self.envelope.field("evidence_schema_registry_dtype_vocabulary")
        )

    @property
    def cardinality_vocabulary(self) -> tuple[str, ...]:
        """Return the registry cardinality vocabulary."""

        return _csv_values(
            self.envelope.field("evidence_schema_registry_cardinality_vocabulary")
        )

    @property
    def selected_surface(self) -> str | None:
        """Return the selected evidence surface, when one was requested."""

        return self.envelope.field("selected_surface")

    @property
    def selected_surface_field_order(self) -> tuple[str, ...]:
        """Return the selected surface field order, when present."""

        return _csv_values(self.envelope.field("selected_surface_field_order"))

    @property
    def fallback_attempted(self) -> bool:
        """Whether evidence schema rendering attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool(
                "evidence_schema_registry_fallback_attempted", False
            )
            is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether evidence schema rendering invoked an external execution engine."""

        return (
            _envelope_external_engine_invoked(self.envelope)
            or self.envelope.field_bool(
                "evidence_schema_registry_external_engine_invoked", False
            )
            is True
        )

    def field_order_for(self, surface_id: str) -> tuple[str, ...]:
        """Return the declared field order for a surface."""

        return _csv_values(
            self.envelope.field(
                f"evidence_schema_surface_{surface_id}_field_order"
            )
        )

    def python_accessor_mapping_for(self, surface_id: str) -> str:
        """Return the declared Python accessor mapping for a surface."""

        return _required_field(
            self.envelope,
            f"evidence_schema_surface_{surface_id}_python_accessor_mapping",
        )

    def required_no_fallback_fields_for(self, surface_id: str) -> tuple[str, ...]:
        """Return no-fallback fields required by the surface contract."""

        return _csv_values(
            self.envelope.field(
                f"evidence_schema_surface_{surface_id}_required_no_fallback_fields"
            )
        )

    def dtype_for(self, surface_id: str, field_key: str) -> str:
        """Return the declared dtype for one evidence field."""

        return _required_field(
            self.envelope, f"{self._field_prefix(surface_id, field_key)}_dtype"
        )

    def cardinality_for(self, surface_id: str, field_key: str) -> str:
        """Return the declared cardinality for one evidence field."""

        return _required_field(
            self.envelope,
            f"{self._field_prefix(surface_id, field_key)}_cardinality",
        )

    def no_fallback_semantics_for(self, surface_id: str, field_key: str) -> str:
        """Return the declared no-fallback semantics for one evidence field."""

        return _required_field(
            self.envelope,
            f"{self._field_prefix(surface_id, field_key)}_no_fallback_semantics",
        )

    def support_state_for(self, surface_id: str, field_key: str) -> str:
        """Return the declared support state for one evidence field."""

        return _required_field(
            self.envelope,
            f"{self._field_prefix(surface_id, field_key)}_support_state",
        )

    def python_accessor_for(self, surface_id: str, field_key: str) -> str:
        """Return the declared Python accessor mapping for one evidence field."""

        return _required_field(
            self.envelope,
            f"{self._field_prefix(surface_id, field_key)}_python_accessor_mapping",
        )

    @staticmethod
    def _field_prefix(surface_id: str, field_key: str) -> str:
        field_id = field_key.replace("-", "_")
        return f"evidence_schema_field_{surface_id}_{field_id}"


@dataclass(frozen=True, slots=True)
class ExecutionEvidenceSlot:
    """One evidence-slot status from a typed execution-result envelope."""

    kind: str
    status: str
    refs: tuple[str, ...]
    detail: str


@dataclass(frozen=True, slots=True)
class ExecutionResultEnvelopeView:
    """Typed view over an artifact-rich top-level execution result envelope."""

    envelope: OutputEnvelope

    @property
    def plan_id(self) -> str:
        """Return the top-level execution plan id."""

        return _required_field(self.envelope, "plan_id")

    @property
    def plan_kind(self) -> str:
        """Return the top-level execution plan kind."""

        return _required_field(self.envelope, "plan_kind")

    @property
    def execution_status(self) -> str:
        """Return the provider-neutral execution status."""

        return _required_field(self.envelope, "execution_status")

    @property
    def provider_api_surface(self) -> str | None:
        """Return the provider API surface when present."""

        value = self.envelope.field("provider_api_surface")
        return None if value in {None, "none"} else value

    @property
    def provider_version(self) -> str | None:
        """Return the provider version when present."""

        value = self.envelope.field("provider_version")
        return None if value in {None, "none"} else value

    @property
    def evidence_completeness_status(self) -> str:
        """Return the overall evidence completeness status."""

        return _required_field(self.envelope, "evidence_completeness_status")

    @property
    def result_refs(self) -> tuple[str, ...]:
        """Return result refs preserved in the execution envelope."""

        return _csv_values(self.envelope.field("result_refs"))

    @property
    def artifact_refs(self) -> tuple[str, ...]:
        """Return provider artifact refs preserved in the execution envelope."""

        return _csv_values(self.envelope.field("artifact_refs"))

    @property
    def inline_artifact_ids(self) -> tuple[str, ...]:
        """Return inline artifact ids preserved in the execution envelope."""

        return _csv_values(self.envelope.field("inline_artifact_ids"))

    @property
    def execution_certificate_refs(self) -> tuple[str, ...]:
        """Return execution certificate refs preserved in the envelope."""

        return _csv_values(self.envelope.field("execution_certificate_refs"))

    @property
    def native_io_certificate_refs(self) -> tuple[str, ...]:
        """Return Native I/O certificate refs preserved in the envelope."""

        return _csv_values(self.envelope.field("native_io_certificate_refs"))

    @property
    def representation_transitions(self) -> tuple[str, ...]:
        """Return representation-transition labels preserved in the envelope."""

        return _csv_values(self.envelope.field("representation_transitions"))

    @property
    def execution_mode_selection_fields(self) -> Mapping[str, str]:
        """Return the typed execution-mode selection report fields when present."""

        artifact = next(
            (
                artifact
                for artifact in self.envelope.artifacts
                if artifact.get("artifact_kind") == "execution_mode_selection_report"
            ),
            None,
        )
        if artifact is not None:
            fields = _artifact_payload_field_map(artifact)
            if fields:
                return fields
        keys = (
            "execution_mode_selection_schema_version",
            "requested_execution_mode",
            "selected_execution_mode",
            "execution_mode",
            "mode_selection_reason",
            "execution_mode_family",
            "source_format",
            "workload_constitution_id",
            "compatibility_import_included",
            "vortex_prepare_included",
            "vortex_write_reopen_included",
            "direct_transient_execution",
            "vortex_native_claim_allowed",
            "certification_requested",
            "result_sink_requested",
            "prepared_artifact_available",
            "native_vortex_provider_available",
            "mode_supported",
            "support_status",
            "unsupported_diagnostic_code",
            "blocker_id",
            "required_future_evidence",
            "claim_gate_status",
            "claim_gate_reason",
            "fallback_attempted",
            "external_engine_invoked",
        )
        return {
            key: value
            for key in keys
            if (value := self.envelope.field(key)) is not None
        }

    @property
    def compute_flow_evidence_fields(self) -> Mapping[str, str]:
        """Return typed compute-flow evidence fields when present."""

        artifact = next(
            (
                artifact
                for artifact in self.envelope.artifacts
                if artifact.get("artifact_kind") == "compute_flow_evidence"
            ),
            None,
        )
        if artifact is not None:
            fields = _artifact_payload_field_map(artifact)
            if fields:
                return fields
        return {}

    @property
    def facade_compatibility_matrix_fields(self) -> Mapping[str, str]:
        """Return typed GAR-0038 facade compatibility matrix fields when present."""

        artifact = next(
            (
                artifact
                for artifact in self.envelope.artifacts
                if artifact.get("artifact_kind") == "facade_compatibility_matrix"
            ),
            None,
        )
        if artifact is not None:
            fields = _artifact_payload_field_map(artifact)
            if fields:
                return fields
        keys = (
            "facade_compatibility_matrix_report_id",
            "facade_compatibility_matrix_gar_id",
            "facade_compatibility_matrix_support_status",
            "facade_compatibility_matrix_claim_gate_status",
            "facade_compatibility_matrix_row_order",
            "facade_executable_surface_count",
            "facade_report_only_surface_count",
            "facade_unsupported_surface_count",
            "facade_legacy_boundary_count",
            "facade_prohibited_surface_count",
            "facade_legacy_boundary_status",
            "facade_all_rows_no_fallback_no_external_engine",
        )
        return {
            key: value
            for key in keys
            if (value := self.envelope.field(key)) is not None
        }

    def _execution_mode_field(self, key: str) -> str | None:
        return self.execution_mode_selection_fields.get(key) or self.envelope.field(key)

    def _execution_mode_bool(self, key: str, default: bool = False) -> bool:
        value = self.execution_mode_selection_fields.get(key)
        if value is not None:
            if value.strip().lower() == "evidence_incomplete":
                return default
            return _string_bool_value(value, key)
        return self.envelope.field_bool(key, default) is True

    def _compute_flow_field(self, key: str) -> str | None:
        return self.compute_flow_evidence_fields.get(key) or self.envelope.field(key)

    def _compute_flow_bool(self, key: str, default: bool = False) -> bool:
        value = self.compute_flow_evidence_fields.get(key)
        if value is not None and value != "evidence_incomplete":
            return _string_bool_value(value, key)
        return self.envelope.field_bool(key, default) is True

    def _facade_matrix_field(self, key: str) -> str | None:
        fields = self.facade_compatibility_matrix_fields
        return (
            fields.get(key)
            or fields.get(f"facade_compatibility_matrix_{key}")
            or fields.get(f"facade_{key}")
            or self.envelope.field(f"facade_compatibility_matrix_{key}")
            or self.envelope.field(f"facade_{key}")
            or self.envelope.field(key)
        )

    def _facade_matrix_bool(self, key: str, default: bool = False) -> bool:
        value = self._facade_matrix_field(key)
        if value is None:
            return default
        return _string_bool_value(value, key)

    def _facade_matrix_int(self, key: str) -> int | None:
        value = self._facade_matrix_field(key)
        if value is None:
            return None
        return int(value)

    @property
    def requested_execution_mode(self) -> str | None:
        """Return the requested execution mode when the envelope reports one."""

        return self._execution_mode_field("requested_execution_mode")

    @property
    def selected_execution_mode(self) -> str | None:
        """Return the execution mode selected by ShardLoom."""

        return self._execution_mode_field("selected_execution_mode") or (
            self._execution_mode_field("execution_mode")
        )

    @property
    def mode_selection_reason(self) -> str | None:
        """Return the reported execution-mode selection reason."""

        return self._execution_mode_field("mode_selection_reason")

    @property
    def execution_mode_family(self) -> str | None:
        """Return the execution-mode family."""

        return self._execution_mode_field("execution_mode_family")

    @property
    def mode_supported(self) -> bool:
        """Whether the requested mode was admitted as supported."""

        return self._execution_mode_bool("mode_supported")

    @property
    def support_status(self) -> str | None:
        """Return the execution-mode admission support status."""

        return self._execution_mode_field("support_status")

    @property
    def claim_gate_status(self) -> str | None:
        """Return the workload/row claim-gate status."""

        return self._execution_mode_field("claim_gate_status")

    @property
    def claim_gate_reason(self) -> str | None:
        """Return the reason for the claim-gate status."""

        return self._execution_mode_field("claim_gate_reason")

    @property
    def unsupported_diagnostic_code(self) -> str | None:
        """Return the unsupported diagnostic for blocked mode admission."""

        return self._execution_mode_field("unsupported_diagnostic_code")

    @property
    def blocker_id(self) -> str | None:
        """Return the blocker identifier for unsupported mode admission."""

        return self._execution_mode_field("blocker_id")

    @property
    def required_future_evidence(self) -> str | None:
        """Return required future evidence for unsupported mode admission."""

        return self._execution_mode_field("required_future_evidence")

    @property
    def vortex_native_claim_allowed(self) -> bool:
        """Whether this envelope can satisfy the native Vortex claim gate."""

        return self._execution_mode_bool("vortex_native_claim_allowed")

    @property
    def compatibility_import_included(self) -> bool:
        """Whether compatibility import is included in the reported timing scope."""

        return self._execution_mode_bool("compatibility_import_included")

    @property
    def vortex_prepare_included(self) -> bool:
        """Whether Vortex preparation is included in the reported timing scope."""

        return self._execution_mode_bool("vortex_prepare_included")

    @property
    def vortex_write_reopen_included(self) -> bool:
        """Whether Vortex write/reopen is included in the reported timing scope."""

        return self._execution_mode_bool("vortex_write_reopen_included")

    @property
    def direct_transient_execution(self) -> bool:
        """Whether the execution used the internal local-source smoke compatibility mode."""

        return self._execution_mode_bool("direct_transient_execution")

    @property
    def result_sink_claim_gate_status(self) -> str | None:
        """Return result-sink-specific claim-gate status when present."""

        return self._compute_flow_field("result_sink_claim_gate_status")

    @property
    def result_sink_claim_gate_reason(self) -> str | None:
        """Return result-sink-specific claim-gate reason when present."""

        return self._compute_flow_field("result_sink_claim_gate_reason")

    @property
    def computed_result_sink_replay_verified(self) -> bool:
        """Whether a computed result sink was replay-verified."""

        return self._compute_flow_bool("computed_result_sink_replay_verified")

    @property
    def computed_result_sink_native_io_certificate_status(self) -> str | None:
        """Return the result-sink Native I/O certificate status when present."""

        return self._compute_flow_field("computed_result_sink_native_io_certificate_status")

    @property
    def prepared_native_vortex_lifecycle_status(self) -> str | None:
        """Return the prepared/native Vortex artifact lifecycle status."""

        return self._compute_flow_field("prepared_native_vortex_lifecycle_status")

    @property
    def prepared_native_vortex_lifecycle_output_status(self) -> str | None:
        """Return the lifecycle output/replay status."""

        return self._compute_flow_field("prepared_native_vortex_lifecycle_output_status")

    @property
    def prepared_native_vortex_lifecycle_no_standalone_lane(self) -> bool:
        """Whether lifecycle evidence stayed in the prepared/native route."""

        return self._compute_flow_bool("prepared_native_vortex_lifecycle_no_standalone_lane")

    @property
    def operator_execution_class(self) -> str | None:
        """Return the prepared/native operator execution class when present."""

        return self._compute_flow_field("operator_execution_class")

    @property
    def operator_admission_status(self) -> str | None:
        """Return the prepared/native operator admission status when present."""

        return self._compute_flow_field("operator_admission_status")

    @property
    def operator_blocker_id(self) -> str | None:
        """Return the operator blocker id when prepared/native execution is not encoded-native."""

        return self._compute_flow_field("operator_blocker_id")

    @property
    def operator_blocker_reason(self) -> str | None:
        """Return the operator blocker reason when present."""

        return self._compute_flow_field("operator_blocker_reason")

    @property
    def operator_encoded_native_claim_allowed(self) -> bool:
        """Whether the row may claim encoded-native operator execution."""

        return self._compute_flow_bool("operator_encoded_native_claim_allowed")

    @property
    def operator_temporary_materialization_used(self) -> bool:
        """Whether prepared/native execution used a materialized temporary operator."""

        return self._compute_flow_bool("operator_temporary_materialization_used")

    @property
    def facade_compatibility_matrix_report_id(self) -> str | None:
        """Return the GAR-0038 facade compatibility matrix report id."""

        return self._facade_matrix_field("report_id")

    @property
    def facade_compatibility_matrix_gar_id(self) -> str | None:
        """Return the GAR id for the facade compatibility matrix."""

        return self._facade_matrix_field("gar_id")

    @property
    def facade_compatibility_matrix_support_status(self) -> str | None:
        """Return the facade matrix support status."""

        return self._facade_matrix_field("support_status")

    @property
    def facade_compatibility_matrix_claim_gate_status(self) -> str | None:
        """Return the facade matrix claim-gate status."""

        return self._facade_matrix_field("claim_gate_status")

    @property
    def facade_compatibility_matrix_row_order(self) -> tuple[str, ...]:
        """Return ordered surface names from the facade compatibility matrix."""

        return _csv_values(self._facade_matrix_field("row_order"))

    @property
    def facade_unsupported_surface_count(self) -> int | None:
        """Return the count of unsupported runtime surfaces in the facade matrix."""

        return self._facade_matrix_int("unsupported_surface_count")

    @property
    def facade_legacy_boundary_status(self) -> str | None:
        """Return the legacy facade boundary status."""

        return self._facade_matrix_field("legacy_boundary_status")

    @property
    def facade_all_rows_no_fallback_no_external_engine(self) -> bool:
        """Whether all facade matrix rows preserve no-fallback/no-external-engine policy."""

        return self._facade_matrix_bool("all_rows_no_fallback_no_external_engine")

    @property
    def evidence_slots(self) -> tuple[ExecutionEvidenceSlot, ...]:
        """Return explicit present/not-required/evidence-incomplete slot statuses."""

        artifact = next(
            (
                artifact
                for artifact in self.envelope.artifacts
                if artifact.get("artifact_kind") == "execution_evidence_slots"
            ),
            None,
        )
        if artifact is None:
            return ()
        fields = _artifact_payload_field_map(artifact)
        slots: list[ExecutionEvidenceSlot] = []
        for kind in _csv_values(fields.get("evidence_slot_order")):
            prefix = f"evidence_slot_{kind}_"
            slots.append(
                ExecutionEvidenceSlot(
                    kind=kind,
                    status=fields.get(f"{prefix}status", ""),
                    refs=_csv_values(fields.get(f"{prefix}refs")),
                    detail=fields.get(f"{prefix}detail", ""),
                )
            )
        return tuple(slots)

    @property
    def incomplete_evidence_slots(self) -> tuple[ExecutionEvidenceSlot, ...]:
        """Return evidence slots marked incomplete."""

        return tuple(
            slot for slot in self.evidence_slots if slot.status == "evidence_incomplete"
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether execution attempted fallback according to policy/envelope fields."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether execution invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)
