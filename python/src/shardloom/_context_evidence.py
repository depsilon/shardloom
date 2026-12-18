# SPDX-License-Identifier: Apache-2.0
"""Generated source, lineage and trace contracts."""

from __future__ import annotations

from ._compat import dataclass
from ._context_capabilities import CapabilityView
from ._context_reports import _split_csv


@dataclass(frozen=True, slots=True)
class GeneratedSourceCaseCapability:
    """Support and claim posture for one generated-source contract case."""

    case: str
    support_status: str | None
    generated_source_certificate_status: str | None
    generated_source_created: bool | None
    output_io_performed: bool | None
    blocker_id: str | None
    claim_gate_status: str | None


@dataclass(frozen=True, slots=True)
class GeneratedSourceCertificateContract:
    """Typed view over report-only GeneratedSourceCertificate contract fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the generated-source contract schema version."""

        return self.capability.field("generated_source_contract_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the generated-source contract report identifier."""

        return self.capability.field("generated_source_contract_report_id")

    @property
    def certificate_schema_version(self) -> str | None:
        """Return the future GeneratedSourceCertificate schema version."""

        return self.capability.field("generated_source_certificate_schema_version")

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return supported generated-source posture status tokens."""

        return _split_csv(
            self.capability.field("generated_source_support_status_vocabulary")
        )

    @property
    def case_order(self) -> tuple[str, ...]:
        """Return generated-source cases in stable report order."""

        return _split_csv(self.capability.field("generated_source_case_order"))

    @property
    def required_field_order(self) -> tuple[str, ...]:
        """Return fields required before generated-output runtime can be claimed."""

        return _split_csv(self.capability.field("generated_source_required_field_order"))

    @property
    def claim_gate_status(self) -> str | None:
        """Return the contract-level claim gate status."""

        return self.capability.field("generated_source_contract_claim_gate_status")

    @property
    def present(self) -> bool:
        """Whether this capability view exposes the generated-source contract."""

        return self.schema_version is not None

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the contract reports no fallback and no external engine invocation."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_contract_fallback_attempted", True
            )
            is False
            and self.capability.envelope.field_bool(
                "generated_source_contract_external_engine_invoked", True
            )
            is False
            and not self.capability.fallback_attempted
            and not self.capability.external_engine_invoked
        )

    @property
    def no_object_store_or_foundry_runtime(self) -> bool:
        """Whether object-store and Foundry generated-output runtime remain uninvoked."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_contract_object_store_io_performed", True
            )
            is False
            and self.capability.envelope.field_bool(
                "generated_source_contract_foundry_runtime_invoked", True
            )
            is False
        )

    @property
    def broad_sql_dataframe_claim_allowed(self) -> bool:
        """Whether broad SQL/DataFrame generated-output claims are allowed."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_contract_broad_sql_dataframe_claim_allowed", False
            )
            is True
        )

    @property
    def no_dataset_smoke_separate_from_generated_output(self) -> bool:
        """Whether no-dataset smoke remains distinct from generated-output execution."""

        smoke = self.row("no_dataset_smoke")
        return (
            smoke.support_status == "smoke_only"
            and smoke.generated_source_certificate_status
            == "not_applicable_no_generated_rows"
            and smoke.generated_source_created is False
            and smoke.output_io_performed is False
            and self.capability.envelope.field_bool("source_io_performed", True)
            is False
        )

    def row(self, case: str) -> GeneratedSourceCaseCapability:
        """Return the generated-source contract row for a case."""

        normalized = case.strip().lower().replace("-", "_")
        if normalized not in {
            "no_dataset_smoke",
            "user_generated_source",
            "engine_native_generated_source",
        }:
            raise KeyError(f"generated-source case {case!r} is not in the contract")
        return GeneratedSourceCaseCapability(
            case=normalized,
            support_status=self.capability.field(f"{normalized}_support_status"),
            generated_source_certificate_status=self.capability.field(
                f"{normalized}_generated_source_certificate_status"
            ),
            generated_source_created=self.capability.envelope.field_bool(
                f"{normalized}_generated_source_created"
            ),
            output_io_performed=self.capability.envelope.field_bool(
                f"{normalized}_output_io_performed"
            ),
            blocker_id=self.capability.field(f"{normalized}_blocker_id"),
            claim_gate_status=self.capability.field(f"{normalized}_claim_gate_status"),
        )

    @property
    def no_dataset_smoke(self) -> GeneratedSourceCaseCapability:
        """Return the no-dataset smoke contract row."""

        return self.row("no_dataset_smoke")

    @property
    def user_generated_source(self) -> GeneratedSourceCaseCapability:
        """Return the report-only user-generated source contract row."""

        return self.row("user_generated_source")

    @property
    def engine_native_generated_source(self) -> GeneratedSourceCaseCapability:
        """Return the report-only engine-native generated-source contract row."""

        return self.row("engine_native_generated_source")


@dataclass(frozen=True, slots=True)
class GeneratedSourceApiAdmissionRow:
    """Support and evidence posture for one source-free generated-output API form."""

    row_id: str
    support_status: str | None
    runtime_execution: bool | None
    data_read: bool | None
    write_io: bool | None
    source_io_performed: bool | None
    generated_source_created: bool | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    fallback_execution_allowed: bool | None

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the row preserves no-fallback and no-external-engine posture."""

        return (
            self.fallback_attempted is False
            and self.external_engine_invoked is False
            and self.fallback_execution_allowed is False
        )

    @property
    def fixture_smoke_supported(self) -> bool:
        """Whether the row is a legacy scoped fixture-smoke surface."""

        return self.support_status == "fixture_smoke_supported"

    @property
    def runtime_supported(self) -> bool:
        """Whether the row is admitted as generated-output runtime."""

        return self.support_status == "runtime-supported"

    @property
    def report_only(self) -> bool:
        """Whether the row is capability vocabulary without runtime execution."""

        return self.support_status == "report_only"


@dataclass(frozen=True, slots=True)
class GeneratedSourceApiAdmissionMatrix:
    """Typed view over source-free SQL/DataFrame/Python/API admission rows."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the source-free API admission matrix schema version."""

        return self.capability.field("generated_source_api_admission_schema_version")

    @property
    def matrix_id(self) -> str | None:
        """Return the source-free API admission matrix identifier."""

        return self.capability.field("generated_source_api_admission_matrix_id")

    @property
    def present(self) -> bool:
        """Whether this capability exposes the source-free API admission matrix."""

        return self.schema_version is not None

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return supported posture tokens for admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_support_status_vocabulary")
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return source-free admission row IDs in stable order."""

        return _split_csv(self.capability.field("generated_source_api_admission_row_order"))

    @property
    def python_row_order(self) -> tuple[str, ...]:
        """Return Python admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_python_row_order")
        )

    @property
    def sql_row_order(self) -> tuple[str, ...]:
        """Return SQL admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_sql_row_order")
        )

    @property
    def dataframe_row_order(self) -> tuple[str, ...]:
        """Return DataFrame admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_dataframe_row_order")
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the admission-matrix claim gate status."""

        return self.capability.field("generated_source_api_admission_claim_gate_status")

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every exposed row preserves no fallback and no external engine."""

        keys = (
            "generated_source_api_admission_fallback_attempted",
            "generated_source_api_admission_external_engine_invoked",
            "generated_source_api_admission_fallback_execution_allowed",
        )
        if not all(self.capability.field(key) is not None for key in keys):
            return False
        return (
            self.capability.envelope.field_bool(keys[0], True) is False
            and self.capability.envelope.field_bool(keys[1], True) is False
            and self.capability.envelope.field_bool(keys[2], True) is False
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def broad_sql_dataframe_claim_allowed(self) -> bool:
        """Whether broad SQL/DataFrame generated-output claims are allowed."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_api_admission_broad_sql_dataframe_claim_allowed",
                False,
            )
            is True
        )

    def row(self, row_id: str) -> GeneratedSourceApiAdmissionRow:
        """Return one source-free API admission row by ID."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"source-free generated-output admission row {row_id!r} is not present")
        return GeneratedSourceApiAdmissionRow(
            row_id=normalized,
            support_status=self.capability.field(f"{normalized}_support_status"),
            runtime_execution=self.capability.envelope.field_bool(
                f"{normalized}_runtime_execution"
            ),
            data_read=self.capability.envelope.field_bool(f"{normalized}_data_read"),
            write_io=self.capability.envelope.field_bool(f"{normalized}_write_io"),
            source_io_performed=self.capability.envelope.field_bool(
                f"{normalized}_source_io_performed"
            ),
            generated_source_created=self.capability.envelope.field_bool(
                f"{normalized}_generated_source_created"
            ),
            blocker_id=self.capability.field(f"{normalized}_blocker_id"),
            required_evidence=_split_csv(
                self.capability.field(f"{normalized}_required_evidence")
            ),
            claim_gate_status=self.capability.field(f"{normalized}_claim_gate_status"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{normalized}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{normalized}_external_engine_invoked"
            ),
            fallback_execution_allowed=self.capability.envelope.field_bool(
                f"{normalized}_fallback_execution_allowed"
            ),
        )


@dataclass(frozen=True, slots=True)
class GeneratedSourceEvidenceAlignmentRow:
    """One generated-source cross-surface alignment row."""

    row_id: str
    support_status: str | None
    source_free_case: str | None
    runtime_execution: bool | None
    generated_source_certificate_status: str | None
    output_native_io_certificate_status: str | None
    openlineage_facet_status: str | None
    opentelemetry_span_status: str | None
    bayesian_confidence_status: str | None
    foundry_boundary_ref: str | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine execution."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class GeneratedSourceEvidenceAlignmentReport:
    """Typed view over GAR-NOVEL-1A generated-source evidence alignment fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the generated-source evidence alignment schema version."""

        return self.capability.field("generated_source_evidence_alignment_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the generated-source evidence alignment report identifier."""

        return self.capability.field("generated_source_evidence_alignment_report_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the architecture document that owns the alignment model."""

        return self.capability.field("generated_source_evidence_alignment_docs_ref")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return alignment row IDs in stable order."""

        return _split_csv(
            self.capability.field("generated_source_evidence_alignment_row_order")
        )

    @property
    def present(self) -> bool:
        """Whether this capability exposes the GAR-NOVEL-1A alignment report."""

        return self.schema_version is not None

    @property
    def openlineage_export_enabled(self) -> bool:
        """Whether OpenLineage event export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_openlineage_export_enabled",
                False,
            )
            is True
        )

    @property
    def opentelemetry_export_enabled(self) -> bool:
        """Whether OpenTelemetry export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_opentelemetry_export_enabled",
                False,
            )
            is True
        )

    @property
    def opentelemetry_network_exporter_enabled(self) -> bool:
        """Whether an OpenTelemetry network exporter is enabled."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_opentelemetry_network_exporter_enabled",
                False,
            )
            is True
        )

    @property
    def bayesian_confidence_enabled(self) -> bool:
        """Whether Bayesian claim-confidence runtime decisioning is enabled."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_bayesian_confidence_enabled",
                False,
            )
            is True
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the alignment report and rows preserve no-fallback policy."""

        keys = (
            "generated_source_evidence_alignment_fallback_attempted",
            "generated_source_evidence_alignment_external_engine_invoked",
            "generated_source_evidence_alignment_all_rows_no_fallback_no_external_engine",
        )
        return (
            self.capability.envelope.field_bool(keys[0], True) is False
            and self.capability.envelope.field_bool(keys[1], True) is False
            and self.capability.envelope.field_bool(keys[2], False) is True
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the alignment-level claim gate status."""

        return self.capability.field("generated_source_evidence_alignment_claim_gate_status")

    def row(self, row_id: str) -> GeneratedSourceEvidenceAlignmentRow:
        """Return one generated-source evidence alignment row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(
                f"generated-source evidence alignment row {row_id!r} is not present"
            )
        prefix = f"generated_source_evidence_alignment_row_{normalized}"
        return GeneratedSourceEvidenceAlignmentRow(
            row_id=normalized,
            support_status=self.capability.field(f"{prefix}_support_status"),
            source_free_case=self.capability.field(f"{prefix}_source_free_case"),
            runtime_execution=self.capability.envelope.field_bool(
                f"{prefix}_runtime_execution"
            ),
            generated_source_certificate_status=self.capability.field(
                f"{prefix}_generated_source_certificate_status"
            ),
            output_native_io_certificate_status=self.capability.field(
                f"{prefix}_output_native_io_certificate_status"
            ),
            openlineage_facet_status=self.capability.field(
                f"{prefix}_openlineage_facet_status"
            ),
            opentelemetry_span_status=self.capability.field(
                f"{prefix}_opentelemetry_span_status"
            ),
            bayesian_confidence_status=self.capability.field(
                f"{prefix}_bayesian_confidence_status"
            ),
            foundry_boundary_ref=self.capability.field(f"{prefix}_foundry_boundary_ref"),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
        )


@dataclass(frozen=True, slots=True)
class OpenLineageFacetMappingRow:
    """One report-only ShardLoom-owned OpenLineage custom facet mapping row."""

    row_id: str
    facet_name: str | None
    facet_key: str | None
    openlineage_entity: str | None
    shardloom_evidence_fields: tuple[str, ...]
    schema_url_placeholder: str | None
    schema_version: str | None
    producer: str | None
    facet_status: str | None
    export_enabled: bool | None
    event_emitted: bool | None
    network_call_performed: bool | None
    redaction_required: bool | None
    retention_policy_required: bool | None
    claim_gate_status: str | None
    claim_boundary: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None

    @property
    def report_only_no_export(self) -> bool:
        """Whether this facet row is a schema placeholder with no export effects."""

        return (
            self.facet_status == "report_only_schema_placeholder"
            and self.export_enabled is False
            and self.event_emitted is False
            and self.network_call_performed is False
        )

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine execution."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class OpenLineageFacetMappingReport:
    """Typed view over GAR-NOVEL-1B OpenLineage facet mapping fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the report schema version."""

        return self.capability.field("openlineage_facet_mapping_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the report identifier."""

        return self.capability.field("openlineage_facet_mapping_report_id")

    @property
    def gar_id(self) -> str | None:
        """Return the GAR item that owns this report."""

        return self.capability.field("openlineage_facet_mapping_gar_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the architecture document that owns the mapping."""

        return self.capability.field("openlineage_facet_mapping_docs_ref")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return facet mapping row IDs in stable order."""

        return _split_csv(self.capability.field("openlineage_facet_mapping_row_order"))

    @property
    def present(self) -> bool:
        """Whether this capability exposes the GAR-NOVEL-1B mapping report."""

        return self.schema_version is not None

    @property
    def export_enabled(self) -> bool:
        """Whether OpenLineage export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_export_enabled",
                False,
            )
            is True
        )

    @property
    def event_emitted(self) -> bool:
        """Whether this report emitted an OpenLineage event."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_event_emitted",
                False,
            )
            is True
        )

    @property
    def network_call_performed(self) -> bool:
        """Whether this report performed a network call."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_network_call_performed",
                False,
            )
            is True
        )

    @property
    def schema_published(self) -> bool:
        """Whether public OpenLineage facet schemas have been published."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_schema_published",
                False,
            )
            is True
        )

    @property
    def all_rows_report_only(self) -> bool:
        """Whether all row mappings are report-only no-export placeholders."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_all_rows_report_only",
                False,
            )
            is True
            and all(self.row(row_id).report_only_no_export for row_id in self.row_order)
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the report and all rows preserve no-fallback policy."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the mapping-level claim gate status."""

        return self.capability.field("openlineage_facet_mapping_claim_gate_status")

    def row(self, row_id: str) -> OpenLineageFacetMappingRow:
        """Return one OpenLineage facet mapping row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"OpenLineage facet mapping row {row_id!r} is not present")
        prefix = f"openlineage_facet_mapping_row_{normalized}"
        return OpenLineageFacetMappingRow(
            row_id=normalized,
            facet_name=self.capability.field(f"{prefix}_facet_name"),
            facet_key=self.capability.field(f"{prefix}_facet_key"),
            openlineage_entity=self.capability.field(f"{prefix}_openlineage_entity"),
            shardloom_evidence_fields=_split_csv(
                self.capability.field(f"{prefix}_shardloom_evidence_fields")
            ),
            schema_url_placeholder=self.capability.field(
                f"{prefix}_schema_url_placeholder"
            ),
            schema_version=self.capability.field(f"{prefix}_schema_version"),
            producer=self.capability.field(f"{prefix}_producer"),
            facet_status=self.capability.field(f"{prefix}_facet_status"),
            export_enabled=self.capability.envelope.field_bool(
                f"{prefix}_export_enabled"
            ),
            event_emitted=self.capability.envelope.field_bool(
                f"{prefix}_event_emitted"
            ),
            network_call_performed=self.capability.envelope.field_bool(
                f"{prefix}_network_call_performed"
            ),
            redaction_required=self.capability.envelope.field_bool(
                f"{prefix}_redaction_required"
            ),
            retention_policy_required=self.capability.envelope.field_bool(
                f"{prefix}_retention_policy_required"
            ),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
        )


@dataclass(frozen=True, slots=True)
class OpenTelemetryTraceExportSpanRow:
    """One report-only OpenTelemetry span mapping row."""

    row_id: str
    span_name: str | None
    span_kind: str | None
    timing_fields: tuple[str, ...]
    shardloom_attribute_allowlist: tuple[str, ...]
    redaction_policy: str | None
    sensitive_fields: tuple[str, ...]
    metric_refs: tuple[str, ...]
    span_status: str | None
    export_enabled: bool | None
    span_emitted: bool | None
    metric_emitted: bool | None
    log_emitted: bool | None
    network_exporter_enabled: bool | None
    redaction_required: bool | None
    retention_policy_required: bool | None
    claim_gate_status: str | None
    claim_boundary: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None

    @property
    def report_only_no_export(self) -> bool:
        """Whether this row is a non-emitting report-only span placeholder."""

        return (
            self.span_status == "report_only_not_emitted"
            and self.export_enabled is False
            and self.span_emitted is False
            and self.metric_emitted is False
            and self.log_emitted is False
            and self.network_exporter_enabled is False
        )

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine execution."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class OpenTelemetryTraceExportContractReport:
    """Typed view over GAR-NOVEL-1C OpenTelemetry trace-export contract fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the OpenTelemetry trace-export contract schema version."""

        return self.capability.field("opentelemetry_trace_export_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the report identifier."""

        return self.capability.field("opentelemetry_trace_export_report_id")

    @property
    def gar_id(self) -> str | None:
        """Return the GAR item that owns this report."""

        return self.capability.field("opentelemetry_trace_export_gar_id")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return span mapping row IDs in stable order."""

        return _split_csv(self.capability.field("opentelemetry_trace_export_row_order"))

    @property
    def present(self) -> bool:
        """Whether this capability exposes the GAR-NOVEL-1C contract."""

        return self.schema_version is not None

    @property
    def trace_export_enabled(self) -> bool:
        """Whether trace export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_trace_export_enabled",
                False,
            )
            is True
        )

    @property
    def metric_export_enabled(self) -> bool:
        """Whether metric export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_metric_export_enabled",
                False,
            )
            is True
        )

    @property
    def log_export_enabled(self) -> bool:
        """Whether log export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_log_export_enabled",
                False,
            )
            is True
        )

    @property
    def network_exporter_enabled(self) -> bool:
        """Whether any network exporter is enabled."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_network_exporter_enabled",
                False,
            )
            is True
        )

    @property
    def otlp_exporter_configured(self) -> bool:
        """Whether an OTLP exporter is configured."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_otlp_exporter_configured",
                False,
            )
            is True
        )

    @property
    def trace_emitted(self) -> bool:
        """Whether this report emitted trace data."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_trace_emitted",
                False,
            )
            is True
        )

    @property
    def network_call_performed(self) -> bool:
        """Whether this report performed a network call."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_network_call_performed",
                False,
            )
            is True
        )

    @property
    def all_rows_report_only(self) -> bool:
        """Whether all rows are report-only non-exporting span placeholders."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_all_rows_report_only",
                False,
            )
            is True
            and all(self.row(row_id).report_only_no_export for row_id in self.row_order)
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the report and all rows preserve no-fallback policy."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def no_export_side_effects(self) -> bool:
        """Whether the report has no exporter/backend/runtime side effects."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_no_export_side_effects",
                False,
            )
            is True
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the mapping-level claim gate status."""

        return self.capability.field("opentelemetry_trace_export_claim_gate_status")

    def row(self, row_id: str) -> OpenTelemetryTraceExportSpanRow:
        """Return one OpenTelemetry span mapping row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"OpenTelemetry trace export row {row_id!r} is not present")
        prefix = f"opentelemetry_trace_export_span_{normalized}"
        return OpenTelemetryTraceExportSpanRow(
            row_id=normalized,
            span_name=self.capability.field(f"{prefix}_span_name"),
            span_kind=self.capability.field(f"{prefix}_span_kind"),
            timing_fields=_split_csv(self.capability.field(f"{prefix}_timing_fields")),
            shardloom_attribute_allowlist=_split_csv(
                self.capability.field(f"{prefix}_shardloom_attribute_allowlist")
            ),
            redaction_policy=self.capability.field(f"{prefix}_redaction_policy"),
            sensitive_fields=_split_csv(self.capability.field(f"{prefix}_sensitive_fields")),
            metric_refs=_split_csv(self.capability.field(f"{prefix}_metric_refs")),
            span_status=self.capability.field(f"{prefix}_span_status"),
            export_enabled=self.capability.envelope.field_bool(
                f"{prefix}_export_enabled"
            ),
            span_emitted=self.capability.envelope.field_bool(f"{prefix}_span_emitted"),
            metric_emitted=self.capability.envelope.field_bool(
                f"{prefix}_metric_emitted"
            ),
            log_emitted=self.capability.envelope.field_bool(f"{prefix}_log_emitted"),
            network_exporter_enabled=self.capability.envelope.field_bool(
                f"{prefix}_network_exporter_enabled"
            ),
            redaction_required=self.capability.envelope.field_bool(
                f"{prefix}_redaction_required"
            ),
            retention_policy_required=self.capability.envelope.field_bool(
                f"{prefix}_retention_policy_required"
            ),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
        )
