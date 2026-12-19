# SPDX-License-Identifier: Apache-2.0
"""Resolve context reports by family only when the corresponding operation needs one."""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from ._exports import deferred_exports as _deferred_exports


def _normalize_scope_name(scope: str) -> str:
    normalized = scope.strip().lower().replace("_", "-")
    if normalized == "sql-support":
        return "sql"
    return normalized


def _split_csv(value: str | None) -> tuple[str, ...]:
    if value is None:
        return ()
    return tuple(part.strip() for part in value.split(",") if part.strip())


if _TYPE_CHECKING:
    from ._context_capabilities import (
        CapabilityPosture as CapabilityPosture, DataFrameMethodCapability as DataFrameMethodCapability,
        DataFrameMethodCapabilityMatrix as DataFrameMethodCapabilityMatrix,
        DataFrameFutureContractClassification as DataFrameFutureContractClassification,
        DataFrameFutureContractClassificationMatrix as DataFrameFutureContractClassificationMatrix,
        CapabilityView as CapabilityView, ContextCapabilities as ContextCapabilities,
    )
    from ._context_outputs import (
        GeneratedObjectStoreOutputReport as GeneratedObjectStoreOutputReport,
        GeneratedPartitionedObjectStoreOutputReport as GeneratedPartitionedObjectStoreOutputReport,
        FoundryGeneratedOutputReport as FoundryGeneratedOutputReport,
    )
    from ._context_routes import (
        UserSurfaceGraduationRow as UserSurfaceGraduationRow,
        UserSurfaceGraduationMatrix as UserSurfaceGraduationMatrix, FrontDoorParityRow as FrontDoorParityRow,
        FrontDoorParityMatrix as FrontDoorParityMatrix,
        FrontDoorSemanticSurfaceRow as FrontDoorSemanticSurfaceRow,
        FrontDoorSemanticSurfaceMatrix as FrontDoorSemanticSurfaceMatrix,
        UserRouteCapabilityRow as UserRouteCapabilityRow, PublicFrontDoorRouteRow as PublicFrontDoorRouteRow,
        PublicRouteReuseMatrixRow as PublicRouteReuseMatrixRow,
        UserRouteCapabilityReport as UserRouteCapabilityReport,
        LocalVortexPrimitiveRouteRow as LocalVortexPrimitiveRouteRow,
        LocalVortexPrimitiveRouteReport as LocalVortexPrimitiveRouteReport,
        SourcePreparedStateScopeReport as SourcePreparedStateScopeReport,
        LocalOutputSinkScopeReport as LocalOutputSinkScopeReport,
        ETLWorkflowCapabilityRow as ETLWorkflowCapabilityRow,
        ETLWorkflowCapabilityMatrix as ETLWorkflowCapabilityMatrix,
        V1_FRONT_DOOR_SCOPE_DOCUMENT as V1_FRONT_DOOR_SCOPE_DOCUMENT,
        V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS as V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS,
        V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS as V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS,
        V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS as V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS,
        V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS as V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS,
        V1_VORTEX_RUNTIME_SCOPE_DOCUMENT as V1_VORTEX_RUNTIME_SCOPE_DOCUMENT,
        V1_VORTEX_SUPPORTED_STARTING_STATES as V1_VORTEX_SUPPORTED_STARTING_STATES,
        V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS as V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS,
        V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS as V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS,
        V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS as V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS,
        V1_VORTEX_FEATURE_PROFILE_DECISION as V1_VORTEX_FEATURE_PROFILE_DECISION,
        V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT as V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT,
        V1_SOURCE_PREPARED_CANONICAL_ROUTE as V1_SOURCE_PREPARED_CANONICAL_ROUTE,
        V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS as V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS,
        V1_SOURCE_PREPARED_ROUTE_IDS as V1_SOURCE_PREPARED_ROUTE_IDS,
        V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS as V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS,
        V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS as V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS,
        V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS as V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS,
        V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS as V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS,
        PUBLIC_ROUTE_REUSE_MATRIX_SPINE as PUBLIC_ROUTE_REUSE_MATRIX_SPINE,
        PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION as PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION,
        PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS as PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS,
        V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT as V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT,
        V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS as V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS,
        V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS as V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS,
        V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS as V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS,
        V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS as V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS,
        V1_LOCAL_OUTPUT_SINK_ROUTE_IDS as V1_LOCAL_OUTPUT_SINK_ROUTE_IDS,
        V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS as V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS,
        V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS as V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS,
        V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS as V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS,
        V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS as V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS,
    )
    from ._context_evidence import (
        GeneratedSourceCaseCapability as GeneratedSourceCaseCapability,
        GeneratedSourceCertificateContract as GeneratedSourceCertificateContract,
        GeneratedSourceApiAdmissionRow as GeneratedSourceApiAdmissionRow,
        GeneratedSourceApiAdmissionMatrix as GeneratedSourceApiAdmissionMatrix,
        GeneratedSourceEvidenceAlignmentRow as GeneratedSourceEvidenceAlignmentRow,
        GeneratedSourceEvidenceAlignmentReport as GeneratedSourceEvidenceAlignmentReport,
        OpenLineageFacetMappingRow as OpenLineageFacetMappingRow,
        OpenLineageFacetMappingReport as OpenLineageFacetMappingReport,
        OpenTelemetryTraceExportSpanRow as OpenTelemetryTraceExportSpanRow,
        OpenTelemetryTraceExportContractReport as OpenTelemetryTraceExportContractReport,
    )
    from ._context_compatibility import (
        UniversalCompatibilityRow as UniversalCompatibilityRow,
        SourceFreeGeneratedOutputCompatibilityRow as SourceFreeGeneratedOutputCompatibilityRow,
        SourceFreeGeneratedOutputCompatibilityContract as SourceFreeGeneratedOutputCompatibilityContract,
        ObjectStoreAdmissionLadderRow as ObjectStoreAdmissionLadderRow,
        ObjectStoreAdmissionLadder as ObjectStoreAdmissionLadder,
        TableFormatBoundaryMatrixRow as TableFormatBoundaryMatrixRow,
        TableFormatBoundaryMatrix as TableFormatBoundaryMatrix,
        DatabaseWarehouseBoundaryMatrixRow as DatabaseWarehouseBoundaryMatrixRow,
        DatabaseWarehouseBoundaryMatrix as DatabaseWarehouseBoundaryMatrix,
        UniversalCompatibilityScoreboard as UniversalCompatibilityScoreboard,
        WrapperConnectorRegistryRow as WrapperConnectorRegistryRow,
        WrapperConnectorRegistry as WrapperConnectorRegistry,
        DataFrameNotebookPackageReadinessRow as DataFrameNotebookPackageReadinessRow,
        DataFrameNotebookPackageReadinessReport as DataFrameNotebookPackageReadinessReport,
    )

_REPORTS = {
    **dict.fromkeys((
        "CapabilityPosture", "DataFrameMethodCapability", "DataFrameMethodCapabilityMatrix",
        "DataFrameFutureContractClassification", "DataFrameFutureContractClassificationMatrix",
        "CapabilityView", "ContextCapabilities",
    ), "_context_capabilities"),
    **dict.fromkeys((
        "GeneratedObjectStoreOutputReport", "GeneratedPartitionedObjectStoreOutputReport",
        "FoundryGeneratedOutputReport",
    ), "_context_outputs"),
    **dict.fromkeys((
        "UserSurfaceGraduationRow", "UserSurfaceGraduationMatrix", "FrontDoorParityRow",
        "FrontDoorParityMatrix", "FrontDoorSemanticSurfaceRow", "FrontDoorSemanticSurfaceMatrix",
        "UserRouteCapabilityRow", "PublicFrontDoorRouteRow", "PublicRouteReuseMatrixRow",
        "UserRouteCapabilityReport", "LocalVortexPrimitiveRouteRow",
        "LocalVortexPrimitiveRouteReport", "SourcePreparedStateScopeReport",
        "LocalOutputSinkScopeReport", "ETLWorkflowCapabilityRow", "ETLWorkflowCapabilityMatrix",
        "V1_FRONT_DOOR_SCOPE_DOCUMENT", "V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS",
        "V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS", "V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS",
        "V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS", "V1_VORTEX_RUNTIME_SCOPE_DOCUMENT",
        "V1_VORTEX_SUPPORTED_STARTING_STATES", "V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS",
        "V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS", "V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS",
        "V1_VORTEX_FEATURE_PROFILE_DECISION", "V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT",
        "V1_SOURCE_PREPARED_CANONICAL_ROUTE", "V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS",
        "V1_SOURCE_PREPARED_ROUTE_IDS", "V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS",
        "V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS", "V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS",
        "V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS", "PUBLIC_ROUTE_REUSE_MATRIX_SPINE",
        "PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION", "PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS",
        "V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT", "V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS",
        "V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS",
        "V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS",
        "V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS", "V1_LOCAL_OUTPUT_SINK_ROUTE_IDS",
        "V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS", "V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS",
        "V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS",
        "V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS",
    ), "_context_routes"),
    **dict.fromkeys((
        "GeneratedSourceCaseCapability", "GeneratedSourceCertificateContract",
        "GeneratedSourceApiAdmissionRow", "GeneratedSourceApiAdmissionMatrix",
        "GeneratedSourceEvidenceAlignmentRow", "GeneratedSourceEvidenceAlignmentReport",
        "OpenLineageFacetMappingRow", "OpenLineageFacetMappingReport",
        "OpenTelemetryTraceExportSpanRow", "OpenTelemetryTraceExportContractReport",
    ), "_context_evidence"),
    **dict.fromkeys((
        "UniversalCompatibilityRow", "SourceFreeGeneratedOutputCompatibilityRow",
        "SourceFreeGeneratedOutputCompatibilityContract", "ObjectStoreAdmissionLadderRow",
        "ObjectStoreAdmissionLadder", "TableFormatBoundaryMatrixRow", "TableFormatBoundaryMatrix",
        "DatabaseWarehouseBoundaryMatrixRow", "DatabaseWarehouseBoundaryMatrix",
        "UniversalCompatibilityScoreboard", "WrapperConnectorRegistryRow",
        "WrapperConnectorRegistry", "DataFrameNotebookPackageReadinessRow",
        "DataFrameNotebookPackageReadinessReport",
    ), "_context_compatibility"),
}

__getattr__, __dir__, __all__ = _deferred_exports(globals(), _REPORTS)
