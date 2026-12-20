# SPDX-License-Identifier: Apache-2.0
"""Load report families only when a caller requests one of their views."""

from __future__ import annotations

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._client_ingest import (
        VortexIngestSmokeReport as VortexIngestSmokeReport,
        LocalVortexPrimitiveSmokeReport as LocalVortexPrimitiveSmokeReport,
        CompatibilitySourcePlan as CompatibilitySourcePlan,
        CompatibilitySourceSmokeReport as CompatibilitySourceSmokeReport,
        WorkflowReadinessPlan as WorkflowReadinessPlan,
        WorkflowReadinessSmokeReport as WorkflowReadinessSmokeReport,
    )
    from ._client_planning import (
        PublicWorkflowRoute as PublicWorkflowRoute,
        EngineSelectionPlan as EngineSelectionPlan,
        EngineCapabilityMatrix as EngineCapabilityMatrix,
        WorkloadCertificationDossier as WorkloadCertificationDossier,
        ClaimGateCloseoutReport as ClaimGateCloseoutReport,
        EvidenceAwareOptimizerTraceReport as EvidenceAwareOptimizerTraceReport,
        SessionCacheSmokeReport as SessionCacheSmokeReport,
    )
    from ._client_capability import (
        ComputeCapabilityRow as ComputeCapabilityRow,
        OperatorFamilyCoverageRow as OperatorFamilyCoverageRow,
        NativeVortexAdmissionLane as NativeVortexAdmissionLane,
        PreparedVortexScanPushdownRow as PreparedVortexScanPushdownRow,
        NativeUnsupportedCoverageRow as NativeUnsupportedCoverageRow,
        PredicateDtypeCoverageRow as PredicateDtypeCoverageRow,
        MaterializationPolicyRow as MaterializationPolicyRow,
        ProductionUnsupportedDiagnosticRow as ProductionUnsupportedDiagnosticRow,
        RunsTodaySupportRow as RunsTodaySupportRow,
        RunsTodaySupportMatrix as RunsTodaySupportMatrix,
        ComputeCapabilityMatrix as ComputeCapabilityMatrix,
        SemanticConformanceRow as SemanticConformanceRow,
        SemanticConformanceSuite as SemanticConformanceSuite,
    )
    from ._client_evidence import (
        CommandMetadataReport as CommandMetadataReport,
        EvidenceSchemaRegistryReport as EvidenceSchemaRegistryReport,
        ExecutionEvidenceSlot as ExecutionEvidenceSlot,
        ExecutionResultEnvelopeView as ExecutionResultEnvelopeView,
    )
    from ._client_remote import (
        _RestApiSurfaceParityMixin as _RestApiSurfaceParityMixin,
        RestApiContractPlan as RestApiContractPlan,
        RestApiDiscoveryContract as RestApiDiscoveryContract,
        RestApiPlanPreview as RestApiPlanPreview,
        RestApiLocalLifecycle as RestApiLocalLifecycle,
        RestApiEventStream as RestApiEventStream,
        RestApiSecurityGovernance as RestApiSecurityGovernance,
        RestApiDataPlane as RestApiDataPlane,
    )
    from ._client_live import (
        LiveChangeContractPlan as LiveChangeContractPlan,
        LiveFixtureRunReport as LiveFixtureRunReport,
        HybridOverlayRunReport as HybridOverlayRunReport,
        LiveHybridStateTransitionReport as LiveHybridStateTransitionReport,
        LiveHybridDurableCheckpointReport as LiveHybridDurableCheckpointReport,
        LocalDistributedFixtureRunReport as LocalDistributedFixtureRunReport,
        PythonClientSmokeReport as PythonClientSmokeReport,
    )

# One public name has one implementation owner. No report constructor is
# run during import or discovery. Keep old client imports valid as well.
_OWNERS = {
    "VortexIngestSmokeReport": "_client_ingest",
    "LocalVortexPrimitiveSmokeReport": "_client_ingest",
    "CompatibilitySourcePlan": "_client_ingest",
    "CompatibilitySourceSmokeReport": "_client_ingest",
    "WorkflowReadinessPlan": "_client_ingest",
    "WorkflowReadinessSmokeReport": "_client_ingest",
    "PublicWorkflowRoute": "_client_planning",
    "EngineSelectionPlan": "_client_planning",
    "EngineCapabilityMatrix": "_client_planning",
    "WorkloadCertificationDossier": "_client_planning",
    "ClaimGateCloseoutReport": "_client_planning",
    "EvidenceAwareOptimizerTraceReport": "_client_planning",
    "SessionCacheSmokeReport": "_client_planning",
    "ComputeCapabilityRow": "_client_capability",
    "OperatorFamilyCoverageRow": "_client_capability",
    "NativeVortexAdmissionLane": "_client_capability",
    "PreparedVortexScanPushdownRow": "_client_capability",
    "NativeUnsupportedCoverageRow": "_client_capability",
    "PredicateDtypeCoverageRow": "_client_capability",
    "MaterializationPolicyRow": "_client_capability",
    "ProductionUnsupportedDiagnosticRow": "_client_capability",
    "RunsTodaySupportRow": "_client_capability",
    "RunsTodaySupportMatrix": "_client_capability",
    "ComputeCapabilityMatrix": "_client_capability",
    "SemanticConformanceRow": "_client_capability",
    "SemanticConformanceSuite": "_client_capability",
    "CommandMetadataReport": "_client_evidence",
    "EvidenceSchemaRegistryReport": "_client_evidence",
    "ExecutionEvidenceSlot": "_client_evidence",
    "ExecutionResultEnvelopeView": "_client_evidence",
    "_RestApiSurfaceParityMixin": "_client_remote",
    "RestApiContractPlan": "_client_remote",
    "RestApiDiscoveryContract": "_client_remote",
    "RestApiPlanPreview": "_client_remote",
    "RestApiLocalLifecycle": "_client_remote",
    "RestApiEventStream": "_client_remote",
    "RestApiSecurityGovernance": "_client_remote",
    "RestApiDataPlane": "_client_remote",
    "LiveChangeContractPlan": "_client_live",
    "LiveFixtureRunReport": "_client_live",
    "HybridOverlayRunReport": "_client_live",
    "LiveHybridStateTransitionReport": "_client_live",
    "LiveHybridDurableCheckpointReport": "_client_live",
    "LocalDistributedFixtureRunReport": "_client_live",
    "PythonClientSmokeReport": "_client_live",
}
__all__ = tuple(name for name in _OWNERS if not name.startswith("_"))


def __getattr__(name: str) -> object:
    module = _OWNERS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(f".{module}", __package__), name)
    globals()[name] = value
    return value
