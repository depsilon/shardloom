# SPDX-License-Identifier: Apache-2.0
"""Single lazy-export authority for the ShardLoom Python package."""

from __future__ import annotations

from importlib import import_module
from types import MappingProxyType
from typing import Callable, Final, Mapping

# Each entry preserves the historical top-level source module and declares its audience.
# The testing audience contains maintainer/report surfaces retained for compatibility.
LEGACY_EXPORTS: Final = MappingProxyType({
    "abs": ("query", "application"),
    "all_source": ("query", "application"),
    "any_source": ("query", "application"),
    "array": ("query", "application"),
    "byte_length": ("query", "application"),
    "calendar": ("query", "application"),
    "CapabilityPosture": ("context", "diagnostics"),
    "CapabilityView": ("context", "diagnostics"),
    "case_when": ("query", "application"),
    "ceil": ("query", "application"),
    "ClaimGateCloseoutReport": ("client", "testing"),
    "ClaimSummary": ("models", "diagnostics"),
    "col": ("query", "application"),
    "column": ("query", "application"),
    "column_transform": ("query", "application"),
    "ColumnExpression": ("query", "application"),
    "CommandMetadataReport": ("client", "diagnostics"),
    "CompatibilitySourcePlan": ("client", "testing"),
    "CompatibilitySourceSmokeReport": ("client", "testing"),
    "ComplexProjectionExpression": ("query", "application"),
    "ComputeCapabilityMatrix": ("client", "diagnostics"),
    "ComputeCapabilityRow": ("client", "diagnostics"),
    "concat": ("query", "application"),
    "context": ("context", "application"),
    "ContextCapabilities": ("context", "diagnostics"),
    "count_distinct": ("query", "application"),
    "DatabaseWarehouseBoundaryMatrix": ("context", "testing"),
    "DatabaseWarehouseBoundaryMatrixRow": ("context", "testing"),
    "dataframe_generated_with_column": ("query", "testing"),
    "dataframe_source_free_projection": ("query", "testing"),
    "DataFrameFutureContractClassification": ("context", "testing"),
    "DataFrameFutureContractClassificationMatrix": ("context", "testing"),
    "DataFrameMethodCapability": ("context", "diagnostics"),
    "DataFrameMethodCapabilityMatrix": ("context", "diagnostics"),
    "DataFrameNotebookPackageReadinessReport": ("context", "testing"),
    "DataFrameNotebookPackageReadinessRow": ("context", "testing"),
    "DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS": ("client", "testing"),
    "dense_rank": ("query", "application"),
    "Diagnostic": ("models", "application"),
    "EngineCapabilityMatrix": ("client", "diagnostics"),
    "EngineSelectionPlan": ("client", "diagnostics"),
    "ETL_INPUT_FORMATS": ("client", "diagnostics"),
    "ETLWorkflowCapabilityMatrix": ("context", "testing"),
    "ETLWorkflowCapabilityRow": ("context", "testing"),
    "EvidenceAwareOptimizerTraceReport": ("client", "diagnostics"),
    "EvidenceSchemaRegistryReport": ("client", "diagnostics"),
    "EvidenceSummary": ("models", "diagnostics"),
    "ExecutionEvidenceSlot": ("client", "diagnostics"),
    "ExecutionResourceLimits": ("execution_resources", "application"),
    "ExecutionResources": ("execution_resources", "application"),
    "ExecutionResultEnvelopeView": ("client", "diagnostics"),
    "exists_source": ("query", "application"),
    "FallbackStatus": ("models", "diagnostics"),
    "FieldEntry": ("models", "diagnostics"),
    "fixture_double_i64": ("query", "testing"),
    "floor": ("query", "application"),
    "FoundryGeneratedOutputReport": ("context", "testing"),
    "from_arrow_ipc": ("query", "application"),
    "from_arrow_table": ("query", "application"),
    "from_base64": ("query", "application"),
    "from_batches": ("query", "application"),
    "from_pandas": ("query", "application"),
    "from_rows": ("query", "application"),
    "from_vortex_ipc": ("query", "application"),
    "FrontDoorParityMatrix": ("context", "testing"),
    "FrontDoorParityRow": ("context", "testing"),
    "FrontDoorSemanticSurfaceMatrix": ("context", "testing"),
    "FrontDoorSemanticSurfaceRow": ("context", "testing"),
    "GeneratedObjectStoreOutputReport": ("context", "testing"),
    "GeneratedPartitionedObjectStoreOutputReport": ("context", "testing"),
    "GeneratedSourceApiAdmissionMatrix": ("context", "testing"),
    "GeneratedSourceApiAdmissionRow": ("context", "testing"),
    "GeneratedSourceCaseCapability": ("context", "testing"),
    "GeneratedSourceCertificateContract": ("context", "testing"),
    "GeneratedSourceEvidenceAlignmentReport": ("context", "testing"),
    "GeneratedSourceEvidenceAlignmentRow": ("context", "testing"),
    "GroupedLazyFrame": ("query", "application"),
    "HybridOverlayRunReport": ("client", "testing"),
    "interval_days": ("query", "application"),
    "interval_hours": ("query", "application"),
    "interval_minutes": ("query", "application"),
    "interval_seconds": ("query", "application"),
    "IntervalLiteral": ("query", "application"),
    "LazyFrame": ("query", "application"),
    "left": ("query", "application"),
    "length": ("query", "application"),
    "literal_table": ("query", "application"),
    "LiveChangeContractPlan": ("client", "testing"),
    "LiveFixtureRunReport": ("client", "testing"),
    "LiveHybridDurableCheckpointReport": ("client", "testing"),
    "LiveHybridStateTransitionReport": ("client", "testing"),
    "LocalDistributedFixtureRunReport": ("client", "testing"),
    "LocalFileFingerprint": ("session", "diagnostics"),
    "LocalOutputSinkScopeReport": ("context", "testing"),
    "LocalVortexPrimitiveRouteReport": ("context", "testing"),
    "LocalVortexPrimitiveRouteRow": ("context", "testing"),
    "LocalVortexPrimitiveSmokeReport": ("client", "testing"),
    "NativeUnsupportedCoverageRow": ("client", "diagnostics"),
    "NativeVortexAdmissionLane": ("client", "diagnostics"),
    "not_exists_source": ("query", "application"),
    "null_if": ("query", "application"),
    "ObjectStoreAdmissionLadder": ("context", "testing"),
    "ObjectStoreAdmissionLadderRow": ("context", "testing"),
    "OpenLineageFacetMappingReport": ("context", "testing"),
    "OpenLineageFacetMappingRow": ("context", "testing"),
    "OpenTelemetryTraceExportContractReport": ("context", "testing"),
    "OpenTelemetryTraceExportSpanRow": ("context", "testing"),
    "OperatorFamilyCoverageRow": ("client", "diagnostics"),
    "outer": ("query", "application"),
    "OutputEnvelope": ("models", "diagnostics"),
    "plan_transform": ("query", "application"),
    "PredicateDtypeCoverageRow": ("client", "diagnostics"),
    "PredicateExpression": ("query", "application"),
    "PreparedVortexScanPushdownRow": ("client", "diagnostics"),
    "ProductionUnsupportedDiagnosticRow": ("client", "diagnostics"),
    "PublicWorkflowExecution": ("client", "diagnostics"),
    "PublicWorkflowRoute": ("client", "diagnostics"),
    "PythonClientSmokeReport": ("client", "testing"),
    "quickstart_proof": ("quickstart", "testing"),
    "QuickstartProofReport": ("quickstart", "testing"),
    "range": ("query", "application"),
    "rank": ("query", "application"),
    "read": ("query", "application"),
    "read_arrow_ipc": ("query", "application"),
    "read_avro": ("query", "application"),
    "read_csv": ("query", "application"),
    "read_json": ("query", "application"),
    "read_orc": ("query", "application"),
    "read_parquet": ("query", "application"),
    "read_vortex": ("query", "application"),
    "replace": ("query", "application"),
    "RestApiContractPlan": ("client", "testing"),
    "RestApiDataPlane": ("client", "testing"),
    "RestApiDiscoveryContract": ("client", "testing"),
    "RestApiEventStream": ("client", "testing"),
    "RestApiLocalLifecycle": ("client", "testing"),
    "RestApiPlanPreview": ("client", "testing"),
    "RestApiSecurityGovernance": ("client", "testing"),
    "ResultBatch": ("_batches", "application"),
    "ResultBatchIterator": ("_batches", "application"),
    "right": ("query", "application"),
    "round": ("query", "application"),
    "row_in": ("query", "application"),
    "row_in_source": ("query", "application"),
    "row_not_in": ("query", "application"),
    "row_not_in_source": ("query", "application"),
    "row_number": ("query", "application"),
    "row_transform": ("query", "application"),
    "RunsTodaySupportMatrix": ("client", "testing"),
    "RunsTodaySupportRow": ("client", "testing"),
    "RuntimeActivationSummary": ("models", "diagnostics"),
    "RuntimeEnvelopeValidationIssue": ("models", "diagnostics"),
    "RuntimeEnvelopeValidationReport": ("models", "diagnostics"),
    "scalar_subquery": ("query", "application"),
    "SemanticConformanceRow": ("client", "testing"),
    "SemanticConformanceSuite": ("client", "testing"),
    "sequence": ("query", "application"),
    "session": ("context", "diagnostics"),
    "SessionCacheSmokeReport": ("client", "testing"),
    "SessionPreparedState": ("session", "diagnostics"),
    "SessionSqlResult": ("session", "diagnostics"),
    "SHARDLOOM_MAX_PARALLELISM_ENV": ("runtime_defaults", "testing"),
    "SHARDLOOM_MEMORY_BYTES_ENV": ("runtime_defaults", "testing"),
    "SHARDLOOM_MEMORY_GB_ENV": ("runtime_defaults", "testing"),
    "ShardLoomBinaryNotFoundError": ("errors", "application"),
    "ShardLoomClient": ("client", "diagnostics"),
    "ShardLoomCommandError": ("errors", "application"),
    "ShardLoomContext": ("context", "application"),
    "ShardLoomProtocolError": ("errors", "application"),
    "ShardLoomResourceConfigurationError": ("execution_resources", "application"),
    "ShardLoomSession": ("session", "diagnostics"),
    "SourceFreeGeneratedOutputCompatibilityContract": ("context", "testing"),
    "SourceFreeGeneratedOutputCompatibilityRow": ("context", "testing"),
    "SourcePreparedStateScopeReport": ("context", "testing"),
    "sql": ("query", "application"),
    "sql_literal_select": ("query", "testing"),
    "sql_values": ("query", "testing"),
    "struct": ("query", "application"),
    "substr": ("query", "application"),
    "substring": ("query", "application"),
    "TableFormatBoundaryMatrix": ("context", "testing"),
    "TableFormatBoundaryMatrixRow": ("context", "testing"),
    "try_cast": ("query", "application"),
    "typed_scalar_udf": ("query", "application"),
    "unhex": ("query", "application"),
    "UniversalCompatibilityRow": ("context", "testing"),
    "UniversalCompatibilityScoreboard": ("context", "testing"),
    "UnsupportedWorkflowOperationReport": ("query", "diagnostics"),
    "UnsupportedWorkflowReport": ("query", "diagnostics"),
    "UserRouteCapabilityReport": ("context", "testing"),
    "UserRouteCapabilityRow": ("context", "testing"),
    "UserSurfaceGraduationMatrix": ("context", "testing"),
    "UserSurfaceGraduationRow": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_ROUTE_IDS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS": ("context", "testing"),
    "V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS": ("context", "testing"),
    "V1_SOURCE_PREPARED_CANONICAL_ROUTE": ("context", "testing"),
    "V1_SOURCE_PREPARED_GENERATED_ROUTE_IDS": ("context", "testing"),
    "V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS": ("context", "testing"),
    "V1_SOURCE_PREPARED_INTERNAL_SMOKE_ROUTE": ("context", "testing"),
    "V1_SOURCE_PREPARED_INTERNAL_SMOKE_ROUTE_IDS": ("context", "testing"),
    "V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS": ("context", "testing"),
    "V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS": ("context", "testing"),
    "V1_SOURCE_PREPARED_ROUTE_IDS": ("context", "testing"),
    "V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT": ("context", "testing"),
    "V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS": ("context", "testing"),
    "V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS": ("context", "testing"),
    "V1_VORTEX_FEATURE_PROFILE_DECISION": ("context", "testing"),
    "V1_VORTEX_RUNTIME_SCOPE_DOCUMENT": ("context", "testing"),
    "V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS": ("context", "testing"),
    "V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS": ("context", "testing"),
    "V1_VORTEX_SUPPORTED_STARTING_STATES": ("context", "testing"),
    "V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS": ("context", "testing"),
    "validate_runtime_execution_envelope": ("models", "diagnostics"),
    "validate_runtime_execution_fields": ("models", "diagnostics"),
    "VortexIngestSmokeReport": ("client", "testing"),
    "VortexWorkflowExecutionReport": ("query", "diagnostics"),
    "WindowExpression": ("query", "application"),
    "WorkflowCertificationReport": ("query", "testing"),
    "WorkflowColumnTransform": ("query", "diagnostics"),
    "WorkflowDataQualityCheckResult": ("query", "testing"),
    "WorkflowDataQualityReport": ("query", "testing"),
    "WorkflowNotebookPreview": ("query", "testing"),
    "WorkflowOperation": ("query", "testing"),
    "WorkflowPlanTransform": ("query", "diagnostics"),
    "WorkflowProfileReport": ("query", "diagnostics"),
    "WorkflowQuarantineReport": ("query", "testing"),
    "WorkflowReadinessPlan": ("client", "testing"),
    "WorkflowReadinessSmokeReport": ("client", "testing"),
    "WorkflowRowTransform": ("query", "diagnostics"),
    "WorkflowSchemaField": ("query", "diagnostics"),
    "WorkflowSchemaMismatch": ("query", "diagnostics"),
    "WorkflowSchemaReport": ("query", "diagnostics"),
    "WorkflowSchemaValidationReport": ("query", "diagnostics"),
    "WorkflowSource": ("query", "testing"),
    "WorkloadCertificationDossier": ("client", "testing"),
})

STALE_EXPORTS: Final = frozenset({
    "V1_SOURCE_PREPARED_GENERATED_ROUTE_IDS",
    "V1_SOURCE_PREPARED_INTERNAL_SMOKE_ROUTE",
    "V1_SOURCE_PREPARED_INTERNAL_SMOKE_ROUTE_IDS",
})

EXPORTS: Final = MappingProxyType({
    **{
        name: export
        for name, export in LEGACY_EXPORTS.items()
        if name not in STALE_EXPORTS
    },
    "__version__": ("_version", "application"),
    "BatchFunction": ("_batch_function", "application"),
    "BatchFunctionRegistry": ("_batch_function", "application"),
    "Result": ("query", "application"),
    "from_result": ("query", "application"),
    "read_tsv": ("query", "application"),
    "ResultType": ("_result_schema", "application"),
    "Window": ("_window", "application"),
    "WindowSpec": ("_window", "application"),
    "ShardLoomError": ("errors", "application"),
    "ShardLoomInstallationError": ("errors", "application"),
    "ShardLoomClosedError": ("errors", "application"),
    "ShardLoomTimeoutError": ("errors", "application"),
})

NAMESPACE_MODULES: Final = frozenset({"native", "diagnostics", "testing", "functions", "types", "adbc", "dbapi", "notebook"})


def names_for_audience(audience: str) -> tuple[str, ...]:
    """Return the stable, sorted names assigned to one explicit audience."""

    return tuple(
        sorted(name for name, (_, value) in EXPORTS.items() if value == audience)
    )


def resolve_export(name: str) -> object:
    """Resolve one assigned export without importing any module until requested."""

    try:
        module_name, _audience = EXPORTS[name]
    except KeyError as error:
        raise AttributeError(f"module 'shardloom' has no attribute {name!r}") from error
    module = import_module(f".{module_name}", "shardloom")
    return getattr(module, name)


class DeferredMethod:
    """Bind the original function or property on first access.

    Store only the unbound descriptor. It owns neither the instance nor
    a result. Class access continues to return the function or property.
    """

    __slots__ = ("module", "owner", "name", "function")

    def __init__(self, module: str, owner: str):
        self.module = module
        self.owner = owner
        self.function = None

    @classmethod
    def install(cls, namespace, module: str, owner: str, names: tuple[str, ...]) -> None:
        """Declare an owner's members together before Python calls __set_name__."""
        for name in names:
            if name in namespace:
                raise ValueError(f"duplicate deferred member {name!r}")
            namespace[name] = cls(module, owner)

    def __set_name__(self, owner, name):
        self.name = name

    def __get__(self, instance, owner=None):
        function = self.function
        if function is None:
            source = import_module(f".{self.module}", __package__)
            function = getattr(getattr(source, self.owner), self.name)
            self.function = function
        return function.__get__(instance, owner)


class DeferredProperty(DeferredMethod):
    """Preserve data-descriptor precedence on subclasses with an instance dictionary."""

    __slots__ = ()

    def __set__(self, instance, value):
        self.__get__(None, type(instance)).__set__(instance, value)

    def __delete__(self, instance):
        self.__get__(None, type(instance)).__delete__(instance)


def deferred_exports(
    namespace: dict[str, object], owners: Mapping[str, str | tuple[str, str]],
    *, modules: Mapping[str, str | tuple[str, str]] | None = None,
) -> tuple[Callable[[str], object], Callable[[], list[str]], tuple[str, ...]]:
    """Keep direct, star and legacy module imports lazy until first use."""

    def resolve(name: str) -> object:
        if modules and name in modules:
            source = modules[name]
            if isinstance(source, tuple):
                module_name, symbol = source
                value = getattr(import_module(module_name), symbol)
            else:
                value = import_module(source)
            namespace[name] = value
            return value
        owner = owners.get(name)
        if owner is None:
            raise AttributeError(f"module {namespace['__name__']!r} has no attribute {name!r}")
        module, member = (owner, name) if isinstance(owner, str) else owner
        value = getattr(import_module(f".{module}", __package__), member)
        namespace[name] = value
        return value

    def names() -> list[str]:
        return sorted(set(namespace).union(owners, modules or ()))

    public = tuple(name for name in names() if not name.startswith("_"))
    return resolve, names, public
