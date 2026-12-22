# SPDX-License-Identifier: Apache-2.0
"""Public import, discovery, and generated typing contracts."""

from __future__ import annotations

import hashlib
import importlib
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

from shardloom._exports import (
    EXPORTS,
    LEGACY_EXPORTS,
    NAMESPACE_MODULES,
    STALE_EXPORTS,
    names_for_audience,
)

ROOT = Path(__file__).resolve().parents[2]
PACKAGE = ROOT / "python" / "src" / "shardloom"
EXPECTED_STALE_EXPORTS = frozenset(
    {
        "V1_SOURCE_PREPARED_GENERATED_ROUTE_IDS",
        "V1_SOURCE_PREPARED_INTERNAL_SMOKE_ROUTE",
        "V1_SOURCE_PREPARED_INTERNAL_SMOKE_ROUTE_IDS",
    }
)
NEW_EXPORTS = frozenset(
    {
        "__version__",
        "Result",
        "from_result",
        "read_tsv",
        "ResultType",
        "ShardLoomError",
        "ShardLoomInstallationError",
        "ShardLoomClosedError",
        "ShardLoomTimeoutError",
        "Window",
        "WindowSpec",
        "BatchFunction",
        "BatchFunctionRegistry",
    }
)
ADVANCED_RUNTIME_NAMES = frozenset(
    {
        "ShardLoomSession",
        "SessionSqlResult",
        "SessionPreparedState",
        "LocalFileFingerprint",
        "session",
        "VortexWorkflowExecutionReport",
        "WorkflowColumnTransform",
        "WorkflowPlanTransform",
        "WorkflowRowTransform",
        "ETL_INPUT_FORMATS",
    }
)


class PublicExportTests(unittest.TestCase):
    def test_historical_names_keep_module_fingerprint_and_explicit_audience(self) -> None:
        self.assertEqual(len(LEGACY_EXPORTS), 243)
        normalized = sorted(
            (name, module) for name, (module, _audience) in LEGACY_EXPORTS.items()
        )
        fingerprint = hashlib.sha256(
            json.dumps(normalized, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        self.assertEqual(
            fingerprint,
            "9afbe0b14f608a0ba14e5ed7b09bf0cea12669674762e90a7e915acd92bf761d",
        )
        self.assertEqual(set(LEGACY_EXPORTS) - set(EXPORTS), STALE_EXPORTS)
        self.assertEqual(STALE_EXPORTS, EXPECTED_STALE_EXPORTS)
        self.assertEqual(set(EXPORTS), (set(LEGACY_EXPORTS) - STALE_EXPORTS) | NEW_EXPORTS)

        audiences = ("application", "diagnostics", "testing")
        groups = {audience: set(names_for_audience(audience)) for audience in audiences}
        self.assertEqual(sum(map(len, groups.values())), len(set().union(*groups.values())))
        self.assertEqual(set().union(*groups.values()), set(EXPORTS))
        self.assertEqual(
            {name for names in groups.values() for name in names}, set(EXPORTS)
        )
        self.assertTrue(all(audience in set(audiences) for _, audience in EXPORTS.values()))
        self.assertEqual(NAMESPACE_MODULES, {"native", "diagnostics", "testing", "functions", "types", "adbc", "dbapi", "notebook"})

        diagnostic_names = {
            "ClaimSummary", "EvidenceSummary", "FallbackStatus", "FieldEntry",
            "OutputEnvelope", "RuntimeActivationSummary", "RuntimeEnvelopeValidationIssue",
            "RuntimeEnvelopeValidationReport",
            "validate_runtime_execution_envelope", "validate_runtime_execution_fields",
            "CommandMetadataReport", "ComputeCapabilityMatrix", "ComputeCapabilityRow",
            "EngineCapabilityMatrix", "EngineSelectionPlan", "EvidenceSchemaRegistryReport",
            "EvidenceAwareOptimizerTraceReport", "ExecutionEvidenceSlot",
            "ExecutionResultEnvelopeView",
            "PublicWorkflowExecution", "PublicWorkflowRoute", "ShardLoomClient",
            "CapabilityPosture", "CapabilityView", "ContextCapabilities",
            "DataFrameMethodCapability", "DataFrameMethodCapabilityMatrix",
            "NativeUnsupportedCoverageRow", "NativeVortexAdmissionLane",
            "OperatorFamilyCoverageRow", "PreparedVortexScanPushdownRow",
            "PredicateDtypeCoverageRow", "ProductionUnsupportedDiagnosticRow",
            "WorkflowProfileReport", "WorkflowSchemaField", "WorkflowSchemaMismatch",
            "WorkflowSchemaReport", "WorkflowSchemaValidationReport",
            "UnsupportedWorkflowOperationReport", "UnsupportedWorkflowReport",
            *ADVANCED_RUNTIME_NAMES,
        }
        self.assertEqual(groups["diagnostics"], diagnostic_names)
        self.assertFalse(groups["testing"] & ADVANCED_RUNTIME_NAMES)

        internal_query_names = {
            "UnsupportedWorkflowOperationReport", "UnsupportedWorkflowReport",
            "VortexWorkflowExecutionReport", "WorkflowCertificationReport",
            "WorkflowColumnTransform", "WorkflowDataQualityCheckResult",
            "WorkflowDataQualityReport", "WorkflowNotebookPreview",
            "WorkflowOperation", "WorkflowPlanTransform", "WorkflowProfileReport",
            "WorkflowQuarantineReport", "WorkflowRowTransform", "WorkflowSchemaField",
            "WorkflowSchemaMismatch", "WorkflowSchemaReport",
            "WorkflowSchemaValidationReport", "WorkflowSource",
            "dataframe_generated_with_column", "dataframe_source_free_projection",
            "fixture_double_i64", "sql_literal_select", "sql_values",
        }
        explicit_application_names = {
            "ExecutionResources", "ExecutionResourceLimits",
            "ShardLoomResourceConfigurationError",
            "ShardLoomContext", "context", "Diagnostic", "ShardLoomBinaryNotFoundError",
            "ShardLoomCommandError", "ShardLoomProtocolError", "ResultBatch",
            "ResultBatchIterator",
        }
        expected_application = {
            name for name, (module, _audience) in LEGACY_EXPORTS.items()
            if module == "query" and name not in internal_query_names
        } | explicit_application_names | NEW_EXPORTS
        self.assertEqual(groups["application"], expected_application)

    def test_stale_legacy_names_are_not_resolvable(self) -> None:
        import shardloom

        for name in sorted(STALE_EXPORTS):
            with self.subTest(name=name):
                self.assertNotIn(name, EXPORTS)
                with self.assertRaises(AttributeError):
                    getattr(shardloom, name)

    def test_every_current_export_resolves_once(self) -> None:
        import shardloom

        resolved = {name: getattr(shardloom, name) for name in sorted(EXPORTS)}
        self.assertEqual(set(resolved), set(EXPORTS))
        self.assertTrue(all(name in shardloom.__dict__ for name in resolved))

    def test_root_discovery_stays_curated_after_compatibility_resolution(self) -> None:
        import shardloom

        expected = tuple(sorted(shardloom.__all__))
        self.assertEqual(tuple(dir(shardloom)), expected)
        self.assertFalse(
            any(name.startswith("_") and name not in {"__version__"} for name in expected)
        )

        # A maintainer-only name remains directly importable without joining discovery.
        self.assertEqual(
            shardloom.ClaimGateCloseoutReport.__name__, "ClaimGateCloseoutReport"
        )
        self.assertEqual(tuple(dir(shardloom)), expected)
        self.assertEqual(tuple(shardloom.__all__), expected)

        importlib.import_module("shardloom.context")
        self.assertTrue(callable(shardloom.context))
        importlib.import_module("shardloom.session")
        self.assertTrue(callable(shardloom.session))
        self.assertEqual(tuple(dir(shardloom)), expected)

    def test_root_and_namespaces_are_lazy_without_optional_or_native_imports(self) -> None:
        script = r'''
import sys
import shardloom
root = tuple(dir(shardloom))
assert root == tuple(sorted(shardloom.__all__))
import shardloom.diagnostics as diagnostics
import shardloom.testing as testing
assert tuple(dir(diagnostics)) == tuple(sorted(diagnostics.__all__))
assert tuple(dir(testing)) == tuple(sorted(testing.__all__))
assert tuple(dir(shardloom)) == root
for name in (
    "shardloom.query", "shardloom.context", "shardloom.client",
    "shardloom.session", "shardloom.execution_resources", "shardloom.native",
    "shardloom._native", "shardloom._native_backend",
    "numpy", "pandas", "pyarrow",
):
    assert name not in sys.modules, f"unexpected eager import: {name}"
'''
        environment = os.environ.copy()
        environment["PYTHONPATH"] = str(PACKAGE.parent)
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_common_read_needs_no_optional_execution_or_preparation_adapters(self) -> None:
        script = r'''
import sys

before = set(sys.modules)
import shardloom as sl

client = sl.ShardLoomClient(transport="native", memory_bytes=1 << 27, max_parallelism=2)
context = sl.context(client=client)
frame = context.read_parquet("unused.parquet").select("key")
assert frame.filter(sl.col("key") > 1).client is client
assert "shardloom.session" not in sys.modules
assert "catalog" not in vars(context) and "batch_functions" not in vars(context)
session = context.session(session_id="readers")
assert session.read("unused.csv").source._session is session
assert sl.functions.lit(1).sql == "1"
assert client._native_backend is None and client._worker_process is None
context.close()
assert session.closed
assert "catalog" not in vars(session) and "batch_functions" not in vars(session)
optional = {"shardloom." + name for name in (
    "_aggregate_functions", "_batch_function", "_batch_input", "_batches", "_client_binary",
    "_catalog", "_client_process", "_connected", "_context_outputs", "_frame_transforms", "_native",
    "_native_inputs", "_native_request", "_reductions", "_scalar_expressions", "_session_preparation",
    "_sql_sources", "_timeout", "_unsupported_operation",
)}
# Do not depend on which standard modules the OS or interpreter preloaded.
unexpected = (optional | {"subprocess", "hashlib"}) & (set(sys.modules) - before)
assert not unexpected, unexpected
'''
        completed = subprocess.run(
            [sys.executable, "-B", "-S", "-c", script], cwd=ROOT,
            env=dict(os.environ, PYTHONPATH=str(PACKAGE.parent)), capture_output=True, text=True,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_lazy_declaration_owners_keep_references_annotations_and_aliases(self) -> None:
        import inspect
        import pickle
        from typing import get_args, get_type_hints

        import shardloom as sl
        from shardloom import client, errors, functions, query

        context = importlib.import_module("shardloom.context")
        session = importlib.import_module("shardloom.session")
        for module, names in (
            (query, ("SqlRelation", "GroupedLazyFrame", "UnsupportedWorkflowOperationReport",
                     "sql", "sql_literal_select", "sql_values")),
            (session, ("LocalFileFingerprint", "SessionPreparedState")),
            (errors, ("ShardLoomTimeoutError",)),
            (client, ("ShardLoomTimeoutError",)),
            (functions, ("sum", "avg", "min", "max", "count", "quantile_cont", "covar_samp")),
        ):
            for name in names:
                with self.subTest(name=name, owner=module.__name__):
                    self.assertIn(name, module.__all__)
                    public = getattr(module, name)
                    legacy = f"c{module.__name__}\n{name}\n.".encode()
                    self.assertIs(pickle.loads(legacy), public)
                    self.assertIs(pickle.loads(pickle.dumps(public)), public)
                    self.assertTrue(inspect.getsource(public))
                    get_type_hints(public)
        self.assertIs(get_type_hints(sl.LazyFrame.group_by)["return"], query.GroupedLazyFrame)
        self.assertIn(query.SqlRelation, get_args(get_type_hints(query.WorkflowSource)["relation"]))
        self.assertIs(get_type_hints(sl.ShardLoomContext.session)["return"], session.ShardLoomSession)
        self.assertIs(get_type_hints(session.ShardLoomSession.prepare_vortex)["return"], session.SessionPreparedState)
        self.assertIs(context.sha256, hashlib.sha256)
        self.assertIs(session.hashlib, hashlib)
        for module in (context, session):
            self.assertIs(module.sql_workflow, query.sql)
            self.assertIs(module.read_source, sl.read)
            self.assertIs(module.read_csv, sl.read_csv)
            self.assertIs(module.UnsupportedWorkflowOperationReport, query.UnsupportedWorkflowOperationReport)
        for alias, name in (("mean", "avg"), ("mean_distinct", "avg_distinct"), ("list", "array_agg"),
                            ("variance", "var_samp"), ("var", "var_samp"),
                            ("std", "stddev_samp"), ("stddev", "stddev_samp")):
            self.assertIs(getattr(functions, alias), getattr(functions, name))
        for owner, names in (
            (sl.LazyFrame, ("grouping_sets", "with_columns", "assign", "cube", "rollup")),
            (sl.ColumnExpression, ("isin", "try_cast", "decimal_add", "filter", "null_if")),
            (sl.ShardLoomContext, ("generated_output_to_object_store", "foundry_generated_output")),
        ):
            for name in names:
                method = getattr(owner, name)
                self.assertIs(pickle.loads(pickle.dumps(method)), method)
                self.assertIn("return", get_type_hints(method))
        self.assertIs(errors.ShardLoomTimeoutError, sl.ShardLoomTimeoutError)
        self.assertIs(client.ShardLoomTimeoutError, sl.ShardLoomTimeoutError)
        timeout = sl.ShardLoomTimeoutError(("command",), 2, message="deadline")
        self.assertIsInstance(timeout, TimeoutError)
        self.assertIsInstance(timeout, subprocess.TimeoutExpired)
        self.assertIsInstance(timeout, sl.ShardLoomError)
        self.assertEqual(str(timeout), "deadline")
        self.assertEqual(timeout.diagnostics[0].code, "SL_EXECUTION_TIMEOUT")

    def test_plain_declarations_defer_optional_workflows_and_report_models(self) -> None:
        script = r'''
import pickle
import sys
from typing import get_args, get_type_hints

import shardloom as sl
from shardloom import query

deferred = {f"shardloom._{module}" for module in (
    "workflow_edits", "workflow_inspection", "workflow_quality", "workflow_rewrites",
    "workflow_reshape", "workflow_sampling", "workflow_summary", "query_reports",
    "memory_sources", "projection_sql", "subquery_predicates",
)}
client = sl.ShardLoomClient(transport="native", memory_bytes=1 << 27, max_parallelism=2)
frame = sl.read_parquet("absent.parquet", client=client)
other = sl.read_vortex("absent.vortex", client=client)
plan = frame.filter(sl.col("x") > 0).select("x").sort("x").limit(3)
combined = frame.join(other, on="id", how="inner").select("id")
assert plan.operation_summary.endswith("select(x) -> sort(asc,x) -> limit(3)")
assert "join(absent.vortex,id,id,inner" in combined.operation_summary
assert not deferred.intersection(sys.modules), deferred.intersection(sys.modules)
assert "shardloom._native" not in sys.modules
assert "WorkflowProfileReport" in dir(query) and "WorkflowProfileReport" in query.__all__
sample = frame.sample(n=2, seed=7)
assert sample.operation_summary.endswith("sample(2,7)")
assert deferred.intersection(sys.modules) == {"shardloom._workflow_sampling"}
renamed = frame.rename(source_frame="alias")
assert "source_frame AS alias" in renamed.operation_summary
assert "shardloom._query_reports" not in sys.modules
report = next(t for t in get_args(get_type_hints(sl.LazyFrame.profile)["return"])
              if t.__name__ == "WorkflowProfileReport")
assert report is query.WorkflowProfileReport is sl.diagnostics.WorkflowProfileReport
for method, expected in (
    ("describe_schema", "WorkflowSchemaReport"),
    ("validate_schema", "WorkflowSchemaValidationReport"),
    ("data_quality_check", "WorkflowDataQualityReport"),
    ("quarantine", "WorkflowQuarantineReport"),
    ("display", "WorkflowNotebookPreview"),
):
    reports = get_args(get_type_hints(getattr(sl.LazyFrame, method))["return"])
    assert getattr(query, expected) in reports, (method, reports)
assert pickle.loads(b"cshardloom.query\nWorkflowProfileReport\n.") is report
assert "shardloom._workflow_quality" not in sys.modules
assert "shardloom._workflow_inspection" not in sys.modules
assert client._native_backend is None
client.close()
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_summary_types_load_on_demand_and_keep_legacy_references(self) -> None:
        script = r'''
import inspect
import pickle
import sys
from typing import get_type_hints
import shardloom as sl
from shardloom import client, models, query
from importlib import import_module
session = import_module("shardloom.session")
assert query.re is import_module("re")
assert query.Path is import_module("pathlib").Path
assert client.merge_resource_limits is import_module("shardloom.execution_resources").merge_resource_limits
user = sl.ShardLoomClient(transport="native")
frame = sl.context(client=user).read("absent.vortex").select("id")
envelope = models.OutputEnvelope.from_field_mapping({"fallback_attempted": "false"})
result = query.Result(frame, "collect", envelope)
assert result.details.field_bool("fallback_attempted") is False
assert "shardloom._model_reports" not in sys.modules
assert all(name not in vars(models) for name in ("EvidenceSummary", "ClaimSummary"))
assert not {"shardloom._runtime_validation", "shardloom._runtime_activation"}.intersection(sys.modules)

for name, summary in (("EvidenceSummary", "evidence_summary"), ("ClaimSummary", "claim_summary"),
                      ("RuntimeActivationSummary", "activation_summary")):
    cls = get_type_hints(getattr(query.Result, summary).fget)["return"]
    assert cls is get_type_hints(getattr(models.OutputEnvelope, summary).fget)["return"]
    assert cls is getattr(sl.diagnostics, name) is getattr(sl, name)
    for owner in (models, client, query):
        assert name in dir(owner) and name in owner.__all__
        assert cls is getattr(owner, name)
        assert pickle.loads(f"c{owner.__name__}\n{name}\n.".encode()) is cls
    value = getattr(result, summary)
    assert type(value) is cls and pickle.loads(pickle.dumps(value)) == value
    assert cls.__name__ in inspect.getsource(cls)
assert get_type_hints(client.PublicWorkflowRoute.activation_summary.fget)["return"] is models.RuntimeActivationSummary
assert "shardloom._runtime_validation" not in sys.modules
assert get_type_hints(models.validate_runtime_execution_fields)["return"] is models.RuntimeEnvelopeValidationReport
assert session.RuntimeEnvelopeValidationReport is models.RuntimeEnvelopeValidationReport
assert get_type_hints(session.SessionSqlResult.runtime_validation.fget)["return"] is models.RuntimeEnvelopeValidationReport
namespace = {}
exec("from shardloom.models import *", namespace)
for name in ("RuntimeEnvelopeValidationReport", "RuntimeEnvelopeValidationIssue"):
    assert namespace[name] is getattr(sl.diagnostics, name)
    assert pickle.loads(f"cshardloom.models\n{name}\n.".encode()) is namespace[name]
assert "shardloom._native" not in sys.modules and user._native_backend is None
user.close()
'''
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, capture_output=True, text=True,
            env=dict(os.environ, PYTHONPATH=str(PACKAGE.parent)), check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_command_dependencies_load_only_for_the_requested_transport(self) -> None:
        script = r'''
import pickle
import sys
import shardloom as sl
from shardloom import client

def loaded(*names):
    return {name for name in names if "shardloom." + name in sys.modules}

optional = ("_workflow_arguments", "_client_process", "_client_commands", "_client_defaults",
            "_client_binary", "_client_fields", "_write_options", "query", "_batches")
user = sl.ShardLoomClient(transport="subprocess", binary=("absent",), use_persistent_worker=False)
assert not loaded(*optional), loaded(*optional)
from types import SimpleNamespace
from shardloom._native_backend import NativeBackend
import shardloom._native_backend as backend

# A single native write need not open the fanout or SQL helpers.
calls = []
plan = SimpleNamespace(write=lambda path, fmt, **kwargs: calls.append((path, fmt)) or {})
native = SimpleNamespace(timeout=None, module=None, _plan=lambda *args, **kwargs: plan)
resources = backend.native_resources
try:
    backend.native_resources = lambda module, allocation: ()
    NativeBackend.execute(native, {"requested_output": "write_vortex", "output_ref": "absent"},
                          None, check=True)
finally:
    backend.native_resources = resources
assert calls == [("absent", "write_vortex")]
assert not loaded(*optional), loaded(*optional)
assert sl.testing.DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS is client.DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS
assert loaded(*optional) == {"_client_defaults"}, loaded(*optional)
args = user._public_workflow_facade_args("run", "sql", sql_statement="SELECT 1")
assert args.client is user and "--fanout-output" not in args
assert loaded(*optional) == {"_client_defaults", "_workflow_arguments"}, loaded(*optional)
assert pickle.loads(b"\x80\x04cshardloom.client\nShardLoomClient._public_workflow_facade_args\n.") is type(user)._public_workflow_facade_args
assert user._command(["status"]) == ["absent", "status", "--format", "json"]
assert loaded(*optional) == {"_client_defaults", "_workflow_arguments", "_client_binary"}
for bad in (["--format"], ["--format", "invalid"]):
    try:
        user._command(bad)
    except ValueError as exc:
        assert "--format" in str(exc)
    else:
        raise AssertionError(bad)
args = user._public_workflow_facade_args("run", "sql", sql_statement="SELECT 1",
                                        fanout_outputs=[("csv", "a"), ("csv", "b")])
assert [args[i+1] for i, arg in enumerate(args) if arg == "--fanout-output"] == ["csv=a", "csv=b"]
assert loaded(*optional) == {"_client_defaults", "_workflow_arguments", "_client_binary", "_write_options"}
assert user._native_backend is None and user._worker_process is None
user.close()
'''
        completed = subprocess.run(
            [sys.executable, "-IBS", "-c", f"import sys\nsys.path.insert(0, {str(PACKAGE.parent)!r})\n" + script],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_native_rows_skip_report_fields_and_command_defaults(self) -> None:
        script = r'''
import pickle
import sys
from types import SimpleNamespace

import shardloom as sl
from shardloom import client, models, query
from shardloom.errors import ShardLoomProtocolError

optional = {"shardloom._client_fields", "shardloom._client_commands",
            "shardloom._workflow_details", "shardloom._workflow_arguments"}
user = sl.ShardLoomClient(transport="native")
frame = sl.read_parquet("absent.parquet", client=user).select("id")
envelope = models.OutputEnvelope.from_field_mapping({"fallback_attempted": "false"})
owner = SimpleNamespace(row_export=lambda **kwargs: ([{"id": 7}], None))
object.__setattr__(envelope, "_native_result", owner)
result = query.Result(frame, "collect", envelope)
assert result.to_rows() == result.result_rows == ({"id": 7},)
assert result.result_jsonl == '{"id": 7}\n'
assert user._native_backend is None and user._worker_process is None
names = ("ABSENT_REFERENCE_VALUES", "BLOCKER_FIELDS", "LOCAL_VORTEX_CERTIFIED_FIELDS",
         "LOCAL_VORTEX_FALLBACK_ATTEMPTED_FIELDS", "NO_WRITE_FALSE_FIELDS",
         "REPORT_ONLY_EXECUTION_VALUES", "DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS",
         "DEFAULT_WORKFLOW_READINESS_WORKSPACE", "DEFAULT_VORTEX_COMMIT_INTENT_SIGNALS")
assert set(names) <= set(dir(client)) and set(names) <= set(client.__all__)
assert not optional.intersection(sys.modules), optional.intersection(sys.modules)
for text, expected in (("", ()), ('{"x":1}\n\n{"x":2}', ({"x":1}, {"x":2}))):
    output = models.OutputEnvelope.from_field_mapping({"result_jsonl": text})
    assert query.Result(frame, "collect", output).result_rows == expected
assert optional.intersection(sys.modules) == {"shardloom._client_fields"}
from shardloom import _client_fields
assert client._jsonl_object_rows is query._jsonl_object_rows is _client_fields._jsonl_object_rows
assert query._required_field is _client_fields._required_field
for name in names[:6]:
    assert getattr(client, name) is getattr(_client_fields, name)
for fields, detail in (({}, "required field"), ({"result_jsonl": "\n[]"}, "line 2"),
                       ({"result_jsonl": "{}\nx"}, "line 2"), ({"result_values_json": "[1]"}, "array of row objects")):
    try:
        query.Result(frame, "collect", models.OutputEnvelope.from_field_mapping(fields)).result_rows
    except ShardLoomProtocolError as error:
        assert detail in str(error), str(error)
    else:
        raise AssertionError(fields)
assert pickle.loads(b"cshardloom.client\n_jsonl_object_rows\n.") is client._jsonl_object_rows
assert client._iter_fanout_outputs({"csv": "one", "json": "two"}) == (("csv", "one"), ("json", "two"))
assert client._iter_fanout_outputs([("csv", "one"), ("csv", "two")]) == (("csv", "one"), ("csv", "two"))
assert pickle.loads(b"cshardloom.client\n_iter_fanout_outputs\n.") is client._iter_fanout_outputs
assert "shardloom._client_commands" not in sys.modules
assert sl.testing.DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS is client.DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS
from shardloom import _client_defaults
assert "shardloom._client_commands" not in sys.modules
for name in names[6:]:
    assert getattr(client, name) is getattr(_client_defaults, name)
assert user._native_backend is None and "shardloom._native" not in sys.modules
user.close()
'''
        completed = subprocess.run(
            [sys.executable, "-IBS", "-c", f"import sys\nsys.path.insert(0, {str(PACKAGE.parent)!r})\n" + script],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_client_defers_process_io_and_runtime_reports_until_requested(self) -> None:
        script = r'''
import sys
import shardloom as sl
from shardloom import client, models

owners = {"shardloom._client_process",
          "shardloom._runtime_activation", "shardloom._runtime_validation"}
for transport in ("native", "subprocess"):
    user = sl.ShardLoomClient(transport=transport, memory_bytes=1 << 27, max_parallelism=2)
    frame = sl.read_parquet("absent.parquet", client=user)
    assert frame.filter(sl.col("id") > 0).select("id").limit(1).operation_summary
    assert user._native_backend is None and user._worker_process is None
    user.close()
envelope = models.OutputEnvelope.from_field_mapping({
    "fallback_attempted": "false",
    "external_engine_invoked": "true",
    "claim_gate_status": "not_claim_grade",
})
assert not owners.intersection(sys.modules), owners.intersection(sys.modules)
assert "shardloom._native" not in sys.modules
assert envelope.activation_summary.external_engine_invoked
assert owners.intersection(sys.modules) == {"shardloom._runtime_activation"}
report = envelope.runtime_execution_validation(
    surface_id="case", runtime_expected=False, execution_mode="batch",
)
assert report.status == "blocked" and report.surface_id == "case"
assert report.execution_mode == "batch" and not report.runtime_expected
assert report.invalid_fields == ("external_engine_invoked",)
assert owners.intersection(sys.modules) == {"shardloom._runtime_activation", "shardloom._runtime_validation"}

import importlib
import inspect
import pickle
from typing import get_type_hints
for name, module in (
    ("platform", "platform"), ("csv", "csv"), ("shutil", "shutil"),
    ("selectors", "selectors"), ("time", "time"), ("importlib_resources", "importlib.resources"),
):
    assert name in client.__all__ and name in dir(client)
    assert getattr(client, name) is importlib.import_module(module)
assert get_type_hints(client.ShardLoomClient.vortex_prepare)["return"] is client.VortexIngestSmokeReport
for value in (
    client.VortexIngestSmokeReport, models.OutputEnvelope, models.RuntimeActivationSummary,
    models.RuntimeEnvelopeValidationReport, models.validate_runtime_execution_envelope,
    models.runtime_activation_summary,
):
    assert pickle.loads(pickle.dumps(value)) is value
    assert value.__name__ in inspect.getsource(value)
assert "shardloom._client_process" not in sys.modules
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_descriptor_groups_match_all_of_their_declared_owners(self) -> None:
        import inspect
        from shardloom import _native_backend, client, query
        from shardloom._exports import DeferredMethod, DeferredProperty

        context = importlib.import_module("shardloom.context")

        by_owner = {}
        for mixin in (
            query._ColumnMethods, query._FrameMethods, query._ResultDetails,
            client._ClientCommands, client._ExecutionDetails, context._GeneratedOutputs,
            context._ContextServices, _native_backend._NativeMethods,
        ):
            for name, member in vars(mixin).items():
                if not isinstance(member, DeferredMethod):
                    continue
                self.assertEqual(member.name, name)
                declarations = by_owner.setdefault((member.module, member.owner), {})
                self.assertNotIn(name, declarations)
                declarations[name] = isinstance(member, DeferredProperty)
        self.assertEqual(len(by_owner), 22)
        for (module, owner), declarations in by_owner.items():
            with self.subTest(module=module, owner=owner):
                provider = getattr(importlib.import_module("shardloom." + module), owner)
                expected = {
                    name: isinstance(value, property)
                    for name, value in vars(provider).items()
                    if inspect.isfunction(value) or isinstance(value, property)
                }
                self.assertEqual(declarations, expected)

    def test_deferred_members_are_installed_once_without_loading_their_owner(self) -> None:
        from shardloom._exports import DeferredMethod, DeferredProperty

        class Surface:
            __slots__ = ()
            DeferredMethod.install(locals(), "_not_loaded", "Owner", ("alpha", "beta"))
            DeferredProperty.install(locals(), "_not_loaded", "Owner", ("value",))

        entries = vars(Surface)
        for name in ("alpha", "beta", "value"):
            entry = entries[name]
            self.assertIs(type(entry), DeferredProperty if name == "value" else DeferredMethod)
            self.assertEqual((entry.module, entry.owner, entry.name), ("_not_loaded", "Owner", name))
            self.assertIsNone(entry.function)
        self.assertIsNot(entries["alpha"], entries["beta"])
        self.assertNotIn("shardloom._not_loaded", sys.modules)
        for existing, names in (({}, ("x", "x")), ({"x": object()}, ("x",))):
            with self.assertRaisesRegex(ValueError, "duplicate deferred member.*x"):
                DeferredMethod.install(existing, "_not_loaded", "Owner", names)

    def test_optional_methods_bind_without_eager_import_or_retaining_the_receiver(self) -> None:
        script = r'''
import gc
import inspect
import pickle
import sys
import weakref
from typing import get_type_hints
from unittest.mock import patch

import shardloom as sl
from shardloom._exports import DeferredMethod

class LocalClient(sl.ShardLoomClient):
    def run(self, args, *, check=True):
        return args, check

modules = {
    "shardloom._client_commands", "shardloom._client_process",
    "shardloom._workflow_arguments", "shardloom._frame_outputs",
    "shardloom._frame_inspection", "shardloom._frame_transforms",
}
for transport in ("subprocess", "native"):
    client = LocalClient(transport=transport, memory_bytes=1 << 27, max_parallelism=2)
    frame = sl.read_parquet("absent.parquet", client=client)
    other = sl.read_vortex("absent.vortex", client=client)
    frame.join(other, on="id").filter(sl.col("id") > 0).select("id").limit(1)
    assert "status" in dir(client) and "write_vortex" in dir(frame)
    assert not modules.intersection(sys.modules), modules.intersection(sys.modules)
    assert client._native_backend is None and client._worker_process is None
    client.close()

# A method reference pickled before the split resolves on the original owner.
assert pickle.loads(b"\x80\x04cshardloom.client\nShardLoomClient.status\n.") is sl.ShardLoomClient.status
assert client.status(check=False) == (["status"], False)
assert sl.ShardLoomClient.status(client) == (["status"], True)
assert not {name for name in modules if "_frame_" in name}.intersection(sys.modules)
with patch.object(sl.ShardLoomClient, "status", return_value="overridden"):
    assert client.status() == "overridden"
assert client.status() == (["status"], True)
assert pickle.loads(b"\x80\x04cshardloom.query\nLazyFrame.write_vortex\n.") is sl.LazyFrame.write_vortex
assert "shardloom._frame_inspection" not in sys.modules
assert "shardloom._frame_transforms" not in sys.modules

for public, receiver in ((sl.ShardLoomClient, client), (sl.LazyFrame, frame)):
    for name, descriptor in vars(public.__base__).items():
        if not isinstance(descriptor, DeferredMethod):
            continue
        method = getattr(public, name)
        bound = getattr(receiver, name)
        assert inspect.isfunction(method) and method.__name__ == name
        assert bound.__func__ is method and bound.__self__ is receiver
        assert list(inspect.signature(bound).parameters) == list(inspect.signature(method).parameters)[1:]
        assert pickle.loads(pickle.dumps(method)) is method
        assert "def " + name + "(" in inspect.getsource(method)
        get_type_hints(method)
    del bound
assert "shardloom._native" not in sys.modules
assert "shardloom._client_process" not in sys.modules
ref = weakref.ref(client)
del client, receiver, frame, other
gc.collect()
assert ref() is None
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_report_properties_and_value_codecs_load_on_explicit_use(self) -> None:
        script = r'''
import inspect
import json
import pickle
import sys
from typing import get_type_hints

import shardloom as sl
from shardloom import client, models, query
from shardloom._exports import DeferredMethod
from shardloom._input_schema import _wire_type, normalize_schema
from shardloom._native_batches import _batch_schema
from shardloom._result_schema import ResultType, python_rows, schema_fields

codecs = {"shardloom." + name for name in (
    "_embedding", "_tensor", "_variable_tensor", "_spatial", "_vector",
)}
plain = ResultType("int64", False)
assert sl.ResultType is ResultType and plain.label == "int64"
assert pickle.loads(pickle.dumps(plain)) == plain
assert _batch_schema([("id", {"type": "int64", "nullable": False})]) == (("id", plain),)
assert normalize_schema({"id": plain}) == (("id", plain),)
wire = {"Struct": [{"names": ["id"], "dtypes": [_wire_type(plain)]}, False]}
fields = schema_fields(json.dumps(wire), "vortex.dtype.serde.v1")
assert fields == (("id", plain),) and python_rows([{"id": 3}], fields) == [{"id": 3}]
assert not codecs.intersection(sys.modules), codecs.intersection(sys.modules)
assert "shardloom._workflow_details" not in sys.modules

user = sl.ShardLoomClient(transport="native")
frame = sl.read("missing.parquet", client=user).select("id")
envelope = models.OutputEnvelope.from_field_mapping({
    "output_row_count": 3, "local_primitive_rows_scanned": 5,
    "public_workflow_route_attached": True, "fallback_attempted": False,
})
result = query.Result(frame, "collect", envelope)
execution = client.PublicWorkflowExecution(envelope)
assert result.details is execution.envelope is envelope
assert "rows_scanned" in dir(result) and "route_attached" in dir(execution)
assert not hasattr(result, "__dict__") and not hasattr(execution, "__dict__")
assert "shardloom._workflow_details" not in sys.modules
class Child(query.Result):
    pass

child = Child(frame, "collect", envelope)
child.__dict__["rows_scanned"] = -1
assert child.rows_scanned == 5
assert result.rows_scanned == 5 and result.output_row_count == 3
assert execution.route_attached and not execution.fallback_attempted
assert "shardloom._workflow_details" in sys.modules

from shardloom import _workflow_details
for public, instance, owner in (
    (query.Result, result, _workflow_details.ResultDetails),
    (client.PublicWorkflowExecution, execution, _workflow_details.ExecutionDetails),
):
    exposed = set()
    for name, entry in vars(public.__base__).items():
        if not isinstance(entry, DeferredMethod):
            continue
        exposed.add(name)
        member = getattr(public, name)
        assert member is getattr(public, name) and entry.function is member
        if isinstance(member, property):
            assert member.fget.__name__ == name and member.fset is None
            get_type_hints(member.fget)
        else:
            assert inspect.isfunction(member) and getattr(instance, name).__func__ is member
            get_type_hints(member)
    assert exposed == {name for name, member in vars(owner).items()
                       if isinstance(member, property) or inspect.isfunction(member)}
assert pickle.loads(b"cshardloom.query\nVortexWorkflowExecutionReport\n.") is query.Result
assert not codecs.intersection(sys.modules)
raw = {"Extension": {"id": "vortex.uuid", "metadata": [],
       "storage_dtype": {"FixedSizeList": [{"Primitive": ["u8", False]}, 16, False]}}}
wire["Struct"][0]["dtypes"] = [raw]
schema = schema_fields(json.dumps(wire), "vortex.dtype.serde.v1")
value = "00112233-4455-6677-8899-aabbccddeeff"
assert str(python_rows([{"id": value}], schema)[0]["id"]) == value
assert "uuid" in sys.modules and not codecs.intersection(sys.modules)
assert user._native_backend is None and user._worker_process is None
user.close()
'''
        completed = subprocess.run(
            [sys.executable, "-IB", "-c", f"import sys\nsys.path.insert(0, {str(PACKAGE.parent)!r})\n" + script],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_common_declaration_defers_independent_operation_families(self) -> None:
        script = r'''
from inspect import isfunction, signature
import pickle
import sys
from typing import get_type_hints

import shardloom as sl
from shardloom import functions as f, query
from shardloom._native_backend import NativeBackend

optional = {f"shardloom._{name}" for name in (
    "frame_joins", "frame_sets", "batch_declarations", "native_inspection",
    "native_memory", "result_exports", "workflow_details", "scalar_functions",
    "temporal_functions", "window_functions",
)}
client = sl.ShardLoomClient(transport="native", memory_bytes=1 << 27, max_parallelism=2)
frame = sl.read("absent.parquet", client=client)
other = sl.read("absent.vortex", client=client)
frame.filter(sl.col("id") > f.lit(0)).select("id").sort("id").limit(1)
assert {"join", "intersect", "schema", "iter_batches"} <= set(dir(frame))
assert {"date_year", "lag", "substring"} <= set(dir(f))
assert {"observations", "to_numpy"} <= set(dir(sl.Result))
assert {"schema", "route", "from_rows", "batches"} <= set(dir(NativeBackend))

def admitted(*names):
    actual = optional.intersection(sys.modules)
    assert actual == {f"shardloom._{name}" for name in names}, actual
    assert client._native_backend is None and client._worker_process is None
    assert "shardloom._native" not in sys.modules

admitted()
join = pickle.loads(b"\x80\x04cshardloom.query\nLazyFrame.join\n.")
assert join is sl.LazyFrame.join and isfunction(join)
assert frame.join.__self__ is frame and other.join.__self__ is other
assert frame.join.__func__ is other.join.__func__ is join
assert get_type_hints(join)["other"] == query.LazyFrame | str
assert "on" in signature(frame.join).parameters
assert isinstance(frame.join(other, on="id"), sl.LazyFrame)
assert isinstance(frame.join_asof(other, on="id"), sl.LazyFrame)
admitted("frame_joins")
left, right = frame.select("id"), other.select("id")
assert isinstance(left.intersect(right), sl.LazyFrame)
assert isinstance(left.except_rows(right), sl.LazyFrame)
admitted("frame_joins", "frame_sets")

for method, owner in (
    (NativeBackend.batches, "batch_declarations"),
    (NativeBackend.route, "native_inspection"),
    (NativeBackend.from_rows, "native_memory"),
):
    assert isfunction(method) and method.__module__ == f"shardloom._{owner}"
    assert pickle.loads(pickle.dumps(method)) is method
assert get_type_hints(sl.LazyFrame.schema)["return"]
assert get_type_hints(sl.LazyFrame.iter_batches)["resources"]
admitted("frame_joins", "frame_sets", "batch_declarations", "native_inspection", "native_memory")
for label, family in (
    ("substring", "scalar_functions"), ("lag", "window_functions"),
    ("date_year", "temporal_functions"),
):
    target = pickle.loads(f"cshardloom.functions\n{label}\n.".encode())
    assert target is getattr(f, label)
    assert target.__module__ == f"shardloom._{family}"
    assert get_type_hints(target)["return"] is sl.ColumnExpression
assert f.substring is f.substr
assert "shardloom._result_exports" not in sys.modules
assert "shardloom._workflow_details" not in sys.modules
assert client._native_backend is None and "shardloom._native" not in sys.modules
client.close()
'''
        completed = subprocess.run(
            [sys.executable, "-IBS", "-c", f"import sys\nsys.path.insert(0, {str(PACKAGE.parent)!r})\n" + script],
            cwd=ROOT, capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_file_plan_avoids_optional_commands_batches_and_expression_owners(self) -> None:
        script = r'''
from importlib import import_module
import pickle
import sys
from typing import get_type_hints

import shardloom as sl
from shardloom import client, functions as f, query

optional = {f"shardloom._{name}" for name in (
    "client_binary", "client_commands", "client_planning", "file_sources", "native_batches",
    "projection_expressions", "temporal_expressions", "window_expressions",
)}
configured = sl.ShardLoomClient(binary=["unresolved"], transport="native")
frame = sl.read("absent.parquet", client=configured)
other = sl.read("absent.vortex", client=configured)
frame.join(other, on="id").filter(f.col("id") > 0).select("id").limit(1)
assert "read_csv" in dir(query) and "row_number" in dir(f)
assert "PublicWorkflowRoute" in dir(client) and "over" in dir(sl.ColumnExpression)
assert not optional.intersection(sys.modules), optional.intersection(sys.modules)

for label, kind in (
    ("read_csv", "csv"), ("read_json", "json"), ("read_tsv", "tsv"),
    ("read_parquet", "parquet"), ("read_arrow_ipc", "arrow-ipc"),
    ("read_avro", "avro"), ("read_orc", "orc"), ("read_vortex", "vortex"),
):
    declaring = getattr(query, label)
    assert declaring is getattr(sl, label)
    assert get_type_hints(declaring)["return"] is sl.LazyFrame
    assert declaring("absent", client=configured).source.source_format == kind
    assert pickle.loads(f"cshardloom.query\n{label}\n.".encode()) is declaring
assert optional.intersection(sys.modules) == {"shardloom._file_sources"}

for method, name, result in (
    ("interval_days", "IntervalLiteral", f.interval_days(1)),
    ("array", "ComplexProjectionExpression", f.array(1, None)),
    ("row_number", "WindowExpression", f.row_number(order_by="id")),
):
    cls = getattr(query, name)
    assert type(result) is cls and pickle.loads(pickle.dumps(result)) == result
    assert pickle.loads(f"cshardloom.query\n{name}\n.".encode()) is cls
    assert getattr(sl, method) is getattr(query, method) is getattr(f, method)
assert f.struct is sl.struct and f.typed_scalar_udf is sl.typed_scalar_udf
assert f.case_when is sl.case_when and f.count_distinct is sl.count_distinct
assert get_type_hints(sl.ColumnExpression.over)["return"] is sl.WindowExpression
assert "shardloom._client_binary" not in sys.modules
assert configured.binary_command() == ("unresolved",)
assert "shardloom._client_binary" in sys.modules
assert "shardloom._native_batches" not in sys.modules
backend = import_module("shardloom._native_backend")
assert backend.NativeResultBatch is import_module("shardloom._native_batches").NativeResultBatch
assert pickle.loads(b"cshardloom._native_backend\nNativeBatchIterator\n.") is backend.NativeBatchIterator
assert "shardloom._client_planning" not in sys.modules
assert pickle.loads(b"cshardloom.client\nPublicWorkflowRoute\n.") is client.PublicWorkflowRoute
assert get_type_hints(client.ShardLoomClient.public_workflow_route)["return"] is query.PublicWorkflowRoute
assert import_module("shardloom.context").PublicWorkflowRoute is client.PublicWorkflowRoute
assert configured._native_backend is None and configured._worker_process is None
configured.close()
assert "shardloom._native" not in sys.modules
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_expression_families_load_independently_and_keep_public_owners(self) -> None:
        script = r'''
import inspect
import pickle
import sys
from typing import get_type_hints

import shardloom as sl
from shardloom import functions as f, query
from shardloom._exports import DeferredMethod

families = {"shardloom._text_expressions", "shardloom._temporal_expressions",
            "shardloom._subquery_predicates"}
column = sl.col("value")
client = sl.ShardLoomClient(transport="native")
frame = sl.read_parquet("absent.parquet", client=client)
frame.filter(column > f.lit(0)).select((column + 2).alias("adjusted"))
assert "outer" in dir(f) and "concat" in dir(query) and "date_year" in dir(column)
assert not families.intersection(sys.modules), families.intersection(sys.modules)
column.lower()
assert families.intersection(sys.modules) == {"shardloom._text_expressions"}
assert sl.concat is query.concat is pickle.loads(b"cshardloom.query\nconcat\n.")
sl.col("when").date_year()
assert "shardloom._temporal_expressions" in sys.modules
assert "shardloom._subquery_predicates" not in sys.modules
assert f.outer is query.outer is sl.outer
assert pickle.loads(b"cshardloom.query\nouter\n.") is f.outer
assert pickle.loads(b"\x80\x04cshardloom.query\nColumnExpression.lower\n.") is sl.ColumnExpression.lower
for name, entry in vars(sl.ColumnExpression.__base__).items():
    if not isinstance(entry, DeferredMethod):
        continue
    method = getattr(sl.ColumnExpression, name)
    bound = getattr(column, name)
    assert bound.__func__ is method and bound.__self__ is column
    assert inspect.isfunction(method) and method.__name__ == name
    assert list(inspect.signature(bound).parameters) == list(inspect.signature(method).parameters)[1:]
    assert pickle.loads(pickle.dumps(method)) is method
    assert "def " + name + "(" in inspect.getsource(method)
    get_type_hints(method)
assert client._native_backend is None and "shardloom._native" not in sys.modules
client.close()
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_context_and_functions_defer_memory_and_specialized_declarations(self) -> None:
        script = r'''
import importlib
import inspect
import pickle
import sys
from typing import get_type_hints

import shardloom as sl
from shardloom import functions as f, query

context = importlib.import_module("shardloom.context")
client = sl.ShardLoomClient(transport="native", memory_bytes=1 << 27, max_parallelism=2)
ctx = sl.context(client=client)
ctx.read_parquet("absent.parquet").filter(sl.col("v") > f.lit(0)).select("v")
assert "from_batches" in dir(query) and "generated_range" in dir(context)
assert {"st_point", "vector_dimension", "variant_get"} <= set(dir(f))
assert "shardloom._memory_sources" not in sys.modules
assert "shardloom._specialized_functions" not in sys.modules
for name, args in (("st_point", (1, 2)), ("vector_dimension", ("v",)), ("variant_get", ("v", "path"))):
    function = getattr(f, name)
    assert function is pickle.loads(f"cshardloom.functions\n{name}\n.".encode())
    assert inspect.isfunction(function) and function(*args).sql.startswith(name.upper() + "(")
    assert get_type_hints(function)["return"] is sl.ColumnExpression
assert "shardloom._specialized_functions" in sys.modules
assert "shardloom._memory_sources" not in sys.modules
for name in (
    "from_rows", "from_batches", "from_result", "from_arrow_table", "from_arrow_ipc",
    "from_pandas", "from_vortex_ipc", "literal_table", "range", "sequence", "calendar",
    "dataframe_source_free_projection", "dataframe_generated_with_column",
):
    owner = name if name.startswith("from_") else "generated_" + name
    constructor = getattr(query, name)
    assert constructor is getattr(context, owner) is getattr(sl, name)
    assert name in query.__all__ and owner in context.__all__
    assert constructor is pickle.loads(f"cshardloom.query\n{name}\n.".encode())
    assert constructor.__doc__ and "return" in get_type_hints(constructor)
assert "shardloom._memory_sources" in sys.modules
assert ctx.range(2, 4).client is client
assert ctx.sequence(2, 4).client is client
assert client._native_backend is None and "shardloom._native" not in sys.modules
client.close()
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_plain_context_defers_report_families_and_preserves_public_references(self) -> None:
        script = r'''
import importlib
import inspect
import pickle
import sys
from typing import get_type_hints

import shardloom as sl

context = importlib.import_module("shardloom.context")
client = sl.ShardLoomClient(transport="native", memory_bytes=1 << 27, max_parallelism=2)
ctx = sl.context(client=client)
assert {"shardloom._context_services", "shardloom._native_stages",
        "shardloom._result_values", "shardloom._temporal"}.isdisjoint(sys.modules)
frame = ctx.read_parquet("absent.parquet").select("value")
assert frame.client is client and callable(sl.context)
assert "shardloom._context_services" not in sys.modules
assert "front_door_parity_matrix" in dir(ctx)
assert "shardloom._context_services" not in sys.modules
service = ctx.front_door_parity_matrix
assert service.__self__ is ctx and service.__func__ is sl.ShardLoomContext.front_door_parity_matrix
assert "shardloom._context_services" in sys.modules
frame = frame.filter(sl.col("value") > 1)
assert {"shardloom._input_schema", "shardloom._window", "shardloom._sql_ast"}.isdisjoint(sys.modules)
assert frame.filter("value > 2").client is client
assert "shardloom._sql_ast" in sys.modules and "shardloom._window" not in sys.modules
assert isinstance(sl.Window.partition_by("value"), sl.WindowSpec)
assert "shardloom._window" in sys.modules
args = dict(input_schema={}, output_schema={}, version="1", max_output_bytes=1024, workspace_bytes=0)
try:
    ctx.batch_functions.register("identity", lambda batch, invocation: batch, **args)
except ValueError as error:
    assert "trusted" in str(error)
else:
    raise AssertionError("missing trust declaration")
assert "shardloom._input_schema" not in sys.modules
try:
    ctx.batch_functions.register("identity", lambda batch, invocation: batch, trusted=True, rowwise=True, **args)
except ValueError as error:
    assert "nonempty" in str(error)
else:
    raise AssertionError("empty schema")
assert "shardloom._input_schema" in sys.modules

from shardloom import query

transforms = {"WorkflowPlanTransform", "WorkflowColumnTransform", "WorkflowRowTransform",
              "plan_transform", "column_transform", "row_transform", "RollingFrame"}
inspection = {"UnsupportedWorkflowReport", "WorkflowCertificationReport"}
assert (transforms | inspection) <= set(dir(query))
assert "shardloom._frame_transforms" not in sys.modules
assert "shardloom._frame_inspection" not in sys.modules
assert isinstance(frame.rolling(2), query.RollingFrame)
assert "shardloom._frame_transforms" in sys.modules
assert "shardloom._frame_inspection" not in sys.modules
for name in transforms | inspection:
    value = getattr(query, name)
    assert name in query.__all__
    if name in sl._exports.EXPORTS:
        assert value is getattr(sl, name)
    assert pickle.loads(f"cshardloom.query\n{name}\n.".encode()) is value
    assert pickle.loads(pickle.dumps(value)) is value
    get_type_hints(value)
assert "shardloom._frame_inspection" in sys.modules
assert get_type_hints(sl.LazyFrame.certify)["return"] is query.WorkflowCertificationReport

families = {"shardloom._context_" + name for name in (
    "capabilities", "outputs", "routes", "compatibility", "evidence",
)}
assert {"FrontDoorParityMatrix", "CapabilityView", "V1_SOURCE_PREPARED_ROUTE_IDS"} <= set(dir(context))
assert "WrapperConnectorRegistry" in context.__all__
assert not families.intersection(sys.modules)
assert "shardloom._workflow_catalog" not in sys.modules

matrix = ctx.front_door_parity_matrix()
assert get_type_hints(service)["return"] is context.FrontDoorParityMatrix
assert matrix.rows is context.FRONT_DOOR_PARITY_ROWS
assert matrix.all_no_fallback_no_external_engine
assert type(matrix) is get_type_hints(ctx.front_door_parity_matrix)["return"]
assert "shardloom._context_routes" in sys.modules
assert not families.intersection(sys.modules) - {
    "shardloom._context_routes", "shardloom._context_capabilities",
}
assert "shardloom._dataframe_catalog" not in sys.modules
assert context.V1_SOURCE_PREPARED_ROUTE_IDS == ("native_vortex_query",)
assert pickle.loads(pickle.dumps(matrix)) == matrix
assert get_type_hints(ctx.capabilities)["return"] is sl.diagnostics.ContextCapabilities

from shardloom import _context_reports
for name in _context_reports.__all__:
    value = getattr(context, name)
    assert value is getattr(_context_reports, name)
    assert name in context.__all__ and name in dir(context)
    if name in sl._exports.EXPORTS:
        assert value is getattr(sl, name)
    if inspect.isclass(value):
        assert pickle.loads(f"cshardloom.context\n{name}\n.".encode()) is value
        assert pickle.loads(pickle.dumps(value)) is value
        get_type_hints(value)
assert families <= set(sys.modules)
assert not hasattr(context, "UnknownReport")
assert client._native_backend is None and "shardloom._native" not in sys.modules
client.close()
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-B", "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_workflows_only_import_the_report_family_requested(self) -> None:
        script = r'''
import pickle
import sys
from typing import get_type_hints

import shardloom
from shardloom import client
from shardloom import _client_reports

owners = {f"shardloom.{module}" for module in _client_reports._OWNERS.values()}
assert not owners.intersection(sys.modules)
assert set(_client_reports.__all__).issubset(dir(client))
shardloom.sql("SELECT value FROM 'absent.vortex' LIMIT 1", transport="subprocess")
shardloom.read_vortex("absent.vortex", transport="subprocess").select("value")
assert shardloom.ShardLoomContext and shardloom.ShardLoomSession
ctx = shardloom.ShardLoomContext(transport="subprocess")
ctx.sql("SELECT value FROM 'absent.vortex' LIMIT 1")
context_module = sys.modules["shardloom.context"]
assert "DATAFRAME_METHOD_CAPABILITY_ROWS" in dir(context_module)
assert "shardloom._dataframe_catalog" not in sys.modules
assert "shardloom._workflow_catalog" not in sys.modules

routes = ctx.user_route_capability_report()
assert routes.rows is context_module.USER_ROUTE_CAPABILITY_ROWS
assert routes.rows is sys.modules["shardloom._workflow_catalog"].USER_ROUTE_CAPABILITY_ROWS
assert "shardloom._dataframe_catalog" not in sys.modules
from shardloom.context import DATAFRAME_METHOD_CAPABILITY_ROWS
assert DATAFRAME_METHOD_CAPABILITY_ROWS is sys.modules["shardloom._dataframe_catalog"].DATAFRAME_METHOD_CAPABILITY_ROWS
assert ctx.local_output_sink_scope_report().dataframe_methods is DATAFRAME_METHOD_CAPABILITY_ROWS
assert not owners.intersection(sys.modules), owners.intersection(sys.modules)

from shardloom.client import EvidenceSchemaRegistryReport
assert owners.intersection(sys.modules) == {"shardloom._client_evidence"}
assert get_type_hints(client.ShardLoomClient.evidence_schema)["return"] is EvidenceSchemaRegistryReport
assert shardloom.diagnostics.EvidenceSchemaRegistryReport is EvidenceSchemaRegistryReport
assert pickle.loads(b"cshardloom.client\nEvidenceSchemaRegistryReport\n.") is EvidenceSchemaRegistryReport
for name in _client_reports.__all__:
    report = getattr(client, name)
    assert report.__name__ == name and report is getattr(client, name)
    if name in shardloom._exports.EXPORTS:
        assert report is getattr(shardloom, name), name
assert owners.issubset(sys.modules)
for module, names in (
    (context_module, ("EngineSelectionPlan", "ComputeCapabilityMatrix", "VortexIngestSmokeReport")),
    (sys.modules["shardloom.query"], ("EngineSelectionPlan", "VortexIngestSmokeReport")),
    (sys.modules["shardloom.session"], ("VortexIngestSmokeReport",)),
):
    for name in names:
        assert name in module.__all__ and name in dir(module)
        assert getattr(module, name) is getattr(client, name)
    assert not hasattr(module, "NoSuchReport")
'''
        environment = dict(os.environ, PYTHONPATH=str(PACKAGE.parent))
        completed = subprocess.run(
            [sys.executable, "-c", script], cwd=ROOT, env=environment,
            capture_output=True, text=True, check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_generated_python_stubs_are_current_and_checked_in(self) -> None:
        for name in ("__init__.pyi", "diagnostics.pyi", "testing.pyi"):
            self.assertTrue((PACKAGE / name).is_file(), f"missing generated typing stub {name}")
        root_stub = (PACKAGE / "__init__.pyi").read_text(encoding="utf-8")
        self.assertIn("from ._version import __version__ as __version__", root_stub)
        self.assertNotIn("ClaimGateCloseoutReport", root_stub)
        self.assertNotIn("VortexWorkflowExecutionReport", root_stub)
        self.assertIn("from .query import Result as Result", root_stub)
        self.assertIn("def __getattr__(name: str) -> Any", root_stub)
        completed = subprocess.run(
            [sys.executable, "scripts/write_python_api_exports.py", "--check"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)


if __name__ == "__main__":
    unittest.main()
