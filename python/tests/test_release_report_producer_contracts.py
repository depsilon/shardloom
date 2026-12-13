# SPDX-License-Identifier: Apache-2.0
"""Exercise release consumers with current static report producers."""

from __future__ import annotations

import contextlib
import copy
import io
import json
import sys
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPTS = REPO_ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import check_release_readiness as readiness
import check_golden_workflows as golden
import check_v1_example_replay as replay
import check_user_route_capability_report as routes
import check_v1_correctness_conformance as conformance
import check_v1_local_output_sink_scope as output_scope
import check_v1_source_prepared_state_scope as source_scope
import check_v1_vortex_runtime_scope as vortex_scope
import check_admitted_semantics_matrix as admitted


class ReleaseReportProducerContractsTests(unittest.TestCase):
    def test_golden_complete_result_proof_reaches_replay_consumer(self) -> None:
        fields = {
            "result_values_json": '[{"id":1}]',
            "result_payload_complete": "true",
            "output_row_count": "1",
            "result_schema_json": json.dumps({"Struct": [{"names": ["id"], "dtypes": [{"Primitive": ["i64", False]}]}, False]}),
            "result_schema_format": "vortex.dtype.serde.v1",
            "fallback_attempted": "false", "external_engine_invoked": "false",
            "public_workflow_fallback_attempted": "false",
            "public_workflow_external_engine_invoked": "false",
        }
        for changed, value in ((None, None), ("result_values_json", '[{"id":2}]'),
                               ("result_payload_complete", "false"), ("external_engine_invoked", "true")):
            with self.subTest(changed=changed), tempfile.TemporaryDirectory() as directory:
                actual = dict(fields)
                if changed is not None:
                    actual[changed] = value
                payload = {"status": "success", "fallback": {"attempted": False, "allowed": False},
                           "fields": [{"key": key, "value": value} for key, value in actual.items()]}
                completed = subprocess.CompletedProcess([], 0, json.dumps(payload), "")
                with patch.object(golden, "run_subprocess", return_value=completed):
                    stage = golden.run_cli_stage(
                        repo_root=Path(directory), binary=Path("unused"), stage_dir=Path(directory),
                        stage_id="complete-readback", args=[], expected_fields={}, expected_rows=[{"id": 1}],
                    )
                self.assertEqual(stage["complete_result_rows_verified"], changed is None, stage["blockers"])
                self.assertEqual(replay.workflow_replay_verified({"stages": [stage]}), changed is None)
                if changed is None:
                    for field, invalid in (("complete_result_rows_verified", "true"),
                                           ("complete_result_row_count", -1), ("status", "failed")):
                        denied = copy.deepcopy(stage)
                        denied[field] = invalid
                        self.assertFalse(replay.workflow_replay_verified({"stages": [denied]}))

    def test_current_correctness_matrix_matches_executable_contract(self) -> None:
        matrix = json.loads((REPO_ROOT / conformance.DEFAULT_MATRIX).read_text())
        _, blockers = conformance._validate_matrix(matrix)
        self.assertEqual(blockers, [])

    def test_current_python_method_inventory_reaches_conformance_consumer(self) -> None:
        import check_python_user_surface_completion as producer
        from python.tests.test_release_scripts import ReleaseScriptTests

        rows = list(producer._load_dataframe_method_rows_from_source(
            REPO_ROOT / "python/src/shardloom/_dataframe_catalog.py"
        ))
        self.assertEqual(len(rows), conformance.EXPECTED_PYTHON_USER_SURFACE_METHOD_ROWS)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = conformance.ReportPaths()
            ReleaseScriptTests()._write_v1_correctness_conformance_fixture_reports(conformance, root)
            payload = json.loads((root / paths.python_user_surface).read_text())
        payload.update(method_matrix_row_count=len(rows), method_matrix_rows=rows)
        _, blockers = conformance._validate_python_user_surface(payload)
        self.assertEqual(blockers, [])
        for count in (len(rows) - 1, len(rows) + 1):
            with self.subTest(stale_count=count):
                _, blockers = conformance._validate_python_user_surface(
                    {**payload, "method_matrix_row_count": count}
                )
                self.assertTrue(any("method_matrix_row_count=" in item for item in blockers))
        _, blockers = conformance._validate_python_user_surface(
            {**payload, "method_matrix_rows": rows[:-1]}
        )
        self.assertTrue(any("method_matrix_rows count=" in item for item in blockers))

    def test_current_docs_replay_reaches_conformance_and_readiness_consumers(self) -> None:
        from python.tests.test_release_scripts import ReleaseScriptTests

        docs, blockers = replay.validate_doc_markers(REPO_ROOT)
        self.assertEqual(blockers, [])
        self.assertEqual(docs["status"], "passed")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = conformance.ReportPaths()
            ReleaseScriptTests()._write_v1_correctness_conformance_fixture_reports(conformance, root)
            path = root / paths.example_replay
            payload = json.loads(path.read_text())
            payload.update(
                docs_marker_source_count=docs["source_count"],
                docs_marker_count=docs["marker_count"],
                docs_marker_pass_count=docs["passed_marker_count"],
                docs_marker_status=docs["status"],
            )
            path.write_text(json.dumps(payload))
            report = conformance.build_report(root, paths)
        self.assertEqual(report["status"], "passed", report["blockers"])
        checks = self._readiness_checks({
            "v1-example-replay-report.json": payload,
            "v1-correctness-conformance-report.json": report,
        })
        for gate in ("v1_example_replay_gate", "v1_correctness_conformance_gate"):
            self.assertEqual(checks[gate]["blockers"], [])
        for count in (None, docs["source_count"] - 1, docs["source_count"] + 1, 6):
            with self.subTest(invalid_source_count=count):
                changed = {**payload, "docs_marker_source_count": count}
                _, blockers = conformance._validate_example_replay(changed)
                self.assertTrue(any("docs_marker_source_count" in item for item in blockers))
                checks = self._readiness_checks({"v1-example-replay-report.json": changed})
                self.assertTrue(any("docs_marker_source_count" in item
                                    for item in checks["v1_example_replay_gate"]["blockers"]))
                changed_report = copy.deepcopy(report)
                changed_report["summaries"]["example_replay"]["docs_marker_source_count"] = count
                checks = self._readiness_checks({"v1-correctness-conformance-report.json": changed_report})
                self.assertTrue(any("docs_marker_source_count" in item
                                    for item in checks["v1_correctness_conformance_gate"]["blockers"]))

    def test_conformance_counts_cover_actual_admitted_fixture_inventory(self) -> None:
        cases = admitted.executable_cases()
        diagnostics = admitted.unsupported_cases()
        case_ids = {case.case_id for case in [*cases, *diagnostics]}
        matrix = json.loads((REPO_ROOT / "docs/status/admitted-semantics-matrix.json").read_text())
        _, summary = admitted.validate_matrix_manifest(matrix, case_ids)
        self.assertEqual(summary["status"], "passed", summary["blockers"])
        self.assertEqual(len(cases), conformance.EXPECTED_EXECUTABLE_FIXTURES)
        self.assertEqual(len(diagnostics), conformance.EXPECTED_DIAGNOSTIC_CASES)
        for category, expected in (
            ("unsupported_diagnostic", conformance.EXPECTED_UNSUPPORTED_DIAGNOSTICS),
            ("runtime_error_diagnostic", conformance.EXPECTED_RUNTIME_ERROR_DIAGNOSTICS),
            ("invalid_shape_diagnostic", conformance.EXPECTED_INVALID_SHAPE_DIAGNOSTICS),
        ):
            with self.subTest(category=category):
                self.assertEqual(sum(case.support_state == category for case in diagnostics), expected)
        self.assertEqual(summary["row_count"], conformance.EXPECTED_ADMITTED_STAGE_COUNT_MIN)
        self.assertEqual(summary["v1_expected_validator_case_count"], conformance.EXPECTED_ADMITTED_VALIDATOR_CASES)
        self.assertEqual(summary["v1_required_runtime_row_count"], conformance.EXPECTED_ADMITTED_REQUIRED_RUNTIME_ROWS)

    def test_correctness_matrix_rejects_missing_stale_or_extra_route_counts(self) -> None:
        matrix = json.loads((REPO_ROOT / conformance.DEFAULT_MATRIX).read_text())
        for mutation in ("missing", "stale", "extra"):
            with self.subTest(mutation=mutation):
                changed = copy.deepcopy(matrix)
                counts = changed["expected_counts"]
                if mutation == "missing":
                    del counts["source_prepared_routes"]
                elif mutation == "stale":
                    counts["source_prepared_routes"] = 7
                else:
                    counts["retired_facade_route_count"] = 7
                _, blockers = conformance._validate_matrix(changed)
                self.assertTrue(any("expected_counts" in item for item in blockers), blockers)

    def test_conformance_accepts_actual_vortex_source_and_output_reports(self) -> None:
        for producer, consumer in (
            (vortex_scope.build_report, conformance._validate_vortex),
            (source_scope.build_report, conformance._validate_source),
            (output_scope.build_report, conformance._validate_output),
        ):
            with self.subTest(producer=producer.__module__):
                report = producer(REPO_ROOT)
                self.assertEqual(report["status"], "passed", report["blockers"])
                _, blockers = consumer(report)
                self.assertEqual(blockers, [])

    def _readiness_checks(self, reports: dict[str, dict]) -> dict[str, dict]:
        # Unrelated release inputs remain absent and blocked. Only the supplied
        # producer/consumer contracts are under test; no release is authorized.
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "readiness.json"
            with (
                patch.object(sys, "argv", ["check_release_readiness.py", "--repo-root", str(REPO_ROOT), "--output", str(output)]),
                patch.object(readiness, "load_json", side_effect=lambda path: reports.get(path.name)),
                contextlib.redirect_stdout(io.StringIO()),
            ):
                self.assertEqual(readiness.main(), 1)
            result = json.loads(output.read_text())
            self.assertFalse(result["public_release_claim_allowed"])
            return {row["name"]: row for row in result["checks"]}

    def test_readiness_accepts_admitted_diagnostics_and_rejects_stale_counts(self) -> None:
        from python.tests.test_release_scripts import ReleaseScriptTests

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ReleaseScriptTests()._write_v1_correctness_conformance_fixture_reports(conformance, root)
            report = json.loads((root / conformance.ReportPaths().admitted_semantics).read_text())
        name = "admitted-semantics-matrix-report.json"
        gate = "admitted_semantics_matrix_validator"
        self.assertEqual(self._readiness_checks({name: report})[gate]["blockers"], [])
        for field, stale in (
            ("unsupported_diagnostic_count", 21),
            ("invalid_shape_diagnostic_count", 1),
        ):
            with self.subTest(field=field):
                changed = copy.deepcopy(report)
                changed[field] = stale
                blockers = self._readiness_checks({name: changed})[gate]["blockers"]
                self.assertTrue(any(field in item for item in blockers), blockers)

    def test_readiness_accepts_actual_route_reports_and_rejects_admitted_external_route(self) -> None:
        reports = {
            "v1-vortex-runtime-scope-report.json": vortex_scope.build_report(REPO_ROOT),
            "user-route-capability-report.json": routes.build_report(REPO_ROOT),
        }
        checks = self._readiness_checks(reports)
        for name in ("v1_vortex_runtime_scope_gate", "user_route_capability_report"):
            self.assertEqual(checks[name]["blockers"], [])
        reports["v1-vortex-runtime-scope-report.json"]["user_route_rows"][1]["route_runtime_status"] = "global_runtime_supported"
        reports["user-route-capability-report.json"]["rows"][1]["owner"] = "shared_native_workflow"
        checks = self._readiness_checks(reports)
        for name in ("v1_vortex_runtime_scope_gate", "user_route_capability_report"):
            self.assertTrue(any("externally gated" in text for text in checks[name]["blockers"]))

    def test_readiness_accepts_actual_sink_summary_and_rejects_retired_route_count(self) -> None:
        summary, blockers = conformance._validate_output(output_scope.build_report(REPO_ROOT))
        self.assertEqual(blockers, [])
        reports = {"v1-correctness-conformance-report.json": {
            "schema_version": "shardloom.v1_correctness_conformance_report.v1",
            "status": "passed", "summaries": {"local_output_sink": summary},
        }}
        checks = self._readiness_checks(reports)
        mismatch = "local_output_sink.output_route_count="
        self.assertFalse(any(mismatch in text for text in checks["v1_correctness_conformance_gate"]["blockers"]))
        summary["output_route_count"] = 7
        checks = self._readiness_checks(reports)
        self.assertTrue(any(mismatch in text for text in checks["v1_correctness_conformance_gate"]["blockers"]))

    def test_readiness_consumes_complete_conformance_producer_and_requires_native_digests(self) -> None:
        # Reuse the existing complete input fixture, then run the actual producer.
        # The hard gate must accept its current output without invented aliases.
        from python.tests.test_release_scripts import ReleaseScriptTests

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            ReleaseScriptTests()._write_v1_correctness_conformance_fixture_reports(conformance, root)
            report = conformance.build_report(root, conformance.ReportPaths())
        self.assertEqual(report["status"], "passed", report["blockers"])
        report_name = "v1-correctness-conformance-report.json"
        gate = "v1_correctness_conformance_gate"
        checks = self._readiness_checks({report_name: report})
        self.assertEqual(checks[gate]["blockers"], [])
        semantic = report["summaries"]["admitted_semantics"]
        for retired in ("required_stage_correctness_digest_count", "required_stage_result_digest_count"):
            self.assertNotIn(retired, semantic)
        for field in (
            "required_stage_decoded_reference_digest_count",
            "required_stage_expected_output_digest_count",
            "required_stage_observed_output_digest_count",
            "required_stage_output_digest_match_count",
            "required_stage_expected_output_digest_source_count",
            "required_stage_observed_output_digest_source_count",
        ):
            for mutation in ("missing", "incomplete"):
                with self.subTest(field=field, mutation=mutation):
                    changed = copy.deepcopy(report)
                    values = changed["summaries"]["admitted_semantics"]
                    if mutation == "missing":
                        del values[field]
                    else:
                        values[field] -= 1
                    checks = self._readiness_checks({report_name: changed})
                    self.assertTrue(any(field in item for item in checks[gate]["blockers"]))
        for field in ("method_matrix_row_count", "method_matrix_row_list_count"):
            for mutation in ("missing", "incomplete"):
                with self.subTest(python_surface_count=field, mutation=mutation):
                    changed = copy.deepcopy(report)
                    values = changed["summaries"]["python_user_surface"]
                    if mutation == "missing":
                        del values[field]
                    else:
                        values[field] -= 1
                    checks = self._readiness_checks({report_name: changed})
                    self.assertTrue(any(field in item for item in checks[gate]["blockers"]))
        changed = copy.deepcopy(report)
        changed["matrix_summary"]["expected_count_field_count"] = 34
        checks = self._readiness_checks({report_name: changed})
        self.assertTrue(any("expected_count_field_count" in item for item in checks[gate]["blockers"]))
        for field in (
            "executable_fixture_count", "v1_expected_validator_case_count", "v1_required_runtime_row_count",
            "required_semantic_case_count", "required_unsupported_case_count",
            "required_executable_stage_evidence_count", "required_unsupported_stage_evidence_count",
            "required_stage_artifact_ref_count", "required_stage_no_fallback_count",
            "required_stage_no_external_engine_count", "required_unsupported_stage_diagnostic_field_count",
        ):
            with self.subTest(stale_count=field):
                changed = copy.deepcopy(report)
                changed["summaries"]["admitted_semantics"][field] -= 1
                checks = self._readiness_checks({report_name: changed})
                self.assertTrue(any(field in item for item in checks[gate]["blockers"]))
        for field in ("required_semantic_case_count", "required_unsupported_case_count"):
            with self.subTest(stale_matrix_count=field):
                changed = copy.deepcopy(report)
                changed["matrix_summary"][field] -= 1
                checks = self._readiness_checks({report_name: changed})
                self.assertTrue(any(field in item for item in checks[gate]["blockers"]))


if __name__ == "__main__":
    unittest.main()
