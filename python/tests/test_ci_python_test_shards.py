from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[2]


def load_script(script_name: str, module_name: str) -> object:
    module_path = REPO_ROOT / "scripts" / script_name
    spec = importlib.util.spec_from_file_location(module_name, module_path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class PythonTestShardTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.runner = load_script("run_python_test_shard.py", "shard_runner_for_test")
        with patch.object(sys, "path", sys.path.copy()):
            cls.merger = load_script("merge_python_test_shard_evidence.py", "shard_merger_for_test")

    def test_discovery_matches_unittest_default_test_star_pattern(self) -> None:
        runner = self.runner

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            test_root = root / "python" / "tests"
            test_root.mkdir(parents=True)
            (test_root / "testfoo.py").write_text("", encoding="utf-8")
            (test_root / "test_bar.py").write_text("", encoding="utf-8")
            (test_root / "helper_test.py").write_text("", encoding="utf-8")

            discovered = runner.discover_test_modules(root)

        self.assertEqual(discovered, ["test_bar", "testfoo"])

    def test_shards_cover_discovered_modules_exactly_once(self) -> None:
        runner = self.runner
        discovered = {
            f"python.tests.{stem}" for stem in runner.discover_test_modules(REPO_ROOT)
        }
        observed: list[str] = []
        for shard in runner.SHARD_ORDER:
            modules = runner.module_names_for_shard(shard, REPO_ROOT)
            self.assertTrue(modules, shard)
            observed.extend(modules)

        self.assertEqual(set(observed), discovered)
        self.assertEqual(len(observed), len(set(observed)))
        self.assertIn("python.tests.test_release_scripts", observed)
        self.assertIn("python.tests.test_front_door_benchmark_publication", observed)

    def test_class_skip_is_one_event_and_starts_none_of_its_methods(self) -> None:
        runner = self.runner

        class Disabled(unittest.TestCase):
            @classmethod
            def setUpClass(cls):
                raise unittest.SkipTest("requires an installed extension")

            def test_first(self):
                self.fail("the fixture was disabled")

            def test_second(self):
                self.fail("the fixture was disabled")

        class Enabled(unittest.TestCase):
            def test_passes(self):
                pass

            @unittest.skip("individual opt-in")
            def test_skipped_method(self):
                self.fail("the method was disabled")

            @unittest.expectedFailure
            def test_known_problem(self):
                self.fail("explicit expected failure")

        fixture = types.ModuleType("shard_fixture")
        fixture.Disabled = Disabled
        fixture.Enabled = Enabled
        names = [fixture.__name__]
        with tempfile.TemporaryDirectory() as tmp, patch.dict(sys.modules, {fixture.__name__: fixture}):
            with contextlib.redirect_stderr(io.StringIO()):
                result, elapsed, count = runner.run_unittest_modules(names)
            row = runner.write_evidence(
                output_path=Path(tmp) / "core.json", shard="core", modules=names,
                test_count=count, elapsed_seconds=elapsed, result=result,
            )
        self.assertEqual(row["status"], "passed")
        self.assertEqual(row["test_count"], 5)
        self.assertEqual(row["started_count"], 3)
        self.assertEqual(row["passed_count"], 1)
        self.assertEqual(row["expected_failure_count"], 1)
        self.assertEqual(row["skipped_count"], 2)
        self.assertEqual(row["not_started_count"], 2)

    def _write_shards(self, root: Path, **overrides) -> None:
        for shard in self.runner.SHARD_ORDER:
            modules = self.runner.module_names_for_shard(shard, REPO_ROOT)
            count = len(modules)
            row = {
                "schema_version": self.runner.SCHEMA_VERSION,
                "status": "passed",
                "shard_id": shard,
                "modules": modules,
                "module_count": count,
                "test_count": count,
                "started_count": count,
                "not_started_count": 0,
                "passed_count": count,
                "skipped_count": 0,
                "expected_failure_count": 0,
                "unexpected_success_count": 0,
                "failure_count": 0,
                "error_count": 0,
                "elapsed_seconds": 0.1,
                "fallback_attempted": False,
                "external_engine_invoked": False,
            }
            row.update(overrides.get(shard, {}))
            (root / f"{shard}.json").write_text(json.dumps(row), encoding="utf-8")

    def test_merge_rejects_missing_shard_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_shards(root)
            (root / "release_scripts.json").unlink()
            report = self.merger.build_report(REPO_ROOT, root)
        self.assertEqual(report["status"], "failed")
        self.assertIn("missing Python test shard evidence for release_scripts", report["blockers"])

    def test_merge_rejects_failed_shard_status(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_shards(root, release_scripts={"status": "failed"})
            report = self.merger.build_report(REPO_ROOT, root)
        self.assertEqual(report["status"], "failed")
        self.assertIn("release_scripts: status=failed", report["blockers"])

    def test_merge_rejects_duplicate_unknown_and_misassigned_shards(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_shards(root)
            row = json.loads((root / "core.json").read_bytes())
            extra = root / "extra.json"
            for shard_id in ("core", "unknown"):
                with self.subTest(shard=shard_id):
                    extra.write_text(json.dumps({**row, "shard_id": shard_id}), encoding="utf-8")
                    self.assertEqual(self.merger.build_report(REPO_ROOT, root)["status"], "failed")
            extra.unlink()
            # All modules occur exactly once but the two named shards traded assignments.
            self._write_shards(root, release_scripts={"modules": ["python.tests.test_front_door_benchmark_publication"]},
                               front_door_benchmark_publication={"modules": ["python.tests.test_release_scripts"]})
            self.assertEqual(self.merger.build_report(REPO_ROOT, root)["status"], "failed")

    def test_merge_accepts_complete_shard_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_shards(root)
            report = self.merger.build_report(REPO_ROOT, root)
        self.assertEqual(report["status"], "passed")
        self.assertTrue(report["coverage_equivalent_to_discover"])
        self.assertEqual(report["shard_count"], len(self.runner.SHARD_ORDER))

    def test_merge_keeps_case_counts_distinct_from_skip_events_and_rejects_drift(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_shards(root, core=dict(test_count=20, started_count=8, passed_count=7,
                                               skipped_count=2, not_started_count=12))
            path = root / "core.json"
            original = json.loads(path.read_bytes())
            report = self.merger.build_report(REPO_ROOT, root)
            self.assertEqual(report["status"], "passed", report["blockers"])
            self.assertEqual(report["test_count"], 22)
            self.assertEqual(report["started_count"], 10)
            self.assertEqual(report["not_started_count"], 12)
            self.assertEqual(report["passed_count"], 9)
            self.assertEqual(report["skipped_count"], 2)
            self.assertEqual(report["shards"][0]["passed_count"], 7)
            for change in (
                {"passed_count": 9}, {"started_count": 6}, {"started_count": 21},
                {"not_started_count": 11}, {"skipped_count": -1}, {"passed_count": True},
                {"passed_count": "7"}, {"skipped_count": 0}, {"failure_count": 1},
                {"error_count": 1}, {"unexpected_success_count": 1}, {"module_count": 0},
            ):
                with self.subTest(change=change):
                    path.write_text(json.dumps({**original, **change}), encoding="utf-8")
                    self.assertEqual(self.merger.build_report(REPO_ROOT, root)["status"], "failed")


if __name__ == "__main__":
    unittest.main()
