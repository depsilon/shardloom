# SPDX-License-Identifier: Apache-2.0
"""Check the frozen first-use decision without a runtime or source files."""
from copy import deepcopy
import csv
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

HERE = (Path(__file__).resolve().parents[2] / "docs/benchmarks"
        / "native-requests-formats-2026-12-19/first-use")


def records(name):
    with (HERE / "candidate" / name).open(encoding="utf8", newline="") as source:
        return list(csv.DictReader(source))


class FirstUseEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with patch.dict(sys.modules), patch.object(sys, "path", sys.path.copy()):
            for key in ("verify_inputs", "verify", "native_request_clocks"):
                sys.modules.pop(key, None)
            cls.verify = runpy.run_path(str(HERE / "verify_first_use.py"))

    def test_same_inputs_and_unchanged_native_code_are_required(self):
        runs = json.loads((HERE / "runs.json").read_bytes())
        self.verify["check_builds"](runs)
        for key in ("binary", "library"):
            updated = deepcopy(runs)
            updated["candidate"]["runtime"][key] = "0" * 64
            with self.assertRaises(ValueError):
                self.verify["check_builds"](updated)
        for change in (dict(attempts=1124), dict(passed=489), dict(paired_digest="0" * 64),
                       dict(native_no_fallback=1124), dict(new_polars=1), dict(controls=211)):
            with self.assertRaises(ValueError):
                self.verify["check_builds"](dict(runs, candidate=dict(runs["candidate"], **change)))
        sources = records("sources.csv")
        for change in (dict(bytes="1"), dict(sha256="0" * 64), dict(original_ipc_sha256="1" * 64)):
            with self.assertRaises(ValueError):
                self.verify["check_sources"]([dict(sources[0], **change), *sources[1:]])

    def test_all_four_unpaired_inputs_need_complete_answer_and_worker_coverage(self):
        check = self.verify["check_extension"]
        base, ext, workers = (records(f) for f in ("observations.csv", "formats.csv", "source-workers.csv"))
        for rows in (ext[:-1], ext[::-1], [ext[1], *ext[1:]],
                     [dict(ext[0], status="engine_error"), *ext[1:]],
                     [*ext[:-1], dict(ext[-1], peak_reserved_bytes=str(2**31 + 1))]):
            with self.assertRaises(ValueError):
                check(base, rows, workers)
        for invalid in (workers[:-1], [dict(workers[0], source_workers="3"), *workers[1:]]):
            with self.assertRaises(ValueError):
                check(base, ext, invalid)

    def test_integrated_setup_preserves_the_new_writer_and_original_population(self):
        owners = HERE / "optional-owners"
        runs = json.loads((owners / "runs.json").read_bytes())
        check = self.verify["check_builds"]
        check(runs, owners=True)
        with self.assertRaises(ValueError):
            check(runs)
        changed = deepcopy(runs)
        changed["unchanged_format_files"]["direct-vortex"] = 20
        with self.assertRaises(ValueError):
            check(changed, owners=True)
        with self.assertRaises(ValueError):
            self.verify["check_sources"](records("sources.csv"), owners=True)
        with (owners / "candidate/sources.csv").open(encoding="utf8", newline="") as stream:
            files = list(csv.DictReader(stream))
        with self.assertRaises(ValueError):
            self.verify["check_sources"](files)
        for row in files:
            if row["format"] == "direct-vortex" and row["table"] == "fact":
                row["sha256"] = "f" * 64
                break
        with self.assertRaises(ValueError):
            self.verify["check_sources"](files, owners=True)

        current, changes, pairs = self.verify["verified"](owners=True)
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["dataframe"].faster[0], 459)
        self.assertEqual(changes["all"].faster[-1], 481)
        self.assertGreater(changes["all"].delta[1], 0)
        self.assertLess(changes["all"].delta[5], changes["interface"].delta[5])
        for name in ("matched", "prepared", "interface"):
            self.assertLess(changes[name].delta[-1], 0)
        self.assertIsNone(current["polars-parquet"][1])
        table = self.verify["report"](owners=True).split("\n\n")[0]
        self.assertIn(table, (owners / "README.md").read_text(encoding="utf8"))

    def test_workflow_uses_all_489_slots_once_and_keeps_the_engine_increase(self):
        current, changes, pairs = self.verify["verified"]()
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["dataframe"].faster[0], 458)
        self.assertEqual(changes["all"].faster[-1], 447)
        self.assertLess(changes["all"].delta[-1], 0)
        self.assertGreater(changes["interface"].delta[-1], 0)
        for i, delta in enumerate(changes["all"].delta):
            self.assertEqual(delta, sum(changes[name].delta[i] for name in ("matched", "prepared", "interface")))
        for name in ("matched", "prepared"):
            self.assertGreater(changes[name].delta[1], 0)
            self.assertLess(changes[name].delta[-1], 0)
        self.assertIsNone(current["polars-arrow-ipc"][1])
        report = self.verify["report"](regressions=True)
        table = report.split("\n\n")[0]
        self.assertIn(table, (HERE / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Unavailable"), 2)
        self.assertNotIn("Polars IPC", table)
        self.assertIn("795 parquet join Public `collect()` +", report)
        self.assertIn("735 arrow-ipc distinct Engine execution +", report)
        self.assertNotIn("direct-vortex window Engine execution +", report)
