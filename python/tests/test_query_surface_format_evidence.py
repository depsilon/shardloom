# SPDX-License-Identifier: Apache-2.0
"""Portable format results need no local binaries, prepared inputs or external engines."""
import csv
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2] / "docs/benchmarks/native-requests-formats-2026-12-19"
_before = sys.path[:]
try:
    VERIFY = runpy.run_path(str(ROOT / "verify.py"))
finally:
    sys.path[:] = _before


def records(path):
    with path.open(encoding="utf8", newline="") as stream:
        return list(csv.DictReader(stream))


class FormatEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.base = records(VERIFY["BASE"] / "observations.csv")
        self.rows = records(ROOT / "observations.csv")
        self.failure = next(row for row in self.rows if row["status"] != "passed")

    def test_scoped_direct_record_requires_paired_answers_and_the_entire_format(self):
        directory = ROOT / "direct-dictionary"
        before = sys.path[:]
        try:
            with patch.dict(sys.modules):
                for name in ("verify_inputs", "verify"):
                    sys.modules.pop(name, None)
                verifier = runpy.run_path(str(directory / "verify_direct.py"))
        finally:
            sys.path[:] = before
        table = verifier["report"]()
        self.assertIn(table, (directory / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Unavailable"), 2)
        self.assertNotIn("Incomplete", table)
        pair = json.loads((directory / "verified.json").read_bytes())
        run = json.loads((directory / "run.json").read_bytes())
        parent = json.loads((ROOT / "shared-inputs/runs.json").read_bytes())["candidate"]
        for change in (dict(attempts=158), dict(status={"passed": 158, "engine_error": 1}),
                       dict(controls=52), dict(formats=["csv"]), dict(runtime=parent["runtime"]),
                       dict(commitments={}), dict(tree=parent["tree"])):
            with self.assertRaises(ValueError):
                verifier["validate_pair"](pair, {**run, **change}, parent)
        for change in (dict(answer_sha256="0" * 64), dict(packets=158),
                       dict(declaration_sha256="1" * 64), dict(parent_manifest="9" * 64)):
            with self.assertRaises(ValueError):
                verifier["validate_pair"]({**pair, **change}, run, parent)

    def test_exact_saved_table_and_separate_unscored_check(self):
        table = VERIFY["report"]()
        self.assertIn(table, (ROOT / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Incomplete"), 6)
        self.assertEqual(table.count("Unavailable"), 2)
        self.assertNotIn("Polars IPC", table)
        self.assertEqual((self.failure["format"], self.failure["seq"]), ("direct-vortex", "794"))
        self.assertIn("| 105.305 | 8.130 | 119.046 | Incomplete | 5.636 |", table)

    def test_failure_cannot_be_replaced_by_repair_or_scored_as_zero(self):
        for replacement in (dict(status="passed"), dict(current_engine_s="0"), dict(rows="31")):
            with self.subTest(replacement=replacement), self.assertRaisesRegex(ValueError, "denial"):
                VERIFY["validate_requests"](self.base,
                    [dict(row, **replacement) if row is self.failure else row for row in self.rows])
        run = json.loads((ROOT / "run.json").read_text())
        repair = json.loads((ROOT / "repair.json").read_text())
        for change in (dict(attempts=2), dict(scored=True), dict(memory_bytes=4 << 30),
                       dict(source_sha256="0" * 64), dict(original_request_sha256="1" * 64)):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "separate"):
                VERIFY["validate_repair"](dict(repair, **change), run, self.rows,
                                          records(ROOT / "sources.csv"))

    def test_same_slots_sources_and_valid_per_request_clocks(self):
        verify = VERIFY["validate_requests"]
        for sample in (self.rows[:-1], self.rows[1:] + self.rows[1:2]):
            with self.assertRaises(ValueError):
                verify(self.base, sample)
        for change in (dict(query="unknown"), dict(current_engine_s="9"), dict(workflow_s="NaN"),
                       dict(prepared_input_bytes_written="1"), dict(surface="cli_sql"),
                       dict(packet_sha256=self.rows[1]["packet_sha256"])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify(self.base, [dict(self.rows[0], **change), *self.rows[1:]])
        sources = records(ROOT / "sources.csv")
        recipe = json.loads((ROOT.parent / "native-requests-2026-12-13/requests.json").read_text())
        for change in (dict(rows="1"), dict(original_ipc_sha256="0" * 64)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                VERIFY["validate_sources"]([dict(sources[0], **change), *sources[1:]], recipe)
