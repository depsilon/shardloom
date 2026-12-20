# SPDX-License-Identifier: Apache-2.0
"""Reject incomplete Avro passes and changes in scan coverage."""
from copy import deepcopy
import csv
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parents[2] / "docs/benchmarks/native-requests-formats-2026-12-19/avro-buffer"
SIDES = ("control", "candidate")


class AvroBufferEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with patch.dict(sys.modules), patch.object(sys, "path", sys.path.copy()):
            for key in ("verify", "verify_scoped", "verify_first_use", "verify_inputs",
                        "native_request_clocks"):
                sys.modules.pop(key, None)
            cls.verify = runpy.run_path(str(HERE / "verify_buffer.py"))

    def test_decision_matches_the_recorded_table(self):
        self.assertIn(self.verify["report"](), (HERE / "README.md").read_text(encoding="utf8"))

    def test_projection_drop_matches_the_recorded_table(self):
        table = self.verify["report"](projection=True)
        self.assertIn(table, (HERE / "README.md").read_text(encoding="utf8"))

    def test_projection_needs_an_independent_pass_and_identical_work(self):
        reader = self.verify["formats"].rows
        pair = json.loads((HERE / "projection" / "verified.json").read_bytes())
        trace = reader(HERE / "projection" / "reader.csv", pair["trace"])
        (saved, fresh), (left, right) = self.verify["verified_projection"]()
        check = self.verify["check_projection"]
        check(pair, left, right, trace, trace, saved, fresh)
        recycled = [dict(right[0], packet_sha256=left[0]["packet_sha256"]), *right[1:]]
        damaged = [dict(trace[0], rows_decoded="0"), *trace[1:]]
        for receipt, rows, work, totals in (
            (dict(pair, prior_trace="0" * 64), right, trace, fresh),
            (pair, recycled, trace, fresh),
            (pair, right[:-1], trace, fresh),
            (pair, right, damaged, fresh),
            (pair, right, trace, saved),
        ):
            with self.assertRaises(ValueError):
                check(receipt, left, rows, work, trace, saved, totals)

    def test_incomplete_reviews_and_reused_builds(self):
        pair = json.loads((HERE / "verified.json").read_bytes())
        runs = [json.loads((HERE / side / "run.json").read_bytes()) for side in SIDES]
        writers = runs[0]["source_writers"]
        check = self.verify["check_builds"]
        check(pair, runs, writers)
        for change in (dict(answer_sha256="0" * 64), dict(prior_declaration_sha256="1" * 64),
                       dict(prior_packets=158), dict(tolerance_fields=4)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(dict(pair, **change), runs, writers)
        for change in (dict(attempts=160), dict(controls=52), dict(status={"passed": 158}),
                       dict(commitments={}), dict(source_writers={}), dict(formats=["csv"]),
                       dict(runtime=runs[0]["runtime"]), dict(tree=runs[0]["tree"])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(pair, [runs[0], dict(runs[1], **change)], writers)

    def test_reader_totals_require_the_same_slots_and_work(self):
        def trace(side):
            with (HERE / side / "reader.csv").open(encoding="utf8", newline="") as source:
                return list(csv.DictReader(source))

        left, right = map(trace, SIDES)
        check = self.verify["check_reads"]
        check(left, right)
        for rows in (right[:-1], right[::-1], right[1:] + right[:1]):
            with self.assertRaises(ValueError):
                check(left, rows)
        for field in ("data_read_requests", "source_workers", "data_read_bytes",
                      "projected_columns", "rows_decoded", "seq", "input_batches"):
            changed = deepcopy(right)
            changed[0][field] = "0"
            with self.subTest(field=field), self.assertRaises(ValueError):
                check(left, changed)
