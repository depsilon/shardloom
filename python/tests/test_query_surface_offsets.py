# SPDX-License-Identifier: Apache-2.0
"""Exercise the two Vortex writer origins without generating test data."""
from copy import deepcopy
import csv
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

HERE = Path(__file__).resolve().parents[2] / "docs/benchmarks/native-requests-formats-2026-12-19/offset-width"


def records(name):
    with (HERE / name).open(encoding="utf8", newline="") as source:
        return list(csv.DictReader(source))


class OffsetEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with patch.dict(sys.modules), patch.object(sys, "path", sys.path.copy()):
            for key in ("verify", "verify_inputs", "verify_first_use", "native_request_clocks"):
                sys.modules.pop(key, None)
            cls.verify = runpy.run_path(str(HERE / "verify_offsets.py"))
        cls.proof = json.loads((HERE / "verified.json").read_bytes())

    def test_table_includes_the_prepared_regression(self):
        self.assertIn(self.verify["report"](), (HERE / "README.md").read_text(encoding="utf8"))
        groups, _ = self.verify["verified"]()
        old, new, before, after = map(self.verify["totals"], groups)
        self.assertGreater(after[1], before[1])
        self.assertLess(new[1] + after[1], old[1] + before[1])

    def test_independent_builds_both_origins_and_complete_audits(self):
        saved = json.loads((HERE.parent / "first-use/runs.json").read_bytes())["candidate"]
        run = json.loads((HERE / "direct-run.json").read_bytes())
        check = self.verify["check_runs"]
        check(self.proof, saved, run)
        for side, change in (("direct", dict(prior_packets=158)),
                             ("control", dict(tolerance_fields=4)),
                             ("candidate", dict(answer_sha256="0" * 64)),
                             ("candidate", dict(declaration_sha256="1" * 64)),
                             ("control", dict(runtime=run["runtime"])),
                             ("candidate", dict(attempts=160))):
            changed = deepcopy(self.proof)
            changed[side].update(change)
            with self.subTest(side=side, change=change), self.assertRaises(ValueError):
                check(changed, saved, run)

    def test_reordered_inputs_and_mismatched_preparation(self):
        left, right = (records(f"{s}-ingest.csv") for s in ("control", "candidate"))
        clocks = self.verify["clocks"]
        recipe = json.loads((clocks.ROOT / "native-requests-2026-12-13/requests.json").read_bytes())
        check = self.verify["check_ingest"]
        check(left, right, self.proof, recipe)
        for rows in (right[:-1], right[::-1], right[1:] + right[1:2]):
            with self.assertRaises(ValueError):
                check(left, rows, self.proof, recipe)
        for key in ("source_sha256", "writer", "logical_identity", "rows", "ingest_ms",
                    "receipt_sha256", "readback_sha256", "artifact", "batches"):
            changed = deepcopy(right)
            changed[0][key] = "0"
            with self.subTest(key=key), self.assertRaises(ValueError):
                check(left, changed, self.proof, recipe)

    def test_file_identity_both_offsets_and_all_chunks_are_required(self):
        prepared = [records(f"{s}-ingest.csv") for s in ("control", "candidate")]
        check = self.verify["check_layouts"]
        with (HERE.parent / "first-use/candidate/sources.csv").open(encoding="utf8", newline="") as f:
            old = [r for r in csv.DictReader(f) if r["format"] == "direct-vortex"]
        inputs = {"direct": (old, records("direct-sources.csv")), "prepared": prepared}
        layouts = records("layouts.csv")
        check(layouts, inputs)
        for key in ("sha256", "items_offset_type", "detail_offset_type", "detail_chunks",
                    "ranked_segments", "items_rows", "file_bytes", "ranked_bytes"):
            altered = [*layouts[:-1], dict(layouts[-1], **{key: "0"})]
            with self.subTest(key=key), self.assertRaises(ValueError):
                check(altered, inputs)

    def test_no_reused_packet_or_missing_request(self):
        left, right = (records(f"{s}-observations.csv") for s in ("control", "candidate"))
        check = self.verify["check_slots"]
        check(right, left, set())
        with self.assertRaises(ValueError):
            check(right, left, {right[-1]["packet_sha256"]})
        for rows in (right[:-1], right[::-1], right[1:] + right[:1]):
            with self.assertRaises(ValueError):
                check(rows, left, set())
        for change in (dict(peak_reserved_bytes=str((2 << 30) + 1)), dict(rows="0"),
                       dict(status="engine_error"), dict(current_engine_s="999")):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check([dict(right[0], **change), *right[1:]], left, set())
