# SPDX-License-Identifier: Apache-2.0
"""Replay the public clocks offline. The engine and the comparator are never imported."""
import csv
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path
import runpy
import unittest

ROOT = Path(__file__).resolve().parents[2] / "docs" / "benchmarks"
REPORT = runpy.run_path(str(ROOT / "native_request_clocks.py"))
RETAINED = REPORT["SAVED"].parent / "grouped-list-spans"


def records(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


class PublicClockTests(unittest.TestCase):
    def setUp(self):
        self.rows = records(RETAINED / "observations.csv")
        self.clocks = records(RETAINED / "public-clocks.csv")
        self.saved = records(REPORT["SAVED"] / "lifecycle.csv")

    def compare(self):
        return REPORT["compare"](self.rows, self.clocks, self.saved)

    def test_common_denominators_and_unavailable_clocks(self):
        totals = self.compare()
        self.assertEqual(set(totals), set(REPORT["COLUMNS"]))
        for name, (setup, engine, other, collect, delivery, complete) in totals.items():
            self.assertLess(abs(setup + collect + delivery - complete), Decimal("0.000001"))
            if name.startswith("polars-"):
                self.assertEqual((engine, other), (None, None))
            else:
                self.assertEqual(engine + other, collect)
        lines = REPORT["table"](totals).splitlines()
        self.assertEqual(len(lines), 8)
        self.assertTrue(all(line.count("|") == 7 for line in lines))
        self.assertEqual(sum(line.count("Unavailable") for line in lines), 4)
        self.assertEqual(lines[3], "| Engine execution | 3.976 | Unavailable | 3.694 | Unavailable | 5.424 |")
        self.assertEqual(lines[-1], "| **Complete workflow** | **15.172** | **9.126** | **14.689** | "
                         "**9.553** | **16.452** |")

    def test_controls_are_validated_but_do_not_enter_the_format_columns(self):
        totals = self.compare()
        i = next(i for i, r in enumerate(self.rows) if r["role"] == "interface")
        for k in ("setup_s", "workflow_s"):
            self.clocks[i][k] = str(Decimal(self.clocks[i][k]) + 100)
        self.assertEqual(self.compare(), totals)
        self.rows[i]["surface"] = "other"
        with self.assertRaisesRegex(ValueError, "unequal"):
            self.compare()

    def test_reordering_and_stale_receipts_fail_closed(self):
        for values in (self.rows, self.clocks, self.saved):
            values[0], values[1] = values[1], values[0]
            with self.assertRaisesRegex(ValueError, "alignment"):
                self.compare()
            values[0], values[1] = values[1], values[0]
        self.clocks[0]["current_packet_sha256"] = "f" * 64
        with self.assertRaisesRegex(ValueError, "alignment"):
            self.compare()

    def test_incomplete_unequal_or_duplicate_requests_fail(self):
        for data in (self.rows, self.clocks, self.saved):
            last = data.pop()
            with self.assertRaises(ValueError):
                self.compare()
            data.append(last)
        self.rows[0]["rows"] = "999999"
        with self.assertRaisesRegex(ValueError, "unequal"):
            self.compare()
        self.rows[1]["polars_saved_seq"] = self.rows[0]["polars_saved_seq"]
        with self.assertRaisesRegex(ValueError, "nonunique"):
            self.compare()

    def test_unequal_clocks_and_fabricated_counterparts_fail(self):
        for row, field, value in (
            (self.rows[0], "current_engine_s", "100"),
            (self.rows[0], "current_collect_s", "NaN"),
            (self.rows[0], "current_status", "failed"),
            (self.clocks[0], "delivery_s", "-1"),
            (self.saved[0], "polars_setup_s", "Infinity"),
            (self.saved[0], "polars_workflow_s", "123"),
            (self.saved[-1], "polars_setup_s", "0"),
        ):
            previous = row[field]
            row[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                self.compare()
            row[field] = previous
        prepared = next(r for r in self.rows if r["role"] == "prepared")
        prepared["polars_collect_s"] = "0"
        with self.assertRaisesRegex(ValueError, "unmatched"):
            self.compare()

    def test_extraction_binds_raw_receipt_to_its_declaration_and_slot(self):
        row = dict(self.rows[0], rows="1", current_engine_s="2", current_collect_s="3")
        query = {"case_identity": "a", "id": row["query"]}
        obs = dict(complete_consumption=True, surface=row["surface"], execution_mode="first_query_fresh_session",
                   clocks=dict(engine_timing_reported=True, engine_execution_seconds=2, collect_call_seconds=3,
                               setup_and_declaration_seconds=4, delivery_seconds=5, complete_workflow_seconds=12))
        entry = [row["profile"], row["query"], row["format"], "native", row["surface"], row["role"]]

        def packet(*, digest=None):
            raw = json.dumps(dict(query, execution_engine="native", status="passed",
                                  observation=obs, actual={"rows": [[42]]}))
            file = dict(utf8=raw, bytes=len(raw), sha256=digest or hashlib.sha256(raw.encode()).hexdigest())
            body = dict(entry=entry, seq=int(row["seq"]), files={"one.stdout.json": file})
            data = gzip.compress(json.dumps(body).encode())
            row["current_packet_sha256"] = hashlib.sha256(data).hexdigest()
            return data

        extract = REPORT["extract"]
        data = packet()
        self.assertEqual(extract(row, data, query)["workflow_s"], 12)
        with self.assertRaisesRegex(ValueError, "packet hash"):
            extract(row, data + b" ", query)
        with self.assertRaisesRegex(ValueError, "declaration"):
            extract(row, data, dict(query, case_identity="b"))
        with self.assertRaisesRegex(ValueError, "archived output"):
            extract(row, packet(digest="bad"), query)
        obs["complete_consumption"] = False
        with self.assertRaisesRegex(ValueError, "completed request"):
            extract(row, packet(), query)
        entry[3] = "other"
        with self.assertRaisesRegex(ValueError, "slot differs"):
            extract(row, packet(), query)
