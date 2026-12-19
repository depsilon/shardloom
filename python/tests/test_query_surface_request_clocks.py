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
        self.assertTrue(all(line.count("|") == 6 for line in lines))
        self.assertEqual(sum(line.count("Unavailable") for line in lines), 2)
        self.assertEqual(lines[0], "| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | "
                         "ShardLoom prepared Vortex |")
        self.assertEqual(lines[3], "| Engine execution | Unavailable | 3.976 | 3.694 | 5.424 |")
        self.assertEqual(lines[-1], "| **Complete workflow** | **9.126** | **15.172** | "
                         "**14.689** | **16.452** |")
        self.assertEqual(round(totals["polars-arrow-ipc"][5], 3), Decimal("9.553"))

    def test_workflow_rule_counts_every_request_once_and_drops_ties(self):
        before = RETAINED.parent / "deferred-client-methods"
        after = RETAINED.parent / "typed-declaration-owners"
        changes = REPORT["paired_changes"](
            records(before / "observations.csv"), records(before / "public-clocks.csv"),
            records(after / "observations.csv"), records(after / "public-clocks.csv"),
        )
        qualifies = runpy.run_path(str(ROOT / "verify_native_requests.py"))["workflow_improved"]
        self.assertTrue(qualifies(changes))
        total = changes["all"]
        self.assertGreater(total.delta[1], 0)
        self.assertEqual(round(total.delta[5], 6), Decimal("-2.095168"))
        self.assertEqual(total.faster[5], 466)
        with self.assertRaises(AssertionError):
            qualifies(dict(changes, all=total._replace(count=488)))
        control = changes["interface"]
        for delta in (Decimal(0), Decimal("0.000001")):
            candidate = dict(changes, all=total._replace(delta=(*total.delta[:5], delta)))
            with self.assertRaises(AssertionError):
                qualifies(candidate)
            adjusted = control.delta[5] + delta - total.delta[5]
            candidate["interface"] = control._replace(delta=(*control.delta[:5], adjusted))
            self.assertFalse(qualifies(candidate))

    def test_retained_parent_changes_include_controls_once(self):
        path = RETAINED.parent / "shared-frame-declarations"
        rows, clocks = records(path / "observations.csv"), records(path / "public-clocks.csv")
        differences = REPORT["paired_changes"](self.rows, self.clocks, rows, clocks)
        self.assertEqual(differences["all"].count, 489)
        self.assertEqual(differences["all"].faster[5], 450)
        self.assertEqual(differences["dataframe"].faster[0], 459)
        self.assertEqual(differences["dataframe"].faster[5], 447)
        self.assertEqual(differences["interface"].count, 12)
        self.assertEqual(round(differences["all"].delta[5], 3), Decimal("-6.111"))
        for index in range(6):
            by_role = sum(differences[k].delta[index] for k in ("matched", "prepared", "interface"))
            self.assertEqual(by_role, differences["all"].delta[index])
        for role in ("matched", "prepared"):
            self.assertGreater(differences[role].delta[1], 0)
            self.assertLess(differences[role].delta[5], 0)

    def test_clean_setup_compares_both_cohorts_to_the_retained_python_parent(self):
        parent = RETAINED.parent / "shared-frame-declarations"
        candidate = RETAINED.parent / "deferred-client-methods"
        changes = REPORT["paired_changes"](
            records(parent / "observations.csv"), records(parent / "public-clocks.csv"),
            records(candidate / "observations.csv"), records(candidate / "public-clocks.csv"),
        )
        qualifies = runpy.run_path(str(ROOT / "verify_native_requests.py"))["setup_improved"]
        self.assertTrue(qualifies(changes))
        self.assertEqual(changes["dataframe"].faster[0], 459)
        self.assertEqual(changes["all"].faster[5], 483)
        self.assertEqual(round(changes["all"].delta[5], 3), Decimal("-6.061"))
        for role in ("matched", "prepared"):
            for index in (0, 1, 5):
                with self.subTest(role=role, index=index):
                    delta = list(changes[role].delta)
                    delta[index] = Decimal(0)
                    tied = changes[role]._replace(delta=tuple(delta))
                    self.assertFalse(qualifies({**changes, role: tied}))

    def test_paired_clocks_reject_different_parent_or_incomplete_series(self):
        path = RETAINED.parent / "shared-frame-declarations"
        rows, clocks = records(path / "observations.csv"), records(path / "public-clocks.csv")
        changes = REPORT["paired_changes"]
        for items, field, value, message in (
            (rows, "role", "interface", "paired request"),
            (self.rows, "query", "other", "paired request"),
            (self.clocks, "seq", "-1", "paired packet"),
            (clocks, "current_packet_sha256", "0" * 64, "paired packet"),
            (rows, "prior_engine_s", "999", "retained parent"),
            (rows, "prior_collect_s", "999", "retained parent"),
            (clocks, "delivery_s", "-1", "invalid public clock"),
        ):
            with self.subTest(field=field):
                old = items[0][field]
                items[0][field] = value
                with self.assertRaisesRegex(ValueError, message):
                    changes(self.rows, self.clocks, rows, clocks)
                items[0][field] = old
        with self.assertRaises(ValueError):
            changes(self.rows, self.clocks, rows, clocks[:-1])
        with self.assertRaisesRegex(ValueError, "incomplete paired"):
            changes(self.rows[1:], self.clocks[1:], rows[1:], clocks[1:])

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
