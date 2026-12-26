# SPDX-License-Identifier: Apache-2.0
"""Reconcile historical engine clocks and work counts without invoking an engine."""

import csv
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[2]
EVIDENCE = ROOT / "docs/benchmarks/evidence"
SHARED = EVIDENCE.parent / "overall-workload-2026-12-22/shared-execution"
NS = 10**9


def rows(name):
    with (SHARED / name).open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


class HistoricalEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.inputs = json.loads((SHARED / "history-inputs.json").read_bytes())
        cls.history = rows("full43-history.csv")

    def receipt(self, name):
        raw = (EVIDENCE / name).read_bytes()
        self.assertEqual(sha256(raw).hexdigest(), self.inputs["receipts"][name])
        return json.loads(raw, parse_float=Decimal)

    def test_clickbench_clock_identity_and_complete_results(self):
        adaptive = self.receipt("native-adaptive-prepared-full43-2026-11-02.json")
        later = self.receipt("native-preparation-contracts-2026-11-02/acceptance.json")
        self.assertEqual(adaptive["input_rows"], 99_997_497)
        self.assertEqual(sha256((ROOT / "benchmarks/clickbench/queries.sql").read_bytes()).hexdigest(),
                         "4afa04814edf3a4c52ff26fd87ea3b5dd92c7264b2d8d69ee718709f3df6f09b")
        self.assertEqual([int(row["query"]) for row in self.history], list(range(1, 44)))
        self.assertEqual(sum(int(row["rows"]) for row in self.history), 381)
        direct = adaptive["prior_direct_parquet_observation"]
        self.assertFalse(direct["same_runtime"])
        self.assertEqual(direct["evidence"]["sha256"], self.inputs["receipts"]["full43-dynamic-r1-acceptance.json"])
        self.assertEqual(self.inputs["clickbench"][1]["summary_sha256"],
                         adaptive["retained_local_evidence"]["query_summary"]["sha256"])
        self.assertTrue(adaptive["full43"]["independent_complete_results_verified"])
        self.assertTrue(later["full43_acceptance"]["full_result_validation"])
        self.assertTrue(later["full43_acceptance"]["no_fallback"])
        first, last = adaptive["full43"], later["full43_acceptance"]
        for i, (source, report, clock) in enumerate([
            (adaptive, first, "adaptive_engine_ns"), (later, last, "later_engine_ns"),
        ], start=1):
            self.assertEqual(self.inputs["clickbench"][i]["source"], source["source_revision"])
            self.assertEqual((report["queries"], report["executions_per_query"]), (43, 1))
            for row, sample in zip(self.history, report["per_query"], strict=True):
                self.assertEqual((int(row["query"]), int(row["rows"]), row["result_sha256"]),
                                 (sample["query"], sample["rows"], sample["result_sha256"]))
                self.assertEqual(int(row[clock]), sample["engine_execution_seconds"] * NS)
        for column, seconds, under_second, under_tenth in (
            ("direct_engine_ns", direct["engine_execution_seconds"], 13, 4),
            ("adaptive_engine_ns", first["engine_execution_seconds"], 25, 10),
            ("later_engine_ns", last["query_engine_execution_seconds"], 24, 10),
        ):
            values = [int(row[column]) for row in self.history]
            self.assertGreater(min(values), 0)
            self.assertEqual(sum(values), seconds * NS)
            self.assertEqual(sum(value < NS for value in values), under_second)
            self.assertEqual(sum(value < NS // 10 for value in values), under_tenth)

    def test_strategy_extract_has_a_specific_parent(self):
        for old, row in zip(rows("last-full43-strategies.csv"), self.history, strict=True):
            self.assertEqual(old["query"], row["query"])
            self.assertEqual(Decimal(old["engine_execution_seconds"]) * NS, int(row["adaptive_engine_ns"]))
        self.assertEqual(sum(int(row["direct_sql_changed"]) for row in self.history), 35)
        for name, expected in [
            ("prepared_sql_changed", [28, 29]), ("projection_changed", [19]),
        ]:
            self.assertEqual([int(r["query"]) for r in self.history if r[name] == "1"], expected)
        self.assertEqual([int(r["query"]) for r in self.history if r["partitions"] == "64"],
                         [11, 13, 14, 15, 17, 34, 35])
        self.assertEqual(self.history[17]["output_strategy"], "source_order_limited_group_admission_no_sort")
        self.assertEqual(self.history[32]["output_strategy"], "capillary_two_pass_numeric_pair_count_topk_late_measures")

    def test_seven_statement_source_probe_is_a_separate_comparison(self):
        probe = self.receipt("native-source-strategy-probe-2026-11-02/acceptance.json")
        self.assertEqual(probe["status"], "passed")
        self.assertEqual(probe["query_ids"], [1, 3, 13, 19, 20, 24, 34])
        for label, ns in (("parquet", 98_624_293_789), ("vortex", 9_732_908_874)):
            route = probe["routes"][label]
            self.assertTrue(route["all_selected_results_independently_replayed"])
            self.assertEqual(sum(s["engine_execution_seconds"] * NS for s in route["queries"]), ns)
            self.assertEqual(sum(s["rows"] for s in route["queries"]), 46)
            for key, sample in zip(probe["query_ids"], route["queries"], strict=True):
                self.assertEqual(key, sample["query_id"])
                self.assertEqual(sample["result_sha256"], self.history[key - 1]["result_sha256"])

    def test_independent_input_order_controls(self):
        stats = json.loads((SHARED / "key-distribution.json").read_bytes())
        self.assertEqual(set(stats), {
            "c_custkey", "o_orderkey", "o_custkey", "l_orderkey", "l_partkey", "l_suppkey",
            "ps_partkey", "ps_suppkey",
        })
        for name, column in stats.items():
            with self.subTest(field=name):
                self.assertRegex(column["source"], "^[0-9a-f]{64}$")
                self.assertLessEqual(column["distinct"], column["runs"])
                self.assertLess(column["inversions"], column["runs"])
                self.assertEqual(column["runs"] + column["adjacency_hits"], column["rows"])
                for window, split in column["splits"].items():
                    self.assertLessEqual(split, (column["rows"] - 1) // int(window))
                    self.assertLessEqual(split, column["adjacency_hits"])
        ordered = stats["l_orderkey"]
        self.assertEqual([ordered[k] for k in ("rows", "distinct", "runs", "longest", "inversions")],
                         [4_881_060, 1_220_000, 1_220_000, 7, 0])
        self.assertEqual(ordered["splits"], {"1024": 3593, "8192": 446, "32768": 120})
        for name, hits in (("l_partkey", 33), ("l_suppkey", 565)):
            self.assertEqual(stats[name]["source"], ordered["source"])
            self.assertEqual(stats[name]["adjacency_hits"], hits)
            self.assertGreater(stats[name]["inversions"], 0)

    def test_source_aware_lanes_keep_separate_clocks_and_activation(self):
        records = rows("source-aware-history.csv")
        self.assertEqual(len(records), 3 * 2 * 24)
        self.assertEqual(len({r["cli_sha256"] for r in self.inputs["source_aware"]}), 3)
        self.assertEqual(len({r["extension_sha256"] for r in self.inputs["source_aware"]}), 3)
        reference = [(r["query"], r["case"], r["rows"]) for r in records[:24]]
        self.assertEqual([int(v[0]) for v in reference], list(range(1, 25)))
        for role, cold, resident in (
            ("parent", 1_977_698_827, 1_893_274_827),
            ("candidate", 1_555_910_083, 1_553_448_878),
            ("merged", 1_637_177_745, 1_611_111_537),
        ):
            for session, total in (("cold_process_cli", cold), ("warm_resident_session", resident)):
                lane = [r for r in records if r["role"] == role and r["session"] == session]
                self.assertEqual([(r["query"], r["case"], r["rows"]) for r in lane], reference)
                times = [int(r["engine_ns"]) for r in lane]
                self.assertEqual(sum(times), total)
                self.assertTrue(all(0 < value < NS for value in times))
                self.assertEqual(sum(value < NS // 10 for value in times), 19)
                if role == "parent":
                    continue
                by_case = {r["case"]: r for r in lane}
                for name, selected in (("agg", 50_000), ("proj", 10_000)):
                    row = by_case[f"G3_filtered_{name}_where_parquet"]
                    self.assertEqual([int(row[k]) for k in ("keys_decoded", "keys_selected", "payload_decoded")],
                                     [1_000_000, selected, selected])
                for name, expected in (("parquet", [32, 0, 50_011, 1]), ("vortex", [0, 489, 0, 1])):
                    row = by_case[f"G5_multi_join_agg_{name}"]
                    fields = ("direct_batches", "declined_batches", "direct_rows", "pushed_filters")
                    self.assertEqual([int(row[field]) for field in fields], expected)


if __name__ == "__main__":
    unittest.main()
