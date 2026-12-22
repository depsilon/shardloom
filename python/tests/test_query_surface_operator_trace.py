# SPDX-License-Identifier: Apache-2.0
"""Unscored interval arithmetic and checks on the saved operator diagnostic."""

from collections import Counter
import csv
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks" / "traditional_analytics"))

from query_surface.overall_workload import operator_trace as trace


class OperatorTraceTests(unittest.TestCase):
    def test_nested_coincident_guards_and_unrecorded_gaps(self):
        # Guards emit on exit. Exactly coincident spans belong to the inner one.
        lane = [("payload.copy", 2, 5), ("join.output", 2, 5),
                ("group.measures", 5, 5), ("join.build", 7, 12)]
        self.assertEqual(list(trace.segments(lane, 1, 10)),
                         [(1, 2, None), (2, 5, "payload.copy"), (5, 7, None), (7, 10, "join.build")])
        with self.assertRaisesRegex(ValueError, "crossed"):
            list(trace.segments([("a", 1, 5), ("b", 4, 7)], 0, 8))
        with self.assertRaisesRegex(ValueError, "invalid"):
            list(trace.segments([("a", 13, 12)], 0, 8))

    def test_multiple_threads_charge_same_category_once_and_keep_mixed_time_separate(self):
        lanes = [[("scan.workers", 0, 10), ("engine.clock", 0, 10)],
                 [("join.probe", 1, 6)], [("join.equality", 3, 8)], [("group.measures", 5, 9)]]
        wall, active, work = trace.split_engine(lanes, 0, 10)
        self.assertEqual(wall, Counter({"Join probe": 4, "Measures": 1, trace.OVERLAP: 3, trace.REMAINDER: 2}))
        self.assertEqual(active, Counter({"Join probe": 7, "Measures": 4}))
        self.assertEqual(sum(work.values()), 24)

    def test_nearest_owner_and_bounds_are_preserved(self):
        lanes = [[("keys.leaf", 3, 6), ("keys.prepare", 2, 7), ("group.measures", 1, 8),
                  ("engine.clock", 1, 9), ("engine.root", 1, 9), ("collect.native", 0, 10)]]
        clocks = dict(collect_ns=14, engine_ns=8, other_ns=6)
        callers = Counter()
        wall, _, work, outer = trace.split_request(lanes, clocks, callers)
        self.assertEqual(callers, {("keys.leaf", "group.measures"): 3})
        self.assertEqual(work["group.measures"], 2)
        self.assertEqual(wall["Batch and key binding"], 5)
        self.assertEqual(outer, {"collect.native": 2, "outside_native_collect": 4})
        for bad, broken in [
            (lanes * 2, clocks), (lanes + [[("join.build", 0, 2)]], clocks),
            (lanes, dict(clocks, engine_ns=7)), (lanes, dict(clocks, other_ns=8)),
            (lanes + [[("unknown.scope", 4, 5)]], clocks),
        ]:
            with self.assertRaises(ValueError):
                trace.split_request(bad, broken)

    def test_portable_totals_reconcile_to_each_verified_engine_clock(self):
        base = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22" / "shared-execution"

        def table(name):
            with (base / f"diagnostic-{name}.csv").open(newline="") as f:
                return list(csv.DictReader(f))

        cases, stages, owners, callers = map(table, ("cases", "stages", "owners", "callers"))
        self.assertEqual(len(cases), 15)
        self.assertEqual(len({row["seq"] for row in cases}), 15)
        self.assertEqual(sum(int(row["engine_ns"]) for row in cases), 16_115_237_873)
        for case in cases:
            seq = case["seq"]
            elapsed = int(case["engine_ns"])
            rows = [row for row in stages if row["seq"] == seq]
            self.assertCountEqual([row["category"] for row in rows], [*trace.BUCKETS, trace.OVERLAP, trace.REMAINDER])
            self.assertEqual(sum(int(row["exclusive_wall_ns"]) for row in rows), elapsed)
            for row in rows:
                if row["category"] in trace.BUCKETS:
                    self.assertLessEqual(0, int(row["exclusive_wall_ns"]))
                    self.assertLessEqual(int(row["exclusive_wall_ns"]), int(row["active_wall_ns"]))
                    self.assertLessEqual(int(row["active_wall_ns"]), elapsed)
            outside = sum(int(row["self_thread_ns"]) for row in owners
                          if row["seq"] == seq and row["clock"] == "other_collect")
            self.assertEqual(outside, int(case["other_collect_ns"]))
            for stage in ("payload.copy", "join.output", "keys.leaf", "gather.column"):
                def total(source):
                    return sum(int(r["self_thread_ns"]) for r in source if r["seq"] == seq and r["stage"] == stage)
                self.assertEqual(total(callers), total(owners))
