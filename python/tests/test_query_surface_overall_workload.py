# SPDX-License-Identifier: Apache-2.0
"""Unscored replay controls. No benchmark input, native module or competitor needed."""

import csv
from copy import deepcopy
import json
from decimal import Decimal
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "python" / "src"), str(ROOT / "benchmarks" / "traditional_analytics"),
                str(ROOT / "scripts")]

from query_timing_report import TIMING_BOUNDARY, TIMING_CLOCK
from query_surface.overall_workload import answers, packet, recheck, report, score


def case(index=0):
    return dict(workload="Distribution sensitivity", profile="uniform", case=f"shape{index}",
                budget_mib=2048, sql=f"SELECT {index}")


def sample():
    return dict(status="returned", declaration_ns=5, collect_ns=40, arrow_export_ns=15,
                sql_to_arrow_ns=60, schema="a: int64", answer=answers.encode(["a"], [[1]]),
                fields=dict(native_query_timing_clock=TIMING_CLOCK, native_query_timing_boundary=TIMING_BOUNDARY,
                            native_query_timing_reported="true", native_query_execution_nanos="12",
                            native_result_serialization_nanos="4", fallback_attempted="false",
                            external_engine_invoked="false"))


def fixture():
    cases = [case(i) for i in range(111)]
    expected = {"uniform": {c["case"]: sample()["answer"] for c in cases}}
    run = dict(engine="ShardLoom", comparison=dict(protocol=deepcopy(score.PROTOCOL)), build={},
               sessions=[dict(profile="uniform", budget_mib=2048, setup_ns=6, import_ns=1,
                              context_ns=2, registration_ns=3)],
               samples=[{}], guard_failures=[], records=[dict(case=c, observation=sample()) for c in cases])
    return dict(cases=cases), expected, run


class OverallWorkloadTests(unittest.TestCase):
    def test_engine_breakdown_charges_whole_queries_once_and_excludes_other_rows(self):
        common = [dict(case(), case="inner_10"), dict(case(), case="inner_10", budget_mib=256),
                  dict(case(), case="q10", profile="tpch")]

        def timed(engine):
            return dict(status="pass", declaration_ns=1_000, engine_ns=engine, other_ns=2_000,
                        collect_ns=engine + 2_000, arrow_export_ns=3_000, sql_to_arrow_ns=engine + 6_000)

        rows = {packet.key(c): timed(t) for c, t in zip(common, [5_000, 15_000, 60_000], strict=True)}
        rows[packet.key(case(99))] = timed(9_000_000_000)
        run = dict(sessions=[], rows=rows)
        lines = report.query_breakdown(common, run)
        self.assertEqual(lines[-3:], [
            "| TPC-H | 1 | 75.00% | 0.000001 | 0.000060 | 0.000002 | 0.000003 | 0.000066 |",
            "| Joins | 2 | 25.00% | 0.000002 | 0.000020 | 0.000004 | 0.000006 | 0.000032 |",
            "| **All common answers** | 3 | 100.00% | 0.000003 | 0.000080 | 0.000006 | 0.000009 | 0.000098 |",
        ])
        rows[packet.key(common[0])]["other_ns"] += 1
        with self.assertRaisesRegex(ValueError, "incomplete ShardLoom"):
            report.query_breakdown(common, run)

    def test_portable_evidence_preserves_populations_and_all_clocks(self):
        base = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        evidence = json.loads((base / "environment.json").read_text())
        self.assertEqual(evidence["comparison"]["protocol"], score.PROTOCOL)
        self.assertEqual({e: v["receipt_sha256"] for e, v in evidence["engines"].items()}, recheck.FIRST)
        with (base / "cases.csv").open(newline="") as stream:
            cases = list(csv.DictReader(stream))
        self.check_portable_clocks(base, evidence, cases, 89)

    def test_repaired_workload_keeps_the_same_queries_clocks_and_competitor_receipts(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        self.check_transition(root, root / "relational", 89, 21)

    def test_join_demand_keeps_both_comparisons_and_reuses_the_local_rivals(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        newest = root / "join-demand"
        self.check_transition(root / "relational", newest, 110, 0)
        inherited = self.check_transition(root, newest, 89, 21, immediate=False)
        self.assertEqual(inherited["candidate_ns"], 8_855_064_002)

    def check_transition(self, root, repaired, required, gained, *, immediate=True):
        parent = json.loads((root / "environment.json").read_text())
        evidence = json.loads((repaired / "environment.json").read_text())
        self.assertEqual(evidence["comparison"], parent["comparison"])
        if immediate:
            self.assertEqual(evidence["parent_sha256"], parent["engines"]["ShardLoom"]["receipt_sha256"])
        for engine in packet.ENGINES[1:]:
            self.assertEqual(evidence["engines"][engine], parent["engines"][engine])
        with (root / "cases.csv").open(newline="") as stream:
            original = list(csv.DictReader(stream))
        with (repaired / "cases.csv").open(newline="") as stream:
            current = list(csv.DictReader(stream))

        def native_run(rows):
            return dict(engine="ShardLoom", comparison=evidence["comparison"], rows={
                packet.key(dict(c, budget_mib=int(c["budget_mib"]))):
                dict(status=c["ShardLoom_status"], sql_to_arrow_ns=int(c["ShardLoom_sql_to_arrow_ns"] or 0))
                for c in rows
            })

        # Compare the exact parent population before crediting restored coverage.
        verdict = score.decision(native_run(original), native_run(current))
        if immediate:
            self.assertEqual(json.loads(json.dumps(verdict)), evidence["decision"])
        self.assertEqual(verdict["cases"], required)
        self.assertEqual(len(verdict["gained"]), gained)
        self.assertEqual(len(current), 111)
        for old, new in zip(original, current, strict=True):
            self.assertEqual(packet.key(old), packet.key(new))
            self.assertEqual(old["sql_sha256"], new["sql_sha256"])
            for k in old:
                if k.startswith(tuple(packet.ENGINES[1:])) or "_supplied_" in k:
                    self.assertEqual(old[k], new[k], (packet.key(new), k))
            passed = new["case"] != "monthly_like"
            self.assertEqual(new["ShardLoom_status"], "pass" if passed else "semantics")
            if not passed:
                self.assertEqual(new["ShardLoom_detail"], "verified truncating cast")
                self.assertEqual(new["DuckDB_detail"], "verified nearest-even cast")
            self.assertEqual(new["common"] == "True", all(new[e + "_status"] == "pass" for e in packet.ENGINES))
        self.check_portable_clocks(repaired, evidence, current, 109)
        return verdict

    def check_portable_clocks(self, base, evidence, cases, common_size):
        self.assertEqual(len(cases), 111)
        self.assertEqual(len({packet.key(c) for c in cases}), 111)
        common = [c for c in cases if c["common"] == "True"]
        self.assertEqual(len(common), common_size)
        displayed = (base / "timings.md").read_text()
        columns = []
        for e in packet.ENGINES:
            local = {}
            for c in cases:
                passed = c[e + "_status"] == "pass"
                self.assertEqual(bool(c[e + "_sql_to_arrow_ns"]), passed)
                if c["suite"] == "Constrained":
                    self.assertNotEqual(c["local_fastest_eligible"], "Polars")
                if c not in common:
                    continue
                self.assertTrue(passed)
                data = {n: int(c[e + "_" + n]) if c[e + "_" + n] else None for n in report.ALL}
                self.assertEqual(data["engine_ns"] is not None, e == "ShardLoom")
                if e == "ShardLoom":
                    self.assertEqual(data["engine_ns"] + data["other_ns"], data["collect_ns"])
                if e in ("ShardLoom", "Polars"):
                    self.assertEqual(sum(data[n] for n in score.CLOCKS[:3]), data["sql_to_arrow_ns"])
                local[(*packet.key(c)[:2], int(c["budget_mib"]), c["case"])] = dict(data, status="pass")
            run = dict(sessions=evidence["engines"][e]["sessions"], rows=local)
            columns.append(report.clocks(run, list(local)))
        for label, name in report.METRICS:
            self.assertIn(report.line(label, [c[name] for c in columns]), displayed)

    def test_external_medians_and_statuses(self):
        c = case()
        rows = [dict(**c, engine=e, status="pass", timed_ms=[2, 3, 1], median_ms=2,
                     difference=None, warm_ms=20) for e in packet.ENGINES]
        entry = dict(**c, fastest_correct_rival="DataFusion", ratio=1)
        for e in packet.ENGINES:
            entry.update({e + "_status": "pass", e + "_median_ms": "2"})
        self.assertEqual(len(packet.validate_rows([c], rows, [entry])[packet.key(c)]), 4)
        for bad in (rows + [rows[0]], rows[1:], [dict(rows[0], median_ms=3), *rows[1:]],
                    [dict(rows[0], sql="SELECT 99"), *rows[1:]]):
            with self.assertRaises(ValueError):
                packet.validate_rows([c], bad, [entry])
        with self.assertRaises(ValueError):
            packet.validate_rows([c], rows, [entry, entry])
        self.assertIsNone(packet.checked_median(dict(status="timeout", timed_ms=[])))
        self.assertNotIn("Polars", packet.eligible(dict(c, budget_mib=256)))

    def test_complete_answers_and_decimal_tolerance(self):
        encoded = answers.encode(["a", "b"], [[2, 1], [Decimal("2.0"), None]])
        self.assertIsNone(answers.compare([[1, None], [2, 2]], encoded, True))
        self.assertIsNotNone(answers.compare([[1, None], [1, None]], encoded, True))
        self.assertIsNotNone(answers.compare(encoded, dict(encoded, names=["b", "a"]), False))
        self.assertIsNotNone(answers.compare(encoded, dict(encoded, columns=[[2], [2, None]]), False))
        self.assertFalse(answers.equal(1, True, True))
        self.assertFalse(answers.equal(1.1, 1.2, True))
        self.assertTrue(answers.equal(1.1, 1.1000000002, True))
        for number in (float("inf"), Decimal("NaN")):
            with self.assertRaises(ValueError):
                answers.cell(number)

    def test_semantic_difference_is_separate_from_bad_values(self):
        c = dict(case(), case="monthly_like")
        expected = {"uniform": {"monthly_like": answers.encode(["a"], [[1]]),
                                "rounded_month": answers.encode(["a"], [[2]])}}
        for i, status in ((1, "semantics"), (2, "semantics"), (3, "mismatch")):
            r = dict(sample(), answer=answers.encode(["a"], [[i]]))
            self.assertEqual(score.summarize(c, expected, r, "ShardLoom")["status"], status)

    def test_check_clocks_and_no_fallback(self):
        r = sample()
        score.check_clocks(r, "ShardLoom", 2048)
        for k, v in (("collect_ns", 20), ("sql_to_arrow_ns", 45), ("arrow_export_ns", -1)):
            with self.assertRaises(ValueError):
                score.check_clocks(dict(r, **{k: v}), "ShardLoom", 2048)
        for k, v in (("external_engine_invoked", "true"), ("native_query_execution_nanos", "41"),
                     ("execution_resource_observed_native_peak_reserved_bytes", str(257 * 1024**2))):
            with self.assertRaises(ValueError):
                score.check_clocks(dict(r, fields={**r["fields"], k: v}), "ShardLoom", 256)
        r.pop("fields")
        score.check_clocks(r, "Polars", 2048)
        for engine in ("DuckDB", "DataFusion"):
            with self.assertRaises(ValueError):
                score.check_clocks(r, engine, 2048)
            score.check_clocks(dict(r, collect_ns=None, arrow_export_ns=None), engine, 2048)

    def test_one_observation_per_case(self):
        packet_data, expected, run = fixture()
        self.assertEqual((score.PROTOCOL["warmups"], score.PROTOCOL["samples"]), (0, 1))
        record = score.replay(packet_data, expected, run)
        self.assertEqual(len(record["rows"]), 111)
        for bad in (dict(run, records=run["records"][:-1]), dict(run, records=run["records"][::-1]),
                    dict(run, records=run["records"] * 2), dict(run, sessions=[]),
                    dict(run, guard_failures=["deadline"]), dict(run, samples=[])):
            with self.assertRaises(ValueError):
                score.replay(packet_data, expected, bad)

    def test_required_parent_cases_and_new_coverage(self):
        data, expected, run = fixture()
        run["records"][1]["observation"] = dict(status="timeout", error="deadline")
        parent = score.replay(data, expected, run)
        run["records"][1]["observation"] = sample()
        upgraded = score.replay(data, expected, run)
        tie = score.decision(parent, upgraded)
        self.assertEqual((tie["decision"], tie["cases"], len(tie["gained"])), ("drop", 110, 1))
        self.assertEqual(score.decision(upgraded, parent)["decision"], "invalid")
        run["records"][0]["observation"].update(arrow_export_ns=14, sql_to_arrow_ns=59)
        candidate = score.replay(data, expected, run)
        self.assertEqual(score.decision(parent, candidate)["decision"], "retain")
        self.assertEqual(score.decision(parent, candidate)["delta_ns"], -1)
        self.assertEqual(score.decision(candidate, upgraded)["decision"], "drop")
        run["records"][0]["observation"]["answer"]["columns"][0][0] = 2
        self.assertEqual(score.decision(parent, score.replay(data, expected, run))["decision"], "invalid")
        candidate["comparison"] = dict(candidate["comparison"], cpu="other")
        with self.assertRaises(ValueError):
            score.decision(parent, candidate)


if __name__ == "__main__":
    unittest.main()
