# SPDX-License-Identifier: Apache-2.0
"""Offline controls. No native extension, third-party engine or benchmark execution."""
from __future__ import annotations

from copy import deepcopy
from decimal import Decimal
import hashlib
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "python" / "src"), str(ROOT / "benchmarks" / "traditional_analytics"),
                str(ROOT / "scripts")]

from query_timing_report import TIMING_BOUNDARY, TIMING_CLOCK
from query_surface.arrow_comparison import fixture, packet, report, run, worker


def fields():
    return dict(native_query_timing_clock=TIMING_CLOCK, native_query_timing_boundary=TIMING_BOUNDARY,
                native_query_timing_reported="true", native_query_execution_nanos="10",
                native_result_serialization_nanos="4", fallback_attempted="false",
                external_engine_invoked="false")


def records(engine):
    rows = []
    for query in fixture.contract()["sql"]:
        separate = engine in ("ShardLoom", "Polars")
        row = dict(query=query, rows=1_000_000, engine=engine, status="passed", schema="x: int64",
                   answer=fixture.answer(["x"], [[0]]), declaration_ns=5, sql_to_arrow_ns=60,
                   collect_ns=40 if separate else None, arrow_export_ns=15 if separate else None)
        if engine == "ShardLoom":
            row["fields"] = fields()
        rows.append(row)
    return rows


class ArrowComparisonTests(unittest.TestCase):
    def test_all_published_clocks_replay_and_tampering_fails(self):
        path = ROOT / "docs/benchmarks/parquet-arrow-2026-12-21"
        raw = (path / "baseline.json").read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), "36caeae3dfdffbf68acd8e4414e452b647549dbe8607924d27ae3b16c829ec06")
        baseline = packet.strict_json(raw)
        actual = packet.verify(baseline)
        self.assertTrue((path / "README.md").read_text().endswith(actual + "\n"))
        self.assertEqual(sum(len(rows) for size in baseline["results"].values() for rows in size.values()), 104)
        for section in ("inputs", "answers", "results"):
            damaged = deepcopy(baseline)
            del damaged[section]["5000000"]
            with self.assertRaises(ValueError):
                packet.verify(damaged)
        baseline["results"]["1000000"]["Polars"][0]["answer"]["rows"] += 1
        with self.assertRaisesRegex(ValueError, "mismatched result"):
            packet.verify(baseline)

    def test_only_exact_integral_results_are_coerced(self):
        ref = fixture.answer(["x"], [[-1, 0, 2**53 - 1]])
        self.assertEqual(ref, fixture.answer(["x"], [[-1.0, Decimal("0"), float(2**53 - 1)]]))
        for bad in (True, None, -2**53, 2**53, 10**400, 0.1, float("nan"), float("inf"),
                    Decimal("NaN"), Decimal("1.00000000000000001")):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                fixture.answer(["x"], [[bad]])
        self.assertNotEqual(ref, fixture.answer(["x"], [[-1, "0", 2**53 - 1]]))
        self.assertNotEqual(ref, fixture.answer(["x"], [[0, -1, 2**53 - 1]]))
        self.assertNotEqual(ref, fixture.answer(["X"], [[-1, 0, 2**53 - 1]]))
        for names, values in [(["x", "x"], [[0], [1]]), (["x", "y"], [[0], []]), ([], [])]:
            with self.assertRaises(ValueError):
                fixture.answer(names, values)

    def test_frozen_sizes_cases_and_order(self):
        contract = fixture.contract()
        self.assertEqual(len(contract["sql"]), 13)
        self.assertEqual(fixture.ROWS, (1_000_000, 5_000_000))
        self.assertEqual(fixture.ENGINES, ("ShardLoom", "Polars", "DuckDB", "DataFusion"))
        for n in fixture.ROWS:
            with self.assertRaisesRegex(ValueError, "answers changed"):
                fixture.verify_answers(n, {"expected": {}})
        seal = dict(cases={n: {"answers": {}, "files": {"fact.parquet": {"path": f"/{n}/fact.parquet"}}}
                           for n in contract["inputs"]},
                    engines=list(fixture.ENGINES), library={"path": "/lib"},
                    distributions={e.lower(): {"version": "v"} for e in fixture.ENGINES})
        jobs = list(run.jobs(seal))
        self.assertEqual(len(set(stem for stem, _ in jobs)), 8)
        self.assertEqual([j["engine"] for _, j in jobs], [*fixture.ENGINES, *reversed(fixture.ENGINES)])
        self.assertEqual([j["rows"] for _, j in jobs], [1_000_000] * 4 + [5_000_000] * 4)
        self.assertTrue(all(("library" in j) == (j["engine"] == "ShardLoom") for _, j in jobs))

    def test_one_execution_and_no_fabricated_splits(self):
        data = {e: records(e) for e in fixture.ENGINES}
        for engine, cases in data.items():
            with patch.object(report, "verify_answers", return_value={r["query"]: r["answer"] for r in cases}):
                report.validate(cases, engine, 1_000_000, {})
            total = report.totals(cases)
            self.assertEqual(total["Execution through Arrow"], 13 * 55)
            self.assertEqual(total["SQL through Arrow"], 13 * 60)
            self.assertEqual(total["SQL declaration"], 13 * 5)
            self.assertEqual(total["Engine execution"], 130 if engine == "ShardLoom" else None)
            self.assertEqual(total["Other work inside `collect()`"], 390 if engine == "ShardLoom" else None)
            separate = engine in ("ShardLoom", "Polars")
            self.assertEqual(total["Public `collect()`"], 520 if separate else None)
            self.assertEqual(total["Arrow export"], 195 if separate else None)
        self.assertIn("| ShardLoom | Polars | DuckDB | DataFusion |", report.table(data, fixture.ENGINES))
        data["DuckDB"].reverse()
        with self.assertRaises(ValueError):
            report.table(data, fixture.ENGINES)

    def test_wrong_cohorts_answers_and_unreconciled_times_fail(self):
        for engine in fixture.ENGINES:
            rows = records(engine)
            expected = {r["query"]: r["answer"] for r in rows}
            invalid = [rows[:-1], rows[::-1], [rows[0], *rows[:-1]]]
            changes = [dict(engine="bad"), dict(rows=5_000_000), dict(status="failed"),
                       dict(schema=""), dict(answer={}), dict(declaration_ns=True),
                       dict(sql_to_arrow_ns=5), dict(arrow_export_ns=17)]
            if engine == "ShardLoom":
                for key, value in (("nested_external_engine_invoked", "true"),
                                   ("native_query_timing_reported", "false"),
                                   ("native_query_execution_nanos", "41")):
                    changes.append({"fields": {**fields(), key: value}})
            else:
                changes.append({"fields": fields()})
            invalid.extend([{**rows[0], **change}, *rows[1:]] for change in changes)
            with patch.object(report, "verify_answers", return_value=deepcopy(expected)):
                for i, case in enumerate(invalid):
                    with self.subTest(engine=engine, variant=i), self.assertRaises(ValueError):
                        report.validate(case, engine, 1_000_000, {})

    def test_typed_report_and_legacy_conflicts(self):
        plan = Mock()
        result = plan.collect.return_value
        table = result.to_arrow.return_value
        table.column_names = ["x"]
        table.columns = [Mock()]
        table.columns[0].to_pylist.return_value = [3]
        result.envelope = SimpleNamespace(fields=(), field_map=fields(),
                                          fallback=SimpleNamespace(attempted=False, allowed=False, engine=None))
        with patch.object(worker.time, "perf_counter_ns", side_effect=[0, 5, 45, 60]):
            row = worker.observe("ShardLoom", lambda *args: plan, "q", "SQL")
        report.validate_native(row)
        self.assertEqual((row["collect_ns"], row["arrow_export_ns"], row["sql_to_arrow_ns"]), (40, 15, 60))
        plan.collect.assert_called_once_with(reuse=False, check=True)
        result.to_arrow.assert_called_once()
        entry = SimpleNamespace(key="fallback_attempted", value="false")
        for legacy in ((entry, entry), (SimpleNamespace(key="fallback_attempted", value="true"),)):
            result.envelope.fields = legacy
            with self.assertRaises(ValueError):
                worker.observe("ShardLoom", lambda *args: plan, "q", "SQL")

    def test_rival_reuse_requires_same_inputs_and_machine(self):
        current = {n: {"ShardLoom": "new"} for n in fixture.ROWS}
        old = {n: {e: "reference" for e in fixture.ENGINES} for n in fixture.ROWS}
        seal = dict.fromkeys(("contract", "system", "cpu", "architecture", "affinity", "python", "env",
                              "worker_sha256", "threads", "memory_gb", "cases"), "same")
        seal["distributions"] = {"numpy": {}, "pyarrow": {}}

        def combine(second):
            with patch.object(run, "completed", side_effect=[(current, ("ShardLoom",)), (old, fixture.ENGINES)]), \
                    patch.object(Path, "read_bytes", return_value=b""), \
                    patch.object(run, "strict_json", side_effect=[seal, second]):
                return run.with_rivals(Path("candidate"), Path("control"))

        merged, engines = combine(seal)
        self.assertEqual(engines, fixture.ENGINES)
        for n in fixture.ROWS:
            self.assertEqual(merged[n], {**old[n], "ShardLoom": "new"})
            self.assertEqual(old[n]["ShardLoom"], "reference")
        for key in ("cases", "cpu", "worker_sha256", "affinity", "threads"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                combine({**seal, key: "different"})
        with self.assertRaises(ValueError):
            combine({**seal, "distributions": {"numpy": {}, "pyarrow": {"sha256": "other"}}})
