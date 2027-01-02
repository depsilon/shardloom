# SPDX-License-Identifier: Apache-2.0
"""Unscored replay controls. No benchmark input, native module or competitor needed."""

import csv
from copy import deepcopy
import json
from decimal import Decimal
from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "python" / "src"), str(ROOT / "benchmarks" / "traditional_analytics"),
                str(ROOT / "scripts")]

from query_timing_report import TIMING_BOUNDARY, TIMING_CLOCK
from query_surface.overall_workload import (
    answers, boundary, impact, packet, reader_report, recheck, report, score, inputs as generations, worker,
)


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
    def test_worker_reports_reproduce_unused_capacity_from_their_own_requests(self):
        from query_surface.overall_workload.cpu.scaling import capacity_table

        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        for folder in sorted(root.glob("worker-scaling-*")):
            if folder.name == "worker-scaling-joins":  # Predates the capacity breakdown.
                continue
            with self.subTest(folder=folder.name):
                with (folder / "requests.csv").open(newline="") as file:
                    requests = list(csv.DictReader(file))
                self.assertEqual(len(requests), 3 * 4 * 111)
                table = capacity_table(requests)
                self.assertIn(table, (folder / "README.md").read_text())

    def test_tpch_priorities_use_the_retained_build_and_weighted_cpu(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        with (root / "shared-completed-total-ranking" / "cases.csv").open(newline="") as file:
            cases = [row for row in csv.DictReader(file) if row["family"] == "TPC-H"]
        with (root / "worker-scaling-completed-total-ranking" / "requests.csv").open(newline="") as file:
            calls = [row for row in csv.DictReader(file) if row["family"] == "TPC-H"]
        queries = {f"q{number:02d}" for number in range(1, 23)}
        self.assertCountEqual([row["case"] for row in cases], queries)
        widths = {"one": "1", "four": "4", "auto": "10"}
        formats = ["Parquet", "Direct Vortex", "ORC", "Arrow IPC"]
        self.assertCountEqual(
            [(r["case"], r["format"], r["policy"], r["lanes"], r["status"]) for r in calls],
            [(q, f, p, w, "pass") for q in queries for f in formats for p, w in widths.items()],
        )
        engines = ["ShardLoom", "Vortex", "ORC", "IPC"]
        self.assertTrue(all(r[f"{e}_status"] == "pass" for r in cases for e in engines))

        def utilization(keys, policy, clock="sql_to_arrow"):
            selected = [r for r in calls if r["case"] in keys and r["policy"] == policy]
            cpu = sum(int(r[f"{clock}_process_ns"]) for r in selected)
            wall = sum(int(r[f"{clock}_wall_ns"]) * int(r["lanes"]) for r in selected)
            return f"{100 * cpu / wall:.1f}%"

        def times(keys):
            return [sum(int(r[f"{e}_engine_ns"]) for r in cases if r["case"] in keys)
                    for e in engines]

        text = (root / "shared-typed-group-merges" / "tpch.md").read_text()
        ranking = []
        for query in sorted(queries, key=lambda q: -sum(times({q}))) + ["All 22"]:
            keys = queries if query == "All 22" else {query}
            values = times(keys)
            fields = [query if keys == queries else query.upper()]
            fields.extend(f"{n / 1e6:,.3f}" for n in [sum(values), *values])
            fields.extend([utilization(keys, "four"), utilization(keys, "auto"),
                           utilization(keys, "auto", "collect")])
            ranking.append("| " + " | ".join(fields) + " |")
        self.assertEqual(text.splitlines()[-len(ranking):], ranking)

        seen = []
        for row in text.splitlines():
            if not row.startswith("| "):
                continue
            fields = row.strip("| ").split(" | ")
            if len(fields) != 6 or not fields[1][0].isdigit():
                continue
            keys = ["q" + index for index in fields[1].split(", ")]
            seen.extend(keys)
            ns = sum(times(keys))
            self.assertEqual(fields[2:], [
                f"{ns / 1e9:.3f}", f"{100 * ns / sum(times(queries)):.1f}%",
                utilization(keys, "four"), utilization(keys, "auto"),
            ])
        self.assertCountEqual(seen, queries)

    def test_cpu_scaling_pairs_by_input_and_budget_and_uses_weighted_clocks(self):
        from query_surface.overall_workload.cpu.scaling import breakdown, paired

        def observation(mode, budget, wall, cpu):
            return dict(engine="ShardLoom", format="Parquet", policy=mode, family="Joins",
                        profile="uniform", budget_mib=budget, case="inner", status="pass", detail="",
                        sql_to_arrow_wall_ns=wall, sql_to_arrow_process_ns=cpu)

        rows = [observation("one", 256, 100, 100), observation("one", 2048, 20, 20),
                observation("four", 2048, 5, 20), observation("four", 256, 55, 145),
                observation("auto", 256, 30, 200), observation("auto", 2048, 6, 30)]
        one_four, four_auto, one_auto = breakdown(rows)
        self.assertEqual(one_four["speedup"], 2)
        self.assertEqual(one_four["after_cores"], 165 / 60)
        self.assertEqual(four_auto["cpu_added_ns"], 65)
        self.assertEqual(four_auto["slower_more_cpu"], 1)
        self.assertEqual(four_auto["extra_elapsed_ns"], 1)
        self.assertEqual(one_auto["elapsed_saved_ns"], 84)
        for invalid in (rows[:-1], rows + [rows[-1]],
                        [*rows[:-1], dict(rows[-1], format="ORC")],
                        [*rows[:-1], dict(rows[-1], family="Grouping")],
                        [*rows[:-1], dict(rows[-1], status="mismatch")]):
            with self.assertRaises(ValueError):
                list(paired(invalid, "four", "auto"))

    def test_scaling_rejects_wrong_grants_and_sibling_engine_requests(self):
        from query_surface.overall_workload.cpu import cpu_study
        self.assertEqual(tuple(cpu_study.policies("ShardLoom", True)), ("one", "four", "auto"))
        for engine in ("Polars", "DuckDB", "DataFusion"):
            self.assertEqual(tuple(cpu_study.policies(engine, False)), ("four", "auto"))
            with self.assertRaises(ValueError):
                cpu_study.policies(engine, True)
        for mode, workers in (("one", 1), ("four", 4), ("auto", 10)):
            origin = "automatic" if mode == "auto" else "context"
            fields = dict(execution_resource_admitted_max_parallelism=workers,
                          execution_resource_admitted_memory_bytes=256 << 20,
                          execution_resource_observed_native_peak_reserved_bytes=256 << 20,
                          native_relational_source_workers=workers, native_relational_operator_workers=1,
                          execution_resource_parallelism_origin=origin)
            cpu_study.validate_grant(fields, mode, 10, 256)
            for field, bad in (("native_relational_source_workers", workers + 1),
                               ("native_relational_operator_workers", 0),
                               ("native_relational_operator_workers", workers + 1),
                               ("execution_resource_admitted_max_parallelism", workers + 1),
                               ("execution_resource_admitted_memory_bytes", 257 << 20),
                               ("execution_resource_observed_native_peak_reserved_bytes", (256 << 20) + 1),
                               ("execution_resource_parallelism_origin", "call")):
                with self.subTest(mode=mode, field=field, bad=bad), self.assertRaises(ValueError):
                    cpu_study.validate_grant({**fields, field: bad}, mode, 10, 256)

    def test_unscored_cpu_requests_reconcile_with_sessions_and_complete_workload(self):
        for folder, trial, clocks in (
            ("worker-occupancy", "shared-chain-reductions", {
                "four": [7_744_242_958, 21_689_334_000],
                "auto": [6_292_313_421, 32_115_638_000],
            }),
            ("worker-scaling", "shared-worker-grants", {
                "one": [16_732_225_626, 16_707_772_000],
                "four": [7_887_098_786, 22_645_272_000],
                "auto": [6_071_667_126, 32_025_336_000],
            }),
            ("worker-scaling-joins", "shared-witness-partials", {
                "one": [16_090_569_134, 16_077_055_000],
                "four": [6_814_107_955, 21_600_310_000],
                "auto": [5_118_651_499, 31_961_346_000],
            }),
        ):
            with self.subTest(folder=folder):
                self.check_cpu_receipts(folder, trial, clocks)

    def check_cpu_receipts(self, folder_name, trial, clocks):
        from query_surface.overall_workload.cpu import cpu_study, scaling as scale
        from query_surface.overall_workload.packet import digest
        report = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = report / folder_name
        scaling = "one" in clocks
        identity = json.loads((folder / "identity.json").read_text())
        scripts = Path(cpu_study.__file__).parent
        expected = ({name: digest(scripts / name) for name in ("cpu_study.py", "cpu_worker.py")}
                    if scaling else cpu_study.PAIRED_DIAGNOSTIC)
        self.assertEqual(identity["diagnostic"], expected)
        receipts = identity["receipts"]
        formats = {"Parquet", "Direct Vortex", "ORC", "Arrow IPC"}
        sources = {("ShardLoom", kind) for kind in formats}
        if not scaling:
            sources.update((name, "Parquet") for name in ("Polars", "DuckDB", "DataFusion"))
        self.assertCountEqual([(r["engine"], r["format"]) for r in receipts], sources)
        runs = {(engine, kind, mode) for engine, kind in sources
                for mode in cpu_study.policies(engine, scaling)}

        def read(path):
            with path.open(newline="") as stream:
                return list(csv.DictReader(stream))

        def metadata(r):
            return r["profile"], r["budget_mib"], r["case"], r["family"]

        def reconcile(r, total, parts):
            for measure in ("_wall_ns", "_process_ns", "_caller_ns"):
                values = [int(r[p + measure]) for p in parts]
                self.assertGreaterEqual(min(values), 0)
                self.assertEqual(int(r[total + measure]), sum(values))

        evidence = json.loads((report / trial / "environment.json").read_text())
        control = {"Direct Vortex": "vortex", "ORC": "orc", "Arrow IPC": "ipc"}
        for receipt in receipts:
            if receipt["engine"] == "ShardLoom":
                source = receipt["format"]
                expected_run = (evidence["engines"]["ShardLoom"] if source == "Parquet"
                                else evidence[control[source]])
                self.assertEqual(receipt["build"], expected_run["build"])
                self.assertEqual(receipt["manifest"], expected_run.get("manifest_sha256"))
        cases = list(map(metadata, read(report / trial / "cases.csv")))
        requests = read(folder / "requests.csv")
        sessions = read(folder / "sessions.csv")
        self.assertEqual((len(requests), len(sessions)), (111 * len(runs), 6 * len(runs)))
        for engine, source, mode in runs:
            def subset(rows):
                return [v for v in rows if (v["engine"], v["format"], v["policy"]) == (engine, source, mode)]

            samples = subset(requests)
            self.assertEqual(list(map(metadata, samples)), cases)
            setup = subset(sessions)
            self.assertEqual([(r["profile"], r["budget_mib"]) for r in setup],
                             list(dict.fromkeys(c[:2] for c in cases)))
            for r in setup:
                reconcile(r, "setup", ("import", "context", "registration"))
            for r in samples:
                reconcile(r, "sql_to_arrow", ("declaration", "execution_to_arrow"))
                self.assertEqual(r["lanes"], {"one": "1", "four": "4", "auto": "10"}[mode])
                if r["case"] == "monthly_like":
                    self.assertEqual(r["status"], "semantics")
                    rounding = "nearest-even" if engine == "DuckDB" else "truncating"
                    self.assertEqual(r["detail"], f"verified {rounding} cast")
                elif engine == "DataFusion" and r["case"] == "q01":
                    self.assertEqual(r["status"], "mismatch")
                else:
                    self.assertEqual(r["status"], "pass")
                if engine in ("ShardLoom", "Polars"):
                    reconcile(r, "execution_to_arrow", ("collect", "arrow_export"))
                else:
                    self.assertFalse(r["collect_wall_ns"] or r["arrow_export_wall_ns"])
                if engine == "ShardLoom":
                    self.assertEqual(r["admitted"], r["lanes"])
                    for key in ("source_workers", "operator_workers"):
                        self.assertTrue(1 <= int(r[key]) <= int(r["admitted"]))
                    self.assertTrue(0 < int(r["engine_ns"]) <= int(r["collect_wall_ns"]))
                    self.assertLessEqual(int(r["reserved_peak_bytes"]), int(r["budget_mib"]) * 1024**2)
                else:
                    self.assertFalse(r["engine_ns"] or r["admitted"])
            if engine == "ShardLoom" and source == "Parquet":
                self.assertEqual([sum(int(r["sql_to_arrow_" + field]) for r in samples)
                                  for field in ("wall_ns", "process_ns")],
                                 clocks[mode])
        if scaling:
            groups = read(folder / "families.csv")
            self.assertEqual(len(groups), 120)
            self.assertEqual(groups, [{k: str(v) for k, v in group.items()}
                                      for group in scale.breakdown(requests)])
            return
        trace = read(folder / "collection.csv")
        self.assertEqual(len(trace), 72)
        expected = {(v["profile"], v["case"]) for v in trace}
        self.assertEqual(len(expected), 18)
        for build in ("before", "after"):
            for policy in ("four", "auto"):
                group = [v for v in trace if v["build"] == build and v["policy"] == policy]
                self.assertEqual({(v["profile"], v["case"]) for v in group}, expected)
                for r in group:
                    self.assertTrue(0 < int(r["engine_ns"]) <= int(r["collect_ns"]) <= int(r["sql_to_arrow_ns"]))
                    self.assertTrue(0 < int(r["collect_cpu_ns"]) <= int(r["sql_to_arrow_cpu_ns"]))

    def test_isolated_worker_leaves_imports_inside_the_setup_clock(self):
        check = """import runpy, sys
runpy.run_path(sys.argv[1])
engines = {'shardloom', 'polars', 'duckdb', 'datafusion', 'pyarrow'}
loaded = engines.intersection(sys.modules)
if loaded:
    raise RuntimeError(sorted(loaded))
"""
        subprocess.run([sys.executable, "-IB", "-c", check, worker.__file__], check=True, timeout=20)

    def test_same_clock_across_reviewed_registration_only_change(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        old = json.loads((root / "selected-decimals" / "environment.json").read_text())["comparison"]
        current = deepcopy(old)
        for name, expected in boundary.COLUMNAR.items():
            path = boundary.normpath(boundary.PREFIX + name)
            current["programs"][path] = packet.digest(ROOT / path)
            self.assertEqual(current["programs"][path], expected)
        self.assertTrue(boundary.same_measurement(old, current))
        self.assertTrue(boundary.same_measurement(current, old))
        self.assertNotEqual(old, current)
        for name in current["programs"]:
            broken = deepcopy(current)
            broken["programs"][name] = "0" * 64
            self.assertFalse(boundary.same_measurement(broken, old), name)
        current["protocol"] = score.protocol_for("vortex")
        self.assertFalse(boundary.same_measurement(old, current))

    def test_computation_schema_only_crosses_the_exact_reviewed_columnar_boundary(self):
        root = ROOT / "docs/benchmarks/overall-workload-2026-12-22"

        def metadata(name):
            return json.loads((root / name / "environment.json").read_text())["comparison"]

        previous = metadata("shared-representation-parity")
        original = metadata("selected-decimals")
        observed = deepcopy(previous)
        path = "benchmarks/traditional_analytics/query_surface/evidence.py"
        observed["programs"][path] = packet.digest(ROOT / path)
        self.assertNotEqual(previous, observed)
        self.assertTrue(boundary.same_measurement(original, observed))
        for a, b in ((previous, observed), (observed, previous)):
            self.assertTrue(boundary.same_measurement(a, b, columnar_only=True))
        self.assertFalse(boundary.same_measurement(original, observed, columnar_only=True))
        mixed = deepcopy(original)
        mixed["programs"][path] = observed["programs"][path]
        self.assertFalse(boundary.same_measurement(original, mixed))
        self.assertFalse(boundary.same_measurement(mixed, observed))
        for field in observed:
            broken = deepcopy(observed)
            del broken[field]
            self.assertFalse(boundary.same_measurement(previous, broken), field)
        for name in observed["programs"]:
            broken = deepcopy(observed)
            broken["programs"][name] = "0" * 64
            self.assertFalse(boundary.same_measurement(previous, broken), name)
            del broken["programs"][name]
            self.assertFalse(boundary.same_measurement(previous, broken), name)
        self.assertEqual(previous, metadata("shared-representation-parity"))

    def test_vortex_requires_verified_inputs_and_cannot_enter_decision(self):
        replay, expected, run = fixture()
        with self.assertRaisesRegex(ValueError, "requires ShardLoom"):
            worker.register("Polars", None, {}, 256, None, control="vortex")
        run.update(vortex={})
        with self.assertRaises(ValueError):
            score.replay(replay, expected, run)
        run["comparison"]["protocol"] = score.protocol_for("vortex")
        checked = score.replay(replay, expected, run)
        with self.assertRaises(ValueError):
            score.decision(checked, checked)
        fields = run["records"][-1]["observation"]["fields"]
        fields["native_source_demand_prepared_input_bytes_written"] = "1"
        with self.assertRaisesRegex(ValueError, "compatibility reader"):
            score.replay(replay, expected, run)
        fields["native_source_demand_prepared_input_bytes_written"] = "0"
        fields["native_source_demand_formats"] = "parquet"
        with self.assertRaisesRegex(ValueError, "compatibility reader"):
            score.replay(replay, expected, run)

    def test_vortex_admission_checks_complete_file_mapping(self):
        sha = "a" * 64
        source = dict(rows=2, columns=1, bytes=90, sha256=sha)
        pack = dict(inputs={"t.parquet": source})
        item = dict(source=source, checked_rows=2, checked_columns=1, bytes=45, sha256=sha,
                    file="t.vortex", write_receipt=sha, read_receipt=sha, proof_sha256=sha)
        manifest = dict(archive=packet.ARCHIVE, format="direct-vortex", writer_sha256=sha,
                        tables={"t.parquet": item})
        generations.check_manifest(pack, manifest, "vortex")
        inputs = {"t.vortex": dict(sha256=sha, generation=dict(bytes=45))}
        generations.check_files(manifest, inputs)
        inputs["t.vortex"]["sha256"] = "c" * 64
        with self.assertRaisesRegex(ValueError, "changed input"):
            generations.check_files(manifest, inputs)
        for field, value in (("file", "../t.vortex"), ("checked_rows", 1), ("checked_columns", 0),
                             ("source", dict(source, rows=3)), ("read_receipt", "")):
            invalid = deepcopy(manifest)
            invalid["tables"]["t.parquet"][field] = value
            with self.assertRaises(ValueError):
                generations.check_manifest(pack, invalid, "vortex")
        with self.assertRaises(ValueError):
            generations.check_manifest(pack, dict(manifest, tables={}), "vortex")

    def test_compatibility_inputs_require_their_own_generation_and_direct_scan(self):
        import hashlib

        sha = "a" * 64
        package = dict(version="26.0.1", sha256=sha)
        source = dict(rows=2, columns=1, bytes=90, sha256=sha)
        for name, extension in (("orc", ".orc"), ("ipc", ".ipc")):
            spec, expected, run = fixture()
            spec["inputs"] = {"t.parquet": source}
            item = dict(source=source, checked_rows=2, checked_columns=1, bytes=45, sha256=sha,
                        file="t" + extension, write_receipt=sha, read_receipt=sha, proof_sha256=sha)
            kind = generations.KINDS[name]
            manifest = dict(archive=packet.ARCHIVE, format=kind, reader_sha256=sha,
                            writer_package=package, tables={"t.parquet": item})
            run.update({name: manifest}, inputs={item["file"]: dict(sha256=sha, generation=dict(bytes=45))},
                       manifest_sha256=hashlib.sha256((json.dumps(manifest, indent=2)+"\n").encode()).hexdigest())
            run["comparison"].update(packages=dict(pyarrow=package), protocol=score.protocol_for(name))
            generations.check_seal(spec, run)
            for row in run["records"]:
                row["observation"]["fields"].update(native_source_demand_formats=kind,
                                                      native_source_demand_prepared_input_bytes_written="0")
            checked = score.replay(spec, expected, run)
            with self.assertRaises(ValueError):
                score.decision(checked, checked)
            with self.assertRaises(ValueError):
                score.replay(spec, expected, dict(run, engine="Polars"))
            with self.assertRaises(ValueError):
                generations.check_seal(spec, dict(run, vortex=manifest))
            with self.assertRaises(ValueError):
                generations.check_seal(spec, dict(run, manifest_sha256="0" * 64))
            with self.assertRaises(ValueError):
                generations.check_manifest(spec, manifest, "ipc" if name == "orc" else "orc")
            fields = run["records"][-1]["observation"]["fields"]
            fields["native_source_demand_prepared_input_bytes_written"] = "1"
            with self.assertRaisesRegex(ValueError, "unexpected input preparation"):
                score.replay(spec, expected, run)
            fields.update(native_source_demand_prepared_input_bytes_written="0", native_source_demand_formats="parquet")
            with self.assertRaisesRegex(ValueError, "reader differs"):
                score.replay(spec, expected, run)

    def test_incomplete_input_cannot_hide_or_change_other_cohorts(self):
        spec, expected, run = fixture()
        run["build"] = {k: k for k in ("source", "tree", "library_sha256", "cli_sha256", "package")}
        parquet = score.replay(spec, expected, run)
        runs = {e: dict(parquet, engine=e) for e in packet.ENGINES}
        controls = {name: deepcopy(parquet) for name in generations.KINDS}
        for name, result in controls.items():
            result["comparison"]["protocol"] = score.protocol_for(name)
        controls["orc"]["rows"][packet.key(spec["cases"][0])] = dict(status="timeout")
        rows = [{} for _ in spec["cases"]]
        text = report.supplemental(spec, runs, controls, rows)
        self.assertIn("111 calls | Parquet | Direct Vortex | Arrow IPC |", text)
        self.assertIn("Incomplete ORC", text)
        self.assertIn("Polars Parquet | DuckDB Parquet | DataFusion Parquet", text)
        self.assertEqual(rows[0]["ORC_status"], "timeout")
        self.assertIsNone(rows[0]["ORC_engine_ns"])
        self.assertEqual(rows[0]["IPC_status"], "pass")
        self.assertEqual(len(report.comparison(spec, runs)), 111)
        with self.assertRaisesRegex(ValueError, "same host"):
            report.supplemental(spec, runs, {"ipc": controls["orc"]}, rows)

    def test_same_build_is_required_for_supplemental_results(self):
        spec, expected, run = fixture()
        run["build"] = {k: k for k in ("source", "tree", "library_sha256", "cli_sha256", "package")}
        parquet = score.replay(spec, expected, run)
        runs = {e: dict(parquet, engine=e) for e in packet.ENGINES}
        vortex = deepcopy(parquet)
        vortex["comparison"]["protocol"] = score.protocol_for("vortex")
        rows = [{} for _ in spec["cases"]]
        text = report.supplemental(spec, runs, {"vortex": vortex}, rows)
        self.assertIn("Clock in seconds, 111 calls", text)
        self.assertTrue(all(r["Vortex_status"] == "pass" for r in rows))
        self.assertNotIn("Vortex_status", next(iter(parquet["rows"].values())))
        vortex["rows"][packet.key(spec["cases"][0])] = dict(status="timeout")
        text = report.supplemental(spec, runs, {"vortex": vortex}, rows)
        self.assertIn("Incomplete Direct Vortex", text)
        self.assertIn("Clock in seconds, 111 calls | Parquet |", text)
        self.assertNotIn("111 calls | Parquet | Direct Vortex", text)
        for name in vortex["build"]:
            with self.assertRaisesRegex(ValueError, "same host"):
                report.supplemental(spec, runs, {"vortex": dict(vortex, build={**vortex["build"], name: "changed"})}, rows)

    def test_incomplete_cast_receipt_keeps_failure_without_claiming_clocks(self):
        import hashlib
        import tempfile

        spec, expected, run = fixture()
        spec["cases"][0]["case"] = "monthly_like"
        expected["uniform"]["monthly_like"] = sample()["answer"]
        sha = "a" * 64
        source = dict(rows=2, columns=1, bytes=90, sha256=sha)
        spec["inputs"] = {"t.parquet": source}
        item = dict(source=source, checked_rows=2, checked_columns=1, bytes=45, sha256=sha,
                    file="t.vortex", write_receipt=sha, read_receipt=sha, proof_sha256=sha)
        manifest = dict(archive=packet.ARCHIVE, format="direct-vortex", writer_sha256=sha,
                        tables={"t.parquet": item})
        raw = (json.dumps(manifest, indent=2, allow_nan=False) + "\n").encode()
        seal = dict(engine="ShardLoom", build={}, comparison=dict(protocol=score.protocol_for("vortex")),
                    inputs={"t.vortex": dict(sha256=sha, generation=dict(bytes=45))},
                    vortex=manifest, manifest_sha256=hashlib.sha256(raw).hexdigest())
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            (folder / "admission.json").write_text(json.dumps(seal))
            for status in ("error", "timeout", "returned"):
                run["records"][0]["observation"] = (sample() if status == "returned" else
                                                    dict(status=status, error="interrupted"))
                (folder / "records.jsonl").write_text("".join(
                    json.dumps(record) + "\n" for record in run["records"]))
                files = {f: packet.digest(folder / f) for f in ("admission.json", "records.jsonl")}
                finish = dict(files=files, sessions=run["sessions"], samples=[{}], guard_failures=[])
                (folder / "finished.json").write_text(json.dumps(finish))
                loaded = recheck.load_run(folder, spec, expected)
                self.assertEqual("verified_cast" in loaded, status == "returned")
                row = report.checked_native(loaded)["rows"][packet.key(spec["cases"][0])]
                if status == "returned":
                    self.assertEqual(row["status"], "pass")
                else:
                    self.assertEqual(row, dict(status=status, detail="interrupted"))

    def test_investigation_order_preserves_wins_budget_rules_and_whole_answers(self):
        standard = dict(case(), case="inner_10")
        capped = dict(standard, budget_mib=256)
        repeated = dict(case(), profile="tpch", case="q02")
        common = [standard, capped, repeated]
        runs = {engine: {"rows": {packet.key(c): dict(status="pass", sql_to_arrow_ns=t)
                                  for c, t in zip(common, times, strict=True)}}
                for engine, times in zip(packet.ENGINES, (
                    (120, 50, 55), (20, 1, 30), (40, 60, 20), (50, 70, 40)
                ), strict=True)}
        self.assertEqual(impact.ranked(common, runs), [
            (impact.DIRECT, 2, 170, 80, 90), (impact.REPEATED, 1, 55, 20, 35),
        ])
        rows = runs["ShardLoom"]["rows"]
        rows[packet.key(standard)]["sql_to_arrow_ns"] = 5
        self.assertEqual(impact.ranked(common, runs)[-1], (impact.DIRECT, 2, 55, 80, -25))
        rows[packet.key(repeated)]["sql_to_arrow_ns"] = 45
        self.assertTrue(impact.breakdown(common, runs)[-1].endswith("| — |"))
        with self.assertRaisesRegex(ValueError, "duplicate workflow"):
            impact.ranked([*common, standard], runs)
        rows[packet.key(standard)]["status"] = "error"
        with self.assertRaisesRegex(ValueError, "common correct answers"):
            impact.ranked(common, runs)

    def test_rebuild_paired_observations_and_positive_gaps(self):
        import runpy

        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        tool = runpy.run_path(str(root / "compare_trials.py"))
        for parent, trial in (
            ("shared-integrated-control", "shared-complete-dimension-matches"),
            ("shared-bounded-ordered-index", "shared-shared-packed-rank"),
            ("shared-shared-packed-rank", "shared-bound-filter-terms"),
            ("shared-bound-filter-terms", "shared-inherited-match-checks"),
            ("shared-inherited-match-checks", "shared-shared-grouped-match-products"),
            ("shared-inherited-match-checks", "shared-grouped-dimension-contributions"),
            ("shared-grouped-dimension-contributions", "shared-sealed-dimension-matches"),
            ("shared-sealed-dimension-matches", "shared-completed-group-thresholds"),
            ("shared-sealed-dimension-matches", "shared-completed-sum-reuse"),
            ("shared-sealed-dimension-matches", "shared-touched-decimal-groups"),
            ("shared-sealed-dimension-matches", "shared-small-integer-groups"),
            ("shared-sealed-dimension-matches", "shared-conditional-group-measures"),
            ("shared-sealed-dimension-matches", "shared-join-output-handoff"),
            ("shared-sealed-dimension-matches", "shared-mixed-field-validation"),
            ("shared-sealed-dimension-matches", "shared-integer-code-totals"),
            ("shared-sealed-dimension-matches", "shared-mixed-column-coverage"),
            ("shared-sealed-dimension-matches", "shared-parent-suffix-lookup"),
            ("shared-sealed-dimension-matches", "shared-probe-group-identity"),
            ("shared-sealed-dimension-matches", "shared-weighted-conditional-joins"),
            ("shared-sealed-dimension-matches", "shared-ordered-decimal-filters"),
            ("shared-sealed-dimension-matches", "shared-narrow-private-decimal-coefficients"),
            ("shared-sealed-dimension-matches", "shared-restricted-replay-domain"),
            ("shared-sealed-dimension-matches", "shared-counted-inequality-witnesses"),
            ("shared-sealed-dimension-matches", "shared-composed-sealed-dimensions"),
            ("shared-sealed-dimension-matches", "shared-universal-physical-execution"),
            ("shared-sealed-dimension-matches", "shared-provider-inheritance"),
            ("shared-sealed-dimension-matches", "shared-physical-execution-decisions"),
            ("shared-sealed-dimension-matches", "shared-representation-parity"),
            ("shared-sealed-dimension-matches", "shared-arithmetic-consumers"),
            ("shared-sealed-dimension-matches", "shared-validated-probe-positions"),
        ):
            with self.subTest(trial=trial):
                self.check_paired_observations(tool, root / parent, root / trial)

    def check_paired_observations(self, tool, before, after):
        rows = tool["pair"](before, after)
        self.assertEqual(tool["serialize"](rows), (after / "pairs.csv").read_text())
        self.assertEqual(tool["describe"](rows, before, after), (after / "comparison.md").read_text())
        self.assertEqual(len(rows), 444)
        self.assertEqual(sum(r["call"] == "First" for r in rows), 24)
        self.assertEqual(sum(bool(r["reference_ns"]) for r in rows), 109)
        self.assertFalse(any(r["rival"] == "Polars" for r in rows if r["budget_mib"] == 256))
        self.assertEqual({r["case"] for r in rows if r["input"] == "Parquet" and not r["rival"]},
                         {"monthly_like", "q01"})
        # A gain must never cancel a regression in the positive sum.
        mixed = tool["line"]("Mixed", [(4_000_000, 1_000_000), (2_000_000, 3_000_000)])
        self.assertIn("| Mixed | 2 | 1 | 1 | 6.000 | 4.000 | 1.000 |", mixed)
        ratios = tool["ratios"]([(1, x) for x in range(20, 0, -1)])
        self.assertEqual(ratios[1:], (10.5, 19, 20))
        with self.assertRaisesRegex(ValueError, "distinct"):
            tool["indexed"](rows[:111])

        proof = json.loads((after / "paired_resources.json").read_text())
        self.assertCountEqual(proof, tool["INPUTS"].values())
        for name, label in tool["INPUTS"].items():
            entry = proof[label]
            self.assertEqual(entry["checked"], 111)
            self.assertIs(entry["fallback_attempted"], False)
            self.assertIs(entry["external_engine_invoked"], False)
            self.assertEqual(len(entry["inputs"]), 17)
            self.assertRegex(entry["ordered_output_sha256"], r"^[a-f0-9]{64}$")
            for side, folder in (("before", before), ("after", after)):
                env = json.loads((folder / "environment.json").read_text())
                self.assertEqual(entry[side]["receipt"], tool["evidence"](env, name)["receipt_sha256"])
                peaks = entry[side]["max_native_reserved_bytes_by_mib"]
                self.assertCountEqual(peaks, ["256", "2048"])
                for limit, used in peaks.items():
                    self.assertGreater(used, 0)
                    self.assertLessEqual(used, int(limit) << 20)

    def test_integrated_scorecard_uses_complete_input_totals(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        for trial in ("shared-representation-parity", "shared-arithmetic-consumers",
                      "shared-validated-probe-positions"):
            with self.subTest(trial=trial):
                self.check_complete_totals(root / trial)

    def check_complete_totals(self, trial):
        from statistics import geometric_mean
        report_text = (trial / "README.md").read_text()
        with (trial / "pairs.csv").open(newline="") as stream:
            pairs = list(csv.DictReader(stream))
        with (trial / "families.csv").open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        inputs = ("Parquet", "Direct Vortex", "ORC", "Arrow IPC")
        self.assertEqual(len(rows), 40)
        self.assertEqual(len(pairs), 444)
        groups = {(r["input"], r["family"]) for r in pairs}
        self.assertEqual(len(groups), len(rows))
        self.assertEqual({(r["input"], r["family"]) for r in rows}, groups)
        for row in rows:
            selected = [r for r in pairs if (r["input"], r["family"]) == (row["input"], row["family"])]
            self.assertEqual(len(selected), int(row["calls"]))
            for clock in ("engine_ns", "sql_to_arrow_ns"):
                before = sum(int(r["before_" + clock]) for r in selected)
                after = sum(int(r["after_" + clock]) for r in selected)
                self.assertEqual((before, after, after - before),
                                 tuple(int(row[key + clock]) for key in ("parent_", "", "delta_")))
        for clock in ("engine_ns", "sql_to_arrow_ns"):
            ratios = []
            for name in inputs:
                selected = [row for row in rows if row["input"] == name]
                self.assertEqual(sum(int(row["calls"]) for row in selected), 111)
                self.assertEqual([int(row["calls"]) for row in selected if row["family"] == "TPC-H"], [22])
                ratios.append(sum(int(row[clock]) for row in selected)
                              / sum(int(row["parent_" + clock]) for row in selected))
            self.assertIn(f"**{geometric_mean(ratios):.6f}**", report_text)

    def test_informational_observations_preserve_the_original_four_inputs_without_a_verdict(self):
        import runpy

        root = ROOT / "docs/benchmarks/overall-workload-2026-12-22"
        arithmetic = root / "shared-arithmetic-consumers"
        joins = root / "shared-validated-probe-positions"
        compare = runpy.run_path(str(root / "compare_trials.py"))
        baseline = root / "shared-representation-parity"
        self.check_observation(compare, baseline, arithmetic, {
            "ShardLoom": (4_388_449_206, 5_096_210_671),
            "Vortex": (7_402_210_737, 8_068_339_084),
            "ORC": (5_379_274_877, 6_041_505_125),
            "IPC": (6_915_969_456, 7_547_479_292),
        })
        self.check_observation(compare, baseline, joins, {
            "ShardLoom": (4_313_643_164, 4_860_611_625),
            "Vortex": (7_092_588_044, 7_709_260_916),
            "ORC": (5_408_897_415, 5_935_391_454),
            "IPC": (6_964_579_247, 7_496_765_872),
        })
        self.assertEqual(len(compare["pair"](arithmetic, joins)), 444)

    def check_observation(self, compare, baseline, trial, expected):
        env = json.loads((trial / "environment.json").read_text())
        self.assertEqual(set(env), {"observation", "comparison", "engines", "ipc", "orc", "vortex"})
        self.assertEqual(env["observation"]["cases"], 111)
        self.assertIn("Informational timing observation", (trial / "timings.md").read_text())
        self.assertIn("Informational timing comparison", (trial / "comparison.md").read_text())
        self.check_four_inputs(trial, None, expected)
        self.assertEqual(len(compare["pair"](baseline, trial)), 444)
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "cases.csv").write_bytes((trial / "cases.csv").read_bytes())
            for error, change in (
                ("observation cannot", lambda e: e.update(decision={})),
                ("incomplete observation", lambda e: e["observation"].update(cases=110)),
                ("total does not reconcile", lambda e: e["observation"].update(engine_ns=0)),
                ("changed input", lambda e: e["ipc"].update(manifest_sha256="f" * 64)),
                ("mixed program", lambda e: e["orc"].update(comparison=json.loads(
                    (baseline / "environment.json").read_text())["orc"]["comparison"])),
            ):
                damaged = deepcopy(env)
                change(damaged)
                (path / "environment.json").write_text(json.dumps(damaged))
                with self.assertRaisesRegex(ValueError, error):
                    compare["pair"](baseline, path)

    def test_investigation_groups_reconcile_the_retained_comparison(self):
        path = ROOT / "docs/benchmarks/overall-workload-2026-12-22/resident-join-input/cases.csv"
        with path.open(newline="") as stream:
            cases = [dict(row, budget_mib=int(row["budget_mib"])) for row in csv.DictReader(stream)]
        self.assertEqual(len(cases), 111)
        self.assertEqual(sorted(n for group in impact.TPC_H.values() for n in group), list(range(1, 23)))
        self.assertTrue(all(impact.focus(row) for row in cases))
        common = [c for c in cases if c["common"] == "True"]
        runs = {engine: {"rows": {packet.key(c): dict(status=c[engine + "_status"],
                                                      sql_to_arrow_ns=int(c[engine + "_sql_to_arrow_ns"]))
                                  for c in common}} for engine in packet.ENGINES}
        groups = impact.ranked(common, runs)
        self.assertEqual(sum(row[1] for row in groups), 109)
        self.assertEqual(sum(row[-1] for row in groups), 7_905_892_542)
        self.assertEqual([(row[0], row[1]) for row in groups[:2]],
                         [(impact.REPEATED, 9), (impact.SELECTIVE, 11)])
        for c in common:
            rows = {name: run["rows"][packet.key(c)] for name, run in runs.items()}
            self.assertEqual(impact.fastest(c, rows)[1], c["local_fastest_eligible"])
        self.assertEqual({c["case"] for c in cases if c["common"] != "True"}, {"q01", "monthly_like"})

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

    def test_ordered_ranges_uses_the_verified_111_and_preserves_the_original_89(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        newest = root / "ordered-ranges"
        self.check_transition(root / "relational", newest, 110, 0)
        inherited = self.check_transition(root, newest, 89, 21, immediate=False)
        self.assertEqual(inherited["candidate_ns"], 9_739_659_746)
        verdict = json.loads((newest / "environment.json").read_text())["decision"]
        self.assertEqual((verdict["cases"], verdict["parent_ns"], verdict["candidate_ns"], verdict["decision"]),
                         (111, 30_417_444_166, 29_631_835_369, "retain"))

    def test_first_use_preserves_native_binaries_and_separates_fresh_sessions(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        parent, newest = root / "ordered-ranges", root / "first-use"
        self.check_transition(parent, newest, 110, 0)
        builds = []
        for folder, totals in ((parent, (32_728_377, 283_352_834, 17_789_709, 10_770_286)),
                               (newest, (33_362_125, 266_370_459, 17_083_787, 8_222_580))):
            evidence = json.loads((folder / "environment.json").read_text())
            native = evidence["engines"]["ShardLoom"]
            builds.append(tuple(native["build"][k] for k in ("library_sha256", "cli_sha256")))
            remaining = {(s["profile"], s["budget_mib"]) for s in native["sessions"]}
            fresh, later = [], []
            with (folder / "cases.csv").open(newline="") as stream:
                for case in csv.DictReader(stream):
                    key = case["profile"], int(case["budget_mib"])
                    if case["ShardLoom_status"] == "pass":
                        (fresh if key in remaining else later).append(case)
                    remaining.discard(key)
            self.assertFalse(remaining)
            self.assertEqual((len(fresh), len(later)), (6, 104))
            self.assertEqual(tuple(sum(int(row[f"ShardLoom_{name}_ns"]) for row in calls)
                                   for calls in (fresh, later)
                                   for name in ("declaration", "arrow_export")), totals)
        self.assertEqual(builds[0], builds[1])
        self.assertEqual(evidence["decision"]["candidate_ns"], 28_382_157_496)
        with (newest / "diagnostic-stages.csv").open(newline="") as stream:
            stages = {r["stage"]: r for r in csv.DictReader(stream)}
        with (newest / "diagnostic-imports.csv").open(newline="") as stream:
            owners = list(csv.DictReader(stream))
        self.assertEqual(set(stages), {r["stage"] for r in owners})
        for stage, row in stages.items():
            self.assertEqual(int(row["calls"]), 10 if stage.endswith("_repeat") else 5)
            self.assertEqual(int(row["total_ns"]), sum(int(r["ns"]) for r in owners if r["stage"] == stage))
            self.assertEqual(int(row["total_ns"]), sum(int(v) for k, v in row.items()
                                                       if k.endswith("_ns") and k != "total_ns"))

    def test_decimal_trials_preserve_parent_and_disturbed_receipt(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        retained = root / "selected-decimals"
        self.check_transition(root / "first-use", retained, 110, 0)
        observations = []
        for folder in ("bound-decimals", "bound-decimals-isolated"):
            self.check_transition(retained, root / folder, 110, 0)
            evidence = json.loads((root / folder / "environment.json").read_text())
            self.assertEqual(evidence["decision"]["parent_ns"], 19_501_097_790)
            observations.append(evidence["engines"]["ShardLoom"])
        first, isolated = observations
        self.assertEqual(first["build"], isolated["build"])
        self.assertNotEqual(first["receipt_sha256"], isolated["receipt_sha256"])
        self.assertEqual(evidence["decision"]["candidate_ns"], 21_071_173_547)
        self.assertEqual(evidence["decision"]["decision"], "drop")

    def test_paired_coverage_retains_each_observation_and_timing_verdict(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        parent = root / "selected-decimals"
        remaining = {"q01", "q05", "q13", "q18", "q21"}
        prefixes = {"filtered_top", "top_1", "top_4", "top_16", "top_32"}
        manifest = json.loads((root / "direct-vortex" / "environment.json").read_text())["vortex"]["manifest_sha256"]
        for name, missing, workflow in (
            ("direct-vortex", remaining | prefixes | {"pair_group", "q06"}, 19_501_097_790),
            ("bounded-inputs", remaining | {"q06"}, 19_587_965_461),
            ("shared-ranges", remaining, 19_796_646_704),
        ):
            folder = root / name
            evidence = json.loads((folder / "environment.json").read_text())
            native, vortex = evidence["engines"]["ShardLoom"], evidence["vortex"]
            self.assertEqual(evidence["decision"]["candidate_ns"], workflow)
            if name != "direct-vortex":
                self.check_transition(parent, folder, 110, 0)
                self.assertEqual(evidence["decision"]["decision"], "drop")
            self.assertEqual(vortex["manifest_sha256"], manifest)
            for field in ("source", "tree", "library_sha256", "cli_sha256", "package"):
                self.assertEqual(vortex["build"][field], native["build"][field])
            with (folder / "cases.csv").open(newline="") as stream:
                rows = list(csv.DictReader(stream))
            self.assertEqual(len(rows), 111)
            self.assertEqual([r["case"] for r in rows if r["Vortex_status"] == "semantics"], ["monthly_like"])
            failed = [r for r in rows if r["Vortex_status"] != "pass"
                      and r["Vortex_detail"] != "verified truncating cast"]
            self.assertEqual(len(failed), len(missing))
            self.assertEqual({r["case"] for r in failed}, missing)
            for r in failed:
                self.assertEqual(r["Vortex_status"], "error" if r["case"] == "pair_group" else "timeout")
                self.assertFalse(r["Vortex_engine_ns"])
            self.assertIn(f"{len(missing)} of 111 calls lack a verified result", (folder / "timings.md").read_text())

    def test_full_input_pairs_use_the_last_retained_parent_and_restore_the_cast(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        parent = root / "encoded-demand"
        baseline = json.loads((parent / "environment.json").read_text())
        for name, verdict, parquet_ns, vortex_ns in (
            ("sliced-frames", "drop", 19_259_847_787, 44_230_165_125),
            ("held-owners", "retain", 18_609_080_582, 28_096_522_706),
        ):
            folder = root / name
            self.check_transition(parent, folder, 110, 0)
            env = json.loads((folder / "environment.json").read_text())
            self.assertEqual(env["decision"]["decision"], verdict)
            self.assertEqual(env["vortex"]["manifest_sha256"], baseline["vortex"]["manifest_sha256"])
            self.assertEqual(env["vortex"]["build"], env["engines"]["ShardLoom"]["build"])
            with (folder / "cases.csv").open(newline="") as stream:
                rows = list(csv.DictReader(stream))
            clocks = (("ShardLoom", env["decision"]["candidate_cast"], parquet_ns),
                      ("Vortex", env["vortex"]["verified_cast"], vortex_ns))
            for label, cast, engine_ns in clocks:
                passed = [r for r in rows if r[label + "_status"] == "pass"]
                self.assertEqual(len(passed), 110)
                special, = [r for r in rows if r[label + "_status"] != "pass"]
                self.assertEqual((special["case"], special[label + "_detail"]),
                                 ("monthly_like", "verified truncating cast"))
                self.assertFalse(special[label + "_engine_ns"])
                total = sum(int(r[label + "_engine_ns"]) for r in passed) + cast["engine_ns"]
                self.assertEqual(total, engine_ns)
                self.assertIn(f"{total / 1e9:.6f}", (folder / "timings.md").read_text())

    def test_columnar_controls_preserve_every_earlier_answer_and_all_three_ipc_timeouts(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        before = root / "held-owners"
        folder = root / "columnar-inputs"
        env = json.loads((folder / "environment.json").read_text())
        original = json.loads((before / "environment.json").read_text())
        self.assertEqual({k: env[k] for k in original}, original)
        with (before / "cases.csv").open(newline="") as stream:
            prior = list(csv.DictReader(stream))
        with (folder / "cases.csv").open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), 111)
        for a, b in zip(prior, rows, strict=True):
            self.assertEqual({k: b[k] for k in a}, a)
        for name, prefix, missing in (("orc", "ORC", []), ("ipc", "IPC", ["q02", "q08", "q09"])):
            run = env[name]
            self.assertEqual(run["comparison"]["protocol"], score.protocol_for(name))
            for k in ("source", "tree", "package", "library_sha256", "cli_sha256"):
                self.assertEqual(run["build"][k], env["engines"]["ShardLoom"]["build"][k])
            timed_out = [r for r in rows if r[prefix + "_status"] == "timeout"]
            self.assertEqual([r["case"] for r in timed_out], missing)
            self.assertTrue(all(not r[prefix + "_engine_ns"] for r in timed_out))
            passed = [r for r in rows if r[prefix + "_status"] == "pass"]
            self.assertEqual(len(passed) + len(timed_out), 110)
            special, = [r for r in rows if r[prefix + "_status"] == "semantics"]
            self.assertEqual(special["case"], "monthly_like")
            if not missing:
                for k, expected in (("engine_ns", 24_807_759_212), ("sql_to_arrow_ns", 25_190_817_497)):
                    self.assertEqual(sum(int(r[prefix + "_" + k]) for r in passed) + run["verified_cast"][k],
                                     expected)
        table = (folder / "timings.md").read_text()
        self.assertIn("Incomplete Arrow IPC", table)
        self.assertIn("111 calls | Parquet | Direct Vortex | ORC |", table)

    def test_full_decision_requires_the_same_exact_cast_and_can_reverse_the_110(self):
        data, expected, run = fixture()
        parent = score.replay(data, expected, run)
        last = next(reversed(parent["rows"]))
        del parent["rows"][last]
        special = (*last[:-1], "monthly_like")
        parent["rows"][special] = dict(status="semantics", detail="verified truncating cast")
        monthly = dict(case=dict(profile="uniform", case="monthly_like"), observation=sample())
        oracle = dict(uniform=dict(monthly_like=deepcopy(monthly["observation"]["answer"])))
        parent["verified_cast"] = recheck.verified_cast([monthly], oracle)
        monthly["observation"]["answer"]["columns"][0][0] += 1
        with self.assertRaisesRegex(ValueError, "unverified"):
            recheck.verified_cast([monthly], oracle)
        candidate = deepcopy(parent)
        candidate["rows"][next(iter(parent["rows"]))]["sql_to_arrow_ns"] -= 1
        observed = report.observation_totals(parent)
        self.assertEqual(set(observed), {"cases", "engine_ns", "sql_to_arrow_ns", "verified_cast"})
        self.assertEqual(observed["cases"], 111)
        self.assertEqual(observed["engine_ns"], 111 * 12)
        self.assertEqual(report.full_decision(parent, candidate)["decision"], "retain")
        candidate["verified_cast"].update(arrow_export_ns=16, sql_to_arrow_ns=61)
        self.assertEqual(report.full_decision(parent, candidate)["decision"], "drop")
        candidate["verified_cast"].update(arrow_export_ns=17, sql_to_arrow_ns=62)
        self.assertEqual(report.full_decision(parent, candidate)["delta_ns"], 1)
        candidate["verified_cast"]["engine_ns"] = 41
        with self.assertRaisesRegex(ValueError, "invalid verified cast"):
            report.full_decision(parent, candidate)
        with self.assertRaisesRegex(ValueError, "invalid verified cast"):
            report.observation_totals(candidate)
        candidate["rows"][special] = dict(status="error")
        self.assertEqual(report.full_decision(parent, candidate)["decision"], "invalid")
        with self.assertRaisesRegex(ValueError, "independently verified"):
            report.observation_totals(candidate)

    def test_reader_pair_requires_the_same_input_and_all_answers(self):
        data, expected, run = fixture()
        parent = score.replay(data, expected, run)
        last = next(reversed(parent["rows"]))
        del parent["rows"][last]
        data["cases"][-1]["case"] = "monthly_like"
        special = packet.key(data["cases"][-1])
        parent["rows"][special] = dict(status="semantics", detail="verified truncating cast")
        parent.update(manifest_sha256="a" * 64, receipt_sha256="b" * 64,
                      verified_cast={**{k: sample()[k] for k in score.CLOCKS}, "engine_ns": 12})
        parent["comparison"]["protocol"] = score.protocol_for("orc")
        candidate = deepcopy(parent)
        candidate["receipt_sha256"] = "c" * 64
        candidate["verified_cast"].update(arrow_export_ns=14, sql_to_arrow_ns=59)
        text, rows, evidence = reader_report.compare(data, "orc", parent, candidate)
        self.assertIn("ORC on the same 111", text)
        self.assertEqual(len(rows), 111)
        self.assertEqual(rows[-1]["Candidate_status"], "verified truncating cast")
        self.assertEqual(evidence["Candidate"]["clocks"]["sql_to_arrow_ns"], 111 * 60 - 1)
        self.assertEqual(evidence["Parent"]["clocks"]["engine_ns"], 111 * 12)
        with self.assertRaisesRegex(ValueError, "unexpected engine"):
            reader_report.compare(data, "vortex", parent, candidate)
        with self.assertRaisesRegex(ValueError, "different source"):
            reader_report.compare(data, "orc", parent, dict(candidate, manifest_sha256="d" * 64))
        with self.assertRaisesRegex(ValueError, "different source"):
            reader_report.compare(data, "orc", parent, dict(candidate, comparison={}))
        with self.assertRaisesRegex(ValueError, "invalid verified cast"):
            reader_report.compare(data, "orc", parent, dict(candidate, verified_cast=dict(
                candidate["verified_cast"], engine_ns=41)))
        candidate["rows"][special] = dict(status="timeout")
        with self.assertRaisesRegex(ValueError, "independently verified"):
            reader_report.compare(data, "orc", parent, candidate)
        del candidate["rows"][special]
        with self.assertRaisesRegex(ValueError, "case population"):
            reader_report.compare(data, "orc", parent, candidate)

    def check_reader_pair(self, folder, name, expected, *, reference="oriented-witnesses"):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        base = root / folder
        metadata = json.loads((base / "environment.json").read_text())
        prior = json.loads((root / reference / "environment.json").read_text())
        parent = prior["Candidate"] if "Candidate" in prior else prior[name]
        prefix = "Candidate" if "Candidate" in prior else {"orc": "ORC", "vortex": "Vortex", "ipc": "IPC"}[name]
        self.assertEqual(metadata["input"], name)
        self.assertEqual(metadata["Parent"]["receipt_sha256"], parent["receipt_sha256"])
        self.assertEqual(metadata["Parent"]["verified_cast"], parent["verified_cast"])
        self.assertEqual(metadata["Parent"]["manifest_sha256"], metadata["Candidate"]["manifest_sha256"])
        self.assertTrue(boundary.same_measurement(metadata["Parent"]["comparison"],
                                                  metadata["Candidate"]["comparison"]))
        with (base / "cases.csv").open(newline="") as source:
            rows = list(csv.DictReader(source))
        with (root / reference / "cases.csv").open(newline="") as source:
            original = list(csv.DictReader(source))
        for label, (engine, total) in zip(("Parent", "Candidate"), expected, strict=True):
            self.assertEqual(len(rows), 111)
            self.assertEqual(metadata[label]["comparison"]["protocol"], score.protocol_for(name))
            clocks = metadata[label]["clocks"]
            self.assertEqual((clocks["engine_ns"], clocks["sql_to_arrow_ns"]), (engine, total))
            for metric in report.ALL:
                self.assertEqual(sum(int(r[label + "_" + metric]) for r in rows), clocks[metric])
            for row, ref in zip(rows, original, strict=True):
                self.assertEqual(packet.key(row), packet.key(ref))
                self.assertEqual(row["sql_sha256"], ref["sql_sha256"])
                status = "verified truncating cast" if row["case"] == "monthly_like" else "pass"
                self.assertEqual(row[label + "_status"], status)
                values = {k: int(row[label + "_" + k]) for k in report.ALL}
                if label == "Parent" and (status == "pass" or prefix == "Candidate"):
                    self.assertEqual(values, {k: int(ref[prefix + "_" + k]) for k in report.ALL})
                self.assertEqual(values["engine_ns"] + values["other_ns"], values["collect_ns"])
                self.assertEqual(sum(values[k] for k in score.CLOCKS[:3]), values["sql_to_arrow_ns"])
                if status != "pass":
                    self.assertEqual({k: values[k] for k in (*score.CLOCKS, "engine_ns")},
                                     metadata[label]["verified_cast"])

    def test_vortex_alignment_starts_again_from_the_retained_reader(self):
        self.check_reader_pair("shared-aligned-file-probes", "vortex", (
            (6_805_280_456, 7_326_624_126), (6_875_990_502, 7_417_634_533)),
            reference="shared-static-page-filters")

    def test_vortex_leaf_ownership_preserves_the_declined_reader_comparison(self):
        self.check_reader_pair("shared-bounded-vortex-leaves", "vortex", (
            (6_805_280_456, 7_326_624_126), (6_914_926_542, 7_451_743_914)),
            reference="shared-static-page-filters")

    def test_static_vortex_pages_preserve_the_retained_parent_and_all_111_results(self):
        self.check_reader_pair("shared-static-page-filters", "vortex", (
            (6_842_573_789, 7_368_917_589), (6_805_280_456, 7_326_624_126)),
            reference="shared-grouped-dimension-contributions")

    def test_packed_orc_preserves_all_rows_against_the_same_reader_parent(self):
        self.check_reader_pair("packed-orc", "orc", (
            (23_841_660_461, 24_226_392_913), (21_211_813_411, 21_602_022_919)))

    def test_grouped_validation_preserves_the_direct_input_regression(self):
        self.check_reader_pair("grouped-validation", "vortex", (
            (23_089_546_126, 23_597_784_749), (23_739_791_210, 24_258_268_591)))

    def test_shared_group_and_join_work_replays_actual_parents(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        # A correctness reset retains its generated timing loss. The rejected
        # join strategy never becomes the parent of the grouped reducer.
        for parent, name, verdict, expected in [
            ("shared-witness-index", "shared-ownership", "drop", {
                "ShardLoom": (10_737_499_497, 11_157_397_334),
                "Vortex": (19_334_903_498, 19_873_011_623),
                "ORC": (15_043_818_625, 15_443_864_088),
                "IPC": (11_000_454_950, 11_487_483_043),
            }),
            ("shared-ownership", "validated-join-extrema", "drop", {
                "ShardLoom": (10_858_916_657, 11_288_636_416),
                "Vortex": (18_926_548_791, 19_446_791_042),
                "ORC": (14_986_127_588, 15_396_491_624),
                "IPC": (10_231_014_506, 10_641_916_916),
            }),
            ("shared-ownership", "compact-grouped-totals", "retain", {
                "ShardLoom": (10_436_612_627, 10_838_480_577),
                "Vortex": (18_891_400_082, 19_411_354_128),
                "ORC": (14_835_162_332, 15_234_295_585),
                "IPC": (10_213_658_422, 10_627_218_544),
            }),
            ("compact-grouped-totals", "ordered-group-ranges", "retain", {
                "ShardLoom": (10_155_746_581, 10_557_341_747),
                "Vortex": (23_068_741_625, 23_645_732_784),
                "ORC": (14_432_233_215, 14_833_467_624),
                "IPC": (10_033_249_913, 10_453_779_169),
            }),
            ("ordered-group-ranges", "decimal-block-totals", "retain", {
                "ShardLoom": (9_862_277_496, 10_262_309_664),
                "Vortex": (17_925_640_504, 18_441_541_994),
                "ORC": (14_139_872_199, 14_521_007_963),
                "IPC": (9_252_787_833, 9_645_154_253),
            }),
            ("decimal-block-totals", "shared-range-consumers", "retain", {
                "ShardLoom": (9_794_705_377, 10_183_822_328),
                "Vortex": (18_014_906_876, 18_521_090_005),
                "ORC": (13_960_012_080, 14_337_496_244),
                "IPC": (9_199_015_043, 9_572_082_786),
            }),
            ("shared-range-consumers", "bounded-coefficients", "drop", {
                "ShardLoom": (9_796_709_046, 10_193_074_787),
                "Vortex": (18_040_212_039, 18_551_359_828),
                "ORC": (14_027_635_171, 14_407_405_039),
                "IPC": (9_216_769_658, 9_593_457_708),
            }),
            ("shared-range-consumers", "weighted-join-counts", "retain", {
                "ShardLoom": (9_577_240_752, 9_969_463_915),
                "Vortex": (18_025_062_420, 18_528_943_120),
                "ORC": (13_790_359_834, 14_168_055_334),
                "IPC": (9_030_191_295, 9_403_778_077),
            }),
            ("weighted-join-counts", "selected-join-output", "retain", {
                "ShardLoom": (9_563_080_577, 9_957_873_002),
                "Vortex": (16_389_007_000, 16_895_964_458),
                "ORC": (13_896_840_209, 14_277_740_131),
                "IPC": (8_999_548_960, 9_374_270_216),
            }),
            ("selected-join-output", "typed-decimal-arithmetic", "retain", {
                "ShardLoom": (9_383_147_879, 9_773_576_455),
                "Vortex": (16_313_340_454, 16_820_128_335),
                "ORC": (13_637_922_250, 14_017_951_208),
                "IPC": (8_874_338_710, 9_248_996_917),
            }),
            ("typed-decimal-arithmetic", "grouped-integer-pairs", "drop", {
                "ShardLoom": (9_411_278_925, 9_806_770_821),
                "Vortex": (16_287_677_253, 16_795_340_042),
                "ORC": (13_639_434_332, 14_021_001_337),
                "IPC": (8_819_482_919, 9_195_828_379),
            }),
            ("typed-decimal-arithmetic", "shared-text-alternatives", "retain", {
                "ShardLoom": (9_158_832_798, 9_552_009_795),
                "Vortex": (16_115_738_502, 16_625_305_083),
                "ORC": (13_447_042_547, 13_830_697_087),
                "IPC": (8_608_225_256, 8_984_253_251),
            }),
            ("shared-text-alternatives", "joined-key-selection", "drop", {
                "ShardLoom": (9_170_433_329, 9_563_692_377),
                "Vortex": (15_369_172_791, 15_873_986_172),
                "ORC": (13_356_127_291, 13_737_662_202),
                "IPC": (8_590_065_203, 8_966_478_459),
            }),
            ("shared-text-alternatives", "join-match-screening", "retain", {
                "ShardLoom": (9_084_994_675, 9_475_087_756),
                "Vortex": (15_478_041_296, 15_981_073_378),
                "ORC": (13_306_340_332, 13_685_695_592),
                "IPC": (8_518_760_671, 8_894_631_120),
            }),
            ("join-match-screening", "join-domain-propagation", "retain", {
                "ShardLoom": (8_783_625_710, 9_172_739_714),
                "Vortex": (14_615_729_710, 15_118_610_125),
                "ORC": (12_979_810_129, 13_360_237_633),
                "IPC": (8_256_344_908, 8_634_175_876),
            }),
            ("join-domain-propagation", "shared-group-domains", "retain", {
                "ShardLoom": (8_612_175_667, 9_008_318_252),
                "Vortex": (14_509_970_830, 15_018_375_625),
                "ORC": (12_963_737_206, 13_341_636_750),
                "IPC": (8_049_915_254, 8_422_511_968),
            }),
            ("shared-group-domains", "selective-probe-domains", "retain", {
                "ShardLoom": (8_318_309_409, 8_708_757_950),
                "Vortex": (13_910_538_620, 14_412_661_461),
                "ORC": (12_744_874_290, 13_127_455_125),
                "IPC": (7_809_310_668, 8_186_508_754),
            }),
            ("selective-probe-domains", "conditional-counted-joins", "retain", {
                "ShardLoom": (8_292_970_705, 8_687_353_336),
                "Vortex": (13_615_202_922, 14_120_495_789),
                "ORC": (12_569_794_457, 12_949_644_002),
                "IPC": (7_752_610_211, 8_130_638_544),
            }),
            ("conditional-counted-joins", "shared-join-components", "retain", {
                "ShardLoom": (8_271_468_341, 8_664_197_410),
                "Vortex": (13_561_015_251, 14_065_086_288),
                "ORC": (12_625_088_827, 13_006_414_206),
                "IPC": (7_732_308_124, 8_111_851_538),
            }),
            ("shared-join-components", "shared-filtered-groups", "retain", {
                "ShardLoom": (8_118_420_747, 8_513_543_331),
                "Vortex": (13_466_064_793, 13_970_644_087),
                "ORC": (12_466_011_758, 12_847_610_240),
                "IPC": (7_581_794_048, 7_956_907_454),
            }),
            ("shared-filtered-groups", "materialized-source-ownership", "retain", {
                "ShardLoom": (7_939_361_197, 8_337_198_298),
                "Vortex": (13_488_377_871, 13_995_863_998),
                "ORC": (12_276_722_376, 12_669_039_626),
                "IPC": (7_465_346_126, 7_846_804_707),
            }),
            ("materialized-source-ownership", "shared-resident-ranges", "retain", {
                "ShardLoom": (7_897_155_789, 8_290_313_414),
                "Vortex": (13_567_451_583, 14_076_166_455),
                "ORC": (12_293_003_040, 12_680_051_702),
                "IPC": (7_379_725_632, 7_760_261_211),
            }),
            ("shared-resident-ranges", "shared-join-reductions", "retain", {
                "ShardLoom": (7_580_510_877, 7_976_964_584),
                "Vortex": (13_094_046_505, 13_602_466_459),
                "ORC": (11_523_648_998, 11_908_134_916),
                "IPC": (7_086_373_544, 7_467_485_080),
            }),
            ("shared-join-reductions", "shared-witness-ranges", "retain", {
                "ShardLoom": (7_514_381_082, 7_908_728_753),
                "Vortex": (13_010_393_658, 13_518_414_253),
                "ORC": (11_474_110_833, 11_853_620_210),
                "IPC": (7_011_962_791, 7_388_292_749),
            }),
            ("shared-witness-ranges", "shared-ordered-partials", "retain", {
                "ShardLoom": (7_512_482_081, 7_904_899_539),
                "Vortex": (13_021_574_205, 13_527_382_416),
                "ORC": (11_458_733_911, 11_843_338_796),
                "IPC": (7_007_698_746, 7_383_068_800),
            }),
            ("shared-ordered-partials", "shared-chain-reductions", "retain", {
                "ShardLoom": (7_189_656_369, 7_584_263_758),
                "Vortex": (12_171_218_834, 12_678_324_623),
                "ORC": (11_404_382_002, 11_814_639_291),
                "IPC": (7_049_990_796, 7_456_223_918),
            }),
            ("shared-chain-reductions", "shared-prefix-workers", "retain", {
                "ShardLoom": (7_077_430_741, 7_473_340_959),
                "Vortex": (12_069_416_917, 12_575_490_540),
                "ORC": (10_508_607_417, 10_893_378_791),
                "IPC": (6_730_805_545, 7_112_605_589),
            }),
            ("shared-prefix-workers", "shared-worker-grants", "drop", {
                "ShardLoom": (7_170_468_500, 7_583_848_004),
                "Vortex": (12_086_751_576, 12_606_676_958),
                "ORC": (10_666_985_915, 11_072_793_453),
                "IPC": (6_985_565_128, 7_399_493_131),
            }),
            ("shared-worker-grants", "shared-build-ranges", "retain", {
                "ShardLoom": (6_962_320_670, 7_358_044_882),
                "Vortex": (11_698_929_080, 12_212_360_002),
                "ORC": (10_183_715_791, 10_570_460_376),
                "IPC": (6_610_523_538, 7_001_912_085),
            }),
            ("shared-build-ranges", "shared-group-prefixes", "retain", {
                "ShardLoom": (6_791_488_958, 7_199_101_084),
                "Vortex": (11_249_887_416, 11_759_663_790),
                "ORC": (9_961_701_869, 10_352_239_916),
                "IPC": (6_320_316_749, 6_708_225_088),
            }),
            ("shared-group-prefixes", "text-prefix-workers", "retain", {
                "ShardLoom": (6_504_841_044, 6_901_605_864),
                "Vortex": (11_177_894_836, 11_687_966_840),
                "ORC": (9_412_148_003, 9_796_036_543),
                "IPC": (6_131_203_288, 6_512_812_880),
            }),
            ("text-prefix-workers", "shared-witness-partials", "retain", {
                "ShardLoom": (6_436_334_505, 6_835_059_752),
                "Vortex": (11_252_456_872, 11_763_046_918),
                "ORC": (9_294_545_210, 9_677_025_582),
                "IPC": (6_019_422_034, 6_397_596_341),
            }),
            ("shared-witness-partials", "shared-set-counts", "drop", {
                "ShardLoom": (6_469_428_863, 6_870_670_202),
                "Vortex": (11_351_562_291, 11_858_424_717),
                "ORC": (9_463_213_046, 9_847_817_205),
                "IPC": (6_092_083_498, 6_475_256_334),
            }),
            ("shared-witness-partials", "shared-prefilled-ranges", "retain", {
                "ShardLoom": (6_361_248_797, 6_763_222_037),
                "Vortex": (11_298_203_211, 11_811_567_080),
                "ORC": (9_289_752_955, 9_671_513_292),
                "IPC": (5_971_542_001, 6_360_772_045),
            }),
            ("shared-prefilled-ranges", "shared-join-directories", "drop", {
                "ShardLoom": (6_375_127_959, 6_777_489_626),
                "Vortex": (11_262_729_337, 11_774_832_873),
                "ORC": (9_234_331_414, 9_618_429_835),
                "IPC": (5_969_710_083, 6_353_763_539),
            }),
            ("shared-prefilled-ranges", "shared-integer-build-positions", "retain", {
                "ShardLoom": (6_282_434_456, 6_681_168_962),
                "Vortex": (10_911_302_757, 11_423_284_123),
                "ORC": (9_227_371_830, 9_608_829_046),
                "IPC": (5_855_393_833, 6_237_433_332),
            }),
            ("shared-integer-build-positions", "shared-filtered-build-workers", "retain", {
                "ShardLoom": (6_281_238_292, 6_680_261_547),
                "Vortex": (10_950_679_754, 11_459_821_259),
                "ORC": (9_164_937_835, 9_548_641_547),
                "IPC": (5_821_710_960, 6_205_719_212),
            }),
            ("shared-filtered-build-workers", "shared-range-balance", "retain", {
                "ShardLoom": (6_148_731_043, 6_536_972_625),
                "Vortex": (10_707_772_375, 11_212_596_744),
                "ORC": (9_051_074_080, 9_430_787_215),
                "IPC": (5_805_862_247, 6_186_842_121),
            }),
            ("shared-range-balance", "shared-set-membership", "retain", {
                "ShardLoom": (6_089_031_956, 6_481_919_710),
                "Vortex": (10_774_522_832, 11_278_058_243),
                "ORC": (8_974_548_044, 9_354_011_211),
                "IPC": (5_779_058_915, 6_157_967_161),
            }),
            ("shared-set-membership", "shared-batch-reductions", "retain", {
                "ShardLoom": (6_024_785_700, 6_429_349_128),
                "Vortex": (10_842_327_791, 11_354_790_620),
                "ORC": (8_906_732_913, 9_292_677_753),
                "IPC": (5_804_653_628, 6_189_327_002),
            }),
            ("shared-batch-reductions", "shared-group-delivery", "drop", {
                "ShardLoom": (6_065_730_540, 6_467_273_912),
                "Vortex": (10_797_509_461, 11_314_251_289),
                "ORC": (8_890_957_375, 9_274_464_410),
                "IPC": (5_789_902_709, 6_174_052_209),
            }),
            ("shared-batch-reductions", "shared-window-ranges", "retain", {
                "ShardLoom": (5_991_949_080, 6_390_502_121),
                "Vortex": (10_847_347_038, 11_358_992_664),
                "ORC": (8_870_127_170, 9_255_703_284),
                "IPC": (5_740_368_917, 6_127_430_251),
            }),
            ("shared-window-ranges", "shared-range-pipeline", "drop", {
                "ShardLoom": (6_021_287_913, 6_418_029_754),
                "Vortex": (10_759_326_664, 11_274_310_336),
                "ORC": (8_775_907_547, 9_159_333_331),
                "IPC": (5_792_571_335, 6_178_527_467),
            }),
            ("shared-window-ranges", "shared-batch-builds", "drop", {
                "ShardLoom": (6_026_618_713, 6_429_652_701),
                "Vortex": (10_806_424_998, 11_317_351_950),
                "ORC": (8_903_491_506, 9_293_467_337),
                "IPC": (5_842_134_993, 6_227_319_375),
            }),
            ("shared-window-ranges", "shared-probe-partitions", "retain", {
                "ShardLoom": (5_953_660_752, 6_351_414_295),
                "Vortex": (10_694_098_369, 11_206_194_957),
                "ORC": (8_882_573_039, 9_262_826_497),
                "IPC": (5_770_874_705, 6_153_185_163),
            }),
            ("shared-probe-partitions", "shared-ready-ranges", "drop", {
                "ShardLoom": (6_017_928_622, 6_421_413_589),
                "Vortex": (10_996_203_009, 11_505_954_624),
                "ORC": (9_119_192_955, 9_503_504_963),
                "IPC": (5_975_058_506, 6_364_510_880),
            }),
            ("shared-probe-partitions", "shared-recording-workers", "drop", {
                "ShardLoom": (5_953_511_411, 6_351_976_037),
                "Vortex": (10_775_948_088, 11_287_024_506),
                "ORC": (8_794_060_986, 9_176_291_841),
                "IPC": (5_728_272_078, 6_115_436_416),
            }),
            ("shared-recording-workers", "shared-ordered-completion", "retain", {
                "ShardLoom": (5_934_363_542, 6_337_344_874),
                "Vortex": (10_754_394_956, 11_268_816_294),
                "ORC": (8_781_158_873, 9_165_190_663),
                "IPC": (5_685_634_544, 6_071_189_995),
            }),
            ("shared-ordered-completion", "shared-adaptive-grants", "retain", {
                "ShardLoom": (5_924_827_958, 6_322_226_828),
                "Vortex": (10_712_728_041, 11_221_476_174),
                "ORC": (8_771_067_458, 9_155_409_090),
                "IPC": (5_737_225_829, 6_124_923_550),
            }),
            ("shared-adaptive-grants", "shared-conditional-ranges", "drop", {
                "ShardLoom": (5_957_627_581, 6_358_556_882),
                "Vortex": (10_743_395_414, 11_255_904_665),
                "ORC": (8_746_038_997, 9_133_480_674),
                "IPC": (5_733_977_623, 6_120_091_704),
            }),
            ("shared-conditional-ranges", "shared-reduction-claims", "drop", {
                "ShardLoom": (5_984_128_503, 6_389_867_954),
                "Vortex": (10_997_239_957, 11_514_174_955),
                "ORC": (8_936_523_336, 9_318_745_248),
                "IPC": (5_837_249_288, 6_225_822_625),
            }),
            ("shared-reduction-claims", "shared-range-handoff", "drop", {
                "ShardLoom": (5_997_128_129, 6_400_981_828),
                "Vortex": (10_925_468_538, 11_443_940_801),
                "ORC": (8_878_562_457, 9_268_777_624),
                "IPC": (5_870_373_998, 6_263_114_337),
            }),
            ("shared-reduction-claims", "shared-ranking-cutoff", "drop", {
                "ShardLoom": (6_002_023_796, 6_410_200_549),
                "Vortex": (10_536_595_120, 11_048_723_502),
                "ORC": (8_822_675_167, 9_213_980_996),
                "IPC": (5_700_168_919, 6_097_061_583),
            }),
            ("shared-ranking-cutoff", "shared-live-reductions", "retain", {
                "ShardLoom": (5_964_179_242, 6_367_578_825),
                "Vortex": (10_602_751_163, 11_115_053_378),
                "ORC": (8_510_793_004, 8_900_317_208),
                "IPC": (5_652_047_003, 6_047_623_119),
            }),
            ("shared-live-reductions", "shared-batch-progress", "retain", {
                "ShardLoom": (5_697_568_301, 6_093_148_457),
                "Vortex": (10_354_523_629, 10_864_179_580),
                "ORC": (8_244_416_176, 8_631_039_626),
                "IPC": (5_444_258_875, 5_836_846_751),
            }),
            ("shared-batch-progress", "shared-reduction-ownership", "drop", {
                "ShardLoom": (5_751_016_584, 6_155_729_126),
                "Vortex": (10_391_274_004, 10_902_611_372),
                "ORC": (8_111_585_872, 8_495_441_378),
                "IPC": (5_446_592_749, 5_837_415_750),
            }),
            ("shared-reduction-ownership", "shared-ordered-publication", "drop", {
                "ShardLoom": (5_782_117_707, 6_184_154_543),
                "Vortex": (10_321_911_462, 10_837_783_039),
                "ORC": (8_098_449_710, 8_488_476_965),
                "IPC": (5_437_043_372, 5_828_304_914),
            }),
            ("shared-ordered-publication", "shared-source-grants", "retain", {
                "ShardLoom": (5_772_081_249, 6_169_710_780),
                "Vortex": (10_393_886_630, 10_907_875_042),
                "ORC": (8_194_197_957, 8_578_122_416),
                "IPC": (5_429_957_249, 5_814_917_750),
            }),
            ("shared-source-grants", "shared-integer-distinct", "drop", {
                "ShardLoom": (5_854_210_626, 6_272_398_709),
                "Vortex": (10_653_667_545, 11_185_314_243),
                "ORC": (8_191_542_381, 8_587_958_087),
                "IPC": (5_394_036_258, 5_776_912_334),
            }),
            ("shared-integer-distinct", "shared-page-credits", "retain", {
                "ShardLoom": (5_727_167_706, 6_132_712_499),
                "Vortex": (10_366_930_456, 10_883_311_660),
                "ORC": (8_031_624_332, 8_417_857_998),
                "IPC": (5_363_085_539, 5_747_509_089),
            }),
            ("shared-page-credits", "shared-reduction-input", "retain", {
                "ShardLoom": (5_514_863_161, 5_919_993_251),
                "Vortex": (10_199_104_076, 10_719_225_584),
                "ORC": (7_815_980_452, 8_205_950_124),
                "IPC": (5_118_533_168, 5_507_525_790),
            }),
            ("shared-reduction-input", "shared-bound-readers", "retain", {
                "ShardLoom": (5_457_342_871, 5_863_161_921),
                "Vortex": (10_070_695_330, 10_587_215_378),
                "ORC": (7_837_351_627, 8_231_804_583),
                "IPC": (5_152_220_282, 5_550_389_877),
            }),
            ("shared-bound-readers", "shared-row-extents", "retain", {
                "ShardLoom": (5_413_257_213, 5_814_554_046),
                "Vortex": (10_157_588_332, 10_665_858_625),
                "ORC": (7_743_810_825, 8_131_193_747),
                "IPC": (5_076_442_832, 5_463_393_872),
            }),
            ("shared-row-extents", "shared-ordered-key-proofs", "drop", {
                "ShardLoom": (5_454_265_250, 5_855_219_547),
                "Vortex": (10_056_422_667, 10_570_433_165),
                "ORC": (7_748_205_584, 8_140_521_755),
                "IPC": (5_036_280_374, 5_427_668_085),
            }),
            ("shared-row-extents", "coordinated-providers", "drop", {
                "ShardLoom": (5_484_384_919, 5_893_613_875),
                "Vortex": (9_695_881_872, 10_217_061_871),
                "ORC": (7_678_420_921, 8_073_485_870),
                "IPC": (5_068_589_498, 5_463_095_245),
            }),
            ("shared-row-extents", "indexed-record-fields", "drop", {
                "ShardLoom": (5_438_853_036, 5_845_257_119),
                "Vortex": (9_551_509_213, 10_072_837_542),
                "ORC": (7_679_432_543, 8_072_970_416),
                "IPC": (5_027_112_082, 5_428_213_586),
            }),
            ("shared-row-extents", "shared-index-admission", "drop", {
                "ShardLoom": (5_424_747_377, 5_827_565_791),
                "Vortex": (10_128_922_167, 10_642_186_582),
                "ORC": (7_752_906_624, 8_137_753_624),
                "IPC": (5_038_015_341, 5_423_314_418),
            }),
            ("shared-index-admission", "flat-provider-intake", "drop", {
                "ShardLoom": (5_433_497_908, 5_838_526_252),
                "Vortex": (9_393_026_000, 9_910_953_038),
                "ORC": (7_695_257_623, 8_088_699_710),
                "IPC": (5_033_057_506, 5_433_477_667),
            }),
            ("flat-provider-intake", "shared-filtered-consumers", "retain", {
                "ShardLoom": (5_412_359_539, 5_817_974_882),
                "Vortex": (9_670_847_621, 10_196_455_620),
                "ORC": (7_629_563_084, 8_020_111_259),
                "IPC": (4_979_347_915, 5_378_203_298),
            }),
            ("shared-filtered-consumers", "shared-filtered-pages", "retain", {
                "ShardLoom": (5_398_316_996, 5_802_032_541),
                "Vortex": (9_591_262_334, 10_112_622_877),
                "ORC": (7_622_594_544, 8_016_353_578),
                "IPC": (5_016_236_047, 5_409_851_258),
            }),
            ("shared-filtered-pages", "shared-physical-groups", "drop", {
                "ShardLoom": (5_429_023_628, 5_837_340_043),
                "Vortex": (9_140_383_704, 9_667_718_624),
                "ORC": (7_612_712_209, 8_006_584_383),
                "IPC": (4_994_500_918, 5_388_028_546),
            }),
            ("shared-physical-groups", "shared-ranked-payloads", "retain", {
                "ShardLoom": (5_407_776_623, 5_814_803_455),
                "Vortex": (8_438_054_966, 8_962_400_916),
                "ORC": (7_592_770_124, 7_983_925_131),
                "IPC": (5_007_456_588, 5_402_935_081),
            }),
            ("shared-ranked-payloads", "shared-witness-inputs", "drop", {
                "ShardLoom": (5_422_097_837, 5_832_705_954),
                "Vortex": (8_447_355_496, 8_973_037_248),
                "ORC": (7_663_131_624, 8_060_728_167),
                "IPC": (5_028_983_955, 5_427_731_375),
            }),
            ("shared-ranked-payloads", "shared-join-marks", "retain", {
                "ShardLoom": (5_401_005_831, 5_809_058_503),
                "Vortex": (8_640_797_329, 9_171_447_958),
                "ORC": (7_616_950_585, 8_011_376_582),
                "IPC": (4_984_454_178, 5_385_124_753),
            }),
            ("shared-join-marks", "shared-scalar-demand", "retain", {
                "ShardLoom": (5_380_976_629, 5_794_531_042),
                "Vortex": (8_623_372_667, 9_155_377_124),
                "ORC": (7_566_038_955, 7_963_881_792),
                "IPC": (5_012_385_295, 5_412_280_667),
            }),
            ("shared-scalar-demand", "shared-order-ranges", "retain", {
                "ShardLoom": (5_265_976_706, 5_668_800_377),
                "Vortex": (8_334_435_122, 8_857_794_877),
                "ORC": (7_467_555_372, 7_862_576_706),
                "IPC": (4_960_082_001, 5_355_324_245),
            }),
            ("shared-order-ranges", "shared-group-windows", "drop", {
                "ShardLoom": (5_407_742_707, 5_825_723_000),
                "Vortex": (8_406_385_624, 8_940_002_005),
                "ORC": (7_541_670_662, 7_934_776_415),
                "IPC": (4_985_849_122, 5_389_520_674),
            }),
            ("shared-order-ranges", "shared-unique-marks", "drop", {
                "ShardLoom": (5_278_999_540, 5_681_539_127),
                "Vortex": (8_340_889_834, 8_865_712_497),
                "ORC": (7_469_503_626, 7_864_519_585),
                "IPC": (4_926_131_503, 5_322_971_206),
            }),
            ("shared-order-ranges", "shared-build-assistance", "drop", {
                "ShardLoom": (5_354_391_914, 5_763_924_206),
                "Vortex": (8_541_757_591, 9_069_925_294),
                "ORC": (7_545_574_873, 7_940_585_546),
                "IPC": (4_963_900_960, 5_366_527_452),
            }),
            ("shared-order-ranges", "shared-projected-keys", "drop", {
                "ShardLoom": (6_151_495_042, 6_567_937_041),
                "Vortex": (8_805_765_248, 9_334_430_328),
                "ORC": (8_386_430_617, 8_783_418_587),
                "IPC": (5_816_999_163, 6_214_697_455),
            }),
            ("shared-order-ranges", "shared-decimal-selection", "drop", {
                "ShardLoom": (5_596_222_335, 6_019_402_541),
                "Vortex": (8_778_904_625, 9_347_273_714),
                "ORC": (7_756_786_122, 8_171_837_161),
                "IPC": (5_158_561_701, 5_587_180_452),
            }),
            ("shared-decimal-selection", "shared-selected-build", "retain", {
                "ShardLoom": (5_386_223_760, 5_798_531_332),
                "Vortex": (8_546_819_375, 9_079_511_958),
                "ORC": (7_635_832_088, 8_041_250_666),
                "IPC": (5_014_652_835, 5_426_884_994),
            }),
            ("shared-selected-build", "shared-group-overlap", "drop", {
                "ShardLoom": (5_402_170_832, 5_824_427_133),
                "Vortex": (8_563_047_249, 9_092_798_458),
                "ORC": (7_465_574_919, 7_863_058_954),
                "IPC": (5_040_718_625, 5_456_770_538),
            }),
            ("shared-selected-build", "shared-probe-batches", "drop", {
                "ShardLoom": (5_431_442_791, 5_839_111_540),
                "Vortex": (8_399_901_459, 8_923_947_835),
                "ORC": (7_539_717_248, 7_933_422_210),
                "IPC": (4_971_213_291, 5_370_075_872),
            }),
            ("shared-selected-build", "shared-probe-consumers", "retain", {
                "ShardLoom": (5_294_289_540, 5_694_405_708),
                "Vortex": (8_288_695_660, 8_809_222_954),
                "ORC": (7_540_738_997, 7_929_662_792),
                "IPC": (4_977_149_503, 5_370_455_877),
            }),
            ("shared-probe-consumers", "shared-matched-groups", "drop", {
                "ShardLoom": (5_310_779_496, 5_721_198_619),
                "Vortex": (8_420_677_708, 8_942_865_256),
                "ORC": (7_488_252_534, 7_884_421_964),
                "IPC": (4_909_425_834, 5_308_405_135),
            }),
            ("shared-probe-consumers", "shared-integer-totals", "retain", {
                "ShardLoom": (5_086_710_673, 5_492_456_083),
                "Vortex": (8_314_025_703, 8_846_023_962),
                "ORC": (7_273_955_917, 7_670_570_626),
                "IPC": (4_654_153_418, 5_052_928_122),
            }),
            ("shared-integer-totals", "shared-scalar-match-fold", "retain", {
                "ShardLoom": (4_996_944_454, 5_406_176_333),
                "Vortex": (8_333_756_791, 8_857_598_128),
                "ORC": (7_161_393_256, 7_555_861_840),
                "IPC": (4_611_631_044, 5_012_267_623),
            }),
            ("shared-scalar-match-fold", "shared-sampled-group-keys", "retain", {
                "ShardLoom": (4_959_837_919, 5_368_258_210),
                "Vortex": (8_275_883_122, 8_803_632_837),
                "ORC": (7_140_772_920, 7_534_016_366),
                "IPC": (4_598_264_493, 4_997_656_119),
            }),
            ("shared-sampled-group-keys", "shared-small-join-intervals", "retain", {
                "ShardLoom": (4_866_686_127, 5_271_352_705),
                "Vortex": (8_206_518_998, 8_730_538_000),
                "ORC": (6_986_564_047, 7_382_570_205),
                "IPC": (4_466_985_458, 4_861_999_170),
            }),
            ("shared-small-join-intervals", "shared-bound-join-probes", "retain", {
                "ShardLoom": (4_800_387_634, 5_206_246_743),
                "Vortex": (8_183_525_629, 8_712_868_587),
                "ORC": (6_884_027_288, 7_281_254_797),
                "IPC": (4_348_229_459, 4_744_535_332),
            }),
            ("shared-bound-join-probes", "shared-text-domain-reuse", "retain", {
                "ShardLoom": (4_749_571_458, 5_153_296_211),
                "Vortex": (8_180_928_750, 8_702_515_332),
                "ORC": (6_839_916_917, 7_227_519_584),
                "IPC": (4_322_199_413, 4_709_663_132),
            }),
            ("shared-text-domain-reuse", "shared-referenced-labels", "retain", {
                "ShardLoom": (4_744_858_920, 5_148_152_578),
                "Vortex": (8_127_036_788, 8_647_628_167),
                "ORC": (6_779_138_326, 7_167_884_711),
                "IPC": (4_291_590_710, 4_680_645_416),
            }),
            ("shared-referenced-labels", "shared-filtered-payload-checks", "retain", {
                "ShardLoom": (4_739_864_958, 5_146_553_960),
                "Vortex": (8_155_712_661, 8_681_109_257),
                "ORC": (6_614_431_797, 7_004_903_873),
                "IPC": (4_125_994_917, 4_520_109_253),
            }),
            ("shared-filtered-payload-checks", "shared-ranked-order-keys", "retain", {
                "ShardLoom": (4_734_483_589, 5_142_990_624),
                "Vortex": (8_184_762_325, 8_712_083_126),
                "ORC": (6_610_392_043, 7_005_876_584),
                "IPC": (4_101_839_669, 4_498_722_329),
            }),
            ("shared-ranked-order-keys", "shared-completed-total-ranking", "retain", {
                "ShardLoom": (4_670_770_751, 5_071_260_046),
                "Vortex": (7_984_158_503, 8_510_163_872),
                "ORC": (6_550_408_416, 6_943_394_463),
                "IPC": (4_088_725_876, 4_477_232_585),
            }),
            ("shared-completed-total-ranking", "shared-typed-group-merges", "drop", {
                "ShardLoom": (4_703_826_170, 5_112_223_163),
                "Vortex": (8_006_738_498, 8_538_773_756),
                "ORC": (6_597_201_959, 6_998_161_541),
                "IPC": (4_095_932_956, 4_494_204_589),
            }),
            ("shared-completed-total-ranking", "shared-ordering-candidate-masks", "drop", {
                "ShardLoom": (4_675_467_332, 5_086_853_542),
                "Vortex": (8_031_924_206, 8_562_701_625),
                "ORC": (6_574_026_500, 6_964_913_996),
                "IPC": (4_134_083_327, 4_524_319_994),
            }),
            ("shared-completed-total-ranking", "shared-joined-measure-pages", "retain", {
                "ShardLoom": (4_656_422_754, 5_060_688_371),
                "Vortex": (8_202_648_081, 8_727_224_790),
                "ORC": (6_551_252_212, 6_942_995_411),
                "IPC": (4_158_841_792, 4_548_418_290),
            }),
            ("shared-joined-measure-pages", "shared-shared-selected-value-validation", "drop", {
                "ShardLoom": (4_702_479_383, 5_106_134_087),
                "Vortex": (8_198_190_831, 8_723_200_748),
                "ORC": (6_582_601_286, 6_971_148_907),
                "IPC": (4_108_391_749, 4_497_422_417),
            }),
            ("shared-joined-measure-pages", "shared-joined-key-ownership", "drop", {
                "ShardLoom": (4_731_713_460, 5_140_900_214),
                "Vortex": (8_195_237_706, 8_720_020_706),
                "ORC": (6_623_310_875, 7_021_198_455),
                "IPC": (4_122_509_202, 4_522_431_207),
            }),
            ("shared-joined-measure-pages", "shared-bound-decimal-arithmetic", "retain", {
                "ShardLoom": (4_615_197_876, 5_025_451_663),
                "Vortex": (8_058_928_665, 8_584_939_630),
                "ORC": (6_509_004_994, 6_900_143_749),
                "IPC": (4_008_637_293, 4_401_704_916),
            }),
            ("shared-bound-decimal-arithmetic", "shared-ordered-witness-marks", "retain", {
                "ShardLoom": (4_581_885_287, 4_983_005_759),
                "Vortex": (7_868_754_787, 8_391_303_629),
                "ORC": (6_496_326_706, 6_889_520_043),
                "IPC": (3_997_446_250, 4_392_104_257),
            }),
            ("shared-ordered-witness-marks", "shared-boolean-result-words", "retain", {
                "ShardLoom": (4_514_699_455, 4_914_316_209),
                "Vortex": (7_861_021_658, 8_382_016_840),
                "ORC": (6_407_143_627, 6_798_637_245),
                "IPC": (3_931_030_670, 4_324_122_252),
            }),
            ("shared-boolean-result-words", "shared-borrowed-text-segments", "drop", {
                "ShardLoom": (4_635_204_124, 5_053_444_917),
                "Vortex": (8_094_765_660, 8_638_884_500),
                "ORC": (6_559_922_748, 6_970_444_787),
                "IPC": (4_055_256_292, 4_466_729_497),
            }),
            ("shared-boolean-result-words", "shared-short-page-cutoffs", "retain", {
                "ShardLoom": (4_507_986_296, 4_902_397_465),
                "Vortex": (7_838_324_086, 8_358_767_498),
                "ORC": (6_394_190_590, 6_784_705_209),
                "IPC": (3_952_632_215, 4_347_306_339),
            }),
            ("shared-short-page-cutoffs", "shared-grouped-keys-and-masks", "drop", {
                "ShardLoom": (4_526_943_754, 4_935_691_246),
                "Vortex": (7_815_624_005, 8_335_974_784),
                "ORC": (6_391_135_876, 6_777_030_293),
                "IPC": (3_877_433_126, 4_268_981_872),
            }),
            ("shared-short-page-cutoffs", "shared-composite-keys-and-masks", "drop", {
                "ShardLoom": (4_603_416_508, 5_020_900_668),
                "Vortex": (7_963_992_710, 8_503_786_832),
                "ORC": (6_484_980_919, 6_895_301_711),
                "IPC": (3_980_971_752, 4_387_708_963),
            }),
            ("shared-short-page-cutoffs", "shared-covered-filter-keys", "drop", {
                "ShardLoom": (4_510_159_296, 4_914_424_371),
                "Vortex": (7_822_946_074, 8_349_384_953),
                "ORC": (6_433_337_131, 6_827_210_499),
                "IPC": (3_955_277_087, 4_344_695_248),
            }),
            ("shared-short-page-cutoffs", "shared-bounded-winner-order", "drop", {
                "ShardLoom": (4_529_308_248, 4_929_370_790),
                "Vortex": (7_914_110_919, 8_432_677_334),
                "ORC": (6_410_061_621, 6_795_852_208),
                "IPC": (3_931_379_744, 4_317_824_087),
            }),
            ("shared-short-page-cutoffs", "shared-nullable-integer-blocks", "drop", {
                "ShardLoom": (4_518_752_534, 4_930_829_545),
                "Vortex": (7_906_880_040, 8_432_557_000),
                "ORC": (6_394_768_831, 6_789_540_254),
                "IPC": (3_944_958_668, 4_339_539_085),
            }),
            ("shared-short-page-cutoffs", "shared-window-boundaries", "drop", {
                "ShardLoom": (4_603_146_331, 5_009_175_787),
                "Vortex": (7_919_627_907, 8_451_615_710),
                "ORC": (6_456_246_124, 6_848_741_622),
                "IPC": (4_006_033_991, 4_405_952_335),
            }),
            ("shared-short-page-cutoffs", "shared-membership-coordinates", "drop", {
                "ShardLoom": (4_576_317_624, 4_983_262_753),
                "Vortex": (7_924_988_285, 8_449_289_838),
                "ORC": (6_444_203_333, 6_839_201_329),
                "IPC": (3_939_331_662, 4_336_814_503),
            }),
            ("shared-short-page-cutoffs", "shared-balanced-claims", "drop", {
                "ShardLoom": (4_563_345_757, 4_963_438_452),
                "Vortex": (7_884_477_665, 8_409_112_422),
                "ORC": (6_471_783_708, 6_863_206_253),
                "IPC": (3_934_786_536, 4_325_792_458),
            }),
            ("shared-short-page-cutoffs", "shared-first-claim-publication", "drop", {
                "ShardLoom": (4_537_009_666, 4_936_878_581),
                "Vortex": (7_876_611_917, 8_400_803_999),
                "ORC": (6_452_744_459, 6_839_018_128),
                "IPC": (3_962_718_248, 4_353_543_380),
            }),
            ("shared-short-page-cutoffs", "shared-integrated-control", "drop", {
                "ShardLoom": (4_574_243_168, 4_981_257_166),
                "Vortex": (7_919_735_450, 8_447_280_833),
                "ORC": (6_440_056_626, 6_832_061_413),
                "IPC": (3_958_365_292, 4_353_087_791),
            }),
            ("shared-integrated-control", "shared-checked-decimal-pages", "retain", {
                "ShardLoom": (4_527_859_001, 4_927_959_996),
                "Vortex": (7_872_518_042, 8_391_148_916),
                "ORC": (6_393_968_249, 6_781_786_323),
                "IPC": (3_880_295_212, 4_268_083_457),
            }),
            ("shared-checked-decimal-pages", "shared-ranked-stripe-selection", "drop", {
                "ShardLoom": (4_548_267_913, 4_946_697_790),
                "Vortex": (7_870_874_084, 8_391_930_616),
                "ORC": (6_145_626_708, 6_532_078_507),
                "IPC": (3_953_349_746, 4_341_575_709),
            }),
            ("shared-checked-decimal-pages", "shared-integer-match-domains", "retain", {
                "ShardLoom": (4_506_898_340, 4_905_698_040),
                "Vortex": (7_580_729_453, 8_103_208_832),
                "ORC": (6_375_781_751, 6_765_387_954),
                "IPC": (3_890_062_464, 4_285_357_000),
            }),
            ("shared-integer-match-domains", "shared-typed-temporal-scans", "retain", {
                "ShardLoom": (4_230_017_997, 4_630_555_374),
                "Vortex": (7_121_562_543, 7_648_124_750),
                "ORC": (6_141_984_000, 6_528_300_754),
                "IPC": (3_651_340_207, 4_040_051_623),
            }),
            ("shared-typed-temporal-scans", "shared-exact-source-integer-aggregates", "retain", {
                "ShardLoom": (4_215_121_668, 4_609_007_993),
                "Vortex": (6_968_994_960, 7_487_378_508),
                "ORC": (5_629_314_877, 6_019_617_333),
                "IPC": (3_615_513_420, 4_008_608_961),
            }),
            ("shared-exact-source-integer-aggregates", "shared-carried-group-keys", "retain", {
                "ShardLoom": (4_199_604_542, 4_589_338_633),
                "Vortex": (6_927_320_582, 7_443_483_330),
                "ORC": (5_617_439_956, 6_006_160_667),
                "IPC": (3_630_571_964, 4_024_708_332),
            }),
            ("shared-carried-group-keys", "shared-carried-key-slices", "drop", {
                "ShardLoom": (4_210_306_536, 4_608_907_798),
                "Vortex": (6_914_311_662, 7_436_696_328),
                "ORC": (5_666_140_754, 6_053_610_908),
                "IPC": (3_611_658_160, 3_998_724_170),
            }),
            ("shared-carried-group-keys", "shared-ranked-source-ordinals", "drop", {
                "ShardLoom": (4_359_208_501, 4_787_430_079),
                "Vortex": (7_144_666_123, 7_686_879_118),
                "ORC": (5_821_233_457, 6_230_542_339),
                "IPC": (3_772_416_255, 4_188_156_922),
            }),
            ("shared-carried-group-keys", "shared-shared-filtered-region-reads", "drop", {
                "ShardLoom": (4_217_054_044, 4_616_822_793),
                "Vortex": (7_101_664_424, 7_621_553_459),
                "ORC": (5_676_370_294, 6_065_134_664),
                "IPC": (3_637_201_208, 4_030_064_129),
            }),
            ("shared-carried-group-keys", "shared-composed-decimal-arithmetic", "drop", {
                "ShardLoom": (4_267_236_169, 4_669_129_247),
                "Vortex": (6_983_826_165, 7_505_467_333),
                "ORC": (5_681_357_165, 6_065_120_964),
                "IPC": (3_661_108_504, 4_049_350_880),
            }),
            ("shared-carried-group-keys", "shared-matched-integer-pairs", "retain", {
                "ShardLoom": (4_191_154_958, 4_586_783_206),
                "Vortex": (6_956_755_125, 7_477_114_452),
                "ORC": (5_576_430_787, 5_969_865_001),
                "IPC": (3_578_470_589, 3_971_723_884),
            }),
            ("shared-matched-integer-pairs", "shared-duplicate-join-contributions", "retain", {
                "ShardLoom": (4_180_687_410, 4_581_719_628),
                "Vortex": (6_997_642_375, 7_516_557_123),
                "ORC": (5_631_906_674, 6_019_604_163),
                "IPC": (3_633_436_455, 4_022_518_173),
            }),
            ("shared-duplicate-join-contributions", "shared-branch-join-domains", "retain", {
                "ShardLoom": (4_082_497_544, 4_485_698_667),
                "Vortex": (6_992_677_834, 7_511_340_167),
                "ORC": (5_553_704_331, 5_943_717_955),
                "IPC": (3_564_545_203, 3_957_521_165),
            }),
            ("shared-branch-join-domains", "shared-repeated-probe-measures", "drop", {
                "ShardLoom": (4_116_277_546, 4_517_125_464),
                "Vortex": (6_821_086_796, 7_341_822_123),
                "ORC": (5_516_995_923, 5_907_045_878),
                "IPC": (3_477_335_536, 3_865_399_963),
            }),
            ("shared-branch-join-domains", "shared-crossed-source-filters", "drop", {
                "ShardLoom": (4_089_096_044, 4_489_335_418),
                "Vortex": (6_930_299_879, 7_460_176_786),
                "ORC": (5_550_438_076, 5_938_318_746),
                "IPC": (3_535_133_086, 3_932_273_162),
            }),
            ("shared-branch-join-domains", "shared-complete-dimension-matches", "retain", {
                "ShardLoom": (4_053_978_915, 4_451_158_583),
                "Vortex": (6_891_611_284, 7_411_298_624),
                "ORC": (5_528_202_217, 5_913_699_747),
                "IPC": (3_541_356_873, 3_929_952_370),
            }),
            ("shared-complete-dimension-matches", "shared-compact-ordered-keys", "drop", {
                "ShardLoom": (4_070_853_211, 4_469_474_534),
                "Vortex": (6_894_243_455, 7_410_455_586),
                "ORC": (5_530_143_966, 5_913_869_538),
                "IPC": (3_523_468_292, 3_908_782_458),
            }),
            ("shared-complete-dimension-matches", "shared-ordered-probe-masks", "drop", {
                "ShardLoom": (4_060_591_414, 4_463_005_955),
                "Vortex": (6_877_601_790, 7_400_160_583),
                "ORC": (5_490_575_868, 5_883_590_916),
                "IPC": (3_478_055_665, 3_870_889_040),
            }),
            ("shared-complete-dimension-matches", "shared-bounded-ordered-index", "drop", {
                "ShardLoom": (4_082_475_036, 4_483_145_663),
                "Vortex": (7_007_396_416, 7_525_951_292),
                "ORC": (5_538_974_086, 5_925_805_707),
                "IPC": (3_512_299_910, 3_903_620_004),
            }),
            ("shared-bounded-ordered-index", "shared-matched-calendar-groups", "drop", {
                "ShardLoom": (4_186_058_750, 4_586_011_791),
                "Vortex": (7_104_244_662, 7_627_205_415),
                "ORC": (5_670_344_629, 6_059_182_125),
                "IPC": (3_639_047_703, 4_030_342_256),
            }),
            ("shared-bounded-ordered-index", "shared-shared-packed-rank", "retain", {
                "ShardLoom": (4_062_067_709, 4_461_358_998),
                "Vortex": (6_948_437_037, 7_469_288_042),
                "ORC": (5_510_958_667, 5_902_878_374),
                "IPC": (3_500_695_329, 3_891_740_507),
            }),
            ("shared-shared-packed-rank", "shared-bound-filter-terms", "retain", {
                "ShardLoom": (4_026_144_755, 4_428_131_293),
                "Vortex": (6_941_302_545, 7_464_530_711),
                "ORC": (5_471_306_792, 5_860_122_497),
                "IPC": (3_808_088_282, 4_222_040_496),
            }),
            ("shared-bound-filter-terms", "shared-inherited-match-checks", "retain", {
                "ShardLoom": (4_008_104_333, 4_406_986_543),
                "Vortex": (6_922_997_087, 7_446_907_759),
                "ORC": (5_465_513_460, 5_852_330_127),
                "IPC": (3_479_303_074, 3_866_994_251),
            }),
            ("shared-inherited-match-checks", "shared-shared-grouped-match-products", "drop", {
                "ShardLoom": (4_086_706_459, 4_503_730_873),
                "Vortex": (6_951_131_502, 7_488_275_499),
                "ORC": (5_530_934_040, 5_934_600_831),
                "IPC": (3_761_030_285, 4_186_795_625),
            }),
            ("shared-inherited-match-checks", "shared-grouped-dimension-contributions", "retain", {
                "ShardLoom": (3_991_192_969, 4_394_473_790),
                "Vortex": (6_842_573_789, 7_368_917_589),
                "ORC": (5_390_480_008, 5_782_568_707),
                "IPC": (3_473_831_495, 3_882_534_630),
            }),
            ("shared-grouped-dimension-contributions", "shared-sealed-dimension-matches", "retain", {
                "ShardLoom": (3_943_039_625, 4_341_662_674),
                "Vortex": (6_920_638_458, 7_437_811_825),
                "ORC": (5_356_318_000, 5_742_513_501),
                "IPC": (3_400_636_252, 3_787_801_417),
            }),
            ("shared-sealed-dimension-matches", "shared-completed-group-thresholds", "drop", {
                "ShardLoom": (3_990_241_664, 4_389_066_540),
                "Vortex": (6_841_662_628, 7_367_025_079),
                "ORC": (5_394_502_918, 5_785_984_121),
                "IPC": (3_492_453_378, 3_886_417_257),
            }),
            ("shared-sealed-dimension-matches", "shared-completed-sum-reuse", "drop", {
                "ShardLoom": (4_051_058_835, 4_466_345_256),
                "Vortex": (6_936_746_296, 7_474_935_079),
                "ORC": (5_461_598_123, 5_868_711_793),
                "IPC": (3_565_845_335, 3_978_340_960),
            }),
            ("shared-sealed-dimension-matches", "shared-touched-decimal-groups", "drop", {
                "ShardLoom": (3_994_989_205, 4_397_163_373),
                "Vortex": (6_881_152_246, 7_410_089_160),
                "ORC": (5_408_532_966, 5_802_309_958),
                "IPC": (3_482_829_077, 3_880_711_084),
            }),
            ("shared-sealed-dimension-matches", "shared-small-integer-groups", "drop", {
                "ShardLoom": (3_939_185_874, 4_344_099_748),
                "Vortex": (6_859_308_210, 7_391_034_584),
                "ORC": (5_306_087_873, 5_698_643_552),
                "IPC": (3_378_355_838, 3_773_445_590),
            }),
            ("shared-sealed-dimension-matches", "shared-conditional-group-measures", "drop", {
                "ShardLoom": (3_974_862_206, 4_373_633_543),
                "Vortex": (6_708_956_290, 7_233_487_377),
                "ORC": (5_359_674_249, 5_753_077_248),
                "IPC": (3_411_913_708, 3_813_923_131),
            }),
            ("shared-sealed-dimension-matches", "shared-join-output-handoff", "drop", {
                "ShardLoom": (3_964_848_123, 4_367_397_377),
                "Vortex": (6_785_182_412, 7_302_105_581),
                "ORC": (5_365_238_041, 5_756_678_584),
                "IPC": (3_372_323_750, 3_770_478_377),
            }),
            ("shared-sealed-dimension-matches", "shared-mixed-field-validation", "drop", {
                "ShardLoom": (3_994_221_874, 4_398_198_120),
                "Vortex": (6_914_539_675, 7_436_067_957),
                "ORC": (5_376_666_127, 5_777_755_123),
                "IPC": (3_423_131_374, 3_836_599_667),
            }),
            ("shared-sealed-dimension-matches", "shared-integer-code-totals", "drop", {
                "ShardLoom": (4_007_540_879, 4_534_706_548),
                "Vortex": (7_238_073_531, 7_894_389_578),
                "ORC": (5_497_856_717, 6_019_655_875),
                "IPC": (3_984_624_793, 4_503_533_081),
            }),
            ("shared-sealed-dimension-matches", "shared-mixed-column-coverage", "drop", {
                "ShardLoom": (4_493_513_627, 5_188_903_953),
                "Vortex": (7_413_738_833, 8_089_954_456),
                "ORC": (5_687_915_830, 6_341_324_919),
                "IPC": (7_065_640_957, 7_697_728_174),
            }),
            ("shared-sealed-dimension-matches", "shared-parent-suffix-lookup", "drop", {
                "ShardLoom": (3_998_037_838, 4_398_649_587),
                "Vortex": (6_912_843_917, 7_438_398_318),
                "ORC": (5_395_746_915, 5_788_534_132),
                "IPC": (3_479_867_123, 3_876_991_543),
            }),
            ("shared-sealed-dimension-matches", "shared-probe-group-identity", "drop", {
                "ShardLoom": (4_012_865_085, 4_414_326_247),
                "Vortex": (6_880_715_796, 7_405_393_165),
                "ORC": (5_388_584_914, 5_781_700_870),
                "IPC": (3_433_586_416, 3_829_499_037),
            }),
            ("shared-sealed-dimension-matches", "shared-weighted-conditional-joins", "drop", {
                "ShardLoom": (4_026_775_411, 4_427_748_918),
                "Vortex": (6_947_337_376, 7_471_387_995),
                "ORC": (5_485_006_874, 5_880_260_877),
                "IPC": (3_490_785_460, 3_882_298_794),
            }),
            ("shared-sealed-dimension-matches", "shared-ordered-decimal-filters", "drop", {
                "ShardLoom": (3_972_710_875, 4_375_332_628),
                "Vortex": (6_869_328_208, 7_396_642_583),
                "ORC": (5_375_858_835, 5_762_556_160),
                "IPC": (3_395_697_830, 3_797_173_791),
            }),
            ("shared-sealed-dimension-matches", "shared-narrow-private-decimal-coefficients", "drop", {
                "ShardLoom": (4_025_698_501, 4_431_436_793),
                "Vortex": (6_849_336_040, 7_370_238_088),
                "ORC": (5_416_985_832, 5_805_097_667),
                "IPC": (3_399_510_297, 3_796_992_876),
            }),
            ("shared-sealed-dimension-matches", "shared-restricted-replay-domain", "drop", {
                "ShardLoom": (4_118_229_494, 4_646_124_168),
                "Vortex": (7_263_545_290, 7_909_716_291),
                "ORC": (5_453_705_877, 5_972_259_798),
                "IPC": (3_890_758_664, 4_392_648_086),
            }),
            ("shared-sealed-dimension-matches", "shared-counted-inequality-witnesses", "drop", {
                "ShardLoom": (4_138_733_456, 4_662_979_749),
                "Vortex": (7_212_035_209, 7_859_501_294),
                "ORC": (5_490_441_041, 6_032_081_547),
                "IPC": (3_916_055_960, 4_428_107_881),
            }),
            ("shared-sealed-dimension-matches", "shared-composed-sealed-dimensions", "drop", {
                "ShardLoom": (4_156_942_923, 4_708_724_873),
                "Vortex": (7_424_378_040, 8_099_502_751),
                "ORC": (5_522_529_746, 6_064_388_915),
                "IPC": (4_191_435_634, 4_734_399_583),
            }),
            ("shared-sealed-dimension-matches", "shared-universal-physical-execution", "drop", {
                "ShardLoom": (4_044_074_757, 4_556_643_335),
                "Vortex": (7_276_182_293, 7_927_549_705),
                "ORC": (5_526_531_213, 6_040_271_214),
                "IPC": (3_951_939_454, 4_453_151_088),
            }),
            ("shared-sealed-dimension-matches", "shared-provider-inheritance", "drop", {
                "ShardLoom": (4_050_078_959, 4_591_778_372),
                "Vortex": (7_346_934_166, 8_001_453_667),
                "ORC": (5_211_194_045, 5_740_418_669),
                "IPC": (4_193_663_124, 4_737_478_542),
            }),
            ("shared-sealed-dimension-matches", "shared-physical-execution-decisions", "drop", {
                "ShardLoom": (4_008_301_001, 4_433_247_635),
                "Vortex": (7_053_283_288, 7_608_514_123),
                "ORC": (5_152_693_204, 5_557_423_455),
                "IPC": (3_572_492_581, 3_993_257_910),
            }),
            ("shared-sealed-dimension-matches", "shared-representation-parity", "drop", {
                "ShardLoom": (4_009_172_915, 4_457_294_131),
                "Vortex": (7_138_566_629, 7_704_257_370),
                "ORC": (5_198_551_578, 5_626_722_164),
                "IPC": (3_818_493_171, 4_242_386_709),
            }),
        ]:
            with self.subTest(trial=name):
                self.check_transition(root / parent, root / name, 110, 0)
                self.check_four_inputs(root / name, verdict, expected)

    def test_grouped_partials_and_disturbed_decimal_run_preserve_the_same_parent(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        parent = root / "shared-witness-index"
        partials, decimals = root / "grouped-source-partials", root / "selected-decimal-reductions"
        for trial in (partials, decimals):
            self.check_transition(parent, trial, 110, 0)
        self.check_four_inputs(partials, "drop", {
            "ShardLoom": (10_520_680_669, 10_945_785_506),
            "Vortex": (19_148_429_458, 19_677_551_330),
            "ORC": (15_103_575_544, 15_494_759_417),
            "IPC": (10_130_993_624, 10_559_163_911),
        })
        # Preserve the original automatic result even if the timing is excluded.
        self.check_four_inputs(decimals, "drop", {
            "ShardLoom": (10_481_741_171, 10_890_455_746),
            "Vortex": (18_780_960_371, 19_303_383_997),
            "ORC": (14_912_034_161, 15_310_342_544),
            "IPC": (10_523_203_422, 10_927_111_960),
        })
        review = json.loads((decimals / "timing-review.json").read_text())["observations"]
        self.assertEqual({name for name, row in review.items() if row.get("exclude_from_performance_decisions")},
                         {decimals.name})
        self.assertEqual(review[decimals.name]["disposition"], "timing_inconclusive")
        self.assertEqual(review[parent.name]["disposition"], "retained_reference")
        for folder in (parent, partials, decimals):
            env = json.loads((folder / "environment.json").read_text())
            row = review[folder.name]
            self.assertEqual(row["original_automatic_decision"], env["decision"]["decision"])
            self.assertEqual(row["source"], env["engines"]["ShardLoom"]["build"]["source"])
            inputs = (env["engines"]["ShardLoom"], env["vortex"], env["orc"], env["ipc"])
            receipts = row["receipts"]
            self.assertEqual([r["input"] for r in receipts], ["Parquet", "Direct Vortex", "ORC", "Arrow IPC"])
            self.assertEqual([r["receipt_sha256"] for r in receipts], [r["receipt_sha256"] for r in inputs])
            self.assertTrue(all(r["answers"] == 111 for r in receipts))
            times = [r[field] for r in receipts for field in ("admitted_utc", "finished_utc")]
            self.assertTrue(all(a < b for a, b in zip(times, times[1:])))

    def test_shared_witness_index_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "shared-witness-index"
        self.check_transition(root / "grouped-input-demand", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_161_699_836, 10_555_495_697),
            "Vortex": (18_798_974_540, 19_313_727_754),
            "ORC": (14_508_987_928, 14_892_182_627),
            "IPC": (9_659_887_915, 10_044_028_211),
        })

    def test_grouped_input_demand_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "grouped-input-demand"
        self.check_transition(root / "resident-join-input", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_257_984_758, 10_656_180_377),
            "Vortex": (18_745_346_252, 19_259_869_125),
            "ORC": (15_083_772_630, 15_466_939_747),
            "IPC": (9_719_901_330, 10_107_680_591),
        })

    def test_resident_join_input_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "resident-join-input"
        self.check_transition(root / "ordered-replay-workers", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_476_508_212, 10_880_347_456),
            "Vortex": (18_821_290_370, 19_329_591_710),
            "ORC": (14_955_882_045, 15_348_702_834),
            "IPC": (10_080_733_125, 10_476_138_825),
        })

    def test_ordered_replay_workers_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "ordered-replay-workers"
        self.check_transition(root / "repeated-file-demand", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_484_002_381, 10_884_282_506),
            "Vortex": (19_044_942_751, 19_552_272_465),
            "ORC": (14_831_528_543, 15_214_012_170),
            "IPC": (9_874_744_914, 10_263_850_705),
        })

    def test_repeated_file_demand_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "repeated-file-demand"
        self.check_transition(root / "conditional-match-positions", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_604_979_419, 11_000_272_540),
            "Vortex": (18_808_321_213, 19_313_597_090),
            "ORC": (15_052_924_292, 15_434_998_706),
            "IPC": (9_966_457_167, 10_353_383_585),
        })

    def test_conditional_match_positions_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "conditional-match-positions"
        self.check_transition(root / "resident-replay-transfer", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_635_468_374, 11_032_638_827),
            "Vortex": (18_872_580_211, 19_378_180_410),
            "ORC": (15_122_477_913, 15_505_095_872),
            "IPC": (9_949_579_545, 10_332_676_081),
        })

    def test_resident_replay_transfer_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "resident-replay-transfer"
        self.check_transition(root / "outer-match-positions", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (10_673_315_045, 11_075_259_333),
            "Vortex": (19_229_230_834, 19_737_702_253),
            "ORC": (15_118_872_832, 15_500_032_704),
            "IPC": (9_969_840_333, 10_356_900_039),
        })

    def test_outer_match_positions_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "outer-match-positions"
        self.check_transition(root / "sparse-join-filters", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (11_152_019_501, 11_548_547_289),
            "Vortex": (19_357_425_409, 19_867_429_128),
            "ORC": (15_682_912_917, 16_063_279_329),
            "IPC": (10_468_476_838, 10_848_361_711),
        })

    def test_grouped_join_filters_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "grouped-join-filters"
        self.check_transition(root / "sparse-join-filters", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (11_309_822_125, 11_713_278_460),
            "Vortex": (19_355_542_786, 19_868_296_207),
            "ORC": (15_820_224_582, 16_205_901_084),
            "IPC": (10_755_205_203, 11_147_907_668),
        })

    def test_validated_build_domains_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "validated-build-domains"
        self.check_transition(root / "sparse-join-filters", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (11_449_511_335, 11_855_791_837),
            "Vortex": (19_082_285_077, 19_592_553_291),
            "ORC": (15_777_543_505, 16_158_276_460),
            "IPC": (10_640_432_953, 11_022_413_044),
        })

    def test_sparse_join_filters_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "sparse-join-filters"
        self.check_transition(root / "decimal-predicates", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (11_298_728_670, 11_695_604_118),
            "Vortex": (19_264_376_044, 19_774_384_999),
            "ORC": (15_787_342_333, 16_167_759_915),
            "IPC": (10_589_804_628, 10_971_119_799),
        })

    def test_shared_witness_build_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "shared-witness-build"
        self.check_transition(root / "decimal-predicates", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (11_757_541_205, 12_155_151_214),
            "Vortex": (19_169_428_120, 19_679_507_956),
            "ORC": (16_342_263_749, 16_727_332_749),
            "IPC": (11_071_731_589, 11_453_056_253),
        })

    def test_signed_witness_runs_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "signed-witness-runs"
        self.check_transition(root / "decimal-predicates", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (11_726_115_675, 12_121_214_123),
            "Vortex": (19_122_647_249, 19_632_860_294),
            "ORC": (16_337_097_992, 16_717_149_086),
            "IPC": (11_113_436_541, 11_494_873_706),
        })

    def test_decimal_predicates_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "decimal-predicates"
        self.check_transition(root / "build-filters", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (11_712_063_783, 12_109_382_870),
            "Vortex": (18_963_507_790, 19_469_998_457),
            "ORC": (16_280_955_038, 16_660_214_583),
            "IPC": (11_135_919_834, 11_510_281_537),
        })

    def test_build_filters_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "build-filters"
        self.check_transition(root / "ranked-values", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (12_059_885_876, 12_456_215_951),
            "Vortex": (19_341_670_963, 19_851_430_746),
            "ORC": (16_619_822_497, 17_009_540_249),
            "IPC": (11_444_519_126, 11_824_464_623),
        })

    def test_ranked_values_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "ranked-values"
        self.check_transition(root / "join-domains", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (12_280_920_873, 12_678_325_999),
            "Vortex": (19_552_553_371, 20_058_487_045),
            "ORC": (16_681_461_707, 17_062_695_840),
            "IPC": (11_510_204_415, 11_889_922_544),
        })

    def test_join_domains_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "join-domains"
        self.check_transition(root / "mixed-merge-positions", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (12_774_812_586, 13_171_429_620),
            "Vortex": (19_359_215_204, 19_867_111_125),
            "ORC": (16_763_038_998, 17_147_800_125),
            "IPC": (11_536_277_708, 11_917_059_506),
        })

    def test_mixed_group_merge_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "mixed-merge-positions"
        self.check_transition(root / "integer-ordering", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (13_009_786_753, 13_411_854_583),
            "Vortex": (19_507_577_246, 20_016_892_457),
            "ORC": (16_962_165_040, 17_343_102_630),
            "IPC": (11_763_381_659, 12_142_649_694),
        })

    def test_integer_ordering_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "integer-ordering"
        self.check_transition(root / "integer-distinct", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (13_122_143_955, 13_520_781_914),
            "Vortex": (19_751_790_213, 20_258_368_632),
            "ORC": (17_097_497_249, 17_476_325_579),
            "IPC": (11_972_644_706, 12_349_765_457),
        })

    def test_integer_distinct_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "integer-distinct"
        self.check_transition(root / "decimal-precision", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (13_138_312_543, 13_536_110_829),
            "Vortex": (19_651_218_581, 20_159_844_502),
            "ORC": (16_928_038_123, 17_306_934_168),
            "IPC": (11_962_704_915, 12_341_672_911),
        })

    def test_ordered_probe_prefix_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "ordered-probe-prefix"
        self.check_transition(root / "decimal-precision", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (13_511_978_745, 13_912_746_002),
            "Vortex": (20_019_875_586, 20_534_286_501),
            "ORC": (18_432_021_997, 18_840_992_127),
            "IPC": (12_406_752_374, 12_784_845_079),
        })

    def test_decimal_reduction_only_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "decimal-reduction-only"
        self.check_transition(root / "decimal-precision", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (13_565_316_003, 13_970_958_249),
            "Vortex": (20_309_994_090, 20_834_521_080),
            "ORC": (18_155_923_001, 18_561_757_458),
            "IPC": (12_404_254_587, 12_782_564_083),
        })

    def test_decimal_operand_batches_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "decimal-operand-batches"
        self.check_transition(root / "decimal-precision", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (13_493_781_790, 13_894_573_005),
            "Vortex": (19_789_812_498, 20_300_440_083),
            "ORC": (17_712_948_132, 18_104_557_955),
            "IPC": (12_306_751_705, 12_686_278_996),
        })

    def test_lazy_expression_owners_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "lazy-expression-owners"
        self.check_transition(root / "decimal-precision", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (13_597_753_589, 13_999_290_748),
            "Vortex": (19_792_909_505, 20_305_661_288),
            "ORC": (17_541_612_011, 17_929_353_705),
            "IPC": (12_433_896_158, 12_823_126_747),
        })

    def test_shared_decimal_totals_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "shared-decimal-totals"
        self.check_transition(root / "decimal-precision", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (13_540_283_619, 13_938_161_713),
            "Vortex": (19_813_240_044, 20_325_582_174),
            "ORC": (17_636_116_546, 18_021_768_576),
            "IPC": (12_407_885_218, 12_793_877_953),
        })

    def test_decimal_precision_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "decimal-precision"
        self.check_transition(root / "declaration-owners", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (13_467_865_371, 13_865_002_129),
            "Vortex": (19_589_090_249, 20_099_198_830),
            "ORC": (17_332_576_914, 17_718_795_165),
            "IPC": (12_306_622_339, 12_688_295_002),
        })

    def test_shared_declaration_owners_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "declaration-owners"
        self.check_transition(root / "shared-label-positions", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (13_729_306_996, 14_125_528_708),
            "Vortex": (19_666_732_831, 20_179_120_249),
            "ORC": (17_570_424_914, 17_952_312_172),
            "IPC": (12_642_018_248, 13_023_567_454),
        })

    def test_shared_labels_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "shared-label-positions"
        self.check_transition(root / "mixed-group-ordinals", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (14_044_488_790, 14_446_875_243),
            "Vortex": (20_380_013_914, 20_913_982_621),
            "ORC": (18_038_174_706, 18_427_607_252),
            "IPC": (12_914_303_794, 13_300_541_413),
        })

    def test_mixed_group_ordinals_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "mixed-group-ordinals"
        self.check_transition(root / "signed-membership", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (14_140_586_870, 14_542_350_001),
            "Vortex": (20_971_993_210, 21_487_741_500),
            "ORC": (18_883_209_042, 19_272_348_254),
            "IPC": (13_677_452_416, 14_062_612_040),
        })

    def test_signed_membership_preserves_the_scored_drop_before_its_exception(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "signed-membership"
        self.check_transition(root / "ordered-witness-index", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (15_051_591_786, 15_451_635_539),
            "Vortex": (21_299_601_993, 21_814_639_580),
            "ORC": (19_137_143_499, 19_521_655_216),
            "IPC": (13_723_303_507, 14_107_851_245),
        })

    def test_ordered_witness_index_replays_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "ordered-witness-index"
        self.check_transition(root / "shared-match-ranges", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (14_774_039_211, 15_167_199_708),
            "Vortex": (20_947_369_039, 21_454_843_081),
            "ORC": (18_994_547_128, 19_376_814_746),
            "IPC": (13_644_524_626, 14_023_684_381),
        })

    def test_shared_match_ranges_replay_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "shared-match-ranges"
        self.check_transition(root / "matched-arithmetic", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (15_834_497_092, 16_236_823_161),
            "Vortex": (22_056_958_280, 22_575_237_708),
            "ORC": (20_039_308_329, 20_430_942_622),
            "IPC": (14_833_318_299, 15_222_879_628),
        })

    def test_matched_arithmetic_replays_the_retained_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "matched-arithmetic"
        self.check_transition(root / "oriented-witnesses", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (16_286_721_748, 16_676_711_666),
            "Vortex": (23_002_066_337, 23_505_403_624),
            "ORC": (20_218_957_577, 20_597_236_701),
            "IPC": (15_278_281_579, 15_656_182_705),
        })

    def test_oriented_witnesses_retain_all_four_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "oriented-witnesses"
        self.check_transition(root / "held-owners", folder, 110, 0)
        self.check_four_inputs(folder, "retain", {
            "ShardLoom": (17_552_100_709, 17_942_029_584),
            "Vortex": (23_089_546_126, 23_597_784_749),
            "ORC": (23_841_660_461, 24_226_392_913),
            "IPC": (16_533_214_122, 16_911_218_449),
        })

    def test_predicate_domains_only_reports_completed_inputs(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "predicate-domains"
        self.check_transition(root / "held-owners", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (20_673_146_838, 21_093_722_378),
            "Vortex": (29_304_736_416, 29_868_752_919),
            "ORC": (28_426_483_585, 28_864_105_418),
        })
        self.assertNotIn("ipc", json.loads((folder / "environment.json").read_text()))
        self.assertNotIn("IPC_engine_ns", (folder / "cases.csv").read_text().splitlines()[0])

    def test_packed_bindings_full_coverage_preserves_the_workflow_drop(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "packed-bindings"
        self.check_transition(root / "held-owners", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (19_504_208_754, 19_909_952_043),
            "Vortex": (27_906_909_953, 28_425_619_580),
            "ORC": (26_342_836_502, 26_746_966_755),
            "IPC": (18_788_872_290, 19_187_716_501),
        })

    def test_selected_text_keeps_the_direct_timeout_and_the_full_parquet_decision(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "selected-text"
        self.check_transition(root / "held-owners", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (19_764_907_912, 20_175_788_292),
            "ORC": (26_144_925_251, 26_537_600_703),
            "IPC": (18_537_869_539, 18_933_247_168),
        })
        with (folder / "cases.csv").open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        failed, = [r for r in rows if r["Vortex_status"] not in ("pass", "semantics")]
        self.assertEqual((failed["case"], failed["Vortex_status"]), ("q21", "timeout"))
        self.assertFalse(failed["Vortex_engine_ns"] or failed["Vortex_sql_to_arrow_ns"])
        table = (folder / "timings.md").read_text()
        self.assertIn("111 calls | Parquet | ORC | Arrow IPC |", table)
        self.assertIn("**Incomplete Direct Vortex.**", table)

    def test_connected_products_cover_all_four_inputs_and_preserve_the_parquet_drop(self):
        root = ROOT / "docs" / "benchmarks" / "overall-workload-2026-12-22"
        folder = root / "connected-products"
        self.check_transition(root / "held-owners", folder, 110, 0)
        self.check_four_inputs(folder, "drop", {
            "ShardLoom": (18_854_190_999, 19_250_940_253),
            "Vortex": (28_466_313_087, 28_972_835_619),
            "ORC": (24_979_952_413, 25_364_458_918),
            "IPC": (17_552_848_331, 17_932_076_870),
        })

    def check_four_inputs(self, folder, verdict, expected):
        env = json.loads((folder / "environment.json").read_text())
        if verdict is None:
            self.assertNotIn("decision", env)
            self.assertNotIn("comparable_110", env)
        else:
            self.assertEqual(env["decision"]["decision"], verdict)
        with (folder / "cases.csv").open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        self.assertEqual(len(rows), 111)
        for prefix, totals in expected.items():
            if prefix == "ShardLoom":
                cast = (env["observation"]["verified_cast"] if verdict is None
                        else env["decision"]["candidate_cast"])
            else:
                run = env[prefix.lower()]
                self.assertEqual(run["comparison"]["protocol"], score.protocol_for(prefix.lower()))
                for k in ("source", "tree", "package", "library_sha256", "cli_sha256"):
                    self.assertEqual(run["build"][k], env["engines"]["ShardLoom"]["build"][k])
                cast = run["verified_cast"]
            passed = [r for r in rows if r[prefix + "_status"] == "pass"]
            self.assertEqual(len(passed), 110)
            special, = [r for r in rows if r[prefix + "_status"] == "semantics"]
            self.assertEqual((special["case"], special[prefix + "_detail"]),
                             ("monthly_like", "verified truncating cast"))
            for k, total in zip(("engine_ns", "sql_to_arrow_ns"), totals, strict=True):
                self.assertEqual(sum(int(r[prefix + "_" + k]) for r in passed) + cast[k], total)
        table = (folder / "timings.md").read_text()
        if len(expected) == 4:
            self.assertIn("111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |", table)
            self.assertNotIn("**Incomplete", table)

    def check_transition(self, root, repaired, required, gained, *, immediate=True):
        parent = json.loads((root / "environment.json").read_text())
        evidence = json.loads((repaired / "environment.json").read_text())
        self.assertTrue(boundary.same_measurement(evidence["comparison"], parent["comparison"]))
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
                dict(status=c["ShardLoom_status"], detail=c["ShardLoom_detail"],
                     sql_to_arrow_ns=int(c["ShardLoom_sql_to_arrow_ns"] or 0))
                for c in rows
            })

        # Compare the exact parent population before crediting restored coverage.
        verdict = score.decision(native_run(original), native_run(current))
        if immediate:
            self.assertEqual(json.loads(json.dumps(verdict)), evidence.get("comparable_110", evidence["decision"]))
            if "comparable_110" in evidence:
                full = evidence["decision"]
                actual = report.full_decision(dict(native_run(original), verified_cast=full["parent_cast"]),
                                              dict(native_run(current), verified_cast=full["candidate_cast"]))
                self.assertEqual(actual, full)
                self.assertIn(report.line("SQL through Arrow", (full["parent_ns"], full["candidate_ns"],
                                                              full["delta_ns"])), (repaired / "timings.md").read_text())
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
            if e == "ShardLoom" and "comparable_110" in evidence:
                cohort = [dict(c, budget_mib=int(c["budget_mib"])) for c in common]
                self.assertIn("\n".join(report.query_breakdown(cohort, run)), displayed)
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

    def test_scale_reference_distinguishes_empty_sums_from_zero(self):
        try:
            import numpy as np
            from query_surface.overall_workload.tpch import scaled_sum
        except ImportError as error:
            raise unittest.SkipTest("optional scale fixture dependencies are absent") from error

        for divisor in (700, 10_000):
            self.assertIsNone(scaled_sum(np.array([], dtype=np.int64), divisor))
            self.assertEqual(scaled_sum(np.array([1, -1]), divisor), 0.0)
            self.assertEqual(scaled_sum(np.array([divisor, 2 * divisor]), divisor), 3.0)
        self.assertIsNone(answers.compare([[None]], answers.encode(["sum"], [[None]]), True))
        self.assertIsNotNone(answers.compare([[0.0]], answers.encode(["sum"], [[None]]), True))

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
