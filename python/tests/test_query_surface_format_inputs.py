# SPDX-License-Identifier: Apache-2.0
"""Independent, additive controls for the four-input comparison."""
from __future__ import annotations

from collections import Counter
from copy import deepcopy
import os
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "benchmarks/traditional_analytics"), str(ROOT / "scripts")]

from query_surface.adapters import AdapterGap, execute, source_format
from query_surface.datasets import DatasetSpec, RowGenerator, SCHEMAS
from query_surface.format_inputs import FORMATS, check_source, csv_declaration, suffix, write_input
from query_surface.format_plan import jobs, slots
from query_surface.format_run import observe, verify_controls
from query_surface.polars_adapter import declaration
from query_surface.semantics import ResultContract, ResultMismatch, TypedResult, compare
from query_surface.specification import Relation, SURFACES
from query_surface.worker import readback


class FormatPolicyTests(unittest.TestCase):
    def test_manifest_keeps_only_the_159_native_slots(self):
        recipe, _, schedule = slots()
        answers = {seq: {"key": seq} for seq, _, _ in schedule}
        tasks = list(jobs(Path("/unused"), recipe, schedule, answers, {}))
        self.assertEqual(len({name for name, _, _ in tasks}), 636)
        self.assertEqual(Counter(e[0] for _, e, _ in tasks), {k: 159 for k in FORMATS})
        for kind in FORMATS:
            subset = [(e, job) for _, e, job in tasks if e[0] == kind]
            self.assertEqual([e[1:] for e, _ in subset], schedule)
            for (_, seq, _, label), job in subset:
                self.assertIs(job["expected"], answers[seq])
                self.assertIs(job["case"], recipe["queries"][label])
                self.assertEqual(job["engine"], "native")
                self.assertEqual("source_schemas" in job, kind == "csv")
                for name, (source,) in job["sources"].items():
                    self.assertEqual(source_format(source), job["input_format"])
                    if kind == "csv":
                        self.assertEqual(list(job["source_schemas"][name]),
                                         [n for n, _ in SCHEMAS[name]])

    def test_only_format_preserves_the_exact_order_and_declarations(self):
        recipe, _, schedule = slots()
        answers = {seq: {"key": seq} for seq, _, _ in schedule}
        args = (Path("/unused"), recipe, schedule, answers, {})
        complete = list(jobs(*args))
        for kind in FORMATS:
            selected = list(jobs(*args, only_format=kind))
            self.assertEqual(selected, [job for job in complete if job[1][0] == kind])
            self.assertEqual(len(selected), 159)
        for invalid in ("", "vortex", "prepared", "parquet", "polars", "csv,orc"):
            with self.assertRaisesRegex(ValueError, "unknown comparison input"):
                list(jobs(*args, only_format=invalid))

    def test_all_control_results_must_be_present_at_the_same_build(self):
        recipe, cases, _ = slots()
        checks = [[kind, label, surface, case.identity, 0]
                  for kind in FORMATS for label, case in cases.items()
                  for surface in (SURFACES if label == "integer_expression_order"
                                  else [recipe["queries"][label]["surface"]])]
        record = dict(status="passed", scored=False, runtime={"version": 1}, checks=checks)
        verify_controls(record, record["runtime"], recipe, cases)
        for kind in FORMATS:
            subset = dict(record, checks=[row for row in checks if row[0] == kind])
            verify_controls(subset, record["runtime"], recipe, cases, only_format=kind)
            with self.assertRaises(ValueError):
                verify_controls(subset, record["runtime"], recipe, cases)
            with self.assertRaises(ValueError):
                verify_controls(record, record["runtime"], recipe, cases, only_format=kind)
            with self.assertRaises(ValueError):
                verify_controls(dict(subset, checks=subset["checks"][1:]),
                                record["runtime"], recipe, cases, only_format=kind)
        for change in (dict(runtime={}), dict(scored=True), dict(checks=checks[1:]),
                       dict(checks=checks[1:] + [checks[1]])):
            with self.assertRaises(ValueError):
                verify_controls({**record, **change}, record["runtime"], recipe, cases)

    def test_new_formats_cannot_be_counted_as_polars_or_silent_preparation(self):
        fields = dict(fallback_attempted="false", external_engine_invoked=False)
        for kind in FORMATS:
            path = Path("sample" + suffix(kind))
            with self.assertRaises(AdapterGap):
                declaration(Relation.scan("fact"), {"fact": [path]}, None)
            if kind != "direct-vortex":
                fields["native_source_demand_formats"] = kind
                for value in (None, "1", "-1", False):
                    with self.assertRaises(ValueError):
                        check_source(dict(fields, native_source_demand_prepared_input_bytes_written=value), kind)
                check_source(dict(fields, native_source_demand_prepared_input_bytes_written="0"), kind)
            with self.assertRaises(ValueError):
                check_source(dict(fields, native_source_demand_formats="parquet",
                                  native_source_demand_prepared_input_bytes_written="0"), kind)
            fields.pop("native_source_demand_formats", None)
            with self.assertRaises(ValueError):
                check_source(dict(fields, inner_fallback_attempted=True,
                                  native_source_demand_prepared_input_bytes_written="0"), kind)
        with self.assertRaises(AdapterGap):
            source_format("input.unknown")
        self.assertEqual(csv_declaration("fact")["items"], "list<int64>")
        self.assertEqual(csv_declaration("fact")["amount"], "decimal128(18,2)")

    def test_started_observation_cannot_be_relaunched(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as dirname:
            root = Path(dirname).resolve()
            (root / "packets").mkdir()
            with patch("query_surface.format_run.paths"), patch.dict(os.environ), \
                    self.assertRaisesRegex(ValueError, "already"):
                observe(root, root / "other")


class FormatReadbackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if __package__:
            from .test_native_expression_binding import _load_native
        else:
            from test_native_expression_binding import _load_native
        cls.native = _load_native()
        try:
            import pyarrow as pa
        except ImportError as error:
            raise unittest.SkipTest("optional PyArrow fixture dependency is absent") from error
        cls.pa = pa

    def check_input(self, kind):
        from shardloom._result_schema import _arrow_type

        pa = self.pa
        spec = DatasetSpec(fact_rows=127, entity_rows=23, product_rows=7, relationship_rows=53, calendar_rows=11)
        schema = pa.schema([pa.field(n, _arrow_type(t, pa), t.nullable) for n, t in SCHEMAS["fact"]])
        rows = list(RowGenerator(spec, "fact").rows())
        rows[0].update(amount=None, unicode_text='comma,"\n東京', optional_text="",
                       event_time=-1, entropy_value=2**64 - 1, items=[None, -1, 0])
        rows[1].update(event_time=-1_200_000, optional_text="null", items=[], detail=None)
        rows[2].update(event_time=700_001, optional_text=None, items=None)
        scan = Relation.scan("fact")
        names = ("row_id", "amount", "items", "event_time", "unicode_text", "optional_text")
        query = scan.project(*((n, scan.col(n)) for n in names)).take(7)
        with tempfile.TemporaryDirectory() as dirname:
            path = Path(dirname)
            src = path / "initial.arrow"
            dst = path / ("source" + suffix(kind))
            def ipc(file, data):
                with pa.ipc.new_file(str(file), schema) as writer:
                    writer.write_table(pa.Table.from_pylist(data, schema=schema), max_chunksize=17)
            ipc(src, rows)
            write_input(src, dst, kind, self.native, 512 << 20, 2)
            with self.assertRaises(FileExistsError):
                write_input(src, dst, kind, self.native, 512 << 20, 2)
            job = dict(native_path=str(dst), source_paths=[str(src)], table="fact", comparison_input=kind,
                       memory_bytes=512 << 20, parallelism=2)
            out = readback(job, self.native)
            self.assertEqual(out["checked_rows"], len(rows))
            check_source(out["native_report"], kind)
            different = deepcopy(rows)
            different[-1]["unique_text"] += " changed"
            bad = path / "altered.arrow"
            ipc(bad, different)
            with self.assertRaisesRegex(ResultMismatch, "unique_text"):
                readback(dict(job, source_paths=[str(bad)]), self.native)
            original = pa.Table.from_pylist(rows[:7], schema=schema).select(names)
            # Public rows use integer microseconds for timestamp_micros and
            # signed epoch days for date32.
            index = names.index("event_time")
            original = original.set_column(index, "event_time", original["event_time"].cast(pa.int64()))
            wanted = TypedResult(query.schema, original.to_pylist())
            binary = os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")
            if not binary:
                import shardloom as sl
                client = sl.ShardLoomClient()
                try:
                    binary = client.binary_command()[0]
                finally:
                    client.close()
            for surface in SURFACES:
                with self.subTest(kind=kind, surface=surface):
                    actual, report = execute(
                        query, {"fact": [dst]}, surface, native=self.native, binary=binary,
                        memory_bytes=512 << 20, parallelism=2, time_public_request_only=True,
                        source_schemas={"fact": csv_declaration("fact")} if kind == "csv" else None,
                    )
                    compare(wanted, actual, ResultContract(query.schema, ordered=True))
                    check_source(report["fields"], kind)
            self.assertFalse((path / ".shardloom").exists())
            if os.name == "posix" and os.environ.get("SHARDLOOM_NATIVE_TEST_LIBRARY"):
                self.check_archive(path, kind, dst, binary, len(rows))

    def check_archive(self, path, kind, dst, binary, count):
        """Run the real fresh worker on a distinct fixture, then corrupt its archived clocks."""
        import gzip
        import json
        from unittest.mock import Mock

        from query_surface.format_replay import replay_one
        from query_surface.format_run import capture, validate_outcome
        from query_surface.semantics import result_record

        recipe, cases, _ = slots()
        label = "global_count_star"
        case = cases[label]
        wanted = result_record(TypedResult(case.contract.schema, [{"rows": count}]))
        library = str(Path(self.native.__file__).resolve())
        runtime = {"library": {"path": library}, "binary": {"path": str(binary)}}
        fixture = [item for item in jobs(path, recipe, [(1, "fixture", label)], {1: wanted}, runtime)
                   if item[1][0] == kind]
        (stem, entry, job), = fixture
        job["sources"] = {"fact": [str(dst)]}
        (path / "packets").mkdir()
        observed, receipt, _ = capture(path, stem, entry, job, "fixture", Mock())
        self.assertEqual(observed["status"], "passed", str(observed.get("detail"))[:500])
        validate_outcome(job, kind, case, observed)
        worker = ROOT / "benchmarks/traditional_analytics/query_surface/expanded_worker.py"
        args = path, stem, entry, job, "fixture", sys.executable, worker
        self.assertEqual(replay_one(*args), (observed, receipt))
        observed["observation"]["clocks"]["collect_call_seconds"] = 0
        with self.assertRaisesRegex(ValueError, "timing"):
            validate_outcome(job, kind, case, observed)
        archive = path / "packets" / (stem + ".json.gz")
        packet = json.loads(gzip.decompress(archive.read_bytes()))
        packet["files"]["one.stdout.json"]["utf8"] += " "
        archive.write_bytes(gzip.compress(json.dumps(packet).encode()))
        with self.assertRaisesRegex(ValueError, "member"):
            replay_one(*args)

    def test_direct_csv(self):
        self.check_input("csv")

    def test_direct_orc(self):
        self.check_input("orc")

    def test_direct_avro(self):
        try:
            import fastavro
            import cramjam
        except ImportError as error:
            raise unittest.SkipTest("optional Snappy OCF fixture dependencies are absent") from error
        self.check_input("avro")

    def test_direct_vortex_from_parquet_checks_late_rows_and_types(self):
        self.check_parquet_generation("direct-vortex")

    def test_columnar_controls_from_parquet_check_late_rows_and_types(self):
        for kind in ("orc", "arrow-ipc"):
            with self.subTest(kind=kind):
                self.check_parquet_generation(kind)

    def check_parquet_generation(self, kind):
        from datetime import date
        from decimal import Decimal
        import pyarrow.parquet as pq

        pa = self.pa
        schema = pa.schema([pa.field("id", pa.int64(), False), pa.field("label", pa.string()),
                            pa.field("price", pa.decimal128(15, 2), False), pa.field("day", pa.date32(), False)])
        table = pa.Table.from_arrays([
            range(1003), ["", "東京", None] * 334 + ["last"],
            [Decimal("-123.45")] * 1003, [date(2024, 2, 29)] * 1003,
        ], schema=schema)
        with tempfile.TemporaryDirectory() as folder:
            src, dst = Path(folder) / "fact.parquet", Path(folder) / ("fact" + suffix(kind))
            pq.write_table(table, src, row_group_size=96)
            job = dict(memory_bytes=256 << 20, parallelism=2, comparison_input=kind,
                       source_paths=[str(src)], native_path=str(dst))
            write_input(src, dst, kind, self.native, job["memory_bytes"], 2)
            with self.assertRaises(FileExistsError):
                write_input(src, dst, kind, self.native, job["memory_bytes"], 2)
            proof = readback(job, self.native)
            self.assertEqual(proof["checked_rows"], len(table))
            self.assertIn("Parquet", proof["method"])
            check_source(proof["native_report"], kind)
            corrupted = table.set_column(0, schema.field("id"), pa.array([*range(1002), 12]))
            pq.write_table(corrupted, src)
            with self.assertRaisesRegex(ResultMismatch, "changed id"):
                readback(job, self.native)
            pq.write_table(table.rename_columns(["different", "label", "price", "day"]), src)
            with self.assertRaisesRegex(ResultMismatch, "schema"):
                readback(job, self.native)

    def test_direct_vortex(self):
        self.check_input("direct-vortex")
