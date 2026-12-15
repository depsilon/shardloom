# SPDX-License-Identifier: Apache-2.0
"""Completed values and actual optimization work through five public surfaces."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks/traditional_analytics"))
sys.path.insert(0, str(ROOT / "scripts"))
if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native

from query_surface.activation_cases import SCHEMAS, declarations, tables
from query_surface.adapters import execute
from query_surface.semantics import compare
from query_surface.specification import SURFACES


def evidence(fields, suffix):
    for prefix in ("local_primitive_native_io", "local_count_native_io"):
        key = prefix + "_" + suffix + "_json"
        if key in fields:
            return json.loads(fields[key])
    raise AssertionError(f"missing completed native evidence: {suffix}")


def write_sources(native, root, extension, *, sparse_join_keys=False, hidden_text=False):
    import pyarrow as pa
    import pyarrow.parquet as parquet
    from shardloom._result_schema import _arrow_type

    result = {}
    session = native.Session(native.ExecutionResources(64 << 20, 1))
    try:
        for name, rows in tables().items():
            if sparse_join_keys and name in {"probe", "build"}:
                # Preserve equality, NULLs and every output ID while excluding
                # dense integer addressing from the Bloom-filter activation proof.
                rows = [dict(row, key=None if row["key"] is None else row["key"] * 17)
                        for row in rows]
            schema = pa.schema([pa.field(field, _arrow_type(dtype, pa), dtype.nullable)
                                for field, dtype in SCHEMAS[name]])
            table = pa.Table.from_pylist(rows, schema=schema)
            if hidden_text and name in {"s", "t"}:
                table = table.append_column("payload", pa.array([f"{name}-é-{row['id']}" for row in rows]))
            path = root / f"{name}.{extension}"
            if extension == "parquet":
                parquet.write_table(table, path, row_group_size=257, use_dictionary=True)
            elif extension == "arrow":
                with pa.OSFile(str(path), "wb") as stream, pa.ipc.new_file(stream, schema) as writer:
                    writer.write_table(table, max_chunksize=257)
            else:
                source = session.from_arrow(table)
                session.plan(native.Relation.scan("memory://fixture"),
                    sources=[("memory://fixture", source)]).write(path, "write_vortex")
                del source
            result[name] = (path,)
    finally:
        session.close()
    return result


class NativeOptimizationActivationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()

    def check_work(self, fields, requirement, extension, case_id=""):
        self.assertEqual(fields["fallback_attempted"], "false")
        self.assertEqual(fields["external_engine_invoked"], "false")
        if requirement.startswith("count_"):
            work = evidence(fields, "count_partial_work")
            if requirement == "count_partial":
                self.assertGreater(work["admitted_batches"], 0)
                self.assertEqual(work["input_rows"], 4096)
                self.assertLess(work["reduced_groups"], work["input_rows"])
            elif requirement == "count_unique":
                self.assertGreater(work["considered_batches"], 0)
                self.assertGreater(work["declined_unique_batches"], 0)
                self.assertEqual(work["admitted_batches"], 0)
            else:
                self.assertEqual(work["considered_batches"], 0)
                self.assertEqual(work["admitted_batches"], 0)
        if requirement.startswith(("filter_", "dense_")):
            work = evidence(fields, "join_work")
            runtime_filter, skew = work["runtime_filter"], work["skew"]
            self.assertEqual(runtime_filter["considered"], 1)
            if requirement == "filter_small":
                self.assertEqual(runtime_filter["admitted"], 0)
                self.assertEqual(runtime_filter["declined_small"], 1)
                self.assertEqual(skew["admitted_groups"], 0)
            else:
                self.assertEqual(runtime_filter["admitted"], 1)
                self.assertEqual(runtime_filter["build_keys"], 128)
                if requirement == "dense_and_skew":
                    # Every distinct key already identifies its ordered entry.
                    # Bounds need no Bloom bits or hashed index probes.
                    self.assertEqual(runtime_filter["retained_bytes"], 0)
                    self.assertEqual(runtime_filter["probe_rows"], 0)
                    self.assertEqual(runtime_filter["rejected_rows"], 0)
                elif case_id.endswith(("_inner", "_right", "_semi")):
                    # Inner/right/semi joins push build-side min/max + Bloom
                    # filters into the probe scan, pruning non-matching probe
                    # rows before post-key-validation join probing.
                    self.assertGreaterEqual(runtime_filter["probe_rows"], 2)
                    self.assertLessEqual(runtime_filter["probe_rows"], 10)
                    if extension == "vortex":
                        delivered = [
                            row["delivered_rows"]
                            for row in evidence(fields, "file_scans")["contracts"]
                        ]
                        self.assertEqual(sorted(delivered), [2, 198])
                else:
                    self.assertEqual(runtime_filter["probe_rows"], 514)
                    self.assertGreater(runtime_filter["rejected_rows"], 450)
                self.assertEqual(runtime_filter["index_lookups_avoided"], runtime_filter["rejected_rows"])
                if requirement in {"filter_and_skew", "dense_and_skew"}:
                    self.assertEqual(skew["admitted_groups"], 1)
                    self.assertEqual(skew["admitted_rows"], 70)
                    self.assertEqual(skew["range_visits"], 1)
                    self.assertEqual(skew["rows_visited"], 70)
                else:
                    self.assertEqual(skew["range_visits"], 0)
        if requirement == "cyclic":
            work = evidence(fields, "join_work")["cyclic"]
            self.assertEqual(work["executions"], 1)
            self.assertEqual(work["outer_rows"], 132)
            self.assertEqual(work["witness_exits"], 44)
            self.assertGreater(work["last_probes"], 0)
        elif requirement == "cyclic_excluded":
            self.assertEqual(evidence(fields, "join_work")["cyclic"]["executions"], 0)
        scans = evidence(fields, "file_scans")
        if extension != "vortex":
            self.assertEqual(scans["sources"], [])
            return
        self.assertGreater(len(scans["sources"]), 0)
        for source in scans["sources"]:
            self.assertEqual(len(source["generation_fingerprint"]), 64)
            self.assertEqual(source["segment_reuse"]["cross_call_hits"], 0)
        if requirement == "narrow_scan":
            contracts = scans["contracts"]
            projected = set().union(*(set(row["projected_columns"] or []) for row in contracts))
            predicates = set().union(*(set(row["pushed_predicate_columns"] or []) for row in contracts))
            self.assertEqual(projected | predicates, {"id", "key"})
            self.assertNotIn("payload", projected)
            self.assertGreater(sum(row["completed_read_bytes"] for row in scans["sources"]), 0)
        elif requirement in {"metadata_count", "pruned_count"}:
            self.assertEqual(sum(row["provider_scan_invocations"] for row in scans["contracts"]), 0)
            self.assertEqual(sum(row["completed_read_bytes"] for row in scans["sources"]), 0)
            self.assertEqual(sum(row["segment_requests"] for row in scans["sources"]), 0)
            if requirement == "pruned_count":
                self.assertEqual(sum(row["whole_file_exclusions"] for row in scans["contracts"]), 1)

    def test_complete_values_and_actual_activation_across_all_surfaces_and_formats(self):
        from shardloom import ShardLoomClient

        cli = ShardLoomClient(binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
                             transport="subprocess", use_persistent_worker=False)
        try:
            binary = cli.binary_command()[0]
        finally:
            cli.close()
        cases = declarations()
        self.assertEqual(len(cases), 17)
        self.assertEqual(len({item.id for item, _, _ in cases}), len(cases))
        with tempfile.TemporaryDirectory(prefix="shardloom-optimization-activation-") as directory:
            modes = [(extension, sparse) for extension in ("vortex", "parquet", "arrow")
                     for sparse in (True, False)]
            for extension, sparse in modes:
                root = Path(directory) / f"{extension}-{'sparse' if sparse else 'dense'}"
                root.mkdir()
                sources = write_sources(self.native, root, extension, sparse_join_keys=sparse)
                for item, expected, requirement in cases:
                    if not sparse:
                        if requirement != "filter_and_skew":
                            continue
                        requirement = "dense_and_skew"
                    for surface in SURFACES:
                        with self.subTest(format=extension, case=item.id, surface=surface, sparse=sparse):
                            kwargs = dict(native=self.native, binary=binary,
                                          memory_bytes=128 << 20, parallelism=2)
                            if surface == "cli_sql":
                                actual, report = execute(item.relation, sources, surface, **kwargs)
                            else:
                                with patch.object(subprocess, "Popen", side_effect=AssertionError("external execution")):
                                    actual, report = execute(item.relation, sources, surface, **kwargs)
                            compare(expected, actual, item.contract)
                            self.assertTrue(report["complete_consumption"])
                            self.check_work(report["fields"], requirement, extension, item.id)
                            if (requirement, extension) == ("cyclic", "vortex"):
                                work = evidence(report["fields"], "join_work")["cyclic"]
                                # Hidden integer IDs are infallible. No surface
                                # should have to gather them for validation.
                                self.assertEqual(work["middle_payload_rows_validated"], 0)
                                self.assertEqual(work["last_payload_rows_validated"], 0)
                                self.assertEqual(work["payload_cells_validated"], 0)

    def test_cyclic_join_still_checks_hidden_text_on_both_inputs(self):
        item, expected, requirement = next(case for case in declarations() if case[2] == "cyclic")
        with tempfile.TemporaryDirectory() as directory:
            sources = write_sources(self.native, Path(directory), "vortex", hidden_text=True)
            with patch.object(subprocess, "Popen", side_effect=AssertionError("external execution")):
                actual, report = execute(item.relation, sources, "dataframe", native=self.native,
                                         binary=None, memory_bytes=128 << 20, parallelism=2)
            compare(expected, actual, item.contract)
            self.assertTrue(report["complete_consumption"])
            self.check_work(report["fields"], requirement, "vortex", item.id)
            work = evidence(report["fields"], "join_work")["cyclic"]
            self.assertEqual(work["middle_payload_rows_validated"], 104)
            self.assertEqual(work["last_payload_rows_validated"], 88)
            self.assertEqual(work["payload_cells_validated"], 192)


if __name__ == "__main__":
    unittest.main()
