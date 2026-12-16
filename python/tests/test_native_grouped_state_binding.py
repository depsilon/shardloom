# SPDX-License-Identifier: Apache-2.0
"""Complete grouped results span independent typed-state page boundaries."""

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
    from . import test_native_join_demand_binding as fixture
else:
    import test_native_join_demand_binding as fixture

from query_surface.adapters import execute
from query_surface.corpus import case, measure
from query_surface.datasets import DatasetSpec
from query_surface.reference import expected
from query_surface.semantics import compare
from query_surface.specification import Order, Relation, SURFACES


GROUP_COUNTS = (1, 16, 512, 513, 1024, 1025, 4097)


def grouped_cases(groups):
    cases = []
    fact = Relation.scan("fact")

    def add(name, column, *, filtered=False, extrema_only=False, count_only=False):
        source = fact.where(fact.col("metric").binary("gt", 0.5)) if filtered else fact
        # Exactly the declared group population on unfiltered nonempty input,
        # independent of the generator's random/skewed key cardinalities.
        projected = source.project(
            ("g", source.col("row_id").binary("mod", groups)),
            ("renamed_value", source.col(column)),
        )
        functions = (("max", "high"), ("min", "low"), ("count", "present")) if extrema_only else (
            ("sum", "total"), ("avg", "mean"), ("min", "low"), ("max", "high"), ("count", "present"))
        measures = [measure(projected, "count", alias="rows")] if count_only else [
            measure(projected, function, "renamed_value", alias) for function, alias in functions]
        plan = projected.aggregate(("g",), measures).order(Order("g"))
        cases.append(case(f"grouped_state_g{groups}_{name}", "grouped_aggregation", plan, ordered=True))

    if groups in (1, 16):
        for column in ("small_value", "signed_value", "unsigned_value", "metric", "optional_value", "all_null"):
            add("mixed_" + column, column)
        add("filtered_optional", "optional_value", filtered=True)
        add("renamed_reverse_extrema", "signed_value", extrema_only=True)
    elif groups == 4097:
        add("mixed_optional_value", "optional_value")
        add("mixed_unsigned_value", "unsigned_value")
        # Unmodified source columns can enter a different file admission
        # decision than row_id % groups. Exercise both on the same files.
        for keys in (("group_key",), ("group_key", "category")):
            grouped = fact.aggregate(keys, [measure(fact, "sum", "signed_value", "total")])
            ordering = [Order(name, True, "first") for name in ("total", *keys)]
            plan = grouped.order(*ordering).take(31, 3)
            cases.append(case(f"grouped_direct_{len(keys)}", "grouped_aggregation", plan, ordered=True))
    else:
        add("mixed_signed_value", "signed_value")
        add("mixed_metric", "metric")
        add("count_rows", "signed_value", count_only=True)
    return cases


class NativeGroupedStateTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = fixture._load_native()
        import pyarrow as pa
        cls.pa = pa
        from shardloom import ShardLoomClient
        cli = ShardLoomClient(binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
                             transport="subprocess", use_persistent_worker=False)
        try:
            cls.binary = cli.binary_command()[0]
        finally:
            cli.close()

    def write_sources(self, root, spec, tables, extension):
        return fixture.NativeJoinDemandTests.write_sources(self, root, spec, tables,
                                                           extension, group_rows=2048)

    def checked(self, wanted, actual, contract, report, *, label, extension, surface):
        compare(wanted, actual, contract)
        self.assertTrue(report["complete_consumption"])
        self.assertEqual(report["surface"], surface)
        fields = report["fields"]
        self.assertEqual(fields["fallback_attempted"], "false")
        self.assertEqual(fields["external_engine_invoked"], "false")
        if extension == "vortex" and label.startswith("grouped_direct_"):
            self.assertIsNone(fields.get("local_primitive_group_state_mode"))
            scan, = json.loads(fields["local_primitive_native_io_file_scans_json"])["contracts"]
            self.assertEqual(scan["route"], "projection")
            self.assertEqual(scan["provider_scan_invocations"], 1)
            self.assertEqual(scan["delivered_rows"], scan["source_rows"])
            required = {"group_key", "signed_value"}
            if label.endswith("_2"):
                required.add("category")
            self.assertCountEqual(scan["projected_columns"], required)
            self.assertCountEqual(scan["output_columns"], required)
        if extension == "parquet":
            self.assertGreater(int(fields["native_source_demand_sources"]), 0)
            self.assertEqual(fields["native_source_demand_prepared_input_bytes_written"], "0")
            self.assertEqual(fields["native_input_end_observed"], "true")
            self.assertEqual(fields["native_input_output_ownership_detached"], "true")

    def check_query(self, item, wanted, sources, extension, surface):
        kwargs = dict(native=self.native, binary=self.binary, memory_bytes=256 << 20, parallelism=2)
        if surface == "cli_sql":
            actual, report = execute(item.relation, sources, surface, **kwargs)
        else:
            with patch.object(subprocess, "Popen", side_effect=AssertionError("external execution")):
                actual, report = execute(item.relation, sources, surface, **kwargs)
        self.checked(wanted, actual, item.contract, report,
                     label=item.id, extension=extension, surface=surface)
        return report["fields"]

    def test_nullable_group_counts_merge_before_ranking_on_all_surfaces(self):
        spec = DatasetSpec(seed=0x12_15_73, fact_rows=16_405,
                           entity_rows=11, product_rows=7, relationship_rows=13,
                           calendar_rows=5, profile="null_heavy")
        fact = Relation.scan("fact")
        source = fact.project(("high_key", fact.col("high_key")), ("value", fact.col("optional_value")))
        grouped = source.aggregate(("high_key",), [measure(source, "count", "value", "n")])
        population = expected(case("nullable_population", "grouped_aggregation", grouped), spec)
        groups = len(population.rows)
        self.assertGreater(groups, 8192)
        ranked = grouped.order(Order("n", True), Order("high_key", True)).take(31)
        item = case("nullable_ranked", "grouped_aggregation", ranked, ordered=True)
        wanted = expected(item, spec)
        self.assertEqual(len(wanted.rows), 31)
        with tempfile.TemporaryDirectory(prefix="shardloom-grouped-count-") as directory:
            root = Path(directory)
            for extension in ("parquet", "arrow", "vortex"):
                sources = self.write_sources(root, spec, {"fact"}, extension)
                for surface in SURFACES:
                    with self.subTest(format=extension, surface=surface):
                        fields = self.check_query(item, wanted, sources, extension, surface)
                        # Every group is complete, but only the bounded output reaches Sort.
                        if extension == "vortex":
                            proof = fields["local_primitive_native_io_pushdown_proof_basis"]
                            work = dict(pair.split("=", 1) for pair in proof.replace(";", " ").split() if "=" in pair)
                            prefix = "streaming_ordering_"
                        else:
                            work = fields
                            prefix = "native_input_ordering_"
                        self.assertEqual(int(work[prefix + "prefix_rows_validated"]), len(wanted.rows))
                        self.assertEqual(int(work[prefix + "rows_detached"]), len(wanted.rows))
                        if extension == "parquet":
                            self.assertGreaterEqual(int(fields["native_input_parquet_persistent_aggregate_states"]), 2)
                            self.assertGreater(int(fields["native_input_parquet_aggregate_partial_groups_emitted"]), groups)
                            self.assertGreater(int(fields["native_input_parquet_aggregate_partial_groups_merged"]), 0)
                            self.assertEqual(int(fields["native_input_parquet_aggregate_final_groups"]), groups)
            self.assertFalse((root / ".shardloom").exists())

    def test_grouped_state_page_boundaries_and_compositions_match_all_surfaces(self):
        count = 0
        with tempfile.TemporaryDirectory(prefix="shardloom-grouped-state-") as directory:
            root = Path(directory)
            for groups in GROUP_COUNTS:
                spec = DatasetSpec(seed=0x31_2026_C7, fact_rows=groups * 3 + 11,
                                   entity_rows=11, product_rows=7, relationship_rows=13,
                                   calendar_rows=5, profile="null_heavy")
                cases = grouped_cases(groups)
                self.assertEqual(len(cases), 8 if groups in (1, 16) else 4 if groups == 4097 else 3)
                self.assertEqual(len({item.id for item in cases}), len(cases))
                references = {item.id: expected(item, spec) for item in cases}
                for item in cases:
                    if item.id.startswith("grouped_direct_"):
                        self.assertGreater(len(references[item.id].rows), 0)
                    elif "filtered" not in item.id:
                        self.assertEqual(len(references[item.id].rows), groups)
                for extension in ("parquet", "arrow", "vortex"):
                    format_root = root / f"{groups}-{extension}"
                    format_root.mkdir()
                    sources = self.write_sources(format_root, spec, {"fact"}, extension)
                    for item in cases:
                        for surface in SURFACES:
                            with self.subTest(groups=groups, format=extension, case=item.id, surface=surface):
                                self.check_query(item, references[item.id], sources, extension, surface)
                                count += 1
                                if extension == "parquet":
                                    self.assertFalse((format_root / ".shardloom").exists())
        self.assertEqual(count, 480)


if __name__ == "__main__":
    unittest.main()
