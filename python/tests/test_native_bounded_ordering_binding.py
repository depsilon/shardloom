# SPDX-License-Identifier: Apache-2.0
"""Fresh bounded ordering agrees across native formats and public interfaces."""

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
from query_surface.corpus import case, corpus
from query_surface.datasets import DatasetSpec
from query_surface.expanded_catalog import expression_case
from query_surface.reference import expected
from query_surface.semantics import compare
from query_surface.specification import Order, Relation, SURFACES


def ordering_cases():
    fact = Relation.scan("fact")
    cases = []
    for name in ("signed_value", "small_value", "unsigned_value", "metric", "optional_value", "all_null"):
        projected = fact.select("row_id", name, "category", "items", "detail")
        for descending in (False, True):
            # The public DataFrame sort call has one direction/null placement.
            # Mixed per-key directions remain covered by the native unit tests.
            nulls = "first" if descending else "last"
            plan = projected.order(Order(name, descending, nulls),
                                   Order("row_id", descending, nulls)).take(37, 5)
            cases.append(case(f"bounded_{name}_{int(descending)}", "ordering", plan, ordered=True))
    for count in (0, 1, 2, 17, 2000):
        plan = fact.select("row_id", "signed_value").order(
            Order("signed_value"), Order("row_id")).take(count, 7)
        cases.append(case(f"bounded_count_{count}", "ordering", plan, ordered=True))
    cases.extend(item for item in corpus(interactions="all", include_pending=False)
                 if item.id in {"predicate_ne", "predicate_lt", "predicate_or", "predicate_not"})
    plan = fact.select("row_id", "group_key", "small_value", "optional_value").order(
        *(Order(name, True, "first") for name in
          ("group_key", "small_value", "optional_value", "row_id"))).take(43, 7)
    cases.append(case("bounded_mixed_numeric_keys", "ordering", plan, ordered=True))
    plan = fact.select("row_id", "optional_value").order(Order("optional_value"), Order("row_id"))
    cases.append(case("bounded_unbounded_control", "ordering", plan, ordered=True))
    plan = fact.select("row_id", "category").order(
        Order("category", True), Order("row_id", True)).take(43, 7)
    cases.append(case("bounded_text_control", "ordering", plan, ordered=True))
    # Compute the payload before sorting, then remove the ordering column.
    # Reuse the declarations with fresh null-heavy inputs and the independent
    # Python reference. This exercises each binding even without a file kernel.
    for family, factors in [
        ("integer", dict(arg="signed_value", function="add", operand="column", sort="optional_text")),
        ("nullable", dict(arg="optional_value", function="coalesce", operand="literal", sort="skew_key")),
        ("text", dict(arg="short_text", function="octet_length", sort="event_time")),
        ("calendar", dict(arg="event_date", function="day", sort="event_time")),
    ]:
        name = family + "_expression_order"
        plan = expression_case(name, dict(scope="population", size=31, reverse=family == "text", **factors))
        cases.append(case("bounded_" + name, "ordering", plan, ordered=True))
    return cases


class NativeBoundedOrderingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = fixture._load_native()
        import pyarrow as pa
        cls.pa = pa

    def write_sources(self, root, spec, tables, extension):
        return fixture.NativeJoinDemandTests.write_sources(self, root, spec, tables,
                                                           extension, group_rows=13)

    def checked(self, wanted, actual, contract, report, *, label, extension, surface, fact_rows):
        compare(wanted, actual, contract)
        self.assertTrue(report["complete_consumption"])
        self.assertEqual(report["surface"], surface)
        fields = report["fields"]
        self.assertEqual(fields["fallback_attempted"], "false")
        self.assertEqual(fields["external_engine_invoked"], "false")
        if extension == "vortex" and label.endswith("_expression_order"):
            # All four computed payloads are evaluated before ordering. The
            # hidden key may be temporal, but every row still needs a check.
            proof = fields["local_primitive_native_io_pushdown_proof_basis"]
            work = dict(pair.split("=", 1) for pair in proof.replace(";", " ").split() if "=" in pair)
            self.assertEqual(int(work["streaming_ordering_prefix_rows_validated"]), fact_rows)
            self.assertLess(int(work["streaming_ordering_rows_detached"]), fact_rows)
        if extension == "parquet":
            self.assertGreater(int(fields["native_source_demand_sources"]), 0)
            self.assertEqual(fields["native_source_demand_prepared_input_bytes_written"], "0")
            self.assertEqual(fields["native_input_end_observed"], "true")
            self.assertEqual(fields["native_input_output_ownership_detached"], "true")

    def test_fresh_numeric_prefixes_rich_payloads_and_declines_match_all_surfaces(self):
        spec = DatasetSpec(seed=0x30_2026_8C9, fact_rows=1033, entity_rows=37,
                           product_rows=19, relationship_rows=89, calendar_rows=11, profile="null_heavy")
        cases = ordering_cases()
        self.assertEqual(len(cases), 28)
        self.assertEqual(len({item.id for item in cases}), len(cases))
        tables = set().union(*(item.relation.sources() for item in cases))
        from shardloom import ShardLoomClient
        cli = ShardLoomClient(binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
                             transport="subprocess", use_persistent_worker=False)
        try:
            binary = cli.binary_command()[0]
        finally:
            cli.close()
        with tempfile.TemporaryDirectory(prefix="shardloom-bounded-ordering-") as directory:
            root = Path(directory)
            for extension in ("parquet", "arrow", "vortex"):
                format_root = root / extension
                format_root.mkdir()
                sources = self.write_sources(format_root, spec, tables, extension)
                for item in cases:
                    wanted = expected(item, spec)
                    for surface in SURFACES:
                        with self.subTest(format=extension, case=item.id, surface=surface):
                            kwargs = dict(native=self.native, binary=binary, memory_bytes=256 << 20, parallelism=2)
                            if surface == "cli_sql":
                                actual, report = execute(item.relation, sources, surface, **kwargs)
                            else:
                                with patch.object(subprocess, "Popen", side_effect=AssertionError("external execution")):
                                    actual, report = execute(item.relation, sources, surface, **kwargs)
                            self.checked(wanted, actual, item.contract, report,
                                         label=item.id, extension=extension, surface=surface,
                                         fact_rows=spec.fact_rows)
                            if extension == "parquet":
                                self.assertFalse((format_root / ".shardloom").exists())


if __name__ == "__main__":
    unittest.main()
