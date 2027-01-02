# SPDX-License-Identifier: Apache-2.0
"""Structural checks for the operator experiments. No query execution."""
import csv
from datetime import date
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks" / "traditional_analytics"))

from query_surface.datasets import DatasetSpec, RowGenerator
from query_surface.parity_join_rows import contribution_rows
from query_surface.operator_inputs import (
    group_seams, input_facts, inspect, read_manifest, set_seams, source_indices, text_layout, window_runs,
)


class OperatorInputTests(unittest.TestCase):
    def test_manifest_and_request_inventory_must_match_the_frozen_corpus(self):
        frozen = ROOT / "docs/benchmarks/native-requests-2026-12-13"
        manifest = read_manifest(frozen)
        with patch.object(Path, "read_bytes", return_value=b"{}"):
            with self.assertRaisesRegex(ValueError, "frozen declarations"):
                read_manifest(frozen)
            with patch("query_surface.operator_inputs.read_manifest", return_value=manifest):
                with self.assertRaisesRegex(ValueError, "request inventory"):
                    inspect(ROOT)

    def test_pre_group_counts_preserve_duplicates_nulls_and_semijoin_membership(self):
        boundary = date(1995, 3, 15)
        after = date(1995, 3, 16)
        start = date(1993, 10, 1)
        rows = {
            "region": [(7, "ASIA"), (7, "ASIA"), (8, "EUROPE"), (None, "ASIA")],
            "nation": [(9, 7), (9, 7), (None, 7), (10, 7), (11, None)],
            "customer": [(3, "BUILDING", 9), (3, "AUTO", None), (None, "BUILDING", 9)],
            "orders": [(1, 3, start), (1, 3, start), (2, 3, date(1994, 1, 1)),
                       (3, None, start), (None, 3, start)],
            "supplier": [(5, 9), (5, 9), (6, None), (7, 9), (None, 9)],
            "part": [(4, "evergreen"), (4, "green"), (8, "Green"), (8, None), (None, "green")],
            "partsupp": [(4, 5), (4, 5), (4, 6), (8, 7), (8, 5), (4, None), (None, 5)],
            "lineitem": [(1, after, "R", 300, 4, 5), (1, after, None, 1, 4, 7),
                         (1, boundary, "R", None, 4, None), (2, None, "R", 300, 8, 5),
                         (3, after, "R", 301, 4, 5), (None, after, "R", 301, 4, 5),
                         (3, None, None, None, None, 5), (3, None, None, None, 4, 6)],
        }
        with patch("query_surface.parity_join_rows._rows",
                   side_effect=lambda tables, name, *_: iter(tables[name])):
            # Order 1 has two order rows. The semi-join retains all three
            # lines once per matching order and customer, including the NULL.
            # Profit has two matching orders for line 1 and one without a
            # customer. Each matches two parts, supplies, suppliers and nations.
            # The single qualifying order matches one customer, two suppliers,
            # two nations and two regions. The customer's NULL cannot match.
            expected = {"q03": 4, "q05": 8, "q09": 48, "q10": 8, "q18": 12}
            self.assertEqual(contribution_rows(rows), expected)
            rows["supplier"].extend([(5, 10), (5, 11)])
            rows["orders"].append((2, 3, date(1995, 1, 1)))
            self.assertEqual(contribution_rows(rows)["q05"], 8)
            rows["orders"].append((2, 3, date(1994, 12, 31)))
            self.assertEqual(contribution_rows(rows)["q05"], 16)

    def test_integrated_execution_records_match_the_observed_and_ordinary_builds(self):
        root = ROOT / "docs" / "benchmarks" / "evidence" / "physical-parity-2027-01-01"

        def load(name, count):
            with (root / name).open(newline="") as source:
                rows = list(csv.DictReader(source))
            self.assertEqual(len(rows), 4 * count)
            self.assertEqual({r["binding"] for r in rows}, {"10dc77e1b563"})
            self.assertEqual({r["ordinary_build_binding"] for r in rows}, {"c0dc4c3a2757"})
            for row in rows:
                with self.subTest(provider=row["provider"], case=row["control"]):
                    self.assertEqual(row["ordinary_build_output_rows"], row["output_rows"])
                    for key in ("ordinary_build_peak", "execution_resource_observed_native_peak_reserved_bytes"):
                        self.assertGreater(int(row[key]), 0)
                        self.assertLessEqual(int(row[key]), int(row["memory_grant"]))
            index = {(r["provider"], r["control"]): r for r in rows}
            self.assertEqual(len(index), len(rows))
            controls = {case for _, case in index}
            self.assertEqual(len(controls), count)
            self.assertEqual(set(index), {(provider, case) for provider in providers for case in controls})
            return index

        providers = ("parquet", "vortex", "orc", "ipc")
        checks = load("integrated.csv", 28)
        selected = load("selected.csv", 70)
        analytical = {f"q{number:02}" for number in range(1, 23)}
        other = {"constrained", "duplicates", "high_groups", "lookup", "wide_sum", "wide_top"}
        self.assertEqual({case for _, case in checks}, analytical | other)
        populations = {}
        contributions = {}
        changed = set()
        for (provider, case), work in checks.items():
            with self.subTest(provider=provider, case=case):
                for field, origin in (
                    ("matches", "match_rows"),
                    ("validated", "validated_cells"),
                    ("declined", "source_batches_declined"),
                ):
                    self.assertEqual(work["ordinary_build_" + field], work["join_direct_aggregate_" + origin])
                direct = int(work["join_direct_aggregate_aggregate_rows"])
                self.assertEqual(direct, int(work["ordinary_build_direct"]))
                ordinary = int(work["counts.ordinary_join_rows"])
                decisions = sum(int(v) for k, v in work.items()
                                if k.startswith("projected.") and k != "projected.considered")
                self.assertEqual(decisions, int(work["projected.considered"]))
                seals = int(work["counts.sealed_builds"])
                if seals != int(work["before_fix_sealed_builds"]):
                    changed.add(case)
                    self.assertGreater(seals, int(work["before_fix_sealed_builds"]))
                    self.assertGreater(int(work["counts.retained_build_rows"]),
                                       int(work["before_fix_retained_build_rows"]))
                if case in analytical:
                    values = (direct, ordinary, seals, int(work["counts.aggregate_value_rows"]),
                              int(work["counts.finalized_groups"]), int(work["output_rows"]))
                    self.assertEqual(populations.setdefault(case, values), values)
                self.assertEqual(bool(work["expected_contributions"]), case in {"q03", "q10", "q18"})
                if work["expected_contributions"]:
                    count = int(work["expected_contributions"])
                    self.assertEqual(count, contributions.setdefault(case, count))
                    self.assertEqual((direct, ordinary), (count, 0))
                    self.assertFalse(any(v for k, v in work.items() if k.startswith("stage_")))
                    self.assertEqual(work["projected.admitted"], "1")
                    self.assertGreater(int(work["join_direct_aggregate_source_batches_direct"]), 0)
                    self.assertEqual(int(work["join_direct_aggregate_source_batches_declined"]), 0)
                    if case in ("q10", "q18"):
                        self.assertEqual((int(work["prior_direct"]), int(work["prior_ordinary"])), (0, count))
        self.assertEqual(set(populations), analytical)
        self.assertEqual(sum(values[0] for values in populations.values()), 1_409_938)
        self.assertEqual(sum(values[2] for values in populations.values()), 59)
        self.assertEqual(changed, {"q02", "q03", "q05", "q10", "q18"})
        self.assertEqual(contributions, {"q03": 25_298, "q10": 93_253, "q18": 336})
        for (provider, case), work in selected.items():
            with self.subTest(provider=provider, case=case):
                for key in (
                    "native_source_ranked_sources",
                    "native_source_ranked_selected_rows",
                    "native_source_ranked_payload_rows",
                    "sort_payload_delivered_rows",
                ):
                    self.assertEqual(work[key], work["ordinary_build_" + key])
        for provider in providers:
            for shape, groups in (("clustered", 1), ("scattered", 7)):
                wide = selected[provider, f"{shape}_w64_k4_o3"]
                self.assertEqual(int(wide["output_rows"]), 4)
                key = "sort_payload_delivered_rows" if provider == "vortex" else "native_source_ranked_payload_rows"
                self.assertEqual(int(wide[key]), groups * 8192 if provider == "ipc" else 7)

    def test_partition_runs_keep_stable_ties_and_late_inversions(self):
        rows = [(None, 1), (3, 2), (None, 1), (None, 5), (3, -2), (None, 0)]
        self.assertEqual(window_runs(rows, False), {
            "partitions": 2, "runs": 4, "longest": 3, "rows_in_runs_of_eight_or_more": 0,
        })
        self.assertEqual(window_runs(rows, True)["runs"], 3)
        self.assertEqual(window_runs([], True)["longest"], 0)
        self.assertEqual(window_runs(((1, i) for i in range(8)), False)["rows_in_runs_of_eight_or_more"], 8)

    def test_key_seams_respect_nulls_and_reject_truncated_inputs(self):
        keys = [(None, 1), (None, 2), (None, 2), ("x", 2), (None, 2)]
        self.assertEqual(set_seams(iter(keys), 5), {"first_half": 2, "second_half": 2, "shared": 1})
        self.assertEqual(set_seams([(1, 1), (1, 2)], 2)["shared"], 0)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            set_seams(keys, 6)

    def test_ranked_groups_count_values_separately_from_presence(self):
        pairs = [(2, None), (1, 5), (2, 1), (1, None), (0, None), (2, 1), (2, 0)]
        self.assertEqual(group_seams(pairs, len(pairs)), {
            "distinct": 3, "shared": 2, "empty": 1, "singleton": 1, "multiple": 1,
        })
        with self.assertRaisesRegex(ValueError, "incomplete"):
            group_seams(pairs, len(pairs) + 1)
        for key in (-1, 1, None, True):
            with self.assertRaisesRegex(ValueError, "domain"):
                group_seams([(key, 1)], 1)

    def test_same_partition_requires_consistent_order_and_complete_indices(self):
        spec = DatasetSpec(fact_rows=3)
        fact = RowGenerator(spec, "fact")
        cells = {
            name: {"scope": "population", "reverse": reverse, "partition": "group_key"}
            for name, reverse in (("window", False), ("window_lag", True))
        }
        with self.assertRaisesRegex(ValueError, "conflicting"):
            input_facts(spec, "shuffled", cells, set(cells))
        cells["window_lag"]["reverse"] = False
        self.assertEqual(input_facts(spec, "sorted", cells, set(cells)), {
            "group_key": "one strictly ordered source",
        })
        for layout, indices in (("sorted", [0, 2, 1]), ("shuffled", [0, 2, 2]),
                                ("shuffled", [0, 1]), ("shuffled", [0, 1, 4]),
                                ("shuffled", [0, True, 2])):
            with patch("query_surface.operator_inputs.layout_indices", return_value=indices):
                with self.assertRaises(ValueError):
                    source_indices(spec, layout, fact)

    def test_text_inventory_separates_auxiliary_and_row_encodings(self):
        def column(path, encoding):
            return {
                "column_path": ["unicode_text"], "auxiliary_path": path,
                "encoding_ids": [encoding], "flat_references": 4,
            }

        digest = "3c" * 32
        rows = column([], "fastlanes.bitpacked.v2")
        values = column(["values"], "vortex.fsst")
        other = dict(rows, column_path=["other"])
        report = {
            "artifact": {"sha256": "sha256:" + digest},
            "schema_version": "shardloom_physical_encoding_inventory_v1",
            "provider_version": "=0.97.0", "complete_flat_inspection": True,
            "all_referenced_segments_are_flat": True, "non_flat_segment_reference_count": 0,
            "external_engine_invoked": False, "fallback_attempted": False,
            "columns": [other, values, rows],
        }
        self.assertEqual(text_layout(report, [digest]), {
            "provider": "=0.97.0", "column": (4, ["fastlanes.bitpacked.v2"]),
            "values": (4, ["vortex.fsst"]), "zones": None,
        })
        for ids in ([], [digest, digest], ["11" * 32]):
            with self.assertRaises(ValueError):
                text_layout(report, ids)
        for changed in (
            {"complete_flat_inspection": False}, {"external_engine_invoked": True},
            {"fallback_attempted": True}, {"non_flat_segment_reference_count": 1},
            {"columns": [rows, other]}, {"columns": [values, values, rows]},
            {"columns": [rows, values, column(["unknown"], "other")]},
            {"columns": [dict(rows, flat_references=0), values]},
        ):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                text_layout(dict(report, **changed), [digest])
