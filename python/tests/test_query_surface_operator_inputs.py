# SPDX-License-Identifier: Apache-2.0
"""Structural checks for the operator experiments. No query execution."""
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
            "nation": [(9,), (9,), (None,)],
            "customer": [(3, "BUILDING", 9), (3, "AUTO", None), (None, "BUILDING", 9)],
            "orders": [(1, 3, start), (1, 3, start), (2, 3, date(1994, 1, 1)),
                       (3, None, start), (None, 3, start)],
            "lineitem": [(1, after, "R", 300), (1, after, None, 1), (1, boundary, "R", None),
                         (2, None, "R", 300), (3, after, "R", 301), (None, after, "R", 301)],
        }
        with patch("query_surface.parity_join_rows._rows",
                   side_effect=lambda tables, name, *_: iter(tables[name])):
            # Order 1 has two order rows. The semi-join retains all three
            # lines once per matching order and customer, including the NULL.
            self.assertEqual(contribution_rows(rows), {"q03": 4, "q10": 8, "q18": 12})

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
