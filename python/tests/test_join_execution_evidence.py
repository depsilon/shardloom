# SPDX-License-Identifier: Apache-2.0
"""Replay matched contributions, ordinary stages and build restrictions."""

import unittest

if __package__:
    from .test_grouped_execution_evidence import CASES, FOLDER, archive, check_reservations, population
else:
    from test_grouped_execution_evidence import CASES, FOLDER, archive, check_reservations, population

from query_surface.parity_join_rows import DIRECT_CASES, check_contributions
from query_surface.physical_archive import (
    GROUPING_DIRECT, JOIN_COUNTS, JOINS, PROVIDERS, STAGES, join_counts,
)


def joined(path, controls, prior_grouping):
    inputs = population(path, JOINS)
    if set(inputs) != set(CASES):
        raise ValueError("missing or unexpected join control")
    for key, values in inputs.items():
        work = controls[key]
        counts = {k: values[k] for k in JOIN_COUNTS if k in values}
        counts.update({k: work[k] for k in ("ordinary_join_rows", "equality_probe_rows")})
        completed = {"counts": counts}
        for field, n in values.items():
            if "." in field:
                family, name = field.split(".")
                completed.setdefault(family, {})[name] = n
        completed["ordinary_stages"] = [completed.pop(k) for k in STAGES]
        if join_counts(completed, prior_grouping=prior_grouping) != values:
            raise ValueError("join control did not round-trip")
        work.update(values, completed=completed)
    return controls


class JoinedExecutionEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        base = FOLDER / "grouping/after"
        dest = FOLDER / "joins"
        cls.before = joined(dest / "before.csv", archive(base), True)
        cls.after = joined(dest / "after.csv", archive(dest), False)

    def test_each_binding_has_complete_inputs_and_retained_ownership(self):
        self.assertEqual(len(self.after), 220)
        check_reservations(self, FOLDER / "joins", self.after)
        for key, current in self.after.items():
            with self.subTest(key=key):
                old = self.before[key]
                for field in ("output_rows", "finalized_groups", "worker_limit", "input_regions"):
                    self.assertEqual(current.get(field), old.get(field), field)
                self.assertNotIn("product_search.graphs", old)
                self.assertNotIn("position_writes_avoided", old)
                self.assertNotIn("probes.directory_lookups", old)
                self.assertNotIn("join_filters.sealed_probe", old)
                self.assertIn("product_search.graphs", current)
                if key[1] not in ("q05", "q09"):
                    for field in ("join_direct_aggregate_aggregate_rows", "ordinary_join_rows",
                                  "aggregate_value_rows"):
                        self.assertEqual(current[field], old[field], field)

    def test_direct_aggregate_population_and_first_decline(self):
        controls = {"q03": 25_298, "q05": 5_813, "q09": 261_393, "q10": 93_253, "q18": 336}
        self.assertEqual(controls.keys(), DIRECT_CASES)
        for provider in PROVIDERS:
            for query, expected in controls.items():
                with self.subTest(provider=provider, query=query):
                    old, current = self.before[provider, query], self.after[provider, query]
                    check_contributions(provider, query, current, expected)
                    self.assertEqual(current["projected.admitted"], 1)
                    if query in GROUPING_DIRECT:
                        check_contributions(provider, query, old, expected)
                    else:
                        self.assertEqual(old["join_direct_aggregate_aggregate_rows"], 0)
                        self.assertEqual(old["ordinary_join_rows"], expected)
                        self.assertEqual(old["aggregate_value_rows"], expected)
                        self.assertEqual(current["matched_group_ordinal_rows"], expected)
                        self.assertEqual(current["aggregate_value_rows"], 0)
                        self.assertLess(current["numeric_value_bytes_built"], old["numeric_value_bytes_built"])
            for query, why in (("q02", "measure"), ("q07", "source"), ("q08", "source"),
                               ("q11", "measure"), ("q11", "projection"), ("q17", "measure"),
                               ("q21", "measure")):
                current = self.after[provider, query]
                self.assertGreater(current["projected." + why], 0)
                self.assertEqual(current["projected.admitted"], 0)
                self.assertGreater(current["ordinary_join_rows"], 0)

    def test_restrictions_remain_distinct_from_exact_lookup_and_residuals(self):
        for p in PROVIDERS:
            region, profit, residual, waiting = (self.after[p, q] for q in ("q05", "q09", "q19", "q21"))
            self.assertEqual(self.before[p, "q05"]["stage3.output_rows"],
                             740_515 if p == "vortex" else 7_801)
            self.assertEqual((region["retained_build_rows"], region["equality_probe_rows"],
                              region["probes.directory_lookups"], region["probes.sealed_hash_lookups"],
                              region["probes.sealed_hash_rejections"]), (927_272, 275_972, 256_545, 19_427, 0))
            self.assertEqual(self.before[p, "q09"]["projected.projection"], 1)
            self.assertEqual((profit["equality_probe_rows"], profit["finalized_groups"],
                              profit["raw_cell_requests"], profit["expression_result_rows"]),
                             (1_306_965, 175, 25, 2_091_144))
            self.assertEqual((residual["retained_build_rows"], residual["equality_probe_rows"],
                              residual["ordinary_join_rows"]), (5_880, 6_150, 101))
            self.assertEqual((waiting["join_filters.forwarded_probe"], waiting["equality_probe_rows"],
                              waiting["ordinary_join_rows"]), (5, 186_453, 3_409))

    def test_arithmetic_cost_and_fragments_remain_visible(self):
        for p in PROVIDERS:
            with self.subTest(provider=p):
                old, current = self.before[p, "q09"], self.after[p, "q09"]
                self.assertEqual(old["raw_cell_requests"] - current["raw_cell_requests"], 261_393)
                self.assertEqual(old["expression_result_rows"] - current["expression_result_rows"], 522_786)
                self.assertLess(current["row_location_searches"], old["row_location_searches"])
                self.assertEqual(current["expression_decimal_passes"], old["expression_decimal_passes"])
                for q, rows in (("q07", 4_784), ("q08", 2_269)):
                    old, current = self.before[p, q], self.after[p, q]
                    self.assertEqual(current["ordinary_join_rows"], rows)
                    self.assertEqual(current["numeric_arrays_built"] - old["numeric_arrays_built"],
                                     current["ordinary_join_batches"])
                    self.assertEqual(old["raw_cell_requests"] - current["raw_cell_requests"], rows)
                    self.assertEqual(current["numeric_value_bytes_built"] - old["numeric_value_bytes_built"],
                                     8 * rows)
                for q, expected in (("q12", 25_199), ("q17", 412)):
                    old, current = self.before[p, q], self.after[p, q]
                    self.assertEqual(current["ordinary_join_rows"], expected)
                    for field in ("ordinary_join_batches", "aggregate_batches", "aggregate_value_rows"):
                        self.assertEqual(current[field], old[field], (q, field))

    def test_displaced_work_and_early_position_rejections(self):
        def values(source, query, *fields):
            return tuple(source["vortex", query][k] for k in fields)

        self.assertEqual(values(self.before, "q05", "equality_probe_rows", "retained_build_rows"),
                         (1_032_340, 933_923))
        self.assertEqual(values(self.after, "q05", "join_filters.checked_build_inputs",
                                "join_filters.checked_build_selected"), (25, 5))
        self.assertGreater(self.after["vortex", "q05"]["row_location_searches"],
                           self.before["vortex", "q05"]["row_location_searches"])
        self.assertEqual(values(self.after, "q18", "position_restriction_inputs", "position_restriction_rows",
                                "position_writes_avoided", "retained_build_rows"),
                         (1_220_000, 5_287, 1_214_713, 6_101_060))
        self.assertEqual(values(self.before, "q19", "retained_build_rows", "equality_probe_rows"),
                         (166_000, 174_578))
        self.assertEqual(values(self.after, "q19", "join_filters.dictionary_build_inputs",
                                "join_filters.dictionary_build_selected", "join_filters.dictionary_build_labels"),
                         (166_000, 5_880, 5_329))
        self.assertGreater(self.after["vortex", "q19"]["numeric_arrays_built"],
                           self.before["vortex", "q19"]["numeric_arrays_built"])
        self.assertEqual(values(self.before, "q21", "join_filters.probe", "equality_probe_rows"),
                         (3, 3_276_016))
        self.assertEqual(values(self.after, "q21", "join_filters.probe", "join_filters.sealed_probe",
                                "join_filters.sealed_build_inputs", "join_filters.sealed_build_selected"),
                         (3, 2, 8_300, 346))
