# SPDX-License-Identifier: Apache-2.0
"""Replay the installed 5D controls and their independent 5C baseline."""

from __future__ import annotations

import csv
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "benchmarks/traditional_analytics")]

from query_surface.evidence import validate_computation
from query_surface.parity_join_rows import (
    DICTIONARY_FIELDS, DIRECT_CASES, FILTER_FIELDS, LOOKUP_FIELDS, PROBE_FIELDS, PRODUCT_FIELDS, SEALED_FIELDS,
    check_contributions, check_join_filters, check_positions, check_probes, check_product_search,
)
from query_surface.physical_archive import (
    BINDINGS, COHORTS, DEMAND, GROUPS, MEMORY, NATIVE_READS, PROVIDERS, ROUTING, WORK,
    GROUPING_DIRECT, GROUPING_LIBRARIES, JOINS, JOIN_COUNTS, counts, join_counts, load,
    reservation_counts, scan_fields, session_name,
)


FOLDER = ROOT / "docs/benchmarks/evidence/shared-computation-2027-01-01"
CASES = {(provider, case): cohort for cohort, cases in COHORTS.items()
         for provider in PROVIDERS for case in cases}


def records(path, header):
    with path.open(encoding="utf-8", newline="") as source:
        reader = csv.DictReader(source)
        if tuple(reader.fieldnames) != header:
            raise ValueError(f"ambiguous or incomplete header in {path}")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"incomplete row in {path}")
            yield row


def population(path, header):
    result = {}
    for row in records(path, header):
        key = row.pop("provider"), row.pop("control")
        if key in result:
            raise ValueError(f"duplicate control {key}")
        result[key] = {k: int(v) for k, v in row.items() if v}
    return result


def archive(root):
    work = population(root / "computation.csv", WORK)
    groups = population(root / "groups.csv", GROUPS)
    if set(work) != set(groups) or set(work) != set(CASES):
        raise ValueError("missing or unexpected control")
    for (provider, case), cohort in CASES.items():
        control = groups[provider, case]
        row = work[provider, case]
        rows, batches = (row.pop(k) for k in ROUTING[:2])
        validate_computation(row, rows, batches, schema="computation-v3")
        if (rows, batches) != (control["output_rows"], control["relational_output_batches"]):
            raise ValueError("work and grouping disagree on publication")
        required = set(GROUPS[2:]) - set(DEMAND if provider == "vortex" else NATIVE_READS)
        if cohort not in ("inputs", "group"):
            required.remove("worker_limit")
        if cohort != "group" or provider == "vortex":
            required.remove("input_regions")
        if control.keys() != required:
            raise ValueError(f"unknown or missing metric for {provider} {case}")
        counts(control, required)
        if control["projected.considered"] != sum(control["projected." + k] for k in BINDINGS[1:]):
            raise ValueError("unaccounted projection decision")
        if cohort == "group":
            scan_fields(provider, cohort, case, {"input_regions": None} | control)
        control.update(row)
    return groups


def check_reservations(case_test, root, data):
    peaks = {}
    pending = {(cohort, session_name(p, cohort, c), c): data[p, c]["output_rows"]
               for (p, c), cohort in CASES.items()}
    prior, isolated = {}, {}
    for raw in records(root / "reservations.csv", MEMORY):
        cohort, session, case, size = (raw.pop(key) for key in MEMORY[:4])
        values = {k: int(v) if v else None for k, v in raw.items()}
        m = reservation_counts(values, cohort == "isolation")
        sequence, high = prior.get(session, (0, 0))
        case_test.assertGreater(m["allocation_sequence"], sequence)
        case_test.assertGreaterEqual(m["session_peak_bytes"], high)
        prior[session] = m["allocation_sequence"], m["session_peak_bytes"]
        if cohort == "isolation":
            case_test.assertNotIn((session, case), isolated)
            isolated[session, case] = (int(size), m["execution_peak_bytes"], m["session_peak_bytes"])
        else:
            case_test.assertEqual(int(size), pending.pop((cohort, session, case)))
            peaks[session, case] = m["execution_peak_bytes"]
    case_test.assertFalse(pending)
    case_test.assertEqual(len(isolated), 6)
    big, small = isolated["large", "1"], isolated["small", "1"]
    case_test.assertEqual((big[0], small[0]), (196_609, 257))
    case_test.assertLess(small[1], big[1])
    for order, expected in (("large_small", (big, small)), ("small_large", (small, big))):
        for i, control in enumerate(expected, 1):
            case_test.assertEqual(isolated[order, str(i)][:2], control[:2])
    case_test.assertGreaterEqual(isolated["large_small", "2"][2], big[1])
    return peaks


class ArchiveAdmissionTests(unittest.TestCase):
    def test_search_requires_both_cost_populations_and_bounded_candidates(self):
        zero = dict.fromkeys(PRODUCT_FIELDS, 0)
        changed = dict(graphs=1, candidates=4, changed=1, greedy_build_rows=640,
                       estimated_build_rows=132, greedy_build_bytes=30720, estimated_build_bytes=6336,
                       greedy_probes=8, estimated_probes=516)
        check_product_search(zero)
        check_product_search(changed)
        check_product_search(changed | dict(changed=0, estimated_build_rows=640,
                                             estimated_build_bytes=30720, estimated_probes=8))
        for key in PRODUCT_FIELDS:
            for bad in ({k: v for k, v in changed.items() if k != key}, changed | {key: False},
                        changed | {key: -1}, changed | {key: 2**64}):
                with self.assertRaises(ValueError):
                    check_product_search(bad)
        for bad in (None, zero | {"graphs": 1}, zero | {"unknown": 0},
                    changed | {"changed": 0}, changed | {"candidates": 721},
                    changed | {"estimated_build_bytes": 50000}, changed | {"changed": 2},
                    changed | {"estimated_probes": 0}):
            with self.assertRaises(ValueError):
                check_product_search(bad)

    def test_dictionary_observations_require_complete_scope_and_real_counts(self):
        old = dict.fromkeys(FILTER_FIELDS, 0)
        old.update(considered=1, unproved_build_filter=1, unproved_build_text=1)
        check_join_filters(old, legacy=True)
        valid = old | dict(zip(DICTIONARY_FIELDS, (8, 4, 3, 0), strict=True))
        valid.update(dict.fromkeys(SEALED_FIELDS, 0))
        check_join_filters(valid)
        check_join_filters(valid | {"dictionary_build_selected": 8})
        check_join_filters(dict.fromkeys(valid, 0))
        for bad in (old, valid | {"other": 0}, valid | {"unproved_probe": 1},
                    valid | {"unproved_build_filter": 0}, valid | {"dictionary_build_selected": 9},
                    valid | {"dictionary_build_labels": 33}, valid | {"after_match": 2}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                check_join_filters(bad)
        for field in valid:
            partial = valid.copy()
            del partial[field]
            with self.subTest(field=field), self.assertRaises(ValueError):
                check_join_filters(partial)
            for n in (True, None, -1, 2**64, "0"):
                with self.subTest(field=field, value=n), self.assertRaises(ValueError):
                    check_join_filters(valid | {field: n})
        with self.assertRaises(ValueError):
            check_join_filters(valid, legacy=True)

    def test_lookup_evidence_is_distinct_from_dispatch(self):
        old = dict.fromkeys(PROBE_FIELDS, 0)
        old.update(index_rows=10, pipeline_rows=9, matched_rows=2)
        check_probes(old, 10, legacy=True)
        valid = old | dict.fromkeys(LOOKUP_FIELDS, 0)
        valid.update(pipeline_heads=8, pipeline_lookups=3, sealed_hash_lookups=4,
                     sealed_hash_rejections=5, directory_lookups=13)
        check_probes(valid, 10)
        with self.assertRaises(ValueError):
            check_probes(valid, 10, legacy=True)
        for field in valid:
            partial = valid.copy()
            del partial[field]
            for bad in (partial, valid | {field: None}, valid | {field: True}):
                with self.subTest(field=field), self.assertRaises(ValueError):
                    check_probes(bad, 10)
        for change in (dict(pipeline_heads=2), dict(sealed_hash_lookups=2),
                       dict(sealed_hash_rejections=4), dict(pipeline_rows=11),
                       dict(index_rows=11), dict(matched_rows=11), dict(extra=1)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_probes(valid | change, 10)

    def test_position_evidence_separates_early_and_late_rejections(self):
        old = dict(position_restriction_inputs=12, position_restriction_rows=4,
                   position_membership_probes=11, position_membership_rows=2)
        check_positions(old, legacy=True)
        with self.assertRaises(ValueError):
            check_positions(old)
        for n in (0, 4, 8):
            check_positions(old | dict(position_writes_avoided=n))
        valid = old | dict(position_writes_avoided=8)
        with self.assertRaises(ValueError):
            check_positions(valid, legacy=True)
        for key in valid:
            for v in (None, False, -1, 2**64):
                with self.subTest(key=key, v=v), self.assertRaises(ValueError):
                    check_positions(valid | {key: v})
        for bad in (dict(position_writes_avoided=9), dict(position_membership_rows=12),
                    dict(position_restriction_rows=13)):
            with self.assertRaises(ValueError):
                check_positions(valid | bad)

    def test_sealed_selection_needs_validation_and_a_real_consumer(self):
        valid = dict.fromkeys(FILTER_FIELDS + DICTIONARY_FIELDS + SEALED_FIELDS, 0)
        valid.update(considered=1, unproved_build_filter=1, after_match=1,
                     sealed_build_inputs=8, sealed_build_selected=4, sealed_probe=1,
                     sealed_intervals=1, forwarded_probe=1, membership_inputs=8,
                     membership_selected=4)
        check_join_filters(valid)
        checked = valid | dict(checked_build_inputs=8, checked_build_selected=4)
        check_join_filters(checked)
        for change in (
            dict(checked_build_inputs=9), dict(checked_build_selected=5),
            dict(checked_build_selected=3), dict(after_match=0, sealed_build_inputs=0,
                sealed_build_selected=0, sealed_probe=0, sealed_intervals=0,
                forwarded_probe=0, unproved_build_filter=0),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_join_filters(checked | change)
        for change in (
            dict(sealed_build_selected=5), dict(membership_selected=9), dict(sealed_intervals=2),
            dict(forwarded_probe=0), dict(forwarded_probe=2), dict(after_match=0, sealed_intervals=0),
            dict(sealed_build_inputs=0, sealed_build_selected=0),
        ):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check_join_filters(valid | change)

    def test_complete_positive_contribution_oracle_is_mandatory(self):
        path = Mock(spec=Path)
        control = dict.fromkeys(DIRECT_CASES, 1)
        report = dict(observed=True, external_engine_invoked=False, fallback_attempted=False,
                      claim_gate_status="not_claim_grade", library="a" * 64, oracle="b" * 64,
                      requests="c" * 64, providers={p: dict.fromkeys(COHORTS["all"]) for p in PROVIDERS})

        def read(contributions):
            path.read_text.return_value = json.dumps(report | {"contributions": contributions})
            return load(path, "all", True)

        self.assertEqual(read(control)["contributions"], control)
        for bad in ({"q03": 1}, control | {"q01": 1}, control | {"q10": 0}, control | {"q18": True}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                read(bad)
        del report["providers"]["ipc"]["q03"]
        with self.assertRaises(ValueError):
            read(control)

    def test_grouping_replay_requires_its_own_library_and_control_schema(self):
        path = Mock(spec=Path)
        metadata = dict(observed=True, external_engine_invoked=False, fallback_attempted=False,
                        claim_gate_status="not_claim_grade", library="a" * 64, oracle="b" * 64,
                        requests="c" * 64, providers={p: dict.fromkeys(COHORTS["all"]) for p in PROVIDERS},
                        contributions=dict.fromkeys(GROUPING_DIRECT, 1))
        path.read_text.return_value = json.dumps(metadata)
        with self.assertRaisesRegex(ValueError, "historical grouping library"):
            load(path, "all", True, prior_grouping=True)
        metadata["library"] = min(GROUPING_LIBRARIES[True])
        path.read_text.return_value = json.dumps(metadata)
        with self.assertRaisesRegex(ValueError, "contribution controls"):
            load(path, "all", True)
        self.assertEqual(load(path, "all", True, prior_grouping=True), metadata)
        metadata["contributions"] = dict.fromkeys(DIRECT_CASES, 1)
        path.read_text.return_value = json.dumps(metadata)
        with self.assertRaisesRegex(ValueError, "contribution controls"):
            load(path, "all", True, prior_grouping=True)

    def test_join_archive_preserves_missing_observations_and_all_nine_stages(self):
        zero = dict.fromkeys
        stage = zero(("input_rows", "output_rows"), 0)
        record = dict(counts=zero((*JOIN_COUNTS[:-1], "equality_probe_rows"), 0),
                      join_filters=zero(FILTER_FIELDS, 0), probes=zero(PROBE_FIELDS, 0),
                      ordinary_stages=[stage] * 9)
        prior = join_counts(record, prior_grouping=True)
        self.assertEqual(prior["stage8.output_rows"], 0)
        for absent in ("position_writes_avoided", "product_search.graphs", "probes.sealed_hash_lookups",
                       "join_filters.dictionary_build_inputs", "join_filters.sealed_build_inputs"):
            self.assertNotIn(absent, prior)
        with self.assertRaises(ValueError):
            join_counts(record)
        record["counts"]["position_writes_avoided"] = 0
        record["join_filters"].update(zero(DICTIONARY_FIELDS + SEALED_FIELDS, 0))
        record["probes"].update(zero(LOOKUP_FIELDS, 0))
        record["product_search"] = zero(PRODUCT_FIELDS, 0)
        self.assertEqual(join_counts(record), zero(JOINS[2:], 0))
        for stages in ([stage] * 8, [stage] * 10, [dict(input_rows=0)] * 9,
                       [stage | {"output_rows": True}] * 9):
            with self.subTest(stages=stages), self.assertRaises(ValueError):
                join_counts(record | {"ordinary_stages": stages})

    def test_a_matching_total_alone_cannot_prove_activation(self):
        base = dict(join_direct_aggregate_aggregate_rows=3, join_direct_aggregate_match_rows=4,
                    join_direct_aggregate_source_batches_direct=1, join_direct_aggregate_source_batches_declined=0)
        check_contributions("ipc", "q03", base, 3)
        for key, n in (("match_rows", 2), ("source_batches_direct", 0), ("source_batches_declined", 1)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                check_contributions("ipc", "q03", base | {"join_direct_aggregate_" + key: n}, 3)
        for rows, probes in ((1, 0), (0, 1)):
            completed = {"counts": {"ordinary_join_rows": rows}, "ordinary_stages": [{"input_rows": probes}]}
            with self.assertRaises(ValueError):
                check_contributions("ipc", "q03", base | {"completed": completed}, 3)

    def test_unavailable_observations_cannot_be_recorded_as_zero(self):
        native = dict.fromkeys(NATIVE_READS, 0)
        self.assertEqual(scan_fields("vortex", "all", "q01", native), ({}, native))
        for bad in (native | {DEMAND[0]: 0}, native | {NATIVE_READS[0]: None}, {}, dict.fromkeys(NATIVE_READS, False)):
            with self.assertRaises(ValueError):
                scan_fields("vortex", "all", "q01", bad)
        record = dict.fromkeys(MEMORY[4:])
        record.update(dict.fromkeys(MEMORY[4:12], 0), allocation_sequence=1)
        self.assertEqual(reservation_counts(record, False)["execution_peak_bytes"], 0)
        for field in ("untracked_bytes", "output_retained_bytes", "process_rss_after_collect_bytes"):
            with self.subTest(field=field), self.assertRaises(ValueError):
                reservation_counts(record | {field: 0}, False)


class GroupedExecutionEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.before = archive(FOLDER / "grouping/before")
        cls.after = archive(FOLDER / "grouping/after")

    def test_complete_prior_population_and_unchanged_sources(self):
        previous = population(FOLDER / "computation-v3.csv", WORK)
        self.assertEqual(len(self.before), 220)
        self.assertEqual(set(previous), {k for k, cohort in CASES.items() if cohort != "group"})
        for key, current in self.after.items():
            with self.subTest(key=key):
                old = self.before[key]
                if key in previous:
                    self.assertEqual(previous[key], {name: old[name] for name in WORK[2:]})
                for name in (*ROUTING, "aggregate_value_rows", "finalized_groups", "ordinary_join_rows",
                             "equality_probe_rows", "retained_build_rows", "aggregate_batches",
                             "aggregate_range_deliveries", "aggregate_range_rows", "group_ordinal_rows",
                             "matched_group_ordinal_rows", "worker_limit", "input_regions", *DEMAND):
                    self.assertEqual(old.get(name), current.get(name), name)
                self.assertEqual(old["aggregate_states_created"] - current["aggregate_states_created"],
                                 old["partial_merges"] - current["partial_merges"])
                for name in ("aggregate_states_created", "partial_merges", "merge_mapping_entries",
                             "partial_measure_capacity_bytes", "merge_mapping_capacity_bytes"):
                    self.assertLessEqual(current[name], old[name], name)

    def test_measured_partitions_and_complete_domain_controls(self):
        changed = {key for key, now in self.after.items()
                   if now["aggregate_states_created"] < self.before[key]["aggregate_states_created"]}
        expected = {(p, q) for p in ("parquet", "orc") for q in ("q03", "q05", "q10", "q13")}
        expected.add(("orc", "q18"))
        for (provider, case), cohort in CASES.items():
            if cohort != "group":
                continue
            layout, grant, shape = case.split("_")
            workers = int(grant)
            key = provider, case
            old, now = self.before[key], self.after[key]
            with self.subTest(key=key):
                output = 16_411 if shape == "many" else 17
                self.assertEqual(now["output_rows"], output)
                self.assertLessEqual(now["native_relational_operator_workers"], workers)
                self.assertEqual(now["partial_groups"], now["merge_mapping_entries"])
                if provider != "vortex":
                    self.assertEqual(now["native_source_demand_rows_decoded"], 98_327)
                    self.assertEqual(now["native_input_batch_rows"], 98_327)
                    regions = 1 if layout == "single" else 25 if provider == "orc" else 13
                    self.assertEqual(now["input_regions"], regions)
                if provider == "vortex" and shape == "overlap":
                    # This consumer never enters the ordinary grouped state.
                    self.assertEqual((now["aggregate_states_created"], now["partial_merges"]), (0, 0))
                    continue
                self.assertEqual((now["aggregate_value_rows"], now["finalized_groups"]), (98_327, output))
                if provider in ("orc", "parquet") and layout == "single" and workers > 1:
                    expected.add(key)
                    self.assertEqual((now["native_relational_source_workers"], now["native_input_batches"]),
                                     (1, 13))
                    self.assertEqual(now["native_relational_operator_workers"], workers)
                    self.assertEqual((old["aggregate_states_created"], now["aggregate_states_created"]),
                                     (13, 4))
                    self.assertEqual((old["partial_groups"], now["partial_groups"]),
                                     (90_135, 32_845) if shape == "many" else (204, 51))
                    measure = "general_measure_merges" if shape == "overlap" else "typed_measure_merges"
                    self.assertLess(now[measure], old[measure])
                else:
                    self.assertEqual(now["aggregate_states_created"], now["native_relational_operator_workers"])
                self.assertEqual(now["partial_merges"], now["aggregate_states_created"] - 1)
        self.assertEqual(changed, expected)

    def test_measured_work_and_displaced_costs(self):
        for name, expected in (
            ("aggregate_states_created", (1_017, 807)),
            ("partial_merges", (776, 566)),
            ("merge_mapping_entries", (1_769_940, 1_474_403)),
            ("partial_measure_capacity_bytes", (112_273_536, 101_566_048)),
            ("row_location_searches", (13_838_658, 13_849_585)),
        ):
            self.assertEqual(tuple(sum(row[name] for row in run.values())
                                   for run in (self.before, self.after)), expected, name)

        def delta(key, field):
            return self.after[key][field] - self.before[key][field]

        for provider, extra in (("parquet", 360), ("orc", 721)):
            self.assertEqual(delta((provider, "q05"), "row_location_searches"), extra)
            self.assertEqual(delta((provider, "q10"), "row_location_binary_searches"), 11)
            for workers in (2, 4):
                self.assertEqual(delta((provider, f"single_{workers}_overlap"),
                                       "row_location_searches"), 2_553)
                many = provider, f"single_{workers}_many"
                self.assertEqual(delta(many, "numeric_copied_value_bytes"), 432)
                self.assertEqual(delta(many, "typed_measure_merges"), 98_535 - 270_405)
                self.assertEqual(delta(many, "partial_measure_capacity_bytes"), 1_385_520 - 3_617_056)
        self.assertEqual(delta(("orc", "q18"), "decimal_sequential_adds"), 112)
        self.assertEqual(delta(("orc", "q18"), "decimal_block_merges"), -16)
        self.assertEqual(delta(("ipc", "wide_top"), "numeric_value_bytes_built"), 258)

    def test_position_consumers_and_ordinary_join_control(self):
        for provider in PROVIDERS:
            for data in (self.before, self.after):
                for q, n in (("q03", 25_298), ("q10", 93_253), ("q18", 336)):
                    row = data[provider, q]
                    self.assertEqual(row["join_direct_aggregate_aggregate_rows"], n)
                    self.assertEqual(row["matched_group_ordinal_rows"], n)
                    self.assertGreater(row["join_direct_aggregate_source_batches_direct"], 0)
                    self.assertEqual(row["join_direct_aggregate_source_batches_declined"], 0)
                    self.assertEqual((row["ordinary_join_rows"], row["projected.admitted"]), (0, 1))
                ordinary = data[provider, "q09"]
                self.assertEqual((ordinary["projected.projection"], ordinary["ordinary_join_rows"],
                                  ordinary["equality_probe_rows"], ordinary["finalized_groups"]),
                                 (1, 261_393, 1_306_965, 175))
                q03 = data[provider, "q03"]
                if provider == "ipc":
                    population = 2, 1, 4_548
                elif data is self.before and provider in ("parquet", "orc"):
                    population = 16, 15, 8_871
                else:
                    population = 4, 3, 7_060
                self.assertEqual((q03["aggregate_states_created"], q03["partial_merges"],
                                  q03["merge_mapping_entries"]), population)

    def test_every_collection_has_a_verified_memory_boundary(self):
        peaks = {}
        for stage, data in (("before", self.before), ("after", self.after)):
            values = check_reservations(self, FOLDER / "grouping" / stage, data)
            for (session, case), value in values.items():
                peaks[stage, session, case] = value

        # Preserve higher execution peaks alongside the reductions in merge work.
        for provider, changes in (("parquet", (339_202, 13_722_542, 819_762)),
                                  ("orc", (-1_384_684, 8_121_812, 810_573))):
            for case, change in zip(("q03", "q10", "single_4_overlap"), changes, strict=True):
                session = session_name(provider, CASES[provider, case], case)
                self.assertEqual(peaks["after", session, case] - peaks["before", session, case],
                                 change, (provider, case))
