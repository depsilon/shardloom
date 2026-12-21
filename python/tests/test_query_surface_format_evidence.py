# SPDX-License-Identifier: Apache-2.0
"""Portable format results need no local binaries, prepared inputs or external engines."""
import csv
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2] / "docs/benchmarks/native-requests-formats-2026-12-19"
_before = sys.path[:]
try:
    VERIFY = runpy.run_path(str(ROOT / "verify.py"))
finally:
    sys.path[:] = _before


def records(path):
    with path.open(encoding="utf8", newline="") as stream:
        return list(csv.DictReader(stream))


def scoped_verifier(path):
    before = sys.path[:]
    try:
        with patch.dict(sys.modules):
            for name in ("verify_avro", "verify_csv", "verify_direct", "verify_scoped",
                         "verify_inputs", "verify", "verify_first_use"):
                sys.modules.pop(name, None)
            return runpy.run_path(str(path))
    finally:
        sys.path[:] = before


class FormatEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.base = records(VERIFY["BASE"] / "observations.csv")
        self.rows = records(ROOT / "observations.csv")
        self.failure = next(row for row in self.rows if row["status"] != "passed")

    def test_avro_byte_trial_preserves_calendar_and_all_reader_counts(self):
        directory = ROOT / "reader-validation"
        verifier = scoped_verifier(directory / "verify_readers.py")
        prior, _ = verifier["verified"]()
        totals, pairs = verifier["verified"](avro_bytes=True)
        self.assertEqual([k for k in prior if prior[k] != totals[k]], ["avro"])
        self.assertEqual(len(pairs), 159)
        self.assertEqual(totals["avro"][1], sum(new[1] for _, _, new in pairs))
        self.assertEqual([sum(new[i] < old[i] for _, old, new in pairs) for i in range(6)],
                         [8, 155, 91, 153, 74, 102])
        self.assertEqual([r["seq"] for r, a, b in pairs if b[1] > a[1]], ["215", "223", "224", "240"])
        self.assertIn(verifier["report"](avro_bytes=True),
                      (directory / "avro-bytes/README.md").read_text(encoding="utf8"))
        self.assertIn("215 small entity_left_group Engine execution +",
                      verifier["report"](avro_bytes=True, regressions=True))

    def test_calendar_trial_keeps_the_workflow_gain_and_engine_regression(self):
        directory = ROOT / "reader-validation"
        verifier = scoped_verifier(directory / "verify_readers.py")
        self.assertIn(verifier["report"](), (directory / "calendar/README.md").read_text(encoding="utf8"))
        totals, pairs = verifier["verified"]()
        self.assertEqual(len(pairs), 159)
        self.assertEqual(totals["csv"][5], sum(new[5] for _, _, new in pairs))
        self.assertEqual([sum(new[i] < old[i] for _, old, new in pairs) for i in range(6)],
                         [16, 69, 154, 155, 83, 118])
        self.assertEqual({p: sum(new[5] < old[5] for r, old, new in pairs if r["profile"] == p)
                          for p in ("small", "shuffled", "million", "scale")},
                         {"small": 9, "shuffled": 48, "million": 49, "scale": 12})
        self.assertIn("442 shuffled nullable_expression_order Engine execution +",
                      verifier["report"](regressions=True))

    def test_calendar_trial_rejects_changed_reader_work_or_identity(self):
        directory = ROOT / "reader-validation"
        verifier = scoped_verifier(directory / "verify_readers.py")
        parent = verifier["PARENT"] / "candidate"
        before = [r for r in records(parent / "formats.csv") if r["format"] == "csv"]
        after = records(directory / "calendar/observations.csv")
        lanes = [r for r in records(parent / "source-workers.csv") if r["format"] == "csv"]
        trace = records(ROOT / "declared-pages/branches/reader.csv")
        check = verifier["compare"]
        self.assertEqual(len(check("csv", before, after, lanes, trace)), 159)
        for rows, key in ((after, "rows"), (after, "query"), (trace, "schema_discovery_read_bytes"),
                          (before, "data_read_bytes"), (lanes, "source_workers")):
            with self.subTest(key=key), patch.dict(rows[-1], {key: "987654321"}), self.assertRaises(ValueError):
                check("csv", before, after, lanes, trace)
        with self.assertRaises(ValueError):
            check("csv", before, after[:-1], lanes, trace)

    def test_orc_range_trial_counts_all_workers_and_retains_the_slower_requests(self):
        directory = ROOT / "orc-stripes"
        verifier = scoped_verifier(directory / "verify_orc.py")
        table = verifier["report"]()
        self.assertIn(table, (directory / "README.md").read_text(encoding="utf8"))
        totals, pairs = verifier["verified"]()
        self.assertEqual(len(pairs), 159)
        changed = [row for row in pairs if row[3]]
        self.assertEqual(len(changed), 53)
        self.assertTrue(all(new[i] < old[i] for _, old, new, _ in changed for i in (1, 5)))
        self.assertEqual(sum(new[5] < old[5] for _, old, new, _ in pairs), 55)
        self.assertEqual(totals["orc"][5], sum(new[5] for _, _, new, _ in pairs))
        self.assertIn("715 million set_union_all_reduction Engine execution +",
                      verifier["report"](regressions=True))

    def test_orc_range_trial_rejects_mixed_counters_and_changed_coverage(self):
        directory = ROOT / "orc-stripes"
        verifier = scoped_verifier(directory / "verify_orc.py")
        parent = verifier["PARENT"] / "candidate"
        before = [r for r in records(parent / "formats.csv") if r["format"] == "orc"]
        lanes = [r for r in records(parent / "source-workers.csv") if r["format"] == "orc"]
        after = records(directory / "observations.csv")
        prior = records(directory / "prior-reader.csv")
        current = records(directory / "reader.csv")
        compare = verifier["compare"]
        self.assertEqual(len(compare(before, after, prior, current, lanes)), 159)
        for seq, change in (
            ("791", dict(operator_workers="3")), ("791", dict(source_workers="1")),
            ("792", dict(operator_workers="2")), ("792", dict(source_workers="1")),
            ("792", dict(data_read_requests="1")), ("792", dict(row_groups_read="0")),
            ("792", dict(input_batches="1")), ("792", dict(projected_columns="0")),
            ("238", dict(source_workers="1")), ("238", dict(projected_columns="0")),
            ("242", dict(projected_columns="1")), ("242", dict(operator_workers="1")),
        ):
            modified = [dict(row, **change) if row["seq"] == seq else row for row in current]
            with self.subTest(seq=seq, change=change), self.assertRaises(ValueError):
                compare(before, after, prior, modified, lanes)
        for bad in (current[:-1], current[::-1], current[1:] + [current[-1]], prior):
            with self.assertRaises(ValueError):
                compare(before, after, prior, bad, lanes)
        with self.assertRaises(ValueError):
            compare(before, after, prior, current, current)
        with self.assertRaises(ValueError):
            compare(before, before, prior, current, lanes)

    def test_scoped_direct_record_requires_paired_answers_and_the_entire_format(self):
        directory = ROOT / "direct-dictionary"
        verifier = scoped_verifier(directory / "verify_direct.py")
        table = verifier["report"]()
        self.assertIn(table, (directory / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Unavailable"), 2)
        self.assertNotIn("Incomplete", table)
        pair = json.loads((directory / "verified.json").read_bytes())
        run = json.loads((directory / "run.json").read_bytes())
        parent = json.loads((ROOT / "shared-inputs/runs.json").read_bytes())["candidate"]
        for change in (dict(attempts=158), dict(status={"passed": 158, "engine_error": 1}),
                       dict(controls=52), dict(formats=["csv"]), dict(runtime=parent["runtime"]),
                       dict(commitments={}), dict(tree=parent["tree"])):
            with self.assertRaises(ValueError):
                verifier["validate_pair"](pair, {**run, **change}, parent)
        for change in (dict(answer_sha256="0" * 64), dict(packets=158),
                       dict(declaration_sha256="1" * 64), dict(parent_manifest="9" * 64)):
            with self.assertRaises(ValueError):
                verifier["validate_pair"]({**pair, **change}, run, parent)

    def test_cell_checks_preserve_the_retained_branch_trace(self):
        directory = ROOT / "declared-pages"
        verifier = scoped_verifier(directory / "verify_pages.py")
        self.assertIn(verifier["report"](cells=True), (directory / "cells/README.md").read_text(encoding="utf8"))
        parent = json.loads((directory / "branches/verified.json").read_bytes())
        pair = json.loads((directory / "cells/verified.json").read_bytes())
        for key in ("prior_trace", "trace", "answer_sha256", "declaration_sha256", "parent_manifest"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                verifier["check_cells"](dict(pair, **{key: "f" * 64}), parent)
        before = records(directory / "branches/observations.csv")
        after = records(directory / "cells/observations.csv")
        trace = records(directory / "branches/reader.csv")
        slots = records(ROOT / "first-use/optional-owners/candidate/source-workers.csv")
        workers = [r for r in slots if r["format"] == "csv"]
        check = verifier["check_pages"]
        self.assertEqual(len(check(before, after, trace, workers, cells=True)), 159)
        for rows, changes in ((after, {"packet_sha256": before[0]["packet_sha256"]}),
                              (after, {"rows_decoded": "1"}), (trace, {"source_workers": "0"})):
            with self.subTest(changes=changes), patch.dict(rows[0], changes), self.assertRaises(ValueError):
                check(before, after, trace, workers, cells=True)

    def test_declared_branches_check_both_projections_and_reject_replayed_packets(self):
        directory = ROOT / "declared-pages/branches"
        verifier = scoped_verifier(directory.parent / "verify_pages.py")
        table = verifier["report"](branches=True)
        self.assertIn(table, (directory / "README.md").read_text(encoding="utf8"))
        parent = ROOT / "first-use/optional-owners/candidate"
        old = [r for r in records(parent / "formats.csv") if r["format"] == "csv"]
        lanes = [r for r in records(parent / "source-workers.csv") if r["format"] == "csv"]
        current = records(directory / "observations.csv")
        before, after = (records(directory / name) for name in ("prior-reader.csv", "reader.csv"))
        check = verifier["check_pages"]
        self.assertEqual(len(check(old, current, after, lanes, prior=before)), 159)
        for rows, changes in (
            (before, {"projected_columns": "2"}),
            (before, {"schema_discovery_read_bytes": "1"}),
            (after, {"available_columns": "99"}),
            (after, {"data_read_requests": "1"}),
            (current, {"packet_sha256": old[0]["packet_sha256"]}),
        ):
            with self.subTest(changes=changes), patch.dict(rows[0], changes), self.assertRaises(ValueError):
                check(old, current, after, lanes, prior=before)
        with self.assertRaises(ValueError):
            check(old, current, after, lanes, prior=before[:-1])

    def test_checked_pages_verify_both_reader_traces_and_the_saved_parent(self):
        directory = ROOT / "declared-pages"
        verifier = scoped_verifier(directory / "verify_pages.py")
        self.assertIn(verifier["report"](), (directory / "README.md").read_text(encoding="utf8"))
        parent = ROOT / "first-use/candidate"
        old = [r for r in records(parent / "formats.csv") if r["format"] == "csv"]
        lanes = [r for r in records(parent / "source-workers.csv") if r["format"] == "csv"]
        current = records(directory / "observations.csv")
        trace = records(directory / "reader.csv")
        check = verifier["check_pages"]
        self.assertEqual(len(check(old, current, trace, lanes)), 159)
        for change in (dict(packet_sha256=old[0]["packet_sha256"]), dict(rows="0"),
                       dict(rows_decoded="1"), dict(seq=current[1]["seq"])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                check(old, [dict(current[0], **change), *current[1:]], trace, lanes)
        with self.assertRaises(ValueError):
            check(old[:-1], current, trace, lanes)
        with self.assertRaises(ValueError):
            check(old, current, [dict(trace[0], data_read_requests="1"), *trace[1:]], lanes)

    def test_csv_handoff_preserves_sources_and_pairs_each_reader_with_its_answer(self):
        directory = ROOT / "csv-handoff"
        verifier = scoped_verifier(directory / "verify_csv.py")
        table = verifier["report"]()
        self.assertIn(table, (directory / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Unavailable"), 2)
        saved = ROOT / "shared-inputs/candidate"
        scoped = verifier["verify_scoped"]
        files = records(directory / "sources.csv")
        sources = {(r["format"], r["profile"], r["table"]): r for r in records(saved / "sources.csv")}
        with self.assertRaisesRegex(ValueError, "generation"):
            scoped.check_files("csv", [dict(files[0], sha256="0" * 64), *files[1:]], sources)
        workers = [r for r in records(saved / "source-workers.csv") if r["format"] == "csv"]
        old = [r for r in records(saved / "formats.csv") if r["format"] == "csv"]
        new = records(directory / "observations.csv")
        prior, current = (records(directory / name) for name in ("prior-reader.csv", "reader.csv"))
        for change in (dict(seq=current[1]["seq"]), dict(source_workers="3"), dict(rows_decoded="1"),
                       dict(input_batches="0"), dict(data_read_requests="1"), dict(projected_columns="0")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "counters"):
                scoped.check_trace("csv", [dict(current[0], **change), *current[1:]], new, workers)
        for bad in (current[:-1], current[::-1]):
            with self.assertRaises(ValueError):
                scoped.check_trace("csv", bad, new, workers)
        with self.assertRaisesRegex(ValueError, "coverage"):
            verifier["check_reuse"](prior, prior, old, old)
        with self.assertRaisesRegex(ValueError, "engine time"):
            verifier["check_reuse"](prior, current, old, old)

    def test_avro_batches_require_the_same_files_rows_and_reads(self):
        directory = ROOT / "avro-blocks"
        verifier = scoped_verifier(directory / "verify_avro.py")
        table = verifier["report"]()
        self.assertIn(table, (directory / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Unavailable"), 2)
        saved = ROOT / "shared-inputs/candidate"
        workers = [r for r in records(saved / "source-workers.csv") if r["format"] == "avro"]
        results = records(directory / "observations.csv")
        prior, current = (records(directory / name) for name in ("prior-reader.csv", "reader.csv"))
        check = verifier["check_batches"]
        for change in (dict(source_workers="2"), dict(projected_columns="2"),
                       dict(data_read_requests="10"), dict(metadata_read_bytes="5"),
                       dict(rows_decoded="1"), dict(row_groups_total="1")):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "coverage"):
                check(prior, [dict(current[0], **change), *current[1:]])
        with self.assertRaisesRegex(ValueError, "batch count"):
            check(prior, [dict(current[0], input_batches="9999"), *current[1:]])
        with self.assertRaisesRegex(ValueError, "coverage"):
            check(prior, prior)
        with self.assertRaisesRegex(ValueError, "counters"):
            verifier["verify_scoped"].check_trace(
                "avro", [dict(current[0], schema_discovery_read_bytes="1"), *current[1:]],
                [dict(results[0], schema_discovery_read_bytes="1"), *results[1:]], workers,
            )

    def test_exact_saved_table_and_separate_unscored_check(self):
        table = VERIFY["report"]()
        self.assertIn(table, (ROOT / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Incomplete"), 6)
        self.assertEqual(table.count("Unavailable"), 2)
        self.assertNotIn("Polars IPC", table)
        self.assertEqual((self.failure["format"], self.failure["seq"]), ("direct-vortex", "794"))
        self.assertIn("| 105.305 | 8.130 | 119.046 | Incomplete | 5.636 |", table)

    def test_failure_cannot_be_replaced_by_repair_or_scored_as_zero(self):
        for replacement in (dict(status="passed"), dict(current_engine_s="0"), dict(rows="31")):
            with self.subTest(replacement=replacement), self.assertRaisesRegex(ValueError, "denial"):
                VERIFY["validate_requests"](self.base,
                    [dict(row, **replacement) if row is self.failure else row for row in self.rows])
        run = json.loads((ROOT / "run.json").read_text())
        repair = json.loads((ROOT / "repair.json").read_text())
        for change in (dict(attempts=2), dict(scored=True), dict(memory_bytes=4 << 30),
                       dict(source_sha256="0" * 64), dict(original_request_sha256="1" * 64)):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "separate"):
                VERIFY["validate_repair"](dict(repair, **change), run, self.rows,
                                          records(ROOT / "sources.csv"))

    def test_same_slots_sources_and_valid_per_request_clocks(self):
        verify = VERIFY["validate_requests"]
        for sample in (self.rows[:-1], self.rows[1:] + self.rows[1:2]):
            with self.assertRaises(ValueError):
                verify(self.base, sample)
        for change in (dict(query="unknown"), dict(current_engine_s="9"), dict(workflow_s="NaN"),
                       dict(prepared_input_bytes_written="1"), dict(surface="cli_sql"),
                       dict(packet_sha256=self.rows[1]["packet_sha256"])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                verify(self.base, [dict(self.rows[0], **change), *self.rows[1:]])
        sources = records(ROOT / "sources.csv")
        recipe = json.loads((ROOT.parent / "native-requests-2026-12-13/requests.json").read_text())
        for change in (dict(rows="1"), dict(original_ipc_sha256="0" * 64)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                VERIFY["validate_sources"]([dict(sources[0], **change), *sources[1:]], recipe)
