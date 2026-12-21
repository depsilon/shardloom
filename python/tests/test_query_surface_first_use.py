# SPDX-License-Identifier: Apache-2.0
"""Check the frozen first-use decision without a runtime or source files."""
from copy import deepcopy
import csv
import json
from pathlib import Path
import runpy
import sys
import unittest
from unittest.mock import patch

HERE = (Path(__file__).resolve().parents[2] / "docs/benchmarks"
        / "native-requests-formats-2026-12-19/first-use")


def records(name):
    with (HERE / "candidate" / name).open(encoding="utf8", newline="") as source:
        return list(csv.DictReader(source))


class FirstUseEvidenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with patch.dict(sys.modules), patch.object(sys, "path", sys.path.copy()):
            for key in ("verify_scoped", "verify_inputs", "verify", "native_request_clocks"):
                sys.modules.pop(key, None)
            cls.verify = runpy.run_path(str(HERE / "verify_first_use.py"))

    def test_same_inputs_and_unchanged_native_code_are_required(self):
        runs = json.loads((HERE / "runs.json").read_bytes())
        self.verify["check_builds"](runs)
        for key in ("binary", "library"):
            updated = deepcopy(runs)
            updated["candidate"]["runtime"][key] = "0" * 64
            with self.assertRaises(ValueError):
                self.verify["check_builds"](updated)
        for change in (dict(attempts=1124), dict(passed=489), dict(paired_digest="0" * 64),
                       dict(native_no_fallback=1124), dict(new_polars=1), dict(controls=211)):
            with self.assertRaises(ValueError):
                self.verify["check_builds"](dict(runs, candidate=dict(runs["candidate"], **change)))
        sources = records("sources.csv")
        for change in (dict(bytes="1"), dict(sha256="0" * 64), dict(original_ipc_sha256="1" * 64)):
            with self.assertRaises(ValueError):
                self.verify["check_sources"]([dict(sources[0], **change), *sources[1:]])

    def test_all_four_unpaired_inputs_need_complete_answer_and_worker_coverage(self):
        check = self.verify["check_extension"]
        base, ext, workers = (records(f) for f in ("observations.csv", "formats.csv", "source-workers.csv"))
        for rows in (ext[:-1], ext[::-1], [ext[1], *ext[1:]],
                     [dict(ext[0], status="engine_error"), *ext[1:]],
                     [*ext[:-1], dict(ext[-1], peak_reserved_bytes=str(2**31 + 1))]):
            with self.assertRaises(ValueError):
                check(base, rows, workers)
        for invalid in (workers[:-1], [dict(workers[0], source_workers="3"), *workers[1:]]):
            with self.assertRaises(ValueError):
                check(base, ext, invalid)

    def test_integrated_setup_preserves_the_new_writer_and_original_population(self):
        owners = HERE / "optional-owners"
        runs = json.loads((owners / "runs.json").read_bytes())
        check = self.verify["check_builds"]
        check(runs, owners=True)
        with self.assertRaises(ValueError):
            check(runs)
        changed = deepcopy(runs)
        changed["unchanged_format_files"]["direct-vortex"] = 20
        with self.assertRaises(ValueError):
            check(changed, owners=True)
        with self.assertRaises(ValueError):
            self.verify["check_sources"](records("sources.csv"), owners=True)
        with (owners / "candidate/sources.csv").open(encoding="utf8", newline="") as stream:
            files = list(csv.DictReader(stream))
        with self.assertRaises(ValueError):
            self.verify["check_sources"](files)
        for row in files:
            if row["format"] == "direct-vortex" and row["table"] == "fact":
                row["sha256"] = "f" * 64
                break
        with self.assertRaises(ValueError):
            self.verify["check_sources"](files, owners=True)

        current, changes, pairs = self.verify["verified"](owners=True)
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["dataframe"].faster[0], 459)
        self.assertEqual(changes["all"].faster[-1], 481)
        self.assertGreater(changes["all"].delta[1], 0)
        self.assertLess(changes["all"].delta[5], changes["interface"].delta[5])
        for name in ("matched", "prepared", "interface"):
            self.assertLess(changes[name].delta[-1], 0)
        self.assertIsNone(current["polars-parquet"][1])
        table = self.verify["report"](owners=True).split("\n\n")[0]
        self.assertIn(table, (owners / "README.md").read_text(encoding="utf8"))

    def test_import_savings_must_last_through_result_delivery(self):
        verify = self.verify["verified"]
        _, dropped, first = verify(report_imports=True)
        _, kept, second = verify(row_delivery=True)
        self.assertEqual(dropped["dataframe"].faster[4], 0)
        self.assertLess(dropped["all"].delta[0], 0)
        self.assertGreater(dropped["all"].delta[-1], 0)
        self.assertEqual(kept["dataframe"].faster[0], 456)
        self.assertEqual(kept["all"].faster[-1], 449)
        for name in ("matched", "prepared", "all"):
            self.assertLess(kept[name].delta[-1], 0)
        controls = self.verify["delivery_controls"]()
        self.assertEqual(len(controls), 489)
        retained, ordinary = [], []
        for (control, before, after), (_, old, _), (row, new, combined) in zip(
            controls, first, second, strict=True
        ):
            self.assertEqual((old, new), (before, after))
            self.assertEqual(row["seq"], control["seq"])
            retained.append(combined[-1] - before[-1])
            if row["role"] != "interface":
                ordinary.append(retained[-1])
        self.assertEqual(sum(delta < 0 for delta in retained), 426)
        self.assertLess(sum(retained), 0)
        self.assertLess(sum(ordinary), 0)
        doc = (HERE / "row-delivery.md").read_text(encoding="utf8")
        for flag in ("report_imports", "row_delivery"):
            report = self.verify["report"](regressions=True, **{flag: True})
            self.assertIn(report.split("\n\n")[0], doc)
        with self.assertRaises(ValueError):
            verify(report_imports=True, row_delivery=True)

    def test_exporter_controls_require_a_shared_executable_and_new_extension(self):
        old, new = (json.loads((HERE / name / "runs.json").read_bytes())
                    for name in ("report-imports", "row-delivery"))
        check = self.verify["check_delivery_controls"]
        check(old, new)
        for key, value in (("binary", "a" * 64), ("library", old["parent"]["runtime"]["library"])):
            changed = deepcopy(new)
            changed["parent"]["runtime"][key] = value
            with self.assertRaisesRegex(ValueError, "unmatched exporter"):
                check(old, changed)
        for key in ("installed_packages", "checks"):
            changed = deepcopy(new)
            changed[key]["declarations" if key == "checks" else "files"] = None
            with self.assertRaisesRegex(ValueError, "unmatched exporter"):
                check(old, changed)
        changed = deepcopy(new)
        changed["parent"]["answer_digest"] = "a" * 64
        with self.assertRaisesRegex(ValueError, "unmatched exporter"):
            check(old, changed)

    def test_request_binding_uses_one_exact_archived_parent_and_keeps_the_slow_cli_job(self):
        path = HERE / "request-binding"
        saved = json.loads((path / "runs.json").read_bytes())
        check = self.verify["check_builds"]
        check(saved, owners=True, archived=True)
        for side, key in (("parent", "revision"), ("parent", "original_seal"), ("parent", "files"),
                          ("parent", "archive_evidence"), ("candidate", "runtime")):
            changed = deepcopy(saved)
            changed[side][key] = None
            with self.assertRaises(ValueError):
                check(changed, owners=True, archived=True)
        for key in ("checks", "packages"):
            changed = deepcopy(saved)
            changed["candidate"]["archive_evidence"][key] = "a" * 64
            with self.assertRaises(ValueError):
                check(changed, owners=True, archived=True)
        for key in ("installed_packages", "retained_record", "freeze", "reused_native"):
            with self.assertRaises(ValueError):
                check(dict(saved, **{key: None}), owners=True, archived=True)

        _, changes, pairs = self.verify["verified"](request_binding=True)
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["all"].faster[0], 475)
        self.assertEqual(changes["dataframe"].faster[0], 448)
        for name in ("matched", "prepared"):
            self.assertLess(changes[name].delta[-1], 0)
        self.assertGreater(changes["all"].delta[-1], 0)
        self.assertGreater(changes["interface"].delta[-1], changes["all"].delta[-1])
        report = self.verify["report"](regressions=True, request_binding=True)
        self.assertIn("795 parquet join Public `collect()` +", report)
        self.assertIn(report.split("\n\n")[0], (path / "README.md").read_text(encoding="utf8"))

    def test_thin_declarations_keep_only_the_retained_control_and_count_first_collect(self):
        path = HERE / "thin-declarations"
        saved = json.loads((path / "runs.json").read_bytes())
        rejected = json.loads((HERE / "request-binding/runs.json").read_bytes())
        self.assertEqual(saved["parent"], rejected["parent"])
        self.assertNotEqual(saved["candidate"]["revision"], rejected["candidate"]["revision"])
        check = self.verify["check_builds"]
        for key in ("checks", "candidate", "admission", "workspace_tests"):
            changed = deepcopy(saved)
            if key == "candidate":
                changed[key]["archive_evidence"]["checks"] = rejected[key]["archive_evidence"]["checks"]
            elif key == "workspace_tests":
                changed[key] -= 1
            else:
                changed[key] = rejected[key]
            with self.assertRaises(ValueError, msg=key):
                check(changed, owners=True, archived=True)
        with self.assertRaises(ValueError):
            self.verify["verified"](request_binding=True, thin_declarations=True)
        _, changes, pairs = self.verify["verified"](thin_declarations=True)
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["dataframe"].faster, (458, 220, 0, 36, 182, 451))
        self.assertEqual(changes["all"].faster[-1], 466)
        for name in ("matched", "prepared", "all"):
            self.assertLess(changes[name].delta[-1], 0)
            self.assertGreater(changes[name].delta[1], 0)
            self.assertGreater(changes[name].delta[3], 0)
        self.assertGreater(changes["interface"].delta[-1], 0)
        report = self.verify["report"](regressions=True, thin_declarations=True)
        self.assertIn("795 parquet join Public `collect()` +0.572469", report)
        self.assertIn(report.split("\n\n")[0], (path / "README.md").read_text(encoding="utf8"))

    def test_window_trial_uses_the_real_predecessor_and_keeps_first_launch_in_the_sum(self):
        path = HERE / "window-declarations"
        saved = json.loads((path / "runs.json").read_bytes())
        previous = json.loads((HERE / "thin-declarations/runs.json").read_bytes())
        check = self.verify["check_builds"]
        check(saved, owners=True, archived=True)
        self.assertEqual(saved["parent"]["revision"], previous["candidate"]["revision"])
        self.assertEqual(saved["checks"]["window_declarations"]["typed_windows"], 28)
        self.assertEqual(saved["controls"], 210)
        with self.assertRaises(ValueError):
            check(dict(saved, parent=previous["parent"]), owners=True, archived=True)
        with self.assertRaises(ValueError):
            check(dict(saved, retained_record=previous["retained_record"]), owners=True, archived=True)
        for key in ("binary", "library"):
            changed = deepcopy(saved)
            self.assertNotEqual(saved["parent"]["runtime"][key], saved["candidate"]["runtime"][key])
            changed["candidate"]["runtime"][key] = saved["parent"]["runtime"][key]
            with self.assertRaises(ValueError):
                check(changed, owners=True, archived=True)
        with self.assertRaises(ValueError):
            self.verify["verified"](window_declarations=True, thin_declarations=True)
        _, changes, pairs = self.verify["verified"](window_declarations=True)
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["all"].faster, (328, 295, 485, 450, 292, 445))
        self.assertLess(changes["all"].delta[-1], 0)
        self.assertEqual(changes["all"].delta[-1],
                         sum(changes[k].delta[-1] for k in ("matched", "prepared", "interface")))
        launches = self.verify["cli_history"](through="window-declarations")
        self.assertEqual(len(launches), 11)
        self.assertEqual(len({binary for binary, _, _ in launches}), 4)
        self.assertEqual([s for _, s, _ in launches[-2:]],
                         [saved[k]["revision"] for k in ("parent", "candidate")])
        for side, (_, _, times) in enumerate(launches[-2:], 1):
            self.assertEqual(times, [pair[side][2] for pair in pairs if pair[0]["surface"] == "cli_sql"])
        report = self.verify["report"](regressions=True, window_declarations=True)
        self.assertIn(report.split("\n\n")[0], (path / "README.md").read_text(encoding="utf8"))

    def test_named_join_trial_checks_every_affected_format_and_the_retained_window_parent(self):
        path = HERE / "join-declarations"
        saved = json.loads((path / "runs.json").read_bytes())
        previous = json.loads((HERE / "window-declarations/runs.json").read_bytes())
        check = self.verify["check_builds"]
        check(saved, owners=True, archived=True)
        self.assertEqual(saved["controls"], 560)
        self.assertEqual(saved["parent"]["revision"], previous["candidate"]["revision"])
        for key in ("declarations", "window_declarations"):
            self.assertEqual(saved["checks"][key], previous["checks"][key])
        for change in (dict(controls=210), dict(parent=previous["parent"]),
                       dict(checks=previous["checks"]), dict(candidate=previous["candidate"])):
            with self.assertRaises(ValueError):
                check(dict(saved, **change), owners=True, archived=True)
        with self.assertRaises(ValueError):
            self.verify["verified"](join_declarations=True, window_declarations=True)
        _, changes, pairs = self.verify["verified"](join_declarations=True)
        self.assertEqual(changes["all"].faster, (250, 98, 138, 106, 39, 138))
        self.assertGreaterEqual(changes["all"].delta[-1], 0)
        self.assertEqual(changes["all"].delta[-1],
                         sum(changes[k].delta[-1] for k in ("matched", "prepared", "interface")))
        launches = self.verify["cli_history"](through="join-declarations")
        self.assertEqual(len(launches), 12)
        self.assertEqual([source for _, source, _ in launches[-2:]],
                         [saved[key]["revision"] for key in ("parent", "candidate")])
        for side, (_, _, times) in enumerate(launches[-2:], 1):
            self.assertEqual(times, [pair[side][2] for pair in pairs if pair[0]["surface"] == "cli_sql"])
        report = self.verify["report"](regressions=True, join_declarations=True)
        self.assertIn("DataFrame named joins (102)", report)
        self.assertIn(report.split("\n\n")[0], (path / "README.md").read_text(encoding="utf8"))

    def test_selected_codes_uses_retained_window_build_and_keeps_rejected_join_history(self):
        path = HERE / "selected-codes"
        record = json.loads((path / "runs.json").read_bytes())
        base = json.loads((HERE / "window-declarations/runs.json").read_bytes())
        rejected = json.loads((HERE / "join-declarations/runs.json").read_bytes())
        check = self.verify["check_builds"]
        check(record, owners=True, archived=True)
        self.assertEqual(record["controls"], 560)
        self.assertEqual(record["parent"]["revision"], base["candidate"]["revision"])
        for key in ("declarations", "window_declarations"):
            self.assertEqual(record["checks"][key], base["checks"][key])
        for change in (dict(controls=210), dict(parent=rejected["candidate"]),
                       dict(candidate=base["candidate"]), dict(checks=rejected["checks"])):
            with self.assertRaises(ValueError):
                check(dict(record, **change), owners=True, archived=True)
        for other in ("join_declarations", "owners", "unrecognized"):
            with self.assertRaises(ValueError):
                self.verify["verified"](selected_codes=True, **{other: True})
        _, changes, pairs = self.verify["verified"](selected_codes=True)
        self.assertEqual(changes["all"].faster, (232, 302, 282, 273, 323, 247))
        self.assertLess(changes["all"].delta[-1], 0)
        for i in (1, 5):
            self.assertEqual(changes["all"].delta[i],
                             sum(changes[k].delta[i] for k in ("matched", "prepared", "interface")))
        launches = self.verify["cli_history"](through="selected-codes")
        self.assertEqual(len(launches), 13)
        self.assertEqual(launches[-2][1], rejected["candidate"]["revision"])
        for side, name in enumerate(("parent", "candidate"), 1):
            values, = [times for _, source, times in launches if source == record[name]["revision"]]
            self.assertEqual(values, [pair[side][2] for pair in pairs if pair[0]["surface"] == "cli_sql"])
        report = self.verify["report"](regressions=True, selected_codes=True)
        self.assertIn("Prepared Vortex joins (34)", report)
        self.assertIn("Direct Vortex joins (34)", report)
        self.assertIn("791 engine  0.641802 → 0.624611", report)
        self.assertIn("791 engine  0.628946 → 0.629563", report)
        shuffled = list(reversed(pairs))
        with self.assertRaises(ValueError):
            list(self.verify["_join_lines"](path, shuffled))
        self.assertIn(report.split("\n\n")[0], (path / "README.md").read_text(encoding="utf8"))

    def test_shared_worker_controls_keep_the_full_489_and_latest_reader_evidence(self):
        path = HERE / "worker-grants"
        record = json.loads((path / "runs.json").read_bytes())
        prior = json.loads((HERE / "selected-codes/runs.json").read_bytes())
        self.assertEqual(record["retained_record"], self.verify["CODE_RUNS"])
        self.assertEqual(record["candidate"]["answer_digest"], prior["candidate"]["answer_digest"])
        self.assertEqual(record["checks"]["window_declarations"], prior["checks"]["window_declarations"])
        self.assertEqual(record["controls"], 560)
        for key in ("revision", "runtime", "paired_digest"):
            self.assertEqual(record["parent"][key], prior["candidate"][key])
        for key in ("binary", "library"):
            self.assertNotEqual(record["candidate"]["runtime"][key], record["parent"]["runtime"][key])
        _, changes, pairs = self.verify["verified"](worker_grants=True)
        self.assertEqual(changes["all"].faster, (235, 202, 158, 202, 230, 221))
        self.assertEqual(len(pairs), 489)
        self.assertGreater(changes["interface"].delta[1], 0)
        self.assertLess(changes["all"].delta[-1], 0)
        launches = self.verify["cli_history"](through="worker-grants")
        self.assertEqual(len(launches), 14)
        self.assertEqual(launches[-1][2], [new[2] for r, _, new in pairs if r["surface"] == "cli_sql"])
        report = self.verify["report"](regressions=True, worker_grants=True)
        self.assertIn("26.138783 → 26.023470", report)
        self.assertIn("791 vortex join Engine execution +", report)
        self.assertIn("69.519429 → 69.891299", report)
        self.assertIn("33.208562 → 33.522653", report)
        self.assertIn("5.015003 → 4.926974", report)
        self.assertIn("147.995864 → 148.185387", report)
        self.assertIn("62.846086 → 62.848710", report)
        self.assertIn(report.split("\n\n")[0], (path / "README.md").read_text(encoding="utf8"))

    def test_deferred_operations_keep_the_worker_build_and_charge_the_first_cli_launch(self):
        folder = HERE / "lazy-operations"
        record = json.loads((folder / "runs.json").read_bytes())
        previous = json.loads((HERE / "worker-grants/runs.json").read_bytes())["candidate"]
        self.assertEqual(record["retained_record"], self.verify["GRANT_RUNS"])
        self.assertEqual(record["parent"]["revision"], previous["revision"])
        self.assertEqual(record["candidate"]["runtime"], previous["runtime"])
        self.assertEqual(record["controls"], 560)
        self.assertEqual(record["checks"]["wheel_declarations"]["pairs"], 18)
        self.assertEqual(record["checks"]["wheel"],
                         dict(tests=646, failures=0, errors=0, skipped=0, status="passed"))
        _, changes, pairs = self.verify["verified"](lazy_operations=True)
        self.assertEqual(changes["all"].faster, (485, 264, 323, 288, 306, 477))
        self.assertGreater(changes["all"].delta[3], 0)
        self.assertLess(changes["all"].delta[-1], 0)
        self.assertEqual(changes["dataframe"].faster[0], 458)
        launches = self.verify["cli_history"](through="lazy-operations")
        self.assertEqual(len(launches), 15)
        self.assertEqual(launches[-1][0], launches[-2][0])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        self.assertGreater(launches[-1][2][0] - launches[-2][2][0], changes["all"].delta[3])
        report = self.verify["report"](regressions=True, lazy_operations=True)
        self.assertIn("26.068372 → 25.644295", report)
        self.assertIn("26.023470 → 25.031338", report)
        self.assertIn("795 parquet join Other work inside `collect()` +", report)
        self.assertIn("148.185387 → 146.082718", report)
        self.assertIn("22.987866 → 20.831988", report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_outer_matches_pair_nullable_joins_and_keep_cli_and_reader_losses(self):
        folder = HERE / "nullable-matches"
        runs = json.loads((folder / "runs.json").read_bytes())
        self.assertEqual(runs["retained_record"], self.verify["OPERATION_RUNS"])
        self.assertEqual(runs["controls"], 560)
        for key in ("binary", "library"):
            self.assertNotEqual(runs["candidate"]["runtime"][key], runs["parent"]["runtime"][key])
        _, changes, pairs = self.verify["verified"](nullable_matches=True)
        self.assertEqual(changes["all"].faster, (285, 301, 289, 299, 179, 326))
        for group in ("matched", "prepared", "all"):
            self.assertLess(changes[group].delta[1], 0)
            self.assertLess(changes[group].delta[-1], 0)
        self.assertEqual(len(pairs), 489)
        launches = self.verify["cli_history"](through="nullable-matches")
        self.assertEqual(len(launches), 16)
        self.assertEqual(launches[-1][2], [new[2] for r, _, new in pairs if r["surface"] == "cli_sql"])
        report = self.verify["report"](regressions=True, nullable_matches=True)
        for text in (
            "705 entity_left_group engine  0.280386 → 0.189345",
            "709 full_outer_group engine  0.309248 → 0.233165",
            "705 entity_left_group engine  0.284591 → 0.193517",
            "709 full_outer_group engine  0.309370 → 0.233712",
            "25.644295 → 24.810008", "25.031338 → 24.765810",
            "69.322939 → 69.827266", "33.013295 → 33.040523",
            "146.082718 → 145.529480", "62.535602 → 62.059119",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_fragment_checks_keep_the_retained_join_owner_and_record_both_decisions(self):
        folder = HERE / "fragment-facts"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "nullable-matches/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["MATCH_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        self.assertEqual(runs["candidate"]["runtime"], parent["runtime"])
        self.assertEqual(runs["controls"], 560)
        self.assertEqual(runs["checks"]["declarations"]["count"], 343)
        self.assertEqual(runs["checks"]["wheel_declarations"]["pairs"], 18)
        self.assertEqual(runs["checks"]["wheel"],
                         dict(tests=647, failures=0, errors=0, skipped=0, status="passed"))
        self.assertFalse(self.verify["comparison"](fragment_facts=True)[2])
        _, changes, pairs = self.verify["verified"](fragment_facts=True)
        self.assertEqual(changes["all"].faster, (210, 157, 271, 247, 100, 231))
        self.assertLess(changes["all"].delta[2], 0)
        for group in ("all", "matched", "prepared"):
            self.assertGreater(changes[group].delta[-1], 0)
        launches = self.verify["cli_history"](through="fragment-facts")
        self.assertEqual(len(launches), 17)
        self.assertEqual(launches[-1][0], launches[-2][0])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](fragment_facts=True)
        for text in (
            "24.810008 → 24.886256", "24.765810 → 24.842422",
            "12.688864 → 12.780746", "8.950519 → 8.964645",
            "145.529480 → 145.269402", "120.719473 → 120.383147",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_count_merge_keeps_scale_controls_and_slower_complete_workflow(self):
        folder = HERE / "aligned-counts"
        runs = json.loads((folder / "runs.json").read_bytes())
        self.assertEqual(runs["retained_record"], self.verify["MATCH_RUNS"])
        self.assertEqual(runs["controls"], 560)
        for key in ("binary", "library"):
            self.assertNotEqual(runs["candidate"]["runtime"][key], runs["parent"]["runtime"][key])
        self.assertFalse(self.verify["comparison"](aligned_counts=True)[2])
        _, changes, pairs = self.verify["verified"](aligned_counts=True)
        self.assertEqual(changes["all"].faster, (157, 203, 169, 179, 337, 159))
        self.assertLess(changes["all"].delta[1], 0)
        self.assertGreater(changes["prepared"].delta[1], 0)
        for group in ("matched", "prepared", "all"):
            self.assertGreater(changes[group].delta[-1], 0)
        counts = [(r, old, new) for r, old, new in pairs if r["query"] == "high_cardinality_group"]
        self.assertEqual(len(counts), 12)
        self.assertEqual(sum(new[1] < old[1] for _, old, new in counts), 10)
        large = [(r["seq"], new[1] < old[1]) for r, old, new in counts if r["profile"] == "scale"]
        self.assertEqual(large, [("742", True), ("750", True), ("789", True)])
        launches = self.verify["cli_history"](through="aligned-counts")
        self.assertEqual(len(launches), 18)
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](aligned_counts=True)
        for text in (
            "24.810008 → 24.853798", "24.765810 → 24.810207",
            "12.688864 → 12.671955", "0.754543 → 0.689769", "0.653150 → 0.599331",
            "23.740131 → 23.847836", "145.529480 → 145.449035", "120.719473 → 120.595237",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_shared_members_improve_setup_preserve_native_binaries_and_keep_original_parent(self):
        folder = HERE / "shared-members"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "nullable-matches/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["MATCH_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        self.assertEqual(runs["candidate"]["runtime"], parent["runtime"])
        self.assertEqual(runs["controls"], 560)
        self.assertEqual(runs["checks"]["matrices"], dict(ran=14, reported_skips=0))
        self.assertEqual(runs["checks"]["wheel_declarations"]["pairs"], 18)
        self.assertTrue(self.verify["comparison"](shared_members=True)[2])
        _, changes, pairs = self.verify["verified"](shared_members=True)
        self.assertEqual(changes["all"].faster, (478, 170, 172, 157, 219, 445))
        for group in ("all", "matched", "prepared"):
            self.assertLess(changes[group].delta[0], 0)
            self.assertGreater(changes[group].delta[1], 0)
            self.assertLess(changes[group].delta[-1], 0)
        frames = [(a, b) for r, a, b in pairs if r["surface"] == "dataframe"]
        self.assertEqual(len(frames), 459)
        self.assertEqual(sum(b[0] < a[0] for a, b in frames), 453)
        launches = self.verify["cli_history"](through="shared-members")
        self.assertEqual(len(launches), 19)
        self.assertEqual(launches[-1][0], parent["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](shared_members=True)
        for text in (
            "8.950519 → 8.532352", "24.810008 → 24.481609", "24.765810 → 24.438999",
            "12.688864 → 12.762638", "8.731446 → 8.320018", "18.926 → 18.114 ms",
            "145.529480 → 144.653144", "20.785617 → 19.777257  1113 faster",
            "69.827266 → 69.846286", "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_frame_actions_keep_first_launch_and_the_original_native_parent(self):
        folder = HERE / "frame-actions"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "report-owners/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["BOUNDARY_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        self.assertEqual(runs["candidate"]["runtime"], parent["runtime"])
        self.assertEqual(runs["checks"]["wheel_declarations"]["pairs"], 18)
        self.assertFalse(self.verify["comparison"](frame_actions=True)[2])
        _, changes, pairs = self.verify["verified"](frame_actions=True)
        self.assertEqual(changes["all"].faster, (482, 235, 42, 105, 291, 437))
        self.assertLess(changes["all"].delta[1], 0)
        self.assertGreater(changes["all"].delta[-1], 0)
        for name in ("matched", "prepared"):
            self.assertLess(changes[name].delta[-1], 0)
        frames = [(a, b) for r, a, b in pairs if r["surface"] == "dataframe"]
        self.assertEqual(len(frames), 459)
        self.assertEqual(sum(b[0] < a[0] for a, b in frames), 456)
        cli = [(r["seq"], a, b) for r, a, b in pairs if r["surface"] == "cli_sql"]
        self.assertEqual(cli[0][0], "795")
        self.assertGreater(cli[0][2][2] - cli[0][1][2], changes["all"].delta[-1])
        launches = self.verify["cli_history"](through="frame-actions")
        self.assertEqual(len(launches), 23)
        self.assertEqual(launches[-1][0], parent["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for _, _, b in cli])
        report = self.verify["report"](frame_actions=True)
        for text in (
            "8.097513 → 7.823921", "24.082950 → 24.499875", "24.040425 → 23.839394",
            "12.818847 → 12.810642", "23.526621 → 23.330708", "17.173 → 16.466 ms",
            "144.132203 → 144.417630", "18.891936 → 18.150244  1108 faster",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_relational_keys_use_both_reader_controls_and_preserve_the_csv_loss(self):
        name = "relational-key-values"
        folder, digest, keep = self.verify["comparison"](relational_key_values=True)
        self.assertTrue(keep)
        self.assertEqual(folder, HERE / name)
        runs = json.loads(self.verify["formats"].checked(folder / "runs.json", digest))
        self.assertEqual(runs["retained_record"], self.verify["BOUNDARY_RUNS"])
        _, changes, pairs = self.verify["verified"](relational_key_values=True)
        self.assertEqual(changes["all"].faster, (107, 200, 72, 142, 141, 129))
        for role in ("all", "matched", "prepared"):
            self.assertLess(changes[role].delta[1], 0)
            self.assertLess(changes[role].delta[5], 0)
        extra = self.verify["supplemental_changes"](name, [r for r, _, _ in pairs])
        for kind, reader in (("csv", "calendar"), ("avro", "avro-bytes")):
            with (HERE.parent / "reader-validation" / reader / "observations.csv").open(
                    encoding="utf8", newline="") as f:
                expected = [self.verify["clocks"].phases(r, r) for r in csv.DictReader(f)]
            self.assertEqual([old for _, old, _ in extra[kind]], expected)
        report = self.verify["report"](relational_key_values=True)
        for text in ("24.082950 → 23.898355", "12.818847 → 12.520958", "24.040425 → 23.855484",
                     "4.423330 → 4.315421", "2.455347 → 2.352698", "1.074877 → 0.994196",
                     "57.389198 → 58.272744", "31.435828 → 31.272345", "130.331276 → 130.646351"):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_reader_substitution_requires_the_exact_format_and_slots(self):
        replace = self.verify["replace_reader"]
        a, b = (dict(format="csv", seq=str(i)) for i in range(2))
        other = dict(format="avro", seq="0")
        updated = dict(a, packet_sha256="fresh")
        self.assertEqual(replace("csv", [a, other, b], [b, updated]), [updated, other, b])
        for invalid in ([a], [a, a], [other, b], [a, b, other], [a, dict(b, seq="2")]):
            with self.subTest(rows=invalid), self.assertRaises(ValueError):
                replace("csv", [a, other, b], invalid)

    def test_integer_batches_include_the_other_477_and_the_interface_controls(self):
        folder = HERE / "integer-batches"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "report-owners/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["BOUNDARY_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        for key in ("binary", "library"):
            self.assertNotEqual(runs["candidate"]["runtime"][key], parent["runtime"][key])
        self.assertFalse(self.verify["comparison"](integer_batches=True)[2])
        _, changes, pairs = self.verify["verified"](integer_batches=True)
        self.assertEqual(changes["all"].faster, (102, 116, 174, 116, 214, 95))
        self.assertGreater(changes["all"].delta[1], 0)
        self.assertGreater(changes["all"].delta[5], 0)
        launches = self.verify["cli_history"](through="integer-batches")
        self.assertEqual(len(launches), 25)
        self.assertEqual(launches[-1][0], runs["candidate"]["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](integer_batches=True)
        for text in (
            "24.082950 → 24.238287", "12.818847 → 12.893213", "24.040425 → 24.196054",
            "High-cardinality counts (12)", "0.758256 → 0.739667  9 faster",
            "Five-million-row counts (3)", "0.655579 → 0.640205  3 faster",
            "Other original requests (477)", "23.030667 → 23.202997",
            "144.132203 → 144.039562", "56.989321 → 56.554519",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))


    def test_label_domains_keep_original_workflows_and_supplementary_movements_separate(self):
        folder = HERE / "label-domains"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "report-owners/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["BOUNDARY_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        for key in ("binary", "library"):
            self.assertNotEqual(runs["candidate"]["runtime"][key], parent["runtime"][key])
        self.assertFalse(self.verify["comparison"](label_domains=True)[2])
        _, changes, pairs = self.verify["verified"](label_domains=True)
        self.assertEqual(changes["all"].faster, (90, 182, 159, 140, 207, 103))
        self.assertLess(changes["all"].delta[1], 0)
        self.assertGreater(changes["all"].delta[5], 0)
        launches = self.verify["cli_history"](through="label-domains")
        self.assertEqual(len(launches), 24)
        self.assertEqual(launches[-1][0], runs["candidate"]["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](label_domains=True)
        for text in (
            "24.082950 → 24.167929", "12.818847 → 12.806662", "24.040425 → 24.125701",
            "4.423330 → 4.402272  32 faster", "1.240912 → 1.225951  2 faster",
            "791 engine  0.709271 → 0.690813", "791 engine  0.688915 → 0.687867",
            "144.132203 → 143.397455", "56.989321 → 56.222807",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_key_admission_keeps_the_parent_despite_join_and_engine_gains(self):
        folder = HERE / "key-admission"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "report-owners/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["BOUNDARY_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        for key in ("binary", "library"):
            self.assertNotEqual(runs["candidate"]["runtime"][key], parent["runtime"][key])
        self.assertFalse(self.verify["comparison"](key_admission=True)[2])
        _, changes, pairs = self.verify["verified"](key_admission=True)
        self.assertEqual(changes["all"].faster, (103, 237, 251, 211, 307, 154))
        for group in ("all", "matched", "prepared"):
            self.assertLess(changes[group].delta[1], 0)
        self.assertGreater(changes["all"].delta[0], 0)
        self.assertGreater(changes["all"].delta[-1], 0)
        self.assertLess(changes["prepared"].delta[-1], 0)
        joins = [(r, a, b) for r, a, b in pairs
                 if r["role"] != "interface" and r["family"] in {"joins", "multiway_joins"}]
        self.assertEqual(len(joins), 102)
        self.assertEqual(sum(b[1] < a[1] for _, a, b in joins), 58)
        self.assertLess(sum(b[1] - a[1] for _, a, b in joins), 0)
        scale = [(r["seq"], b[1] < a[1]) for r, a, b in joins if r["profile"] == "scale"]
        self.assertEqual(scale, [("759", True), ("762", True), ("791", True)])
        launches = self.verify["cli_history"](through="key-admission")
        self.assertEqual(len(launches), 22)
        self.assertEqual(launches[-1][0], runs["candidate"]["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](key_admission=True)
        for text in (
            "24.082950 → 24.109531", "12.818847 → 12.754966", "24.040425 → 24.067221",
            "4.423330 → 4.364713  58 faster", "1.240912 → 1.203741  3 faster",
            "791 engine  0.709271 → 0.685284", "791 engine  0.688915 → 0.692980",
            "144.132203 → 143.001430", "125.108274 → 123.883634",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_report_owners_improve_setup_preserve_native_binaries_and_keep_original_parent(self):
        folder = HERE / "report-owners"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "unique-positions/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["POSITION_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        self.assertEqual(runs["candidate"]["runtime"], parent["runtime"])
        self.assertEqual(runs["controls"], 560)
        self.assertEqual(runs["checks"]["matrices"], dict(ran=14, reported_skips=0))
        self.assertEqual(runs["checks"]["wheel_declarations"]["pairs"], 18)
        self.assertTrue(self.verify["comparison"](report_owners=True)[2])
        _, changes, pairs = self.verify["verified"](report_owners=True)
        self.assertEqual(changes["all"].faster, (485, 172, 211, 215, 142, 449))
        self.assertEqual(runs["checks"]["new"], dict(ran=48, reported_skips=0))
        for group in ("all", "matched", "prepared"):
            self.assertLess(changes[group].delta[0], 0)
            self.assertGreater(changes[group].delta[1], 0)
            self.assertLess(changes[group].delta[-1], 0)
        frames = [(a, b) for r, a, b in pairs if r["surface"] == "dataframe"]
        self.assertEqual(len(frames), 459)
        self.assertEqual(sum(b[0] < a[0] for a, b in frames), 458)
        launches = self.verify["cli_history"](through="report-owners")
        self.assertEqual(len(launches), 21)
        self.assertEqual(launches[-1][0], parent["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](report_owners=True)
        for text in (
            "8.488534 → 8.097513", "24.410754 → 24.082950", "24.365097 → 24.040425",
            "12.761986 → 12.818847", "8.278287 → 7.906555", "17.968 → 17.173 ms",
            "144.646914 → 144.132203", "19.737449 → 18.891936  1118 faster",
            "69.909749 → 69.965913", "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_unique_positions_preserve_the_paired_join_controls_and_vortex_regressions(self):
        folder = HERE / "unique-positions"
        runs = json.loads((folder / "runs.json").read_bytes())
        parent = json.loads((HERE / "shared-members/runs.json").read_bytes())["candidate"]
        self.assertEqual(runs["retained_record"], self.verify["MEMBER_RUNS"])
        self.assertEqual(runs["parent"]["revision"], parent["revision"])
        for key in ("binary", "library"):
            self.assertNotEqual(runs["candidate"]["runtime"][key], parent["runtime"][key])
        self.assertTrue(self.verify["comparison"](unique_positions=True)[2])
        _, changes, pairs = self.verify["verified"](unique_positions=True)
        self.assertEqual(changes["all"].faster, (321, 371, 372, 367, 368, 372))
        for index in (1, -1):
            self.assertLess(changes["all"].delta[index], 0)
            self.assertLess(changes["matched"].delta[index], 0)
            self.assertGreater(changes["prepared"].delta[index], 0)
        joins = [(r, a, b) for r, a, b in pairs
                 if r["role"] != "interface" and r["family"] in {"joins", "multiway_joins"}]
        self.assertEqual(len(joins), 102)
        self.assertEqual(sum(b[1] < a[1] for _, a, b in joins), 81)
        self.assertGreater(sum(b[1] - a[1] for _, a, b in joins), 0)
        scale = [(r["seq"], b[1] < a[1]) for r, a, b in joins if r["profile"] == "scale"]
        self.assertEqual(scale, [("759", True), ("762", True), ("791", False)])
        launches = self.verify["cli_history"](through="unique-positions")
        self.assertEqual(len(launches), 20)
        self.assertEqual(launches[-1][0], runs["candidate"]["runtime"]["binary"])
        self.assertEqual(launches[-1][2], [b[2] for row, _, b in pairs if row["surface"] == "cli_sql"])
        report = self.verify["report"](unique_positions=True)
        for text in (
            "24.481609 → 24.410754", "12.762638 → 12.761986", "24.438999 → 24.365097",
            "4.353761 → 4.393050  81 faster", "1.180632 → 1.226143  2 faster",
            "791 engine  0.633769 → 0.692087", "791 engine  0.633713 → 0.688580",
            "144.653144 → 144.646914", "124.742940 → 124.781015",
            "Supplementary inputs identical to the paired parent (80/80)",
        ):
            self.assertIn(text, report)
        self.assertIn(report.split("\n\n")[0], (folder / "README.md").read_text(encoding="utf8"))

    def test_current_reader_files_are_checked_against_the_paired_build(self):
        _, _, previous = self.verify["_supplemental_parent"]("nullable-matches")
        with (HERE / "nullable-matches/candidate/sources.csv").open(encoding="utf8", newline="") as f:
            rows = list(csv.DictReader(f))
        check = self.verify["_same_files"]
        check(previous, list(reversed(rows)))
        for field in ("original_ipc_sha256", "sha256", "rows", "bytes", "profile"):
            broken = deepcopy(rows)
            next(r for r in broken if r["format"] == "direct-vortex")[field] = "0"
            with self.subTest(field=field), self.assertRaises(ValueError):
                check(previous, broken)
        for missing in (rows[1:], rows + rows[:1]):
            with self.assertRaises(ValueError):
                check(previous, missing)

    def test_worker_comparison_rejects_an_outdated_or_mixed_reader_control(self):
        folder = HERE / "worker-grants/candidate"
        with (folder / "formats.csv").open(encoding="utf8", newline="") as f:
            rows = list(csv.DictReader(f))
        with (folder / "source-workers.csv").open(encoding="utf8", newline="") as f:
            lanes = list(csv.DictReader(f))
        read = self.verify["_supplemental_parent"]
        prior, workers, _ = read("worker-grants")
        compare = self.verify["compare_readers"]
        groups = compare(prior, workers, rows, lanes)
        self.assertEqual({k: len(v) for k, v in groups.items()},
                         dict.fromkeys(("orc", "avro", "csv", "direct-vortex"), 159))
        with (HERE / "selected-codes/candidate/source-workers.csv").open(encoding="utf8", newline="") as f:
            stale = list(csv.DictReader(f))
        self.assertEqual(sum(x["source_workers"] != y["source_workers"]
                             for x, y in zip(stale, workers, strict=True)), 53)
        with self.assertRaises(ValueError):
            compare(prior, stale, rows, lanes)
        for changed in (dict(data_read_bytes="-1"), dict(packet_sha256=prior[1]["packet_sha256"]),
                        dict(rows="1"), dict(rows_decoded="0")):
            with self.assertRaises(ValueError):
                compare(prior, workers, [dict(rows[0], **changed), *rows[1:]], lanes)

    def test_setup_diagnostic_checks_all_answers_and_declarations_outside_scoring(self):
        folder = HERE / "setup-profile"
        profile = runpy.run_path(str(folder / "verify_profile.py"))
        retained, requests, costs = profile["verified"]()
        self.assertEqual((len(retained), len(requests), len(costs)), (489, 138, 444))
        self.assertEqual(sum(bool(r["engine_ns"]) for r in requests), 132)
        original, formats = profile["parent"]()
        for i, key in ((1, "actual"), (2, "trace"), (0, "job"), (0, "packet"),
                       (108, "declaration"), (112, "engine_ns"), (120, "actual"), (0, "call_ns")):
            changed = deepcopy(requests)
            changed[i][key] = "1" if key.endswith("_ns") else "0" * 64
            if key == "trace":
                changed[i][key] = requests[0][key]
            with self.assertRaises(ValueError, msg=key):
                profile["check_requests"](changed, original, formats)
        parts = profile["rows"](folder / "components.csv", profile["COMPONENTS"])
        for invalid in (parts[:-1], [*parts, parts[0]], [dict(parts[0], module="-1"), *parts[1:]],
                        [dict(parts[0], collect_calls="1"), *parts[1:]],
                        [dict(parts[0], compile_query=parts[0]["ns"]), *parts[1:]],
                        [dict(parts[0], observer="0"), *parts[1:]]):
            with self.assertRaises(ValueError):
                profile["check_components"](requests, invalid)
        document = (folder / "README.md").read_text(encoding="utf8")
        for table in profile["report"]().split("\n\n"):
            self.assertIn(table, document)

    def test_workflow_uses_all_489_slots_once_and_keeps_the_engine_increase(self):
        current, changes, pairs = self.verify["verified"]()
        self.assertEqual(len(pairs), 489)
        self.assertEqual(changes["dataframe"].faster[0], 458)
        self.assertEqual(changes["all"].faster[-1], 447)
        self.assertLess(changes["all"].delta[-1], 0)
        self.assertGreater(changes["interface"].delta[-1], 0)
        for i, delta in enumerate(changes["all"].delta):
            self.assertEqual(delta, sum(changes[name].delta[i] for name in ("matched", "prepared", "interface")))
        for name in ("matched", "prepared"):
            self.assertGreater(changes[name].delta[1], 0)
            self.assertLess(changes[name].delta[-1], 0)
        self.assertIsNone(current["polars-arrow-ipc"][1])
        report = self.verify["report"](regressions=True)
        table = report.split("\n\n")[0]
        self.assertIn(table, (HERE / "README.md").read_text(encoding="utf8"))
        self.assertEqual(table.count("Unavailable"), 2)
        self.assertNotIn("Polars IPC", table)
        self.assertIn("795 parquet join Public `collect()` +", report)
        self.assertIn("735 arrow-ipc distinct Engine execution +", report)
        self.assertNotIn("direct-vortex window Engine execution +", report)
