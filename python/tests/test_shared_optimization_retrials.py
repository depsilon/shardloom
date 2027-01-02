# SPDX-License-Identifier: Apache-2.0
"""Reproduce the 8E queue from saved observations without running a workload."""

import csv
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "benchmarks/traditional_analytics"), str(ROOT / "scripts")]

from query_surface.overall_workload import packet, report, score

ARCHIVE = ROOT / "docs/benchmarks/overall-workload-2026-12-22"
EVIDENCE = ROOT / "docs/benchmarks/evidence/shared-computation-2027-01-01"
CONTROL = "shared-sealed-dimension-matches"
COLUMNS = ["trial", "revision", "parent", "recorded_outcome", "review",
           "parquet_engine_delta_ns", "vortex_engine_delta_ns"]
# Decisions preserved in prose outside the archive's change table.
QUALIFICATIONS = {
    "bound-decimals": "disturbed",
    "bound-decimals-isolated": "Parquet only",
    "relational": "89 comparable",
    "join-demand": "110 comparable",
    "bounded-inputs": "incomplete, coverage later retained",
    "shared-ranges": "incomplete, coverage exception",
    "selected-text": "incomplete",
    "sliced-frames": "incomplete parent, coverage recovered",
    "selected-decimal-reductions": "inconclusive",
    "signed-membership": "promoted by exception",
}


def cases(name):
    with (ARCHIVE / name / "cases.csv").open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def population(rows):
    return [(packet.key(r), r["sql_sha256"], r["family"], r["suite"]) for r in rows]


def totals(rows, prefix, cast):
    """Restore only the independently verified cast, never a missing measurement."""
    recorded = {packet.key(r): dict(status=r[prefix + "_status"], detail=r[prefix + "_detail"])
                for r in rows}
    special = report.verified_cast_clocks(dict(rows=recorded, verified_cast=cast))
    engine, workflow = special["engine_ns"], special["sql_to_arrow_ns"]
    for row in rows:
        if row[prefix + "_status"] == "pass":
            ns = int(row[prefix + "_engine_ns"])
            declare, collect, export, total = (int(row[prefix + "_" + c]) for c in score.CLOCKS)
            if not 0 <= ns <= collect or min(declare, export) < 0 or declare + collect + export != total:
                raise ValueError("invalid archived clocks")
            engine += ns
            workflow += total
    return engine, workflow


class SharedOptimizationRetrialTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.runs = {p.parent.name: json.loads(p.read_text(encoding="utf-8"))
                    for p in ARCHIVE.glob("*/environment.json")}
        cls.runs["."] = json.loads((ARCHIVE / "environment.json").read_text(encoding="utf-8"))
        cls.control = cls.runs[CONTROL]
        cls.order = population(cases(CONTROL))
        with (EVIDENCE / "retrials.csv").open(encoding="utf-8", newline="") as stream:
            reader = csv.DictReader(stream)
            if reader.fieldnames != COLUMNS:
                raise ValueError("unexpected 8E inventory columns")
            cls.inventory = list(reader)

    def clocks(self, name):
        env = self.runs[name]
        rows = cases(name)
        self.assertEqual(population(rows), self.order)
        self.assertEqual(env["comparison"]["protocol"], score.protocol_for(None))
        self.assertEqual(env["vortex"]["comparison"]["protocol"], score.protocol_for("vortex"))
        self.assertEqual(env["vortex"]["manifest_sha256"], self.control["vortex"]["manifest_sha256"])
        for field in ("source", "tree", "library_sha256", "cli_sha256", "package"):
            self.assertEqual(env["engines"]["ShardLoom"]["build"][field], env["vortex"]["build"][field])
        parquet = totals(rows, "ShardLoom", env["decision"]["candidate_cast"])
        self.assertEqual(parquet[1], env["decision"]["candidate_ns"])
        if any(r["Vortex_status"] in ("timeout", "error") for r in rows):
            return None
        return parquet, totals(rows, "Vortex", env["vortex"]["verified_cast"])

    def test_every_loss_preserves_its_real_parent_and_qualification(self):
        archive = (ARCHIVE / "README.md").read_text(encoding="utf-8")
        table = archive.split("| Change | Parent |", 1)[1].split("\n\n", 1)[0]
        outcomes = dict(re.findall(r"^\| \[.*?\]\(([^/]+)/README.md\).*?\| ([^|]+?) \|$", table, re.M))
        drops = {k for k, v in self.runs.items() if v.get("decision", {}).get("decision") == "drop"}
        readers = {k for k, v in self.runs.items() if "Candidate" in v and
                   re.search(r"^\*\*Drop\b", (ARCHIVE / k / "README.md").read_text(encoding="utf-8"), re.M)}
        self.assertEqual((len(drops), len(readers)), (106, 3))
        self.assertCountEqual([r["trial"] for r in self.inventory], drops | readers)
        self.assertEqual(len(set(self.order)), 111)
        for row in self.inventory:
            name = row["trial"]
            with self.subTest(trial=name):
                env, parent = self.runs[name], self.runs[row["parent"]]
                self.assertNotIn("observation", env)
                self.assertEqual(list(row), COLUMNS)
                self.assertNotIn(None, row.values())
                if name in readers:
                    self.assertEqual(env["input"], "vortex")
                    target = parent.get("Candidate", parent.get("vortex"))
                    self.assertEqual(env["Parent"]["receipt_sha256"], target["receipt_sha256"])
                    self.assertEqual(row["revision"], env["Candidate"]["build"]["source"])
                    outcome, status, deltas = "Vortex only drop", "Vortex only", ("", "")
                else:
                    self.assertEqual(row["revision"], env["engines"]["ShardLoom"]["build"]["source"])
                    self.assertEqual(env["parent_sha256"], parent["engines"]["ShardLoom"]["receipt_sha256"])
                    outcome = outcomes.get(name, "Drop")
                    status, deltas = self.screen(name, row["parent"], outcome)
                self.assertEqual((row["recorded_outcome"], row["review"]), (outcome, status))
                self.assertEqual(tuple(row[key] for key in COLUMNS[-2:]), deltas)

    def screen(self, name, parent, outcome):
        env, prior = self.runs[name], self.runs[parent]
        verdict = env["decision"]
        self.assertGreater(verdict["delta_ns"], 0)
        if "vortex" not in env:
            self.assertEqual(verdict["cases"], {"relational": 89, "join-demand": 110}.get(name, 111))
            return QUALIFICATIONS[name], ("", "")
        before, after = self.clocks(parent), self.clocks(name)
        if before is None or after is None:
            self.assertTrue(QUALIFICATIONS[name].startswith("incomplete"))
            return QUALIFICATIONS[name], ("", "")
        self.assertEqual(verdict["cases"], 111)
        self.assertEqual(verdict["parent_cast"], prior["decision"]["candidate_cast"])
        self.assertEqual(verdict["parent_ns"], before[0][1])
        self.assertEqual(verdict["delta_ns"], after[0][1] - before[0][1])
        if (env["comparison"] != prior["comparison"]
                or env["vortex"]["comparison"] != prior["vortex"]["comparison"]):
            self.assertNotEqual(env["comparison"]["programs"], prior["comparison"]["programs"])
            self.assertEqual(dict(env["comparison"], programs=prior["comparison"]["programs"]),
                             prior["comparison"])
            return "different program hashes", ("", "")
        self.assertEqual(env["comparison"], self.control["comparison"])
        self.assertEqual(env["vortex"]["comparison"], self.control["vortex"]["comparison"])
        if name == "selected-decimal-reductions":
            return "inconclusive", ("", "")
        parquet, vortex = (new[0] - old[0] for old, new in zip(before, after, strict=True))
        if outcome != "Drop":
            status = "separate disposition"
        elif name in QUALIFICATIONS:
            status = QUALIFICATIONS[name]
        elif parquet > 0 > vortex:
            status = "8E"
        elif after[1][1] < before[1][1]:
            status = "workflow only"
        else:
            status = "other engine result"
        if status == "8E":
            self.assertEqual(after[1][1] >= before[1][1],
                             name in {"shared-parent-suffix-lookup", "shared-ranked-stripe-selection"})
        return status, (str(parquet), str(vortex))

    def test_each_8e_row_names_one_operator_and_preserves_both_engine_deltas(self):
        document = (EVIDENCE / "retrials.md").read_text(encoding="utf-8")
        expected = {row["trial"]: row for row in self.inventory if row["review"] == "8E"}
        self.assertEqual(len(expected), 31)
        found = []
        reference = re.compile(r"\[.+?\]\(\.\./\.\./overall-workload-2026-12-22/([^/]+)/README\.md\)")
        for line in document.splitlines():
            if not line.startswith("| ["):
                continue
            trial, vortex, parquet, owner, check = line.strip("| ").split(" | ")
            name = reference.fullmatch(trial)[1]
            found.append(name)
            self.assertTrue((ARCHIVE / name / "README.md").is_file())
            module = re.fullmatch(r"\[`.+?`\]\((.+?\.rs)\)", owner)[1]
            path = (EVIDENCE / module).resolve()
            self.assertTrue(path.is_file() and path.is_relative_to(ROOT / "shardloom-vortex/src"))
            self.assertTrue(check.strip())
            self.assertEqual(vortex, f"{int(expected[name]['vortex_engine_delta_ns']) / 1e6:.3f}")
            self.assertEqual(parquet, f"{int(expected[name]['parquet_engine_delta_ns']) / 1e6:+.3f}")
        self.assertCountEqual(found, expected.keys())

    def test_incomplete_or_unverified_observations_never_become_zeroes(self):
        rows = cases(CONTROL)
        cast = self.control["vortex"]["verified_cast"]
        special, = [r for r in rows if r["case"] == "monthly_like"]
        for row, column, value in ((special, "Vortex_detail", ""), (rows[0], "Vortex_status", "timeout"),
                                   (rows[0], "Vortex_engine_ns", ""), (rows[0], "Vortex_engine_ns", "-1")):
            original = row[column]
            row[column] = value
            with self.assertRaises(ValueError):
                totals(rows, "Vortex", cast)
            row[column] = original
