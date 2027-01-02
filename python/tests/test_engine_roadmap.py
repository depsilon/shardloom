# SPDX-License-Identifier: Apache-2.0
"""Check the review crosswalk and recompute its figures from archived observations."""

from collections import Counter
import csv
import json
from pathlib import Path
import re
import unittest


DOCS = Path(__file__).resolve().parents[2] / "docs"
ARCHITECTURE = DOCS / "architecture"
ROADMAP = ARCHITECTURE / "engine-to-production-roadmap-2027-01-01.md"
VORTEX_REVIEW = ARCHITECTURE / "vortex-compute-review-2027-01-02.md"
ARCHIVE = DOCS / "benchmarks/overall-workload-2026-12-22"


def table(text, heading):
    """Read one named Markdown table without accepting a later table as a substitute."""
    header, divider, *rows = text[text.index("| " + heading + " |"):].split("\n\n", 1)[0].splitlines()
    if not divider.startswith("| ---"):
        raise ValueError(f"missing divider for {heading}")
    for row in rows:
        if not row.startswith("| ") or not row.endswith(" |") or row.count("|") != header.count("|"):
            raise ValueError(f"invalid row in {heading}")
        yield [cell.strip() for cell in row[1:-1].split("|")]


class EngineRoadmapTests(unittest.TestCase):
    def check_local_references(self, text, source):
        targets = re.findall(r"\[[^\]]+\]\(([^)]+)\)", text)
        local = [target for target in targets if not target.startswith("https://")]
        self.assertTrue(local, text)
        for target in local:
            with self.subTest(reference=target):
                path, _, fragment = target.partition("#")
                resolved = ((source.parent / path) if path else source).resolve(strict=True)
                self.assertTrue(resolved.is_relative_to(DOCS.parent))
                self.assertTrue(resolved.is_file())
                if fragment:
                    headings = re.findall(r"^#+ (.+)$", resolved.read_text(encoding="utf-8"), re.M)
                    self.assertIn(fragment, [title.lower().replace(" ", "-") for title in headings])

    def test_every_review_section_has_one_owner_and_competitive_gates_are_distinct(self):
        roadmap = ROADMAP.read_text(encoding="utf-8")
        sections = list(table(roadmap, "Review sections"))
        self.assertEqual([row[0] for row in sections], [str(i) for i in range(1, 44)])
        for number, owner, control in sections:
            with self.subTest(section=number):
                self.assertTrue(control)
                self.check_local_references(owner, ROADMAP)
                if "](" in control:
                    self.check_local_references(control, ROADMAP)
        plan = (ARCHITECTURE / "phased-execution-plan.md").read_text(encoding="utf-8")
        current = plan.split("### Current execution\n", 1)[1]
        self.assertIn(ROADMAP.name, current.split("### Remaining work", 1)[0])
        gates = current.split("### Competitive Engine Track\n", 1)[1].split("### ", 1)[0]
        self.assertEqual([key for key, _ in table(gates, "Gate")],
                         [f"CG-{n}" for n in range(1, 24)])

    def test_format_review_tracks_ownership_and_the_saved_ranked_payloads(self):
        roadmap = ROADMAP.read_text(encoding="utf-8")
        heading = "### Shared decisions and format responsibilities"
        self.assertEqual(roadmap.count(heading), 1)
        review = roadmap.split(heading, 1)[1].split("\n## ", 1)[0]
        self.check_local_references(review, ROADMAP)
        self.assertEqual([row[0] for row in table(review, "Boundary")], [
            "Metadata", "Pruning and retrieval", "Compression and physical values",
            "Writing and publication",
        ])
        self.assertEqual([row[0] for row in table(review, "Classification")], [
            "Physically necessary", "Reusable computational kernel",
            "Duplicated optimization decision", "Historical execution path",
        ])
        link = f"{ROADMAP.name}#shared-decisions-and-format-responsibilities"
        plan = (ARCHITECTURE / "phased-execution-plan.md").read_text(encoding="utf-8")
        for start in ("**5H.**", "**7C · P1.**"):
            item = plan.split(start, 1)[1].split("\n  - **", 1)[0]
            self.assertIn(link, item)
        series = ARCHITECTURE / "universal-execution-efficiency-2027-01-01.md"
        self.assertIn(link, series.read_text(encoding="utf-8"))

        # The earlier Parquet run used whole groups. Compare a single library
        # across all four inputs and use the Vortex sort payload observation.
        inputs = {"Parquet": "parquet", "Vortex": "vortex", "ORC": "orc", "Arrow IPC": "ipc"}
        controls = ["clustered_w64_k4_o3", "scattered_w64_k4_o3"]
        source = DOCS / "benchmarks/evidence/physical-parity-2027-01-01/ranked.csv"
        saved = {}
        with source.open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                if row["binding"] != "1cdebf09ac05" or row["control"] not in controls:
                    continue
                key = row["provider"], row["control"]
                self.assertNotIn(key, saved)
                self.assertEqual(row["output_rows"], "4")
                if row["provider"] == "vortex":
                    field = "sort_payload_delivered_rows"
                else:
                    self.assertEqual(row["native_source_ranked_rank_rows"], "65536")
                    self.assertEqual(row["native_source_ranked_selected_rows"], "7")
                    field = "native_source_ranked_payload_rows"
                saved[key] = int(row[field])
        self.assertEqual(len(saved), 8)
        reported = list(table(review, "Input"))
        self.assertCountEqual([name for name, *_ in reported], inputs)
        for name, clustered, scattered, obligation in reported:
            self.assertTrue(obligation)
            self.assertEqual([clustered, scattered],
                             [f"{saved[inputs[name], case]:,}" for case in controls])

    def test_pre_version_optimization_precedes_independent_acceptance(self):
        plan = (ARCHITECTURE / "phased-execution-plan.md").read_text(encoding="utf-8")
        current = plan.split("### Current execution\n", 1)[1].split("### Remaining work", 1)[0]
        order = list(table(current, "Dependency order"))
        self.assertEqual([row[0].split(".", 1)[0] for row in order],
                         [str(i) for i in range(1, 8)] + ["Continuous"])
        self.assertIn("9A", order[0][1])
        self.assertIn("[8E]", order[3][1])
        self.assertIn("[9A–9C]", order[4][1])
        for doc, start, end in (
            (plan, "### Shared engine optimization before the next version bump",
             "### Competitive and production acceptance"),
            (ROADMAP.read_text(encoding="utf-8"), "## 8E Make the shared engine faster",
             "## 9A Correctness"),
        ):
            self.assertEqual(doc.count(start), 1)
            self.assertLess(doc.index(start), doc.index(end))
            gate = doc[doc.index(start):doc.index(end)]
            self.assertIn("P0", gate)
            self.assertIn("strongest comparable", gate)
            self.assertIn("shared-computation-2027-01-01/retrials.md)", gate)
            self.assertIn(f"]({VORTEX_REVIEW.name})", gate)
            self.assertIn("9A", gate)
            self.assertIn("separately authorized", gate)

    def test_vortex_review_points_to_real_owners_and_upstream_evidence(self):
        review = VORTEX_REVIEW.read_text(encoding="utf-8")
        self.check_local_references(review, VORTEX_REVIEW)
        inventory = (ARCHITECTURE / "vortex-public-api-inventory.md").read_text(encoding="utf-8")
        self.assertIn(f"]({VORTEX_REVIEW.name})", inventory)
        self.assertIn("shared-computation-2027-01-01/retrials.md)", review)
        self.assertIn("github.com/depsilon/shardloom/pull/2003)", review)
        for tag in ("blob/0.7.0/", "releases/tag/0.97.0", "releases/tag/0.98.0",
                    "releases/tag/0.99.0"):
            self.assertIn(f"github.com/vortex-data/vortex/{tag}", review)

    def test_all_required_categories_have_explicit_candidate_evidence(self):
        declarations = json.loads((DOCS / "release/production-certification-workloads.json")
                                  .read_text(encoding="utf-8"))
        rows = list(table(ROADMAP.read_text(encoding="utf-8"), "Declaration key"))
        self.assertCountEqual([key for key, _, _ in rows],
                              [f"`{key}`" for key in declarations["required_evidence_keys"]])
        # Intake is historical. Later promotions require their own release evidence.
        self.assertEqual(Counter(status for _, status, _ in rows), {"Scoped pass": 7, "Blocked": 3})
        self.assertTrue(all(evidence for _, _, evidence in rows))

    def test_saved_comparisons_match_the_same_complete_population(self):
        roadmap = ROADMAP.read_text(encoding="utf-8")
        scorecard = list(table(roadmap, "Whole-workflow measure"))
        self.assertEqual(len(scorecard), len({row[0] for row in scorecard}))
        population = None
        for column, archive in enumerate(("shared-sealed-dimension-matches",
                                          "shared-representation-parity"), 1):
            with self.subTest(archive=archive):
                with (ARCHIVE / archive / "cases.csv").open(encoding="utf-8", newline="") as source:
                    rows = list(csv.DictReader(source))
                self.assertEqual(len(rows), 111)
                identity = [(r["workload"], r["profile"], r["case"], r["sql_sha256"],
                             r["common"], r["budget_mib"]) for r in rows]
                self.assertEqual(len(set(identity)), 111)
                if population is None:
                    population = identity
                self.assertEqual(population, identity)
                common = [r for r in rows if r["common"] == "True"]
                tpch = [r for r in common if r["suite"] == "TPC-H"]
                other = [r for r in common if r["suite"] != "TPC-H"]
                self.assertEqual((len(common), len(tpch), len(other)), (109, 21, 88))

                def elapsed(r, engine="ShardLoom"):
                    return int(r[engine + "_sql_to_arrow_ns"])

                def gap(r):
                    return elapsed(r) - elapsed(r, "DuckDB")

                def ratio(group, engine):
                    return sum(map(elapsed, group)) / sum(elapsed(r, engine) for r in group)

                expected = {f"Ratio to {name}": f"{ratio(common, name):.3f}×"
                            for name in ("DuckDB", "DataFusion", "Polars")}
                expected["TPC-H ratio to DuckDB"] = f"{ratio(tpch, 'DuckDB'):.3f}×"
                expected["Faster than DuckDB"] = f"{sum(gap(r) < 0 for r in common)}/109"
                for name, group in (("all common", common), ("other cases", other)):
                    slower = sum(elapsed(r) > 2 * elapsed(r, "DuckDB") for r in group)
                    expected[f"Above twice DuckDB, {name}"] = f"{slower}/{len(group)}"
                for name, group in (("TPC-H", tpch), ("Other cases,", other),
                                    ("All common cases,", common)):
                    expected[f"{name} net difference from DuckDB"] = f"{sum(map(gap, group)) / 1e6:+.0f} ms"
                self.assertEqual({row[0]: row[column] for row in scorecard}, expected)
                if column == 1:
                    families = Counter()
                    for row in common:
                        families[row["focus"]] += gap(row)
                    self.assertCountEqual(
                        [(name, int(value.replace("−", "-")))
                         for name, value, _ in table(roadmap, "Saved G223 family")],
                        [(name, round(value / 1e6)) for name, value in families.items()],
                    )
