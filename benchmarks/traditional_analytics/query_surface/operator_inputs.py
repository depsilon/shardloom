# SPDX-License-Identifier: Apache-2.0
"""Inspect frozen logical inputs or existing reports without running either query engine.

These are observations about selected fixture populations. Physical layout,
credit and validity proofs still have to come from the bound provider.
"""
import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path

from .datasets import DatasetSpec, RowGenerator, layout_indices


def window_runs(rows, descending):
    """Maximal nondecreasing runs within each partition, in requested order."""
    last = {}
    spans = Counter()
    for partition, value in rows:
        prior = last.get(partition)
        if prior is None:
            length = 1
        else:
            previous, length = prior
            if (value > previous if descending else value < previous):
                spans[length] += 1
                length = 1
            else:
                length += 1
        last[partition] = value, length
    spans.update(length for _, length in last.values())
    return {
        "partitions": len(last),
        "runs": sum(spans.values()),
        "longest": max(spans, default=0),
        "rows_in_runs_of_eight_or_more": sum(size * n for size, n in spans.items() if size >= 8),
    }


def set_seams(pairs, rows):
    """Count keys present on both sides of a proposed midpoint cut."""
    left, right = set(), set()
    visits = 0
    for key in pairs:
        (left if visits < rows // 2 else right).add(key)
        visits += 1
    if visits != rows:
        raise ValueError("incomplete key population")
    return {"first_half": len(left), "second_half": len(right), "shared": len(left & right)}


def group_seams(pairs, rows):
    """Check the high-key domain and count non-null observations per group."""
    # One byte per possible key. Low bits give physical halves visited.
    # The next two bits saturate after two non-null observations.
    states = bytearray(rows)
    visits = 0
    for key, value in pairs:
        if type(key) is not int or not 0 <= key < rows:
            raise ValueError("invalid high-key domain")
        state = states[key] | (1 if visits < rows // 2 else 2)
        if value is not None and state < 8:
            state += 4
        states[key] = state
        visits += 1
    if visits != rows:
        raise ValueError("incomplete group population")
    counts = Counter(states)
    return {
        "distinct": rows - counts[0],
        "shared": sum(count for state, count in counts.items() if state & 3 == 3),
        "empty": sum(counts[k] for k in (1, 2, 3)),
        "singleton": sum(counts[k] for k in (5, 6, 7)),
        "multiple": sum(counts[k] for k in (9, 10, 11)),
    }


def source_indices(spec, layout, fact):
    """Check the fixture enumerator instead of inferring order from a name."""
    if layout not in ("sorted", "shuffled"):
        raise ValueError("unreviewed source layout")
    indices = layout_indices(spec, "fact", layout)
    if len(indices) != spec.fact_rows:
        raise ValueError("incomplete fixture indices")
    seen = bytearray(len(indices))
    for at, index in enumerate(indices):
        if type(index) is not int or not 0 <= index < len(indices) or seen[index]:
            raise ValueError("fixture must enumerate every row once")
        seen[index] = 1
        if layout == "sorted" and (index != at or fact.value(index, "row_id") != at):
            raise ValueError("expected strictly increasing fixture identifiers")
    return indices


def input_facts(spec, layout, cells, requests):
    fact = RowGenerator(spec, "fact")
    facts = {}
    # Window calls with the same partition and order share this proof.
    windows = sorted({
        (cells[k]["partition"], cells[k]["reverse"])
        for k in requests if k in ("window", "window_row_number", "window_lag", "window_lead")
    })
    if not windows:
        raise ValueError("missing frozen window declarations")
    if any(cells[k]["scope"] != "population" for k in requests if k.startswith("window")):
        raise ValueError("expected all rows for window inspection")
    indices = source_indices(spec, layout, fact)
    for key, descending in windows:
        if key in facts:
            raise ValueError("conflicting window orders for the same partition")
        if layout == "sorted":
            # The generator assigns row_id from the original index.
            facts[key] = "one strictly ordered source"
            continue
        rows = ((fact.value(i, key), fact.value(i, "row_id")) for i in indices)
        facts[key] = window_runs(rows, descending)
    for query in ("set_except_reduction", "set_intersect_reduction"):
        if query not in requests:
            continue
        cell = cells[query]
        if (cell["scope"], cell["right_scope"]) != ("population", "broad"):
            raise ValueError("expected population and broad subset")
        # In these cases the second input is a subset of the first.
        # If a left key occurs in both halves, left-side sealing alone
        # cannot retire it at this cut, even with exact statistics.
        keys = ((fact.value(i, cell["key"]), fact.value(i, cell["arg"])) for i in indices)
        facts[query] = set_seams(keys, spec.fact_rows)
    groups = ("high_cardinality_group", "deviation_reduction")
    if requests.intersection(groups):
        for query in requests.intersection(groups):
            cell = cells[query]
            if cell["function"] != ("count" if query == "high_cardinality_group" else "stddev_pop"):
                raise ValueError("unexpected ranked reducer")
            if (cell["scope"], cell["key"], cell["arg"], cell["expression"], cell["rank"]) != (
                "population", "high_key", "optional_value", "direct", True
            ):
                raise ValueError("unexpected high-cardinality grouping")
        keys = ((fact.value(i, "high_key"), fact.value(i, "optional_value")) for i in indices)
        facts["ranked_groups"] = group_seams(keys, spec.fact_rows)
    return facts


def text_layout(report, identities):
    """Summarize a complete, hash-matched physical inspection without inferring query coverage."""
    if (len(identities) != 1 or len(identities[0]) != 64
            or any(c not in "0123456789abcdef" for c in identities[0])
            or report["artifact"]["sha256"] != "sha256:" + identities[0]):
        raise ValueError("expected the frozen Vortex fact file")
    if (report["schema_version"] != "shardloom_physical_encoding_inventory_v1"
            or report["complete_flat_inspection"] is not True
            or report["all_referenced_segments_are_flat"] is not True
            or report["non_flat_segment_reference_count"] != 0
            or report["external_engine_invoked"] is not False
            or report["fallback_attempted"] is not False):
        raise ValueError("incomplete or foreign physical inspection")
    occurrences = {}
    for column in report["columns"]:
        if column["column_path"] != ["unicode_text"]:
            continue
        path = tuple(column["auxiliary_path"])
        count = column["flat_references"]
        ids = column["encoding_ids"]
        if (path in occurrences or path not in ((), ("values",), ("zones",))
                or type(count) is not int or count < 1
                or not isinstance(ids, list) or not ids
                or any(not isinstance(code, str) or not code for code in ids)):
            raise ValueError("unexpected physical reference")
        occurrences[path] = count, sorted(ids)
    if () not in occurrences or ("values",) not in occurrences:
        raise ValueError("expected separate row and value references")
    return {
        "provider": report["provider_version"],
        "column": occurrences[()],
        "values": occurrences[("values",)],
        "zones": occurrences.get(("zones",)),
    }


def read_manifest(frozen):
    raw = (frozen / "requests.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != "74a9656e2617bd6401a7171b0f16322806ec24c078a4403f7369629f9d5aad1d":
        raise ValueError("unexpected frozen declarations")
    return json.loads(raw)


def inspect_text(root, directory):
    frozen = root / "docs/benchmarks/native-requests-2026-12-13"
    manifest = read_manifest(frozen)
    if manifest["queries"]["string_filter"]["cell"]["arg"] != "unicode_text":
        raise ValueError("unexpected text filter field")
    return {
        key: text_layout(
            json.loads((directory / f"{key}-fact-00000.json").read_text(encoding="utf-8")),
            value["sha256"]["vortex"]["fact"],
        )
        for key, value in manifest["profiles"].items()
    }


def inspect(root):
    frozen = root / "docs/benchmarks/native-requests-2026-12-13"
    manifest = read_manifest(frozen)
    cells = {key: query["cell"] for key, query in manifest["queries"].items() if "cell" in query}
    profiles = {}
    observations = (frozen / "observations.csv").read_bytes()
    if hashlib.sha256(observations).hexdigest() != manifest["observations_sha256"]:
        raise ValueError("frozen request inventory changed")
    for row in csv.DictReader(observations.decode("utf-8").splitlines()):
        profiles.setdefault(row["profile"], set()).add(row["query"])
    if set(profiles) != set(manifest["profiles"]):
        raise ValueError("frozen profile inventory changed")
    return {
        key: input_facts(DatasetSpec(**value["spec"]), value["layout"], cells, profiles[key])
        for key, value in manifest["profiles"].items()
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory-dir", type=Path, help="read existing physical reports only")
    args = parser.parse_args()
    repo = Path(__file__).resolve().parents[3]
    facts = inspect_text(repo, args.inventory_dir) if args.inventory_dir else inspect(repo)
    print(json.dumps(facts, indent=2, sort_keys=True))
