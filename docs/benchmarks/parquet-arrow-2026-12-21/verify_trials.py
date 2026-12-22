# SPDX-License-Identifier: Apache-2.0
"""Reconcile saved ShardLoom trials with their actual parent. No queries run."""

import csv
from decimal import Decimal
import hashlib
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path[:0] = [str(HERE.parent), str(ROOT / "benchmarks" / "traditional_analytics")]

import native_request_clocks as clocks
from query_surface.arrow_comparison import packet, report

FILES = {"changes.csv", "formats.csv", "observations.csv", "public-clocks.csv",
         "scale.json", "sources.csv", "work.csv"}
FORMATS = ("orc", "direct-vortex")
STUDIES = {
    "deferred-scalars": ("bounded-key-sums", True),
    "range-ownership": ("bounded-key-sums", False),
    "held-set-consumption": ("range-ownership", False),
    "complete-domain-validation": ("range-ownership", False),
    "indexed-set-input": ("complete-domain-validation", False),
    "ranked-key-sweep": ("indexed-set-input", False),
    "window-partition-histogram": ("ranked-key-sweep", False),
    "borrowed-text-predicate": ("ranked-key-sweep", False),
    "exact-source-intervals": ("ranked-key-sweep", False),
    "ordered-page-cutoff": ("ranked-key-sweep", False),
    "dictionary-consumption": ("ranked-key-sweep", False),
    "scale-intervals-and-ordering": ("dictionary-consumption", False),
    "held-probe-pages": ("scale-intervals-and-ordering", False),
    "mixed-group-intake": ("held-probe-pages", False),
    "ordered-dictionary-payload": ("mixed-group-intake", False),
}


def check(ok, reason):
    if not ok:
        raise ValueError(reason)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read(path):
    return packet.strict_json(path.read_bytes())


def rows(path):
    with path.open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def load(folder, baseline):
    record = read(folder / "runs.json")
    candidate = record["candidate"]
    check(set(candidate["files"]) == FILES, "missing evidence")
    for name, digest in candidate["files"].items():
        check(sha(folder / name) == digest, f"changed {folder.name}/{name}")
    check(record["blocks"] == [26, 489, 159, 159]
          and candidate["attempts"] == candidate["passed"] == candidate["native_no_fallback"] == 833,
          "incomplete results")
    check(record["scale_control"]["portable"] == sha(HERE / "baseline.json"), "wrong comparator")
    scale = read(folder / "scale.json")
    packet.verify(scale)
    check(scale["program"] == candidate["revision"] and scale["tree"] == candidate["tree"]
          and scale["extension_sha256"] == candidate["runtime"]["_native.abi3.so"]
          and scale["completion_sha256"] == candidate["scale_seal"], "wrong scale build")
    for key in ("inputs", "answers", "worker_sha256", "cpu", "architecture", "affinity",
                "contract", "env", "threads", "memory_gb", "python"):
        check(scale[key] == baseline[key], f"scale control differs for {key}")
    return record, scale


def legacy(folder, totals):
    cases = rows(folder / "observations.csv")
    times = rows(folder / "public-clocks.csv")
    columns = clocks.compare(cases, times, rows(clocks.SAVED / "lifecycle.csv"))
    groups = {"all489": [], "matched": [], "prepared": [], "interface": []}
    for row, timing in zip(cases, times, strict=True):
        values = clocks.phases(row, timing)
        groups["all489"].append(values)
        groups[row["role"]].append(values)
    slots = {r["seq"]: r for r in cases if r["role"] == "prepared"}
    remaining = {(fmt, seq) for fmt in FORMATS for seq in slots}
    for row in rows(folder / "formats.csv"):
        fmt, seq = row["format"], row["seq"]
        check((fmt, seq) in remaining and row["status"] == "passed"
              and 0 <= int(row["peak_reserved_bytes"]) <= 2**31
              and all(row[k] == slots[seq][k] for k in ("profile", "query", "family", "surface", "rows")),
              "unmatched supplementary result")
        remaining.remove((fmt, seq))
        groups.setdefault(fmt, []).append(clocks.phases(row, row))
    check(not remaining, "missing supplementary result")
    for group, values in groups.items():
        sums = tuple(map(sum, zip(*values, strict=True)))
        saved = totals[group]
        fields = ("setup_s", "current_engine_s", "current_collect_s", "delivery_s", "workflow_s")
        check(saved["attempts"] == len(values)
              and tuple(Decimal(saved[k]) for k in fields) == sums[:2] + sums[3:], f"{group} times differ")
        if group in FORMATS:
            columns[group] = sums
    return cases, times, columns


def scale_tables(folder, baseline, before, after, totals):
    changes = []
    work = rows(folder / "work.csv")
    check(len(work) == 52, "wrong scale work count")
    output = []
    for size in map(str, packet.ROWS):
        pairs = []
        for label, data in (("parent", before), ("candidate", after)):
            observed = data["results"][size]["ShardLoom"]
            pairs.append(observed)
            counters = [r for r in work if r["build"] == label and r["input_rows"] == size]
            for c, r in zip(counters, observed, strict=True):
                check(c["query"] == r["query"]
                      and int(c["native_query_execution_nanos"]) == int(r["fields"]["native_query_execution_nanos"]),
                      "work counters misaligned")
            check(totals[label][size] == {
                "engine_ns": sum(int(r["fields"]["native_query_execution_nanos"]) for r in observed),
                "sql_to_arrow_ns": sum(r["sql_to_arrow_ns"] for r in observed),
            }, "scale total differs")
        for left, right in zip(*pairs, strict=True):
            changes.append({
                "input_rows": size, "query": left["query"],
                "engine_delta_ns": str(int(right["fields"]["native_query_execution_nanos"])
                                       - int(left["fields"]["native_query_execution_nanos"])),
                "sql_to_arrow_delta_ns": str(right["sql_to_arrow_ns"] - left["sql_to_arrow_ns"]),
            })
        merged = {**baseline["results"][size], **after["results"][size]}
        output.extend([f"### {int(size):,} Parquet rows", report.table(merged, packet.ENGINES)])
    check(changes == rows(folder / "changes.csv"), "scale deltas differ")
    for group in totals.values():
        for key, value in group["scale26"].items():
            check(value == sum(group[str(n)][key] for n in packet.ROWS), "scale sum differs")
    return "\n\n".join(output)


def verify_scans(prior, folder):
    """Cross-check delivered-row counts and both builds' ordered request digests."""
    indexed = folder.name == "indexed-set-input"
    operations = {"union_all", "union_distinct"}
    if indexed:
        operations.update(("except", "intersect"))
    queries = {f"set_{op}_reduction" for op in operations}

    def captures(directory):
        result = {}
        for name in ("observations", "formats"):
            for row in rows(directory / f"{name}.csv"):
                if row["query"] not in queries:
                    continue
                key = (row["query"], row["profile"], row["format"])
                check(key not in result, "repeated set observation")
                packet_key = "packet_sha256" if name == "formats" else "current_packet_sha256"
                result[key] = (row["seq"], row["rows"], row[packet_key], Decimal(row["current_engine_s"]))
        return result

    parent, trial = captures(prior), captures(folder)
    check(len(parent) == 15 * len(operations) and trial.keys() == parent.keys(), "incomplete set population")
    for row in rows(folder / "scans.csv"):
        op = row["kind"] if indexed else "union_" + row["kind"]
        key = (f"set_{op}_reduction", row["profile"], row["format"])
        check(key in parent, "unknown or repeated scan extract")
        before, after = parent.pop(key), trial.pop(key)
        check(before[:2] == after[:2] == (row["seq"], row["output_rows"])
              and (before[2], after[2]) == (row["parent_packet_sha256"], row["trial_packet_sha256"]),
              "scan extract belongs to a different query or packet")
        single, selected = {"small": (4097, 1424), "shuffled": (100003, 35125),
                            "million": (1000000, 348776)}[row["profile"]]
        ipc = row["format"] == "arrow-ipc"
        replay = 17 if op == "union_distinct" else selected
        original = single + (replay if ipc or op.startswith("union_") else 0)
        check(int(row["parent_scan_rows"]) == original and
              int(row["trial_scan_rows"]) == (original if ipc and not indexed else single),
              "inconsistent set scan count")
        if not indexed and not ipc:
            check(after[3] < before[3], "expected faster single-pass set observation")
    check(not parent and not trial, "missing scan extract")


def verify(study, baseline):
    parent, same_native = STUDIES[study]
    prior, folder = HERE / parent, HERE / study
    previous, before = load(prior, baseline)
    record, after = load(folder, baseline)
    retained, linked = previous["candidate"], record["parent"]
    check(linked["record"] == sha(prior / "runs.json") and linked["seal"] == retained["original_seal"]
          and all(linked[k] == retained[k] for k in ("revision", "tree", "runtime")), "wrong parent")
    check((record["candidate"]["runtime"] == linked["runtime"]) == same_native, "unexpected native change")
    if study in ("held-set-consumption", "indexed-set-input"):
        verify_scans(prior, folder)
    totals = record["totals"]
    check(totals["parent"] == previous["totals"]["candidate"]
          and record["settings"] == previous["settings"], "parent totals or settings differ")
    src = rows(folder / "sources.csv")
    check(len(src) == 40, "missing input files")
    for left, right in zip(rows(prior / "sources.csv"), src, strict=True):
        check(all(left[k] == right[k] for k in left if k != "readback_sha256"), "different source")
    old, times, _ = legacy(prior, totals["parent"])
    new, clocks_new, values = legacy(folder, totals["candidate"])
    delta = clocks.paired_changes(old, times, new, clocks_new)
    check(record["workflow489_improved"] == (delta["all"].delta[-1] < 0)
          and record["scale_engine_improved"] == (totals["candidate"]["scale26"]["engine_ns"]
                                                  < totals["parent"]["scale26"]["engine_ns"]),
          "inconsistent comparison")
    names = {"polars-parquet": "Polars Parquet", "parquet": "ShardLoom Parquet",
             "arrow-ipc": "ShardLoom IPC", "orc": "ShardLoom ORC",
             "direct-vortex": "ShardLoom direct Vortex", "vortex": "ShardLoom prepared Vortex"}
    return "\n\n".join((clocks.table(values, columns=names),
                         scale_tables(folder, baseline, before, after, totals)))


if __name__ == "__main__":
    check(sha(clocks.SAVED / "lifecycle.csv") == clocks.POLARS_LIFECYCLE, "different Polars control")
    portable = read(HERE / "baseline.json")
    packet.verify(portable)
    for name in sys.argv[1:] or STUDIES:
        print(f"## {name}\n\n{verify(name, portable)}")
