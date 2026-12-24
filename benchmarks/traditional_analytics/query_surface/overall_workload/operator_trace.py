# SPDX-License-Identifier: Apache-2.0
"""Reconcile nested native spans from the separate December 22 diagnostic.

This offline reader never imports the measured wheel or runs a query. The
scored runner has no dependency on instrumentation or this module.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from heapq import merge
from itertools import groupby
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[3] / "scripts"), str(HERE.parents[1])]

from native_workflow_protocol import strict_json
from query_surface.overall_workload.packet import digest, family, key, read
from query_surface.overall_workload.recheck import load_run, verified_answers
from query_surface.overall_workload.score import setup_total, summarize


# A general dispatch span can surround running workers or waits. Only give
# its residual time to coordination if no narrower work is active anywhere.
GENERAL = frozenset("""
    engine.clock engine.context engine.operator engine.pipeline engine.root
    scan.compatibility scan.compat_ranges scan.compat_worker scan.serial scan.worker
    scan.workers scan.stream scan.ordered scan.aggregate scan.join scan.next_input
    source.native_batch
""".split())
BUCKETS = {
    "Source and ranges": "source.range_open source.filters source.generation parquet.open parquet.setup",
    "Read calls and buffers": "source.read source.read_at source.range_buffer parquet.chunks",
    "Parquet batches and decode": "parquet.decode parquet.batch",
    "Input validation": "scan.validate_input source.arrow_validate",
    "Arrow intake": "source.arrow source.arrow_nested source.arrow_ownership source.arrow_vortex",
    "Expressions and masks": "expression.batch expression.filter expression.packed_mask expression.scalar_batch",
    "Batch and key binding": "batch.bind keys.prepare keys.leaf keys.variable keys.text_canonical keys.codes",
    "Index and set operations": "group.index group.integer_domain group.visit set.insert",
    "Measures": "group.measures",
    "Other aggregation": "group.batch group.consume group.merge group.merge_keys group.finalize",
    "Join build": "join.build join.hash join.ranges join.sequence join.seal join.extrema_build join.filter_build",
    "Join probe": "join.consume join.probe join.equality join.filter_apply join.extrema_probe",
    "Join output": "join.output join.finalize",
    "Selection and gathering": "gather.positions gather.column gather.chunked payload.take payload.positions",
    "Value handling": (
        "payload.copy payload.numeric payload.decimal payload.dictionary payload.other_canonical "
        "payload.text_canonical payload.selected payload.variable payload.write_text batch.copy"
    ),
    "Ordering": (
        "ordering.build ordering.sort ordering.prefix ordering.gather ordering.output ordering.topk ordering.finish"
    ),
    "Window": "window.build window.finish window.group window.partitions",
    "Result ownership": "engine.emit engine.retained delivery.own",
    "Certification": "certify.completion certify.opened certify.pipeline certify.sources runtime.snapshot",
}
BUCKET = {label: name for name, labels in BUCKETS.items() for label in labels.split()}
REMAINDER = "Dispatch or unclassified"
OVERLAP = "Concurrent categories"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def segments(events, start, stop, callers=None):
    """Emit disjoint self intervals, with None for an uninstrumented thread.

    Scope guards append on exit. Reverse the log before stable sorting to
    recover parent-before-child order for exactly coincident timestamps.
    """
    stack = []
    cursor = start

    def interval(end):
        label = stack[-1][0] if stack else None
        if callers is not None and label in ("keys.leaf", "payload.copy", "gather.column", "join.output"):
            # See through common key wrappers to the nearest named consumer.
            parent = next((s for s, _ in reversed(stack[:-1]) if s not in ("keys.prepare", "batch.bind")), "other")
            callers[label, parent] += end - cursor
        return cursor, end, label

    for label, begin, end in sorted(reversed(events), key=lambda event: (event[1], -event[2])):
        require(type(begin) is int and type(end) is int and 0 <= begin <= end, "invalid span")
        if end <= start or begin >= stop or begin == end:
            continue
        left, right = max(start, begin), min(stop, end)
        while stack and stack[-1][1] <= left:
            finish = stack[-1][1]
            if finish > cursor:
                yield interval(finish)
            stack.pop()
            cursor = finish
        require(not stack or right <= stack[-1][1], f"crossed native spans at {label}")
        if cursor < left:
            yield interval(left)
        stack.append((label, right))
        cursor = left
    while stack:
        finish = stack[-1][1]
        if cursor < finish:
            yield interval(finish)
        stack.pop()
        cursor = finish
    if cursor < stop:
        yield interval(stop)


def endpoint(lanes, label):
    found = [(i, a, b) for i, lane in enumerate(lanes) for name, a, b in lane if name == label]
    require(len(found) == 1 and found[0][1] < found[0][2], f"missing or duplicate {label}")
    return found[0]


def changes(lane, events, start, stop, work, callers):
    for begin, end, name in segments(events, start, stop, callers):
        if name is not None:
            work[name] += end - begin
            require(name in GENERAL or name in BUCKET, f"unmapped engine span {name}")
        yield begin, lane, BUCKET.get(name)


def split_engine(lanes, start, stop, callers=None):
    """Charge every elapsed ns once, independently of the number of lanes."""
    work, wall, active = Counter(), Counter(), Counter()
    names = [None] * len(lanes)
    streams = [changes(i, lane, start, stop, work, callers) for i, lane in enumerate(lanes)]
    cursor = start

    def charge(duration):
        current = set(names) - {None}
        for name in current:
            active[name] += duration
        if not current:
            wall[REMAINDER] += duration
        elif len(current) == 1:
            wall[current.pop()] += duration
        else:
            wall[OVERLAP] += duration

    for tick, updates in groupby(merge(*streams), key=lambda change: change[0]):
        charge(tick - cursor)
        for _, index, name in updates:
            names[index] = name
        cursor = tick
    charge(stop - cursor)
    require(sum(wall.values()) == stop - start, "engine does not reconcile")
    return wall, active, work


def split_request(lanes, clocks, callers=None):
    owner, start, stop = endpoint(lanes, "engine.clock")
    parent, begin, end = endpoint(lanes, "collect.native")
    require(owner == parent and begin <= start < stop <= end, "invalid native nesting")
    require(stop - start == clocks["engine_ns"] and end - begin <= clocks["collect_ns"],
            "engine or collection duration mismatch")
    require(all(start <= a <= b <= stop for i, lane in enumerate(lanes) if i != owner
                for _, a, b in lane), "worker outside recorded engine")
    # collect.native encloses the engine exactly once on the initiating thread.
    # Public collection also includes Python and later report work outside it.
    outer = Counter()
    for lo, hi in ((begin, start), (stop, end)):
        for a, b, name in segments(lanes[owner], lo, hi):
            require(name is not None, "hole in native collection")
            outer[name] += b - a
    outer["outside_native_collect"] = clocks["collect_ns"] - (end - begin)
    require(sum(outer.values()) == clocks["other_ns"], "collection does not reconcile")
    wall, active, work = split_engine(lanes, start, stop, callers)
    return wall, active, work, outer


def checked(path, expected):
    require(digest(path) == expected, f"changed diagnostic {path.name}")
    return strict_json(path.read_bytes())


def select(packet, original):
    families = defaultdict(list)
    for i, case in enumerate(packet["cases"], 1):
        result = original["rows"][key(case)]
        if result["status"] == "pass":
            families[family(case)].append((i, case, result["engine_ns"]))
    cases = []
    for group, entries in families.items():
        limit = 6 if group == "TPC-H" else 1
        cases.extend([i, c] for i, c, _ in sorted(entries, key=lambda e: -e[2])[:limit])
    return sorted(cases)


def observations(root, archive, capture):
    packet, answers = read(archive), verified_answers(root)
    parent = load_run(root / "workers" / "shardloom-ordered-ranges", packet, answers)
    finish = checked(capture / "finished.json", "5ef70df466595686cbededc8cca5ecc05b5e1aa0fd8b88fab558d4998c503c26")
    admission = checked(capture / "admission.json", finish["admission"])
    grant = admission["grant"]
    expected = select(packet, parent)
    require(admission["unscored"] is True and admission["smoke"] is False and not finish["guard_failures"]
            and grant["engine"] == "ShardLoom" and grant["comparison"] == parent["comparison"]
            and parent["receipt_sha256"] == admission["source"] and len(expected) == 15
            and expected == admission["selection"], "incorrect diagnostic source or selection")
    require({k: v["sha256"] for k, v in grant["inputs"].items()} ==
            {k: v["sha256"] for k, v in packet["inputs"].items()}, "input seal mismatch")
    setup_total(finish["sessions"], [case for _, case in expected])
    for (seq, case), receipt in zip(expected, finish["verified"], strict=True):
        trace = checked(capture / f"{seq}.json", receipt["trace"])
        row = checked(capture / f"reply-{seq}.json", receipt["answer"])
        result = summarize(case, answers, row, "ShardLoom")
        require(receipt["case"] == case and receipt["seq"] == trace["seq"] == seq
                and trace["case"] == case["case"] and trace["profile"] == case["profile"]
                and trace["budget"] == case["budget_mib"] and result == receipt["metrics"]
                and result["status"] == "pass", "unverified capture")
        yield seq, case, trace, result


def analyze(root, archive, capture):
    groups, owners, cases, paths = [], [], [], []
    for seq, case, trace, metrics in observations(root, archive, capture):
        callers = Counter()
        wall, active, work, outer = split_request(trace["native"], metrics, callers)
        prefix = (seq, case["case"])
        paths.extend((*prefix, name, parent, value) for (name, parent), value in sorted(callers.items()))
        cases.append((*prefix, metrics["engine_ns"], metrics["other_ns"],
                      len(trace["native"]), sum(map(len, trace["native"]))))
        groups.extend((*prefix, name, wall[name], active[name] if name in BUCKETS else "")
                      for name in (*BUCKETS, OVERLAP, REMAINDER))
        for scope, times in (("engine", work), ("other_collect", outer)):
            for name in sorted(times):
                owners.append((*prefix, scope, name, times[name]))
    return {
        "diagnostic-callers": [("seq", "case", "stage", "caller", "self_thread_ns"), *paths],
        "diagnostic-cases": [("seq", "case", "engine_ns", "other_collect_ns", "lanes", "native_spans"), *cases],
        "diagnostic-stages": [("seq", "case", "category", "exclusive_wall_ns", "active_wall_ns"), *groups],
        "diagnostic-owners": [("seq", "case", "clock", "stage", "self_thread_ns"), *owners],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("profile", "archive", "capture", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    tables = analyze(args.profile, args.archive, args.capture)
    args.output.mkdir(parents=True, exist_ok=False)
    for name, rows in tables.items():
        with (args.output / (name + ".csv")).open("x", newline="", encoding="utf-8") as file:
            csv.writer(file, lineterminator="\n").writerows(rows)


if __name__ == "__main__":
    main()
