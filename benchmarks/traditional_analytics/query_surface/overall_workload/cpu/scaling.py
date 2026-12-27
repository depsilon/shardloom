# SPDX-License-Identifier: Apache-2.0
"""Attribute whole-request scaling using the measured process and elapsed clocks."""

from collections import defaultdict


def paired(rows, before, after):
    """Join by request identity, never by elapsed rank or row position."""
    def index(mode):
        result = {}
        for r in rows:
            if r["policy"] != mode:
                continue
            key = r["format"], r["profile"], r["budget_mib"], r["case"]
            if key in result:
                raise ValueError("duplicate CPU observation")
            result[key] = r
        return result

    left, right = index(before), index(after)
    if not left or left.keys() != right.keys():
        raise ValueError("worker settings have different requests")
    for key, a in left.items():
        b = right[key]
        if (a["engine"] != "ShardLoom" or b["engine"] != "ShardLoom"
                or a["family"] != b["family"] or a["status"] != b["status"]
                or a["status"] not in ("pass", "semantics") or a["detail"] != b["detail"]):
            raise ValueError("CPU observation has no matching verified result")
        yield a, b


def totals(pairs):
    """Use ratios of sums. Keep added CPU work distinct from elapsed delay."""
    elapsed = "sql_to_arrow_wall_ns"
    cpu = "sql_to_arrow_process_ns"
    w0, w1, c0, c1 = (sum(int(pair[pos][name]) for pair in pairs)
                      for name in (elapsed, cpu) for pos in (0, 1))
    if min(w0, w1, c0, c1) <= 0:
        raise ValueError("invalid CPU comparison")
    worse = [(a, b) for a, b in pairs if int(b[elapsed]) > int(a[elapsed]) and int(b[cpu]) > int(a[cpu])]
    return dict(requests=len(pairs), speedup=w0 / w1, cpu_ratio=c1 / c0,
                before_cores=c0 / w0, after_cores=c1 / w1, elapsed_saved_ns=w0 - w1,
                cpu_added_ns=c1 - c0, slower_more_cpu=len(worse),
                extra_elapsed_ns=sum(int(b[elapsed]) - int(a[elapsed]) for a, b in worse))


def breakdown(requests):
    """One row for each input, transition and measured query family."""
    for before, after in (("one", "four"), ("four", "auto"), ("one", "auto")):
        groups = defaultdict(list)
        for a, b in paired(requests, before, after):
            groups[a["format"], a["family"]].append((a, b))
        for (source, family), rows in sorted(groups.items()):
            yield dict(format=source, family=family, before=before, after=after, **totals(rows))


def capacity_table(requests):
    """Reconstruct the published idle-capacity table from verified request clocks."""
    labels = ("Collection, full worker count", "Collection, intermediate count",
              "Collection, one worker", "Declaration and export", "Whole calls")
    calls = list(paired(requests, "four", "auto"))
    columns = []
    for settings in zip(*calls):
        lanes, = {int(row["lanes"]) for row in settings}
        if lanes < 2:
            raise ValueError("capacity comparison requires parallel settings")
        counts = [0] * len(labels)
        unused = [0] * len(labels)
        for row in settings:
            workers = int(row["operator_workers"])
            if not 1 <= workers <= lanes:
                raise ValueError("operator worker count exceeds available lanes")
            bucket = 0 if workers == lanes else 2 if workers == 1 else 1
            collect, total = (int(row[f"{stage}_wall_ns"]) * lanes - int(row[f"{stage}_process_ns"])
                              for stage in ("collect", "sql_to_arrow"))
            for i, cost in ((bucket, collect), (3, total - collect), (4, total)):
                counts[i] += 1
                unused[i] += cost
        columns.append([(str(count), f"{cost / (lanes * 1_000_000_000):.3f}")
                        for count, cost in zip(counts, unused)])
    lines = ["| Interval or reported operator count | Calls at four | Unused at four, s | Calls on auto | Unused on auto, s |",
             "| --- | ---: | ---: | ---: | ---: |"]
    for label, left, right in zip(labels, *columns):
        fields = [label, *left, *right]
        if label == labels[-1]:
            fields = [f"**{value}**" for value in fields]
        lines.append("| " + " | ".join(fields) + " |")
    return "\n".join(lines)
