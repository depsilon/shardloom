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
