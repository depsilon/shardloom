# SPDX-License-Identifier: Apache-2.0
"""Reconcile the paired diagnostic and render counts independent of time."""

from collections import Counter
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PAIRS = {"string_filter": "string_distinct", "low_group": "scan_sum", "inner_join": "high_group",
         "top_k": "string_distinct", "broad_filter": "low_group", "string_distinct": "top_k"}


def require(ok):
    if not ok:
        raise ValueError("incomplete or inconsistent isolation evidence")


def render(doc, base):
    require(hashlib.sha256((HERE / "isolation.json").read_bytes()).hexdigest() ==
            "45fd826dd346d56b1f03292a37e8566bfb0cc7e4400d5ce7e226119938b7e5a6")
    require(doc["unscored"] is True and doc["program"] == "919cb5e281f6465fbb7f8a8ab25d88a0e5563784")
    require(doc["wheel"] == "4b9f03e8c9080a957863ec5d3ea2001c81b8ce3cd9c8137ad215500d0c3b9873")
    require(doc["script"] == hashlib.sha256((HERE / "isolate.py").read_bytes()).hexdigest())
    rows = doc["results"]
    require(len(rows) == len(PAIRS) * 8)
    for key in ("job", "output", "receipt"):
        require(len(Counter(row[key] for row in rows)) == len(rows))
    cells = {}
    for row in rows:
        n, width, q, prior = (row[k] for k in ("rows", "width", "target", "same_file"))
        key = (n, width, q, prior)
        require(key not in cells and type(prior) is bool)
        layout = f"{n}-{width}"
        require(row["layout"] == layout and row["primer"] == PAIRS[q])
        expected = {case["query"]: case["answer"]["sha256"] for case in base["results"][str(n)]["ShardLoom"]}
        require(row["answers"] == [expected[PAIRS[q]], expected[q]])
        require(row["primer_fields"]["native_source_coverage_field_rows"] == 0)
        if width == n // 20:
            require(doc["files"][layout] == base["inputs"][str(n)]["fact.parquet"]["sha256"])
        fields = row["fields"]
        require(all(type(v) is int and v >= 0 for v in fields.values()))
        require(fields["native_query_execution_nanos"] > 0)
        if not prior:
            require(fields["native_source_coverage_field_rows"] == 0)
        cells[key] = fields
    lines = [
        "| Query | Rows | Group | Engine ms, copy / same | Reused field rows, same | Read MB, copy / same | Intake copies MB, copy / same |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for q in PAIRS:
        for n in (1_000_000, 5_000_000):
            for w in (50_000, 250_000):
                a, b = (cells[n, w, q, t] for t in (False, True))

                def pair(k):
                    return " / ".join(f"{r[k] / 1e6:.3f}" for r in (a, b))

                lines.append(f"| {q} | {n // 1_000_000}M | {w // 1_000}k | "
                             f"{pair('native_query_execution_nanos')} | {b['native_source_coverage_field_rows']:,} | "
                             f"{pair('native_source_demand_data_read_bytes')} | "
                             f"{pair('native_input_columnar_buffer_bytes_copied')} |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(render(json.loads((HERE / "isolation.json").read_bytes()),
                 json.loads((HERE.parent / "baseline.json").read_bytes())))
