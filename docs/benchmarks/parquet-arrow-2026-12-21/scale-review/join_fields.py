# SPDX-License-Identifier: Apache-2.0
"""Reconcile the join's source projections and aggregate obligations without executing queries."""

import argparse
from decimal import Decimal
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import handoff
from handoff import evidence

QUERIES = {"join": ("5M inner", 4_901_137), "full_outer_group": ("1M full outer", 1_000_000)}
FAMILY = {"parquet": "Parquet", "arrow-ipc": "IPC", "vortex": "Prepared Vortex",
          "direct-vortex": "Direct Vortex", "orc": "ORC"}
FACT = ["category", "short_text", "long_text", "unicode_text", "unique_text", "optional_text",
        "items", "detail", "json_text"]


def extract(root, row):
    f, _ = handoff.verified_fields(root, row)
    scans = evidence.packet.strict_json(f["local_primitive_native_io_file_scans_json"].encode())
    work = evidence.packet.strict_json(f["local_primitive_native_io_join_work_json"].encode())["direct_aggregate"]
    evidence.check(work["strategy"] == "exact_join_positions_in_original_update_order"
                   and work["match_rows"] == work["aggregate_rows"]
                   and work["source_batches_declined"] == 0, "different reduction")
    item = {"packet_sha256": handoff.identity(row)[-1], "match_rows": work["match_rows"],
            "match_batches": work["match_batches"], "validated_cells": work["validated_cells"]}
    if row["format"] in ("vortex", "direct-vortex"):
        build, probe = scans["contracts"]
        sources = scans["sources"]
        evidence.check([c["source"] for c in (build, probe)] == [0, 1]
                       and [s["source"] for s in sources] == [0, 1]
                       and all(sorted(c["projected_columns"]) == sorted(c["output_columns"]) for c in (build, probe))
                       and sum(c["delivered_rows"] for c in (build, probe)) == int(f["relational_scan_rows_delivered"]),
                       "different source contract")
        item["projected"] = sum(len(c["projected_columns"]) for c in (build, probe))
        item["build"], item["probe"] = build["projected_columns"], probe["projected_columns"]
        item["positional_bytes"] = [s["completed_read_bytes"] for s in sources]
    else:
        item["projected"] = int(f["native_source_demand_projected_columns"])
        item["data_bytes"] = int(f["native_source_demand_data_read_bytes"])
    return item


def render(items):
    records = evidence.read(HERE / "handoff.json")
    handoff.verify(records)
    lines = [
        "| Join | Source | Engine ms | Fields | Match batches | Matched positions | Validation obligations | Data bytes | Positional bytes |",
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    joins = (r for r in records if r["query"] in QUERIES)
    for item, record in zip(items, joins, strict=True):
        q, fmt = record["query"], record["format"]
        label, matches = QUERIES[q]
        native = fmt in ("vortex", "direct-vortex")
        columns = 15 if native else 5
        evidence.check(item["packet_sha256"] == record["packet_sha256"]
                       and item["match_rows"] == matches and item["match_batches"] > 0
                       and item["projected"] == columns
                       and item["validated_cells"] == matches * (columns - 2), "unmatched join or obligation count")
        data = positional = "—"
        if native:
            payload = ["group_key", "signed_value"] if q == "join" else ["optional_value", "nullable_flag"]
            evidence.check(item["build"] == ["entity_id", "region", "entity_label"]
                           and item["probe"] == ["entity_id", *payload, *FACT]
                           and len(item["positional_bytes"]) == 2 and min(item["positional_bytes"]) > 0
                           and "data_bytes" not in item, "changed held projection")
            positional = f"{sum(item['positional_bytes']):,}"
        else:
            evidence.check(item["data_bytes"] > 0 and "positional_bytes" not in item, "mixed IO counters")
            data = f"{item['data_bytes']:,}"
        lines.append(f"| {label} | {FAMILY[fmt]} | {Decimal(record['native_query_execution_nanos']) / 10**6:.3f} "
                     f"| {columns} | {item['match_batches']:,} | {matches:,} | {item['validated_cells']:,} "
                     f"| {data} | {positional} |")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extract", type=Path, help="verified original ranked count candidate directory")
    root = parser.parse_args().extract
    if root:
        items = [extract(root, row) for row in handoff.selected() if row["query"] in QUERIES]
        render(items)
        print(json.dumps(items, indent=2, sort_keys=True))
    else:
        path = HERE / "join-fields.json"
        evidence.check(evidence.sha(path) == "b09ed7cb52cf7490d0ec972c67e0c6e01ca1432c04fdaa87d9b02a6174678f89", "changed join extraction")
        print(render(evidence.read(path)))
