# SPDX-License-Identifier: Apache-2.0
"""Keep a portable subset of a verified run. Never invoke an engine."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path[:0] = [str(ROOT / "python" / "src"), str(ROOT / "scripts"), str(HERE.parents[1])]

from native_workflow_protocol import strict_json
from query_surface.arrow_comparison.fixture import ENGINES, FROZEN, MEMORY_GB, ROWS, THREADS, contract
from query_surface.arrow_comparison.report import table, validate
from query_surface.arrow_comparison.run import ENV, completed
from query_surface.datasets import file_hash

SETTINGS = ("program", "tree", "system", "architecture", "cpu", "affinity", "python", "threads",
            "memory_gb", "env", "engines", "contract", "distributions", "worker_sha256")
KEEP = ("native_query_", "native_result_serialization_nanos", "native_input_parquet_aggregate_",
        "native_input_ordering_prefix_", "native_relational_operator_workers",
        "execution_resource_observed_native_peak_reserved_bytes")


def compact(folder):
    observations, engines = completed(folder)
    admission = strict_json((folder / "admission.json").read_bytes())
    packet = {key: admission[key] for key in SETTINGS}
    packet["extension_sha256"] = admission["library"]["sha256"]
    packet["completion_sha256"] = file_hash(folder / "finished.json")
    packet["inputs"] = contract()["inputs"]
    packet["answers"] = {size: case["answers"] for size, case in admission["cases"].items()}
    for rows in observations.values():
        for row in rows["ShardLoom"]:
            row["fields"] = {key: value for key, value in row["fields"].items()
                             if key.startswith(KEEP) or "fallback" in key or "external_engine" in key}
    packet["results"] = {str(n): {e: observations[n][e] for e in engines} for n in ROWS}
    return packet


def verify(packet):
    engines = tuple(packet["engines"])
    sizes = set(map(str, ROWS))
    if (engines not in (ENGINES, ENGINES[:1]) or packet["contract"] != FROZEN
            or packet["inputs"] != contract()["inputs"] or packet["env"] != ENV
            or packet["threads"] != THREADS or packet["memory_gb"] != MEMORY_GB
            or set(packet["answers"]) != sizes or set(packet["results"]) != sizes):
        raise ValueError("unrecognized packet or settings")
    for name, version in contract()["versions"].items():
        if engines == ENGINES or name in ("numpy", "pyarrow"):
            if packet["distributions"][name]["version"] != version:
                raise ValueError("different comparator or reference version")
    for size, cases in packet["results"].items():
        if set(cases) != set(engines):
            raise ValueError("incomplete engine set")
        for engine, records in cases.items():
            validate(records, engine, int(size), packet["answers"][size])
    return "\n\n".join(f"## {n:,} Parquet rows\n\n{table(packet['results'][str(n)], engines)}" for n in ROWS)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("packet", type=Path)
    cli.add_argument("--from-run", type=Path)
    args = cli.parse_args()
    if args.from_run:
        packet = compact(args.from_run)
        verify(packet)
        with args.packet.open("x", encoding="utf-8") as f:
            json.dump(packet, f, indent=2, allow_nan=False)
            f.write("\n")
    print(verify(strict_json(args.packet.read_bytes())))


if __name__ == "__main__":
    main()
