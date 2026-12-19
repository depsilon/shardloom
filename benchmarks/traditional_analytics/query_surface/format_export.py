# SPDX-License-Identifier: Apache-2.0
"""Export the compact format record from the sealed checkout, without running a worker."""
import argparse
import csv
import json
import os
from pathlib import Path
import sys

# Run from the original clean checkout. The receipts bind absolute worker paths.
sys.path[:0] = [str(Path.cwd() / path) for path in
                ("scripts", "python/src", "benchmarks/traditional_analytics")]
from query_surface.format_plan import add_format_argument
from query_surface.format_run import (
    ENV, BenchmarkGuard, MEMORY_GB, admission, digest, file_hash, paths, read, replay,
    validate_outcome,
)

DEMAND = ("schema_discovery_read_bytes", "data_read_bytes", "metadata_read_bytes",
          "rows_decoded", "prepared_input_bytes_written")
CLOCKS = dict(setup_s="setup_and_declaration", current_engine_s="engine_execution",
              current_collect_s="collect_call", delivery_s="delivery", workflow_s="complete_workflow")


def compact(finished, stem, entry, job, out):
    kind, seq, profile, name = entry
    row = dict(format=kind, seq=seq, profile=profile, query=name, family=job["case"]["family"],
               surface=job["surface"], status=out["status"], rows="", request_sha256=digest(job),
               packet_sha256=finished["packet_hashes"][stem + ".json.gz"],
               start_sha256=finished["packet_hashes"][stem + ".start.json"])
    row.update(dict.fromkeys((*CLOCKS, *DEMAND, "peak_reserved_bytes"), ""))
    if out["status"] == "passed":
        report = out["observation"]
        row.update(rows=len(out["actual"]["rows"]),
                   peak_reserved_bytes=report["fields"]["execution_resource_observed_native_peak_reserved_bytes"])
        for key, clock in CLOCKS.items():
            row[key] = report["clocks"][clock + "_seconds"]
        if kind != "direct-vortex":
            for key in DEMAND:
                row[key] = report["fields"]["native_source_demand_" + key]
    return row


def sources(root):
    for record in read(root / "inputs.json")["readbacks"]:
        item = read(Path(record["path"]))
        job, source = item["job"], item["input"]
        profile, kind, _ = Path(source["path"]).relative_to(root / "inputs").parts
        yield dict(profile=profile, format=kind, table=job["table"], rows=item["proof"]["checked_rows"],
                   bytes=source["generation"]["bytes"], sha256=source["sha256"],
                   original_ipc_sha256=job["original_sha256"], readback_sha256=record["sha256"])


def write(path, records):
    with path.open("x", encoding="utf8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=tuple(records[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)
    return file_hash(path)


def export(root, originals, directory, *, only_format=None):
    paths(root, originals)
    os.environ.update(ENV)
    with BenchmarkGuard(root, binary=root / "runtime/shardloom", memory_gb=MEMORY_GB):
        seal, planned, _, cases = admission(root, originals, only_format=only_format)
        finished = read(root / "finished.json")
        rows = [compact(finished, stem, entry, job, out) for stem, entry, job, out, _ in
                replay(root, seal, planned, cases, validate_outcome)]
        directory.mkdir()
        summary = dict(revision=seal["build"]["revision"], tree=seal["build"]["tree"],
                       formats=seal["formats"],
                       runtime={k: v["sha256"] for k, v in seal["runtime"].items()},
                       source_writers=read(root / "inputs.json")["writers"],
                       controls=len(read(root / "controls.json")["checks"]),
                       attempts=finished["attempts"], status=finished["status"],
                       commitments={name: file_hash(root / (name + ".json"))
                                    for name in ("seal", "finished", "inputs", "controls")},
                       observations=write(directory / "observations.csv", rows),
                       sources=write(directory / "sources.csv", list(sources(root))))
        with (directory / "run.json").open("x", encoding="utf8") as stream:
            json.dump(summary, stream, sort_keys=True, indent=2)
            stream.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "originals", "directory"):
        parser.add_argument("--" + name, type=Path, required=True)
    add_format_argument(parser)
    export(**vars(parser.parse_args()))
