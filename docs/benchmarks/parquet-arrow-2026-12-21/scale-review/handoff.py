# SPDX-License-Identifier: Apache-2.0
"""Verify and extract native handoff and child counters from saved packets only."""

import argparse
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import verify_trials as evidence

STUDY = "ranked-key-sweep"
CASES = (("scale", "join"), ("million", "full_outer_group"),
         ("scale", "top_k"), ("scale", "high_cardinality_group"))
FORMATS = ("parquet", "arrow-ipc", "vortex", "direct-vortex", "orc")
FIELDS = ("relational_scan_rows_delivered", "output_row_count", "relational_output_buffer_bytes",
          "native_relational_source_workers", "native_relational_operator_workers",
          "resident_peak_reserved_buffer_bytes", "native_query_execution_nanos")
CHILD = ("native_peak_rss_bytes", "minor_page_faults", "major_page_faults")
SCOPE = "native child getrusage counters; block operations are not bytes; platform accounting varies"


def selected():
    folder = evidence.HERE / STUDY
    evidence.verify(STUDY, evidence.read(evidence.HERE / "baseline.json"))
    observations = evidence.rows(folder / "observations.csv") + evidence.rows(folder / "formats.csv")
    for profile, query in CASES:
        for fmt in FORMATS:
            row, = [r for r in observations if (r["profile"], r["query"], r["format"]) == (profile, query, fmt)]
            yield row


def identity(row):
    return (row["profile"], row["query"], row["format"], int(row["seq"]),
            row.get("current_packet_sha256") or row["packet_sha256"])


def verified_fields(root, row):
    profile, query, fmt, seq, sha = identity(row)
    extra = fmt in {"direct-vortex", "orc"}
    folder, prefix = (root / fmt, fmt + "-") if extra else (root, "")
    raw = (folder / "packets" / f"{prefix}{seq:04d}.json.gz").read_bytes()
    evidence.check(hashlib.sha256(raw).hexdigest() == sha, "different packet")
    packet = evidence.packet.strict_json(gzip.decompress(raw))
    entry = [fmt, seq, profile, query] if extra else [profile, query, fmt, "native", row["surface"], row["role"]]
    evidence.check(packet["entry"] == entry and packet.get("seq", seq) == seq, "wrong request")
    receipt = packet["receipt"]
    evidence.check(receipt["returncode"] == 0 and not receipt["guard_failures"]
                   and receipt["os_counter_scope"] == SCOPE, "invalid child record")
    stdout = packet["files"]["one.stdout.json"]
    payload = stdout["utf8"].encode()
    evidence.check(hashlib.sha256(payload).hexdigest() == stdout["sha256"], "different child result")
    result = evidence.packet.strict_json(payload)
    observation = result["observation"]
    report = observation["raw_report"]
    evidence.check(result["status"] == "passed" and result["execution_engine"] == "native"
                   and report["status"] == "success" and report["fallback"]["attempted"] is False
                   and report["fallback"]["allowed"] is False, "execution status")
    fields = observation["fields"]
    evidence.check(fields["native_query_timing_clock"] == "monotonic_wall_not_cpu"
                   and fields["native_query_timing_reported"] == "true", "missing native clock")
    return fields, receipt


def extract(root, row):
    fields, receipt = verified_fields(root, row)
    return dict(zip(("profile", "query", "format", "seq", "packet_sha256"), identity(row), strict=True),
                **{k: int(fields[k]) for k in FIELDS}, **{k: receipt[k] for k in CHILD})


def verify(items):
    for saved, row in zip(items, selected(), strict=True):
        evidence.check(tuple(saved[k] for k in ("profile", "query", "format", "seq", "packet_sha256"))
                       == identity(row), "unmatched record")
        evidence.check(all(type(saved[k]) is int and saved[k] >= 0 for k in FIELDS + CHILD),
                       "missing or invalid counter")
        evidence.check(saved["output_row_count"] == int(row["rows"])
                       and saved["native_query_execution_nanos"] == Decimal(row["current_engine_s"]) * 10**9,
                       "different answer size or clock")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="original ranked count candidate directory")
    root = parser.parse_args().root
    results = [extract(root, r) for r in selected()]
    verify(results)
    print(json.dumps(results, indent=2, sort_keys=True))
