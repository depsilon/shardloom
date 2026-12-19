# SPDX-License-Identifier: Apache-2.0
"""Verify sealed worker packets without launching another request."""
from __future__ import annotations

import base64
from collections import Counter
import gzip
import hashlib
from pathlib import Path

from native_workflow_protocol import strict_json
from query_surface.datasets import file_hash
from query_surface.evidence import worker_outcome
from query_surface.expanded_catalog import digest


def decode(member):
    if ("utf8" in member) == ("base64" in member):
        raise ValueError("ambiguous archived member")
    data = (member["utf8"].encode() if "utf8" in member
            else base64.b64decode(member["base64"], validate=True))
    if len(data) != member["bytes"] or hashlib.sha256(data).hexdigest() != member["sha256"]:
        raise ValueError("incorrect archived member size or hash")
    return data


def replay_one(root, stem, entry, job, seal, executable, worker):
    folder = root / "packets"
    marker = strict_json((folder / (stem + ".start.json")).read_bytes())
    start = dict(entry=list(entry), seal=seal, request=digest(job))
    packet = strict_json(gzip.decompress((folder / (stem + ".json.gz")).read_bytes()))
    receipt, files = packet.pop("receipt"), packet.pop("files")
    if marker != start or packet != start:
        raise ValueError("attempt, request and archive differ")
    raw = {name: decode(record) for name, record in files.items()}
    prefix = root / "active" / stem
    required = {"one.job.json", "one.stdout.json", "one.stderr.txt", "one.receipt.json"}
    if not required <= raw.keys() <= required | {"one.timing.json", "one.pid"}:
        raise ValueError("unexpected packet members")
    command = [executable, "-B", str(worker), "--job", str(prefix / "one.job.json")]
    if (strict_json(raw["one.receipt.json"]) != receipt or receipt["command"] != command
            or receipt["stdout"] != str(prefix / "one.stdout.json")
            or receipt["stderr"] != str(prefix / "one.stderr.txt")
            or strict_json(raw["one.job.json"]) != job
            or any(receipt[key + "_sha256"] != files[name]["sha256"] for key, name in (
                ("job", "one.job.json"), ("stdout", "one.stdout.json"), ("stderr", "one.stderr.txt")))):
        raise ValueError("worker or supervised output differs")
    outcome = worker_outcome(receipt, raw["one.stdout.json"])
    if outcome["status"] == "passed":
        counters = strict_json(raw["one.timing.json"])
        if (int(raw["one.pid"]) <= 0 or counters["returncode"] != 0
                or receipt["seconds"] != counters["seconds"]
                or receipt["native_peak_rss_bytes"] != counters["peak_rss_bytes"]
                or counters["peak_rss_bytes"] <= 0):
            raise ValueError("inconsistent worker resource counters")
    return outcome, receipt


def replay(root, seal, planned, cases, validate_outcome):
    """Verify the complete cohort, including failed requests. Never substitute or retry."""
    seal_path = root / "seal.json"
    sealed = file_hash(seal_path)
    finished = strict_json((root / "finished.json").read_bytes())
    if (strict_json(seal_path.read_bytes()) != seal or finished["seal"] != sealed
            or finished["attempts"] != len(planned)):
        raise ValueError("cohort identity or attempt count differs")
    hashes = {p.name: file_hash(p) for p in (root / "packets").iterdir()}
    if hashes != finished["packet_hashes"] or len(hashes) != 2 * len(planned):
        raise ValueError("packet inventory differs")
    statuses = Counter()
    for stem, entry, job in planned:
        kind, _, _, label = entry
        if digest(job) != seal["jobs"][stem]:
            raise ValueError("replayed job differs from the sealed declaration")
        out, receipt = replay_one(root, stem, entry, job, sealed, seal["build"]["executable"],
                                  Path(__file__).with_name("expanded_worker.py"))
        validate_outcome(job, kind, cases[label], out)
        statuses[out["status"]] += 1
        yield stem, entry, job, out, receipt
    if dict(statuses) != finished["status"]:
        raise ValueError("archived outcome counts differ")
