# SPDX-License-Identifier: Apache-2.0
"""Check the published records and print the whole-cohort table offline."""
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import native_request_clocks as clocks

BASE = clocks.SAVED.parent / "typed-declaration-owners"
BASE_OBSERVATIONS = "3479e305f2de275b3344f6989b3899a43bc55f255005928bbe5cf42773f41480"
BASE_CLOCKS = "89a62a0586bbf3de3432fe1d2f2a871a0fae239e1659d5589ddd1561463ed376"
RUN = "e0d77d47643b3db25d705921047af7ee53d6bfab2741e1dc01bc4387307df1ff"
REPAIR = "86412d37da2ca5e8d6321f5f693b7b51cddf16409f07f3bca31eadc5dc029c65"
EXTRA = {"csv": "ShardLoom CSV", "orc": "ShardLoom ORC", "avro": "ShardLoom Avro",
         "direct-vortex": "ShardLoom direct Vortex"}
COLUMNS = {**{k: clocks.COLUMNS[k] for k in clocks.DISPLAY_COLUMNS[:-1]},
           **EXTRA, "vortex": clocks.COLUMNS["vortex"]}
COUNTERS = ("schema_discovery_read_bytes", "data_read_bytes", "metadata_read_bytes",
            "rows_decoded", "prepared_input_bytes_written")
TIMES = ("setup_s", "current_engine_s", "current_collect_s", "delivery_s", "workflow_s")
DENIED = ("direct-vortex", "794")


def checked(path, sha):
    data = path.read_bytes()
    if hashlib.sha256(data).hexdigest() != sha:
        raise ValueError(f"record mismatch for {path.name}")
    return data.decode("utf8")


def rows(path, sha):
    return list(csv.DictReader(checked(path, sha).splitlines()))


def valid_sha(value):
    return len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def validate_sources(records, recipe):
    originals = {(profile, name): sha for profile, spec in recipe["profiles"].items()
                 for name, (sha,) in spec["sha256"]["arrow-ipc"].items()}
    row_key = dict(entities="entity", relationships="relationship", products="product")
    wanted = {(fmt, *key) for fmt in EXTRA for key in originals}
    files = {}
    sizes = Counter()
    for row in records:
        fmt, profile, name = row["format"], row["profile"], row["table"]
        key = (fmt, profile, name)
        if (key not in wanted or row["original_ipc_sha256"] != originals[profile, name]
                or not valid_sha(row["sha256"]) or not valid_sha(row["readback_sha256"])
                or int(row["bytes"]) <= 0
                or int(row["rows"]) != recipe["profiles"][profile]["spec"][row_key.get(name, name) + "_rows"]):
            raise ValueError("unexpected source or readback")
        wanted.remove(key)
        if files.setdefault((profile, name), row["rows"]) != row["rows"]:
            raise ValueError("inconsistent readback row count")
        sizes[fmt] += int(row["bytes"])
    if wanted or len(files) != 20 or sum(map(int, files.values())) != 8_005_012:
        raise ValueError("incomplete sources")
    return sizes


def validate_requests(base, records, *, denied=DENIED):
    """Only the initial extension has an unscored failure. Complete runs pass denied=None."""
    by_slot = {row["seq"]: row for row in base if row["role"] == "prepared"}
    want = {(kind, seq) for kind in EXTRA for seq in by_slot}
    grouped = {kind: {} for kind in EXTRA}
    hashes = set()
    for row in records:
        kind, seq = key = row["format"], row["seq"]
        if key not in want or any(row[k] != by_slot[seq][k] for k in ("query", "profile", "family", "surface")):
            raise ValueError("duplicated or unpaired request")
        want.remove(key)
        for name in ("packet_sha256", "start_sha256", "request_sha256"):
            if not valid_sha(row[name]) or row[name] in hashes:
                raise ValueError("missing or duplicate packet identity")
            hashes.add(row[name])
        if key == denied:
            if row["status"] != "engine_error" or any(row[k] for k in (*TIMES, *COUNTERS, "rows", "peak_reserved_bytes")):
                raise ValueError("original denial must remain unscored")
            continue
        if (row["status"] != "passed" or row["rows"] != by_slot[seq]["rows"]
                or not 0 <= int(row["peak_reserved_bytes"]) <= 2 << 30):
            raise ValueError("invalid outcome or memory record")
        if kind == "direct-vortex":
            if any(row[k] for k in COUNTERS):
                raise ValueError("unexpected compatibility reader")
        elif any(int(row[k]) < 0 for k in COUNTERS) or row["prepared_input_bytes_written"] != "0":
            raise ValueError("unverified direct read")
        grouped[kind][seq] = clocks.phases(row, row)
    if want or len(by_slot) != 159:
        raise ValueError("missing requests")
    return {kind: tuple(map(sum, zip(*values.values(), strict=True))) if len(values) == 159 else None
            for kind, values in grouped.items()}


def validate_repair(proof, run, records, sources):
    [denied] = [r for r in records if (r["format"], r["seq"]) == DENIED]
    [fact] = [r for r in sources if (r["format"], r["profile"], r["table"]) == ("direct-vortex", "scale", "fact")]
    if (proof["scored"] is not False or proof["attempts"] != 1 or proof["status"] != "passed"
            or proof["entry"] != ["direct-vortex", 794, "scale", "window"] or proof["rows"] != 31
            or proof["original_request_sha256"] != denied["request_sha256"]
            or proof["original_seal"] != run["commitments"]["seal"]
            or proof["original_finished"] != run["commitments"]["finished"]
            or proof["source_sha256"] != fact["sha256"] or proof["memory_bytes"] != 2 << 30
            or proof["parallelism"] != 2 or not 0 < proof["native_peak_reserved_bytes"] <= proof["memory_bytes"]
            or proof["revision"] == run["revision"] or proof["packet_sha256"] == denied["packet_sha256"]):
        raise ValueError("repair does not match the separate check")


def report():
    run = json.loads(checked(HERE / "run.json", RUN))
    if run["attempts"] != 636 or run["controls"] != 212 or run["status"] != {"passed": 635, "engine_error": 1}:
        raise ValueError("unexpected run")
    recipe = json.loads(checked(HERE.parent / "native-requests-2026-12-13/requests.json", clocks.DECLARATIONS))
    sources = rows(HERE / "sources.csv", run["sources"])
    validate_sources(sources, recipe)
    base = rows(BASE / "observations.csv", BASE_OBSERVATIONS)
    totals = clocks.compare(base, rows(BASE / "public-clocks.csv", BASE_CLOCKS),
                            rows(clocks.SAVED / "lifecycle.csv", clocks.POLARS_LIFECYCLE))
    records = rows(HERE / "observations.csv", run["observations"])
    totals.update(validate_requests(base, records))
    validate_repair(json.loads(checked(HERE / "repair.json", REPAIR)), run, records, sources)
    return clocks.table(totals, columns=COLUMNS)


if __name__ == "__main__":
    print(report())
