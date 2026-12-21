# SPDX-License-Identifier: Apache-2.0
"""Reconcile one new file format against the complete saved population."""
import json
from pathlib import Path

from verify_inputs import HERE as PRIOR, KEYS, RUNS, clocks, formats, index, load


def validate_pair(pair, run, parent, kind):
    if (run["formats"] != [kind] or run["attempts"] != 159 or run["status"] != {"passed": 159}
            or run["controls"] != 53 or pair["packets"] != 159 or pair["prior_packets"] != 159
            or run["source_writers"] != parent["writers"]
            or any(run[k] == parent[k] for k in ("revision", "tree"))
            or set(run["commitments"]) != {"controls", "finished", "inputs", "seal"}
            or not all(map(formats.valid_sha, run["commitments"].values()))
            or pair["parent_manifest"] != parent["archive_evidence"]["export"]
            or pair["tolerance_fields"] != 3 or pair["prior_tolerance_fields"] != 3
            or any(not formats.valid_sha(run["runtime"][k])
                   or run["runtime"][k] == parent["runtime"][k] for k in ("library", "binary"))):
        raise ValueError("wrong comparison, input scope or runtime")
    for key in ("answer_sha256", "declaration_sha256"):
        if not formats.valid_sha(pair[key]) or pair[key] != pair["prior_" + key]:
            raise ValueError("changed declarations or answers")


def check_files(kind, files, sources):
    for row in files:
        parent = sources[kind, row["profile"], row["table"]]
        if row["format"] != kind or any(
                row[k] != parent[k] for k in ("sha256", "bytes", "original_ipc_sha256", "rows")):
            raise ValueError("different input generation")


def check_trace(kind, trace, observations, workers):
    check_reader_counters(kind, trace, observations)
    for row, lane in zip(trace, workers, strict=True):
        if any(row[k] != lane[k] for k in ("format", "seq", "source_workers")):
            raise ValueError("reader counters differ from the recorded request")


def check_reader_counters(kind, trace, observations):
    if kind not in ("csv", "avro", "orc") or len(trace) != 159:
        raise ValueError("missing reader record or unexpected format")
    for row, result in zip(trace, observations, strict=True):
        discovery = int(row["schema_discovery_read_bytes"])
        # A pruned ORC scan can finish with no data reader.
        decoded = int(row["rows_decoded"])
        metadata_count = kind == "orc" and result["query"] == "global_count_star"
        minimum_projection = 0 if metadata_count else 1
        minimum_batches = 0 if kind == "orc" else 1
        if kind == "orc":
            idle = decoded == 0
            if ((metadata_count and not idle)
                    or (row["projected_columns"] == "0") != metadata_count
                    or any(int(row[k]) not in range(3) for k in ("source_workers", "operator_workers"))
                    or any((int(row[k]) == 0) != idle for k in (
                        "source_workers", "operator_workers", "data_read_requests", "input_batches", "row_groups_read"))):
                raise ValueError("inconsistent ORC worker or stripe coverage")
        if (row["format"] != kind or result["format"] != kind or row["seq"] != result["seq"]
                or any(row[k] != result[k] for k in formats.COUNTERS)
                or not minimum_projection <= int(row["projected_columns"]) <= int(row["available_columns"])
                or not minimum_batches <= int(row["input_batches"]) <= decoded
                or not 0 <= int(row["row_groups_read"]) <= int(row["row_groups_total"])
                or (discovery <= 0 if kind == "csv" else discovery != 0)
                or int(row["data_read_requests"]) < 0
                or (row["data_read_requests"] == "0") != (row["data_read_bytes"] == "0")):
            raise ValueError("reader counters differ from the recorded request")


_ROOT = Path(__file__).resolve().parents[1]
RETAINED_READERS = {
    "csv": (_ROOT / "reader-validation/calendar",
            "e935615756c831e4674b2d55e2b2e56f86cabae4a8a58964ac7bb4e6a6c368e9",
            _ROOT / "declared-pages/branches/reader.csv"),
    "avro": (_ROOT / "reader-validation/avro-bytes",
             "a72faab56550ac351407e66a935aaed84dd43866b36b4bea2f84141b81c99d1a",
             _ROOT / "avro-buffer/candidate/reader.csv"),
}


def retained_reader(kind, main, parent, saved, seen):
    """Read one replacement column with the same worker, byte and answer proofs."""
    folder, digest, trace_file = RETAINED_READERS[kind]
    pair = json.loads(formats.checked(folder / "verified.json", digest))
    run = json.loads(formats.checked(folder / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent, kind)
    if pair["trace"] != pair["prior_trace"]:
        raise ValueError("different reader counters or workers")
    trace = formats.rows(trace_file, pair["trace"])

    sources = index(saved("sources.csv"), "format", "profile", "table")
    files = formats.rows(folder / "sources.csv", run["sources"])
    check_files(kind, files, sources)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources([r for r in sources.values() if r["format"] != kind] + files, recipe)

    prior = saved("formats.csv")
    new = formats.rows(folder / "observations.csv", run["observations"])
    seen.update(r["packet_sha256"] for r in prior)
    if any(r["packet_sha256"] in seen for r in new):
        raise ValueError("reused observation")
    seen.update(r["packet_sha256"] for r in new)
    all_inputs = [r for r in prior if r["format"] != kind] + new
    fresh = formats.validate_requests(main, all_inputs, denied=None)[kind]
    old = [r for r in prior if r["format"] == kind]
    lanes = [r for r in saved("source-workers.csv") if r["format"] == kind]
    return fresh, compare_reader(kind, old, new, lanes, trace)


def compare_reader(kind, old, new, lanes, trace):
    check_trace(kind, trace, old, lanes)
    check_trace(kind, trace, new, lanes)
    pairs = []
    for before, after in zip(old, new, strict=True):
        if any(before[k] != after[k] for k in KEYS):
            raise ValueError("changed request or output row count")
        pairs.append((after, clocks.phases(before, before), clocks.phases(after, after)))
    return pairs


class Comparison:
    def __init__(self, directory, kind, commitment):
        self.kind = kind
        parent = json.loads(formats.checked(PRIOR / "runs.json", RUNS))["candidate"]
        pair = json.loads(formats.checked(directory / "verified.json", commitment))
        run = json.loads(formats.checked(directory / "run.json", pair["manifest"]))
        validate_pair(pair, run, parent, kind)
        recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                            clocks.DECLARATIONS))
        baseline = formats.rows(formats.BASE / "observations.csv", formats.BASE_OBSERVATIONS)
        partners = formats.rows(clocks.SAVED / "lifecycle.csv", clocks.POLARS_LIFECYCLE)
        main, _, totals, old, sources, hashes = load("candidate", parent, recipe, baseline, partners)

        def saved(name):
            return formats.rows(PRIOR / "candidate" / name, parent["files"][name])

        observations = formats.rows(directory / "observations.csv", run["observations"])
        new_files = formats.rows(directory / "sources.csv", run["sources"])
        schedule = [row["seq"] for row in main if row["role"] == "prepared"]
        if ([row["seq"] for row in observations] != schedule
                or any(row["format"] != kind for row in observations + new_files)
                or any(row["packet_sha256"] in hashes for row in observations)):
            raise ValueError("expected only fresh, ordered requests of the chosen format")
        prior = saved("formats.csv")
        extra = [r for r in prior if r["format"] != kind] + observations
        files = [r for r in sources.values() if r["format"] != kind] + new_files
        self.size = formats.validate_sources(files, recipe)[kind]
        self.fresh = formats.validate_requests(main, extra, denied=None)[kind]
        if not all(self.fresh[i] < totals[kind][i] for i in (1, 3, 5)):
            raise ValueError("complete totals do not support retention")
        self.sources = sources
        self.new_files = new_files
        self.observations = observations
        self.previous = [r for r in prior if r["format"] == kind]
        self.saved = saved
        self.main, self.extra, self.recipe = main, extra, recipe
        self.pair, self.totals, self.old = pair, totals, old

    def reader_traces(self, directory):
        check_files(self.kind, self.new_files, self.sources)
        lanes = [row for row in self.saved("source-workers.csv") if row["format"] == self.kind]
        before = formats.rows(directory / "prior-reader.csv", self.pair["prior_trace"])
        after = formats.rows(directory / "reader.csv", self.pair["trace"])
        check_trace(self.kind, before, self.previous, lanes)
        check_trace(self.kind, after, self.observations, lanes)
        return before, after

    def increases(self):
        for row in self.observations:
            slot = row["seq"]
            before = self.old[self.kind, slot]
            changes = [a - b for a, b in zip(clocks.phases(row, row), before, strict=True)]
            if any(changes[i] > 0 for i in (1, 3, 5)):
                print(slot, row["query"], *(f"{changes[i]:+.9f}" for i in (1, 3, 5)))
