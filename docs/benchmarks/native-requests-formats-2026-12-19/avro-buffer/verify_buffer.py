# SPDX-License-Identifier: Apache-2.0
"""Check the paired Avro passes against each other and the frozen inputs."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "first-use"))
import verify_first_use as baseline
from verify_inputs import clocks, formats, index
from verify_scoped import check_files, check_trace, validate_pair

PAIR = "0fd26f15d9c9b85098c5890611b13b8855d3a81c98424e186d8edf4eee93a121"
PROJECTION_PAIR = "9284af0e26bf5facf5720bbfc354134953dacd9b47117cc8f959b9ba1632ef9d"


def check_builds(pair, runs, writers):
    for key in ("answer_sha256", "declaration_sha256"):
        if not formats.valid_sha(pair[key]) or pair[key] != pair["prior_" + key]:
            raise ValueError("different declarations or answers")
    if (any(pair[k] != 159 for k in ("packets", "prior_packets"))
            or any(pair[k] != 3 for k in ("tolerance_fields", "prior_tolerance_fields"))):
        raise ValueError("incomplete answer check")
    for run in runs:
        if (run["attempts"] != 159 or run["status"] != {"passed": 159} or run["controls"] != 53
                or run["formats"] != ["avro"] or run["source_writers"] != writers
                or set(run["commitments"]) != {"controls", "finished", "inputs", "seal"}
                or set(run["runtime"]) != {"library", "binary"}
                or not all(map(formats.valid_sha, (*run["commitments"].values(), *run["runtime"].values())))):
            raise ValueError("incomplete Avro pass")
    left, right = runs
    if (any(left[k] == right[k] for k in ("revision", "tree"))
            or any(left["runtime"][k] == right["runtime"][k] for k in ("library", "binary"))):
        raise ValueError("expected independent native builds")


def check_reads(before, after):
    reduced = 0
    for old, new in zip(before, after, strict=True):
        a, b = (int(r["data_read_requests"]) for r in (old, new))
        if (not 0 < b <= a or old.keys() != new.keys()
                or any(old[k] != new[k] for k in old if k != "data_read_requests")
                or old["row_groups_read"] != old["row_groups_total"]):
            raise ValueError("changed input coverage or unexpected reads")
        reduced += b < a
    if (len(after) != 159 or reduced != 158
            or sum(int(r["data_read_requests"]) for r in before) != 127_253
            or sum(int(r["data_read_requests"]) for r in after) != 32_002
            or sum(int(r["input_batches"]) for r in after) != 154_301
            or sum(int(r["rows_decoded"]) for r in after) != 115_007_550
            or sum(int(r["data_read_bytes"]) for r in after) != 16_655_292_348):
        raise ValueError("incomplete read accounting")


def verified():
    _, _, pairs = baseline.verified()
    main = [r for r, _, _ in pairs]
    saved = json.loads(formats.checked(baseline.HERE / "runs.json", baseline.RUNS))["candidate"]

    def frozen(name):
        return formats.rows(baseline.HERE / "candidate" / name, saved["files"][name])

    pair = json.loads(formats.checked(HERE / "verified.json", PAIR))
    builds = [("control", "parent_manifest", "prior_trace"), ("candidate", "manifest", "trace")]
    runs = [json.loads(formats.checked(HERE / side / "run.json", pair[key])) for side, key, _ in builds]
    check_builds(pair, runs, saved["writers"])
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    sources = index(frozen("sources.csv"), "format", "profile", "table")
    extra = frozen("formats.csv")
    lanes = [r for r in frozen("source-workers.csv") if r["format"] == "avro"]
    seen = {r["packet_sha256"] for r in extra} | {r["current_packet_sha256"] for r in main}
    traces, observations, totals = [], [], []
    for (side, _, key), run in zip(builds, runs, strict=True):
        files = formats.rows(HERE / side / "sources.csv", run["sources"])
        check_files("avro", files, sources)
        formats.validate_sources([r for r in sources.values() if r["format"] != "avro"] + files, recipe)
        rows = formats.rows(HERE / side / "observations.csv", run["observations"])
        if seen.intersection(r["packet_sha256"] for r in rows):
            raise ValueError("reused observation")
        seen.update(r["packet_sha256"] for r in rows)
        combined = [r for r in extra if r["format"] != "avro"] + rows
        totals.append(formats.validate_requests(main, combined, denied=None)["avro"])
        trace = formats.rows(HERE / side / "reader.csv", pair[key])
        check_trace("avro", trace, rows, lanes)
        traces.append(trace)
        observations.append(rows)
    check_reads(*traces)
    if any(totals[1][i] >= totals[0][i] for i in (1, 3, 5)):
        raise ValueError("complete Avro totals do not support retention")
    return totals, observations


def check_projection(pair, before, after, trace, workers, previous, fresh):
    if pair["prior_trace"] != pair["trace"]:
        raise ValueError("projected values changed the reader trace")
    for rows in (before, after):
        check_trace("avro", trace, rows, workers)
    if (any(fresh[i] <= previous[i] for i in (1, 3, 5))
            or any(a["seq"] != b["seq"] or a["rows"] != b["rows"]
                   or a["packet_sha256"] == b["packet_sha256"]
                   for a, b in zip(before, after, strict=True))):
        raise ValueError("unexpected projection result or recycled packets")


def verified_projection():
    """Reconcile the dropped trial against its integrated first-use parent."""
    directory = HERE / "projection"
    totals, _, pairs = baseline.verified(owners=True)
    main = [r for r, _, _ in pairs]
    record = formats.checked(baseline.OWNERS / "runs.json", baseline.OWNER_RUNS)
    parent = json.loads(record)["candidate"]
    pair = json.loads(formats.checked(directory / "verified.json", PROJECTION_PAIR))
    run = json.loads(formats.checked(directory / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent, "avro")

    def saved(name):
        return formats.rows(baseline.OWNERS / "candidate" / name, parent["files"][name])

    prior = saved("formats.csv")
    rows = formats.rows(directory / "observations.csv", run["observations"])
    known = {r["current_packet_sha256"] for r in main} | {r["packet_sha256"] for r in prior}
    if any(r["packet_sha256"] in known for r in rows):
        raise ValueError("reused observation")
    sources = index(saved("sources.csv"), "format", "profile", "table")
    files = formats.rows(directory / "sources.csv", run["sources"])
    check_files("avro", files, sources)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources([r for r in sources.values() if r["format"] != "avro"] + files, recipe)
    combined = [r for r in prior if r["format"] != "avro"] + rows
    fresh = formats.validate_requests(main, combined, denied=None)["avro"]
    before = [r for r in prior if r["format"] == "avro"]
    workers = [r for r in saved("source-workers.csv") if r["format"] == "avro"]
    trace = formats.rows(directory / "reader.csv", pair["trace"])
    check_projection(pair, before, rows, trace, workers, totals["avro"], fresh)
    return (totals["avro"], fresh), (before, rows)


def report(*, regressions=False, projection=False):
    (control, candidate), observed = verified_projection() if projection else verified()
    changes = [(b, [y - x for x, y in zip(clocks.phases(a, a), clocks.phases(b, b), strict=True)])
               for a, b in zip(*observed, strict=True)]
    if regressions:
        for row, delta in changes:
            if delta[1] > 0 or delta[3] > 0 or delta[5] > 0:
                print(row["seq"], row["query"], *(f"{delta[i]:+.9f}" for i in (1, 3, 5)))
    lines = ["| Clock | Control | Candidate | Lower on |", "| --- | ---: | ---: | ---: |"]
    for i, name in enumerate(clocks.CLOCKS):
        lower = sum(delta[i] < 0 for _, delta in changes)
        lines.append(f"| {name} | {control[i]:.6f} | {candidate[i]:.6f} | {lower} |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv, projection="--projection" in sys.argv))
