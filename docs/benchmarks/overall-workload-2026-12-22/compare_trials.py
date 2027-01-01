# SPDX-License-Identifier: Apache-2.0
"""Reconcile two completed four-input trials offline. Never launch a worker."""

import argparse
from collections import Counter, defaultdict
import csv
from hashlib import sha256
from io import StringIO
import json
from math import ceil
from pathlib import Path
from statistics import geometric_mean, median
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "benchmarks" / "traditional_analytics"))
from query_surface.overall_workload import boundary, impact, packet  # noqa: E402

INPUTS = {"ShardLoom": "Parquet", "Vortex": "Direct Vortex", "ORC": "ORC", "IPC": "Arrow IPC"}
RIVALS = packet.ENGINES[1:]
CLOCKS = ("declaration_ns", "collect_ns", "arrow_export_ns", "sql_to_arrow_ns", "engine_ns")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def indexed(rows):
    result = {packet.key(row): row for row in rows}
    require(len(result) == len(rows) == 111, "expected 111 distinct requests")
    return result


def read(folder):
    meta = json.loads((folder / "environment.json").read_text())
    with (folder / "cases.csv").open(newline="") as stream:
        rows = indexed([dict(r, budget_mib=int(r["budget_mib"])) for r in csv.DictReader(stream)])
    if "observation" in meta:
        require(not {"decision", "comparable_110", "parent_sha256"}.intersection(meta),
                "observation cannot carry a performance decision")
        observed = meta["observation"]
        require(observed["cases"] == 111, "incomplete observation")
        for metric in ("engine_ns", "sql_to_arrow_ns"):
            require(sum(clocks(r, meta, "ShardLoom")[metric] for r in rows.values()) == observed[metric],
                    "observation total does not reconcile")
    else:
        require(meta["decision"]["cases"] == 111, "incomplete decision")
    for r in rows.values():
        require((r["family"], r["suite"], r["focus"]) ==
                (packet.family(r), packet.suite(r), impact.focus(r)), "changed grouping")
        require(r["budget_mib"] == (256 if r["suite"] == "Constrained" else 2048), "changed grant")
    sessions = list(dict.fromkeys((r["profile"], r["budget_mib"]) for r in rows.values()))
    require(len(sessions) == 6, "changed session count")
    require({r["case"] for r in rows.values() if r["common"] == "False"} ==
            {"q01", "monthly_like"}, "changed semantic exclusions")
    for name in INPUTS:
        info = evidence(meta, name)
        require([(s["profile"], s["budget_mib"]) for s in info["sessions"]] == sessions,
                "changed sessions")
        require(info["build"] == meta["engines"]["ShardLoom"]["build"], "mixed native builds")
    return meta, rows


def evidence(meta, name):
    return meta["engines"][name] if name == "ShardLoom" else meta[name.lower()]


def clocks(row, meta, name):
    if row["case"] == "monthly_like":
        require(row[name + "_status"] == "semantics" and
                row[name + "_detail"] == "verified truncating cast", "unverified cast")
        if name == "ShardLoom":
            restored = (meta["observation"]["verified_cast"] if "observation" in meta
                        else meta["decision"]["candidate_cast"])
        else:
            restored = evidence(meta, name)["verified_cast"]
        values = {k: restored[k] for k in CLOCKS}
    else:
        require(row[name + "_status"] == "pass", "incomplete answer")
        values = {k: int(row[name + "_" + k]) for k in CLOCKS}
    require(all(type(n) is int and n >= 0 for n in values.values())
            and values["engine_ns"] > 0 and values["sql_to_arrow_ns"] > 0
            and sum(values[k] for k in CLOCKS[:3]) == values["sql_to_arrow_ns"], "invalid clocks")
    return values


def reference(row):
    common = row["case"] not in {"monthly_like", "q01"}
    require(row["common"] == str(common), "changed common population")
    if not common:
        return None
    require(all(row[n + "_status"] == "pass" for n in RIVALS), "unmatched rival")
    value, rival = min((int(row[n + "_sql_to_arrow_ns"]), n) for n in packet.eligible(row))
    require(value > 0 and rival == row["local_fastest_eligible"] and
            int(row["ShardLoom_sql_to_arrow_ns"]) - value == int(row["local_gap_ns"]),
            "incorrect reference")
    return value, rival


def pair(before, after):
    a, left = read(before)
    b, right = read(after)
    require(boundary.same_measurement(a["comparison"], b["comparison"], columnar_only=True)
            and list(left) == list(right),
            "changed host, protocol, programs or request order")
    require(all(a["engines"][n] == b["engines"][n] for n in RIVALS), "changed rival runs")
    for name in ("vortex", "orc", "ipc"):
        require(a[name]["manifest_sha256"] == b[name]["manifest_sha256"]
                and boundary.same_measurement(a[name]["comparison"], b[name]["comparison"], columnar_only=True),
                "changed input or protocol")
    if a["comparison"] != b["comparison"] or any(
            a[k]["comparison"] != b[k]["comparison"] for k in ("vortex", "orc", "ipc")):
        for trial in (a, b):
            require(all(trial[k]["comparison"]["programs"] == trial["comparison"]["programs"]
                        for k in ("vortex", "orc", "ipc")), "mixed program revisions within a trial")
    rows = []
    seen = set()
    for key, x in left.items():
        y = right[key]
        require(x["sql_sha256"] == y["sql_sha256"] and reference(x) == reference(y)
                and all(x[k] == y[k] for k in x if k.startswith(RIVALS)), "changed SQL or rival")
        session = x["profile"], x["budget_mib"]
        first = session not in seen
        seen.add(session)
        for name, label in INPUTS.items():
            old, new = clocks(x, a, name), clocks(y, b, name)
            rival = reference(y) if name == "ShardLoom" else None
            item = {k: y[k] for k in (*packet.IDENTITY, "suite", "family", "focus", "sql_sha256")}
            item.update(input=label, call="First" if first else "Later", status=y[name + "_detail"] or y[name + "_status"],
                        rival=rival[1] if rival else "", reference_ns=rival[0] if rival else "")
            for clock in CLOCKS:
                item.update({f"before_{clock}": old[clock], f"after_{clock}": new[clock],
                             f"delta_{clock}": new[clock] - old[clock]})
            rows.append(item)
    for side, meta in (("before", a), ("after", b)):
        total = sum(r[side + "_sql_to_arrow_ns"] for r in rows if r["input"] == "Parquet")
        expected = (meta["observation"]["sql_to_arrow_ns"] if "observation" in meta
                    else meta["decision"]["candidate_ns"])
        require(total == expected, "Parquet total does not reconcile")
    require(sum(bool(r["reference_ns"]) for r in rows) == 109, "incomplete reference")
    return rows


def serialize(rows):
    stream = StringIO()
    writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(sorted(rows, key=lambda r: -r["delta_sql_to_arrow_ns"]))
    return stream.getvalue()


def ratios(pairs):
    values = sorted(after / before for before, after in pairs)
    return (geometric_mean(values), median(values), values[ceil(0.95 * len(values)) - 1], values[-1])


def line(label, pairs):
    old = sum(a for a, _ in pairs)
    new = sum(b for _, b in pairs)
    extra = sum(max(0, b - a) for a, b in pairs)
    wins = sum(b < a for a, b in pairs)
    slow = sum(b > a for a, b in pairs)
    tail = " | ".join(f"{x:.3f}×" for x in ratios(pairs))
    return (f"| {label} | {len(pairs)} | {wins} | {slow} | {old / 1e6:.3f} | {new / 1e6:.3f} "
            f"| {extra / 1e6:.3f} | {tail} |")


def table(rows, column, a, b, total):
    groups = defaultdict(list)
    for row in rows:
        groups[row[column]].append((row[a], row[b]))
    lines = [
        "| Group | Calls | Faster | Slower | Base ms | Current ms | Positive ms | Geo | p50 | p95 | Max |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    ordered = sorted(groups.items(), key=lambda kv: (-sum(max(0, b - a) for a, b in kv[1]), kv[0]))
    return [*lines, *(line(label, values) for label, values in ordered),
            line(total, [(r[a], r[b]) for r in rows]), ""]


def describe(rows, before, after):
    par = [r for r in rows if r["input"] == "Parquet"]
    rivals = [r for r in par if r["reference_ns"]]
    observed = any("observation" in json.loads((folder / "environment.json").read_text())
                   for folder in (before, after))
    title = ("Informational timing comparison" if observed else
             "Where the retained changes helped and where time remains")
    scope = (["These observations carry no performance decision."] if observed else [
        "Only the full Parquet workflow determines the speed decision for each trial.",
        "This comparison spans multiple changes and does not revise those decisions."])
    lines = [
        f"# {title}", "",
        f"[Control](../{before.name}/README.md) · [Current](../{after.name}/README.md) ·",
        "[Every paired call, largest workflow regression first](pairs.csv)", "",
        "One observation per request and build. Each table partitions its own population.",
        "A ratio below one means the current build was faster. Positive ms adds only",
        "the slower results, before subtracting any wins. Geo is the geometric mean",
        "of individual ratios. The median and nearest-rank p95 describe the spread",
        "across queries. They do not estimate run-to-run variation.", "",
        "## Remaining Parquet SQL through Arrow gaps", "",
        "The base is the fastest eligible saved local rival for each common request.",
        "The 256 MiB requests exclude uncapped Polars. The monthly cast and TPC-H Q01",
        "differ in semantics across engines and are excluded only from this comparison.",
        "The first table assigns each request to one investigation. These differences",
        "include the full call and cannot identify time spent inside any one operator.", "",
        *table(rivals, "focus", "reference_ns", "after_sql_to_arrow_ns", "All common"),
        "### Same comparison by workload", "",
        *table(rivals, "workload", "reference_ns", "after_sql_to_arrow_ns", "All common"),
        "### Same comparison by suite", "",
        *table(rivals, "suite", "reference_ns", "after_sql_to_arrow_ns", "All common"),
        "## Paired ShardLoom observations", "",
        "These tables use the integrated control on identical inputs. The monthly cast",
        "uses the verified truncating result on both builds. Session setup is separate.",
        *scope, "",
        "### First and later Parquet calls in the six sessions", "",
        "First calls include one-time work such as loading Arrow. Each session starts",
        "with a different query or dataset, so their totals cannot isolate that cost.",
        "The paired file preserves declaration, collect, export and engine separately.",
        "Engine is inside collect. The other three clocks sum to SQL through Arrow.", "",
        *table(par, "call", "before_sql_to_arrow_ns", "after_sql_to_arrow_ns", "All Parquet"),
        "### SQL through Arrow by input", "",
        *table(rows, "input", "before_sql_to_arrow_ns", "after_sql_to_arrow_ns", "All inputs"),
        "### Engine by input", "",
        *table(rows, "input", "before_engine_ns", "after_engine_ns", "All inputs"),
        "### Parquet SQL through Arrow by family", "",
        *table(par, "family", "before_sql_to_arrow_ns", "after_sql_to_arrow_ns", "All Parquet"),
        "### Parquet engine by family", "",
        *table(par, "family", "before_engine_ns", "after_engine_ns", "All Parquet"),
        "### Largest observed Parquet workflow increases", "",
        "| Profile | MiB | Query | Extra ms | Engine change ms |",
        "| --- | ---: | --- | ---: | ---: |",
    ]
    for r in sorted((r for r in par if r["delta_sql_to_arrow_ns"] > 0),
                    key=lambda r: -r["delta_sql_to_arrow_ns"])[:8]:
        lines.append(f"| {r['profile']} | {r['budget_mib']} | `{r['case']}` "
                     f"| {r['delta_sql_to_arrow_ns'] / 1e6:.3f} | {r['delta_engine_ns'] / 1e6:+.3f} |")
    lines.extend([
        "", "## Reproduce", "",
        "From this directory, compare the two committed receipts without executing queries.", "",
        "```sh",
        f"python3 ../compare_trials.py ../{before.name} .",
        "```", "",
        "With the original worker receipt directory, add `--workers PATH` to check",
        "the input identities, output digests, native reservations and no-fallback fields.",
        "The [resource receipt](paired_resources.json) preserves these checks.",
        "Sampled resident memory covers supervised processes together. A native grant",
        "bounds tracked state. Neither quantity establishes a process memory cap.",
        "There is no new CPU study, rival pass or ClickBench ranking here.", "",
    ])
    return "\n".join(lines)


def fingerprint(value):
    body = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return sha256(body.encode()).hexdigest()


def resources(folder, workers, name):
    meta, rows = read(folder)
    info = evidence(meta, name)
    suffix = "" if name == "ShardLoom" else "-" + name.lower()
    run = workers / ("shardloom-" + folder.name + suffix)
    finished = run / "finished.json"
    require(packet.digest(finished) == info["receipt_sha256"], "unsealed runtime")
    finish = json.loads(finished.read_text())
    require(not finish["guard_failures"], "invalidated pass")
    for file in ("admission.json", "records.jsonl"):
        require(packet.digest(run / file) == finish["files"][file], "changed raw data")
    seal = json.loads((run / "admission.json").read_text())
    require(seal["engine"] == "ShardLoom" and seal["build"] == info["build"] and
            seal["comparison"] == info.get("comparison", meta["comparison"]), "wrong executable")
    files = seal["inputs"]
    require(len(files) == 17, "unexpected frozen input count")
    peaks = Counter()
    outputs = {}
    for line in (run / "records.jsonl").read_text().splitlines():
        record = json.loads(line)
        case, obs = record["case"], record["observation"]
        key = packet.key(case)
        require(key not in outputs and key in rows and obs["status"] == "returned", "wrong case")
        require(rows[key]["sql_sha256"] == sha256(case["sql"].encode()).hexdigest(), "changed SQL")
        fields = obs["fields"]
        require(fields["fallback_attempted"] == fields["external_engine_invoked"] ==
                fields["local_primitive_native_io_fallback_attempted"] == "false", "delegation")
        require((fields.get("native_source_demand_prepared_input_bytes_written", "0") == "0"
                 if name == "Vortex" else fields["native_source_demand_prepared_input_bytes_written"] == "0"),
                "implicit preparation")
        current = {k: obs[k] for k in CLOCKS[:-1]}
        current["engine_ns"] = int(fields["native_query_execution_nanos"])
        require(current == clocks(rows[key], meta, name), "changed observation")
        budget = case["budget_mib"]
        peak = int(fields["execution_resource_observed_native_peak_reserved_bytes"])
        require(0 <= peak <= budget << 20, "native budget exceeded")
        peaks[budget] = max(peak, peaks[budget])
        outputs[key] = fingerprint([obs["schema"], obs["answer"]])
    require(list(outputs) == list(rows), "incomplete or reordered result set")
    return dict(receipt=info["receipt_sha256"], checked=len(outputs),
                fallback_attempted=False, external_engine_invoked=False,
                max_native_reserved_bytes_by_mib=dict(peaks),
                max_sampled_owned_rss_bytes=max(s["owned_rss_bytes"] for s in finish["samples"]),
                generation_sha256=fingerprint(files),
                inputs={k: v["sha256"] for k, v in files.items()},
                ordered_output_sha256=fingerprint(list(outputs.items())))


def compare_resources(before, after, workers):
    report = {}
    for name, label in INPUTS.items():
        a = resources(before, workers, name)
        b = resources(after, workers, name)
        shared = {}
        for k in ("checked", "ordered_output_sha256", "generation_sha256", "inputs",
                  "fallback_attempted", "external_engine_invoked"):
            require(a[k] == b[k], "different input identities, schema or exact answer")
            shared[k] = b.pop(k)
            del a[k]
        report[label] = dict(**shared, before=a, after=b)
    return json.dumps(report, indent=2, sort_keys=True) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    parser.add_argument("--workers", type=Path)
    args = parser.parse_args()
    before, after = args.before.resolve(), args.after.resolve()
    rows = pair(before, after)
    files = {"pairs.csv": serialize(rows), "comparison.md": describe(rows, before, after)}
    if args.workers:
        files["paired_resources.json"] = compare_resources(before, after, args.workers)
    for name, data in files.items():
        require((after / name).read_text() == data, f"does not reproduce {name}")
    print(f"{len(rows)} calls reconciled across {len(INPUTS)} inputs")


if __name__ == "__main__":
    main()
