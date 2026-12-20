# SPDX-License-Identifier: Apache-2.0
"""Audit the focused setup profiles offline. No engine or benchmark imports."""
import csv
from hashlib import sha256
from itertools import product
import json
from pathlib import Path
import re
from statistics import mean, median

HERE = Path(__file__).resolve().parent
BASE = HERE.parent / "row-delivery"
RUNS = "0c61a9cadec7437653044d15ec4ea0614d594537b7881894e690b475ec985faa"
REQUESTS = "55abc76e04885a9cb697c3d5181d3841f80b7f695de7c963c8e4e92d25b6f8d7"
COMPONENTS = "3b3a9bedf0afff36cb8a2f9524fdb652c9be1d78128c1a363b9657c650885194"
APIS = ("top-df", "context-df", "session-df", "top-sql", "context-sql", "session-sql",
        "native-typed", "native-sql")
SHAPES = ("join", "top_k", "window")
EXAMPLES = ("scan_sum", "join", "top_k")
MODES = ("source", "wheel")
# These sets partition setup. Detail columns after unobserved are subsets or counts.
GROUPS = {
    "Compile source": "compile",
    "Generate dataclass methods": "class_methods",
    "Other dataclass work": "class_other",
    "Read and load code": "bytecode source_read code_load miss",
    "Module bodies, exports and dependencies": "module export dependencies",
    "Client, source, resources and schema": "client source resources schema",
    "Adapter, frame and SQL fragments": "adapter frame sql_fragments",
    "Observer and uncovered": "observer unobserved",
}


def checked(path, digest):
    data = path.read_bytes()
    if sha256(data).hexdigest() != digest:
        raise ValueError(f"changed evidence in {path.name}")
    return data


def rows(path, digest):
    return list(csv.DictReader(checked(path, digest).decode().splitlines()))


def parent():
    files = json.loads(checked(BASE / "runs.json", RUNS))["candidate"]["files"]

    def read(name):
        return rows(BASE / "candidate" / name, files[name])

    retained = read("observations.csv")
    for row, clock in zip(retained, read("public-clocks.csv"), strict=True):
        if any(row[k] != clock[k] for k in ("seq", "current_packet_sha256")):
            raise ValueError("mismatched public clock")
        row.update(clock)
    return retained, read("formats.csv")


def schedule():
    shapes = SHAPES + ("scan_sum", "selective_filter", "high_cardinality_group")
    sizes = ("small", "shuffled", "million", "scale")
    other = ("arrow-ipc", "vortex", "csv", "orc", "avro", "direct-vortex")
    surfaces = ("cli_sql", "embedded_workflow", "python_sql", "typed_relation")
    cells = set(product(["dataframe"], ["parquet"], sizes, shapes))
    cells.update(product(["dataframe"], other, ["small"], SHAPES))
    cells.update(product(surfaces, ["parquet"], ["small"], SHAPES))
    cells.update(product(["application"], ["parquet"], ["small"], EXAMPLES))
    return {(m, *cell) for m in MODES for cell in cells} | set(
        product(["wheel"], APIS, ["parquet"], ["small"], EXAMPLES)
    )


def ns(row, fields):
    return sum(int(row[k + "_ns"]) for k in fields.split())


def stages(row):
    if row["study"] == "entry":
        return {"start": ns(row, "import owner declare pre"), "call": ns(row, "call"),
                "deliver": ns(row, "deliver")}
    if row["study"] == "declaration":
        return {"declare": ns(row, "declare"), "load": ns(row, "load")}
    keys = ("setup", "pre", "call", "bind") if row["surface"] == "dataframe" else ("setup",)
    return {k: ns(row, k) for k in keys}


def check_requests(requests, retained, extra):
    packets = {r.get("current_packet_sha256") or r["packet_sha256"]: r for r in retained + extra}
    seen, traces, jobs, answers, proofs = set(), set(), {}, {}, {}
    for i, r in enumerate(requests):
        api = r["surface"]
        study = "entry" if api in APIS else "declaration" if api == "application" else "adapter"
        cell = tuple(r[k] for k in ("mode", "surface", "format", "profile", "query"))
        if (r["id"] != str(i) or cell in seen or r["trace"] in traces or study != r["study"]
                or any(v and int(v) < 0 for k, v in r.items() if k.endswith("_ns"))):
            raise ValueError("invalid setup observation")
        seen.add(cell)
        traces.add(r["trace"])
        present = {"trace"}
        if study == "adapter":
            present.update(("packet", "job"))
            p = packets.get(r["packet"])
            if (not p or any(p[k] != r[k] for k in ("seq", "profile", "format", "query", "surface"))
                    or jobs.setdefault(r["packet"], r["job"]) != r["job"]):
                raise ValueError("unpaired retained request")
            if api != "cli_sql" and ns(r, "pre call post") != ns(r, "collect"):
                raise ValueError("invalid collect split")
            ns(r, "setup load deliver")
        elif r["seq"]:
            raise ValueError("unexpected retained request")
        if study == "declaration":
            if r["engine_ns"] or r["call_ns"] or r["collect_ns"] or r["deliver_ns"]:
                raise ValueError("standalone declaration cannot execute")
        else:
            present.add("actual")
            if answers.setdefault(cell[-2:], r["actual"]) != r["actual"]:
                raise ValueError("typed answer mismatch")
            if not 0 < ns(r, "engine") <= ns(r, "collect" if api == "cli_sql" else "call"):
                raise ValueError("engine outside native call")
        if api in ("dataframe", "application"):
            present.add("declaration")
            if proofs.setdefault(cell[-3:], r["declaration"]) != r["declaration"]:
                raise ValueError("schema or source reference mismatch")
        for k in ("trace", "packet", "job", "actual", "declaration"):
            if (k in present and not re.fullmatch("[0-9a-f]{64}", r[k])) or (k not in present and r[k]):
                raise ValueError(f"invalid {k} identity")
    if seen != schedule():
        raise ValueError("missing first-use control")
    if len(jobs) != 54 or len(set(jobs.values())) != 54:
        raise ValueError("missing retained request")


def check_components(requests, components):
    expected = {(r["id"], name): n for r in requests for name, n in stages(r).items()}
    result = {}
    for row in components:
        key = row["id"], row["stage"]
        data = {k: int(v) for k, v in row.items() if k not in ("id", "stage")}
        fields = list(data)
        total = sum(data[k] for k in fields[1:fields.index("unobserved") + 1])
        if (key in result or min(data.values()) < 0 or total != expected.get(key) or total != data["ns"]
                or sum(v for k, v in data.items() if k.startswith("compile_")) > data["compile"]
                or sum(v for k, v in data.items() if k.startswith("dep_")) > data["dependencies"]
                or data["extension_load"] > data["extension"]
                or data["collect_calls"] != int(row["stage"] == "call")):
            raise ValueError(f"invalid stage or overlapping time for {key}")
        result[key] = data
    if result.keys() != expected.keys():
        raise ValueError("missing stage")
    return result


def verified():
    requests = rows(HERE / "requests.csv", REQUESTS)
    retained, extra = parent()
    check_requests(requests, retained, extra)
    components = check_components(requests, rows(HERE / "components.csv", COMPONENTS))
    return retained, requests, components


def report():
    retained, requests, parts = verified()
    frames = [[r for r in requests if r["mode"] == m and r["surface"] == "dataframe"] for m in MODES]

    def time(row, phase, keys):
        data = parts[row["id"], phase]
        return sum(data[k] for k in keys.split()) / 1e6

    def intervals(group, keys):
        return mean(ns(r, keys) for r in group) / 1e6

    def table(title, names, records):
        return "\n".join(["| " + title + " | " + " | ".join(names) + " |",
                          "| --- |" + " ---: |" * len(names), *[
                              "| " + name + " | " + " | ".join(values) + " |" for name, values in records]])

    def costs():
        for label, keys in GROUPS.items():
            values = []
            for group in frames:
                avg = mean(time(r, "setup", keys) for r in group)
                values.extend((f"{avg:.3f}", f"{100 * avg / intervals(group, 'setup'):.1f}%"))
            yield label, values
        yield "Total", [s for group in frames for s in (f"{intervals(group, 'setup'):.3f}", "100%")]

    def apis():
        for api in APIS:
            group = [r for r in requests if r["surface"] == api]
            phases = ("import", "owner", "declare", "pre", "import owner declare pre",
                      "call", "post deliver", "import owner declare pre call post deliver", "repeat bind")
            yield api, [f"{intervals(group, k):.3f}" for k in phases]

    def by_size():
        for size in ("small", "shuffled", "million", "scale"):
            group = [r for r in retained if r["profile"] == size and r["surface"] == "dataframe"]
            setup = [float(r["setup_s"]) for r in group]
            share = sum(setup) / sum(float(r["workflow_s"]) for r in group)
            yield size, [str(len(group)), f"{sum(setup):.6f}", f"{median(setup) * 1000:.3f}", f"{share:.1%}"]

    def binding_by_shape():
        wheel = [r for r in requests if r["mode"] == "wheel" and r["surface"] == "dataframe"]
        for query in dict.fromkeys(r["query"] for r in wheel):
            group = [r for r in wheel if r["query"] == query]
            bind = intervals(group, "bind")
            fragments = mean(time(r, "bind", "sql_fragments") for r in group)
            calls = mean(parts[r["id"], "bind"]["tokenize_sql_calls"] for r in group)
            yield query, [str(len(group)), f"{intervals(group, 'frame'):.3f}", f"{bind:.3f}",
                          f"{fragments:.3f}", f"{fragments / bind:.1%}", f"{calls:g}",
                          f"{intervals(group, 'cached'):.3f}"]

    def repeated():
        for mode, group in zip(MODES, frames, strict=True):
            out = [f"{intervals(group, k):.3f}" for k in
                   ("pre", "new_client new_frame", "backend", "rebind", "frame", "bind", "cached")]
            yield mode, out

    return "\n\n".join((
        table("DataFrame size", ["Count", "Setup s", "Median ms", "Workflow share"], by_size()),
        table("Setup", ["Source ms", "Share", "Wheel ms", "Share"], costs()),
        table("Mode", ["First pre-call", "New client + frame", "New backend", "New bind",
                       "Same client frame", "Same client bind", "Cached bind"], repeated()),
        table("Wheel, reused client", ["Count", "Frame ms", "Bind ms", "SQL fragments ms",
                                      "Share of bind", "Tokenizations", "Cached bind ms"], binding_by_shape()),
        table("Entry", ["Import", "Owner", "Declare", "Deferred", "Before call",
                        "Native call", "After call", "Through delivery", "New declaration + bind"], apis()),
    ))


if __name__ == "__main__":
    print(report())
