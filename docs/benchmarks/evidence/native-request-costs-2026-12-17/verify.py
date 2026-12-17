# SPDX-License-Identifier: Apache-2.0
"""Check the request diagnostic without importing an engine or replaying a query."""

import csv
import hashlib
import io
from collections import Counter, defaultdict
from itertools import product
from pathlib import Path


HERE = Path(__file__).resolve().parent
DIGESTS = {
    "requests": "289c1d41513ad2f1f4d51be4cc041e66610d91c9d479212199f9006f911aad37",
    "observations": "8e1bb07c18787139d1121757959b256bbaf4000aa7cb52d3b8af790d079b86fa",
    "engine": "ab298406c3e870c8c5e3f85145240699d406e2c53f99f4e1a11e2ed3573e60e2",
    "consumers": "dd7f74d1c21300eaae698142796596d328926501050d07a4e7ea436cc6263067",
    "overlap": "c57a30bb97e89e126462974a44a397c73786bfb770c11cf6e4139de343c313ba",
    "dataframe": "58d655c3a7fea20471c947d57783e442abc43989a40efd84ee60be2734843571",
}
QUERIES = ("scan_sum", "selective_filter", "high_cardinality_group", "join", "top_k", "window")
FORMATS = ("arrow-ipc", "parquet", "vortex")
PROFILES = ("small", "shuffled", "million", "scale")
INTERFACES = ((20, 797, 798), (63, 801, 802), (4, 805, 806))
BANDS = ("setup", "collect_before_engine", "engine", "collect_after_engine", "delivery")


def require(ok, context):
    if not ok:
        raise ValueError(f"diagnostic mismatch at {context}")


def read(name):
    data = (HERE / f"{name}.csv").read_bytes()
    require(hashlib.sha256(data).hexdigest() == DIGESTS[name], name)
    return list(csv.DictReader(io.StringIO(data.decode("utf-8"))))


def index(rows, *keys):
    result = {}
    for row in rows:
        key = (int(row["seq"]), *(row[k] for k in keys))
        require(key not in result, key)
        result[key] = row
    return result


def check_request(r, obs):
    seq = int(r["seq"])
    require(obs["expected_sha256"] == obs["actual_sha256"], seq)
    require(obs["external_engine_invoked"] == obs["fallback_attempted"] == "false", seq)
    for key in ("prepare.bind", "prepare.admit", "prepare.compile", "collect.native",
                "engine.root", "runtime.session"):
        require(r[key + "_calls"] == "1", (seq, key))
    declarations = obs["declarations"].split()
    for kind in ("sql", "typed"):
        require(declarations.count(kind) == int(r[f"declare.{kind}_calls"]), (seq, kind))
    if r["surface"] == "dataframe" and r["query"] == "join":
        require(declarations == "typed typed sql sql sql typed".split(), seq)
    if r["surface"] in ("python_sql", "typed_relation"):
        require(declarations == (["sql"] if r["surface"] == "python_sql" else ["typed"]), seq)
    opened = int(r["source.file_open_calls"])
    require(opened == 1 + (r["query"] == "join"), seq)
    for fmt, field in (("parquet", "parquet"), ("arrow-ipc", "ipc"), ("vortex", "vortex")):
        require(int(r[field + ".footer_calls"]) == (opened if r["format"] == fmt else 0), seq)
    for owner in ("hidden", "topk"):
        require(0 <= int(obs[owner + "_text_calls"]) <= int(r["payload.text_canonical_calls"]), seq)
        require(0 <= int(obs[owner + "_text_ns"]) <= int(obs["text_ns"]), seq)
    require(int(obs["hidden_text_ns"]) <= int(obs["hidden_ns"]), seq)
    n = {k[:-3]: int(v) for k, v in r.items() if k.endswith("_ns")}
    require(min(n.values()) >= 0, seq)
    require(n["engine"] == n["engine_reported"] + n["engine_guard_edge"], seq)
    require(n["collect"] == sum(n[b] for b in BANDS[1:-1]), seq)
    require(n["public"] == sum(n[b] for b in BANDS), seq)
    child_bands = list(r)[list(r).index("launch_ns"):list(r).index("trace_and_exit_ns") + 1]
    require(n["child"] == sum(int(r[k]) for k in child_bands), seq)
    require(max(n["engine_guard_edge"], n["calibration_drift"], n["worst_best_sync"]) <= 166, seq)


def check_workers(requests, overlap, engine, consumers):
    covered, solo, decisions = Counter(), Counter(), Counter()
    for (seq, names), row in index(overlap, "families").items():
        groups = names.split(" + ")
        elapsed = int(row["elapsed_ns"])
        require(groups == sorted(set(groups)) and elapsed > 0, (seq, names))
        for group in groups:
            covered[seq, group] += elapsed
            if len(groups) == 1:
                solo[seq, group] += elapsed
        decisions[seq] += elapsed
    require(decisions == {seq: int(r["engine_ns"]) for (seq,), r in requests.items()}, "coverage")
    require(set(covered) == set(engine), "families")
    for key, row in engine.items():
        require(covered[key] == int(row["any_ns"]) <= int(row["thread_ns"]), key)
        require(solo[key] == int(row["alone_ns"]), key)
        require(covered[key] - solo[key] == int(row["shared_ns"]), key)
    charged = Counter()
    for (seq, owner, name), row in consumers.items():
        key = seq, name
        require(0 <= int(row["any_ns"]) <= min(covered[key], int(row["thread_ns"])), (seq, owner))
        charged[key] += int(row["thread_ns"])
    for key, total in charged.items():
        require(total <= int(engine[key]["thread_ns"]), key)


def check_population(req, obs):
    require(len(req) == len(obs) == 84 and req.keys() == obs.keys(), "request keys")
    frame = [r for r in req.values() if r["surface"] == "dataframe"]
    require(Counter((r["query"], r["profile"], r["format"]) for r in frame)
            == Counter(product(QUERIES, PROFILES, FORMATS)), "factorial")
    sql = [r for r in req.values() if r["query"] == "shared_materialized_consumers"]
    require(Counter((r["profile"], r["format"], r["surface"]) for r in sql)
            == Counter(product(("small", "million"), FORMATS, ("python_sql",))), "shared inputs")
    controls = {seq for _, sql_seq, typed_seq in INTERFACES for seq in (sql_seq, typed_seq)}
    for key, r in req.items():
        (seq,) = key
        role = "prepared" if r["format"] == "vortex" else "matched"
        require(r["role"] == ("interface" if seq in controls else role), seq)
        check_request(r, obs[key])
    for triple in INTERFACES:
        records = [req[i,] for i in triple]
        require([r["surface"] for r in records] == ["dataframe", "python_sql", "typed_relation"], triple)
        require(all((r["profile"], r["format"]) == ("small", "parquet") for r in records), triple)
        for field in ("actual_sha256", "case_sha256"):
            require(len({obs[i,][field] for i in triple}) == 1, (triple, field))
    return frame


def main():
    req, obs = index(read("requests")), index(read("observations"))
    frame = check_population(req, obs)
    engine = index(read("engine"), "family")
    consumers = index(read("consumers"), "consumer", "category")
    check_workers(req, read("overlap"), engine, consumers)
    callers = Counter()
    stages = read("dataframe")
    for r in stages:
        callers[r["band"]] += int(r["exclusive_caller_ns"])
    require(callers == {b: sum(int(r[b + "_ns"]) for r in frame) for b in BANDS}, "caller")
    for band in BANDS:
        print(f"DataFrame {band} {callers[band] / 1e6:.6f} ms")
    for name in ("rows", "native_events", "python_events", "source.file_open_calls", "source.generation_calls"):
        print(name, sum(int(r[name]) for r in req.values()))
    for family in ("package.compile", "package.dataclasses", "python.bind", "rust.report"):
        band = {"python.bind": BANDS[1], "rust.report": BANDS[3]}.get(family, "setup")
        value = sum(int(r["exclusive_caller_ns"]) for r in stages
                    if r["family"] == family and r["band"] == band)
        print(band, family, f"{value / 1e6:.3f} ms")
    for i in (791, 792):
        row = obs[i,]
        print(i, "engine", req[i,]["engine_reported_ns"], "hidden text calls", row["hidden_text_calls"],
              "Vortex read_at", row["vortex_read_ns"], "payload copy", row["copy_ns"], "ns")
    joins = [obs[int(r["seq"]),] for r in frame if r["query"] == "join"]
    print("SQL bind across", len(joins), "DataFrame joins",
          sum(int(r["sql_bind_caller_ns"]) for r in joins), "ns")
    for owner in ("hidden", "topk"):
        print("791", owner, "payload text", obs[791,][owner + "_text_calls"],
              "calls", obs[791,][owner + "_text_ns"], "ns")
    join = obs[791,]
    require(int(join["hidden_text_calls"]) + int(join["topk_text_calls"])
            == int(req[791,]["payload.text_canonical_calls"]), "791 text count")
    require(int(join["hidden_text_ns"]) + int(join["topk_text_ns"]) == int(join["text_ns"]),
            "791 disjoint text owners")
    require(join["hidden_text_ns"] == consumers[791, "join.hidden", "values.text"]["any_ns"],
            "791 hidden text attribution")
    print("Verified 84 diagnostic requests. No execution or scoring.")


if __name__ == "__main__":
    main()
