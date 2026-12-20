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
    "ingest": "ade61b66ba6f67b039febf321176ef6915ef4bb60be9b143a14372d880f79c1c",
    "requests": "289c1d41513ad2f1f4d51be4cc041e66610d91c9d479212199f9006f911aad37",
    "observations": "8e1bb07c18787139d1121757959b256bbaf4000aa7cb52d3b8af790d079b86fa",
    "engine": "ab298406c3e870c8c5e3f85145240699d406e2c53f99f4e1a11e2ed3573e60e2",
    "consumers": "dd7f74d1c21300eaae698142796596d328926501050d07a4e7ea436cc6263067",
    "overlap": "c57a30bb97e89e126462974a44a397c73786bfb770c11cf6e4139de343c313ba",
    "dataframe": "58d655c3a7fea20471c947d57783e442abc43989a40efd84ee60be2734843571",
    "hidden-fields": "c9e93cceda0876cc4ecc07bf93fc06db30f01f5516af6604b5f906734f6c15c9",
    "hidden-layouts": "2875949027b0f8854e10529bba6de0fe855c050ce604d9bbb0e574e99dbed8a0",
    "ordering": "b4791de66685e2f6c2801af0e146650fbc741071485a36ceb622621c6960d226",
    "hidden-overlap": "aa919bb9df2d6428f4d67fb3ee50657f0ed73fe09d3b8f7cf008a95f8eb4e078",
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


def check_hidden(req, obs):
    # This is the second observation. Compare counts across observations only.
    fields = {r["name"]: r for r in read("hidden-fields")}
    layouts = defaultdict(list)
    seen = set()
    for r in read("hidden-layouts"):
        key = r["field"], r["encoding"], r["outcome"]
        require(key not in seen and key[2] in {"covered", "mask", "proved", "value"}, key)
        seen.add(key)
        require(int(r["conversions"]) == (int(r["frames"]) if key[2] in {"mask", "value"} else 0), key)
        require(0 <= int(r["present"]) <= int(r["selected_rows"]) <= int(r["batch_rows"]), key)
        layouts[key[0]].append(r)
    require(len(fields) == 10 and fields.keys() == layouts.keys(), "791 fields")
    active, elapsed = Counter(), Counter()
    for row in read("hidden-overlap"):
        names = row["fields"].split(" + ")
        ns = int(row["elapsed_ns"])
        require(names == sorted(set(names)) and ns > 0 and row["fields"] not in elapsed, names)
        elapsed[row["fields"]] = ns
        for name in names:
            active[name] += ns
    require(sum(elapsed.values()) == 982_219_419, "791 interval union")
    require(active.keys() <= fields.keys(), "791 conversion owners")
    for name, r in fields.items():
        build = name == "entity_label"
        require(r["role"] == ("build" if build else "probe"), name)
        require(int(r["owners"]) == (1 if build else 2442), name)
        require(int(r["calls"]) == 2442 and int(r["batch_rows"]) == 4_901_137, name)
        require(active[name] == int(r["any_ns"]) <= int(r["worker_ns"]), name)
        require(active[name] <= int(r["validation_any_ns"]), name)
        require(all(part["role"] == r["role"] for part in layouts[name]), name)
        for source, target in (("frames", "calls"), ("batch_rows", "batch_rows"),
                               ("selected_rows", "selected_rows"), ("present", "present"),
                               ("conversions", "conversions")):
            require(sum(int(p[source]) for p in layouts[name]) == int(r[target]), (name, target))
        require(sum(int(p["frames"]) for p in layouts[name] if p["outcome"] == "proved")
                == int(r["proofs"]), (name, "proofs"))
        require(int(r["conversions"]) + int(r["proofs"]) == int(r["selections"]), name)
        require(sum(int(p["selected_rows"]) for p in layouts[name] if int(p["conversions"]))
                == int(r["conversion_rows"]), (name, "conversion rows"))
    for field, count in (("calls", req["join.hidden_calls"]), ("conversions", obs["hidden_text_calls"]),
                         ("worker_ns", 1_285_723_584)):
        require(sum(int(r[field]) for r in fields.values()) == int(count), ("791", field))
    build = fields["entity_label"]
    require(int(build["selected_rows"]) - int(build["present"]) == 3_060_619, "791 masked slots")
    print("791 field diagnostic", sum(elapsed.values()), "ns of hidden text across 10 fields")


def check_ordering(req, obs):
    batches = index(read("ordering"))
    require(len(batches) == 14 and batches.keys() == {k for k, r in req.items() if r["query"] == "top_k"},
            "top-k requests")
    for key, r in batches.items():
        require(all(r[k] == req[key][k] for k in ("profile", "format", "surface")), key)
        n = {k: int(v) for k, v in r.items() if k not in ("surface", "profile", "format")}
        require(min(n.values()) >= 0, key)
        require(n["batches"] == n["changed"] + n["unchanged"] + n["pending_detaches"], key)
        require(n["elapsed_ns"] == sum(n[k + "_ns"] for k in (
            "validation", "pending_copy", "initial_bind", "prefix", "gather", "retained_bind", "unassigned"
        )), (key, "batch intervals"))
        require(n["text_ns"] <= n["validation_ns"] and n["retained_copy_ns"] <= n["gather_ns"], key)
        require(n["finish_copy_ns"] <= n["finish_ns"] and n["outside_output_ns"] <= n["outside_copy_ns"], key)
        calls = ("validation_visits", "pending_detaches", "retained_copy_calls", "finish_copies", "outside_copies")
        durations = ("validation_ns", "pending_copy_ns", "retained_copy_ns", "finish_copy_ns", "outside_copy_ns")
        require(sum(n[k] for k in calls) == int(req[key]["payload.copy_calls"]), (key, "copy visits"))
        require(sum(n[k] for k in durations) == int(obs[key]["copy_ns"]), (key, "copy intervals"))
        require(n["elapsed_ns"] + n["finish_ns"] + n["outside_copy_ns"] <= int(req[key]["engine_ns"]), key)
        require(n["outside_output_copies"] <= n["outside_copies"], key)
        require(n["detached_batches"] == n["changed"] + n["pending_detaches"]
                + n["outside_copies"] - n["outside_output_copies"], (key, "detached batches"))
    large = batches[792,]
    require(int(large["detached_rows"]) == 31 * int(large["changed"]) == 48_546, "792 retained rows")
    print("792 validation", large["validation_ns"], "ns, retained gathers", large["gather_ns"], "ns")


def check_shared_costs(req, engine, stages):
    # The caller counters count spans, not rows, groups, frames or system calls.
    # Coverage belongs to the union of worker intervals, never their sum.
    counters = ("source.file_open_calls", "source.generation_calls",
                "source.read_at_calls", "vortex.read_at_calls",
                "group.intern_calls", "window.frames_calls")
    print("format requests", *counters, "source.identity any_ns alone_ns")
    for fmt in FORMATS:
        rows = [r for r in req.values() if r["format"] == fmt]
        identities = [engine[int(r["seq"]), "source.identity"] for r in rows]
        print(fmt, len(rows), *(sum(int(r[k]) for r in rows) for k in counters),
              *(sum(int(r[k]) for r in identities) for k in ("any_ns", "alone_ns")))

    for (seq,), row in req.items():
        require(int(row["source.generation_calls"]) >= int(row["source.file_open_calls"]),
                (seq, "file generation"))
        require((int(row["group.intern_calls"]) > 0) == (row["query"] == "join"),
                (seq, "group intern spans"))
        if row["query"] == "high_cardinality_group":
            require(int(engine[seq, "group"]["alone_ns"]) > 0, (seq, "other group work"))
        require(int(row["window.frames_calls"]) == (10 if row["query"] == "window" else 0),
                (seq, "window frame spans"))

    # Delivery is separate from collect. The sample does not identify
    # per-action multiplicity from these aggregated stage totals.
    after, delivery = BANDS[3:]
    observed = {(r["band"], r["stage"]): int(r["spans_touching_band"]) for r in stages
                if r["band"] in (after, delivery) and
                r["family"] in ("rust.report", "rust.delivery", "python.envelope")}
    expected = {
        after: ("report.assemble", "delivery.report", "delivery.result",
                "call|shardloom._native_backend.execution_envelope",
                "call|shardloom.models.OutputEnvelope.from_field_mapping"),
        delivery: ("call|shardloom.models.OutputEnvelope.field_map",
                   "delivery.rows", "delivery.schema"),
    }
    count = sum(r["surface"] == "dataframe" for r in req.values())
    require(observed == {(band, stage): count for band, names in expected.items() for stage in names},
            "report and delivery spans")


def check_ingest(rows):
    builds = {
        "330": ("b45052f395ec9129721f45591c1a83cc0b7cd25d", 14281, 14531, 11457),
        "373": ("95ddfa17108047b9a1a7fb4b01de417298c8a244", 14325, 14589, 11483),
        "377": ("47e4c3b145f21eba8e99bc52f200b1e8b48f39a8", 14136, 14390, 11360),
        "385": ("aa058440aeb6daa2eff3f82e7e94c9789f973969", 13757, 14019, 11075),
    }
    tables = ("fact", "entities", "products", "relationships", "calendar")
    keys = list(product(builds, PROFILES, tables))
    require([(r["build"], r["profile"], r["table"]) for r in rows] == keys, "ingest sources")
    original = {}
    receipts = set()
    for key, row in zip(keys, rows):
        build, profile, table = key
        require(row["commit"] == builds[build][0], key)
        facts = tuple(row[name] for name in (
            "rows", "batches", "segments", "source", "artifact", "parquet_sha256", "vortex_sha256"
        ))
        require(original.setdefault((profile, table), facts) == facts, key)
        require(all(int(x) > 0 for x in facts[:5]), key)
        for name in ("parquet_sha256", "vortex_sha256", "readback_sha256", "receipt_sha256"):
            digest = row[name]
            require(len(digest) == 64 and all(c in "0123456789abcdef" for c in digest), key)
            if name in ("readback_sha256", "receipt_sha256"):
                require(digest not in receipts, key)
                receipts.add(digest)
        ms = {k: int(v) for k, v in row.items() if k.endswith("_ms")}
        require(all(v >= 0 for k, v in ms.items() if k != "rounding_ms"), key)
        primary = ms["read_ms"] + ms["write_ms"] + ms["reopen_ms"]
        require(ms["known_ms"] == min(primary, ms["prepare_ms"]), key)
        require(primary + ms["rounding_ms"] == ms["known_ms"], key)
        require(ms["known_ms"] + ms["other_ms"] == ms["prepare_ms"], key)
        require(ms["prepare_ms"] + ms["publish_ms"] == ms["ingest_ms"], key)
    for build, (_, write, ingest, largest) in builds.items():
        group = [r for r in rows if r["build"] == build]
        totals = tuple(sum(int(r[k]) for r in group)
                       for k in ("rows", "source", "artifact", "segments", "write_ms", "ingest_ms"))
        require(totals == (8005012, 684217708, 756936729, 64258, write, ingest), build)
        require([int(r["ingest_ms"]) for r in group
                 if r["profile"] == "scale" and r["table"] == "fact"] == [largest], build)
        print("Ingest", build, "20 outputs, writer", write, "ms, through publication", ingest, "ms")


def main():
    req, obs = index(read("requests")), index(read("observations"))
    frame = check_population(req, obs)
    engine = index(read("engine"), "family")
    consumers = index(read("consumers"), "consumer", "category")
    check_workers(req, read("overlap"), engine, consumers)
    callers = Counter()
    stages = read("dataframe")
    check_shared_costs(req, engine, stages)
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
    check_hidden(req[791,], obs[791,])
    check_ordering(req, obs)
    check_ingest(read("ingest"))
    print("Verified 84 diagnostics and the separate 791 field observation. No execution or scoring.")


if __name__ == "__main__":
    main()
