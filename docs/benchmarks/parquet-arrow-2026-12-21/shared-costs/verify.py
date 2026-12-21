# SPDX-License-Identifier: Apache-2.0
"""Verify the compact setup and worker evidence offline. No engine is invoked."""

import csv
import hashlib
import json
import re
from collections import Counter, defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parent
CONTROL = ROOT.parent / "bounded-key-sums"
QUERIES = (
    "scan_sum", "low_group", "high_group", "multikey_group",
    "string_distinct", "top_k", "string_filter", "inner_join",
)
MODES = ("source", "wheel")
LABELS = ("surface", "format", "profile", "query")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def rows(name, root=ROOT):
    with (root / name).open(encoding="utf-8", newline="") as stream:
        return list(csv.DictReader(stream))


def read_sections():
    sections = defaultdict(dict)
    cases = {}
    totals = Counter()
    for row in rows("stages.csv"):
        i, step = int(row["order"]), row["stage"]
        case = tuple(row[k] for k in ("pair", "seq", *LABELS))
        assert case == cases.setdefault(i, case) and step not in sections[i]
        clocks = {
            k: int(v) for k, v in row.items() if k.endswith("_ns") and k != "total_ns"
        }
        assert min(clocks.values()) >= 0
        assert sum(clocks.values()) == int(row["total_ns"]) > 0
        sections[i][step] = row
        if case[2] == "dataframe" and step in ("setup", "pre"):
            for label, value in clocks.items():
                totals[case[0], step, label[:-3]] += value
    assert set(cases) == set(range(66))
    components = Counter()
    for row in rows("components.csv"):
        assert int(row["total_ns"]) > 0
        components[row["pair"], row["stage"], row["component"]] += int(row["total_ns"])
    assert +totals == components
    return cases, sections


def check_action(rec, surface):
    ns = {k: int(r["total_ns"]) for k, r in rec.items()}
    required = {"load", "setup", "collect", "deliver"}
    if surface != "cli_sql":
        required.update(("pre", "call", "post"))
        assert ns["collect"] == ns["pre"] + ns["call"] + ns["post"]
        assert rec["call"]["actions"] == rec["collect"]["actions"] == "1"
    else:
        assert rec["collect"]["actions"] == "0"
    if surface == "dataframe":
        required.update((
            "new_client", "new_frame", "recreate", "backend", "rebind",
            "cached", "frame", "bind",
        ))
        assert ns["recreate"] == ns["new_client"] + ns["new_frame"]
        for key in ("plan_calls", "sql_calls", "workflow_calls"):
            assert rec["cached"][key] == "0"
            assert rec["pre"][key] == rec["bind"][key] == rec["rebind"][key]
    assert required == set(rec)


def check_setup(study):
    index = {r["seq"]: r for r in rows("observations.csv", CONTROL)}
    attempts = rows("answers.csv")
    assert study["attempts"] == len(attempts) == 66
    assert len({r["trace"] for r in attempts}) == 66
    cases, sections = read_sections()
    seen = set()
    for i, attempt in enumerate(attempts):
        mode, seq, surface, fmt, profile, query = cases[i]
        assert int(attempt["order"]) == i
        assert mode == ("source", "wheel", "wheel", "source")[i % 4]
        assert cases[i ^ 1][1:] == cases[i][1:]
        for key in ("answer", "binding", "packet"):
            assert attempt[key] == attempts[i ^ 1][key]
        for key in ("answer", "binding", "packet", "trace"):
            required = key == "trace" or (
                surface in ("dataframe", "application") if key == "binding" else bool(seq)
            )
            if required:
                assert re.fullmatch("[a-f0-9]{64}", attempt[key])
            else:
                assert not attempt[key]
        assert (mode, seq, query) not in seen
        seen.add((mode, seq, query))
        rec = sections[i]
        if not seq:
            assert i >= 60 and surface == "application"
            assert query in ("scan_sum", "join", "top_k")
            assert set(rec) == {
                "package", "client", "read", "ops", "declare", "load", "session", "bind"
            }
            assert all(r["actions"] == "0" for r in rec.values())
            continue
        ref = index[seq]
        assert i < 60 and ref["current_status"] == "passed"
        assert ref["current_packet_sha256"] == attempt["packet"]
        assert (surface, fmt, profile, query) == tuple(ref[k] for k in LABELS)
        check_action(rec, surface)
    for mode in MODES:
        group = [sections[k] for k, v in cases.items() if v[0] == mode and v[2] == "dataframe"]
        assert len(group) == 18
        calls = Counter({
            name: sum(int(x["pre"][name]) for x in group)
            for name in ("plan_calls", "sql_calls", "workflow_calls")
        })
        assert calls == Counter(plan_calls=42, sql_calls=14, workflow_calls=0)
        for stage in (
            "setup", "pre", "new_client", "new_frame", "backend",
            "rebind", "cached", "frame", "bind",
        ):
            mean = sum(int(x[stage]["total_ns"]) for x in group) / len(group)
            print(f"{mode:6} {stage:10} {mean / 1e6:8.4f} ms per DataFrame")


def check_ranges(info, scale):
    assert info["threads"] == scale["threads"] == 4
    assert info["memory_gb"] == scale["memory_gb"] == 2
    assert info["runtime"] != scale["extension_sha256"]
    cases = rows("ranges.csv")
    assert info["attempts"] == len(cases) == 16
    assert [(int(r["size"]), r["query"]) for r in cases] == [
        (size, query) for size in (1_000_000, 5_000_000) for query in QUERIES
    ]
    phases = {}
    for row in rows("phases.csv"):
        key = row.pop("size"), row.pop("query")
        stream = key[1] in {"top_k", "inner_join"}
        assert row.pop("stream") == str(stream)
        phase = {k: int(v) for k, v in row.items()}
        assert min(phase.values()) >= 0 and phase["part"] == 0
        assert key not in phases and phase["workers"] == 4
        assert phase["background"] == 3 and phase["ranges"] >= 1
        assert phase["sends"] == phase["receives"]
        assert (phase["sends"] > 0) == stream
        assert phase["max_send_ns"] <= phase["send_ns"] <= phase["range_run_ns"]
        assert max(phase["reserved_before"], phase["reserved_after"]) <= 2 << 30
        assert phase["capacity_wait_ns"] == phase["limit_wait_ns"] == 0
        caller = ("caller_range", "receive", "consume", "join", "merge")
        assert sum(phase[k + "_ns"] for k in caller) <= phase["elapsed_ns"]
        phases[key] = phase
    for record in cases:
        size, query = record["size"], record["query"]
        assert record["answer"] == scale["answers"][size]["expected"][query]["sha256"]
        assert 0 < int(record["credit_peak"]) <= 2 << 30
        assert int(record["phases"]) == 1
        phase = phases.pop((size, query))
        assert 0 < phase["elapsed_ns"] <= int(record["native_ns"])
        print(
            f"{size} {query:17} receive {phase['receive_ns'] / 1e6:.3f} ms, "
            f"consume {phase['consume_ns'] / 1e6:.3f} ms, "
            f"merge {phase['merge_ns'] / 1e6:.3f} ms"
        )
    assert not phases


def main():
    if not __debug__:
        raise SystemExit("Run without -O to enable checks")
    study = json.loads((ROOT / "study.json").read_bytes())
    assert study["scored"] is False and study["comparators"] == 0
    assert set(study["files"]) == {
        "phases.csv", "ranges.csv", "stages.csv", "answers.csv", "components.csv"
    }
    for name, digest in study["files"].items():
        assert sha(ROOT / name) == digest
    assert sha(CONTROL / "runs.json") == study["control"]
    candidate = json.loads((CONTROL / "runs.json").read_bytes())["candidate"]
    assert study["setup"]["revision"] == candidate["revision"]
    assert study["setup"]["runtime"] == candidate["runtime"]
    for name in ("observations.csv", "scale.json"):
        assert sha(CONTROL / name) == candidate["files"][name]
    check_setup(study["setup"])
    check_ranges(study["workers"], json.loads((CONTROL / "scale.json").read_bytes()))


if __name__ == "__main__":
    main()
