# SPDX-License-Identifier: Apache-2.0
"""Check the frozen comparison from its compact evidence without loading an engine."""

import csv
import hashlib
import io
import json
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
MANIFEST = "4b54150f6f676213773ddd15cf30d69323492c7cca19abb0ef5bad93974add4c"
PRIOR = HERE.parent / "native-requests-integrated-2026-12-13"
FIRST = HERE.parent / "native-requests-2026-12-13"


def read(folder, name, digest):
    data = (folder / name).read_bytes()
    assert hashlib.sha256(data).hexdigest() == digest, (folder, name)
    if name.endswith(".json"):
        return json.loads(data)
    return list(csv.DictReader(io.StringIO(data.decode("utf-8"))))


def observations():
    current = read(HERE, "requests.json", MANIFEST)
    assert current["schema"] == "native_requests_integrated.v2"
    assert current["checks"]["mode"] == "local_integration"
    assert current["current"]["revision"] == "a8aa9697b3f868474da929012bc792b53c6451fc"
    assert current["tree"] == "aa74be177cd11b5f13de420913b16ae0141e7868"
    assert current["procedure"]["clocks"]["polars_engine"] is None
    prior = read(PRIOR, "requests.json", current["prior_requests_sha256"])
    assert current["prior_revision"] == prior["current"]["revision"]
    assert current["prior_observations_sha256"] == prior["observations_sha256"]
    assert current["limits"] == prior["limits"] and current["environment"] == prior["environment"]
    original = read(FIRST, "requests.json", prior["prior_requests_sha256"])
    assert original["observations_sha256"] == prior["prior_observations_sha256"]
    first = read(FIRST, "observations.csv", original["observations_sha256"])
    old = read(PRIOR, "observations.csv", prior["observations_sha256"])
    rows = read(HERE, "observations.csv", current["observations_sha256"])
    failures = [(r["seq"], r["original_status"], r["original_engine_s"])
                for r in first if r["original_status"] != "passed"]
    assert failures == [("789", "guard_failed", ""), ("792", "engine_error", "")]
    assert Counter(r["role"] for r in rows) == dict(matched=318, prepared=159, interface=12)
    assert sum(int(r["rows"]) for r in rows) == 10311
    assert len({r["current_packet_sha256"] for r in rows}) == len(rows)
    identity = "seq role profile format family query surface rows polars_saved_seq polars_collect_s".split()
    slots = []
    for start, prev, row in zip(first, old, rows, strict=True):
        assert all(start[k] == prev[k] == row[k] for k in identity), row["seq"]
        assert start["current_status"] == prev["current_status"] == row["current_status"] == "passed"
        assert len(bytes.fromhex(row["current_packet_sha256"])) == 32
        slots.append(int(row["seq"]))
        matched = row["role"] == "matched"
        assert bool(row["polars_collect_s"]) == bool(row["polars_saved_seq"]) == matched
        assert start["polars_status"] == ("passed" if matched else "")
        if matched:
            slots.append(int(row["polars_saved_seq"]))
            assert Decimal(row["polars_collect_s"]) > 0
        for clock in ("engine_s", "collect_s"):
            assert Decimal(start["current_" + clock]) == Decimal(prev["prior_" + clock]) > 0
            assert Decimal(prev["current_" + clock]) == Decimal(row["prior_" + clock]) > 0
        assert 0 < Decimal(row["current_engine_s"]) <= Decimal(row["current_collect_s"])
    assert sorted(slots) == list(range(807))
    joins = [r for r in rows if r["fact_projected_field_count"]]
    assert len(joins) == 34 and all(r["role"] == "prepared" for r in joins)
    assert sum(int(r["source_batches_direct"]) > 0 for r in joins) == 13
    assert sum(int(r["source_batches_direct"]) for r in joins) == 4204
    assert sum(int(r["chains_declined_duplicates"]) for r in joins) == 3
    assert all(int(r["chains_declined_representation"]) == 0 for r in joins)
    for query in ("join", "top_k", "window"):
        controls = [r for r in rows if r["profile"] == "small" and r["format"] == "parquet" and r["query"] == query]
        assert len(controls) == 5 and sum(r["role"] == "interface" for r in controls) == 4
        assert {r["surface"] for r in controls} == {
            "dataframe", "cli_sql", "python_sql", "typed_relation", "embedded_workflow",
        }

    before = read(PRIOR, "work.csv", prior["work_sha256"])
    work = read(HERE, "work.csv", current["work_sha256"])
    assert [(w["side"], w["seq"]) for w in work] == [
        (side, r["seq"]) for side in ("prior", "current") for r in rows
    ]
    retained = (w for w in before if w["side"] == "current")
    for prev, row in zip(retained, work[:len(rows)], strict=True):
        assert all(row[k] == v for k, v in prev.items() if k != "side"), row["seq"]
    return rows, work


def check_work(rows, work):
    cases = {r["seq"]: r for r in rows}
    for w in work:
        case = cases[w["seq"]]
        if w["side"] == "current" and case["fact_projected_field_count"]:
            for k in ("source_batches_direct", "aggregate_rows", "match_rows", "chains_considered"):
                assert w["direct_aggregate_" + k] == case[k]
        assert int(w["runtime_filter_rejected_rows"]) <= int(w["runtime_filter_probe_rows"])
        assert int(w["direct_aggregate_aggregate_rows"]) <= int(w["direct_aggregate_match_rows"])
        assert bool(w["input_data_read_bytes"]) == (case["format"] != "vortex")
        if case["format"] == "parquet":
            keys = int(w["native_input_parquet_key_filter_rows_decoded"])
            kept = int(w["native_input_parquet_key_filter_rows_selected"])
            assert 0 <= kept <= keys and kept == int(w["native_input_parquet_payload_rows_decoded"])
            assert keys - kept == int(w["parquet_key_rows_excluded"])
            counted = int(w["native_input_parquet_selected_chunk_bytes_read"])
            missing = int(w["input_data_read_bytes"]) - counted
            assert missing == int(w["parquet_unaccounted_data_bytes"])
            omissions = {"517": 4620532, "751": 23099615} if w["side"] == "prior" else {}
            assert missing == omissions.get(w["seq"], 0)


def total(group, key):
    return sum(Decimal(r[key]) for r in group)


def report(name, group):
    def change(row):
        return Decimal(row["current_engine_s"]) - Decimal(row["prior_engine_s"])

    increases = sorted((row for row in group if change(row) > 0), key=change, reverse=True)
    lower = sum(change(row) < 0 for row in group)
    prior = total(group, "prior_engine_s")
    current = total(group, "current_engine_s")
    print(name, len(group), "engine seconds", prior, current, "lower", lower, "higher", len(increases))
    if increases:
        print("  increases", sum(map(change, increases)), "largest", increases[0]["seq"], change(increases[0]))
    if group[0]["role"] == "matched":
        public = total(group, "current_collect_s")
        saved = total(group, "polars_collect_s")
        wins = sum(Decimal(r["current_collect_s"]) < Decimal(r["polars_collect_s"]) for r in group)
        print("  collect seconds", total(group, "prior_collect_s"), public, saved,
              "ratio", public / saved, "difference", public - saved, "lower than Polars", wins)


def main():
    if not __debug__ or len(sys.argv) != 1:
        raise SystemExit("Run with assertions enabled and no arguments")
    rows, work = observations()
    check_work(rows, work)
    for role in ("matched", "prepared"):
        group = [r for r in rows if r["role"] == role]
        report(role, group)
        for field in ("format", "family"):
            for value in sorted({r[field] for r in group}):
                report(value, [r for r in group if r[field] == value])
        report("all joins", [r for r in group if r["family"] in ("joins", "multiway_joins")])
        for fmt in sorted({r["format"] for r in group}):
            seqs = {r["seq"] for r in group if r["format"] == fmt}
            selected = [w for w in work if w["seq"] in seqs]
            for name in selected[0]:
                values = [w[name] for w in selected]
                if name != "seq" and all(value.isdigit() for value in values):
                    a, b = (total([w for w in selected if w["side"] == side], name)
                            for side in ("prior", "current"))
                    if a != b or name in {
                        "native_input_window_rows_detached", "input_data_read_bytes",
                        "native_input_parquet_payload_rows_decoded", "parquet_key_rows_excluded",
                        "native_input_parquet_key_filter_rows_decoded", "runtime_filter_rejected_rows",
                    }:
                        print(fmt, name, a, b)


if __name__ == "__main__":
    main()
