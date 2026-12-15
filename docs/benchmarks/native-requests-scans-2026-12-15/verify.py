# SPDX-License-Identifier: Apache-2.0
"""Verify the complete request chain and recompute the two clocks without any engine."""

import hashlib
import runpy
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
PRIOR = HERE.parent / "native-requests-source-2026-12-14"
MANIFEST = "b277352ce8bcf410db58821f5c2964787d60125b85c96f2f26574dc8549aa21a"
PRIOR_VERIFIER = "29c8d95ea8ac9cc1450c4e36b150e74649db00a757425c7a6141feec7dd1f06b"


def previous():
    path = PRIOR / "verify.py"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == PRIOR_VERIFIER
    # Reuse the sealed checks on all earlier manifests, including the two
    # original failures. No runner, native bindings or external engine imports.
    prior = runpy.run_path(str(path))
    rows, work = prior["observations"]()
    prior["check_work"](rows, work)
    return prior, rows, [w for w in work if w["side"] == "current"]


def observations(prior, old):
    read = prior["read"]
    current = read(HERE, "requests.json", MANIFEST)
    assert current["schema"] == "native_requests_integrated.v2"
    assert current["current"]["revision"] == "70e1d4f32f00f5bc281b195275f1dac74f7b334d"
    assert current["tree"] == "8f132dad6419ec75e749edd51b3abb9083b09ffc"
    assert current["prior_requests_sha256"] == prior["MANIFEST"]
    baseline = read(PRIOR, "requests.json", prior["MANIFEST"])
    assert current["prior_revision"] == baseline["current"]["revision"]
    assert current["prior_observations_sha256"] == baseline["observations_sha256"]
    for key in ("environment", "limits", "procedure"):
        assert current[key] == baseline[key], key
    for key in ("binary", "library"):
        assert current["current"]["runtime_sha256"][key] != baseline["current"]["runtime_sha256"][key]
    checks = current["checks"]
    assert checks["mode"] == "local_integration" and not checks["competitive_claim"]
    assert checks["main_base"] == current["prior_revision"]
    assert len(checks["component_heads"]) == 20
    assert checks["component_heads"]["partition-file-admission"] == current["current"]["revision"]
    assert checks["native_inventory"] == 4945 and checks["native_ignored"] == 42
    assert checks["unmodified_reference_checks"] == 153 and checks["installed_tests"] == 615
    rows = read(HERE, "observations.csv", current["observations_sha256"])
    assert Counter(r["role"] for r in rows) == dict(matched=318, prepared=159, interface=12)
    slots = [int(r["seq"]) for r in rows]
    partners = [int(r["polars_saved_seq"]) for r in rows if r["role"] == "matched"]
    assert sorted(slots + partners) == list(range(807))
    assert len({r["current_packet_sha256"] for r in rows}) == 489
    identity = "seq role profile format family query surface rows polars_saved_seq polars_collect_s".split()
    for prev, row in zip(old, rows, strict=True):
        assert all(row[k] == prev[k] for k in identity), row["seq"]
        assert row["current_status"] == "passed"
        assert len(bytes.fromhex(row["current_packet_sha256"])) == 32
        assert row["current_packet_sha256"] != prev["current_packet_sha256"]
        for clock in ("engine_s", "collect_s"):
            assert Decimal(prev["current_" + clock]) == Decimal(row["prior_" + clock]) > 0
        engine = Decimal(row["current_engine_s"])
        collect = Decimal(row["current_collect_s"])
        assert 0 < engine <= collect and collect.is_finite()
        assert engine * 10**9 == int(engine * 10**9)
        assert bool(row["fact_projected_field_count"]) == bool(prev["fact_projected_field_count"])
    return rows, read(HERE, "work.csv", current["work_sha256"])


def check_work(prior, rows, before, work):
    assert [(w["side"], w["seq"]) for w in work] == [
        (side, row["seq"]) for side in ("prior", "current") for row in rows
    ]
    # Unobserved measures can be absent in one pair of builds. A published
    # zero is an observation and must match exactly.
    for prev, old in zip(before, work[:len(rows)], strict=True):
        fields = (prev.keys() | old.keys()) - {"side"}
        assert all(prev.get(k, "") == old.get(k, "") for k in fields), old["seq"]
    prior["check_work"](rows, work[len(rows):])
    cases = {r["seq"]: r for r in rows}
    for w in work:
        row = cases[w["seq"]]
        if w["side"] == "current" and row["fact_projected_field_count"]:
            assert 0 < int(row["fact_projected_field_count"]) <= 38
            assert w["runtime_filter_admitted"] == row["filters_admitted"]
            assert w["runtime_filter_rejected_rows"] == row["filter_rows_rejected"]
        if w["native_input_columnar_buffer_bytes_transferred"]:
            transferred = int(w["native_input_columnar_buffer_bytes_transferred"])
            assert 0 <= transferred <= int(w["native_input_columnar_allocation_bytes_transferred"])
        if w["native_source_ranked_sources"] and int(w["native_source_ranked_sources"]):
            assert int(w["native_source_ranked_sources"]) == int(w["input_sources"]) == 1
            assert int(w["native_source_ranked_selected_rows"]) <= int(w["native_source_ranked_rank_rows"])
            assert int(w["input_data_read_bytes"]) == (
                int(w["native_source_ranked_rank_read_bytes"]) + int(w["native_source_ranked_payload_read_bytes"])
            )
        assert not w["parquet_unaccounted_data_bytes"] or int(w["parquet_unaccounted_data_bytes"]) == 0
        if w["segment_lookups"]:
            assert int(w["segment_cross_call_hits"]) <= int(w["segment_hits"]) <= int(w["segment_lookups"])
        for key in (k for k in w if k.endswith("_considered")):
            name = key.removesuffix("_considered")
            if name + "_executed" not in w:
                continue
            values = [w[name + "_" + suffix] for suffix in ("considered", "admitted", "declined", "executed")]
            if any(values):
                considered, admitted, declined, executed = map(int, values)
                assert considered == admitted + declined and 0 <= executed <= admitted, (w["seq"], key)
                assert considered > 0 and declined >= 0
                assert bool(admitted) == bool(w[name + "_admission_reasons"])
                assert bool(declined) == bool(w[name + "_decline_reasons"])


def source_work(rows, work):
    for fmt in ("arrow-ipc", "parquet", "vortex"):
        ids = {r["seq"] for r in rows if r["format"] == fmt and r["role"] != "interface"}
        assert len(ids) == 159
        fields = [
            "metadata_count_executed", "runtime_filter_admitted", "runtime_filter_rejected_rows",
            "input_projected_columns", "input_data_read_bytes", "input_metadata_read_bytes",
            "native_input_parquet_key_filter_rows_decoded", "native_input_parquet_payload_rows_decoded",
            "vortex_completed_read_requests", "vortex_completed_read_bytes", "segment_hits",
            "relational_ordered_window_stages", "direct_aggregate_source_batches_direct",
        ]
        print(fmt, "work per field as (observed requests, positive requests, sum)")
        for key in fields:
            changes = []
            for side in ("prior", "current"):
                values = [int(w[key]) for w in work if w["side"] == side and w["seq"] in ids and w.get(key)]
                changes.append((len(values), sum(v > 0 for v in values), sum(values)) if values else None)
            if any(changes):
                print(" ", key, changes[0], changes[1])


def main():
    if not __debug__ or len(sys.argv) != 1:
        raise SystemExit("Run with assertions enabled and no arguments")
    prior, old, before = previous()
    rows, work = observations(prior, old)
    check_work(prior, rows, before, work)
    print("Verified 489 native slots, 318 archived partners and", sum(int(r["rows"]) for r in rows), "rows")
    for role in ("matched", "prepared"):
        group = [r for r in rows if r["role"] == role]
        prior["report"](role, group)
        for field in ("format", "family"):
            for value in sorted({r[field] for r in group}):
                prior["report"](value, [r for r in group if r[field] == value])
        prior["report"]("all joins", [r for r in group if r["family"] in ("joins", "multiway_joins")])
    source_work(rows, work)


if __name__ == "__main__":
    main()
