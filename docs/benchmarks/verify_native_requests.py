# SPDX-License-Identifier: Apache-2.0
"""Verify the complete request chain and recompute the two clocks without any engine."""

import hashlib
import runpy
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import NamedTuple


class Snapshot(NamedTuple):
    directory: str
    manifest: str
    revision: str
    tree: str
    final_component: str
    components: int
    inventory: int
    surfaces: str | None = None
    installed_tests: int = 615
    ranked_formats: tuple[str, ...] = ()
    operator_work: str | None = None


ROOT = Path(__file__).resolve().parent
PRIOR = ROOT / "native-requests-source-2026-12-14"
SERIES = (
    Snapshot(
        "native-requests-scans-2026-12-15",
        "b277352ce8bcf410db58821f5c2964787d60125b85c96f2f26574dc8549aa21a",
        "70e1d4f32f00f5bc281b195275f1dac74f7b334d",
        "8f132dad6419ec75e749edd51b3abb9083b09ffc",
        "partition-file-admission", 20, 4945,
    ),
    Snapshot(
        "native-requests-grouping-2026-12-15",
        "16d443aee654110dbb1e03be2ba34e336a70fdd7b922d2d17464998a98c01ed2",
        "3c26f9c29f600008071cfb6f00fd0ff0c3657f72",
        "3172edc0ea798828c1f7afd994078e77c79b72c6",
        "held-join-validation", 7, 4985,
        "b54ca5094b8223d2b54c077a4cc8d12a657c80a0009c9ba7a48a130be8da4056",
    ),
    Snapshot(
        "native-requests-operators-2026-12-15",
        "d9829179901a7212a70bbc3e27992e73bfc4adcf1f49e6394f3dc52e70e63e10",
        "6c52d0a85ae3ecf96a89987eef8ec450337eb4c1",
        "6245f0f3a82a64a18c750c66a0b3ca8b509c4c69",
        "verified-source-operators", 9, 5022,
        "04f79501198b55d77a03bb0705b9ea7d7e30bc0b46d66829d7a16b0fc75c6802",
        installed_tests=616,
    ),
    Snapshot(
        "native-requests-shared-engine-2026-12-15",
        "cfae7d5589ca4e10facd58e6ddbcb9741cb8f33111f9b5d3bde8f8abbe9c37e1",
        "b11de4c1d93cb23b1ef5e6c92ec5fdf354863f5d",
        "bab261669cdbc25dc4fcc84569ecaca15f6307c9",
        "shared-count-merge", 10, 5045,
        "7352e873b8ed01ce7e10ed49c18688723ff1d7525dab109754cba5d5d346296c",
        installed_tests=618,
        ranked_formats=("arrow-ipc", "parquet"),
    ),
    Snapshot(
        "native-requests-join-output-2026-12-15",
        "97be48ee07dd650f8452d40cc31740034a9b6d9f10a81a47e2c4cdc8e9d27078",
        "bd5131d7e9ac04319a39c49415285d80df8fbdb5",
        "209c064d52f54d683c4a09105fd0ea7ee58d7979",
        "187-shared-output-integration", 12, 5083,
        "5ba40daa2bb6c9bd670d506d921bd5ef0633aa0e2b155b8a36d35b10fcf2370a",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="b54379d3b84614382974c97f2072adbb42e803a217f9b7856d638437692a5d89",
    ),
    Snapshot(
        "native-requests-integer-ranges-2026-12-16",
        "6d54fb35fe56386f202ad9d8fcb4c67a5fb68b07776f749a863b7a0d7f888e9a",
        "b2c6276703d6435382676ef1434f03c3cf8bef70",
        "6a10602abe482c5126ee18ff2aff4e1c5bab0605",
        "219-bounded-window-storage", 7, 5115,
        "6105676c46c7a14f4a3100695079d0eb38fd74955987c9e4798f435ad0ae7026",
        installed_tests=620,
        ranked_formats=("arrow-ipc", "parquet"),
        operator_work="f34d5edac530807de219fd50c96168f4619dbfeb3e65c44b539107c735a2a277",
    ),
)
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


def observations(read, snapshot, baseline, baseline_digest, old):
    folder = ROOT / snapshot.directory
    current = read(folder, "requests.json", snapshot.manifest)
    assert current["schema"] == "native_requests_integrated.v2"
    assert current["current"]["revision"] == snapshot.revision
    assert current["tree"] == snapshot.tree
    assert current["prior_requests_sha256"] == baseline_digest
    assert current["prior_revision"] == baseline["current"]["revision"]
    assert current["prior_observations_sha256"] == baseline["observations_sha256"]
    for key in ("environment", "limits", "procedure"):
        assert current[key] == baseline[key], key
    for key in ("binary", "library"):
        assert current["current"]["runtime_sha256"][key] != baseline["current"]["runtime_sha256"][key]
    checks = current["checks"]
    assert checks["mode"] == "local_integration" and not checks["competitive_claim"]
    assert checks["main_base"] == current["prior_revision"]
    assert len(checks["component_heads"]) == snapshot.components
    assert checks["component_heads"][snapshot.final_component] == current["current"]["revision"]
    assert checks["native_inventory"] == snapshot.inventory and checks["native_ignored"] == 42
    assert checks["unmodified_reference_checks"] == 153 and checks["installed_tests"] == snapshot.installed_tests
    rows = read(folder, "observations.csv", current["observations_sha256"])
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
    return current, rows, read(folder, "work.csv", current["work_sha256"])


def check_audits(read, folder, snapshot, current, rows):
    """Cross-check the archived worker summaries against the ordered slot records."""
    receipt = read(folder, "receipt-audit.json", current["receipt_audit_sha256"])
    comparison = read(folder, "comparison.json", current["comparison_sha256"])
    surfaces = read(folder, "surface-audit.json", snapshot.surfaces)
    assert comparison["prior"] == current["prior_revision"]
    assert comparison["original"] == receipt["previous"]
    assert comparison["sha256"]["report/receipt-audit.json"] == surfaces["receipt_sha256"] == current["receipt_audit_sha256"]
    assert receipt["tree"] == snapshot.tree
    assert receipt["candidate"] == comparison["candidate"] == surfaces["candidate"] == snapshot.revision
    assert receipt["previous_failures"] == comparison["previous_failures"] == [789, 792]
    assert receipt["new_polars"] == comparison["new_polars"] == 0
    assert receipt["reused_polars"] == comparison["polars_reused"] == 318
    assert receipt["current_jobs"] == receipt["current_successes"] == receipt["present_native_no_fallback"] == len(rows)
    assert receipt["current_result_rows"] == sum(int(r["rows"]) for r in rows) == 10311
    assert not comparison["semantically_checked_output_differences"]
    assert comparison["observations"]["current"]["denied_reservations"] == 0
    assert comparison["observations"]["current"]["total_spill_bytes"] == 0
    for role in ("matched", "prepared", "interface"):
        group = [r for r in rows if r["role"] == role]
        totals = comparison["cohorts"][role]
        audit = receipt["cohorts"][role]
        assert audit["requests"] == totals["requests"] == len(group)
        assert audit["saved_polars_engine_seconds"] is None
        for clock in ("engine_s", "collect_s"):
            for side in ("prior_", "current_"):
                name = side + clock
                assert Decimal(totals[name]) == sum(Decimal(r[name]) for r in group)
        assert audit["current_native_nanos"] == Decimal(totals["current_engine_s"]) * 10**9
        assert Decimal(audit["current_public_seconds"]) == Decimal(totals["current_collect_s"])
        if role == "matched":
            saved = sum(Decimal(r["polars_collect_s"]) for r in group)
            assert Decimal(audit["saved_polars_public_seconds"]) == Decimal(totals["polars_collect_s"]) == saved
            wins = [int(r["seq"]) for r in group if Decimal(r["current_collect_s"]) < Decimal(r["polars_collect_s"])]
            assert wins == comparison["public_wins"] == receipt["public_wins"]
        else:
            assert audit["saved_polars_public_seconds"] is totals["polars_collect_s"] is None
    check_answers(surfaces, rows)


def check_answers(audit, rows):
    by_seq = {int(r["seq"]): r for r in rows}
    groups = audit["answer_groups"]
    assert audit["format_row_matches"] == audit["format_schema_matches"] == len(groups) == 159
    assert audit["unchanged_native_answers"] == 159 and not audit["multiple_answer_encodings"]
    assert sorted(i for g in groups for i in g["slots"]) == sorted(by_seq)
    for g in groups:
        cases = [by_seq[i] for i in g["slots"]]
        assert g["rows_match"] and g["schema_match"] and len(g["output_sha256"]) == 1
        base = [r["format"] for r in cases if r["role"] != "interface"]
        assert sorted(base) == ["arrow-ipc", "parquet", "vortex"]
        assert {(r["profile"], r["query"]) for r in cases} == {(g["profile"], g["query"])}
        assert len({r["rows"] for r in cases}) == 1
    # The independent reference allows the original floating-point tolerance.
    different = {(g["profile"], g["query"]) for g in groups if g["output_sha256"] != [g["expected_sha256"]]}
    assert different == {("million", "variance_reduction"), ("shuffled", "variance_reduction")}
    assert set(audit["surfaces"]) == {"join", "top_k", "window"}
    for query, proof in audit["surfaces"].items():
        expected = {r["surface"]: i for i, r in by_seq.items()
                    if r["query"] == query and r["profile"] == "small" and r["format"] == "parquet"}
        assert len(expected) == 5 and proof["slots"] == expected
        assert proof["identical_answers"] and not proof["differences"]
        assert proof["shared"] == proof["identical"] == len(set(proof["shared_field_names"])) == 121
        digests = proof["shared_field_sha256"]
        assert digests.keys() == expected.keys() and len(set(digests.values())) == 1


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


def check_ranked_formats(rows, work, formats):
    """Match winner selection and whole-group accounting across the declared ranked inputs."""
    by_seq = {row["seq"]: row for row in rows}
    prior = {w["seq"]: w for w in work if w["side"] == "prior"}
    current = {w["seq"]: w for w in work if w["side"] == "current"}
    ranked = {
        seq for seq, w in current.items() if int(w["native_source_ranked_sources"] or 0)
    }
    expected = {
        seq for seq, r in by_seq.items() if r["role"] == "matched" and r["query"] == "top_k"
        and r["profile"] in ("million", "scale") and r["format"] in formats
    }
    assert ranked == expected and len(ranked) == 2 * len(formats)
    for profile, size in (("million", 1_000_000), ("scale", 5_000_000)):
        decisions = {}
        for seq in sorted(ranked, key=int):
            row = by_seq[seq]
            if row["profile"] != profile:
                continue
            previous, now = prior[seq], current[seq]
            groups = int(now["native_source_ranked_rank_group_visits"])
            visits = int(now["native_source_ranked_payload_group_visits"])
            winners = int(now["native_source_ranked_selected_rows"])
            payload = int(now["native_source_ranked_payload_rows"])
            assert int(now["native_source_ranked_sources"]) == 1
            rank_bytes = int(now["native_source_ranked_rank_read_bytes"])
            payload_bytes = int(now["native_source_ranked_payload_read_bytes"])
            assert rank_bytes > 0 and payload_bytes > 0
            assert rank_bytes + payload_bytes == int(now["input_data_read_bytes"])
            assert size == int(now["native_source_ranked_rank_rows"])
            assert winners == int(row["rows"]) == 31
            assert 0 < visits <= winners < groups and winners <= payload <= size
            assert int(now["region_exclusion_considered"]) == groups
            assert int(now["region_exclusion_admitted"]) == groups - visits
            assert int(now["region_exclusion_declined"]) == visits
            assert int(now["region_exclusion_executed"]) == groups - visits
            assert int(now["region_exclusion_observed_regions"]) == groups
            assert int(now["region_exclusion_observed_excluded_regions"]) == groups - visits
            fmt = row["format"]
            decisions[fmt] = (groups, visits, winners, payload)
            print("ranked", seq, fmt, profile, "groups, payload groups, winners, payload rows", decisions[fmt])
            for key in ("input_data_read_bytes", "input_metadata_read_bytes", "input_data_read_requests"):
                print(" ", key, int(previous[key]), int(now[key]))
        assert set(decisions) == set(formats) and len(set(decisions.values())) == 1


def check_operator_work(rows, previous, work, operators):
    """Reconcile source certificate counters with the subset also reported by the join planner."""
    prefix = ("ordering_prefix_batches", "ordering_prefix_rows_validated",
              "ordering_prefix_peak_retained_buffer_bytes")
    direct = ("chains_declined_duplicates", "chains_declined_representation",
              "source_batches_declined", "validated_cells")
    fields = ["seq"] + [side + "_" + key for side in ("prior", "current") for key in prefix + direct]
    assert list(operators[0]) == fields
    assert [op["seq"] for op in operators] == [row["seq"] for row in rows]
    assert len({r["seq"] for r in rows}) == len(rows)
    for side, source in (("prior", previous), ("current", rows)):
        counts = Counter()
        groups = Counter()
        for op, row, w in zip(operators, source, (w for w in work if w["side"] == side), strict=True):
            assert op["seq"] == row["seq"] == w["seq"] and list(op) == fields
            values = {key: op[side + "_" + key] for key in prefix + direct}
            for v in values.values():
                assert v is not None and (not v or str(int(v)) == v and int(v) >= 0)
            seen = [bool(values[k]) for k in prefix]
            assert all(seen) or not any(seen)
            if any(seen):
                batches, validated, peak = (int(values[k]) for k in prefix)
                assert batches <= validated
                if not batches:
                    assert validated == peak == 0
                counts["prefix_observed"] += 1
                counts["prefix_active"] += bool(batches)
            else:
                assert row["format"] == "vortex"
                counts["prefix_absent"] += 1
            # A missing projected-field section is not evidence that the join did no work.
            for key in direct + ("chains_considered", "source_batches_direct"):
                actual = values[key] if key in direct else w["direct_aggregate_" + key]
                assert str(int(actual)) == actual and int(actual) >= 0
                assert row[key] == (actual if row["fact_projected_field_count"] else "")
            considered = int(w["direct_aggregate_chains_considered"])
            declined = int(values["source_batches_declined"])
            consumed = int(w["direct_aggregate_source_batches_direct"])
            assert int(values["chains_declined_duplicates"]) + int(values["chains_declined_representation"]) <= considered
            if not considered:
                assert not (declined or consumed or int(values["validated_cells"]))
            if not consumed:
                assert int(w["direct_aggregate_aggregate_rows"]) == int(values["validated_cells"]) == 0
            if consumed:
                groups[row["query"]] += 1
            counts["direct_requests"] += bool(consumed)
            counts["declined_requests"] += bool(declined)
            counts["validated_cells"] += int(values["validated_cells"])
            if row["profile"] == "scale" and row["query"] in ("high_cardinality_group", "window", "join"):
                print(side, row["format"], row["query"], "prefix rows, logical join cells",
                      values["ordering_prefix_rows_validated"] or None, values["validated_cells"])
        print(side, "operator observations", sorted(counts.items()))
        print(side, "requests with direct batches", sorted(groups.items()))


def check_join_and_order_changes(rows, work, operators):
    """Verify where work changed independently of clocks or strategy labels."""
    before, after = ({w["seq"]: w for w in work if w["side"] == side} for side in ("prior", "current"))
    names = {"semi_join_group", "anti_join_group", "product_left_group", "entity_left_group",
             "right_outer_group", "full_outer_group"}
    sources = {"arrow-ipc", "parquet", "vortex"}
    profiles = {"small", "shuffled", "million"}
    cells = {(profile, fmt) for fmt in sources for profile in profiles}
    observed, declined, prefix = set(), set(), set()
    changed = []
    left = []
    for r, op in zip(rows, operators, strict=True):
        seq, profile, fmt, query = (r[k] for k in ("seq", "profile", "format", "query"))
        prev, now = before[seq], after[seq]
        direct = "direct_aggregate_source_batches_direct"
        prior_batches, batches = int(prev[direct]), int(now[direct])
        if prior_batches:
            assert batches
        if batches and not prior_batches:
            observed.add((profile, fmt, query))
            changed.append(r)
            assert int(now["direct_aggregate_aggregate_rows"]) == int(now["direct_aggregate_match_rows"]) > 0
            assert int(op["current_source_batches_declined"]) == 0
            if profile == "million":
                width = "native_relational_operator_workers"
                assert (prev[width], now[width]) == ("1" if fmt == "arrow-ipc" else "2", "1")
                if query in ("product_left_group", "entity_left_group"):
                    left.append(r)
        if int(op["current_chains_declined_duplicates"]):
            assert query == "fanout_group" and int(op["current_source_batches_declined"]) > 0
            assert not (batches or prior_batches)
            declined.add((profile, fmt))
        if profile == "scale" and query in ("high_cardinality_group", "window"):
            field = "_ordering_prefix_rows_validated"
            assert op["prior" + field] == ("5000000" if query == "window" else "3161324")
            assert op["current" + field] == r["rows"] == "31"
            prefix.add((fmt, query))
    assert observed == {(p, f, q) for p, f in cells for q in names} and len(changed) == 54
    assert declined == cells
    assert prefix == {(fmt, q) for fmt in sources for q in ("window", "high_cardinality_group")}
    assert len(left) == 6
    for title, selected in (("new direct joins", changed), ("million-row left joins", left)):
        for role in ("matched", "prepared"):
            cases = [r for r in selected if r["role"] == role]
            timings = [sum(Decimal(r[side + "_engine_s"]) for r in cases) for side in ("prior", "current")]
            totals = [sum(int(after[r["seq"]]["direct_aggregate_" + field]) for r in cases)
                      for field in ("source_batches_direct", "aggregate_rows")]
            print(title, role, len(cases), "engine seconds", *timings, "batches, positions", *totals)


def check_range_changes(rows, work, previous, operators):
    """Reconcile grants, join positions and actual scan work across the range change."""
    def excluded(w):
        return int(w["parquet_key_rows_excluded"] or 0)

    joined = set()
    widths = Counter()
    extra = {}
    positions = Counter()
    before, after = (work[:len(rows)], work[len(rows):])
    for row, old, new, earlier, op in zip(rows, before, after, previous, operators, strict=True):
        seq, fmt = row["seq"], row["format"]
        assert seq == old["seq"] == new["seq"] == earlier["seq"] == op["seq"]
        # The same position obligations survived the worker change. The
        # ordering receipts do not describe the window's working buffer.
        for key in op:
            if key.startswith("prior_"):
                now = "current_" + key.removeprefix("prior_")
                assert earlier[now] == op[key] == op[now]
        for key in ("input_data_read_bytes", "direct_aggregate_aggregate_rows", "direct_aggregate_match_rows"):
            assert old[key] == new[key]
        direct = "direct_aggregate_source_batches_direct"
        assert bool(int(new[direct])) == bool(int(old[direct]))
        for owner in ("source", "operator"):
            key = "native_relational_" + owner + "_workers"
            assert old[key] in {"0", "1", "2"}
            if old[key] == new[key]:
                continue
            assert (old[key], new[key]) == ("1", "2")
            widths[owner, fmt] += 1
            if owner == "operator" and int(new[direct]):
                joined.add((row["profile"], row["query"], fmt))
                positions[fmt] += int(new["direct_aggregate_aggregate_rows"])
                assert new["native_relational_source_workers"] == "2"
        additional = excluded(old) - excluded(new)
        for key in ("relational_scan_rows_delivered", "input_rows_decoded"):
            assert int(new[key] or 0) - int(old[key] or 0) == additional
        if additional:
            assert fmt == "parquet" and int(new[direct]) > 0
            for side, decoded in ((old, 131072), (new, 65536)):
                assert int(side["native_input_parquet_key_filter_rows_decoded"]) == decoded
                assert int(side["native_input_parquet_key_filter_rows_selected"]) == decoded - excluded(side)
            extra[seq] = additional
    assert widths == {("source", "arrow-ipc"): 95, ("source", "vortex"): 17,
                      ("operator", "arrow-ipc"): 47, ("operator", "parquet"): 17, ("operator", "vortex"): 17}
    formats = {"parquet", "arrow-ipc", "vortex"}
    names = {"join", "entity_left_group", "product_inner_group", "product_left_group",
             "right_outer_group", "full_outer_group", "semi_join_group", "anti_join_group"}
    pairs = {(p, q) for p in ("shuffled", "million") for q in names} | {("scale", "join")}
    assert joined == {(p, q, fmt) for p, q in pairs for fmt in formats}
    assert positions == {fmt: 13_490_512 for fmt in formats}
    assert extra == {"521": 1240, "541": 1318, "602": 1240, "614": 1240, "759": 1316}
    print("Worker grants increased", sorted(widths.items()), "grouped joins", len(joined))
    print("Additional rows delivered with identical data bytes", sum(extra.values()))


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
            "direct_aggregate_probe_filters_pushed", "direct_aggregate_match_rows",
            "direct_aggregate_aggregate_rows",
        ]
        print(fmt, "work per field as (observed requests, positive requests, sum)")
        for key in fields:
            changes = []
            for side in ("prior", "current"):
                values = [int(w[key]) for w in work if w["side"] == side and w["seq"] in ids and w.get(key)]
                changes.append((len(values), sum(v > 0 for v in values), sum(values)) if values else None)
            if any(changes):
                print(" ", key, changes[0], changes[1])


def engine_decisions(history):
    """Track each full engine population independently across verified local runs."""
    for role, size in (("matched", 318), ("prepared", 159)):
        reference = None
        for revision, rows in history:
            group = [r for r in rows if r["role"] == role]
            assert len(group) == size
            times = [Decimal(r["current_engine_s"]) for r in group]
            assert all(t.is_finite() and t > 0 for t in times)
            total = sum(times)
            if reference is not None:
                prior, before = reference
                action = "advance" if total < before else "retain"
                print(role, revision[:9], "engine seconds", total, "reference", prior[:9], before, action)
            if reference is None or total < reference[1]:
                reference = revision, total


def work_breakdown(prior, rows, work):
    """Separate input scale from format and distinguish missing work from a zero."""
    before = {w["seq"]: w for w in work if w["side"] == "prior"}
    after = {w["seq"]: w for w in work if w["side"] == "current"}
    matched = [r for r in rows if r["role"] == "matched"]
    for large in (True, False):
        group = [r for r in matched if (r["profile"] == "scale") == large]
        assert len(group) == (24 if large else 294)
        same = sum(
            all(before[r["seq"]][k] == after[r["seq"]][k] for k in before[r["seq"]] if k != "side")
            for r in group
        )
        prior["report"]("scale" if large else "other sizes", group)
        print("  identical observed work", same, "of", len(group))

    def gap(group):
        return prior["total"](group, "current_collect_s") - prior["total"](group, "polars_collect_s")

    families = {"joins", "grouped_aggregation", "windows"}
    core = [r for r in matched if r["family"] in families]
    print("public gap for", sorted(families), gap(core), "of", gap(matched))
    stars = [r for r in matched if r["family"] == "multiway_joins"]
    prior["report"]("two dimensions", stars)
    for key in ("probe_filters_pushed", "match_rows", "aggregate_rows"):
        field = "direct_aggregate_" + key
        print(" ", key, *(sum(int(side[r["seq"]][field]) for r in stars) for side in (before, after)))


def verify(directory):
    if not __debug__ or len(sys.argv) != 1:
        raise SystemExit("Run with assertions enabled and no arguments")
    prior, old, before = previous()
    digest = prior["MANIFEST"]
    baseline = prior["read"](PRIOR, "requests.json", digest)
    history = [(baseline["current"]["revision"], old)]
    previous_operators = None
    for snapshot in SERIES:
        current, rows, work = observations(prior["read"], snapshot, baseline, digest, old)
        check_work(prior, rows, before, work)
        if snapshot.ranked_formats:
            check_ranked_formats(rows, work, snapshot.ranked_formats)
        if snapshot.surfaces:
            check_audits(prior["read"], ROOT / snapshot.directory, snapshot, current, rows)
        if snapshot.operator_work:
            operators = prior["read"](ROOT / snapshot.directory, "operator-work.csv", snapshot.operator_work)
            check_operator_work(rows, old, work, operators)
            if snapshot.directory == "native-requests-join-output-2026-12-15":
                check_join_and_order_changes(rows, work, operators)
            elif snapshot.directory == "native-requests-integer-ranges-2026-12-16":
                assert previous_operators is not None
                check_range_changes(rows, work, previous_operators, operators)
            previous_operators = operators
        history.append((snapshot.revision, rows))
        if ROOT / snapshot.directory == directory:
            break
        baseline, digest, old = current, snapshot.manifest, rows
        before = [w for w in work if w["side"] == "current"]
    else:
        raise SystemExit(f"Unknown request snapshot {directory.name}")
    print("Verified 489 native slots, 318 archived partners and", sum(int(r["rows"]) for r in rows), "rows")
    for role in ("matched", "prepared"):
        group = [r for r in rows if r["role"] == role]
        prior["report"](role, group)
        for field in ("format", "family"):
            for value in sorted({r[field] for r in group}):
                prior["report"](value, [r for r in group if r[field] == value])
        prior["report"]("all joins", [r for r in group if r["family"] in ("joins", "multiway_joins")])
    engine_decisions(history)
    work_breakdown(prior, rows, work)
    source_work(rows, work)


if __name__ == "__main__":
    verify(ROOT / SERIES[-1].directory)
