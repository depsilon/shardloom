# SPDX-License-Identifier: Apache-2.0
"""Untimed, independent analytical controls for an installed native build.

Use the development corpus and the verified conversion receipts for all
three translations. This entry point does not invoke the scored worker.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import sys

import shardloom as sl
import shardloom._native as native

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "benchmarks/traditional_analytics")]

from native_workflow_protocol import strict_json
from query_surface.evidence import COMPUTATION_SCHEMA, no_fallback, validate_computation
from query_surface.reservation_evidence import collect_memory, reservation_controls
from query_surface.overall_workload.answers import compare, encode

CASES = tuple(f"q{i:02}" for i in range(1, 23))
READERS = dict(parquet="read_parquet", vortex="read_vortex", orc="read_orc", ipc="read_arrow_ipc")
IO = "local_primitive_native_io_"
COUNTERS = {
    "local_primitive_": ("rows_scanned", "rows_selected", "arrays_read_count", "max_chunk_rows"),
    "local_primitive_aggregate_encoded_numeric_reduction_": (
        "calls", "constant_arrays", "run_end_arrays", "logical_rows", "child_primitive_executions",
        "child_rows", "max_child_rows", "weighted_value_visits", "structural_resolutions",
    ),
    "local_primitive_aggregate_native_numeric_accessor_": (
        "native_decode_calls", "rows", "typed_value_bytes_copied", "max_source_array_rows",
    ),
    "native_source_demand_": (
        "sources", "files", "prefix_sources", "physical_leaf_columns", "projected_columns",
        "schema_discovery_read_bytes", "available_columns", "data_read_bytes",
        "data_read_requests", "metadata_read_bytes", "row_groups_read", "row_groups_total",
        "rows_decoded",
    ),
    "native_source_metadata_count_": ("sources", "rows"),
    "native_source_coverage_": ("field_rows", "regions", "retained_bytes"),
    "native_source_ranked_": (
        "sources", "rank_columns", "rank_rows", "payload_rows", "rank_group_visits",
        "payload_group_visits", "rank_read_bytes", "payload_read_bytes", "selected_rows",
    ),
    "native_input_": (
        "batches", "batch_rows", "max_batch_rows", "max_retained_batches",
        "max_retained_logical_bytes", "subquery_validation_rows",
        "payload_bytes_copied", "ordering_prefix_rows_validated",
    ),
    "native_input_columnar_": (
        "buffer_regions_transferred",
        "allocation_bytes_transferred", "buffer_bytes_copied", "buffer_bytes_transferred",
    ),
    "native_input_parquet_": (
        "key_filter_rows_decoded", "key_filter_rows_selected", "payload_rows_decoded",
        "aggregate_batches_consumed", "aggregate_final_groups", "aggregate_partial_groups_emitted",
        "aggregate_partial_groups_merged", "parallel_range_tasks", "parallel_workers",
        "selected_chunk_bytes_read", "parallel_declined_sources", "payload_skipped_row_groups",
    ),
    "native_input_replay_": (
        "passes", "rows", "buffer_bytes_copied", "batches_detached", "spilled_sources",
    ),
    "native_relational_": ("source_workers", "operator_workers"),
    "relational_": (
        "scan_rows_delivered", "output_batches", "max_output_batch_rows", "output_buffer_bytes",
    ),
    "execution_resource_observed_native_": (
        "peak_reserved_bytes", "allocation_peak_reserved_bytes", "reserved_bytes",
    ),
}


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def read(path):
    return json.loads(path.read_text(encoding="utf-8"))


def require(ok, message):
    if not ok:
        raise ValueError(message)


def manifest(opts):
    files = {kind: {} for kind in READERS}
    for kind in ("vortex", "orc", "ipc"):
        directory, receipt = getattr(opts, kind)
        proof = read(receipt)
        require(len(proof) == 8, f"incomplete {kind} control")
        for name, item in proof.items():
            require(name.isidentifier() and type(item["rows"]) is int and item["rows"] > 0,
                    "invalid source identity")
            source = (opts.parquet / f"{name}.parquet", item["source"], item["rows"])
            require(files["parquet"].setdefault(name, source) == source, "different input populations")
            files[kind][name] = (directory / f"{name}.{kind}", item["native"], item["rows"])
    require(len(files["parquet"]) == 8, "different source sets")
    return files


def verify(files):
    for sources in files.values():
        for path, expected, _ in sources.values():
            require(path.is_file() and not path.is_symlink() and digest(path) == expected,
                    "input generation differs from independent verification")


def validate_completed(work, contracts):
    # Reconcile completed tasks from every worker against the file owner's
    # independently certified invocations and deliveries.
    scans = [row for row in contracts if row["route"] == "relational_scan"]
    pages = work["file_scan"]
    require(pages["preparations"] == sum(row["provider_scan_invocations"] for row in scans),
            "native scan preparations differ from completed providers")
    require(pages["delivered_rows"] == sum(row["delivered_rows"] for row in scans),
            "native page deliveries differ from file contracts")
    require(pages["empty_pages"] <= pages["executions"]
            and pages["predicate_pages"] <= pages["executions"]
            and pages["delivered_rows"] <= pages["requested_rows"],
            "inconsistent native page populations")
    for kind in ("projection", "predicate"):
        require(pages[kind + "_bindings"] + pages[kind + "_reuses"]
                <= sum(row["invocations"] for row in scans), "repeated execution binding")
    projected = work["projected"]
    accounted = sum(projected[outcome] for outcome in (
        "admitted", "measure", "source", "origins", "frames", "shape", "restricted",
        "covered", "projection", "credit", "build", "carry"))
    require(projected["considered"] == accounted, "unaccounted direct aggregation attempt")
    probes = work["probes"]
    attempts = sum(probes[route + "_rows"] for route in (
        "directory", "membership", "signed_summary", "index"))
    require(attempts == work["counts"]["equality_probe_rows"], "unaccounted probe population")
    require(probes["matched_rows"] <= attempts, "multiple hits charged to one probe")
    require(probes["pipeline_rows"] <= probes["index_rows"], "lookahead outside index")
    require(work["counts"]["carried_credit"] <= work["counts"]["carried_unavailable"],
            "credit refusal reported on a published key")
    bindings = work["join_filters"]
    require(sum(bindings[name] for name in (
        "unproved_probe", "unproved_build_text", "unproved_build_other"
    )) <= bindings["considered"], "a join reported multiple first proof failures")
    require(bindings["after_match"] <= bindings["unproved_build_filter"] <= bindings["considered"],
            "a restricted output has no missing build filter proof")
    for stage in work["ordinary_stages"]:
        require(stage["input_rows"] or not stage["output_rows"],
                "an ordinary probe published rows without an input")
    counts = work["counts"]
    require(counts["position_membership_rows"] <= counts["position_membership_probes"],
            "membership duplicated a probe position")
    require(counts["position_restriction_rows"] <= counts["position_restriction_inputs"],
            "a probe restriction added new positions")
    values = work["integer_input"]
    require(values["repeated"] <= values["codes"], "repeated codes exceed dictionary population")
    require(values["valid"] <= values["cells"] and values["rows"] <= values["cells"],
            "integer coverage exceeds the bound population")
    require(values["codes"] + values["plain"] == values["valid"],
            "original values do not account for the valid integer population")
    for boundary in ("carried", "declined", "reduced", "unbound", "rejected_storage",
                     "fact_group", "scan_output"):
        layout = work[boundary]
        require(layout["visible"] <= layout["underlying"], "inconsistent observed extent")
        require((layout["value_owners"] is None) == (layout["pinned_value_bytes"] is None),
                "partial physical allocation evidence")


def completed(fields, observed):
    no_fallback(fields)
    require(fields.get(IO + "certificate_status") == "certified", "missing native certificate")
    counters = {}
    for prefix, keys in COUNTERS.items():
        for suffix in keys:
            key = prefix + suffix
            value = fields.get(key)
            if value is not None and value != "unavailable":
                require(str(value).isdecimal(), f"invalid {key}")
                counters[key] = int(value)
    for key, value in fields.items():
        if key.startswith(IO + "decision_") and str(value).isdecimal():
            counters[key.removeprefix(IO)] = int(value)
    partial = json.loads(fields[IO + "count_partial_work_json"])
    for key, value in partial.items():
        if type(value) is int:
            counters["count_partial_" + key] = value
    joins = json.loads(fields[IO + "join_work_json"])
    for scope, work in joins.items():
        if isinstance(work, dict):
            for key, value in work.items():
                if type(value) is int:
                    counters[f"join_{scope}_{key}"] = value
    evidence = json.loads(fields[IO + "file_scans_json"])
    for contract in evidence["contracts"]:
        route = contract["route"]
        if route in ("sort", "sort_payload"):
            key = route + "_delivered_rows"
            counters[key] = counters.get(key, 0) + contract["delivered_rows"]
    scans = evidence["sources"]
    if scans:
        for key in ("completed_read_bytes", "completed_read_requests", "segment_requests"):
            if all(type(scan.get(key)) is int for scan in scans):
                counters["native_" + key] = sum(scan[key] for scan in scans)
    tokens = fields[IO + "pushdown_proof_basis"].split()
    for key in ("local_primitive_mode", "local_primitive_aggregate_update_strategy"):
        if key in fields and fields[key] != "unavailable":
            counters[key] = fields[key]
    for token in tokens:
        key, _, value = token.partition("=")
        if key in ("metadata_integer_rows", "metadata_integer_columns", "scans_started",
                   "scans_metadata_pruned", "native_batches", "delivered_scan_rows"):
            count = value.partition(";")[0]
            require(count.isdecimal(), f"malformed {key} in completed proof")
            counters[key] = int(count)
        if key.startswith("native_encoded_compare_") and key.endswith(("_calls", "_rows")):
            require(value.isdecimal(), "invalid completed encoded comparison count")
            counters[key] = int(value)
    work = [part.partition("=")[2] for part in tokens if part.startswith("native_completed_v1=")]
    require(len(work) == int(observed), "unexpected or missing diagnostic instrumentation")
    if observed:
        counters["computation_schema"] = COMPUTATION_SCHEMA
        counters["completed"] = strict_json(work[0])
        validate_completed(counters["completed"], evidence["contracts"])
        validate_computation(counters["completed"]["computation"], int(fields["output_row_count"]),
                             counters["relational_output_batches"])
    return counters


def check_contributions(kind, name, work, expected):
    prefix = "join_direct_aggregate_"
    label = f"{kind} {name}"
    require(expected > 0 and work[prefix + "aggregate_rows"] == expected,
            f"{label} incomplete direct aggregate population, expected {expected}")
    require(work[prefix + "match_rows"] >= expected
            and work[prefix + "source_batches_direct"] > 0
            and work[prefix + "source_batches_declined"] == 0,
            f"{label} did not lend all eligible match batches")
    if "completed" in work:
        require(work["completed"]["counts"]["ordinary_join_rows"] == 0,
                f"{label} also assembled ordinary joined rows")
        require(not any(stage["input_rows"] for stage in work["completed"]["ordinary_stages"]),
                f"{label} also probed an assembled chain")


def _collect(ctx, sql, sources, observed):
    frame = ctx.sql(sql, relations=sources)
    backend = ctx.client._native_backend
    before = (backend.session.snapshot() if backend is not None else
              {"native_owner_initialized": False})
    result = frame.collect(reuse=False, check=True)
    owner = ctx.client._native_backend
    require(owner is not None and (backend is None or owner is backend), "native owner changed")
    after = owner.session.snapshot()
    fields = dict(result.envelope.field_map)
    memory = collect_memory(fields, before, after)
    work = completed(fields, observed)
    work["memory"] = memory
    return result, fields, work


def exercise(ctx, kind, files, queries, answers, observed):
    load = getattr(ctx, READERS[kind])
    sources = {name: load(path) for name, (path, _, _) in files.items()}
    results = {}
    for name, sql in queries:
        result, fields, work = _collect(ctx, sql, sources, observed)
        table = result.to_arrow()
        current = encode(table.column_names, (column.to_pylist() for column in table.columns))
        problem = compare(answers[name], current, True)
        require(problem is None, f"{name} {kind} {problem}")
        require(int(fields["output_row_count"]) == table.num_rows, "incorrect result population")
        work["output_rows"] = table.num_rows
        results[name] = (work, table)
        print(kind, name, "verified", table.num_rows, flush=True)
    return results


def _write_fixtures(directory, tables, *, rows=8192, stripe_bytes=1 << 20):
    import pyarrow as pa
    import pyarrow.orc as orc
    import pyarrow.parquet as pq

    paths = {kind: {} for kind in READERS}
    for name, table in tables.items():
        for kind in READERS:
            paths[kind][name] = directory / f"{name}.{kind}"
        pq.write_table(table, paths["parquet"][name], row_group_size=rows, use_dictionary=True)
        with pa.ipc.new_file(str(paths["ipc"][name]), table.schema) as writer:
            writer.write_table(table, max_chunksize=rows)
        orc.write_table(table, paths["orc"][name], stripe_size=stripe_bytes, batch_size=4096)
        with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=2) as ctx:
            ctx.read_parquet(paths["parquet"][name]).write_vortex(paths["vortex"][name], check=True)
    return paths


def _check_values(ctx, sources, name, control, kind, observed, types):
    sql, names, rows = control
    result, fields, work = _collect(ctx, sql, sources, observed)
    actual = result.to_arrow()
    require(actual.schema.types == types.setdefault(name, actual.schema.types),
            f"{kind} {name} type discrepancy")
    require(tuple(actual.column_names) == names, f"{kind} {name} column order")
    require(int(fields["output_row_count"]) == actual.num_rows == len(rows),
            f"{kind} {name} row population")
    columns = [col.to_pylist() for col in actual.columns]
    require(list(zip(*columns, strict=True)) == rows, f"{kind} {name} ordered values")
    print(kind, name, "verified", len(rows), flush=True)
    return work | dict(output_rows=len(rows))


def run_computation(observed):
    """Independent arithmetic, operator and publication checks on private files."""
    import tempfile

    from query_surface.computation_values import arithmetic, shuffled_amounts

    proof = {kind: {} for kind in READERS}
    types = {}
    with tempfile.TemporaryDirectory(prefix="computation-controls-") as tmp:
        for make in (arithmetic, shuffled_amounts):
            tables, controls = make()
            paths = _write_fixtures(Path(tmp), tables)
            for kind in READERS:
                lanes = 4 if make is arithmetic else 1
                with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=lanes) as ctx:
                    read_file = getattr(ctx, READERS[kind])
                    sources = {name: read_file(path) for name, path in paths[kind].items()}
                    for name, case in controls.items():
                        require(name not in proof[kind], f"duplicate computational control {name}")
                        work = _check_values(ctx, sources, name, case, kind, observed, types)
                        proof[kind][name] = work | dict(worker_limit=lanes)
    return proof


def run_grouping(observed):
    """Vary partitioning and the worker grant independently of logical values."""
    import tempfile

    import pyarrow as pa
    import pyarrow.orc as orc
    import pyarrow.parquet as pq

    from query_surface.grouping_values import grouped_values

    proof = {kind: {} for kind in READERS}
    tables, cases = grouped_values()
    types = {}
    for layout, rows, stripe in (("single", tables["events"].num_rows, 64 << 20),
                                 ("split", 8192, 64 << 10)):
        with tempfile.TemporaryDirectory(prefix="grouping-controls-") as tmp:
            paths = _write_fixtures(Path(tmp), tables, rows=rows, stripe_bytes=stripe)
            # The native writer chooses its own segmentation. Only assert the
            # layouts we control, then record actual execution for every input.
            regions = {
                "orc": orc.ORCFile(paths["orc"]["events"]).nstripes,
                "parquet": pq.read_metadata(paths["parquet"]["events"]).num_row_groups,
                "ipc": pa.ipc.open_file(paths["ipc"]["events"]).num_record_batches,
            }
            for kind, n in regions.items():
                require(n == 1 if layout == "single" else n > 1, f"{kind} {layout} layout")
            for kind in READERS:
                for lanes in (1, 2, 4):
                    with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=lanes) as ctx:
                        load = getattr(ctx, READERS[kind])
                        sources = {name: load(path) for name, path in paths[kind].items()}
                        for name, case in cases.items():
                            key = f"{layout}_{lanes}_{name}"
                            work = _check_values(ctx, sources, name, case, kind, observed, types)
                            proof[kind][key] = work | dict(worker_limit=lanes, input_regions=regions.get(kind))
    return proof


def run_operators(observed):
    """Use private files and a Python oracle, with no analytical input dependency."""
    import tempfile

    from query_surface.parity_values import cases, make_tables

    controls = cases()
    proof = {kind: {} for kind in READERS}
    with tempfile.TemporaryDirectory(prefix="physical-controls-") as tmp:
        paths = _write_fixtures(Path(tmp), make_tables())
        types = {}
        for kind in READERS:
            for name, control in controls.items():
                memory = (32 if name == "constrained" else 256) << 20
                with sl.context(transport="native", memory_bytes=memory, max_parallelism=4) as ctx:
                    read_file = getattr(ctx, READERS[kind])
                    primary = "activity" if name == "volume_by_day" else "events"
                    sources = {primary: read_file(paths[kind][primary])}
                    if name == "duplicates":
                        sources["labels"] = read_file(paths[kind]["labels"])
                    work = _check_values(ctx, sources, name, control, kind, observed, types)
                    if name == "volume_by_day" and observed:
                        counts = work["completed"]["counts"]
                        expected = sum(n for _, n in control[2])
                        require(work["count_partial_input_rows"] > 0
                                and counts["finalized_groups"] == len(control[2])
                                and counts["aggregate_value_rows"] + work["count_partial_input_rows"]
                                == expected, f"{kind} grouped input accounting discrepancy")
                    proof[kind][name] = work | dict(memory_grant=memory)
    return proof


def run_ranked(observed):
    """Compare all winners, including hidden, tied, computed and nullable keys."""
    import tempfile

    from query_surface.parity_ranked_values import cases, make_table

    proof = {kind: {} for kind in READERS}
    for scattered in (False, True):
        controls = cases(scattered)
        types = {}
        with tempfile.TemporaryDirectory(prefix="physical-ranked-") as tmp:
            paths = _write_fixtures(Path(tmp), {"events": make_table(scattered)})
            for kind in READERS:
                for name, control in controls.items():
                    # Hold no projected columns from a previous request.
                    # Coverage reuse has its own multi-request controls.
                    with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=4) as ctx:
                        read_file = getattr(ctx, READERS[kind])
                        sources = {"events": read_file(paths[kind]["events"])}
                        work = _check_values(ctx, sources, name, control, kind, observed, types)
                        proof[kind][name] = work
    for kind, results in proof.items():
        require(len(results) == 70, f"{kind} incomplete ranked cases")
        reached = "sort_payload_delivered_rows" if kind == "vortex" else "native_source_ranked_sources"
        require(any(work.get(reached, 0) for work in results.values()), f"{kind} never ranked")
        require(all(not work.get(reached, 0) for case, work in results.items() if case.endswith("_dense")),
                f"{kind} staged an excessive prefix")
        require(all(not work.get("native_source_coverage_field_rows", 0) for work in results.values()),
                f"{kind} reused prior coverage in an isolated control")
        for population, groups in (("clustered", 1), ("scattered", 7)):
            # Four rows after offset three require seven retained winners.
            # Hidden keys and rank order must survive original-position retrieval.
            wide = results[f"{population}_w64_k4_o3"]
            if kind == "vortex":
                require(wide.get(reached) == 7, "Vortex lost a selected payload coordinate")
                continue
            require(wide["native_source_ranked_rank_rows"] == 65_536
                    and wide["native_source_ranked_selected_rows"] == 7
                    and wide["native_source_ranked_payload_group_visits"] == groups,
                    f"{kind} rank and selected-group populations")
            expected = groups * 8192 if kind == "ipc" else 7
            require(wide["native_source_ranked_payload_rows"] == expected,
                    f"{kind} selected-row versus whole-group retrieval")
    return proof


def write_result(opts, installed, proof, **inputs):
    with opts.out.open("x", encoding="utf-8") as stream:
        json.dump(dict(library=digest(installed), **inputs, observed=opts.observed, providers=proof,
                       fallback_attempted=False, external_engine_invoked=False,
                       claim_gate_status="not_claim_grade"), stream, sort_keys=True, allow_nan=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("library", "out", "requests", "oracle", "parquet"):
        parser.add_argument("--" + arg, type=Path, required=arg in ("library", "out"))
    generated = parser.add_mutually_exclusive_group()
    generated.add_argument("--operators", action="store_true")
    generated.add_argument("--computation", action="store_true")
    generated.add_argument("--grouping", action="store_true")
    generated.add_argument("--ranked", action="store_true")
    generated.add_argument("--reservations", action="store_true")
    for kind in ("vortex", "orc", "ipc"):
        parser.add_argument("--" + kind, nargs=2, type=Path,
                            metavar=("DIRECTORY", "READBACK"))
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    parser.add_argument("--observed", action="store_true")
    opts = parser.parse_args()

    installed = Path(native.__file__).resolve()
    require(installed.is_relative_to(Path(sys.prefix).resolve())
            and digest(installed) == digest(opts.library), "mismatched installed library")
    require(not opts.out.exists(), "refusing to replace an existing control")
    if opts.operators or opts.ranked or opts.reservations or opts.computation or opts.grouping:
        require(tuple(opts.cases) == CASES, "analytical subsetting does not apply to operator controls")
        if opts.reservations:
            controls = reservation_controls(native, lambda data: completed(data, opts.observed))
            write_result(opts, installed, {}, reservations=controls,
                         fixture=digest(Path(__file__).with_name("reservation_evidence.py")))
            return
        if opts.computation:
            run, fixture = run_computation, "computation_values.py"
        elif opts.grouping:
            run, fixture = run_grouping, "grouping_values.py"
        elif opts.ranked:
            run, fixture = run_ranked, "parity_ranked_values.py"
        else:
            run, fixture = run_operators, "parity_values.py"
        write_result(opts, installed, run(opts.observed),
                     fixture=digest(Path(__file__).with_name(fixture)))
        return
    if not all((opts.requests, opts.oracle, opts.parquet, opts.vortex, opts.orc, opts.ipc)):
        parser.error("supply the independent manifest, requests and oracle, or use --operators")
    files = manifest(opts)
    requests = read(opts.requests)
    answers = read(opts.oracle)
    require(tuple(q["case"] for q in requests) == CASES and set(answers) == set(CASES),
            "expected the complete set of analytical shapes")
    queries = [(q["case"], q["sql"]) for q in requests if q["case"] in opts.cases]
    require(len(queries) == len(opts.cases), "duplicate control")
    verify(files)
    contributions = {}
    if {"q03", "q10", "q18"}.intersection(opts.cases):
        from query_surface.parity_join_rows import contribution_rows

        counts = contribution_rows(files["parquet"])
        contributions = {name: counts[name] for name in opts.cases if name in counts}
    proof = {}
    reference = {}
    populations = {}
    for kind in READERS:
        with sl.context(transport="native", memory_bytes=2048 << 20,
                        max_parallelism=4, timeout=150) as ctx:
            actual = exercise(ctx, kind, files[kind], queries, answers, opts.observed)
        proof[kind] = {}
        for name, (work, table) in actual.items():
            expected = reference.setdefault(name, table)
            require(table.schema.equals(expected.schema), f"{kind} {name} schema differs")
            require(table.equals(expected), f"{kind} {name} ordered result differs")
            if name in contributions:
                check_contributions(kind, name, work, contributions[name])
            if opts.observed:
                counts = work["completed"]["counts"]
                rows = (work["join_direct_aggregate_aggregate_rows"], counts["ordinary_join_rows"],
                        counts["aggregate_value_rows"], counts["finalized_groups"])
                require(rows == populations.setdefault(name, rows),
                        f"{kind} {name} completed operator populations differ")
            proof[kind][name] = work
    verify(files)
    write_result(opts, installed, proof, requests=digest(opts.requests), oracle=digest(opts.oracle),
                 contributions=contributions)


if __name__ == "__main__":
    main()
