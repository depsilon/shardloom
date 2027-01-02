# SPDX-License-Identifier: Apache-2.0
"""Compact untimed installed controls without inventing unavailable counts."""

from __future__ import annotations

import argparse
import csv
import hashlib
from pathlib import Path
import re
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[2] / "scripts"), str(HERE.parent)]

from native_workflow_protocol import strict_json
from query_surface.evidence import COMPUTATION_FIELDS, COMPUTATION_SCHEMA, validate_computation
from query_surface.parity_join_rows import (
    DICTIONARY_FIELDS, DIRECT_CASES, FILTER_FIELDS, LOOKUP_FIELDS, POSITION_FIELDS, PROBE_FIELDS,
    PRODUCT_FIELDS, SEALED_FIELDS, check_contributions, check_join_filters, check_positions,
    check_probes, check_product_search,
)
from query_surface.reservation_evidence import EXCLUSIONS, MEMORY_SCHEMA


PROVIDERS = ("parquet", "vortex", "orc", "ipc")
COHORTS = {
    "all": tuple(f"q{i:02}" for i in range(1, 23)),
    "ops": ("constrained", "duplicates", "high_groups", "lookup", "volume_by_day", "wide_sum", "wide_top"),
    "inputs": ("groups", "conditional", "product", "repeated_product",
               "entry", "entry_empty", "reverse_entry", "reverse_entry_empty"),
    "group": tuple(f"{layout}_{workers}_{case}" for layout in ("single", "split")
                   for workers in (1, 2, 4) for case in ("small", "overlap", "many")),
}
FIXTURES = {"ops": "parity_values.py", "inputs": "computation_values.py",
            "group": "grouping_values.py", "memory": "reservation_evidence.py"}
POPULATIONS = (
    "aggregate_value_rows", "finalized_groups", "partial_merges", "partial_groups",
    "ordinary_join_rows", "equality_probe_rows", "retained_build_rows", "workers_completed",
)
BINDINGS = (
    "considered", "admitted", "measure", "source", "origins", "frames", "shape",
    "restricted", "covered", "projection", "credit", "build", "carry",
)
ROUTING = (
    "output_rows", "relational_output_batches", "native_relational_source_workers",
    "native_relational_operator_workers", "join_direct_aggregate_aggregate_rows",
    "join_direct_aggregate_match_rows", "join_direct_aggregate_source_batches_direct",
    "join_direct_aggregate_source_batches_declined",
)
DEMAND = (
    "native_input_batches", "native_input_batch_rows", "native_input_max_batch_rows",
    "native_source_demand_data_read_bytes", "native_source_demand_data_read_requests",
    "native_source_demand_metadata_read_bytes", "native_source_demand_rows_decoded",
    "native_source_demand_row_groups_total", "native_source_demand_row_groups_read",
)
NATIVE_READS = ("native_completed_read_bytes", "native_completed_read_requests", "native_segment_requests")
RESERVATIONS = (
    "allocation_sequence", "retained_before_call_bytes", "retained_start_bytes",
    "session_peak_bytes", "allocation_peak_bytes", "execution_peak_bytes",
    "incremental_peak_above_start_bytes", "retained_at_completion_bytes",
    "output_retained_bytes", "process_rss_after_collect_bytes", "untracked_bytes",
)
WORK = ("control", "provider", *ROUTING[:2], *sorted(COMPUTATION_FIELDS))
GROUPS = (
    "control", "provider", "worker_limit", "input_regions", *ROUTING,
    *POPULATIONS, *("projected." + key for key in BINDINGS), *DEMAND, *NATIVE_READS,
)
MEMORY = ("cohort", "session", "request", "output_rows", *RESERVATIONS)


# Explicit offline replay only. The two historical diagnostics predate
# the new observations and the independent Q05 and Q09 row counts.
GROUPING_LIBRARIES = {
    True: {
        "25be72101f85c85899ad87f10ab14916155780043a5f2eae15e0ec7f698d56c0",
        "ac913157d4d969148b56d3415b2d1b8e139ade25742e0efcd2cf9e6beb6a599b",
    },
    False: {"679e0939518adeb59e710c443081a5ce4a8ce26565d255faed81dac294308cb2"},
}
GROUPING_DIRECT = frozenset({"q03", "q10", "q18"})
STAGE_FIELDS = ("input_rows", "output_rows")
# The observation owner groups stages by remaining joins and saturates at eight.
STAGES = tuple(f"stage{i}" for i in range(9))
JOIN_COUNTS = ("sealed_builds", "ordinary_join_batches", *POSITION_FIELDS)
JOIN_COLUMNS = {
    "join_filters": FILTER_FIELDS + DICTIONARY_FIELDS + SEALED_FIELDS,
    "probes": PROBE_FIELDS + LOOKUP_FIELDS,
    "product_search": PRODUCT_FIELDS,
    **dict.fromkeys(STAGES, STAGE_FIELDS),
}
JOINS = ("control", "provider", *JOIN_COUNTS,
         *(f"{family}.{field}" for family, fields in JOIN_COLUMNS.items() for field in fields))


def join_counts(completed, *, prior_grouping=False):
    actual = completed["counts"]
    check_join_filters(completed["join_filters"], legacy=prior_grouping)
    check_positions(actual, legacy=prior_grouping)
    check_probes(completed["probes"], actual["equality_probe_rows"], legacy=prior_grouping)
    if prior_grouping:
        if "product_search" in completed:
            raise ValueError("unexpected prior product estimates")
    else:
        check_product_search(completed.get("product_search"))
    stages = completed["ordinary_stages"]
    if not isinstance(stages, list) or len(stages) != len(STAGES):
        raise ValueError("missing or unexpected ordinary join stages")
    result = counts(actual, JOIN_COUNTS[:-1] if prior_grouping else JOIN_COUNTS)
    for family in ("join_filters", "probes", "product_search"):
        for name, value in completed.get(family, {}).items():
            result[f"{family}.{name}"] = value
    for name, stage in zip(STAGES, stages, strict=True):
        if not isinstance(stage, dict) or stage.keys() != set(STAGE_FIELDS):
            raise ValueError("invalid ordinary join stage")
        for field, value in counts(stage, STAGE_FIELDS).items():
            result[f"{name}.{field}"] = value
    return result


def counts(record, names):
    result = {}
    for key in names:
        n = record.get(key)
        if type(n) is not int or not 0 <= n < 2**64:
            raise ValueError(f"invalid count for {key}")
        result[key] = n
    return result


def reservations(record, isolated=False):
    if (record["schema"] != MEMORY_SCHEMA or record["excluded_from_pool"] != EXCLUSIONS
            or record["scope"] != "exclusive_native_collect_including_in_call_preparation_before_export"):
        raise ValueError("unverified reservation scope")
    return reservation_counts(record, isolated)


def reservation_counts(record, isolated):
    if record["untracked_bytes"] is not None:
        raise ValueError("unexpected untracked allocation total")
    result = counts(record, RESERVATIONS[:8])
    peak, start = result["execution_peak_bytes"], result["retained_start_bytes"]
    end = result["retained_at_completion_bytes"]
    if (not result["allocation_sequence"] or not max(start, end) <= peak <= result["session_peak_bytes"]
            or peak != result["allocation_peak_bytes"]
            or peak - start != result["incremental_peak_above_start_bytes"]):
        raise ValueError("inconsistent execution ownership")
    if isolated:
        result.update(counts(record, ("output_retained_bytes",)))
        if start != result["retained_before_call_bytes"] or result["output_retained_bytes"] != end - start:
            raise ValueError("retained output was not isolated")
    elif record["output_retained_bytes"] is not None:
        raise ValueError("ordinary completion cannot isolate retained results")
    if record["process_rss_after_collect_bytes"] is not None:
        result.update(counts(record, ("process_rss_after_collect_bytes",)))
        if not result["process_rss_after_collect_bytes"]:
            raise ValueError("unavailable RSS must be left empty")
    return result


def session_name(provider, cohort, case):
    if cohort == "all":
        return provider
    if cohort == "ops":
        return provider + "_" + case
    if cohort == "group":
        return provider + "_" + case.rsplit("_", 1)[0]
    return provider + ("_shuffled_amounts" if "entry" in case else "_arithmetic")


def load(path, cohort, observed, *, prior_grouping=False):
    report = strict_json(path.read_text(encoding="utf-8"))
    if (report["observed"] is not observed or report["external_engine_invoked"] is not False
            or report["fallback_attempted"] is not False or report["claim_gate_status"] != "not_claim_grade"
            or not re.fullmatch("[a-f0-9]{64}", report["library"])):
        raise ValueError(f"wrong certification or instrumentation in {path}")
    if prior_grouping and report["library"] not in GROUPING_LIBRARIES[observed]:
        raise ValueError("unrecognized historical grouping library")
    if cohort in FIXTURES:
        if report["fixture"] != hashlib.sha256((HERE / FIXTURES[cohort]).read_bytes()).hexdigest():
            raise ValueError(f"changed control fixture for {cohort}")
    providers = report["providers"]
    if cohort == "all":
        if any(not re.fullmatch("[a-f0-9]{64}", report[key]) for key in ("oracle", "requests")):
            raise ValueError("missing independent request or answer identity")
        cases = GROUPING_DIRECT if prior_grouping else DIRECT_CASES
        if set(report["contributions"]) != cases:
            raise ValueError("unexpected contribution controls")
        if not all(counts(report["contributions"], cases).values()):
            raise ValueError("empty direct contribution control")
    if cohort == "memory":
        if providers or {s: len(r) for s, r in report["reservations"].items()} != {
            "large": 1, "small": 1, "large_small": 2, "small_large": 2,
        }:
            raise ValueError("incomplete isolated controls")
    elif set(providers) != set(PROVIDERS) or any(
        set(cases) != set(COHORTS[cohort]) for cases in providers.values()
    ):
        raise ValueError(f"incomplete {cohort} control population")
    return report


def scan_fields(provider, cohort, case, record):
    vortex = provider == "vortex"
    available, unavailable = (NATIVE_READS, DEMAND) if vortex else (DEMAND, NATIVE_READS)
    if any(key in record for key in unavailable):
        raise ValueError("unrecognized scan observation domain")
    dimensions = {}
    if cohort in ("inputs", "group"):
        dimensions = counts(record, ("worker_limit",))
        if cohort == "inputs" and dimensions["worker_limit"] != (1 if "entry" in case else 4):
            raise ValueError("unexpected arithmetic worker grant")
    if cohort == "group":
        layout, workers, _ = case.split("_")
        if dimensions["worker_limit"] != int(workers):
            raise ValueError("worker grant differs from the control")
        if vortex:
            if record["input_regions"] is not None:
                raise ValueError("unexpected Vortex region measurement")
        else:
            dimensions.update(counts(record, ("input_regions",)))
            regions = dimensions["input_regions"]
            if not (regions == 1 if layout == "single" else regions > 1):
                raise ValueError("control did not produce the requested physical layout")
    return dimensions, counts(record, available)


def collect(files, ordinary, *, prior_grouping=False):
    if set(files) != {*COHORTS, "memory"} or (ordinary and set(ordinary) != set(COHORTS)):
        raise ValueError("expected all installed control families")
    work, groups, memory, joins = [], [], [], []
    libraries = {}
    for cohort in (*COHORTS, "memory"):
        report = load(files[cohort], cohort, True, prior_grouping=prior_grouping)
        if libraries.setdefault("observed", report["library"]) != report["library"]:
            raise ValueError("mixed diagnostic libraries")
        if cohort == "memory":
            for session, observations in report["reservations"].items():
                for i, record in enumerate(observations, start=1):
                    memory.append(dict(cohort="isolation", session=session, request=str(i),
                                       output_rows=record["rows"], **reservations(record, True)))
            continue
        other = None
        if ordinary:
            other = load(ordinary[cohort], cohort, False, prior_grouping=prior_grouping)
            if (libraries.setdefault("ordinary", other["library"]) != other["library"]
                    or other["library"] == report["library"]):
                raise ValueError("missing or mixed ordinary library")
            for key in (("requests", "oracle", "contributions") if cohort == "all" else ("fixture",)):
                if report[key] != other[key]:
                    raise ValueError(f"mismatched {key} in {cohort}")
        for provider in PROVIDERS:
            for case in COHORTS[cohort]:
                r = report["providers"][provider][case]
                route = counts(r, ROUTING)
                if r["computation_schema"] != COMPUTATION_SCHEMA:
                    raise ValueError("unexpected computation schema")
                completed = r["completed"]
                join = join_counts(completed, prior_grouping=prior_grouping)
                c = completed["computation"]
                validate_computation(c, route["output_rows"], route["relational_output_batches"])
                dimensions, scan = scan_fields(provider, cohort, case, r)
                if other is not None:
                    normal = other["providers"][provider][case]
                    if ("completed" in normal or "computation_schema" in normal
                            or counts(normal, ROUTING) != route
                            or scan_fields(provider, cohort, case, normal)[0] != dimensions):
                        raise ValueError(f"installed controls differ for {provider} {case}")
                    reservations(normal["memory"])
                if cohort == "all" and case in report["contributions"]:
                    check_contributions(provider, case, r, report["contributions"][case])
                key = dict(control=case, provider=provider)
                joins.append(key | join)
                work.append(key | counts(r, ROUTING[:2]) | c)
                if completed["projected"].keys() != set(BINDINGS):
                    raise ValueError("missing or unexpected projection decision")
                choices = counts(completed["projected"], BINDINGS)
                if choices["considered"] != sum(choices[n] for n in BINDINGS[1:]):
                    raise ValueError("unaccounted projected binding")
                groups.append(key | dimensions | route | counts(completed["counts"], POPULATIONS)
                              | {"projected." + k: v for k, v in choices.items()} | scan)
                memory.append(dict(cohort=cohort, session=session_name(provider, cohort, case),
                                   request=case, output_rows=route["output_rows"], **reservations(r["memory"])))
    return libraries, ((WORK, work), (GROUPS, groups), (MEMORY, memory), (JOINS, joins))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (*COHORTS, "memory"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--ordinary", nargs=4, type=Path, metavar=("ALL", "OPS", "INPUTS", "GROUP"))
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--prior-grouping", action="store_true",
                        help="Replay only the archived Series 5C and 5D grouping libraries")
    opts = parser.parse_args()
    inputs = {k: getattr(opts, k) for k in (*COHORTS, "memory")}
    ordinary = dict(zip(COHORTS, opts.ordinary, strict=True)) if opts.ordinary else {}
    libraries, tables = collect(inputs, ordinary, prior_grouping=opts.prior_grouping)
    opts.out.mkdir()
    for name, (columns, values) in zip(("computation", "groups", "reservations", "joins"), tables, strict=True):
        with (opts.out / (name + ".csv")).open("x", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=columns, lineterminator="\n")
            writer.writeheader()
            writer.writerows(values)
        print(name, len(values))
    print(libraries)


if __name__ == "__main__":
    main()
