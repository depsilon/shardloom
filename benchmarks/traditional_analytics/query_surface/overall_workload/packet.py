# SPDX-License-Identifier: Apache-2.0
"""Validate the frozen, user-supplied replay as data. Never execute its scripts."""

from __future__ import annotations

import csv
import hashlib
import io
import json
import math
from pathlib import Path
from statistics import median
import zipfile

ARCHIVE = "610a9e1eda15d4bab9435fb8fafeec733d44b2f82c28ed16ffdcfc059745832b"
RESULTS = "4656b1e0181806d520f31419b2d7f51a7bf9c57de71dc44f8e1d15084c440174"
ENGINES = ("ShardLoom", "Polars", "DuckDB", "DataFusion")
ANSWERS = "36fc76aba7af6391b49c0ab02d50a04ce0ee75e59f119fc2a592d938b557ed91"
IDENTITY = ("workload", "profile", "budget_mib", "case")


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def key(case):
    return tuple(case[part] for part in IDENTITY)


def suite(case):
    if case["profile"] == "tpch":
        return "TPC-H"
    return "Constrained" if case["budget_mib"] == 256 else "Standard"


def eligible(case):
    # Polars has no equivalent configured memory cap in this replay.
    return ("DuckDB", "DataFusion") if suite(case) == "Constrained" else ENGINES[1:]


def family(case):
    if suite(case) == "TPC-H":
        return "TPC-H"
    name = case["case"]
    if name.startswith(("inner_", "left_", "join_")) or name in (
        "fanout5", "star_group", "attribute_filter", "inactive_dim", "wide_join_count"
    ):
        return "Joins"
    if name.startswith(("top_", "filtered_top", "largest_accounts")):
        return "Top-K"
    if name.startswith(("lookup_", "point_lookup", "drilldown")):
        return "Lookups"
    if name in ("key_range", "hot_key", "half_table", "text_search"):
        return "Filters"
    if name.startswith("scan_"):
        return "Wide scans"
    if name in ("high_distinct", "active_users"):
        return "Distinct"
    if name in ("retention_proxy", "exception_union"):
        return "Sets"
    if name == "latest_per_user":
        return "Windows"
    return "Grouping"


def checked_median(row):
    samples = row["timed_ms"]
    if row["status"] != "pass":
        if samples or "median_ms" in row or row["status"] not in ("error", "mismatch", "timeout"):
            raise ValueError("unexpected failed observation")
        return None
    if (len(samples) != 3 or any(type(x) not in (float, int) or not math.isfinite(x) or x <= 0
                                 for x in [row["warm_ms"], *samples])
            or median(samples) != row["median_ms"] or row["difference"] is not None):
        raise ValueError("inconsistent median or incomplete observation")
    return median(samples)


def validate_rows(cases, raw, csv_rows):
    bank = {key(c): c for c in cases}
    indexes = {key(c): c for c in csv_rows}
    if len(bank) != len(cases) or len(indexes) != len(csv_rows) or indexes.keys() != bank.keys():
        raise ValueError("duplicate or missing case")
    out = {k: {} for k in bank}
    for row in raw:
        k, engine = key(row), row["engine"]
        if k not in bank or engine not in ENGINES or engine in out[k]:
            raise ValueError("unknown or duplicate observation")
        record = indexes[k]
        if bank[k]["sql"] != row["sql"] or record["sql"] != row["sql"]:
            raise ValueError("SQL changed")
        value = checked_median(row)
        reported = record[f"{engine}_median_ms"]
        if (record[f"{engine}_status"] != row["status"]
                or (None if reported == "" else float(reported)) != value):
            raise ValueError("CSV differs from the underlying observations")
        out[k][engine] = row
    for k, values in out.items():
        if values.keys() != set(ENGINES):
            raise ValueError("incomplete set of engines")
        record = indexes[k]
        winners = [(values[e]["median_ms"], e) for e in eligible(record) if values[e]["status"] == "pass"]
        if not winners:
            raise ValueError("no correct comparator")
        fastest, winner = min(winners)
        # The TPC-H export omits derived fields, even on the passing Q04.
        missing = record["profile"] == "tpch"
        if record["fastest_correct_rival"] != ("" if missing else winner):
            raise ValueError("incorrect fastest rival")
        if missing or values["ShardLoom"]["status"] != "pass":
            if record["ratio"]:
                raise ValueError("unexpected comparison ratio")
        elif not math.isclose(float(record["ratio"]), values["ShardLoom"]["median_ms"] / fastest,
                              rel_tol=1e-12):
            raise ValueError("incorrect comparison ratio")
    return out


def read(archive, results=None):
    if digest(archive) != ARCHIVE:
        raise ValueError("unrecognized overall replay")
    with zipfile.ZipFile(archive) as packet:
        table = packet.read("shardloom-overall-workload-results.csv")
        if (hashlib.sha256(table).hexdigest() != RESULTS
                or results is not None and Path(results).read_bytes() != table):
            raise ValueError("results do not match replay")
        csv_rows = list(csv.DictReader(io.StringIO(table.decode(), newline="")))
        for row in csv_rows:
            row["budget_mib"] = int(row["budget_mib"])
        inputs, cases, raw, setup = {}, [], [], []
        for folder, count in (("", 89), ("tpch/", 22)):
            source = json.loads(packet.read(folder + "meta.json"))
            if (source["repeats"] != 3 or len(source["case_bank"]) != count
                    or source["affinity"] != [0, 1, 2, 3]
                    or inputs.keys() & source["inputs"].keys()):
                raise ValueError("unexpected replay contract")
            inputs.update(source["inputs"])
            cases.extend(source["case_bank"])
            raw.extend(json.loads(line) for line in packet.read(folder + "raw.jsonl").splitlines())
            setup.extend(json.loads(packet.read(folder + "setup.json")))
        rows = validate_rows(cases, raw, csv_rows)
        return dict(cases=[{k: row[k] for k in (*IDENTITY, "sql")} for row in csv_rows],
                    inputs=inputs, rows=rows, setup=setup, mixed=json.loads(packet.read("mixed.json")))
