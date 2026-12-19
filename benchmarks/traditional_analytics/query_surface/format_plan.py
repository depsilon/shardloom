# SPDX-License-Identifier: Apache-2.0
"""Freeze additional source formats against the exact 159 prepared request slots."""

from __future__ import annotations

from collections import Counter
import csv
from pathlib import Path

from .corpus import corpus
from .datasets import DatasetSpec, SCHEMAS, file_hash
from .evidence import identity
from .expanded_catalog import build, digest
from .expanded_freeze import read
from .expanded_reference import statement
from .format_inputs import FORMATS, csv_declaration, suffix
from .semantics import result_from_record

SERIES = Path(__file__).resolve().parents[3] / "docs/benchmarks/native-requests-2026-12-13"
REQUESTS = "74a9656e2617bd6401a7171b0f16322806ec24c078a4403f7369629f9d5aad1d"
# Canonical map from original prepared request number to expectation file hash.
EXPECTED = "74d8b2223f53f102c6339b87564179dbcc1340307e73e6a63cb60205b0a23a80"
PROFILES = ("small", "shuffled", "million", "scale")
MEMORY_GB, THREADS, TIMEOUT = 2, 2, 120


def add_format_argument(parser):
    parser.add_argument("--only-format", choices=FORMATS,
                        help="Run the complete frozen population for just this input.")


def selected_formats(only_format):
    if only_format is None:
        return FORMATS
    if only_format not in FORMATS:
        raise ValueError("unknown comparison input")
    return (only_format,)


def slots():
    """Read the original request order. Exclude matched partners and interface controls."""
    path = SERIES / "requests.json"
    original = SERIES / "observations.csv"
    if file_hash(path) != REQUESTS:
        raise ValueError("original request description changed")
    recipe = read(path)
    if file_hash(original) != recipe["observations_sha256"]:
        raise ValueError("original observation catalog changed")
    definitions = recipe["queries"]
    base = {c.id: c for c in corpus(interactions="all", include_pending=False)}
    cases = {}
    for name, row in definitions.items():
        item = build(row) if "cell" in row else base[row["id"]]
        if item.identity != row["case_identity"] or sorted(item.relation.sources()) != sorted(row["sources"]):
            raise ValueError(f"case identity drift: {name}")
        cases[name] = item
    schedule = []
    with original.open(encoding="utf8", newline="") as stream:
        for obs in csv.DictReader(stream):
            if obs["role"] != "prepared":
                continue
            name = obs["query"]
            case = definitions[name]
            if (obs["format"], obs["surface"], obs["family"]) != ("vortex", case["surface"], case["family"]):
                raise ValueError("prepared slot differs from query")
            schedule.append((int(obs["seq"]), obs["profile"], name))
    if (len(set(i for i, _, _ in schedule)) != 159 or len(schedule) != 159
            or Counter(p for _, p, _ in schedule) != dict(zip(PROFILES, (49, 49, 49, 12), strict=True))
            or len({(p, q) for _, p, q in schedule}) != 159):
        raise ValueError("expected exactly 159 unique prepared slots")
    return recipe, cases, schedule


def original_inputs(original: Path, recipe):
    """The stored hashes cover every original batch, including unused tables."""
    result = {}
    for profile in PROFILES:
        declared = recipe["profiles"][profile]["sha256"]["arrow-ipc"]
        if set(declared) != set(SCHEMAS):
            raise ValueError("original source coverage differs")
        for name, (sha,) in declared.items():
            path = original / profile / "ipc" / f"{name}-00000.arrow"
            record = identity(path)
            if record["sha256"] != sha:
                raise ValueError(f"original IPC differs: {profile}/{name}")
            result[profile, name] = record
    return result


def expectations(original: Path, recipe, cases, schedule):
    records, answers = {}, {}
    for seq, profile, name in schedule:
        path = original / profile / "expected" / (name + ".json")
        records[str(seq)] = identity(path)
        answer = read(path)
        case = cases[name]
        spec = DatasetSpec(**recipe["profiles"][profile]["spec"])
        if (answer["identity"] != case.identity or answer["source"] != spec.identity
                or answer["oracle"] != statement(case.relation)):
            raise ValueError(f"original reference does not match {seq}")
        result = result_from_record(answer["expected"])
        if result.schema != case.contract.schema or len(result.rows) > 10_000:
            raise ValueError(f"reference schema or output bound differs: {seq}")
        answers[seq] = answer["expected"]
    if digest({i: record["sha256"] for i, record in records.items()}) != EXPECTED:
        raise ValueError("expected results differ from the frozen series")
    return list(records.values()), answers


def input_path(root: Path, profile, name, kind):
    return root / "inputs" / profile / kind / (name + suffix(kind))


def jobs(root: Path, recipe, schedule, answers, runtime, *, only_format=None):
    """One execution per kind/slot in original order, with only the input binding changed."""
    for kind in selected_formats(only_format):
        for seq, profile, label in schedule:
            row = recipe["queries"][label]
            sources = {name: [str(input_path(root, profile, name, kind))] for name in row["sources"]}
            job = dict(case=row, engine="native", surface=row["surface"],
                       input_format="vortex" if kind == "direct-vortex" else kind,
                       sources=sources, runtime=runtime, expected=answers[seq],
                       memory_bytes=MEMORY_GB << 30, parallelism=THREADS, timeout=TIMEOUT)
            if kind == "csv":
                job["source_schemas"] = {name: csv_declaration(name) for name in sources}
            yield f"{kind}-{seq:04}", (kind, seq, profile, label), job
