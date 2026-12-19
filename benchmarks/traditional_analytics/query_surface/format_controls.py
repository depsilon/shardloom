# SPDX-License-Identifier: Apache-2.0
"""Exercise the same declarations on a distinct, unscored source generation."""
from __future__ import annotations

import argparse
from contextlib import closing
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "python/src"), str(Path(__file__).resolve().parents[1])]

from resources import BenchmarkGuard
from query_surface import expanded_reference as oracle
from query_surface.adapters import execute
from query_surface.datasets import DatasetSpec, write_dataset
from query_surface.expanded_freeze import ORACLE_COLUMNS
from query_surface.expanded_reference_input import build_database
from query_surface.expanded_run import verify
from query_surface.format_inputs import check_source, csv_declaration, suffix, write_input
from query_surface.format_plan import (
    MEMORY_GB, THREADS, TIMEOUT, add_format_argument, selected_formats, slots,
)
from query_surface.format_prepare import runtime
from query_surface.run import write_json
from query_surface.semantics import compare
from query_surface.specification import SURFACES
from query_surface.worker import load_native, readback


def controls(root, packages, *, only_format=None):
    # Use independent small data even for the scale-only anchors. Keep these
    # calls out of the measured request ledger and discard all timing fields.
    engine = runtime(root)
    native = load_native(engine["library"]["path"])
    binary = Path(engine["binary"]["path"])
    fixture = root / "controls"
    dataset = fixture / "ipc"
    spec = DatasetSpec(seed=20261218, fact_rows=513, entity_rows=67, product_rows=23,
                       relationship_rows=93, calendar_rows=97)
    with BenchmarkGuard(root, binary=binary, memory_gb=MEMORY_GB) as guard:
        fixture.mkdir()
        manifest = write_dataset(dataset, spec, "shuffled", guard=guard.check, batch_rows=95)
        db_path = fixture / "expected.sqlite"
        build_database(db_path, dataset, manifest, ORACLE_COLUMNS, guard)
        recipe, cases, _ = slots()
        with closing(oracle.open_database(db_path)) as db:
            wanted = {label: oracle.expected(db, case) for label, case in cases.items()}
        evidence = []
        for kind in selected_formats(only_format):
            bindings = {}
            for name, desc in manifest["tables"].items():
                guard.check()
                (part,) = desc["files"]
                src = dataset / part["path"]
                dst = fixture / (name + suffix(kind))
                if kind == "avro":
                    sys.path.insert(0, str(packages))
                try:
                    write_input(src, dst, kind, native, MEMORY_GB << 30, THREADS)
                finally:
                    if kind == "avro":
                        sys.path.pop(0)
                proof = readback(dict(memory_bytes=MEMORY_GB << 30, parallelism=THREADS,
                                      native_path=str(dst), source_paths=[str(src)], table=name,
                                      comparison_input=kind), native)
                check_source(proof["native_report"], kind)
                if proof["checked_rows"] != spec.counts()[name]:
                    raise ValueError("control fixture row mismatch")
                bindings[name] = [str(dst)]
            for label, item in cases.items():
                row = recipe["queries"][label]
                sources = {name: bindings[name] for name in row["sources"]}
                schemas = {name: csv_declaration(name) for name in sources} if kind == "csv" else None
                for surface in (SURFACES if label == "integer_expression_order" else [row["surface"]]):
                    guard.check()
                    actual, report = execute(
                        item.relation, sources, surface, native=native, binary=binary,
                        memory_bytes=MEMORY_GB << 30, parallelism=THREADS, timeout=TIMEOUT,
                        time_public_request_only=True, source_schemas=schemas,
                    )
                    check_source(report["fields"], kind)
                    compare(wanted[label], actual, item.contract)
                    evidence.append([kind, label, surface, item.identity, len(actual.rows)])
            print("passed", kind, len(cases), "query shapes and", len(SURFACES), "interfaces", flush=True)
        verify(engine.values())
        guard.check()
        write_json(root / "controls.json", dict(runtime=engine, spec=spec.identity, checks=evidence,
                                                status="passed", scored=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--writer-packages", type=Path, required=True)
    add_format_argument(parser)
    args = parser.parse_args()
    controls(args.root, args.writer_packages, only_format=args.only_format)


if __name__ == "__main__":
    main()
