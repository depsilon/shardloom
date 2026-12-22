# SPDX-License-Identifier: Apache-2.0
"""Rebuild only the fixtures. The generator process never evaluates a workload query."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[3] / "scripts"), str(HERE.parents[1])]

from query_surface.overall_workload.packet import ARCHIVE, digest, read
from resources import BenchmarkGuard


def verify(path, record):
    import pyarrow.parquet as pq

    if path.resolve() != path or not path.is_file():
        raise ValueError(f"invalid fixture path: {path.name}")
    info = pq.ParquetFile(path)
    found = dict(sha256=digest(path), bytes=path.stat().st_size, rows=info.metadata.num_rows,
                 columns=len(info.schema_arrow))
    if found != record:
        raise ValueError(f"replay input mismatch: {path.name}, observed {found}")
    return found


def fact_batches(profile):
    import numpy as np
    import pyarrow as pa

    rng = np.random.default_rng(73921)
    labels = np.array([f"path/{number // 32:02}/item{number:04}" for number in range(2048)])
    block = 250_000
    for offset in range(0, 5_000_000, block):
        ids = np.arange(offset, offset + block, dtype=np.int64)
        users = rng.integers(100_000, size=block, dtype=np.int64)
        if profile == "skew":
            users = np.where(ids % 4 == 0, users, ids % 100)
        elif profile == "clustered":
            users = ids // 50
        bucket = rng.integers(64, size=block, dtype=np.int64)
        score = rng.integers(-10_000, 10_001, size=block, dtype=np.int64)
        columns = dict(id=ids, uid=users, bucket=bucket, score=score,
                       label=pa.array(labels[rng.integers(2048, size=block)], mask=ids % 29 == 0),
                       metric=pa.array(score, mask=ids % 11 == 0), day=ids % 365,
                       key1m=(ids * 17) % 1_000_000)
        if profile == "wide":
            for index in range(32):
                values = (score * (index + 1) + bucket * (index % 5 + 1)) % 20269
                columns[f"m{index:02}"] = pa.array(values, mask=(ids + index) % 41 == 0)
        yield pa.table(columns)


def synthetic(target, guard):
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    name = target.stem
    if name.startswith("dim"):
        keys = np.arange(int(name[3:]), dtype=np.int64)
        table = pa.table(dict(key_id=keys, segment=keys % 17, region=keys % 23, weight=keys % 13 + 1))
    elif name == "fan":
        table = pa.table(dict(key_id=np.repeat(np.arange(100), 5), rank_id=np.tile(np.arange(5), 100)))
    else:
        blocks = fact_batches(name)
        first = next(blocks)
        with pq.ParquetWriter(target, first.schema, compression="zstd") as writer:
            writer.write_table(first)
            for part in blocks:
                guard.check()
                writer.write_table(part)
        return
    pq.write_table(table, target, compression="zstd")


def generate_tpch(root, paths, guard):
    # DBGEN is a fixture tool, isolated from both the measured wheel and the answer checks.
    import duckdb

    if duckdb.__version__ != "2.0.1":
        raise ValueError("the input writer is pinned to DuckDB 2.0.1")
    config = {"threads": 1, "extension_directory": str(root / "extensions"),
              "autoinstall_known_extensions": False, "temp_directory": str(root / "tmp")}
    with duckdb.connect(config=config) as db:
        db.execute("LOAD tpch")
        db.execute("CALL dbgen(sf=0.83)")
        for path in paths:
            guard.check()
            quoted = str(path).replace("'", "''")
            db.execute(f'COPY "{path.stem}" TO \'{quoted}\' (FORMAT PARQUET, COMPRESSION ZSTD, '
                       'ROW_GROUP_SIZE 250000)')


def main():
    from importlib.metadata import version

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("results", type=Path)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    if version("numpy") != "2.5.5" or version("pyarrow") != "26.0.1":
        raise ValueError("fixture generation requires NumPy 2.5.5 and PyArrow 26.0.1")
    inputs = read(args.archive, args.results)["inputs"]
    root = args.root.absolute()
    folder = root / "inputs"
    with BenchmarkGuard(root, binary=Path("shardloom"), memory_gb=3) as guard:
        folder.mkdir(exist_ok=True)
        if folder.resolve() != folder or (root / "preparation.json").exists():
            raise ValueError("expected an unsealed, nonsymlink fixture root")
        tpch = []
        for name, record in inputs.items():
            target = folder / name
            guard.check()
            if not target.exists():
                if target.is_symlink():
                    raise ValueError("refusing linked input")
                if target.stem not in ("uniform", "skew", "clustered", "wide", "fan") and not name.startswith("dim"):
                    tpch.append(target)
                    continue
                synthetic(target, guard)
            verify(target, record)
            print("verified", name, flush=True)
        if tpch:
            generate_tpch(root, tpch, guard)
            for target in tpch:
                verify(target, inputs[target.name])
                print("verified", target.name, flush=True)
        guard.check()
        with (root / "preparation.json").open("x") as stream:
            json.dump(dict(archive=ARCHIVE, inputs=inputs, samples=guard.samples), stream, allow_nan=False)


if __name__ == "__main__":
    main()
