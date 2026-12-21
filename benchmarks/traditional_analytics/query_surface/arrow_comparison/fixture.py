# SPDX-License-Identifier: Apache-2.0
"""Freeze the two December 21 Parquet populations and their independent answers."""

from __future__ import annotations

from decimal import Decimal
import hashlib
import json
import math
from pathlib import Path

CASES = Path(__file__).with_name("cases.json")
FROZEN = "6ae50307c6a791896317e8a980886adef7fd53af1a3234fad9b5d2bd4b7b37c8"
ENGINES = ("ShardLoom", "Polars", "DuckDB", "DataFusion")
ROWS = (1_000_000, 5_000_000)
THREADS = 4
MEMORY_GB = 2
ANSWERS = {
    1_000_000: "eb645bc28ded25eb62abd6e15e1d757fe565ee144ae2b62eb9d47cb51780d2c5",
    5_000_000: "d8dd664b784f1d6750a94583ece101e31b3d428552e7619f603ce208cba1e244",
}


def verify_answers(rows, record):
    encoded = json.dumps(record, sort_keys=True, separators=(",", ":")).encode()
    if hashlib.sha256(encoded).hexdigest() != ANSWERS[rows]:
        raise ValueError("independent answers changed")
    return record["expected"]


def contract():
    raw = CASES.read_bytes()
    if hashlib.sha256(raw).hexdigest() != FROZEN:
        raise ValueError("the frozen SQL or input identity changed")
    return json.loads(raw)


def normalized(value):
    """Only these fixtures have exactly integral numeric answers, all below 2**53."""
    if isinstance(value, str):
        return value
    if (type(value) not in (int, float, Decimal)
            or (type(value) is float and not math.isfinite(value))
            or (type(value) is Decimal and not value.is_finite())):
        raise ValueError("expected a string or finite number")
    if not -(2**53) < value < 2**53 or value != int(value):
        raise ValueError("expected an exactly representable integer")
    return int(value)


def answer(names, columns):
    names = list(names)
    columns = [[normalized(value) for value in column] for column in columns]
    if not names or len(names) != len(set(names)) or len(names) != len(columns):
        raise ValueError("expected unique, ordered column names")
    if len(set(map(len, columns))) != 1:
        raise ValueError("inconsistent column lengths")
    data = json.dumps([names, columns], ensure_ascii=False, separators=(",", ":")).encode()
    return {"names": names, "rows": len(columns[0]), "sha256": hashlib.sha256(data).hexdigest()}


def generate(path, n):
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.mkdir()
    rng = np.random.default_rng(4419)
    users = rng.integers(0, 50_000, n, dtype=np.int64)
    values = rng.integers(-10_000, 10_000, n, dtype=np.int64)
    buckets = rng.integers(0, 64, n, dtype=np.int64)
    symbols = np.array([f"{'needle' if i % 32 == 0 else 'regular'}_{i:04d}" for i in range(2048)])
    labels = pa.array(symbols[rng.integers(0, len(symbols), n)])
    metric = pa.array(values, mask=rng.random(n) < 0.1)
    fact = pa.table({"id": np.arange(n, dtype=np.int64), "uid": users, "value": values,
                     "bucket": buckets, "label": labels, "metric": metric})
    ids = np.arange(1000, dtype=np.int64)
    dim = pa.table({"key_id": ids, "weight": ids % 17})
    pq.write_table(fact, path / "fact.parquet", row_group_size=max(25_000, n // 20), compression="zstd")
    pq.write_table(dim, path / "dim.parquet", compression="zstd")


def expectations(path):
    """Read the actual files back and compute all ordered results independently."""
    import numpy as np
    import pyarrow.parquet as pq

    source = pq.read_table(path / "fact.parquet", use_threads=False)
    dim = pq.read_table(path / "dim.parquet", use_threads=False)
    row, uid, value, bucket = (source[k].to_numpy() for k in ("id", "uid", "value", "bucket"))
    dim_key, weights = (dim[k].to_numpy() for k in ("key_id", "weight"))
    if (not np.array_equal(row, np.arange(len(row))) or not np.array_equal(dim_key, np.arange(1000))
            or np.any(uid < 0) or np.any(uid >= 50_000) or np.any(bucket < 0) or np.any(bucket >= 64)):
        raise ValueError("fixture key domain changed")
    # The fixture caps even the largest possible weighted sum at 8e11.
    if len(value) > ROWS[-1] or np.any(value < -10_000) or np.any(value >= 10_000) or not np.array_equal(
            weights, dim_key % 17):
        raise ValueError("fixture value domain changed")
    result = {}

    def emit(name, **columns):
        result[name] = answer(columns, (np.asarray(c).tolist() for c in columns.values()))

    def sums(key):
        # Nonnegative dense ordinals, with a separate presence bitmap so zero sums survive.
        seen = np.bincount(key)
        sums = np.zeros(len(seen), dtype=np.int64)
        np.add.at(sums, key, value)
        return np.flatnonzero(seen), sums

    emit("scan_sum", total=[value.sum()])
    for name, mask in (("selective_filter", uid < 250), ("broad_filter", bucket < 32)):
        emit(name, total=[value[mask].sum()], n=[mask.sum()])
    for name, key, column in (("low_group", bucket, "bucket"), ("high_group", uid, "uid")):
        ids, totals = sums(key)
        emit(name, **{column: ids}, total=totals[ids])
    pairs, totals = sums(uid * 64 + bucket)
    first = pairs[:1000]
    emit("multikey_group", uid=first // 64, bucket=first % 64, total=totals[first])
    del totals
    alphabet = set()
    selected = 0
    needle_sum = 0
    start = 0
    for chunk in source["label"].chunks:
        labels = chunk.to_pylist()
        alphabet.update(labels)
        mask = np.fromiter((s.startswith("needle") for s in labels), dtype=bool, count=len(labels))
        selected += int(mask.sum())
        needle_sum += int(value[start:start+len(labels)][mask].sum())
        start += len(labels)
    emit("string_distinct", label=sorted(alphabet))
    emit("string_filter", total=[needle_sum], n=[selected])
    top = np.lexsort((row, -value))[:100]
    emit("top_k", id=row[top], value=value[top], label=[source["label"][int(i)].as_py() for i in top])
    metric = source["metric"]
    emit("nullable_agg", n=[len(metric) - metric.null_count], total=[metric.fill_null(0).to_numpy().sum()])
    matches = uid < len(weights)
    emit("inner_join", total=[(value[matches] * weights[uid[matches]]).sum()], n=[matches.sum()])
    emit("left_join", total=[value.sum()], n=[matches.sum()])
    seen = [0] * 64
    ranks = []
    for key in bucket[:10_000]:
        seen[key] += 1
        ranks.append(seen[key])
    emit("window", id=row[:10_000], bucket=bucket[:10_000], rn=ranks)
    if set(result) != set(contract()["sql"]):
        raise ValueError("reference coverage changed")
    return {"groups": len(pairs), "prefix_matches": selected, "expected": result}
