# SPDX-License-Identifier: Apache-2.0
"""Pin an independent oracle before any trial. Only validated returns get a clock."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import json
import math
from pathlib import Path
import sys


def cell(value):
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("non-finite decimal")
        return int(value) if value == int(value) else float(value)
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("non-finite float")
    if value is not None and type(value) not in (float, str, int):
        raise ValueError(f"unexpected cell type {type(value)}")
    return value


def encode(names, columns):
    return {"names": list(names), "columns": [[cell(v) for v in col] for col in columns]}


def equal(x, y, tpch):
    if type(x) in (int, float) and type(y) in (int, float):
        if not math.isfinite(x) or not math.isfinite(y):
            return False
        if tpch and (isinstance(x, float) or isinstance(y, float)):
            return math.isclose(x, y, rel_tol=1e-9, abs_tol=1e-7)
        if isinstance(x, float) and isinstance(y, float):
            return math.isclose(x, y, rel_tol=1e-10, abs_tol=1e-8)
        return x == y
    return type(x) is type(y) and x == y


def compare(expected, actual, tpch):
    cols = actual["columns"]
    if not cols or len(actual["names"]) != len(cols) or len(set(map(len, cols))) != 1:
        return "invalid output width or ragged columns"
    if tpch:
        if not expected or len(cols) != len(expected[0]):
            return "different output width"
        try:
            wanted, returned = expected, sorted(zip(*cols))
        except TypeError:
            return "mixed or null values in a non-null TPC-H column"
    else:
        if actual["names"] != expected["names"]:
            return "different ordered column names"
        wanted, returned = list(zip(*expected["columns"], strict=True)), list(zip(*cols))
    if len(wanted) != len(returned):
        return f"rows: expected {len(wanted)}, received {len(returned)}"
    for i, (left, right) in enumerate(zip(wanted, returned, strict=True)):
        for j, (x, y) in enumerate(zip(left, right, strict=True)):
            if not equal(x, y, tpch):
                return f"row {i} column {j}: expected {x!r}, received {y!r}"
    return None


def freeze(archive, root):
    from query_surface.overall_workload.packet import key, read
    from query_surface.overall_workload.prepare import verify
    from query_surface.overall_workload.synthetic import profile
    from query_surface.overall_workload.tpch import reference
    from resources import BenchmarkGuard

    def plain(value):
        return value.item()

    replay = read(archive)
    folder = root / "inputs"
    with BenchmarkGuard(root, binary=Path("shardloom"), memory_gb=3) as guard:
        for name, record in replay["inputs"].items():
            verify(folder / name, record)
            guard.check()
        expected = {}
        for name in ("clustered", "skew", "uniform", "wide"):
            expected[name] = {}
            for case, columns in profile(folder, name):
                expected[name][case] = columns
                guard.check()
        expected["tpch"] = {case: sorted(rows) for case, rows in reference(folder, guard.check)}
        for c in replay["cases"]:
            value = expected[c["profile"]][c["case"]]
            count = replay["rows"][key(c)]["DuckDB"]["rows"]
            if c["profile"] == "tpch":
                if len(value) != count or len(set(map(len, value))) != 1:
                    raise ValueError(f"invalid reference rows: {key(c)}")
            elif any(len(col) != count for col in value["columns"]) or len(value["columns"]) != len(value["names"]):
                raise ValueError(f"invalid synthetic rows: {key(c)}")
        if (expected["uniform"]["monthly_like"]["columns"][1][0] != 2055615
                or expected["uniform"]["rounded_month"]["columns"][1][0] != 3729602):
            raise ValueError("the truncating-cast control changed")
        guard.check()
        with (root / "answers.json").open("x", encoding="utf8") as out:
            json.dump(expected, out, sort_keys=True, separators=(",", ":"), allow_nan=False, default=plain)


if __name__ == "__main__":
    import argparse

    here = Path(__file__).resolve().parent
    sys.path[:0] = [str(here.parents[3] / "scripts"), str(here.parents[1])]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    freeze(args.archive, args.root)
