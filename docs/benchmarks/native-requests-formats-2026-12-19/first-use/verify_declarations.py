# SPDX-License-Identifier: Apache-2.0
"""Compare declared inputs and first-use work without executing or timing any query."""
from __future__ import annotations

import argparse
from collections import Counter
import dataclasses
from functools import partial
import hashlib
import json
from pathlib import Path
import re
import sys
import types
from unittest.mock import patch

FORMATS = {
    "parquet": "parquet", "ipc": "arrow", "csv": "csv", "avro": "avro",
    "orc": "orc", "prepared": "vtx", "direct": "vortex",
}
EXPRESSION_ID = re.compile(r"__sl_expression_[a-f0-9]+\b")
EXPECTED = "29cf595342d375bba840434ec6a4deef6eebceb2edc596151607a783c67e694a"


# Separately pin the added private operands. Keep the original digest for
# the same declaration with the previous empty window binding.
TYPED_WINDOWS = "2be3d40aa968e5b77c1f382cee7aff135a997a6e1fb6d9f2a0d22a14aaca0e98"


def snapshot(value, identifiers, *, prior_window=None):
    """Preserve order, multiplicity, types and captured values. Ignore process-local IDs."""
    def visit(item):
        return snapshot(item, identifiers, prior_window=prior_window)

    if isinstance(value, str):
        return EXPRESSION_ID.sub(
            lambda m: f"__sl_expression_{identifiers.setdefault(m[0], len(identifiers))}", value,
        )
    if prior_window is not None and type(value) is prior_window:
        return visit(())
    if dataclasses.is_dataclass(value):
        fields = [[f.name, visit(getattr(value, f.name))] for f in dataclasses.fields(value)
                  if f.name not in {"client", "_native_plan"}]
        return [type(value).__qualname__, fields]
    if isinstance(value, (tuple, list)):
        return [type(value).__name__, *map(visit, value)]
    if isinstance(value, dict):
        return ["map", [[visit(k), visit(v)] for k, v in value.items()]]
    if type(value) in (float, int, bool, type(None)):
        return value
    if isinstance(value, bytes):
        return ["bytes", value.hex()]
    if isinstance(value, partial):
        return ["partial", visit(value.func), visit(value.args), visit(value.keywords)]
    if isinstance(value, types.FunctionType):
        return ["function", value.__qualname__, visit(value.__defaults__), visit(value.__kwdefaults__),
                visit(tuple(cell.cell_contents for cell in value.__closure__ or ()))]
    if isinstance(value, types.BuiltinFunctionType):
        owner = None if isinstance(value.__self__, types.ModuleType) else visit(value.__self__)
        return ["builtin", value.__qualname__, owner]
    raise TypeError(f"unknown declaration value {type(value)!r}")


def imported(package):
    sources = {}
    classes = set()
    for name, module in tuple(sys.modules.items()):
        if name.partition(".")[0] != "shardloom":
            continue
        source = Path(module.__file__).resolve()
        if source.parent != package or source.suffix != ".py":
            raise ValueError(f"unexpected declaration dependency {source}")
        sources[name] = source.stat().st_size
        classes.update(cls for cls in vars(module).values()
                       if type(cls) is type and cls.__module__ == name and dataclasses.is_dataclass(cls))
    return dict(modules=len(sources), source_bytes=sum(sources.values()), dataclasses=len(classes))


def chain(sl, settings):
    from shardloom import query
    client = sl.ShardLoomClient(transport="native", **settings)
    allocations = []
    calls = Counter()
    merge = query.merge_resource_limits

    def count(*limits):
        calls["calls"] += 1
        calls["arguments"] += len(limits)
        return merge(*limits)

    try:
        frame = sl.read("absent.parquet", client=client)
        with patch.object(query, "merge_resource_limits", count):
            for i in range(64):
                frame = frame.filter(sl.col("id") > i)
                allocations.append(frame.resources)
        if (client._native_backend is not None or len(frame.operations) != 64
                or any(item is None or item != allocations[0] for item in allocations)):
            raise ValueError("invalid filter chain")
        return dict(calls, allocation_objects=len(set(map(id, allocations))))
    finally:
        client.close()


def counts(sl, package):
    # This is where the ordinary adapter gets its result schema reader.
    from shardloom._result_schema import schema_fields

    if not callable(schema_fields):
        raise ValueError("schema reader unavailable")
    client = sl.ShardLoomClient(binary="unresolved", transport="native", memory_bytes=2**31,
                                max_parallelism=2, timeout=120, use_persistent_worker=False)
    try:
        frame = sl.read("absent.parquet", input_format="parquet", client=client)
        other = sl.read("absent.vortex", input_format="vortex", client=client)
        frame.filter(sl.col("x") > 0).select("x").sort("x").limit(3)
        frame.join(other, on="id", how="inner").select("id")
        result = {"declaration": imported(package)}
        sl.context(client=client).read_parquet("absent.parquet").filter(sl.col("v") > 0)
        result["with_context"] = imported(package)
        if client._native_backend is not None:
            raise ValueError("declaration started execution")
    finally:
        client.close()
    settings = dict(memory_bytes=128 << 20)
    result["partial"] = chain(sl, settings)
    settings.update(max_parallelism=2)
    result["complete"] = chain(sl, settings)
    settings.update(resource_limits=sl.ExecutionResourceLimits(256 << 20, 4))
    result["limited"] = chain(sl, settings)
    return result


def row_digest(data):
    raw = json.dumps(data, sort_keys=True, allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


def declarations(sl):
    from query_surface.adapters import _declared_inputs, relation_dataframe, relation_sql
    from query_surface.format_plan import csv_declaration, slots
    from shardloom.client import _schema_command_arg

    recipe, cases, schedule = slots()
    rows, populations = {}, Counter()
    original, changed = {}, set()
    from shardloom import _window_expressions

    projection = getattr(_window_expressions, "WindowProjection", None)
    for kind, suffix in FORMATS.items():
        for _, profile, name in schedule:
            if profile != "small":
                continue
            query = recipe["queries"][name]
            relation = cases[name].relation
            paths = {s: [f"never-open/{kind}/{s}.{suffix}"] for s in query["sources"]}
            schemas = {s: csv_declaration(s) for s in paths} if kind == "csv" else None
            surface = query["surface"]
            key = f"{kind}/{surface}/{name}"
            populations[kind, surface] += 1
            if surface == "dataframe":
                client = sl.ShardLoomClient(binary="unresolved", transport="native", memory_bytes=2**31,
                                            max_parallelism=2, timeout=120, use_persistent_worker=False)
                try:
                    frame = relation_dataframe(relation, paths, sl, client, schemas)
                    public = (frame, frame.operation_summary, frame._declared_sources())
                    data = snapshot(public, {})
                    if projection is not None and any(type(op._declaration) is projection for op in frame.operations):
                        changed.add((kind, name))
                        prior = snapshot(public, {}, prior_window=projection)
                        original[key] = row_digest(prior)
                    if client._native_backend is not None:
                        raise ValueError(f"premature native session for {kind}/{name}")
                finally:
                    client.close()
            elif surface == "python_sql":
                files = [(path, fmt, _schema_command_arg(schema))
                         for path, fmt, schema in _declared_inputs(relation, paths, schemas)]
                data = snapshot((relation_sql(relation, paths), files), {})
            else:
                raise ValueError(f"unknown surface {surface}")
            rows[key] = row_digest(data)
            original.setdefault(key, rows[key])
    expected = {(kind, surface): total for kind in FORMATS
                for surface, total in (("dataframe", 47), ("python_sql", 2))}

    def fingerprint(values):
        return hashlib.sha256((json.dumps(values, sort_keys=True, indent=2) + "\n").encode()).hexdigest()

    digest = fingerprint(original)
    if populations != expected or len(rows) != 343 or digest != EXPECTED:
        raise ValueError(f"declarations differ from the retained parent {len(rows)} {digest}")
    result = dict(count=len(rows), sha256=digest)
    if projection is not None:
        windows = {"window", "window_row_number", "window_lag", "window_lead"}
        if changed != {(kind, name) for kind in FORMATS for name in windows} or fingerprint(rows) != TYPED_WINDOWS:
            raise ValueError(f"typed windows differ {len(changed)} {fingerprint(rows)}")
        result.update(typed_windows=len(changed), typed_sha256=fingerprint(rows))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd(), help="source checkout to inspect")
    root = parser.parse_args().root.resolve()
    if not sys.flags.isolated or not sys.dont_write_bytecode:
        parser.error("use python -IB")
    package = root / "python/src/shardloom"
    sys.path[:0] = [str(package.parent), str(root / "benchmarks/traditional_analytics"), str(root / "scripts")]
    import shardloom as sl

    report = counts(sl, package)
    report["declarations"] = declarations(sl)
    if "shardloom._native" in sys.modules:
        raise ValueError("declaration loaded the native extension")
    print(json.dumps(report, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
