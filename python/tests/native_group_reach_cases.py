# SPDX-License-Identifier: Apache-2.0
"""Demand and value controls for completed groups on ordinary file inputs."""

from collections import Counter
from pathlib import Path
import tempfile

if __package__:
    from .native_optimization_breadth_cases import assert_source_fields, write_fixture
else:
    from native_optimization_breadth_cases import assert_source_fields, write_fixture


def _population(pa):
    # Shuffle the long tail. Late runs change the top seven and contribute
    # again to the first seven. The empty label wins only without a filter.
    tail = [(i * 2039) % 8192 for i in range(8192)]
    ids = [*tail[:9], *reversed(tail)]
    for rank in range(8):
        ids.extend([tail[rank]] * (105 + 6 * rank))
    ids.extend([8192] * 192)
    return pa.table({
        "district": [n // 32 for n in ids],
        "aisle": [n % 32 for n in ids],
        "label": [f"café/α/{n:05d}" if n != 8192 else "" for n in ids],
        "epoch_s": [n * 91 - 244 for n in ids],
        "units": [(i % 13) - 6 for i in range(len(ids))],
        "pad": [33] * len(ids),
    })


def _expected(rows, keys, *, limit, ordered=True, measures=False):
    counts = Counter()
    totals = Counter()
    for row in rows:
        key = tuple(row[k] for k in keys)
        counts[key] += 1
        totals[key] += row["units"]
    if ordered:
        # Require unambiguous winners, including at the boundary.
        ranked = counts.most_common(limit + 1)
        assert len(set(count for _, count in ranked)) == limit + 1
        selected = ranked[:limit]
    else:
        selected = list(counts.items())[:limit]
    wanted = []
    for key, count in selected:
        values = dict(zip(keys, key), hits=count)
        if measures:
            values.update(total=float(totals[key]), average=totals[key] / count)
        wanted.append(values)
    return wanted


def _cases(test, path, source, rows):
    scan = test.native.Relation.scan(str(path))
    expr = test.native.Expression
    limit = 7
    for kind, keys in (
        ("ranked", ["label"]),
        ("filtered", ["label"]),
        ("first", ["district", "label"]),
        ("derived", ["district", "part", "label"]),
        ("measures", ["district", "aisle"]),
    ):
        frame, relation, sql, data = source, scan, f"'{path}'", rows
        fields = list(keys)
        if kind == "filtered":
            frame = frame.filter("label <> ''")
            relation = relation.filter(expr.column("label") != expr.literal(""))
            sql += " WHERE label <> ''"
            data = [r for r in data if r["label"]]
        if kind == "derived":
            fields = ["district", "epoch_s", "label"]
            frame = frame.select("district", "extract_minute(epoch_s) AS part", "label")
            relation = relation.project([
                ("district", expr.column("district")),
                ("part", expr.call("extract_minute", [expr.column("epoch_s")])),
                ("label", expr.column("label")),
            ])
            sql = f"(SELECT district, extract_minute(epoch_s) AS part, label FROM {sql}) AS stamped"
        measures = kind == "measures"
        ordered = kind != "first"
        decl = {"hits": "COUNT(*)"}
        typed = [("count", None, "hits")]
        if measures:
            fields.append("units")
            decl.update(total="SUM(units)", average="AVG(units)")
            typed.extend([("sum", "units", "total"), ("avg", "units", "average")])
        frame = frame.group_by(*keys).agg(**decl)
        relation = relation.aggregate(keys, typed)
        group = ", ".join(keys)
        reductions = ", ".join(f"{value} AS {name}" for name, value in decl.items())
        sql = f"SELECT {group}, {reductions} FROM {sql} GROUP BY {group}"
        if ordered:
            frame = frame.sort("hits", descending=True)
            relation = relation.sort([("hits", True, None)])
            sql += " ORDER BY hits DESC"
        wanted = _expected(data, keys, limit=limit, ordered=ordered, measures=measures)
        yield kind, fields, wanted, frame.limit(limit), relation.limit(limit), f"{sql} LIMIT {limit}"


def check_group_reach(test):
    import pyarrow.orc as orc
    import shardloom as sl
    table = _population(test.pa)
    rows = [dict(r, part=(r["epoch_s"] // 60) % 60) for r in table.to_pylist()]
    with tempfile.TemporaryDirectory(prefix="shardloom-group-reach-") as tmp, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for layout in ("arrow", "parquet", "orc", "vortex", "prepared"):
            extension = "vortex" if layout == "prepared" else layout
            path = Path(tmp) / f"events-{layout}.{extension}"
            if layout == "prepared":
                with test.fresh_cli() as cli:
                    cli.vortex_prepare(Path(tmp) / "events-arrow.arrow", path, input_format="arrow-ipc", check=True)
            elif layout == "orc":
                orc.write_table(table, path)
            else:
                write_fixture(test, path, table, extension, row_group_size=1051 if layout == "arrow" else 701)
            for kind, fields, wanted, frame, typed, sql in _cases(test, path, ctx.read(path), rows):
                with test.subTest(layout=layout, group=kind):
                    # The certificate labels the primitive, not the result shape.
                    # A native source can bind an ordered grouped count as
                    # SimpleAggregate. Every front door must agree on that choice.
                    aggregate = extension == "vortex" and kind in {"ranked", "filtered", "derived"}
                    certificate = ("native_vortex_source_to_scalar_aggregate_result" if aggregate
                                   else "native_vortex_sources_to_relational_batches")

                    def check(get):
                        test.assertEqual(get("external_engine_invoked"), "false")
                        test.assertEqual(get("fallback_attempted"), "false")
                        test.assertEqual(get("local_primitive_native_io_fallback_attempted"), "false")
                        test.assertEqual(get("local_primitive_native_io_certificate_path_id"), certificate)
                        assert_source_fields(test, get, extension, table, fields)

                    for result in test.all_surfaces(frame, typed, sql, report_check=check):
                        test.assertEqual(result.to_pylist(), wanted)
