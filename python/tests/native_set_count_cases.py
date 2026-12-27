"""Count set members across disjoint batches using the public providers."""

from pathlib import Path
import tempfile

if __package__:
    from .native_join_selection_cases import _write
else:
    from native_join_selection_cases import _write


def check_filtered_set_counts(test):
    import pyarrow.orc as orc
    import shardloom as sl

    expr = test.native.Expression
    rows = 32_769
    keys = [None if i % 71 == 0 else (i % 8193) - 5100 for i in range(rows)]
    segment = [None if i % 79 == 0 else i // 4096 for i in range(rows)]
    marks = [None if i % 37 == 0 else i for i in range(rows)]
    values = test.pa.table({"k": keys, "part": segment, "mark": marks})
    earlier = {k for k, s in zip(keys, segment) if s is not None and s < 2}
    later = {k for k, s in zip(keys, segment) if s is not None and 3 <= s < 5}
    missing = {k for k, m in zip(keys, marks) if m is None}

    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix in ("parquet", "vortex", "arrow", "orc"):
            path = Path(root) / f"events.{suffix}"
            if suffix == "orc":
                orc.write_table(values, path, stripe_size=65536, batch_size=1024)
            else:
                _write(test, path, values)

            def check(get):
                test.assertEqual(int(get("native_relational_operator_workers")), 2)
                if suffix != "vortex":
                    test.assertEqual(int(get("native_input_replay_sources")), 0)
                    test.assertEqual(int(get("native_input_replay_rows_detached")), 0)

            def branch(predicate, native_predicate):
                frame = ctx.read(path).filter(predicate).select("k")
                typed = test.native.Relation.scan(str(path)).filter(native_predicate)
                return frame, typed.project([("k", expr.column("k"))])

            lhs, left = branch(sl.col("part") < 2, expr.column("part") < expr.literal(2))
            for method, kind, op, expected in (
                ("intersect", "intersect", "INTERSECT", len(earlier & later)),
                ("except_", "except", "EXCEPT", len((earlier - later) - {None})),
                ("union", "union_distinct", "UNION", len(earlier | missing)),
            ):
                with test.subTest(suffix=suffix, kind=kind):
                    if method == "union":
                        rhs, right = branch(sl.col("mark").is_null(), expr.column("mark").is_null())
                        condition = "mark IS NULL"
                    else:
                        rhs, right = branch(
                            (sl.col("part") >= 3) & (sl.col("part") < 5),
                            (expr.column("part") >= expr.literal(3)) & (expr.column("part") < expr.literal(5)),
                        )
                        condition = "part >= 3 AND part < 5"
                    argument = "k" if method == "except_" else None
                    count = f"COUNT({argument or '*'}) AS n"
                    frame = getattr(lhs, method)(rhs).agg(count)
                    typed = left.set_operation(right, kind=kind).aggregate([], [("count", argument, "n")])
                    sql = (f"SELECT {count} FROM (SELECT k FROM '{path}' WHERE part < 2 "
                           f"{op} SELECT k FROM '{path}' WHERE {condition}) members")
                    for table in test.all_surfaces(frame, typed, sql, report_check=check):
                        test.assertEqual(table.to_pylist(), [{"n": expected}])
