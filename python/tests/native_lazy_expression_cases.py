# SPDX-License-Identifier: Apache-2.0
"""Shared expression evaluation, ownership and lazy branch checks."""

import json
from pathlib import Path
import tempfile

if __package__:
    from .native_optimization_breadth_cases import assert_source_fields, public_source, write_fixture
else:
    from native_optimization_breadth_cases import assert_source_fields, public_source, write_fixture


def check_reuse(test):
    import datetime as dt
    import re
    import struct
    import shardloom as sl
    import pyarrow.parquet as parquet

    pa, native, expr = test.pa, test.native, test.native.Expression
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    texts = [" Äbß\0東京 ", "İABC" * 257, "", None]
    rows = [dict(id=i, text=text, encoded="00ff6162", guarded="00ff" if i < 2 else "invalid",
                 document=json.dumps({"items": [i, "東京"]}, ensure_ascii=False),
                 date="2024-02-29", zero=-0.0) for i, text in enumerate(texts)]
    schema = pa.schema([pa.field("id", pa.int64(), nullable=False),
                        pa.field("text", pa.string()),
                        *(pa.field(name, pa.string(), nullable=False)
                          for name in ("encoded", "guarded", "document", "date")),
                        pa.field("zero", pa.float64(), nullable=False)])
    call = lambda name, *args: expr.call(name, list(args))
    col, lit = expr.column, expr.literal
    lower = call("lower", col("text"))
    decoded = call("unhex", col("encoded"))
    declarations = [
        ("id", "id", col("id")),
        ("lowered", "lower(text)", lower),
        ("again", "lower(text)", lower),
        ("nested", "upper(lower(text))", call("upper", lower)),
        ("combined", "concat(lower(text),lower(text))", call("concat", lower, lower)),
        ("decoded", "unhex(encoded)", decoded),
        ("decoded_again", "unhex(encoded)", decoded),
        ("bytes", "byte_length(unhex(encoded))", call("byte_length", decoded)),
        ("guarded", "case_when(id<2,unhex(guarded),unhex(encoded))",
         call("case_when", col("id") < lit(2), call("unhex", col("guarded")), decoded)),
        ("filled", "coalesce(lower(text),'missing')", call("coalesce", lower, lit("missing"))),
        ("insensitive", "regex_match(text,'(?i)a')", call("regex_match", col("text"), lit("(?i)a"))),
        ("sensitive", "regex_match(text,'a')", call("regex_match", col("text"), lit("a"))),
        ("first", "json_extract(document,'$.items[0]')", call("json_extract", col("document"), lit("$.items[0]"))),
        ("second", "json_extract(document,'$.items[1]')", call("json_extract", col("document"), lit("$.items[1]"))),
        ("parsed", "strptime(date,'%Y-%m-%d')", call("strptime", col("date"), lit("%Y-%m-%d"))),
        ("tolerant", "try_strptime(date,'%Y-%m-%dT%H:%M:%SZ')",
         call("try_strptime", col("date"), lit("%Y-%m-%dT%H:%M:%SZ"))),
        ("zero", "coalesce(zero,-0.0)", call("coalesce", col("zero"), lit(-0.0))),
    ]
    expected = []
    for i, text in enumerate(texts):
        lower_text = None if text is None else text.lower()
        expected.append(dict(id=i, lowered=lower_text, again=lower_text,
            nested=None if text is None else lower_text.upper(),
            combined=None if text is None else lower_text * 2,
            decoded=bytes.fromhex("00ff6162"), decoded_again=bytes.fromhex("00ff6162"), bytes=4,
            guarded=bytes.fromhex("00ff" if i < 2 else "00ff6162"),
            filled="missing" if text is None else lower_text,
            insensitive=None if text is None else bool(re.search("(?i)a", text)),
            sensitive=None if text is None else bool(re.search("a", text)),
            first=str(i), second='"東京"', parsed=dt.datetime(2024, 2, 29), tolerant=None, zero=-0.0))
    with tempfile.TemporaryDirectory(prefix="shardloom-expression-reuse-") as directory:
        path = Path(directory) / "expressions.parquet"
        parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=1)
        statement = "SELECT " + ",".join(f"{sql} AS {name}" for name, sql, _ in declarations) + f" FROM '{path}'"
        frame = sl.read_parquet(path, client=client).select(*(f"{sql} AS {name}" for name, sql, _ in declarations))
        relation = native.Relation.scan(str(path)).project([(name, typed) for name, _, typed in declarations])
        for empty in (False, True):
            f = frame.filter("id < 0") if empty else frame
            r = relation.filter(col("id") < lit(0)) if empty else relation
            sql = f"SELECT * FROM ({statement}) AS expressions WHERE id < 0" if empty else statement
            tables = test.all_surfaces(f, r, sql)
            for table in tables:
                test.assertEqual(table.to_pylist(), [] if empty else expected)
                test.assertEqual(table.schema, tables[0].schema)
                for value in table["zero"].to_pylist():
                    test.assertEqual(struct.pack(">d", value), struct.pack(">d", -0.0))
        producer = native.Session(native.ExecutionResources(128 << 20, 2))
        test.addCleanup(producer.close)
        retained = producer.plan(relation).collect()
        path.unlink()
        source = retained.as_source()
        reused = producer.sql("SELECT * FROM 'memory://retained'", sources=[("memory://retained", source)]).collect()
        del source
        producer.close()
        test.assertEqual(test.table(retained).to_pylist(), expected)
        test.assertEqual(test.table(reused).to_pylist(), expected)


def check_projected_order(test):
    """Order all projected values, retain a prefix and return only visible fields."""
    import shardloom as sl

    count = 16_391
    rows = [dict(row_id=count - i - 1, label=None if i % 7 == 0 else ("δ", "β", "a")[i % 3],
                 cost=i - 123, fee=i % 3 + 2, unused=i)
            for i in range(count)]
    rows[-1]["label"] = None
    ordered = sorted(rows, key=lambda r: (r["label"] is None, r["label"], r["row_id"]))
    expected = [dict(id=r["row_id"], value=r["cost"] + r["fee"]) for r in ordered[5:36]]
    with tempfile.TemporaryDirectory() as directory, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        col = test.native.Expression.column
        for overflow in (False, True):
            path = Path(directory) / ("invalid.vortex" if overflow else "order.vortex")
            if overflow:
                rows[-1]["cost"] = (1 << 63) - 1
            table = test.pa.Table.from_pylist(rows)
            write_fixture(test, path, table, "vortex")
            frame = (ctx.read_vortex(path)
                     .select(sl.col("row_id").alias("id"), sl.col("label").alias("ordering"),
                             (sl.col("cost") + sl.col("fee")).alias("value"))
                     .sort("ordering", "id", nulls="last").limit(31, offset=5).select("id", "value"))
            typed = (test.native.Relation.scan(str(path))
                     .project([("id", col("row_id")), ("ordering", col("label")),
                               ("value", col("cost") + col("fee"))])
                     .sort([("ordering", False, "last"), ("id", False, "last")])
                     .limit(31, offset=5).project([("id", col("id")), ("value", col("value"))]))
            sql = ("SELECT id, value FROM (SELECT row_id AS id, label AS ordering, cost + fee AS value "
                   f"FROM '{path}' ORDER BY ordering NULLS LAST, id NULLS LAST LIMIT 31 OFFSET 5) AS ranked")
            if overflow:
                test.refuse_all_surfaces(frame, typed, sql, "overflow", compare_first=True)
                continue

            def check(get):
                assert_source_fields(test, get, "vortex", table, ["row_id", "label", "cost", "fee"])
                proof = get("local_primitive_native_io_pushdown_proof_basis")
                work = dict(part.split("=", 1) for part in proof.replace(";", " ").split() if "=" in part)
                test.assertEqual(int(work["streaming_ordering_prefix_rows_validated"]), count)
                test.assertGreater(int(work["streaming_ordering_prefix_batches"]), 1)
                test.assertLess(int(work["streaming_ordering_rows_detached"]), count)

            results = test.all_surfaces(frame, typed, sql, report_check=check)
            for result in results:
                test.assertEqual(result.to_pylist(), expected)
                test.assertEqual(result.schema, results[0].schema)


def check_lazy_selection(test):
    """Invalid text may only be cast on the branch that needs its row."""
    import shardloom as sl

    pa, native = test.pa, test.native
    col, lit, call = native.Expression.column, native.Expression.literal, native.Expression.call
    # Batches of three cover both uniform arms, either leading arm, holes
    # and NULL as false. The final input ends inside a batch.
    guards = [1, 1, 1, 0, None, 0, 1, 0, None, 0, 1, 1, 1, None, 1, None, 1]
    rows, expected = [], []
    for i, flag in enumerate(guards):
        early = i + 300 if i % 4 == 0 else None
        middle = i + 400 if i % 4 == 1 else None
        if i % 4 == 2:
            late = str(i + 500)
        else:
            late = None if i % 4 == 3 else "bad"
        rows.append(dict(id=i, flag=flag, yes_text=str(i + 100) if flag else "bad",
                         no_text="bad" if flag else str(i + 200), early=early,
                         middle_value=middle, late_text=late, unused="private" * 8192))
        expected.append(dict(id=i, chosen=i + (100 if flag else 200),
                             filled=[i + 300, i + 400, i + 500, None][i % 4]))

    data = pa.Table.from_pylist(rows)
    columns = [
        ("id", "id", col("id")),
        ("chosen", "case_when(flag>0,CAST(yes_text AS BIGINT),CAST(no_text AS BIGINT))",
         call("case_when", [col("flag") > lit(0), col("yes_text").cast("int64"), col("no_text").cast("int64")])),
        ("filled", "coalesce(early,middle_value,CAST(late_text AS BIGINT))",
         call("coalesce", [col("early"), col("middle_value"), col("late_text").cast("int64")])),
    ]
    expected_schema = pa.schema([(name, pa.int64()) for name, _, _ in columns])
    projections = [f"{sql} AS {name}" for name, sql, _ in columns]
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-lazy-selection-") as directory:
        for ext in ("vortex", "parquet", "arrow"):
            with test.subTest(ext=ext):
                path = Path(directory) / f"lazy.{ext}"
                write_fixture(test, path, data, ext)
                frame = public_source(path, ext, client).select(*projections)
                relation = native.Relation.scan(str(path)).project([(name, item) for name, _, item in columns])
                statement = f"SELECT {', '.join(projections)} FROM '{path}'"

                def check_demand(get):
                    assert_source_fields(test, get, ext, data, set(data.column_names) - {"unused"})

                tables = test.all_surfaces(
                    frame, relation, statement, report_check=check_demand,
                    file_binding=(path, "arrow-ipc" if ext == "arrow" else ext),
                )
                for table in tables:
                    test.assertEqual(table.schema, expected_schema)
                    test.assertEqual(table.to_pylist(), expected)
