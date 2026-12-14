# SPDX-License-Identifier: Apache-2.0
"""Measure-level filters preserve grouping and window coordinates on every reader."""

from fractions import Fraction
from pathlib import Path
import tempfile

if __package__:
    from .native_optimization_breadth_cases import assert_source_fields, public_source, write_fixture
else:
    from native_optimization_breadth_cases import assert_source_fields, public_source, write_fixture


def _input(pa):
    values = [None, 1, 1, 3, 5, 8, None, 9, None, None, 0, 1]
    texts = ["z", None, "東京", "", "a", "b", None, "b", None, None, "", ""]
    local_order = [3, 2, 1, None, 1, 2, 0, 2, 0, 1, None, 0]
    keep = [True, True, False, True, None, False, None, False, True, False, None, True]
    other = [False, False, True, False, True, True, False, False, False, False, True, False]
    rows = [{"id": i, "fund": "A" if i < 5 else "B" if i < 8 else "C" if i < 10 else "D",
             "value": values[i], "text": texts[i], "local_order": local_order[i],
             "keep": keep[i], "other": other[i], "unused": "not requested"}
            for i in range(12)]
    schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
        pa.field("fund", pa.string(), nullable=False), pa.field("value", pa.uint64()),
        pa.field("text", pa.string()), pa.field("local_order", pa.int32()),
        pa.field("keep", pa.bool_()), pa.field("other", pa.bool_()),
        pa.field("unused", pa.string(), nullable=False)])
    return rows, pa.Table.from_pylist(rows, schema=schema)


def _reference(selected, predicate):
    chosen = [r for r in selected if r[predicate] is True]
    nums = [Fraction(r["value"]) for r in chosen if r["value"] is not None]
    if nums:
        mean = sum(nums, Fraction(0)) / len(nums)
        variance = float(sum(((n - mean) ** 2 for n in nums), Fraction(0)) / len(nums))
        ordered = sorted(nums)
        mid = Fraction(len(ordered) - 1, 2)
        lo = mid.numerator // mid.denominator
        median = float(ordered[lo] if lo == mid else (ordered[lo] + ordered[lo + 1]) / 2)
        total = float(sum(set(nums), Fraction(0)))
    else:
        variance = median = total = None
    ordered_rows = sorted(chosen, key=lambda r: (r["local_order"] is None,
        -(r["local_order"] or 0), r["id"]))
    observed_text = [r["text"] for r in ordered_rows if r["text"] is not None]
    return {"n": len(chosen), "total": total, "variance": variance,
        "median": median, "items": [r["value"] for r in ordered_rows] if chosen else None,
        "joined": "|".join(observed_text) if observed_text else None}


def _answer(rows):
    selected = _reference(rows, "keep")
    other = _reference(rows, "other")
    return {**selected, "other_variance": other["variance"], "other_median": other["median"]}


def _check_table(test, actual, expected):
    test.assertEqual(actual.column_names, expected.column_names)
    test.assertEqual(actual.schema, expected.schema)
    test.assertEqual(actual.num_rows, expected.num_rows)
    for got, wanted in zip(actual.to_pylist(), expected.to_pylist()):
        test.assertEqual(got.keys(), wanted.keys())
        for key in got:
            if key in {"total", "variance", "other_variance", "median", "other_median"} and got[key] is not None:
                test.assertAlmostEqual(got[key], wanted[key], delta=2e-12 * max(1.0, abs(wanted[key])))
            else:
                test.assertEqual(got[key], wanted[key], key)


def _check_groups(test, path, ext, client, rows, table, binding):
    from shardloom import functions as f

    native, pa = test.native, test.pa
    measures = [
        f.count().filter(f.col("keep")).alias("n"),
        f.sum("value", distinct=True).filter(f.col("keep")).alias("total"),
        f.var_pop("value").filter(f.col("keep")).alias("variance"),
        f.var_pop("value").filter(f.col("other")).alias("other_variance"),
        f.median("value").filter(f.col("keep")).alias("median"),
        f.median("value").filter(f.col("other")).alias("other_median"),
        f.list("value", order_by=[("local_order", True, "last")]).filter(f.col("keep")).alias("items"),
        f.string_agg("text", "|", order_by=[("local_order", True, "last")]).filter(f.col("keep")).alias("joined"),
    ]
    frame = public_source(path, ext, client).group_by("fund").agg(*measures).sort("fund")
    typed_measures = [native.AggregateMeasure("count", None, "n", filter_column="keep"),
        native.AggregateMeasure("sum_distinct", "value", "total", filter_column="keep"),
        native.AggregateMeasure("var_pop", "value", "variance", filter_column="keep"),
        native.AggregateMeasure("var_pop", "value", "other_variance", filter_column="other"),
        native.AggregateMeasure("median", "value", "median", filter_column="keep"),
        native.AggregateMeasure("median", "value", "other_median", filter_column="other"),
        native.AggregateMeasure("list", "value", "items", filter_column="keep", order_by=[("local_order", True, "last")]),
        native.AggregateMeasure("string_agg", "text", "joined", separator="|", filter_column="keep", order_by=[("local_order", True, "last")])]
    relation = native.Relation.scan(str(path)).aggregate(["fund"], typed_measures).sort([("fund", False, None)])
    agg = (
        "COUNT(*) FILTER (WHERE keep) AS n,SUM(DISTINCT value) FILTER (WHERE keep) AS total,"
        "VAR_POP(value) FILTER (WHERE keep) AS variance,VAR_POP(value) FILTER (WHERE other) AS other_variance,"
        "MEDIAN(value) FILTER (WHERE keep) AS median,MEDIAN(value) FILTER (WHERE other) AS other_median,"
        "LIST(value ORDER BY local_order DESC NULLS LAST) FILTER (WHERE keep) AS items,"
        "STRING_AGG(text, '|' ORDER BY local_order DESC NULLS LAST) FILTER (WHERE keep) AS joined"
    )
    sql = f"SELECT fund,{agg} FROM '{path}' GROUP BY fund ORDER BY fund"
    expected_rows = [{"fund": fund, **_answer([row for row in rows if row["fund"] == fund])}
                     for fund in ("A", "B", "C", "D")]
    expected_schema = pa.schema([pa.field("fund", pa.string(), nullable=False),
        pa.field("n", pa.uint64(), nullable=False), pa.field("total", pa.float64()),
        pa.field("variance", pa.float64()), pa.field("other_variance", pa.float64()),
        pa.field("median", pa.float64()), pa.field("other_median", pa.float64()),
        pa.field("items", pa.list_(pa.field("item", pa.uint64(), nullable=True))),
        pa.field("joined", pa.string())])
    expected_table = pa.Table.from_pylist(expected_rows, schema=expected_schema)
    expected = set(table.column_names) - {"id", "unused"}
    for actual in test.all_surfaces(
        frame, relation, sql, file_binding=binding,
        report_check=lambda get: assert_source_fields(test, get, ext, table, expected),
    ):
        _check_table(test, actual, expected_table)


def _check_windows(test, path, ext, client, rows, table, binding):
    import shardloom as sl
    from shardloom import functions as f

    native, pa = test.native, test.pa
    spec = sl.Window.partition_by("fund").order_by("id").rows_between(-1, 1)
    window_frame = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
        native.Expression.literal(1))), ("following", native.FrameOffset.number(
        native.Expression.literal(1))))
    window_exprs = [
        f.count().filter(f.col("keep")).over(spec).alias("n"),
        f.sum("value", distinct=True).filter(f.col("keep")).over(spec).alias("total"),
        f.var_pop("value").filter(f.col("keep")).over(spec).alias("variance"),
        f.var_pop("value").filter(f.col("other")).over(spec).alias("other_variance"),
        f.median("value").filter(f.col("keep")).over(spec).alias("median"),
        f.median("value").filter(f.col("other")).over(spec).alias("other_median"),
        f.list("value", order_by=[("local_order", True, "last")]).filter(f.col("keep")).over(spec).alias("items"),
        f.string_agg("text", "|", order_by=[("local_order", True, "last")]).filter(f.col("keep")).over(spec).alias("joined"),
    ]
    typed_windows = [
        native.WindowExpression("count_all", "n", filter_column="keep", partition_by=["fund"],
            order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("sum_distinct", "total", source_column="value", filter_column="keep",
            partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("var_pop", "variance", source_column="value", filter_column="keep",
            partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("var_pop", "other_variance", source_column="value", filter_column="other",
            partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("median", "median", source_column="value", filter_column="keep",
            partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("median", "other_median", source_column="value", filter_column="other",
            partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("list", "items", source_column="value", filter_column="keep",
            aggregate_order_by=[("local_order", True, "last")], partition_by=["fund"],
            order_by=[("id", False, None)], frame=window_frame),
        native.WindowExpression("string_agg", "joined", source_column="text", separator="|",
            filter_column="keep", aggregate_order_by=[("local_order", True, "last")],
            partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
    ]
    window_relation = native.Relation.scan(str(path)).window(["id", "fund"], typed_windows).sort([("id", False, None)])
    over = " OVER (PARTITION BY fund ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"
    window_sql = (f"SELECT id,fund,COUNT(*) FILTER (WHERE keep){over} AS n,"
        f"SUM(DISTINCT value) FILTER (WHERE keep){over} AS total,"
        f"VAR_POP(value) FILTER (WHERE keep){over} AS variance,"
        f"VAR_POP(value) FILTER (WHERE other){over} AS other_variance,"
        f"MEDIAN(value) FILTER (WHERE keep){over} AS median,"
        f"MEDIAN(value) FILTER (WHERE other){over} AS other_median,"
        f"LIST(value ORDER BY local_order DESC NULLS LAST) FILTER (WHERE keep){over} AS items,"
        f"STRING_AGG(text, '|' ORDER BY local_order DESC NULLS LAST) FILTER (WHERE keep){over} AS joined "
        f"FROM '{path}' ORDER BY id")
    window_frame_api = public_source(path, ext, client).select("id", "fund", *window_exprs).sort("id")
    window_schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
        pa.field("fund", pa.string(), nullable=False), pa.field("n", pa.uint64(), nullable=False),
        pa.field("total", pa.float64()), pa.field("variance", pa.float64()),
        pa.field("other_variance", pa.float64()), pa.field("median", pa.float64()),
        pa.field("other_median", pa.float64()),
        pa.field("items", pa.list_(pa.field("item", pa.uint64(), nullable=True))),
        pa.field("joined", pa.string())])
    expected_window = []
    for row in rows:
        selected = [r for r in rows if r["fund"] == row["fund"] and abs(r["id"] - row["id"]) <= 1]
        expected_window.append({"id": row["id"], "fund": row["fund"], **_answer(selected)})
    expected_window_table = pa.Table.from_pylist(expected_window, schema=window_schema)
    expected = set(table.column_names) - {"unused"}
    for actual in test.all_surfaces(
        window_frame_api, window_relation, window_sql, file_binding=binding,
        report_check=lambda get: assert_source_fields(test, get, ext, table, expected),
    ):
        _check_table(test, actual, expected_window_table)


def _check_empty(test, path, ext, client, binding):
    import shardloom as sl
    from shardloom import functions as f

    native = test.native
    empty_frame = public_source(path, ext, client).filter(sl.col("id") < 0).agg(
        n=f.count().filter(f.col("keep")),
        items=f.list("value").filter(f.col("keep")))
    empty_relation = native.Relation.scan(str(path)).filter(
        native.Expression.column("id") < native.Expression.literal(0)).aggregate([], [
            native.AggregateMeasure("count", None, "n", filter_column="keep"),
            native.AggregateMeasure("list", "value", "items", filter_column="keep")])
    empty_sql = f"SELECT COUNT(*) FILTER (WHERE keep) AS n,LIST(value) FILTER (WHERE keep) AS items FROM '{path}' WHERE id < 0"
    for actual in test.all_surfaces(empty_frame, empty_relation, empty_sql, file_binding=binding):
        test.assertEqual(actual.column_names, ["n", "items"])
        test.assertEqual(actual.to_pylist(), [{"n": 0, "items": None}])


def check_aggregate_filters(test):
    import shardloom as sl

    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with test.assertRaises(ValueError):
        test.native.WindowExpression("row_number", "bad", filter_column="keep")

    rows, table = _input(test.pa)
    with tempfile.TemporaryDirectory(prefix="shardloom-aggregate-filters-") as directory:
        for ext in ("vortex", "parquet", "arrow"):
            with test.subTest(format=ext):
                path = Path(directory) / f"input.{ext}"
                write_fixture(test, path, table, ext, row_group_size=1)
                binding = (path, "arrow-ipc" if ext == "arrow" else ext)
                _check_groups(test, path, ext, client, rows, table, binding)
                _check_windows(test, path, ext, client, rows, table, binding)
                _check_empty(test, path, ext, client, binding)
