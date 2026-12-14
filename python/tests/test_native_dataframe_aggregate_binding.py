# SPDX-License-Identifier: Apache-2.0
"""The DataFrame reduction edge and its shared native binding scope."""

from dataclasses import replace
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class DataFrameAggregateBindingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import shardloom as sl
        from shardloom import functions
        cls.sl, cls.f = sl, functions

    def setUp(self):
        process = patch("subprocess.Popen", side_effect=AssertionError("external execution"))
        process.start()
        self.addCleanup(process.stop)
        self.ctx = self.sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1)
        self.addCleanup(self.ctx.close)

    def test_one_chain_retains_typed_keys_measures_and_source_owner(self):
        from shardloom import _native_backend, _relational_sql

        f = self.f
        source = self.ctx.from_rows([
            {"g": 1, "v": 3}, {"g": 2, "v": None},
            {"g": 1, "v": 3}, {"g": 1, "v": 7}, {"g": 3, "v": 0},
        ])
        calls = []
        checked = _native_backend._checked_native_call

        def record(function, *args, **kwargs):
            if getattr(function, "__name__", "") in {"plan", "sql"}:
                calls.append((function.__name__, len(kwargs.get("inputs", []))))
            return checked(function, *args, **kwargs)

        grouped = (source.filter(f.col("g") < 3).group_by([f.col("g")]).aggregate(
            [f.sum("v").alias("total"), f.count("*").alias("rows")],
            valid=f.count("v"), unique=f.count_distinct("v"), distinct_total=f.sum_distinct("v"))
            .with_column("plus", f.col("rows").cast("int64") + 1).sort("g"))
        with (
            patch.object(_relational_sql, "_render_group", side_effect=AssertionError("typed SQL")),
            patch.object(_native_backend, "_checked_native_call", record),
        ):
            names = ("g", "total", "rows", "valid", "unique", "distinct_total", "plus")
            self.assertEqual(tuple(name for name, _ in grouped.schema()), names)
            for _ in range(2):
                result = grouped.collect(check=True)
                self.assertFalse(result.envelope.fallback.attempted)
                self.assertEqual(result.envelope.field("external_engine_invoked"), "false")
                self.assertEqual(result.to_rows(), (
                    dict(zip(names, (1, 13.0, 3, 3, 2, 10.0, 4))),
                    dict(zip(names, (2, None, 1, 0, 0, None, 2))),
                ))
            self.assertEqual(calls, [("plan", 1)])
            self.assertEqual(source.group_by("g").count().sort("g").collect().to_rows(), (
                {"g": 1, "rows": 3}, {"g": 2, "rows": 1}, {"g": 3, "rows": 1},
            ))
            self.assertEqual(source.count().to_rows(), ({"count": 5},))
            self.assertEqual(source.limit(0).aggregate(f.sum("v").alias("s"),
                f.count().alias("n")).collect().to_rows(), ({"s": None, "n": 0},))
            self.assertEqual(source.agg(lo=f.min("v"), hi=f.max("v"), avg=f.mean("v"))
                             .collect().to_rows(), ({"lo": 0, "hi": 7, "avg": 3.25},))
        self.assertIn("SUM(v) AS total", grouped.statement)
        self.assertIn("COUNT(*) AS rows", grouped.statement)

    def test_filter_secondary_argument_local_order_and_group_keys_resolve_after_join(self):
        from shardloom import _relational_sql

        f = self.f
        left = self.ctx.from_rows([
            {"id": 1, "g": "a", "v": 2}, {"id": 2, "g": "a", "v": 4},
            {"id": 3, "g": "b", "v": 7},
        ])
        right = self.ctx.from_rows([
            {"id": 1, "score": 20, "keep": False}, {"id": 2, "score": 10, "keep": True},
            {"id": 3, "score": 30, "keep": True},
        ])
        joined = left.join(right, on="id")
        with patch.object(_relational_sql, "_render_group", wraps=_relational_sql._render_group) as render:
            result = (joined.group_by("g").agg(
                total=f.sum("v").filter(f.col("keep")), picked=f.arg_min("v", "score"),
                first=f.first("v", order_by=[("score", False, "last")]),
                covariance=f.covar_pop("v", "score"),
            ).sort("g").collect(check=True))
            self.assertEqual(result.to_rows(), (
                {"g": "a", "total": 4.0, "picked": 4, "first": 4, "covariance": -5.0},
                {"g": "b", "total": 7.0, "picked": 7, "first": 7, "covariance": 0.0},
            ))
            for operation in (joined.group_by("id").count(), joined.agg(n=f.count("id")),
                              joined.agg(chosen=f.arg_max("v", "id")),
                              joined.agg(chosen=f.last("v", order_by=["id"])),
                              joined.agg(n=f.count().filter(f.col("id")))):
                with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'column "id" is ambiguous'):
                    operation.collect()
            for call in render.call_args_list:
                self.assertEqual([op.kind for op in call.args[1]], ["join"])

    def test_implicit_join_names_cross_sql_and_typed_edges_but_dotted_aliases_stay_exact(self):
        f = self.f
        orders = self.ctx.from_rows([{"id": 1, "region": 3, "qty": 2}, {"id": 2, "region": 3, "qty": 7}])
        products = self.ctx.from_rows([{"id": 1, "price": 8}, {"id": 2, "price": 5}])
        joined = orders.join(products, on="id")
        for parent in (
            joined, joined.filter(f.col("qty") > 1).sort("price").limit(2),
            joined.distinct(), joined.drop_duplicates("qty").tail(2),
            self.ctx.sql("SELECT * FROM j", relations={"j": joined}),
        ):
            for frame in (
                parent.group_by("region").agg(total=f.sum("qty")),
                parent.group_by("region").agg(total="SUM(qty)"),
                self.ctx.sql("SELECT j.region AS region,SUM(j.qty) AS total FROM j GROUP BY j.region",
                             relations={"j": parent}),
            ):
                with self.subTest(summary=frame.operation_summary):
                    self.assertEqual(frame.collect().to_rows(), ({"region": 3, "total": 9.0},))
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'column "id" is ambiguous'):
                parent.group_by("id").agg(total="SUM(qty)").collect()
        melted = joined.melt(id_vars=["region"], value_vars=["qty"], value_name="units")
        for total in (f.sum("units"), "SUM(units)"):
            grouped = melted.group_by("region").agg(total=total)
            self.assertEqual(grouped.collect().to_rows(), ({"region": 3, "total": 9.0},))
        for cte in (
            "WITH z AS MATERIALIZED (SELECT * FROM j)",
            "WITH RECURSIVE z AS (SELECT * FROM j UNION ALL SELECT * FROM z WHERE qty < 0)",
        ):
            result = self.ctx.sql(cte + " SELECT region, SUM(qty) AS total FROM z GROUP BY region",
                                  relations={"j": joined})
            self.assertEqual(result.collect().to_rows(), ({"region": 3, "total": 9.0},))
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'column "id" is ambiguous'):
            joined.drop_duplicates("id").count()
        hidden = self.ctx.sql('SELECT qty AS "f.qty" FROM orders', relations={"orders": orders})
        self.assertEqual([name for name, _ in hidden.schema()], ["f.qty"])
        for frame in (
            hidden.select("qty"), hidden.agg(total=f.sum("qty")), hidden.agg(total="SUM(qty)"),
            hidden.limit(1).filter(f.col("qty") > 0), hidden.sort("qty"),
            hidden.distinct().agg(total=f.sum("qty")), hidden.drop_duplicates("qty"),
        ):
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'column "qty" is not present'):
                frame.collect()
        self.assertEqual(self.ctx.sql('SELECT SUM("f.qty") AS n FROM hidden', relations={"hidden": hidden})
                         .collect().to_rows(), ({"n": 9.0},))
        exact = self.ctx.sql('SELECT qty AS "f.qty",region AS qty FROM orders', relations={"orders": orders})
        self.assertEqual(exact.agg(total=f.sum("qty")).collect().to_rows(), ({"total": 6.0},))

    def test_declared_order_quantile_and_filters_preserve_nulls_and_captured_arguments(self):
        f = self.f
        source = self.ctx.from_rows([
            {"v": 4, "s": "x", "keep": True}, {"v": 2, "s": None, "keep": False},
            {"v": 6, "s": "y", "keep": None},
        ])
        ordering = [("v", True, "last")]
        frame = source.agg(
            joined=f.string_agg("s", "a'b", order_by=ordering),
            values=f.array_agg("v", order_by=ordering),
            n=f.count().filter(f.col("keep")), middle=f.median("v"),
            q=f.quantile_cont("v", 0.25), end=f.quantile_disc("v", 1),
            deviation=f.std("v"), variance=f.var_samp("v"),
        )
        ordering.clear()
        with patch("shardloom._relational_sql._render_group", side_effect=AssertionError("typed SQL")):
            self.assertEqual(frame.collect().to_rows(), ({
                "joined": "ya'bx", "values": [6, 4, 2], "n": 1, "middle": 4.0,
                "q": 3.0, "end": 6, "deviation": 2.0, "variance": 4.0,
            },))

    def test_aggregate_uses_resolved_pivot_fields_across_actions(self):
        source = self.ctx.from_rows([
            {"entity": 1, "side": "a", "value": 5}, {"entity": 1, "side": "b", "value": 3},
            {"entity": 2, "side": "a", "value": 7},
        ])
        pivot = source.pivot_table(index="entity", columns="side", values="value", aggfunc="sum")
        reduced = pivot.agg(a=self.f.sum("pivot_a"), b=self.f.count("pivot_b"))
        for _ in range(2):
            self.assertEqual(reduced.collect().to_rows(), ({"a": 12.0, "b": 1},))
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "column 'side' is absent from the bound input"):
            pivot.agg(n=self.f.count("side")).collect()

    def test_inspection_refusal_and_retry_preserve_stream_ownership(self):
        f = self.f
        opened = []

        def produce():
            opened.append(True)
            yield [{"n": 2}, {"n": None}]
            yield [{"n": 5}]

        source = self.ctx.from_batches(produce, schema={"n": "int64"}, streaming=True)
        frame = source.agg(n=f.count(), total=f.sum("n"))
        with patch("shardloom._relational_sql._render_group", side_effect=AssertionError("typed SQL")):
            self.assertEqual(frame.explain(check=True).field("source_count"), "1")
            self.assertEqual([name for name, _ in frame.schema()], ["n", "total"])
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "memory reservation denied"):
                frame.collect(memory_bytes=1024)
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'column "N" is not present'):
                source.agg(wrong=f.sum("N")).collect()
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'duplicate projected column name "n"'):
                source.group_by("n").agg(n=f.max("n")).collect()
            self.assertEqual(opened, [])
            self.assertEqual(frame.collect().to_rows(), ({"n": 3, "total": 7.0},))
            self.assertEqual(opened, [True])

    def test_untyped_or_scoped_reductions_bind_the_whole_stage_once(self):
        from shardloom import _relational_sql

        f = self.f
        source = self.ctx.from_rows([{"v": 2, "g": 1, "null": 7}, {"v": 3, "g": 1, "null": 9}])
        class CustomSeparator(str):
            __hash__ = None

        total = f.sum("v").alias("total")
        frame = source.agg(total)
        strings = self.ctx.from_rows([{"s": "x"}, {"s": "y"}])
        changed = replace(frame.operations[-1], values=("MAX(v) AS total",))
        for frame, wanted, kinds in [
            (source.agg(total, "COUNT(*) AS rows"), {"total": 5.0, "rows": 2}, ["aggregate"]),
            (source.agg(a=f.sum("v"), b=f.sum("v")), {"a": 5.0, "b": 5.0}, ["aggregate"]),
            (source.agg(n=f.count("null")), {"n": 0}, ["aggregate"]),
            (strings.agg(words=f.string_agg("s", CustomSeparator("-"))), {"words": "x-y"}, ["aggregate"]),
            (source.agg(n=f.count().filter(f.col("v") > 2)), {"n": 1}, ["aggregate"]),
            (source.agg(n=f.count(f.lit(None))), {"n": 0}, ["aggregate"]),
            (source.agg(total=f.sum(f.col("v") + 1)), {"total": 7.0}, ["aggregate"]),
            (source.agg(replace(total, sql="MIN(v) AS total")), {"total": 2}, ["aggregate"]),
            (replace(frame, operations=(changed,)), {"total": 3}, ["aggregate"]),
            (source.group_by("g").agg(total).having("total > 1"), {"g": 1, "total": 5.0},
             ["group_by", "aggregate", "having"]),
        ]:
            with self.subTest(kinds=kinds, wanted=wanted), patch.object(
                _relational_sql, "_render_group", wraps=_relational_sql._render_group,
            ) as render:
                self.assertEqual(frame.collect().to_rows(), (wanted,))
                self.assertEqual(render.call_count, 1)
                self.assertEqual([op.kind for op in render.call_args.args[1]], kinds)
