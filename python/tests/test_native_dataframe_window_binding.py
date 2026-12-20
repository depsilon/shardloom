# SPDX-License-Identifier: Apache-2.0
"""Window declarations share the typed Rust binder and retain SQL semantics."""

from dataclasses import replace
import pickle
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class DataFrameWindowBindingTests(unittest.TestCase):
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
        self.ctx = self.sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(self.ctx.close)
        self.source = self.ctx.from_rows([
            {"id": 4, "grp": 1, "key": 5, "v": 2},
            {"id": 2, "grp": None, "key": None, "v": 8},
            {"id": 3, "grp": 1, "key": 5, "v": None},
            {"id": 1, "grp": 1, "key": 3, "v": 4},
            {"id": 5, "grp": None, "key": 3, "v": 1},
        ])

    def compare(self, source, *columns):
        from shardloom import _relational_sql

        reference = source.select(*map(str, columns))
        frame = source.select(*columns)
        self.assertEqual(frame.statement, reference.statement)
        self.assertEqual(frame.operation_summary, reference.operation_summary)
        expected = reference.collect()
        # Raw parent join clauses still require SQL. The projection under
        # test must add no SELECT to those existing declaration boundaries.
        with patch.object(_relational_sql, "_render_group", wraps=_relational_sql._render_group) as render:
            self.assertEqual(frame.schema(), expected.schema)
            result = frame.collect()
        self.assertEqual([[op.kind for op in call.args[1]] for call in render.call_args_list],
                         [["join"]] if any(op.kind == "join" for op in source.operations) else [])
        self.assertFalse(result.envelope.fallback.attempted)
        self.assertEqual(result.envelope.field("external_engine_invoked"), "false")
        self.assertEqual(result.to_rows(), expected.to_rows())
        self.assertEqual(result.schema, expected.schema)
        return frame

    def test_rank_offset_and_framed_calls_use_one_declaration_and_keep_output_order(self):
        from shardloom import _native_backend, _relational_sql

        f = self.f
        spec = self.sl.Window.partition_by(f.col("grp")).order_by("key", "id", descending=True, nulls="last")
        running = f.sum("v").over(spec.rows_between(-2, 0))
        columns = (
            f.row_number().over(spec).alias("pos"), "id", running.alias("total"),
            f.lag("v", 2).over(spec).alias("previous"), running.alias("again"),
            f.lead(f.col("v")).over(spec).alias("following"),
        )
        frame = self.source.select(columns).sort("id").limit(4)
        expected = self.source.select(*map(str, columns)).sort("id").limit(4).collect()
        self.assertEqual(len(frame.operations[0]._declaration.windows), 4)
        self.assertIn("ROWS BETWEEN 2 PRECEDING AND CURRENT ROW", frame.statement)
        backend = self.ctx.client._native_backend_for()
        backend.declaration(self.source)
        calls = []
        checked = _native_backend._checked_native_call

        def record(function, *args, **kwargs):
            if getattr(function, "__name__", "") in {"plan", "sql"}:
                calls.append((function.__name__, len(kwargs.get("inputs", []))))
            return checked(function, *args, **kwargs)

        with (
            patch.object(_relational_sql, "_render_group", side_effect=AssertionError("typed SQL")),
            patch.object(_native_backend, "_checked_native_call", record),
        ):
            first = backend.declaration(frame)
            self.assertIs(backend.declaration(frame), first)
            for _ in range(2):
                result = frame.collect()
                self.assertEqual(result.to_rows(), expected.to_rows())
                self.assertEqual(result.schema, expected.schema)
        self.assertEqual(calls, [("plan", 1)])

    def test_null_keys_ties_replaced_clauses_and_both_row_endpoints_match_sql(self):
        f = self.f
        for descending, nulls in ((True, "first"), (False, "last")):
            spec = (self.sl.Window.order_by("bad").partition_by("missing")
                    .order_by("key", descending=descending, nulls=nulls).partition_by("grp"))
            peers = (f.rank().over(spec).alias("r"), f.dense_rank().over(spec).alias("d"),
                     f.avg("v").over(spec).alias("mean"))
            self.compare(self.source, *peers)
            ordered = spec.order_by("key", "id", descending=descending, nulls=nulls)
            for start, end in ((-1, 0), (0, 2), (None, -1), (1, None), (None, None)):
                with self.subTest(start=start, end=end, descending=descending):
                    rows = ordered.rows_between(start, end)
                    self.compare(
                        self.source, f.col("id"), f.min("v").over(rows).alias("lo"),
                        f.max("v").over(rows).alias("hi"), f.count().over(rows).alias("n"),
                        f.count("v").over(rows).alias("non_null"),
                    )
        spec = self.sl.Window.rows_between(-1, 0).order_by("id")
        window = pickle.loads(pickle.dumps(f.sum("v").over(spec))).alias("v")
        self.compare(self.source, "id", window)
        self.compare(self.source.limit(0), "id", window)

    def test_pass_through_keys_and_arguments_resolve_against_the_join_once(self):
        f = self.f
        other = self.ctx.from_rows([{"id": i, "weight": 10 - i} for i in range(1, 6)])
        joined = self.source.join(other, on="id")
        spec = self.sl.Window.partition_by("grp").order_by("weight")
        expr = f.lag("v").over(spec).alias("prior")
        for source in (joined, joined.sort("weight").limit(4),
                       self.ctx.sql("SELECT * FROM joined", relations={"joined": joined})):
            self.compare(source, "weight", expr)
            for fields in (
                ("id", expr),
                ("weight", f.sum("id").over(spec).alias("total")),
                ("weight", f.sum("v").over(spec.partition_by("id")).alias("total")),
                ("weight", f.sum("v").over(spec.order_by("id")).alias("total")),
            ):
                with self.assertRaisesRegex(self.sl.ShardLoomCommandError, 'column "id" is ambiguous'):
                    source.select(*fields).collect()

    def test_outer_projection_cannot_hide_invalid_inputs_or_duplicate_aliases(self):
        f = self.f
        spec = self.sl.Window.partition_by("grp").order_by("id")
        for specifier, name, expected in (
            (spec, "v", "absent"),
            (spec.partition_by("p").order_by("o"), "bad", "p"),
            (spec.order_by("o"), "bad", "o"),
            (spec, "bad", "bad"),
        ):
            expr = f.lag(name).over(specifier).alias("result")
            for value in (expr, str(expr)):
                with self.assertRaisesRegex(self.sl.ShardLoomCommandError, f'column "{expected}"'):
                    self.source.select("absent", value).select("result").collect()
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "duplicate projected column name"):
            self.source.select("id", f.row_number().over(spec).alias("id")).collect()

    def test_raw_or_replaced_sql_never_reuses_factory_operands(self):
        from shardloom import _relational_sql
        from shardloom.query import WindowExpression

        f = self.f
        spec = self.sl.Window.order_by("id")
        lag = f.lag("v").over(spec).alias("previous")
        lead = f.lead("v").over(spec).alias("following")
        for expr in (
            replace(lag, sql=str(lead)), WindowExpression(str(lead)),
            replace(f.lag("v"), sql="LEAD(v,1)").over(spec).alias("following"),
            f.lead("v").over(replace(spec, _order=("id DESC",))).alias("following"),
        ):
            frame = self.source.select("id", expr)
            self.assertFalse(frame.operations[0]._declaration)
            with patch.object(_relational_sql, "_render_group", wraps=_relational_sql._render_group) as render:
                rows = frame.collect().to_rows()
                render.assert_called_once()
            self.assertEqual(rows, self.source.select("id", str(expr)).collect().to_rows())
        for values in (
            ("*", lag), ("v + 1 AS y", lag), (f.col("v").alias("y"), lag),
            ("id", lag.alias("other")), ("id", f.lag("t.v").over(spec).alias("v")),
            ("id", f.sum("v").over(spec.range_between(-1, 0)).alias("s")),
            ("id", f.sum("v").over(spec.rows_between(-1, 0).exclude("ties")).alias("s")),
            ("id", f.sum_distinct("v").over(spec).alias("s")),
            ("id", f.rank().over(spec.order_by("not")).alias("r")),
        ):
            self.assertFalse(self.source.select(*values).operations[0]._declaration)
