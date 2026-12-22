# SPDX-License-Identifier: Apache-2.0
"""Complete local analytical workflows with independently specified results."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

if __package__:
    from .test_native_binding import _load_native
    from .test_native_recursive_composition_binding import describe
else:
    from test_native_binding import _load_native
    from test_native_recursive_composition_binding import describe


class NativeAnalyticalWorkflowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import pyarrow as pa
        import shardloom as sl
        cls.pa, cls.sl = pa, sl

    def setUp(self):
        process = patch("subprocess.Popen", side_effect=AssertionError("external execution"))
        process.start()
        self.addCleanup(process.stop)
        directory = tempfile.TemporaryDirectory(prefix="shardloom-analytical-workflows-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.inputs = []
        self.context = self.sl.context(transport="native", memory_bytes=128 << 20,
                                       max_parallelism=1)
        self.addCleanup(self.context.close)

    def source(self, table, name):
        import pyarrow.parquet as parquet
        path = self.root / (name + ".parquet")
        parquet.write_table(table, path, row_group_size=2)
        self.inputs.append(path)
        return self.context.read_parquet(path), path

    def equal(self, actual, expected):
        self.assertTrue(actual.schema.equals(expected.schema, check_metadata=True),
                        (actual.schema, expected.schema))
        self.assertEqual(describe(actual), describe(expected))

    def complete(self, cases, *, expected_fields=None):
        """Collect, stream, persist and independently read every declared result."""
        outputs, retained = [], []
        for name, frame, expected in cases:
            with self.subTest(workflow=name):
                result = frame.collect(check=True)
                self.assertEqual(result.envelope.field("fallback_attempted"), "false")
                self.assertEqual(result.envelope.field("external_engine_invoked"), "false")
                for key, value in (expected_fields or {}).items():
                    self.assertEqual(result.envelope.field(key), value, key)
                self.equal(result.to_arrow(), expected)
                retained.append((result, expected))
                batches = []
                with frame.iter_batches(batch_rows=2) as stream:
                    for batch in stream:
                        table = batch.to_arrow()
                        self.assertLessEqual(table.num_rows, 2)
                        self.assertTrue(table.schema.equals(expected.schema, check_metadata=True),
                                        (table.schema, expected.schema))
                        batches.extend(table.to_batches())
                self.equal(self.pa.Table.from_batches(batches, schema=expected.schema), expected)
                native_path, arrow_path = self.root / (name + ".vortex"), self.root / (name + ".arrow")
                for method, path in (("write_vortex", native_path), ("write_arrow_ipc", arrow_path)):
                    report = getattr(frame, method)(path, check=True)
                    self.assertEqual(report.output_commit_status, "committed")
                    self.assertEqual(report.envelope.field("fallback_attempted"), "false")
                    self.assertEqual(report.envelope.field("external_engine_invoked"), "false")
                outputs.append((native_path, arrow_path, expected))
        self.context.close()
        for path in self.inputs:
            path.unlink()
        for result, expected in retained:
            self.equal(result.to_arrow(), expected)
        with self.sl.context(transport="native", memory_bytes=128 << 20,
                             max_parallelism=1) as reader:
            for native_path, arrow_path, expected in outputs:
                self.equal(reader.read_vortex(native_path).collect(check=True).to_arrow(), expected)
                with self.pa.ipc.open_file(arrow_path) as independent:
                    self.equal(independent.read_all(), expected)

    def test_native_actions_do_not_serialize_a_bound_frame_for_the_cli(self):
        ctx = self.context
        ctx.register("items", ctx.from_rows([{"id": 1}, {"id": 2}]))
        frame = ctx.sql("SELECT id FROM items WHERE id > :floor", parameters={"floor": 1}).limit(1)
        expected = ({"id": 2},)
        single = self.root / "one.vortex"
        native, compat = self.root / "many.vortex", self.root / "many.arrow"
        with (
            patch.object(type(frame), "_relation_statement", side_effect=AssertionError("extra SQL")),
            patch.object(type(frame), "_declared_input_kwargs", side_effect=AssertionError("CLI inputs")),
        ):
            self.assertEqual(frame.explain(check=True).field("source_count"), "1")
            self.assertEqual(frame.route(check=True).envelope.field("source_count"), "1")
            self.assertEqual(frame.collect().to_rows(), expected)
            self.assertEqual(frame.count().to_rows(), ({"count": 1},))
            self.assertEqual(frame.run().envelope.field("output_row_count"), "1")
            with frame.iter_batches(batch_rows=1) as batches:
                self.assertEqual([batch.to_arrow().to_pylist() for batch in batches], [list(expected)])
            frame.write_vortex(single, check=True)
            frame.fanout({"vortex": native, "arrow_ipc": compat}, check=True)
        for output in (single, native):
            self.assertEqual(ctx.read_vortex(output).collect().to_rows(), expected)
        with self.pa.ipc.open_file(compat) as independent:
            self.assertEqual(independent.read_all().to_pylist(), list(expected))

    def test_derived_limits_and_computed_aliases_preserve_input_order(self):
        ctx = self.context
        rows = [{"id": i, "amount": i * 10, "tax": 1} for i in range(6)]
        source = ctx.from_rows(rows)
        for statement in (
            "SELECT id FROM items ORDER BY id LIMIT 3 OFFSET 1",
            "SELECT id FROM (SELECT id FROM items ORDER BY id LIMIT 3 OFFSET 1) AS bounded",
        ):
            bounded = ctx.sql(statement, relations={"items": source})
            self.assertEqual(bounded.limit(2).collect(check=True).to_rows(), ({"id": 1}, {"id": 2}))
            self.assertEqual(bounded.limit(8, offset=2).collect(check=True).to_rows(), ({"id": 3},))
        net = self.sl.col("amount") + self.sl.col("tax")
        chained = source.with_column("net", net).with_column("gross", self.sl.col("net") * 2)
        combined = source.with_column("gross", net * 2)
        for frame in (chained, combined):
            result = frame.filter("gross >= 40").select("id", "gross").sort("id")
            self.assertEqual(result.collect(check=True).to_rows(),
                             tuple({"id": i, "gross": (i * 10 + 1) * 2} for i in range(2, 6)))

    def test_native_composition_defers_sql_descriptions_until_explicitly_requested(self):
        from shardloom import _relational_sql
        from shardloom import functions as f

        ctx = self.context
        left = ctx.from_rows([{"id": 2, "amount": 23}, {"id": 1, "amount": 11}])
        right = ctx.from_rows([{"id": 1, "weight": 2}, {"id": 2, "weight": 4}])
        with (
            patch.object(type(left), "_relation_statement", side_effect=AssertionError("extra SQL")),
            patch.object(_relational_sql, "frame_stages", side_effect=AssertionError("extra stages")),
        ):
            changed = left.with_column("amount", self.sl.col("amount") + 1)
            labels = ctx.from_rows([{"value": "aλ"}]).with_column(
                "value", self.sl.col("value").replace("a", "b"))
            self.assertEqual(labels.collect(check=True).to_rows(), ({"value": "bλ"},))
            with patch.object(_relational_sql, "_render_group", side_effect=AssertionError("typed SQL")):
                chained = changed.with_column("total", self.sl.col("amount") * 2).sort("id")
                self.assertEqual(chained.collect(check=True).to_rows(), (
                    {"id": 1, "amount": 12, "total": 24}, {"id": 2, "amount": 24, "total": 48},
                ))
            active = right.filter("weight > 0")
            joined = left.join(active, on="id").select(
                "f.id AS id", "f.amount AS amount", "d.weight AS weight")
            result = joined.with_column("double_weight", self.sl.col("weight") * 2)
            grouped = result.group_by("double_weight").agg(total=f.sum("amount")).sort("double_weight")
            self.assertEqual(grouped.collect(check=True).to_rows(), (
                {"double_weight": 4, "total": 11.0}, {"double_weight": 8, "total": 23.0},
            ))
            self.assertEqual(left.agg(total=f.sum("amount")).collect(check=True).to_rows(),
                             ({"total": 34.0},))
            for relation in (left.merge(active, on="id"), left.join_asof(active, on="id")):
                ordered = relation.select("f.id AS id", "d.weight AS weight").window(
                    "ROW_NUMBER() OVER (ORDER BY id) AS seq").sort("id")
                self.assertEqual(ordered.collect(check=True).to_rows(), (
                    {"id": 1, "weight": 2, "seq": 1}, {"id": 2, "weight": 4, "seq": 2},
                ))
        self.assertIn("JOIN", joined.statement)

    def test_typed_file_filter_does_not_import_schema_construction_or_sql_rendering(self):
        from shardloom import functions as f

        source, _ = self.source(self.pa.table({"id": [3, 1, 2]}), "keys")
        seen = []
        original = __import__

        def record(name, globals=None, locals=None, fromlist=(), level=0):
            if level == 1 and (globals or {}).get("__package__") == "shardloom":
                seen.append(name)
            return original(name, globals, locals, fromlist, level)

        with patch("builtins.__import__", record):
            frame = source.filter(self.sl.col("id") > 1).select("id").sort("id")
            result = frame.collect()
            totals = frame.group_by("id").agg(n=f.count(), total=f.sum("id")).sort("id").collect()
            constant = self.context.sql("SELECT 8 AS id").collect()
            self.assertFalse(set(seen) & {"_catalog", "_native_request", "_batch_input", "_window_expressions"}, seen)
            parameter = self.context.sql("SELECT :n AS id", parameters={"n": 9}).collect()
            self.assertIn("_catalog", seen)
        self.assertEqual(result.to_rows(), ({"id": 2}, {"id": 3}))
        self.assertEqual(totals.to_rows(), (
            {"id": 2, "n": 1, "total": 2.0}, {"id": 3, "n": 1, "total": 3.0},
        ))
        self.assertEqual(constant.to_rows(), ({"id": 8},))
        self.assertEqual(parameter.to_rows(), ({"id": 9},))
        self.assertFalse(set(seen) & {"types", "_input_schema", "_relational_sql"}, seen)
        # Real SQL fragments still enter the same native binder.
        seen.clear()
        with patch("builtins.__import__", record):
            raw = source.select("id + 2 AS shifted").collect()
        self.assertIn("_relational_sql", seen)
        self.assertEqual(raw.to_rows(), ({"shifted": 5}, {"shifted": 3}, {"shifted": 4}))

    def test_plain_plans_keep_source_names_and_input_indices_inside_the_native_owner(self):
        ctx = self.context
        data, path = self.source(self.pa.table({"id": [2, 1, 3]}), "items")
        unused = ctx.read_parquet(self.root / "absent.parquet")

        def unexpected(_):
            raise AssertionError("ordinary declaration exported native plan metadata")

        with (
            patch.object(self.native.Plan, "source_references", property(unexpected)),
            patch.object(self.native.Plan, "bound_input_indices", property(unexpected)),
        ):
            relations = {"items": data, "inactive": unused}
            first = ctx.sql("SELECT id FROM items ORDER BY id", relations=relations)
            second = ctx.sql("SELECT id FROM items WHERE id > 1 ORDER BY id", relations=relations)
            result = first.filter(self.sl.col("id") > 1).collect()
            self.equal(result.to_arrow(), second.collect().to_arrow())
            self.assertEqual(result.to_rows(), ({"id": 2}, {"id": 3}))
        plan = ctx.client._native_backend_for().declaration(first)
        self.assertEqual(plan.source_references, [str(path)])
        self.assertEqual(plan.bound_input_indices, [0])

    def test_native_dag_binds_each_shared_source_once_and_retains_the_root(self):
        from shardloom import _connected

        ctx = self.context
        left = ctx.from_rows([{"id": 1}, {"id": 2}])
        right = ctx.from_rows([{"id": 2}, {"id": 3}])
        child = right.filter("id > 1")
        first = left.join(child, on="id").select("f.id AS id")
        second = first.join(child, on="id").select("f.id AS id")
        visits = []
        relation_counts = []
        inputs = _connected._input_arguments
        declared = type(left)._declared_sources

        def arguments(*args, **kwargs):
            bound = inputs(*args, **kwargs)
            if bound["relations"]:
                relation_counts.append(len(bound["relations"]))
            return bound

        def visit(frame):
            visits.append(id(frame))
            return declared(frame)

        with (
            patch.object(_connected, "_source_plan", wraps=_connected._source_plan) as bind,
            patch.object(type(left), "_declared_sources", visit),
            patch.object(_connected, "_input_arguments", arguments),
        ):
            expected = ({"id": 2},)
            self.assertEqual(second.collect(check=True).to_rows(), expected)
            self.assertCountEqual(visits, [id(second), id(child)])
            # Two join stages bind exactly one left and one right relation.
            self.assertEqual(relation_counts.count(2), 2)
            self.assertLessEqual(max(relation_counts), 2)
            visits.clear()
            self.assertEqual(second.collect(check=True).to_rows(), expected)
            self.assertEqual(visits, [])
            self.assertEqual(left.collect(check=True).to_rows(), ({"id": 1}, {"id": 2}))
            self.assertEqual(first.collect(check=True).to_rows(), expected)
            self.assertEqual(bind.call_count, 2)

    def test_named_windows_sets_and_ctes_preserve_scope_across_catalog_changes(self):
        ctx = self.context
        _, path = self.source(self.pa.table({"id": [2, 1, 3]}), "orders")
        ctx.register("orders", ctx.read_parquet(path))
        ctx.register("recent", ctx.read_parquet(self.root / "shadowed.parquet"))
        template = (
            "WITH recent AS MATERIALIZED (SELECT id FROM {source} WHERE id > :floor) "
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS pos FROM recent "
            "UNION ALL SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS pos FROM recent "
            "ORDER BY id, pos"
        )
        frames = [ctx.sql(template.format(source=source), parameters={"floor": 1})
                  for source in ("OrDeRs", f"'{path}'")]
        for frame in frames:
            self.assertEqual(frame.explain(check=True).field("source_count"), "1")
            self.assertEqual(frame.route(check=True).envelope.field("source_count"), "1")
        ctx.register("orders", ctx.from_rows([{"id": 9}]), replace=True)
        expected = ({"id": 2, "pos": 1},) * 2 + ({"id": 3, "pos": 2},) * 2
        for frame in frames:
            self.assertEqual(frame.collect(check=True).to_rows(), expected)
        fresh = ctx.sql(template.format(source="orders"), parameters={"floor": 1})
        self.assertEqual(fresh.collect(check=True).to_rows(), ({"id": 9, "pos": 1},) * 2)

    def test_bound_route_and_execution_keep_registered_orders_and_parameters(self):
        ctx = self.context
        ctx.register("orders", ctx.from_rows([{"id": 1, "n": 7}, {"id": 3, "n": 10}]))
        _, path = self.source(self.pa.table({"id": [1, 2, 3], "name": ["A", "B", "C"]}), "customers")
        query = ctx.sql(f"SELECT o.id AS id, c.name AS name FROM orders o JOIN '{path}' AS c "
                        "ON o.id = c.id WHERE o.n > :low ORDER BY id LIMIT 2", parameters={"low": 8})
        binding = query._native_plan.plan
        report = query.route(bounded=True, check=True)
        self.assertTrue(report.as_dict()["side_effect_free"])
        route = report.envelope
        self.assertEqual(route.field("route_scope"), "bound_action")
        self.assertEqual(route.field("source_count"), "2")
        self.assertEqual(route.field("physical_plan_status"), "pending")
        self.assertEqual(route.field("resource_admission_status"), "pending")
        self.assertEqual(route.field("runtime_execution"), "false")
        self.assertFalse(route.fallback.attempted)
        self.assertNotIn(str(path), str(route.raw))
        self.assertNotIn("orders", str(route.raw))
        self.assertIs(query._native_plan.plan, binding)
        for options in ({"bounded": False}, {"execution_policy": "direct"},
                        {"materialization_policy": "zero_decode"}, {"requested_output": "write_vortex"}):
            with self.subTest(options=options):
                blocked = query.route(**options).envelope
                self.assertTrue(blocked.is_error)
                with self.assertRaises(self.sl.ShardLoomCommandError) as error:
                    query.route(**options, check=True)
                self.assertEqual(error.exception.envelope.raw, blocked.raw)
        self.assertEqual(query.collect(check=True).to_rows(), ({"id": 3, "name": "C"},))
        self.assertEqual(query.route(check=True).envelope.raw, route.raw)
        memory = ctx.from_rows([{"id": 1}])
        self.assertTrue(memory.route(execution_policy="native_vortex").envelope.is_error)
        self.assertTrue(memory.run(execution_policy="native_vortex", check=False).envelope.is_error)
        target = self.root / "named.arrow"
        memory.route(requested_output="write-arrow-ipc", output_ref=target, check=True)
        memory.run(requested_output="write-arrow-ipc", output_ref=target, check=True)
        with self.pa.ipc.open_file(target) as reader:
            self.assertEqual(reader.read_all().to_pylist(), [{"id": 1}])

    def test_explain_uses_the_bound_declaration_without_reading_or_exposing_inputs(self):
        ctx = self.context
        absent = ctx.read_parquet(self.root / "private-file.parquet")
        selected = absent.filter("id > 12345").select("id")
        direct = selected.explain(check=True)
        target = self.root / "private-destination.vortex"
        route = selected.route(requested_output="write_vortex", output_ref=target, check=True).envelope
        self.assertFalse(target.exists())
        self.assertNotIn("private-", str(route.raw))
        self.assertIsNone(selected._native_plan.plan)
        self.assertEqual(direct.command, "explain")
        self.assertEqual(direct.field("explain_scope"), "native_declaration")
        self.assertEqual(direct.field("source_count"), "1")
        self.assertEqual(direct.field("repeated_source_count"), "0")
        self.assertEqual(direct.field("data_read"), "false")
        self.assertFalse(direct.fallback.attempted)
        self.assertNotIn("private-file", str(direct.raw))
        self.assertNotIn("12345", str(direct.raw))
        ctx.register("unused", absent)
        ctx.register("items", ctx.from_rows([{"id": 1}, {"id": 2}]))
        query = ctx.sql("SELECT l.id FROM items l JOIN items r ON l.id = r.id "
                        "WHERE l.id > :floor", parameters={"floor": 1})
        report = query.explain(check=True)
        self.assertEqual(report.field("bound_relation_count"), "1")
        self.assertEqual(report.field("source_count"), "1")
        self.assertEqual(report.field("repeated_source_count"), "1")
        self.assertEqual(report.field("runtime_execution"), "false")
        self.assertEqual(report.field("external_engine_invoked"), "false")
        self.assertEqual(query.collect().to_rows(), ({"id": 2},))
        self.assertEqual(query.explain().raw, report.raw)
        self.assertTrue(query.estimate().is_error)

    def test_explain_does_not_replace_a_childs_spill_specific_binding(self):
        left = self.context.from_rows([{"id": 1}])
        right = self.context.from_rows([{"id": 1}])
        query = left.join(right, on="id").select("f.id AS id")
        cached = right.client._native_backend_for().declaration(right, spill="disabled")
        self.assertEqual(query.explain(check=True).field("source_count"), "2")
        self.assertEqual(query.route(check=True).envelope.field("source_count"), "2")
        self.assertIs(right._native_plan.plan, cached)
        self.assertIsNone(left.source._native_plan.plan)
        self.assertIsNone(query._native_plan.plan)

    def test_explain_preserves_native_binding_diagnostics_and_check(self):
        invalid = self.context.read_parquet(self.root / "absent.parquet").filter("id > :missing")
        report = invalid.explain()
        self.assertTrue(report.is_error)
        self.assertEqual(report.command, "explain")
        self.assertIn("missing scalar parameter", report.human_text)
        with self.assertRaises(self.sl.ShardLoomCommandError) as failure:
            invalid.explain(check=True)
        self.assertEqual(failure.exception.envelope.raw, report.raw)

    def test_schema_and_collection_share_standalone_vortex_aggregate_names(self):
        path = self.root / "values.vortex"
        self.context.from_rows([{"value": 1}, {"value": 2}]).write_vortex(path, check=True)
        for expression, name in (("SUM(value)", "sum_value_0"), ("SUM(value) AS total", "total")):
            frame = self.context.sql(f"SELECT {expression} FROM '{path}'")
            self.assertEqual([column for column, _ in frame.schema()], [name])
            self.assertEqual(frame.select(name).collect().to_rows(), ({name: 3.0},))
            for _ in range(2):
                self.assertEqual(frame.collect().to_rows(), ({name: 3.0},))
        self.context.register("unused", self.context.from_rows([{"id": 7}]))
        same = self.context.sql(f"SELECT SUM(value) FROM '{path}'")
        self.assertEqual(same.explain(check=True).field("bound_relation_count"), "0")
        self.assertEqual(same.schema()[0][0], "sum_value_0")
        self.assertEqual(same.collect().to_rows(), ({"sum_value_0": 3.0},))
        source = self.context.read_vortex(path)
        from shardloom import functions as f
        for aggregate in (same, source.agg("SUM(value)"), source.agg(f.sum("value")),
                          source.select("SUM(value)")):
            for _ in range(9):
                aggregate = aggregate.select("sum_value_0")
            self.assertEqual(aggregate.collect().to_rows(), ({"sum_value_0": 3.0},))
        grouped = source.group_by("value").agg("SUM(value)").select("sum_value_1").sort("sum_value_1")
        self.assertEqual(grouped.collect().to_rows(), ({"sum_value_1": 1.0}, {"sum_value_1": 2.0}))
        filtered = source.filter("value > 1")
        for stages in range(10):
            with self.subTest(stages=stages):
                self.assertEqual(filtered.agg("SUM(value)").collect().to_rows(), ({"sum_value_0": 2.0},))
            filtered = filtered.select("value")
        derived = source.select("value + 1 AS delta").agg("SUM(delta)")
        self.assertEqual(derived.collect().to_rows(), ({"sum_delta": 5.0},))

    def test_insufficient_declaration_credit_precedes_batch_intake(self):
        opened = []

        def produce():
            opened.append(True)
            yield [{"id": 1}]

        with self.sl.context(transport="native", memory_bytes=64 << 10, max_parallelism=1) as ctx:
            frame = ctx.from_batches(produce, schema={"id": "int64"})
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "memory reservation denied"):
                frame.collect()
            self.assertEqual(opened, [])

    def test_integer_windows_across_parquet_vortex_join_and_delivery(self):
        from shardloom import functions as f
        ctx, pa = self.context, self.pa
        n = 1 << 53
        orders, _ = self.source(pa.table({
            "id": [1, 2, 3, 4, 5, 6, 7, 8], "customer": [7, 8, 7, 9, 7, 8, 6, 8],
            "amount": [n + 1, 17, -n, 23, None, 1, 2, 3],
            "unused": ["x" * 4096] * 8,
        }), "orders")
        dimension = self.root / "customers.vortex"
        ctx.from_rows([{"customer": 7, "active": 1}, {"customer": 8, "active": 0}]).write_vortex(
            dimension, check=True)
        self.inputs.append(dimension)
        customers = ctx.read_vortex(dimension)
        spec = self.sl.Window.order_by("id").rows_between(-1, 0)
        joined = orders.join(customers.filter("active = 1"), on="customer").select(
            "f.id AS id", "f.amount AS amount")
        frame = joined.select("id", f.sum("amount").over(spec).alias("total"),
                              f.avg("amount").over(spec).alias("mean")).sort("id")
        sql = ctx.sql(
            "SELECT o.id AS id, "
            "SUM(o.amount) OVER (ORDER BY o.id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total, "
            "AVG(o.amount) OVER (ORDER BY o.id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mean "
            "FROM orders o JOIN customers c ON o.customer=c.customer WHERE c.active=1 ORDER BY id",
            relations={"orders": orders, "customers": customers})
        expected = pa.table({"id": [1, 3, 5], "total": [float(n), 1.0, float(-n)],
                             "mean": [float(n), 0.5, float(-n)]})
        for query in (frame, sql):
            self.assertEqual(query.explain(check=True).field("source_count"), "2")
        # The last row group straddles key 7 but contains no match. The key
        # pass must still exclude its payload, including on the composed path.
        self.complete([("orders-frame", frame, expected), ("orders-sql", sql, expected)],
                      expected_fields={
                          "native_source_demand_prepared_input_bytes_written": "0",
                          "native_source_demand_available_columns": "4",
                          "native_source_demand_projected_columns": "3",
                          "native_input_parquet_key_filter_rows_decoded": "8",
                          "native_input_parquet_key_filter_rows_selected": "3",
                          "native_input_parquet_payload_rows_decoded": "3",
                          "native_input_parquet_payload_skipped_row_groups": "1",
                      })

    def test_per_fund_statistics_complete_nullable_workflow(self):
        from shardloom import functions as f
        pa = self.pa
        rows = [{"fund": fund, "amount": amount} for fund, amount in
                [("A", 1.0), ("A", 5.0), ("A", None), ("B", None),
                 ("C", 7.0), (None, -1.0), (None, 1.0)]]
        schema = pa.schema([pa.field("fund", pa.string()), pa.field("amount", pa.float64())])
        source, path = self.source(pa.Table.from_pylist(rows, schema=schema), "funds")
        frame = source.group_by("fund").agg(observed=f.count("amount"), mean=f.avg("amount"),
            variance=f.var_pop("amount"), deviation=f.stddev_pop("amount")).sort("fund", nulls="last")
        sql = self.context.sql("SELECT fund,COUNT(amount) AS observed,AVG(amount) AS mean,"
            "VAR_POP(amount) AS variance,STDDEV_POP(amount) AS deviation "
            f"FROM '{path}' GROUP BY fund ORDER BY fund NULLS LAST")
        expected = pa.Table.from_pylist([
            dict(fund="A", observed=2, mean=3.0, variance=4.0, deviation=2.0),
            dict(fund="B", observed=0, mean=None, variance=None, deviation=None),
            dict(fund="C", observed=1, mean=7.0, variance=0.0, deviation=0.0),
            dict(fund=None, observed=2, mean=0.0, variance=1.0, deviation=1.0),
        ], schema=pa.schema([pa.field("fund", pa.string()), pa.field("observed", pa.uint64(), nullable=False),
            *[pa.field(name, pa.float64()) for name in ("mean", "variance", "deviation")]]))
        self.complete([("fund-dataframe", frame, expected), ("fund-sql", sql, expected)])

    def test_entity_currency_asof_valuation_complete_workflow(self):
        pa = self.pa
        positions = [
            dict(id=1, entity="X", currency="USD", instant=15, quantity=2, payload=["one", None]),
            dict(id=2, entity="X", currency="EUR", instant=25, quantity=3, payload=[]),
            dict(id=3, entity="Y", currency="USD", instant=15, quantity=4, payload=None),
            dict(id=4, entity="X", currency="USD", instant=5, quantity=1, payload=["early"]),
            dict(id=5, entity=None, currency="USD", instant=15, quantity=5, payload=["null key"]),
            dict(id=6, entity="X", currency="USD", instant=None, quantity=1, payload=["null time"]),
        ]
        quotes = [
            dict(quote_id=101, entity="X", currency="USD", instant=10, price=1.5),
            dict(quote_id=102, entity="X", currency="USD", instant=10, price=2.0),
            dict(quote_id=103, entity="X", currency="EUR", instant=20, price=4.0),
            dict(quote_id=104, entity="Y", currency="USD", instant=20, price=9.0),
        ]
        keys = [pa.field("entity", pa.string()), pa.field("currency", pa.string(), nullable=False),
                pa.field("instant", pa.timestamp("ns", "UTC"))]
        left_schema = pa.schema([pa.field("id", pa.int64(), nullable=False), *keys,
            pa.field("quantity", pa.int64(), nullable=False), pa.field("payload", pa.list_(pa.string()))])
        right_schema = pa.schema([pa.field("quote_id", pa.int64(), nullable=False), *keys,
                                 pa.field("price", pa.float64(), nullable=False)])
        left, left_path = self.source(pa.Table.from_pylist(positions, schema=left_schema), "positions")
        right, right_path = self.source(pa.Table.from_pylist(quotes, schema=right_schema), "quotes")
        projection = ["f.id AS id", "f.quantity AS quantity", "d.quote_id AS quote_id",
                      "d.price AS price", "f.quantity * d.price AS valuation", "f.payload AS payload"]
        frame = left.join_asof(right, on="instant", by=["entity", "currency"], strategy="backward").select(
            *projection).sort("id")
        sql = self.context.sql("SELECT " + ",".join(projection) +
            f" FROM '{left_path}' AS f ASOF LEFT JOIN '{right_path}' AS d "
            "MATCH_CONDITION (f.instant >= d.instant) ON f.entity=d.entity AND f.currency=d.currency ORDER BY f.id")
        reference = []
        for position in positions:
            eligible = [(quote["instant"], index, quote) for index, quote in enumerate(quotes)
                        if position["entity"] is not None and position["instant"] is not None
                        and (quote["entity"], quote["currency"]) == (position["entity"], position["currency"])
                        and quote["instant"] <= position["instant"]]
            selected = max(eligible, key=lambda item: item[:2])[2] if eligible else {}
            price = selected.get("price")
            reference.append(dict(id=position["id"], quantity=position["quantity"],
                quote_id=selected.get("quote_id"), price=price,
                valuation=None if price is None else position["quantity"] * price, payload=position["payload"]))
        expected = pa.Table.from_pylist(reference, schema=pa.schema([
            left_schema.field("id"), left_schema.field("quantity"), pa.field("quote_id", pa.int64()),
            pa.field("price", pa.float64()), pa.field("valuation", pa.float64()), left_schema.field("payload")]))
        self.complete([("valuation-dataframe", frame, expected), ("valuation-sql", sql, expected)])

    def test_daily_report_preserves_spring_and_fall_calendar_days(self):
        from shardloom import functions as f
        pa, sl = self.pa, self.sl
        zone = ZoneInfo("America/New_York")
        instants = [
            "2024-03-09T23:30:00-05:00", "2024-03-10T01:30:00-05:00",
            "2024-03-10T03:30:00-04:00", "2024-03-11T00:30:00-04:00",
            "2024-11-03T01:30:00-04:00", "2024-11-03T01:30:00-05:00",
            "2024-11-04T00:30:00-05:00", None,
        ]
        amounts = [3, 5, None, 7, 11, 13, 17, 99]
        moments = [None if text is None else datetime.fromisoformat(text) for text in instants]
        source, path = self.source(pa.Table.from_arrays([
            pa.array(["fund/東京"] * len(moments)), pa.array(moments, pa.timestamp("ns", zone.key)),
            pa.array(amounts, pa.int64()),
        ], schema=pa.schema([pa.field("fund", pa.string(), nullable=False),
                            pa.field("instant", pa.timestamp("ns", zone.key)), pa.field("amount", pa.int64())])), "daily")
        frame = source.where("instant IS NOT NULL").select("fund", "amount",
            sl.col("instant").temporal_trunc("day").alias("day")).group_by("fund", "day").agg(
                total=f.sum("amount"), observed=f.count("amount"), events=f.count())
        frame = frame.select("fund", "day", "total", "observed", "events",
            sl.col("day").calendar_add_days(1).timestamp_difference(sl.col("day")).alias("day_length")).sort("fund", "day")
        sql = self.context.sql("WITH bucketed AS (SELECT fund,temporal_trunc(instant,'day') AS day,amount "
            f"FROM '{path}' WHERE instant IS NOT NULL), daily AS (SELECT fund,day,SUM(amount) AS total,"
            "COUNT(amount) AS observed,COUNT(*) AS events FROM bucketed GROUP BY fund,day) "
            "SELECT fund,day,total,observed,events,timestamp_difference(calendar_add_days(day,1),day) AS day_length "
            "FROM daily ORDER BY fund,day")
        groups = {}
        for moment, amount in zip(moments, amounts):
            if moment is not None:
                groups.setdefault(moment.astimezone(zone).date(), []).append(amount)
        reference = []
        for day, values in sorted(groups.items()):
            start = datetime(day.year, day.month, day.day, tzinfo=zone)
            following = day + timedelta(days=1)
            end = datetime(following.year, following.month, following.day, tzinfo=zone)
            present = [value for value in values if value is not None]
            reference.append(dict(fund="fund/東京", day=start, total=float(sum(present)),
                observed=len(present), events=len(values), day_length=int(end.timestamp() - start.timestamp()) * 10**9))
        self.assertEqual({row["day_length"] // 10**9 for row in reference}, {82800, 86400, 90000})
        expected = pa.Table.from_pylist(reference, schema=pa.schema([
            pa.field("fund", pa.string(), nullable=False), pa.field("day", pa.timestamp("ns", zone.key)),
            pa.field("total", pa.float64()), pa.field("observed", pa.uint64(), nullable=False),
            pa.field("events", pa.uint64(), nullable=False),
            pa.field("day_length", pa.duration("ns"), metadata={
                b"ARROW:extension:name": b"shardloom.duration.v1"})]))
        self.complete([("daily-dataframe", frame, expected), ("daily-sql", sql, expected)])

    def test_parameterized_multi_cte_matches_composed_dataframe_and_reopens(self):
        from shardloom import functions as f
        pa = self.pa
        attributes = pa.struct([pa.field("label", pa.string()), pa.field("ranks", pa.list_(pa.int16()))])
        rows = [dict(id=index, fund=fund, amount=amount, attributes=payload) for index, fund, amount, payload in (
            (1, "A", 1, {"label": "excluded", "ranks": []}),
            (2, "A", 3, {"label": "東京", "ranks": [2, None]}),
            (3, "A", 5, None), (4, "B", 7, {"label": "", "ranks": []}),
            (5, None, 9, {"label": None, "ranks": [5]}))]
        source, path = self.source(pa.Table.from_pylist(rows, schema=pa.schema([
            pa.field("id", pa.int64(), nullable=False), pa.field("fund", pa.string()),
            pa.field("amount", pa.int64(), nullable=False), pa.field("attributes", attributes)])), "nested")
        statement = ("WITH selected AS MATERIALIZED (SELECT * FROM '" + str(path) + "' WHERE amount>=:floor), "
            "report AS (SELECT fund,SUM(amount) AS total,COUNT(*) AS n FROM selected GROUP BY fund), "
            "joined AS (SELECT s.id AS id,r.total AS total,r.n AS n,s.attributes AS attributes "
            "FROM selected AS s JOIN report AS r ON s.fund=r.fund) "
            "SELECT id,total,n,attributes FROM joined WHERE n>=:minimum ORDER BY id DESC")
        cases = []
        for floor, minimum in ((2, 2), (5, 1)):
            selected = source.where(f"amount >= {floor}")
            grouped = selected.group_by("fund").agg(total=f.sum("amount"), n=f.count())
            frame = selected.join(grouped, on="fund").select(
                "f.id AS id", "d.total AS total", "d.n AS n", "f.attributes AS attributes").where(
                    f"n >= {minimum}").sort("id", descending=True)
            sql = self.context.sql(statement, parameters={"floor": floor, "minimum": minimum})
            reference = []
            for row in reversed(rows):
                peers = [other for other in rows if other["fund"] == row["fund"] and other["amount"] >= floor]
                if row["fund"] is not None and row["amount"] >= floor and len(peers) >= minimum:
                    reference.append(dict(id=row["id"], total=float(sum(other["amount"] for other in peers)),
                                          n=len(peers), attributes=row["attributes"]))
            expected = pa.Table.from_pylist(reference, schema=pa.schema([
                pa.field("id", pa.int64(), nullable=False), pa.field("total", pa.float64()),
                pa.field("n", pa.uint64(), nullable=False), pa.field("attributes", attributes)]))
            cases.extend([(f"cte-dataframe-{floor}", frame, expected), (f"cte-sql-{floor}", sql, expected)])
        self.complete(cases)


if __name__ == "__main__":
    unittest.main()
