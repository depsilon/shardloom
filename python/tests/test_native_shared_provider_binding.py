# SPDX-License-Identifier: Apache-2.0
"""Current typed unary and provider coverage beyond the ClickBench workload."""

from __future__ import annotations

from contextlib import contextmanager
from fractions import Fraction
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_expression_binding import _load_native
    from .test_native_unary_binding import ROWS, KINDS, SCHEMA, arrow_schema, expected
else:
    from test_native_expression_binding import _load_native
    from test_native_unary_binding import ROWS, KINDS, SCHEMA, arrow_schema, expected


def typed_unary(source, kind):
    if kind == "distinct":
        return source.unary("distinct_rows")
    if kind.startswith(("dedup-", "mask-")):
        operation = "drop_duplicates" if kind.startswith("dedup-") else "duplicated"
        return source.unary(operation, "n", keep=kind.split("-", 1)[1])
    if kind == "tail":
        return source.unary("tail", "3")
    if kind == "sample":
        return source.unary("sample", '{"n":3,"seed":7}')
    if kind == "expression":
        columns = ["n", "s"]
        return source.unary("rewrite", json.dumps({
            "columns": columns,
            "rewrites": [{"kind": "forward_fill_null", "target_column": name} for name in columns],
        })).unary("rewrite", json.dumps({
            "columns": columns,
            "rewrites": [{"kind": "row_number", "target_column": "index"}],
        }))
    if kind == "melt":
        return source.unary("melt", '{"id_columns":["s"],"value_columns":["n"]}')
    if kind == "rolling":
        return source.unary("rolling", json.dumps({
            "source_column": "n", "output_column": "total", "window_size": 3,
            "min_periods": 1, "center": True, "aggregate": "sum",
        }))
    assert kind == "explode"
    return source.unary("explode", '{"column":"items"}')


def statistical_reference(rows):
    """Independent exact rational moments before the public Float64 boundary."""
    from fractions import Fraction
    import math
    numbers = [Fraction(row["number"]) for row in rows if row["number"] is not None]
    pairs = [(Fraction(row["number"]), Fraction(row["paired"])) for row in rows
             if row["number"] is not None and row["paired"] is not None]
    mean = sum(numbers) / len(numbers) if numbers else Fraction(0)
    total = sum((value - mean) ** 2 for value in numbers)
    population = float(total / len(numbers)) if numbers else None
    sample = float(total / (len(numbers) - 1)) if len(numbers) > 1 else None
    mx = sum(x for x, _ in pairs) / len(pairs) if pairs else Fraction(0)
    my = sum(y for _, y in pairs) / len(pairs) if pairs else Fraction(0)
    cross = sum((x - mx) * (y - my) for x, y in pairs)
    xx = sum((x - mx) ** 2 for x, _ in pairs)
    yy = sum((y - my) ** 2 for _, y in pairs)
    return {
        "var_pop": population, "var_samp": sample,
        "stddev_pop": math.sqrt(population) if population is not None else None,
        "stddev_samp": math.sqrt(sample) if sample is not None else None,
        "covar_pop": float(cross / len(pairs)) if pairs else None,
        "covar_samp": float(cross / (len(pairs) - 1)) if len(pairs) > 1 else None,
        "corr": float(cross) / math.sqrt(float(xx * yy)) if xx and yy else None,
    }


class NativeSharedProviderBindingTests(unittest.TestCase):
    def test_worker_overrides_reach_range_operators_on_all_five_surfaces(self):
        import shardloom as sl
        if __package__:
            from .native_optimization_breadth_cases import write_fixture
        else:
            from native_optimization_breadth_cases import write_fixture

        size = 32_771
        keys = [(value * 31) % 443 for value in range(size)]
        data = self.pa.table({"id": range(size), "priority": keys})
        expected = data.take(sorted(range(size), key=lambda i: (-keys[i], -i))[:51]).to_pylist()
        for extension in ("parquet", "vortex", "arrow", "orc"):
            with self.subTest(extension=extension), tempfile.TemporaryDirectory() as directory, \
                    sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                path = Path(directory) / f"data.{extension}"
                if extension == "orc":
                    import pyarrow.orc as orc
                    orc.write_table(data, path, stripe_size=65536, batch_size=1024)
                else:
                    write_fixture(self, path, data, extension, row_group_size=4096)
                read = {"parquet": "read_parquet", "vortex": "read_vortex",
                        "arrow": "read_arrow_ipc", "orc": "read_orc"}[extension]
                source = getattr(ctx, read)(path)
                frame = source.sort("priority", "id", descending=True, nulls="last").limit(51)
                order = "ORDER BY priority DESC NULLS LAST, id DESC NULLS LAST LIMIT 51"
                registered = ctx.sql(f"SELECT * FROM events {order}", relations={"events": source})
                typed = self.native.Relation.scan(str(path)).sort(
                    [("priority", True, "last"), ("id", True, "last")]
                ).limit(51)

                with sl.context(transport="native", memory_bytes=128 << 20) as automatic:
                    query = automatic.sql(f"SELECT * FROM events {order}",
                                          relations={"events": getattr(automatic, read)(path)})
                    result = query.collect(reuse=False, check=True)
                    fields = result.envelope.field
                    self.assertEqual(fields("execution_resource_parallelism_origin"), "automatic")
                    # Automatic declarations use the native process CPU capacity.
                    granted = int(fields("execution_resource_declared_max_parallelism"))
                    self.assertEqual(int(fields("execution_resource_admitted_max_parallelism")), granted)
                    self.assertGreaterEqual(granted, 1)
                    for kind in ("source", "operator"):
                        workers = int(fields(f"native_relational_{kind}_workers"))
                        self.assertGreaterEqual(workers, min(2, granted))
                        self.assertLessEqual(workers, granted)
                    self.assertEqual(result.to_arrow().to_pylist(), expected)

                def check(get, lanes=2):
                    lanes = min(lanes, granted)
                    self.assertEqual(int(get("native_relational_source_workers")), lanes)
                    self.assertEqual(int(get("native_relational_operator_workers")), lanes)

                for query in (registered, frame):
                    for workers in (1, 4, 2, 1, None):
                        options = {} if workers is None else {"max_parallelism": workers}
                        result = query.collect(reuse=False, check=True, **options)
                        fields = result.envelope.field
                        self.assertEqual(int(fields("execution_resource_declared_max_parallelism")), workers or 2)
                        self.assertEqual(int(fields("execution_resource_admitted_max_parallelism")),
                                         min(workers or 2, granted))
                        self.assertEqual(fields("execution_resource_parallelism_origin"),
                                         "context" if workers is None else "execution_call")
                        self.assertFalse(result.fallback_attempted or result.external_engine_invoked)
                        check(fields, workers or 2)
                        self.assertEqual(result.to_arrow().to_pylist(), expected)
                tables = self.all_surfaces(frame, typed, f"SELECT * FROM '{path}' {order}", report_check=check)
                self.assertEqual(len(tables), 5)
                for table in tables:
                    self.assertEqual(table.to_pylist(), expected)

    def test_source_fact_predicates_match_all_five_surfaces(self):
        if __package__:
            from .native_source_fact_cases import check_surfaces
        else:
            from native_source_fact_cases import check_surfaces
        check_surfaces(self)

    def test_source_fact_predicates_own_results_and_reject_changed_sources(self):
        if __package__:
            from .native_source_fact_cases import check_owned_and_changed_source
        else:
            from native_source_fact_cases import check_owned_and_changed_source
        check_owned_and_changed_source(self)

    def test_ipc_projection_requires_only_bound_buffers_on_all_five_surfaces(self):
        if __package__:
            from .native_optimization_breadth_cases import check_ipc_projection
        else:
            from native_optimization_breadth_cases import check_ipc_projection
        check_ipc_projection(self)

    def test_cast_comparison_literals_match_all_five_surfaces(self):
        if __package__:
            from .native_optimization_breadth_cases import check_cast_comparisons
        else:
            from native_optimization_breadth_cases import check_cast_comparisons
        check_cast_comparisons(self)

    def test_partition_order_workers_match_all_five_surfaces(self):
        if __package__:
            from .native_optimization_breadth_cases import check_partition_workers
        else:
            from native_optimization_breadth_cases import check_partition_workers
        check_partition_workers(self)

    def test_window_order_restores_source_rows_on_all_surfaces_and_formats(self):
        if __package__:
            from .native_optimization_breadth_cases import check_window_order
        else:
            from native_optimization_breadth_cases import check_window_order
        check_window_order(self)

    def test_multi_window_compositions_match_all_surfaces_and_formats(self):
        if __package__:
            from .native_optimization_breadth_cases import check_multi_window_compositions
        else:
            from native_optimization_breadth_cases import check_multi_window_compositions
        check_multi_window_compositions(self)

    def test_pivot_melt_seeded_sampling_match_all_surfaces_and_formats(self):
        if __package__:
            from .native_optimization_breadth_cases import check_pivot_melt_seeded_sampling
        else:
            from native_optimization_breadth_cases import check_pivot_melt_seeded_sampling
        check_pivot_melt_seeded_sampling(self)

    def test_shared_full_order_workers_match_all_five_surfaces(self):
        if __package__:
            from .native_optimization_breadth_cases import check_full_order_workers
        else:
            from native_optimization_breadth_cases import check_full_order_workers
        check_full_order_workers(self)

    def test_scalar_projection_through_repeated_sources_on_all_five_surfaces(self):
        if __package__:
            from .native_optimization_breadth_cases import check_scalar_projection
        else:
            from native_optimization_breadth_cases import check_scalar_projection
        check_scalar_projection(self)

    def test_correlated_membership_compositions_match_all_surfaces_and_formats(self):
        if __package__:
            from .native_optimization_breadth_cases import check_correlated_membership_compositions
        else:
            from native_optimization_breadth_cases import check_correlated_membership_compositions
        check_correlated_membership_compositions(self)

    def test_vector_tensor_variant_composition_matches_all_surfaces_and_formats(self):
        if __package__:
            from .native_optimization_breadth_cases import check_vector_tensor_variant_composition
        else:
            from native_optimization_breadth_cases import check_vector_tensor_variant_composition
        check_vector_tensor_variant_composition(self)

    def test_decimal_output_streamed_completion_and_lazy_domains(self):
        if __package__:
            from .native_decimal_output_cases import check_streams_and_lazy
        else:
            from native_decimal_output_cases import check_streams_and_lazy
        check_streams_and_lazy(self)

    def test_decimal_output_exact_widened_integer_sum_matches_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_exact_integer_sum
        else:
            from native_decimal_output_cases import check_exact_integer_sum
        check_exact_integer_sum(self)

    def test_decimal_output_scalars_match_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_scalars
        else:
            from native_decimal_output_cases import check_scalars
        check_scalars(self)

    def test_bounded_decimal_products_match_all_inputs_and_five_surfaces(self):
        from decimal import Decimal
        import shardloom as sl
        if __package__:
            from .native_group_dictionary_cases import write_columnar_inputs
        else:
            from native_group_dictionary_cases import write_columnar_inputs

        # Construct the oracle from unbounded integers. Decimal's default
        # context would round a 38-digit product before the comparison.
        def coefficient(value, scale):
            if value is None:
                return None
            sign, digits, _ = Decimal(value).as_tuple()
            return Decimal((sign, digits, -scale))

        pa = self.pa
        left = [10**22 - 1, 0, -(10**22 - 1), None, 7, -3] * 343
        right = [10**16 - 1, -8, 10**16 - 1, 47, None, -2] * 343
        data = pa.table({
            "rate": pa.array([coefficient(x, 3) for x in left], type=pa.decimal128(22, 3)),
            "units": pa.array([coefficient(y, 2) for y in right], type=pa.decimal128(16, 2)),
        })
        expected = pa.array(
            [None if x is None or y is None else coefficient(x * y, 5)
             for x, y in zip(left, right, strict=True)], type=pa.decimal128(38, 5)
        )
        column = self.native.Expression.column
        with tempfile.TemporaryDirectory() as root, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            for suffix, path in write_columnar_inputs(self, root, data, parquet_group_rows=1031):
                with self.subTest(suffix=suffix):
                    frame = ctx.read(path).select("rate * units AS cost")
                    relation = self.native.Relation.scan(str(path)).project([
                        ("cost", column("rate") * column("units")),
                    ])
                    sql = f"SELECT rate * units AS cost FROM '{path}'"
                    for table in self.all_surfaces(frame, relation, sql):
                        self.assertEqual(table.column_names, ["cost"])
                        self.assertEqual(table.schema.field("cost").type, expected.type)
                        self.assertTrue(table.column(0).combine_chunks().equals(expected))

    def test_decimal_literal_bounds_on_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_decimal_bounds
        else:
            from native_decimal_output_cases import check_decimal_bounds
        check_decimal_bounds(self)

    def test_decimal_group_storage_on_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_decimal_group_storage
        else:
            from native_decimal_output_cases import check_decimal_group_storage
        check_decimal_group_storage(self)

    def test_filtered_decimal_join_reuses_selected_values_on_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_selected_join
        else:
            from native_decimal_output_cases import check_selected_join
        check_selected_join(self)

    def test_decimal_output_aggregates_and_owned_formats_match_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_aggregates
        else:
            from native_decimal_output_cases import check_aggregates
        check_aggregates(self)

    def test_decimal_output_windows_match_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_windows
        else:
            from native_decimal_output_cases import check_windows
        check_windows(self)

    def test_decimal_output_refusals_are_explicit_on_all_five_surfaces(self):
        if __package__:
            from .native_decimal_output_cases import check_refusals
        else:
            from native_decimal_output_cases import check_refusals
        check_refusals(self)

    def test_time_grid_units_match_all_five_surfaces(self):
        if __package__:
            from .native_time_grid_cases import check_units
        else:
            from native_time_grid_cases import check_units
        check_units(self)

    def test_time_grid_calendar_composition_and_owned_outputs_match_all_five_surfaces(self):
        if __package__:
            from .native_time_grid_cases import check_calendar
        else:
            from native_time_grid_cases import check_calendar
        check_calendar(self)

    def test_time_grid_fill_nested_and_numeric_values_match_all_five_surfaces(self):
        if __package__:
            from .native_time_grid_cases import check_fill
        else:
            from native_time_grid_cases import check_fill
        check_fill(self)

    def test_time_grid_refusals_are_consistent_on_all_five_surfaces(self):
        if __package__:
            from .native_time_grid_cases import check_refusals
        else:
            from native_time_grid_cases import check_refusals
        check_refusals(self)

    def test_calendar_window_fixed_units_match_all_five_surfaces(self):
        if __package__:
            from .native_calendar_window_cases import check_fixed
        else:
            from native_calendar_window_cases import check_fixed
        check_fixed(self)

    def test_calendar_window_dst_month_end_and_owned_outputs_match_all_five_surfaces(self):
        if __package__:
            from .native_calendar_window_cases import check_calendar
        else:
            from native_calendar_window_cases import check_calendar
        check_calendar(self)

    def test_calendar_window_zero_offsets_keep_fold_identity_on_all_five_surfaces(self):
        try:
            from .native_calendar_window_cases import check_zero
        except ImportError:
            from native_calendar_window_cases import check_zero
        check_zero(self)

    def test_calendar_window_refusals_are_consistent_on_all_five_surfaces(self):
        if __package__:
            from .native_calendar_window_cases import check_refusals
        else:
            from native_calendar_window_cases import check_refusals
        check_refusals(self)

    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import pyarrow as pa
        cls.pa = pa

    def setUp(self):
        self.real_popen = subprocess.Popen
        self.process = patch("subprocess.Popen", side_effect=AssertionError("external process"))
        self.process.start()
        self.addCleanup(self.process.stop)
        self.session = self.native.Session(self.native.ExecutionResources(128 << 20, 2))
        self.addCleanup(self.session.close)

    def table(self, result):
        self.assertEqual(result.report["fallback_attempted"], "false")
        self.assertEqual(result.report["external_engine_invoked"], "false")
        return self.pa.RecordBatchReader.from_stream(result).read_all()

    @contextmanager
    def fresh_cli(self, memory=128 << 20, lanes=2):
        import shardloom as sl
        with patch("subprocess.Popen", self.real_popen):
            cli = sl.ShardLoomClient(binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
                                    transport="subprocess", use_persistent_worker=False,
                                    memory_bytes=memory, max_parallelism=lanes, timeout=30)
            try:
                yield cli
            finally:
                cli.close()

    def assert_execution_shape(self, get, invocations, bound, physical):
        proof = get("local_primitive_native_io_pushdown_proof_basis").split()
        self.assertIn(f"native_pipeline_operator_invocations={invocations}", proof)
        shapes = [field for field in proof if field.startswith(
            ("native_bound_shape_v1=", "native_physical_shape_v1=")
        )]
        if shapes or os.environ.get("SHARDLOOM_REQUIRE_PLAN_OBSERVATION") == "1":
            self.assertEqual(shapes, [
                f"native_bound_shape_v1={bound}", f"native_physical_shape_v1={physical}",
            ])

    def all_surfaces(self, frame, relation, statement, report_checks=None, *, file_binding=None,
                     execution_session=None, resources=(128 << 20, 2), report_check=None, file_schema=None):
        """Execute complete declarations through five real public entry points."""
        import shardloom as sl
        session = self.session if execution_session is None else execution_session
        memory, lanes = resources

        def check(get_field):
            for name, expected_value in (report_checks or {}).items():
                self.assertEqual(get_field(name), expected_value, name)
            if report_check is not None:
                report_check(get_field)

        result = frame.collect(check=True)
        self.assertFalse(result.envelope.fallback.attempted)
        self.assertEqual(result.envelope.field("external_engine_invoked"), "false")
        check(result.envelope.field)
        tables = [result.to_arrow()]
        from shardloom.client import _schema_command_arg
        schema_arg = _schema_command_arg(file_schema)
        files = [] if file_binding is None else [(str(file_binding[0]), file_binding[1], schema_arg)]
        for plan in (session.plan(relation, files=files), session.sql(statement, files=files)):
            result = plan.collect()
            check(result.report.get)
            tables.append(self.table(result))
        arguments = ["sql", "--sql", statement, "--request", "collect", "--bounded", "true",
                     "--memory-bytes", str(memory), "--max-parallelism", str(lanes)]
        query_input = {}
        if file_binding is not None:
            query_input = {"input": str(file_binding[0]), "input_format": file_binding[1]}
            arguments.extend(["--input", query_input["input"], "--input-format", query_input["input_format"]])
            if file_schema is not None:
                arguments.extend(["--source-schema", schema_arg])
        result = session.workflow(arguments).collect()
        check(result.report.get)
        tables.append(self.table(result))
        # Native front doors above must not launch a process. The fifth entry
        # point explicitly exercises the CLI bundled in the installed wheel,
        # or an exact local test binary selected by the caller.
        with self.fresh_cli(memory, lanes) as cli:
            if file_schema is not None:
                source = sl.read(file_binding[0], client=cli, input_format=file_binding[1], schema=file_schema)
                plan = sl.LazyFrame.from_sql(statement, cli, source_bindings=(source.source,))
            else:
                plan = sl.sql(statement, client=cli, **query_input)
            result = plan.collect(check=True)
            self.assertFalse(result.envelope.fallback.attempted)
            self.assertEqual(result.envelope.field("external_engine_invoked"), "false")
            check(result.envelope.field)
            tables.append(result.to_arrow())
        return tables

    def refuse_all_surfaces(self, frame, relation, statement, message, *, compare_first=False):
        import shardloom as sl
        arguments = ["sql", "--sql", statement, "--request", "collect", "--bounded", "true",
                     "--memory-bytes", str(128 << 20), "--max-parallelism", "2"]
        first = []

        def check(surface, error, run):
            with self.subTest(surface=surface):
                with self.assertRaisesRegex(error, message) as caught:
                    run()
                exc = caught.exception
                if isinstance(exc, sl.ShardLoomCommandError):
                    self.assertFalse(exc.envelope.fallback.attempted)
                    diagnostic = exc.diagnostics[0]
                    first.append((diagnostic.code, diagnostic.category, diagnostic.reason))
                elif compare_first:
                    diagnostic = exc.diagnostic
                    self.assertFalse(diagnostic["fallback"]["attempted"])
                    first.append(tuple(diagnostic[key] for key in ("code", "category", "reason")))


        check("dataframe", sl.ShardLoomCommandError, lambda: frame.collect(check=True))
        check("typed", RuntimeError, lambda: self.session.plan(relation).collect())
        check("sql", RuntimeError, lambda: self.session.sql(statement).collect())
        check("workflow", RuntimeError, lambda: self.session.workflow(arguments).collect())
        with self.fresh_cli() as cli:
            check("cli", sl.ShardLoomCommandError, lambda: sl.sql(statement, client=cli).collect(check=True))
        if compare_first:
            self.assertEqual(len(first), 5)
            self.assertEqual(first[0][:2], ("SL_INVALID_INPUT", "invalid_input"))
            self.assertEqual(first, [first[0]] * 5)

    def test_projection_errors_match_before_scan_demand_across_all_surfaces(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            path = Path(directory) / "orders.parquet"
            parquet.write_table(self.pa.table({"id": [1, 2], "amount": [4, 5]}), path)
            for columns in (("absent",), ("id", "amount"), ("id", "absent"), ("absent", "id")):
                with self.subTest(columns=columns):
                    items = [f"{column} AS total" for column in columns]
                    typed = self.native.Relation.scan(str(path)).project([
                        ("total", self.native.Expression.column(column)) for column in columns])
                    for selection in (items, [sl.col(name).alias("total") for name in columns]):
                        self.refuse_all_surfaces(
                            ctx.read_parquet(path).select(*selection), typed, f"SELECT {', '.join(items)} FROM '{path}'",
                            'column "absent" is not present' if len(items) == 1 else 'duplicate projected column name "total"',
                            compare_first=True)

    def test_typed_hidden_cast_validation_demand_and_shape_match_all_surfaces(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            path = Path(directory) / "orders.parquet"
            parquet.write_table(self.pa.table({
                "id": [0, 1, 2], "bad": ["1", "x", "3"], "unused": [3, 2, 1],
            }), path, row_group_size=1)
            frame = ctx.read_parquet(path)
            source = self.native.Relation.scan(str(path))
            col = self.native.Expression.column

            # A failing computed field remains observable even when the outer
            # projection drops it. Check the first error before the tolerant case.
            self.refuse_all_surfaces(
                frame.select(sl.col("id"), sl.col("bad").cast("int64").alias("hidden")).select(sl.col("id")),
                source.project([("id", col("id")), ("hidden", col("bad").cast("int64"))]).project([("id", col("id"))]),
                f"SELECT id FROM (SELECT id, CAST(bad AS BIGINT) AS hidden FROM '{path}') AS input",
                "value cannot be converted to the bound scalar dtype", compare_first=True)

            typed = source.project([("id", col("id")), ("hidden", col("bad").cast("int64", tolerant=True))])
            typed = typed.filter(col("hidden").is_not_null()).project([("id", col("id"))])
            selected = frame.select(sl.col("id"), sl.col("bad").try_cast("int64").alias("hidden"))
            selected = selected.filter(sl.col("hidden").is_not_null()).select(sl.col("id"))
            statement = (f"SELECT id FROM (SELECT id, TRY_CAST(bad AS BIGINT) AS hidden FROM '{path}') AS input "
                         "WHERE hidden IS NOT NULL")
            reads = []

            def check(get):
                shape = "project1/filter/project2.col.try_cast/batch2"
                self.assert_execution_shape(get, 4, shape, shape)
                reads.append(int(get("native_source_demand_data_read_bytes")))

            tables = self.all_surfaces(selected, typed, statement, {
                "native_source_demand_available_columns": "3",
                "native_source_demand_projected_columns": "2",
            }, report_check=check, file_binding=(path, "parquet"))
            for table in tables:
                self.assertEqual(table.schema, self.pa.schema([("id", self.pa.int64())]))
                self.assertEqual(table.to_pylist(), [{"id": 0}, {"id": 2}])
            # SQL and workflow share the typed session's exact source coverage.
            self.assertGreater(reads[0], 0)
            self.assertEqual(reads, [reads[0], reads[0], 0, 0, reads[0]])

    def test_expression_reuse_and_single_evaluation_match_all_five_surfaces(self):
        if __package__:
            from .native_lazy_expression_cases import check_reuse
        else:
            from native_lazy_expression_cases import check_reuse
        check_reuse(self)

    def test_projected_order_keeps_the_hidden_text_order_on_all_five_surfaces(self):
        if __package__:
            from .native_lazy_expression_cases import check_projected_order
        else:
            from native_lazy_expression_cases import check_projected_order
        check_projected_order(self)

    def test_lazy_selection_matches_all_surfaces_and_formats(self):
        if __package__:
            from .native_lazy_expression_cases import check_lazy_selection
        else:
            from native_lazy_expression_cases import check_lazy_selection
        check_lazy_selection(self)

    def test_mixed_groups_use_the_same_ordinals_across_all_inputs_and_surfaces(self):
        if __package__:
            from .native_group_dictionary_cases import check_mixed_groups
        else:
            from native_group_dictionary_cases import check_mixed_groups
        check_mixed_groups(self)

    def test_completed_source_workers_across_all_five_surfaces(self):
        import shardloom as sl
        if __package__:
            from .native_group_dictionary_cases import write_columnar_inputs
        else:
            from native_group_dictionary_cases import write_columnar_inputs

        rows = 32_771
        values = [i if i % 11 else None for i in range(rows)]
        data = self.pa.table({"n": values, "flag": [i % 2 for i in range(rows)]})
        expected = [{"left_count": sum(n is not None for n in values[1::2]),
                     "right_count": sum(n is not None for n in values[::2])}]
        expr = self.native.Expression
        with tempfile.TemporaryDirectory() as root, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            for suffix, path in write_columnar_inputs(self, root, data, parquet_group_rows=4096):
                with self.subTest(suffix=suffix):
                    source = ctx.read(path)
                    left = source.filter("flag = 1").agg("COUNT(n) AS left_count")
                    right = source.filter("flag = 0").agg("COUNT(n) AS other_count")
                    frame = left.with_column("right_count", sl.scalar_subquery(right))
                    relation = self.native.Relation.scan(str(path))

                    def count(flag, name):
                        selected = relation.filter(expr.column("flag") == expr.literal(flag))
                        return selected.aggregate([], [("count", "n", name)])

                    typed = count(1, "left_count").subquery(count(0, "other_count"), "right_count")
                    sql = (f"SELECT a.left_count, (SELECT COUNT(n) FROM '{path}' WHERE flag = 0) AS right_count "
                           f"FROM (SELECT COUNT(n) AS left_count FROM '{path}' WHERE flag = 1) a")

                    def check(get):
                        if suffix in {"parquet", "arrow"}:
                            self.assertEqual(get("native_input_replay_prefilled_sources"), "1")
                            self.assertEqual(get("native_input_replay_passes"), "2")
                            self.assertEqual(int(get("native_input_replay_rows")), rows * 2)
                            self.assertEqual(get("native_relational_operator_workers"), "2")

                    for actual in self.all_surfaces(frame, typed, sql, report_check=check):
                        self.assertEqual(actual.to_pylist(), expected)

    def test_ordered_group_ranges_across_all_inputs_and_surfaces(self):
        if __package__:
            from .native_group_dictionary_cases import check_ordered_ranges
        else:
            from native_group_dictionary_cases import check_ordered_ranges
        check_ordered_ranges(self)

    def test_scalar_integer_distinct_with_outliers_across_all_inputs_and_surfaces(self):
        if __package__:
            from .native_group_dictionary_cases import check_integer_distinct
        else:
            from native_group_dictionary_cases import check_integer_distinct
        check_integer_distinct(self)

    def test_compact_grouped_additive_state_preserves_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [dict(id=i, g=i % 8193,
                     zone=None if i % 8193 % 19 == 0 else i % 8193 % 17,
                     value=None if i % 8193 % 11 == 0 or i % 29 == 0 else i % 1021 - 510,
                     keep=None if i % 7 == 0 else i % 3 != 0)
                for i in range(32779)]
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False),
                            pa.field("g", pa.int32(), nullable=False),
                            pa.field("zone", pa.uint16()), pa.field("value", pa.int64()),
                            pa.field("keep", pa.bool_())])
        with tempfile.TemporaryDirectory(prefix="shardloom-compact-groups-") as directory:
            path = Path(directory) / "groups.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path,
                                row_group_size=257, use_dictionary=True)
            frame, source = sl.read_parquet(path, client=client), native.Relation.scan(str(path))
            for filtered, keys in [(False, ["g"]), (True, ["g", "zone"])]:
                def selected(measure):
                    return measure.filter(f.col("keep")) if filtered else measure
                declarations = [selected(f.count()).alias("rows"),
                                selected(f.count("value")).alias("nonnull"),
                                selected(f.sum("value")).alias("total"),
                                selected(f.avg("value")).alias("average")]
                typed = [native.AggregateMeasure(function, column, name,
                            filter_column="keep" if filtered else None)
                         for function, column, name in [("count", None, "rows"),
                            ("count", "value", "nonnull"), ("sum", "value", "total"),
                            ("avg", "value", "average")]]
                relation = source.aggregate(keys, typed).sort([(key, False, "first") for key in keys])
                suffix = " FILTER (WHERE keep)" if filtered else ""
                expressions = [function + suffix + " AS " + name for function, name in
                               [("COUNT(*)", "rows"), ("COUNT(value)", "nonnull"),
                                ("SUM(value)", "total"), ("AVG(value)", "average")]]
                statement = ("SELECT " + ",".join(keys + expressions) + f" FROM '{path}' GROUP BY "
                             + ",".join(keys) + " ORDER BY "
                             + ",".join(key + " ASC NULLS FIRST" for key in keys))
                groups = {}
                for row in rows:
                    key = tuple(row[name] for name in keys)
                    groups.setdefault(key, [])
                    if not filtered or row["keep"] is True:
                        groups[key].append(row["value"])
                wanted = []
                for key, values in sorted(groups.items(), key=lambda entry: entry[0][0]):
                    numbers = [value for value in values if value is not None]
                    wanted.append(dict(zip(keys, key), rows=len(values), nonnull=len(numbers),
                        total=float(sum(numbers)) if numbers else None,
                        average=float(Fraction(sum(numbers), len(numbers))) if numbers else None))
                tables = self.all_surfaces(frame.group_by(*keys).agg(*declarations).sort(*keys, nulls="first"),
                    relation, statement, {"native_source_demand_prepared_input_bytes_written": "0",
                        "native_input_end_observed": "true", "native_input_output_ownership_detached": "true"})
                expected_schema = pa.schema([*(schema.field(key) for key in keys),
                    pa.field("rows", pa.uint64(), nullable=False), pa.field("nonnull", pa.uint64(), nullable=False),
                    pa.field("total", pa.float64()), pa.field("average", pa.float64())])
                with self.subTest(filtered=filtered):
                    for table in tables:
                        self.assertEqual(table.to_pylist(), wanted)
                        self.assertEqual(table.schema, expected_schema)
                # A completed result retains independent Vortex-native owners.
                if filtered:
                    retained = self.session.plan(relation).collect()
                    path.unlink()
                    memory_source = retained.as_source()
                    reused = self.session.sql("SELECT * FROM 'memory://compact-result'",
                        sources=[("memory://compact-result", memory_source)]).collect()
                    del memory_source
                    self.session.close()
                    self.assertEqual(self.table(retained).to_pylist(), wanted)
                    self.assertEqual(self.table(reused).to_pylist(), wanted)

    def test_mixed_integer_expressions_and_wide_sums_match_all_five_surfaces(self):
        import shardloom as sl
        import pyarrow.parquet as parquet
        from shardloom.errors import ShardLoomCommandError

        pa, native = self.pa, self.native
        col, lit = native.Expression.column, native.Expression.literal
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [dict(id=i, g=i % 7,
                     narrow=None if i % 7 == 0 or i % 17 == 0 else i % 65536,
                     signed=None if i % 19 == 0 else i % 127 - 63,
                     medium=None if i % 23 == 0 else i * 11 - 16384,
                     wide=None if i % 29 == 0 else (1 << 40) + i,
                     divisor=None if i % 31 == 0 else i % 7 + 1)
                for i in range(2053)]
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False),
                            pa.field("g", pa.int8(), nullable=False),
                            pa.field("narrow", pa.uint16()), pa.field("signed", pa.int8()),
                            pa.field("medium", pa.int32()), pa.field("wide", pa.uint64()),
                            pa.field("divisor", pa.int16())])
        def quotient(left, right):
            value = abs(left) // abs(right)
            return -value if (left < 0) != (right < 0) else value
        operations = [
            ("added", "narrow+3", col("narrow") + lit(3), lambda row: row["narrow"] + 3, ("narrow",)),
            ("reversed", "7-signed", lit(7) - col("signed"), lambda row: 7 - row["signed"], ("signed",)),
            ("multiplied", "medium*narrow", col("medium") * col("narrow"),
             lambda row: row["medium"] * row["narrow"], ("medium", "narrow")),
            ("divided", "CAST(wide AS BIGINT)/divisor", col("wide").cast("int64") / col("divisor"),
             lambda row: quotient(row["wide"], row["divisor"]), ("wide", "divisor")),
            ("unsigned_added", "wide+narrow", col("wide") + col("narrow"),
             lambda row: row["wide"] + row["narrow"], ("wide", "narrow")),
            ("remainder", "medium%divisor", col("medium") % col("divisor"),
             lambda row: row["medium"] - quotient(row["medium"], row["divisor"]) * row["divisor"],
             ("medium", "divisor")),
        ]
        with tempfile.TemporaryDirectory(prefix="shardloom-mixed-integer-") as directory:
            path = Path(directory) / "numbers.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=257)
            frame, source = sl.read_parquet(path, client=client), native.Relation.scan(str(path))
            declarations = [f"{sql} AS {name}" for name, sql, *_ in operations]
            projected = source.project([("id", col("id")),
                                        *((name, expression) for name, _, expression, *_ in operations)])
            statement = "SELECT id," + ",".join(declarations) + f" FROM '{path}' ORDER BY id"
            wanted = [dict(id=row["id"], **{
                name: None if any(row[key] is None for key in needed) else compute(row)
                for name, _, _, compute, needed in operations}) for row in rows]
            tables = self.all_surfaces(frame.select("id", *declarations).sort("id"),
                                       projected.sort([("id", False, None)]), statement)
            for table in tables:
                self.assertEqual(table.to_pylist(), wanted)
                self.assertEqual(table.schema, tables[0].schema)
                for name, *_ in operations:
                    self.assertEqual(table.schema.field(name).type,
                                     pa.uint64() if name == "unsigned_added" else pa.int64())
                    self.assertTrue(table.schema.field(name).nullable)

            sums = [f"SUM(narrow+{offset}) AS sum_{offset}" for offset in range(90)]
            expressions = [(f"argument_{offset}", col("narrow") + lit(offset)) for offset in range(90)]
            measures = [("sum", f"argument_{offset}", f"sum_{offset}") for offset in range(90)]
            for grouped, empty in [(False, False), (True, False), (False, True)]:
                selected_frame = frame.filter("id<0") if empty else frame
                selected_source = source.filter(col("id") < lit(0)) if empty else source
                projected = selected_source.project([("g", col("g")), *expressions])
                typed = projected.aggregate(["g"] if grouped else [], measures)
                declaration = selected_frame.group_by("g").agg(*sums) if grouped else selected_frame.agg(*sums)
                sql = "SELECT " + ("g," if grouped else "") + ",".join(sums) + f" FROM '{path}'"
                if empty:
                    sql += " WHERE id<0"
                if grouped:
                    declaration = declaration.sort("g")
                    typed = typed.sort([("g", False, None)])
                    sql += " GROUP BY g ORDER BY g"
                wanted = []
                for group in range(7) if grouped else [None]:
                    values = [row["narrow"] for row in rows
                              if not empty and row["narrow"] is not None and (not grouped or row["g"] == group)]
                    result = {"g": group} if grouped else {}
                    result.update({f"sum_{offset}": float(sum(value + offset for value in values))
                                   if values else None for offset in range(90)})
                    wanted.append(result)
                with self.subTest(grouped=grouped, empty=empty):
                    tables = self.all_surfaces(declaration, typed, sql, {
                        "native_source_demand_prepared_input_bytes_written": "0",
                        "native_input_end_observed": "true", "native_input_output_ownership_detached": "true"})
                    for table in tables:
                        self.assertEqual(table.to_pylist(), wanted)
                        self.assertEqual(table.schema, tables[0].schema)
                        for offset in range(90):
                            self.assertEqual(table.schema.field(f"sum_{offset}").type, pa.float64())
                            self.assertTrue(table.schema.field(f"sum_{offset}").nullable)

            # Preserve the public binder's lossless-domain admission. Safe values
            # alone do not permit implicit U64/signed arithmetic; callers cast.
            rejected_sql = f"SELECT wide/divisor AS invalid FROM '{path}'"
            rejected_relation = source.project([("invalid", col("wide") / col("divisor"))])
            arguments = ["sql", "--sql", rejected_sql, "--request", "collect", "--bounded", "true",
                         "--memory-bytes", str(128 << 20), "--max-parallelism", "2"]
            message = "arithmetic integer domains have no lossless native common dtype"
            actions = [
                ("dataframe", ShardLoomCommandError,
                 lambda: frame.select("wide/divisor AS invalid").collect(check=True)),
                ("typed", RuntimeError, lambda: self.session.plan(rejected_relation).collect()),
                ("sql", RuntimeError, lambda: self.session.sql(rejected_sql).collect()),
                ("embedded", RuntimeError, lambda: self.session.workflow(arguments).collect()),
            ]
            for surface, error_type, action in actions:
                with self.subTest(refused_surface=surface):
                    with self.assertRaisesRegex(error_type, message) as raised:
                        action()
                    if isinstance(raised.exception, ShardLoomCommandError):
                        self.assertFalse(raised.exception.envelope.fallback.attempted)
                    else:
                        self.assertIn("no fallback execution was attempted", str(raised.exception))
            with patch("subprocess.Popen", self.real_popen):
                cli = sl.ShardLoomClient(binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
                                        transport="subprocess", use_persistent_worker=False,
                                        memory_bytes=128 << 20, max_parallelism=2, timeout=30)
                try:
                    with self.assertRaisesRegex(ShardLoomCommandError, message) as raised:
                        sl.sql(rejected_sql, client=cli).collect(check=True)
                    self.assertFalse(raised.exception.envelope.fallback.attempted)
                finally:
                    cli.close()

    def test_numeric_extrema_and_selected_outputs_match_all_five_surfaces(self):
        import struct
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        expression = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        columns = [(prefix + str(bits), getattr(pa, kind + str(bits))(), bits, prefix == "i")
                   for prefix, kind in (("i", "int"), ("u", "uint")) for bits in (8, 16, 32, 64)]
        rows = []
        for index in range(2053):
            row = {"id": index, "g": index % 7}
            for name, _, bits, signed in columns:
                low, high = (-(1 << (bits - 1)), (1 << (bits - 1)) - 1) if signed else (0, (1 << bits) - 1)
                row[name] = None if index % 17 == 0 else (low, high, 0, 1)[index % 4]
            row.update(f32=None if index % 13 == 0 else (-0.0, 0.0, 2.0 ** -149, -1.5)[index % 4],
                       f64=None if index % 11 == 0 else (-0.0, 0.0, 2.0 ** -1074, 1.5)[index % 4],
                       negative_zero=None if index % 19 == 0 else -0.0)
            rows.append(row)
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False),
                            pa.field("g", pa.int32(), nullable=False),
                            *(pa.field(name, dtype) for name, dtype, _, _ in columns),
                            pa.field("f32", pa.float32()), pa.field("f64", pa.float64()),
                            pa.field("negative_zero", pa.float64())])

        def check_values(table, wanted):
            actual = table.to_pylist()
            self.assertEqual(actual, wanted)
            for observed, expected_row in zip(actual, wanted, strict=True):
                for name, value in expected_row.items():
                    if isinstance(value, float):
                        self.assertEqual(struct.pack(">d", observed[name]), struct.pack(">d", value), name)

        names = [name for name, *_ in columns] + ["f32", "f64", "negative_zero"]
        measures = [(function, name, name + "_" + function)
                    for name in names for function in ("min", "max")]
        declarations = [f"{function.upper()}({name}) AS {alias}" for function, name, alias in measures]
        with tempfile.TemporaryDirectory(prefix="shardloom-numeric-values-") as directory:
            path = Path(directory) / "numbers.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=257)
            frame, relation = sl.read_parquet(path, client=client), native.Relation.scan(str(path))
            for grouped in (False, True):
                groups = range(7) if grouped else (None,)
                wanted = []
                for key in groups:
                    members = [row for row in rows if not grouped or row["g"] == key]
                    result = {"g": key} if grouped else {}
                    for function, name, alias in measures:
                        values = [row[name] for row in members if row[name] is not None]
                        result[alias] = (min if function == "min" else max)(values)
                    wanted.append(result)
                declaration = frame.group_by("g").agg(*declarations).sort("g") if grouped else frame.agg(*declarations)
                typed = relation.aggregate(["g"] if grouped else [], measures)
                if grouped:
                    typed = typed.sort([("g", False, None)])
                sql = "SELECT " + ("g," if grouped else "") + ",".join(declarations) + f" FROM '{path}'"
                if grouped:
                    sql += " GROUP BY g ORDER BY g"
                with self.subTest(operation="extrema", grouped=grouped):
                    tables = self.all_surfaces(declaration, typed, sql)
                    for table in tables:
                        check_values(table, wanted)
                        self.assertEqual(table.schema, tables[0].schema)
                        for _, name, alias in measures:
                            self.assertEqual(table.schema.field(alias).type, schema.field(name).type)
                            self.assertTrue(table.schema.field(alias).nullable)

            projection = [("id", "id"), *((name, name) for name in reversed(names)), ("i8", "copied_i8")]
            projected = relation.project([(alias, expression.column(name)) for name, alias in projection])
            projected = projected.sort([("id", True, None)]).limit(103, offset=7)
            sql = "SELECT " + ",".join(f"{name} AS {alias}" for name, alias in projection)
            sql += f" FROM '{path}' ORDER BY id DESC LIMIT 103 OFFSET 7"
            selected = frame.select(*(f"{name} AS {alias}" for name, alias in projection))
            selected = selected.sort("id", descending=True).limit(103, offset=7)
            wanted = [{alias: row[name] for name, alias in projection} for row in list(reversed(rows))[7:110]]
            tables = self.all_surfaces(selected, projected, sql)
            for table in tables:
                check_values(table, wanted)
                self.assertEqual(table.schema, tables[0].schema)

            producer = native.Session(native.ExecutionResources(128 << 20, 2))
            self.addCleanup(producer.close)
            retained = producer.sql(sql).collect()
            path.unlink()
            retained_source = retained.as_source()
            for _ in range(2):
                reused = producer.sql("SELECT * FROM 'memory://retained' ORDER BY id DESC",
                                      sources=[("memory://retained", retained_source)]).collect()
                check_values(self.table(reused), wanted)
            del retained_source
            producer.close()
            check_values(self.table(retained), wanted)
            check_values(self.table(reused), wanted)

    def test_inline_composite_group_keys_match_five_surfaces_and_retained_reuse(self):
        from collections import defaultdict
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        texts = (None, "", "a\0", "東京", "abcdefghijkl")
        numbers = (None, -(1 << 63), (1 << 63) - 1, -1, 0, 1)
        rows = [{"id": index, "number": numbers[index % len(numbers)],
                 "tag": (f"late-outlined-{index}" if index >= 512 and index % 257 == 0
                         else texts[(index // 6) % len(texts)]),
                 "value": None if index % 17 == 0 else index % 31 - 15}
                for index in range(2053)]
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False),
                            pa.field("number", pa.int64()), pa.field("tag", pa.string()),
                            pa.field("value", pa.int64())])
        groups = defaultdict(list)
        for row in rows:
            groups[(row["number"], row["tag"])].append(row)
        ordered = sorted(groups, key=lambda key: (
            key[0] is None, key[0] or 0, key[1] is None, key[1] or ""))
        wanted = [{"number": key[0], "tag": key[1], "rows": len(groups[key]),
                   "total": float(sum(row["value"] for row in groups[key] if row["value"] is not None))}
                  for key in ordered]
        with tempfile.TemporaryDirectory(prefix="shardloom-inline-group-") as directory:
            path = Path(directory) / "keys.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path,
                                row_group_size=2053, use_dictionary=False)
            frame = sl.read_parquet(path, client=client)
            relation = native.Relation.scan(str(path))
            grouped = frame.group_by("number", "tag").agg(rows="COUNT(*)", total="SUM(value)")
            grouped = grouped.sort("number", "tag", nulls="last")
            typed = relation.aggregate(["number", "tag"],
                                       [("count", None, "rows"), ("sum", "value", "total")])
            typed = typed.sort([("number", False, "last"), ("tag", False, "last")])
            sql = (f"SELECT number,tag,COUNT(*) AS rows,SUM(value) AS total FROM '{path}' "
                   "GROUP BY number,tag ORDER BY number NULLS LAST,tag NULLS LAST")
            for table in self.all_surfaces(grouped, typed, sql):
                self.assertEqual(table.to_pylist(), wanted)
                self.assertEqual(table.schema.field("number").type, pa.int64())
                self.assertEqual(table.schema.field("tag").type, pa.string())

            distinct = frame.select("number", "tag").distinct().sort("number", "tag", nulls="last")
            distinct_typed = relation.aggregate(["number", "tag"], []).sort(
                [("number", False, "last"), ("tag", False, "last")])
            distinct_sql = (f"SELECT number,tag FROM '{path}' GROUP BY number,tag "
                            "ORDER BY number NULLS LAST,tag NULLS LAST")
            for table in self.all_surfaces(distinct, distinct_typed, distinct_sql):
                self.assertEqual(table.to_pylist(), [{"number": key[0], "tag": key[1]} for key in ordered])

            producer = native.Session(native.ExecutionResources(128 << 20, 2))
            self.addCleanup(producer.close)
            retained = producer.sql(sql).collect()
            path.unlink()
            retained_source = retained.as_source()
            for _ in range(2):
                reused = producer.sql(
                    "SELECT * FROM 'memory://retained' ORDER BY number NULLS LAST,tag NULLS LAST",
                    sources=[("memory://retained", retained_source)]).collect()
                self.assertEqual(self.table(reused).to_pylist(), wanted)
            del retained_source
            producer.close()
            self.assertEqual(self.table(retained).to_pylist(), wanted)
            self.assertEqual(self.table(reused).to_pylist(), wanted)

    def test_shared_key_domains_preserve_grouping_distinct_and_join_on_all_five_surfaces(self):
        from collections import defaultdict
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        expression = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{"id": index, "key": None if index % 17 == 0 else index % 7 - 3,
                 "value": None if index % 11 == 0 else (1 << 63) + index,
                 "small": index % 31 - 15,
                 "tag": None if index % 13 == 0 else "λ-" + str(index % 5)}
                for index in range(2053)]
        right_rows = [{"key": key, "right_id": index}
                      for index, key in enumerate((None, -4, -3, -3, -1, 0, 0, 2, 4))]
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("key", pa.int64()),
                            pa.field("value", pa.uint64()), pa.field("small", pa.int16(), nullable=False),
                            pa.field("tag", pa.string())])
        right_schema = pa.schema([pa.field("key", pa.int64()), pa.field("right_id", pa.int64(), nullable=False)])
        with tempfile.TemporaryDirectory(prefix="shardloom-key-domains-") as directory:
            path, right_path = Path(directory) / "left.parquet", Path(directory) / "right.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=257)
            parquet.write_table(pa.Table.from_pylist(right_rows, schema=right_schema), right_path, row_group_size=3)
            frame, right_frame = sl.read_parquet(path, client=client), sl.read_parquet(right_path, client=client)
            relation, right_relation = native.Relation.scan(str(path)), native.Relation.scan(str(right_path))
            for key in ("key", "tag"):
                groups = defaultdict(list)
                for row in rows:
                    groups[row[key]].append(row)
                keys = sorted(groups, key=lambda value: (value is None, value if value is not None else 0))
                wanted = []
                for value in keys:
                    members = groups[value]
                    values = [row["value"] for row in members if row["value"] is not None]
                    wanted.append({key: value, "minimum": min(values), "maximum": max(values),
                                   "total": float(sum(row["small"] for row in members)), "rows": len(members)})
                grouped = frame.group_by(key).agg(minimum="MIN(value)", maximum="MAX(value)",
                                                  total="SUM(small)", rows="COUNT(*)").sort(key, nulls="last")
                typed = relation.aggregate([key], [("min", "value", "minimum"), ("max", "value", "maximum"),
                                                   ("sum", "small", "total"), ("count", None, "rows")])
                typed = typed.sort([(key, False, "last")])
                sql = (f"SELECT {key},MIN(value) AS minimum,MAX(value) AS maximum,SUM(small) AS total,"
                       f"COUNT(*) AS rows FROM '{path}' GROUP BY {key} ORDER BY {key} NULLS LAST")
                with self.subTest(operation="group", key=key):
                    tables = self.all_surfaces(grouped, typed, sql)
                    for table in tables:
                        self.assertEqual(table.to_pylist(), wanted)
                        self.assertEqual(table.schema.field("minimum").type, pa.uint64())
                        self.assertEqual(table.schema.field("maximum").type, pa.uint64())
                        self.assertEqual(table.schema, tables[0].schema)
                with self.subTest(operation="distinct", key=key):
                    projected = relation.project([(key, expression.column(key))])
                    tables = self.all_surfaces(frame.select(key).distinct().sort(key, nulls="last"),
                        projected.aggregate([key], []).sort([(key, False, "last")]),
                        f"SELECT {key} FROM '{path}' GROUP BY {key} ORDER BY {key} NULLS LAST")
                    for table in tables:
                        self.assertEqual(table.to_pylist(), [{key: value} for value in keys])
                        self.assertEqual(table.schema, tables[0].schema)
            wanted = []
            for row in rows:
                matches = [other for other in right_rows if row["key"] is not None and row["key"] == other["key"]]
                wanted.extend({"id": row["id"], "value": row["value"], "right_id": other["right_id"]}
                              for other in matches or [{"right_id": None}])
            joined = frame.join(right_frame, on="key", how="left").select(
                "f.id AS id", "f.value AS value", "d.right_id AS right_id")
            typed = relation.join(right_relation, [("key", "key")],
                [("left", "id", "id"), ("left", "value", "value"), ("right", "right_id", "right_id")], kind="left")
            sql = (f"SELECT f.id AS id,f.value AS value,d.right_id AS right_id FROM '{path}' AS f "
                   f"LEFT JOIN '{right_path}' AS d ON f.key = d.key")
            for table in self.all_surfaces(joined, typed, sql):
                self.assertEqual(table.to_pylist(), wanted)
                self.assertEqual(table.schema.field("value").type, pa.uint64())
                self.assertTrue(table.schema.field("right_id").nullable)

    def test_join_repeated_matches_misses_and_owned_payloads_match_five_surfaces(self):
        import struct
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{"id": index, "key": None if index % 17 == 0 else index % 19 - 4,
                 "value": None if index % 13 == 0 else (-0.0 if index % 3 == 0 else index * .25),
                 "text": None if index % 11 == 0 else f"independent selected text {index} 東京"}
                for index in range(2053)]
        right_rows = [{"key": key, "id": index, "text": f"build {index} λ"}
                      for index, key in enumerate((None, -7, -3, -3, -1, 0, 0, 2, 4, 9, 20))]
        schema = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("key", pa.int16()),
                            pa.field("value", pa.float64()), pa.field("text", pa.string())])
        right_schema = pa.schema([pa.field("key", pa.int16()), pa.field("id", pa.int64(), nullable=False),
                                  pa.field("text", pa.string(), nullable=False)])

        def check(table, wanted, fields):
            self.assertEqual(table.schema, pa.schema(fields))
            actual = table.to_pylist()
            self.assertEqual(actual, wanted)
            for row, expected in zip(actual, wanted):
                if row["value"] is not None:
                    self.assertEqual(struct.pack("!d", row["value"]), struct.pack("!d", expected["value"]))

        with tempfile.TemporaryDirectory(prefix="shardloom-join-reuse-") as directory:
            path, right_path = Path(directory) / "left.parquet", Path(directory) / "right.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path, row_group_size=1021)
            parquet.write_table(pa.Table.from_pylist(right_rows, schema=right_schema), right_path, row_group_size=2)
            source, right_source = native.Relation.scan(str(path)), native.Relation.scan(str(right_path))
            for kind in ("inner", "left", "right", "full", "semi", "anti"):
                columns = [("left", "id", "left_id"), ("left", "value", "value"), ("left", "text", "left_text")]
                fields = [pa.field("left_id", pa.int64(), nullable=kind in ("right", "full")),
                          pa.field("value", pa.float64()), pa.field("left_text", pa.string())]
                order = ["left_id"]
                if kind not in ("semi", "anti"):
                    columns += [("right", "id", "right_id"), ("right", "text", "right_text")]
                    fields += [pa.field("right_id", pa.int64(), nullable=kind in ("left", "full")),
                               pa.field("right_text", pa.string(), nullable=kind in ("left", "full"))]
                    order.append("right_id")
                wanted, matched = [], set()
                def output(left, right):
                    return {alias: (left if side == "left" else right).get(name) for side, name, alias in columns}
                for row in rows:
                    matches = [other for other in right_rows if row["key"] is not None and row["key"] == other["key"]]
                    if kind in ("semi", "anti"):
                        if bool(matches) == (kind == "semi"):
                            wanted.append(output(row, {}))
                    elif matches:
                        wanted.extend(output(row, other) for other in matches)
                        matched.update(other["id"] for other in matches)
                    elif kind in ("left", "full"):
                        wanted.append(output(row, {}))
                if kind in ("right", "full"):
                    wanted.extend(output({}, other) for other in right_rows if other["id"] not in matched)
                wanted.sort(key=lambda row: tuple((row[name] is None, row[name] or 0) for name in order))
                selects = [f"{'f' if side == 'left' else 'd'}.{name} AS {alias}" for side, name, alias in columns]
                dataframe = sl.read_parquet(path, client=client).join(sl.read_parquet(right_path, client=client),
                    on="key", how=kind).select(*selects).sort(*order, nulls="last")
                native_kind = {"semi": "left_semi", "anti": "left_anti"}.get(kind, kind)
                relation = source.join(right_source, [("key", "key")], columns, kind=native_kind)
                relation = relation.sort([(name, False, "last") for name in order])
                sql_kind = {"semi": "LEFT SEMI", "anti": "LEFT ANTI"}.get(kind, kind.upper())
                sql = f"SELECT {','.join(selects)} FROM '{path}' AS f {sql_kind} JOIN '{right_path}' AS d ON f.key=d.key"
                sql += " ORDER BY " + ",".join(f"{name} NULLS LAST" for name in order)
                with self.subTest(kind=kind):
                    for table in self.all_surfaces(dataframe, relation, sql):
                        check(table, wanted, fields)
                if kind == "full":
                    retained_sql, retained_expected, retained_fields = sql, wanted, fields
            producer = native.Session(native.ExecutionResources(128 << 20, 2))
            self.addCleanup(producer.close)
            retained = producer.sql(retained_sql).collect()
            path.unlink()
            right_path.unlink()
            retained_source = retained.as_source()
            reused = producer.sql("SELECT * FROM 'memory://retained' ORDER BY left_id NULLS LAST,right_id NULLS LAST",
                sources=[("memory://retained", retained_source)]).collect()
            del retained_source
            producer.close()
            check(self.table(retained), retained_expected, retained_fields)
            check(self.table(reused), retained_expected, retained_fields)

    def test_stable_bucket_crosses_all_surfaces_without_losing_null_keys(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        from shardloom import functions as f

        pa, exp = self.pa, self.native.Expression
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            path = Path(directory) / "keys.parquet"
            groups = ["猫", None, "", "x", "x:y", "猫"]
            table = pa.table({"g": groups, "n": [-0., 0., None, 0., -0., 0.],
                              "i": [-4, 0, None, 0, -4, 0]})
            calls = [("g", "train"), ("g", "a'b"), ("n", "train"), ("i", "train")]
            # Fixed vectors of the published bucket v1 hash, independent of
            # dictionary order, group size, code nullity and float sign bit.
            expected = {
                "k0": [1308, 1683, 8427, 8345, 3195, 1308],
                "k1": [5355, 5828, 6085, 4422, 3507, 5355],
                "k2": [6705, 6705, 1683, 6705, 6705, 6705],
                "k3": [8544, 4593, 1683, 4593, 8544, 4593],
            }
            for dictionary in (True, False):
                parquet.write_table(table, path, use_dictionary=dictionary, row_group_size=3)
                source = ctx.read_parquet(path)
                typed = self.native.Relation.scan(str(path)).project([
                    (alias, exp.call("stable_bucket", [
                        exp.column(name), exp.literal(10_000), exp.literal(seed),
                    ])) for alias, (name, seed) in zip(expected, calls)
                ])
                frame = source.select(*[
                    f.stable_bucket(name, 10_000, seed).alias(alias)
                    for alias, (name, seed) in zip(expected, calls)
                ])
                sql = ("SELECT stable_bucket(g, 10000, 'train') AS k0, "
                       "stable_bucket(g, 10000, 'a''b') AS k1, "
                       "stable_bucket(n, 10000, 'train') AS k2, "
                       f"stable_bucket(i, 10000, 'train') AS k3 FROM '{path}'")
                for result in self.all_surfaces(frame, typed, sql):
                    self.assertEqual(result.to_pydict(), expected)

    def test_asof_valid_from_matches_all_surfaces_and_ordered_runs(self):
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        # Many future-dated publications before the next valid row. Repeating
        # probes with later and earlier cutoffs must not reuse an answer.
        right = [(1, 0, 0), (1, 0, -1)]
        right.extend((1, i, None if i % 17 == 0 else i + 900) for i in range(1, 800))
        right.extend([(2, 13, 18), (1, 799, 1200), (1, 799, 2000), (1, 799, 1300),
                      (None, 0, 0), (2, None, 1), (1, 800, None), (2, 15, 40)])
        left = [(1, 800), (1, 802), (1, 1321), (1, 801), (1, 0), (1, 999),
                (None, 100), (1, None), (1, 1322), (2, 12), (2, 18), (2, 40), (3, 500)]
        columns = [("left", "id", "observation"), ("right", "id", "feature")]
        with tempfile.TemporaryDirectory(prefix="shardloom-asof-valid-") as directory:
            lpath, rpath, spilldir = (Path(directory) / name for name in ("l.parquet", "r.parquet", "spill"))
            spilldir.mkdir()
            for kind in (pa.int64(), pa.timestamp("ns", "UTC")):
                def ordered(values):
                    return pa.array(values, type=pa.int64()).cast(kind)

                parquet.write_table(pa.table({"id": range(len(left)), "g": [g for g, _ in left],
                                               "t": ordered([t for _, t in left])}), lpath, row_group_size=4)
                parquet.write_table(pa.table({"id": range(len(right)), "g": [g for g, _, _ in right],
                                               "published": ordered([t for _, t, _ in right]),
                                               "start": ordered([t for _, _, t in right]),
                                               "unused": ["opaque"] * len(right)}), rpath, row_group_size=51)
                for exact, limit in [(True, None), (False, 800), (True, 0)]:
                    def pick(group, now):
                        if group is None or now is None:
                            return None
                        candidates = ((sent, index) for index, (g, sent, start) in enumerate(right)
                                      if group == g and sent is not None and start is not None
                                      and start <= now and (sent < now or exact and sent == now)
                                      and (limit is None or now - sent <= limit))
                        return max(candidates, default=(None, None))[1]

                    wanted = [{"observation": i, "feature": pick(g, now)} for i, (g, now) in enumerate(left)]
                    opts = dict(right_valid_from="start", allow_exact_matches=exact, tolerance=limit)
                    frame = sl.read_parquet(lpath, client=client).join_asof(
                        sl.read_parquet(rpath, client=client), left_on="t", right_on="published",
                        by="g", **opts).select("f.id AS observation", "d.id AS feature")
                    typed = native.Relation.scan(str(lpath)).join_asof(
                        native.Relation.scan(str(rpath)), ("t", "published"), columns,
                        by=[("g", "g")], **opts)
                    sql = (f"SELECT f.id AS observation, d.id AS feature FROM '{lpath}' AS f "
                           f"ASOF LEFT JOIN '{rpath}' AS d MATCH_CONDITION (f.t {'>=' if exact else '>'} d.published) "
                           "VALID_FROM d.start ON f.g = d.g")
                    if limit is not None:
                        sql += f" TOLERANCE {limit}"
                    with self.subTest(kind=kind, exact=exact, limit=limit):
                        for result in self.all_surfaces(frame, typed, sql):
                            self.assertEqual(result.to_pylist(), wanted)
                        spill = {"workspace": str(spilldir), "quota_bytes": 64 << 20, "buffer_bytes": 1 << 20}
                        result = frame.collect(check=True, spill=spill)
                        self.assertEqual(result.to_arrow().to_pylist(), wanted)
                        self.assertFalse(result.envelope.fallback.attempted)
                        report = result.envelope
                        self.assertEqual(report.field_int("relational_ordered_join_probe_rows"), len(left))
                        self.assertGreater(report.field_int("relational_ordered_join_lookup_blocks"), 0)
                        self.assertTrue(report.field_bool("relational_spill_owned_cleanup_completed"))
                        self.assertEqual(list(spilldir.iterdir()), [])
            with self.assertRaisesRegex(ValueError, "backward"):
                sl.read_parquet(lpath, client=client).join_asof(
                    sl.read_parquet(rpath, client=client), left_on="t", right_on="published",
                    strategy="forward", right_valid_from="start")

    def test_asof_valid_from_reaches_persisted_runs_and_releases_them(self):
        import pyarrow.parquet as parquet
        import shardloom as sl

        pa = self.pa
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            root = Path(directory)
            path, workspace = root / "history.parquet", root / "runs"
            workspace.mkdir()
            # Force the 1 MiB ordering buffer to spill. Two eligible events
            # have identical publication times in different source batches.
            n = 1536
            published = [i % (n // 2) for i in range(n)]
            starts = [0 if p == 0 else p + n for p in published]
            payload = [str(i).zfill(2200) for i in range(n)]
            parquet.write_table(
                pa.table(dict(published=published, start=starts, label=payload)),
                path, row_group_size=128, use_dictionary=False,
            )
            probes = [800, 900, 801, 1537, 850, 2499]
            frame = ctx.from_arrow_table(pa.table({"t": probes})).join_asof(
                ctx.read_parquet(path), left_on="t", right_on="published", right_valid_from="start",
            ).select("f.t AS t", "d.label AS label")
            result = frame.collect(check=True, spill={
                "workspace": str(workspace), "quota_bytes": 64 << 20, "buffer_bytes": 1 << 20,
            })
            expected = [max((p, i) for i, p in enumerate(published)
                            if p <= t and starts[i] <= t)[1] for t in probes]
            self.assertEqual(result.to_arrow().to_pydict(), {"t": probes, "label": [payload[i] for i in expected]})
            report = result.envelope
            self.assertGreater(report.field_int("relational_spill_runs_written"), 1)
            self.assertTrue(report.field_bool("relational_spill_owned_cleanup_completed"))
            self.assertEqual(report.field_int("relational_ordered_join_match_records"), len(probes))
            self.assertFalse(report.fallback.attempted)
            self.assertEqual(list(workspace.iterdir()), [])

    def test_asof_matches_independent_partition_reference_on_all_five_surfaces(self):
        from decimal import Decimal
        import random
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rng = random.Random(202610290947)
        def make_rows(count):
            return [{"id": index, "key": None if index % 19 == 0 else rng.randrange(-19, 24),
                     "entity": None if index % 17 == 0 else rng.randrange(4),
                     "currency": None if index % 23 == 0 else ("USD" if index % 3 else "EUR"),
                     "price": Decimal(index * 17 - 41).scaleb(-3),
                     "items": None if index % 11 == 0 else [f"selected {index} 東京", None, ""]}
                    for index in range(count)]
        left, right = make_rows(257), make_rows(193)
        # Duplicate keys span physical row groups; source position controls ties.
        right[100].update({name: right[3][name] for name in ("key", "entity", "currency")})
        columns = [("left", "id", "left_id"), ("right", "id", "right_id"),
                   ("right", "price", "price"), ("right", "items", "items")]
        expected_schema = pa.schema([pa.field("left_id", pa.int64(), nullable=False),
            pa.field("right_id", pa.int64()), pa.field("price", pa.decimal128(18, 3)),
            pa.field("items", pa.list_(pa.string()))])

        def reference(strategy, exact, tolerance):
            result = []
            for row in left:
                candidates = []
                if all(row[name] is not None for name in ("key", "entity", "currency")):
                    for position, other in enumerate(right):
                        if other["key"] is None or any(row[name] != other[name] for name in ("entity", "currency")):
                            continue
                        delta = other["key"] - row["key"]
                        if (not exact and delta == 0) or (strategy == "backward" and delta > 0) or (strategy == "forward" and delta < 0):
                            continue
                        if tolerance is not None and abs(delta) > tolerance:
                            continue
                        forward = delta > 0 or strategy == "forward"
                        candidates.append(((abs(delta), forward, position if forward else -position), other))
                selected = min(candidates, key=lambda item: item[0])[1] if candidates else {}
                result.append({"left_id": row["id"], "right_id": selected.get("id"),
                               "price": selected.get("price"), "items": selected.get("items")})
            return result

        with tempfile.TemporaryDirectory(prefix="shardloom-asof-five-") as directory:
            left_path, right_path = Path(directory) / "left.parquet", Path(directory) / "right.parquet"
            for order_index, order_type in enumerate((pa.int64(), pa.timestamp("ns", "America/Chicago"))):
                fields = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("key", order_type),
                    pa.field("entity", pa.int16()), pa.field("currency", pa.string()),
                    pa.field("price", pa.decimal128(18, 3), nullable=False), pa.field("items", pa.list_(pa.string()))])
                for path, rows in ((left_path, left), (right_path, right)):
                    arrays = [pa.array([row[field.name] for row in rows], type=field.type)
                              if field.name != "key" else pa.array([row["key"] for row in rows], type=pa.int64()).cast(order_type)
                              for field in fields]
                    parquet.write_table(pa.Table.from_arrays(arrays, schema=fields), path, row_group_size=17)
                for strategy in ("backward", "forward", "nearest"):
                    for exact in (True, False):
                        for tolerance in (None, 3):
                            kwargs = dict(strategy=strategy, tolerance=tolerance, allow_exact_matches=exact)
                            frame = sl.read_parquet(left_path, client=client).join_asof(
                                sl.read_parquet(right_path, client=client), on="key", by=["entity", "currency"], **kwargs)
                            selects = [f"{'f' if side == 'left' else 'd'}.{name} AS {alias}" for side, name, alias in columns]
                            frame = frame.select(*selects)
                            relation = native.Relation.scan(str(left_path)).join_asof(
                                native.Relation.scan(str(right_path)), ("key", "key"), columns,
                                by=[("entity", "entity"), ("currency", "currency")], **kwargs)
                            if strategy == "nearest":
                                matching = f"NEAREST(f.key,d.key,{str(exact).upper()})"
                            else:
                                comparison = (">" if strategy == "backward" else "<") + ("=" if exact else "")
                                matching = f"f.key {comparison} d.key"
                            sql = (f"SELECT {','.join(selects)} FROM '{left_path}' AS f ASOF LEFT JOIN '{right_path}' AS d "
                                   f"MATCH_CONDITION ({matching}) ON f.entity=d.entity AND f.currency=d.currency")
                            if tolerance is not None:
                                sql += f" TOLERANCE {tolerance}"
                            with self.subTest(order_type=str(order_type), **kwargs):
                                wanted = reference(strategy, exact, tolerance)
                                for table in self.all_surfaces(frame, relation, sql):
                                    self.assertEqual(table.schema, expected_schema)
                                    self.assertEqual(table.to_pylist(), wanted)
                retained = self.session.sql(sql).collect()
                outputs = []
                for fmt, reader in (("vortex", sl.read_vortex), ("parquet", sl.read_parquet),
                                    ("arrow-ipc", sl.read_arrow_ipc)):
                    destination = Path(directory) / f"output-{order_index}.{fmt}"
                    written = frame.write(destination, output_format=fmt, check=True)
                    self.assertFalse(written.envelope.fallback.attempted)
                    self.assertEqual(written.envelope.field("external_engine_invoked"), "false")
                    outputs.append((destination, reader))
                left_path.unlink()
                right_path.unlink()
                for destination, reader in outputs:
                    reopened = reader(destination, client=client).collect(check=True).to_arrow()
                    self.assertEqual(reopened.schema, expected_schema)
                    self.assertEqual(reopened.to_pylist(), wanted)
                # Output and its rich children survive both source deletion and producer close.
                producer = native.Session(native.ExecutionResources(128 << 20, 2))
                reused = producer.sql("SELECT * FROM 'memory://asof'", sources=[("memory://asof", retained.as_source())]).collect()
                producer.close()
                self.assertEqual(self.table(reused).to_pylist(), wanted)
                self.assertEqual(self.table(retained).to_pylist(), wanted)

    def test_asof_rejects_implicit_temporal_conversion_and_invalid_declarations(self):
        import shardloom as sl
        import pyarrow.parquet as parquet
        from shardloom.errors import ShardLoomCommandError

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory(prefix="shardloom-asof-refusals-") as directory:
            paths = [Path(directory) / f"side-{side}.parquet" for side in range(2)]
            for left_type, right_type in [(pa.timestamp("ms", "UTC"), pa.timestamp("us", "UTC")),
                                         (pa.timestamp("us", "UTC"), pa.timestamp("us", "America/Chicago")),
                                         (pa.int64(), pa.float64())]:
                for path, dtype in zip(paths, (left_type, right_type)):
                    parquet.write_table(pa.table({"key": pa.array([1, 2], type=pa.int64()).cast(dtype)}), path)
                relation = native.Relation.scan(str(paths[0])).join_asof(native.Relation.scan(str(paths[1])),
                    ("key", "key"), [("left", "key", "key")])
                frame = sl.read_parquet(paths[0], client=client).join_asof(sl.read_parquet(paths[1], client=client), on="key")
                sql = f"SELECT f.key FROM '{paths[0]}' AS f ASOF JOIN '{paths[1]}' AS d MATCH_CONDITION(f.key>=d.key)"
                arguments = ["sql", "--sql", sql, "--request", "collect", "--bounded", "true",
                             "--memory-bytes", str(128 << 20), "--max-parallelism", "2"]
                actions = (
                    ("typed", RuntimeError, lambda: self.session.plan(relation).collect()),
                    ("sql", RuntimeError, lambda: self.session.sql(sql).collect()),
                    ("dataframe", ShardLoomCommandError, lambda: frame.collect(check=True)),
                    ("workflow", RuntimeError, lambda: self.session.workflow(arguments).collect()),
                )
                for surface, error_type, execute in actions:
                    with self.subTest(surface=surface, left=str(left_type), right=str(right_type)):
                        with self.assertRaisesRegex(error_type, "explicit lossless cast") as raised:
                            execute()
                        if isinstance(raised.exception, ShardLoomCommandError):
                            self.assertFalse(raised.exception.envelope.fallback.attempted)
                        else:
                            self.assertIn("no fallback execution was attempted", str(raised.exception))
                with patch("subprocess.Popen", self.real_popen):
                    cli = sl.ShardLoomClient(binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
                                            transport="subprocess", use_persistent_worker=False,
                                            memory_bytes=128 << 20, max_parallelism=2, timeout=30)
                    try:
                        with self.assertRaisesRegex(ShardLoomCommandError, "explicit lossless cast") as raised:
                            sl.sql(sql, client=cli).collect(check=True)
                        self.assertFalse(raised.exception.envelope.fallback.attempted)
                    finally:
                        cli.close()
            left = sl.read_parquet(paths[0], client=client)
            right = sl.read_parquet(paths[1], client=client)
            for kwargs in ({}, {"on": "key", "strategy": "closest"}, {"on": "key", "tolerance": -1},
                           {"on": "key", "tolerance": True}, {"on": "key", "allow_exact_matches": 1},
                           {"on": "key", "left_by": ["key"], "right_by": []}):
                with self.subTest(kwargs=kwargs):
                    with self.assertRaises((TypeError, ValueError)):
                        left.join_asof(right, **kwargs)

    def test_widened_filter_and_ranked_payload_share_one_plan_across_all_surfaces(self):
        import random
        import pyarrow.parquet as parquet
        import shardloom as sl

        pa, expr = self.pa, self.native.Expression
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False), pa.field("n", pa.int16()),
            pa.field("amount", pa.int64()), pa.field("label", pa.string()),
        ])
        rng = random.Random(120226)
        rows = []
        for index in range(8193):
            # Two interior groups can be pruned. The second sort key is
            # implicit source order, including ties that span those gaps.
            if index // 1025 in (1, 4):
                n = -32000
            else:
                n = None if index % 13 == 0 else rng.choice([-32768, -1, 0, 7, 8, 44, 100, 32767])
            amount = None if index % 11 == 0 else rng.randrange(-37, 38)
            label = None if index % 5 == 3 else rng.choice(["", "s", "wt", "ß", "🚀", "x" * 180])
            rows.append({"id": index, "n": n, "amount": amount, "label": label})

        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            path = Path(directory) / "orders.parquet"
            parquet.write_table(pa.Table.from_pylist(rows, schema=schema), path,
                                row_group_size=1025, use_dictionary=["n", "label"])
            # Only a representable bound can remove the cast. At the two
            # smallest prefixes the source can admit the filter with ranking.
            # An empty selection must finish without opening payload groups.
            for bound, offset, count, invocations in [
                (-32768, 0, 11, 3), (8, 101, 1027, 3), (32767, 615, 64, 3),
                (32768, 1, 1, 2), (-32769, 1, 11, 4), (0, 0, 0, 2),
            ]:
                with self.subTest(bound=bound, offset=offset, count=count):
                    selected = (row for row in rows if row["n"] is not None and row["n"] >= bound)
                    ordered = sorted(selected, key=lambda row: (row["amount"] is None, row["amount"] or 0))
                    expected = ordered[offset:offset + count]
                    frame = ctx.read_parquet(path).filter(sl.col("n").cast("int64") >= bound)
                    source = self.native.Relation.scan(str(path))
                    relation = source.filter(expr.column("n").cast("int64") >= expr.literal(bound))
                    statement = (f"SELECT * FROM '{path}' WHERE {bound} <= CAST(n AS BIGINT) "
                                 f"ORDER BY amount NULLS LAST LIMIT {count} OFFSET {offset}")
                    shape = f"limit{offset}+{count}/sortalSome({offset + count})/filter/batch4"
                    for result in self.all_surfaces(
                            frame.sort("amount", nulls="last").limit(count, offset=offset),
                            relation.sort([("amount", False, "last")]).limit(count, offset=offset),
                            statement, report_checks={
                                "native_source_ranked_sources": "1",
                                "native_source_ranked_selected_rows": "0",
                                "native_source_ranked_payload_rows": "0",
                                "native_source_ranked_payload_group_visits": "0",
                            } if bound == 32768 or count == 0 else None,
                            report_check=lambda get: self.assert_execution_shape(
                                get, invocations, shape, shape)):
                        self.assertTrue(result.schema.equals(schema, check_metadata=False))
                        self.assertEqual(result.to_pylist(), expected)

    def test_ranked_output_reads_once_for_one_and_four_sinks(self):
        if __package__:
            from .native_columnar_fanout_cases import check_ranked_fanout
        else:
            from native_columnar_fanout_cases import check_ranked_fanout
        check_ranked_fanout(self)

    def test_stable_wide_integer_prefix_with_late_winners_across_all_inputs_and_surfaces(self):
        import shardloom as sl
        if __package__:
            from .native_columnar_fanout_cases import wide_prefix_fixture
            from .native_group_dictionary_cases import write_columnar_inputs
        else:
            from native_columnar_fanout_cases import wide_prefix_fixture
            from native_group_dictionary_cases import write_columnar_inputs

        table, wanted = wide_prefix_fixture(self)
        with tempfile.TemporaryDirectory() as root, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            for suffix, path in write_columnar_inputs(self, root, table):
                with self.subTest(format=suffix):
                    source = self.native.Relation.scan(str(path))
                    frame = ctx.read(path).sort("priority", "subrank", descending=True, nulls="first")
                    typed = source.sort([("priority", True, "first"), ("subrank", True, "first")])
                    sql = (f"SELECT * FROM '{path}' ORDER BY priority DESC NULLS FIRST, "
                           "subrank DESC NULLS FIRST LIMIT 37 OFFSET 3")
                    checks = None
                    if suffix == "parquet":
                        # More winners than row groups. Keys stay with the
                        # shared prefix, only winning payload rows cross back.
                        checks = {
                            "native_source_ranked_sources": "1",
                            "native_source_ranked_rank_columns": "2",
                            "native_source_ranked_payload_rows": "40",
                            "native_source_ranked_selected_rows": "40",
                        }
                    tables = self.all_surfaces(frame.limit(37, offset=3), typed.limit(37, offset=3),
                                               sql, report_checks=checks)
                    self.assertEqual(len(tables), 5)
                    for result in tables:
                        self.assertEqual(result.to_pylist(), wanted)

    def test_range_workers_rank_text_payloads_on_all_five_surfaces(self):
        import shardloom as sl
        if __package__:
            from .native_group_dictionary_cases import write_columnar_inputs
        else:
            from native_group_dictionary_cases import write_columnar_inputs

        size = 65539
        keys = [None if i % 101 == 0 else i % 127 for i in range(size)]
        keys[-5:] = [128] * 5
        data = self.pa.table({
            "seq": range(size), "score": keys,
            "label": [None if i % 19 == 0 else f"region/{i}/東京" for i in range(size)],
        })
        order = sorted(range(size), key=lambda i: (keys[i] is None, -(keys[i] or 0)))
        expected = data.take(self.pa.array(order[3:54])).to_pylist()

        def check(get):
            workers = int(get("execution_resource_admitted_max_parallelism"))
            self.assertEqual(int(get("native_relational_source_workers")), workers)
            self.assertEqual(int(get("native_relational_operator_workers")), workers)

        with tempfile.TemporaryDirectory() as root, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            for suffix, path in write_columnar_inputs(self, root, data):
                with self.subTest(format=suffix):
                    frame = ctx.read(path).sort("score", descending=True, nulls="last").limit(51, offset=3)
                    typed = self.native.Relation.scan(str(path)).sort([("score", True, "last")]).limit(51, offset=3)
                    sql = f"SELECT * FROM '{path}' ORDER BY score DESC NULLS LAST LIMIT 51 OFFSET 3"
                    results = self.all_surfaces(frame, typed, sql, report_check=check)
                    self.assertEqual(len(results), 5)
                    for result in results:
                        self.assertEqual(result.to_pylist(), expected)

    def test_unchanged_ordered_prefix_reuses_owned_rows_on_all_five_surfaces(self):
        import shardloom as sl
        import pyarrow.parquet as parquet

        size = 8192
        source = self.pa.table({
            "seq": range(size), "score": [1] * size,
            "payload": [f"segment/{i:05d}/α" for i in range(size)],
        })
        expected = source.slice(1, 3).to_pylist()
        with tempfile.TemporaryDirectory() as folder, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            ipc = Path(folder) / "stable.arrow"
            with self.pa.OSFile(str(ipc), "wb") as stream, self.pa.ipc.new_file(stream, source.schema) as out:
                out.write_table(source, max_chunksize=512)
            paths = [ipc, ipc.with_suffix(".parquet"), ipc.with_suffix(".vortex")]
            parquet.write_table(source, paths[1], row_group_size=512)
            with self.fresh_cli() as cli:
                cli.vortex_prepare(ipc, paths[2], input_format="arrow-ipc", check=True)
            for path in paths:
                with self.subTest(format=path.suffix):
                    frame = ctx.read(path).sort("score", nulls="last").limit(3, offset=1)
                    typed = self.native.Relation.scan(str(path)).sort([("score", False, "last")]).limit(3, offset=1)
                    sql = f"SELECT * FROM '{path}' ORDER BY score NULLS LAST LIMIT 3 OFFSET 1"

                    def check(get):
                        proof = get("local_primitive_native_io_pushdown_proof_basis")
                        fields = dict(token.split("=", 1) for token in proof.replace(";", " ").split() if "=" in token)
                        ranked = path.suffix in {".parquet", ".arrow"}
                        if ranked:
                            self.assertEqual(int(fields["ranked_selected_rows"]), 4)
                            covered = int(fields["native_source_coverage_field_rows"])
                            if covered:
                                # A later operation in this session can borrow the
                                # full key column and all three winning fields.
                                self.assertEqual(path.suffix, ".parquet")
                                self.assertEqual(covered, size + 3 * 512)
                                self.assertEqual(int(fields["native_source_coverage_regions"]), 16)
                                self.assertEqual(int(fields["ranked_rank_read_bytes"]), 0)
                                self.assertEqual(int(fields["ranked_payload_read_bytes"]), 0)
                            self.assertEqual(int(fields["ranked_rank_group_visits"]), 0 if covered else 16)
                            self.assertEqual(int(fields["ranked_payload_group_visits"]), 0 if covered else 1)
                            self.assertEqual(int(fields["ranked_payload_rows"]), 0 if covered else 512)
                        self.assertEqual(int(fields.get("ranked_sources", "0")), int(ranked))
                        self.assertGreater(int(fields["streaming_ordering_prefix_batches"]), 1)
                        self.assertEqual(int(fields["streaming_ordering_prefix_rows_validated"]), size)
                        # Rank keys include the source positions. Only ranked
                        # reads have a separate gather of four payload rows.
                        copies = 2 if ranked else 1
                        self.assertEqual(int(fields["streaming_ordering_batches_detached"]), copies)
                        self.assertEqual(int(fields["streaming_ordering_rows_detached"]), 4 * copies)

                    for result in self.all_surfaces(frame, typed, sql, report_check=check):
                        self.assertEqual(result.to_pylist(), expected)

    def test_rich_bounded_ordering_preserves_values_and_schema_on_all_five_surfaces(self):
        from decimal import Decimal
        import shardloom as sl
        import pyarrow.parquet as parquet

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{
            "id": index,
            "key": None if index % 13 == 0 else (index * 37) % 41 - 20,
            "amount": None if index % 17 == 0 else Decimal(index * 29 - 901).scaleb(-3),
            "payload": None if index % 11 == 0 else {
                "items": [] if index % 5 == 0 else ["λ\0猫" * 16, None, str(index)],
                "label": "text-" + str(index % 7),
            },
            "instant": None if index % 19 == 0 else index * 1_000_003 - 11_000_000,
        } for index in range(2053)]
        schema = pa.schema([
            pa.field("id", pa.int64(), nullable=False),
            pa.field("key", pa.int64()),
            pa.field("amount", pa.decimal128(18, 3)),
            pa.field("payload", pa.struct([
                pa.field("items", pa.list_(pa.string())), pa.field("label", pa.string(), nullable=False)])),
            pa.field("instant", pa.timestamp("us", tz="America/New_York")),
        ])
        source = pa.Table.from_pylist(rows, schema=schema)
        with tempfile.TemporaryDirectory(prefix="shardloom-rich-prefix-") as directory:
            path = Path(directory) / "rich.parquet"
            parquet.write_table(source, path, row_group_size=257)
            for column in ("key", "amount"):
                # Python's stable sort provides the independent row-order oracle.
                positions = sorted(range(len(rows)), key=lambda index: (
                    rows[index][column] is None,
                    rows[index][column] if rows[index][column] is not None else 0))
                for count, offset in ((0, 0), (7, 3), (16_385, 0)):
                    with self.subTest(column=column, count=count, offset=offset):
                        selected = positions[offset:offset + count]
                        expected = source.take(pa.array(selected, type=pa.int64()))
                        frame = sl.read_parquet(path, client=client).sort(column, nulls="last").limit(count, offset=offset)
                        relation = native.Relation.scan(str(path)).sort([(column, False, "last")]).limit(count, offset=offset)
                        statement = f"SELECT * FROM '{path}' ORDER BY {column} NULLS LAST LIMIT {count} OFFSET {offset}"
                        checks = {
                            "native_input_end_observed": "true",
                            "native_input_output_ownership_detached": "true",
                            "native_input_ordering_prefix_rows_validated": str(len(rows) if count <= 16_384 else 0),
                        }
                        for result in self.all_surfaces(frame, relation, statement, checks):
                            self.assertTrue(result.schema.equals(expected.schema, check_metadata=False),
                                            (result.schema, expected.schema))
                            self.assertEqual(result.to_pylist(), expected.to_pylist())

    def test_temporal_calendar_workflows_match_all_five_surfaces(self):
        import shardloom as sl
        import pyarrow.parquet as parquet

        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        zone = pa.timestamp("s", tz="America/New_York")
        inputs = [
            ("instant", zone, [1_710_046_800, 1_730_606_400, None]),
            ("span", pa.duration("s"), [86_400, 86_400, None]),
            ("naive", pa.timestamp("s"), [0, 0, None]),
            ("date", pa.date64(), [1_706_659_200_000, 1_706_659_200_000, None]),
        ]
        table = pa.Table.from_arrays([pa.array(values, type=kind) for _, kind, values in inputs],
                                    names=[name for name, _, _ in inputs])
        expected = [
            ("hour", pa.int64(), [0, 0, None]),
            ("day", zone, [1_710_046_800, 1_730_606_400, None]),
            ("calendar", zone, [1_710_129_600, 1_730_696_400, None]),
            ("fixed", zone, [1_710_133_200, 1_730_692_800, None]),
            ("back", zone, [1_709_960_400, 1_730_520_000, None]),
            ("elapsed", pa.duration("s"), [82_800, 90_000, None]),
            ("utc", pa.timestamp("s", tz="UTC"), [1_710_046_800, 1_730_606_400, None]),
            ("civil", pa.timestamp("s"), [1_710_028_800, 1_730_592_000, None]),
            ("assigned", zone, [18_000, 18_000, None]),
            ("month", pa.date64(), [1_709_164_800_000, 1_709_164_800_000, None]),
        ]
        c = sl.col("instant")
        expressions = [
            c.temporal_extract("hour"), c.temporal_trunc("day"), c.calendar_add_days(1),
            c.temporal_add_duration(sl.col("span")), c.temporal_sub_duration(sl.col("span")),
            c.calendar_add_days(1).timestamp_difference(c), c.timestamp_convert_timezone("UTC"),
            c.timestamp_remove_timezone(), sl.col("naive").timestamp_assign_timezone("America/New_York"),
            sl.col("date").calendar_add_months(1, month_end="clamp"),
        ]
        n = expr.column("instant")
        typed = [
            expr.call("temporal_extract", [n, expr.literal("hour")]),
            expr.call("temporal_trunc", [n, expr.literal("day")]),
            expr.call("calendar_add_days", [n, expr.literal(1)]),
            expr.call("temporal_add_duration", [n, expr.column("span")]),
            expr.call("temporal_sub_duration", [n, expr.column("span")]),
            expr.call("timestamp_difference", [expr.call("calendar_add_days", [n, expr.literal(1)]), n]),
            expr.call("timestamp_convert_timezone", [n, expr.literal("UTC")]),
            expr.call("timestamp_remove_timezone", [n]),
            expr.call("timestamp_assign_timezone", [expr.column("naive"), expr.literal("America/New_York")]),
            expr.call("calendar_add_months", [expr.column("date"), expr.literal(1), expr.literal("clamp")]),
        ]
        sql_expressions = [
            "temporal_extract(instant,'hour')", "temporal_trunc(instant,'day')", "calendar_add_days(instant,1)",
            "temporal_add_duration(instant,span)", "temporal_sub_duration(instant,span)",
            "timestamp_difference(calendar_add_days(instant,1),instant)",
            "timestamp_convert_timezone(instant,'UTC')", "timestamp_remove_timezone(instant)",
            "timestamp_assign_timezone(naive,'America/New_York')", "calendar_add_months(date,1,'clamp')",
        ]
        with tempfile.TemporaryDirectory(prefix="shardloom-temporal-surfaces-") as directory:
            for empty in (False, True):
                data = table.slice(0, 0) if empty else table
                for fmt, reader in (("vortex", sl.read_vortex), ("parquet", sl.read_parquet),
                                    ("arrow_ipc", sl.read_arrow_ipc)):
                    with self.subTest(empty=empty, format=fmt):
                        extension = "arrow" if fmt == "arrow_ipc" else fmt
                        path = Path(directory) / f"input-{empty}.{extension}"
                        if fmt == "vortex":
                            source = session.from_arrow(data)
                            session.plan(native.Relation.scan("memory://temporal"),
                                sources=[("memory://temporal", source)]).write(path, "write_vortex")
                        elif fmt == "parquet":
                            parquet.write_table(data, path, row_group_size=1)
                        else:
                            with pa.OSFile(str(path), "wb") as output, pa.ipc.new_file(output, data.schema) as writer:
                                writer.write_table(data)
                        frame = reader(path, client=client).select(*[
                            expression.alias(name) for (name, _, _), expression in zip(expected, expressions, strict=True)])
                        relation = native.Relation.scan(str(path)).project([
                            (name, expression) for (name, _, _), expression in zip(expected, typed, strict=True)])
                        statement = "SELECT " + ",".join(
                            f"{expression} AS {name}" for (name, _, _), expression in zip(expected, sql_expressions, strict=True)
                        ) + f" FROM '{path}'"
                        # PyArrow writes second timestamps as Parquet milliseconds.
                        # Preserve that stored unit and the original zone, without
                        # reinterpreting its integer payload as seconds.
                        checks = expected
                        if fmt == "parquet":
                            checks = [(name, pa.timestamp("ms", tz=kind.tz) if pa.types.is_timestamp(kind)
                                       else pa.duration("ms") if name == "elapsed" else kind,
                                       [None if value is None else value * 1000 for value in values]
                                       if pa.types.is_timestamp(kind) or name == "elapsed" else values)
                                      for name, kind, values in expected]
                        for result in self.all_surfaces(frame, relation, statement):
                            self.assertEqual(result.column_names, [name for name, _, _ in expected])
                            for name, kind, values in checks:
                                self.assertEqual(result.schema.field(name).type, kind)
                                self.assertEqual(result[name].cast(pa.int64()).to_pylist(), [] if empty else values, name)

    def test_temporal_text_casts_preserve_whitespace_on_all_five_surfaces(self):
        import shardloom as sl

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        source = pa.table({
            "day": [" \t1970-01-02\r", "\u20031969-12-31\u00a0", None],
            "instant": [" \n1970-01-01T00:00:00.000001Z\t", "\u20031969-12-31T23:59:59.999999Z\u00a0", None],
            "bad": ["1970- 01-01", "1970-01-01T00: 00:00Z", " \t"],
        })
        declarations = [
            ("day", "date32", False, [1, -1, None]),
            ("day", "date32", True, [1, -1, None]),
            ("instant", "timestamp_micros", False, [1, -1, None]),
            ("instant", "timestamp_micros", True, [1, -1, None]),
            ("bad", "date32", True, [None, None, None]),
            ("bad", "timestamp_micros", True, [None, None, None]),
        ]
        with tempfile.TemporaryDirectory(prefix="shardloom-temporal-text-") as directory:
            path = Path(directory) / "source.arrow"
            with pa.OSFile(str(path), "wb") as output, pa.ipc.new_file(output, source.schema) as writer:
                writer.write_table(source)
            frame = sl.read_arrow_ipc(path, client=client).select(*[
                (sl.col(column).try_cast(kind) if tolerant else sl.col(column).cast(kind)).alias(f"v{index}")
                for index, (column, kind, tolerant, _) in enumerate(declarations)
            ])
            relation = native.Relation.scan(str(path)).project([
                (f"v{index}", native.Expression.column(column).cast(kind, tolerant=tolerant))
                for index, (column, kind, tolerant, _) in enumerate(declarations)
            ])
            statement = "SELECT " + ",".join(
                f"{'TRY_CAST' if tolerant else 'CAST'}({column} AS {kind}) AS v{index}"
                for index, (column, kind, tolerant, _) in enumerate(declarations)
            ) + f" FROM '{path}'"
            for result in self.all_surfaces(frame, relation, statement):
                for index, (_, kind, _, expected) in enumerate(declarations):
                    physical = pa.int32() if kind == "date32" else pa.int64()
                    self.assertEqual(result[f"v{index}"].cast(physical).to_pylist(), expected)

    def test_temporal_python_rows_batches_and_retained_arrow_keep_exact_ticks(self):
        import shardloom as sl
        from shardloom import types as t
        from shardloom.errors import ShardLoomError

        pa = self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        declarations = [("date64", t.date64(), pa.date64(), -86_400_000, 86_400_000)]
        for unit in ("s", "ms", "us", "ns"):
            time_type = pa.time32(unit) if unit in ("s", "ms") else pa.time64(unit)
            declarations += [(f"time_{unit}", t.time(unit), time_type, 0, 1),
                (f"stamp_{unit}", t.timestamp(unit), pa.timestamp(unit), -(1 << 63), (1 << 63) - 1),
                (f"duration_{unit}", t.duration(unit), pa.duration(unit), -(1 << 63), (1 << 63) - 1)]
        declarations.append(("zoned", t.timestamp("ns", "America/New_York"),
                             pa.timestamp("ns", "America/New_York"), -1, 1))
        schema = {name: declared for name, declared, _, _, _ in declarations}
        rows = [{name: values[index] for name, _, _, *values in declarations} for index in (0, 1)]
        rows.append(dict.fromkeys(schema))
        for frame in (sl.from_rows(rows, schema=schema, client=client),
                      sl.from_batches([rows[:1], rows[1:]], schema=schema, client=client, streaming=True)):
            result = frame.collect(check=True)
            self.assertFalse(result.envelope.fallback.attempted)
            table = result.to_arrow()
            for name, _, kind, low, high in declarations:
                self.assertEqual(table.schema.field(name).type, kind)
                physical = pa.int32() if pa.types.is_time32(kind) else pa.int64()
                self.assertEqual(table[name].cast(physical).to_pylist(), [low, high, None], name)
        for name, value in (("date64", 1), ("time_ns", 86_400_000_000_000)):
            with self.subTest(invalid=name), self.assertRaises((ValueError, ShardLoomError)):
                sl.from_rows([{name: value}], schema={name: schema[name]}, client=client).collect(check=True)

    def test_temporal_nested_null_parents_persist_exact_types_and_ticks(self):
        import shardloom as sl
        from shardloom import types as t

        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        fields = {"date32": t.date32(), "date64": t.date64()}
        low = {"date32": -(1 << 31), "date64": -9_223_372_036_828_800_000}
        high = {"date32": (1 << 31) - 1, "date64": 9_223_372_036_828_800_000}
        for unit, scale in (("s", 1), ("ms", 1000), ("us", 1_000_000), ("ns", 1_000_000_000)):
            fields[f"time_{unit}"] = t.time(unit)
            low[f"time_{unit}"], high[f"time_{unit}"] = 0, 86_400 * scale - 1
            for name, declared in (("stamp", t.timestamp(unit)), ("span", t.duration(unit))):
                fields[f"{name}_{unit}"] = declared
                low[f"{name}_{unit}"], high[f"{name}_{unit}"] = -(1 << 63), (1 << 63) - 1
        fields["zoned"] = t.timestamp("ns", "America/New_York")
        low["zoned"], high["zoned"] = -1, 1
        schema = {"record": t.struct(fields), "spans": t.list_(t.duration("ns")),
                  "fixed": t.fixed_size_list(t.timestamp("ns", "America/New_York"), 2)}
        rows = [
            {"record": low, "spans": [-1, None, (1 << 63) - 1], "fixed": [-1, 1]},
            {"record": None, "spans": None, "fixed": None},
            {"record": dict.fromkeys(fields), "spans": [], "fixed": [None, None]},
            {"record": high, "spans": [-(1 << 63)], "fixed": [0, None]},
        ]
        frame = sl.from_rows(rows, schema=schema, client=client)
        result = frame.collect(check=True)
        self.assertEqual(result.result_schema, tuple(schema.items()))
        self.assertEqual(result.result_rows, tuple(rows))
        with tempfile.TemporaryDirectory(prefix="shardloom-temporal-nested-") as directory:
            for fmt, reader in (("vortex", sl.read_vortex), ("parquet", sl.read_parquet),
                                ("arrow-ipc", sl.read_arrow_ipc)):
                with self.subTest(format=fmt):
                    path = Path(directory) / f"nested.{fmt}"
                    written = frame.write(path, output_format=fmt, check=True)
                    self.assertFalse(written.envelope.fallback.attempted)
                    reopened = reader(path, client=client).collect(check=True)
                    self.assertEqual(reopened.result_schema, tuple(schema.items()))
                    self.assertEqual(reopened.result_rows, tuple(rows))

    def test_temporal_bad_streamed_values_preserve_destination_and_zone_admission(self):
        import shardloom as sl
        from shardloom.errors import ShardLoomError

        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory(prefix="shardloom-temporal-validation-") as directory:
            target = Path(directory) / "prior.vortex"
            for name, invalid in (("date64", 1), ("time(s)", -1), ("time(ns)", 86_400_000_000_000)):
                demanded = []
                def batches():
                    demanded.append("valid")
                    yield [{"value": 0}]
                    demanded.append("invalid")
                    yield [{"value": invalid}]
                frame = sl.from_batches(batches, schema={"value": name}, client=client, streaming=True).limit(1)
                target.write_bytes(b"preserve existing destination")
                with self.subTest(dtype=name), self.assertRaises((ValueError, ShardLoomError)):
                    frame.write_vortex(target, check=True)
                self.assertEqual(demanded, [])
                self.assertEqual(target.read_bytes(), b"preserve existing destination")
                target.unlink()
                demanded.clear()
                destination = Path(directory) / f"rejected-{name}.vortex"
                with self.subTest(dtype=name, destination="new"), self.assertRaises((ValueError, ShardLoomError)):
                    frame.write_vortex(destination, check=True)
                self.assertEqual(demanded, ["valid", "invalid"])
                self.assertFalse(destination.exists())
                self.assertEqual(list(Path(directory).iterdir()), [])
            with self.assertRaises((ValueError, ShardLoomError)):
                sl.from_rows([{"value": 0}], schema={"value": "timestamp(ns,No/Such_Zone)"},
                             client=client).collect(check=True)
            # A rejected value must not poison the session's later operations.
            self.assertEqual(sl.from_rows([{"value": 0}], schema={"value": "duration(ns)"},
                                         client=client).collect(check=True).result_rows, ({"value": 0},))

    def test_grouping_sets_match_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet

        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{"id": i, "fund": ["A", "A", "B", None][i % 4],
                 "currency": ["USD", "EUR", "JPY"][i % 3], "value": i % 7,
                 "keep": None if i % 5 == 0 else i % 2 == 0, "unused": "not requested"}
                for i in range(19)]
        schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
            pa.field("fund", pa.string()), pa.field("currency", pa.string(), nullable=False),
            pa.field("value", pa.uint64(), nullable=False), pa.field("keep", pa.bool_()),
            pa.field("unused", pa.string(), nullable=False)])
        expected_schema = pa.schema([pa.field("fund", pa.string()), pa.field("currency", pa.string()),
            pa.field("mask", pa.uint64(), nullable=False), pa.field("n", pa.uint64(), nullable=False),
            pa.field("observed", pa.uint64(), nullable=False), pa.field("total", pa.float64()),
            pa.field("variance", pa.float64()), pa.field("items", pa.list_(pa.field("item", pa.uint64(), nullable=False)))])

        def reference(sets, empty):
            result = []
            for keys in sets:
                groups = {(): []} if not keys else {}
                for row in ([] if empty else rows):
                    groups.setdefault(tuple(row[key] for key in keys), []).append(row)
                for key, values in groups.items():
                    group = dict(zip(keys, key))
                    chosen = [row["value"] for row in reversed(values) if row["keep"] is True]
                    mean = Fraction(sum(chosen), len(chosen)) if chosen else Fraction(0)
                    variance = float(sum((Fraction(value) - mean) ** 2 for value in chosen) / len(chosen)) if chosen else None
                    result.append({"fund": group.get("fund"), "currency": group.get("currency"),
                        "mask": (2 if "fund" not in keys else 0) + (1 if "currency" not in keys else 0),
                        "n": len(values), "observed": sum(row["fund"] is not None for row in values),
                        "total": float(sum(chosen)) if chosen else None, "variance": variance,
                        "items": chosen or None})
            return sorted(result, key=lambda row: (row["mask"], row["fund"] is None, row["fund"] or "",
                                                   row["currency"] is None, row["currency"] or ""))

        with tempfile.TemporaryDirectory(prefix="shardloom-grouping-sets-") as directory:
            table = pa.Table.from_pylist(rows, schema=schema)
            for fmt in ("vortex", "parquet"):
                path = Path(directory) / f"input.{fmt}"
                if fmt == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://grouping-sets"),
                        sources=[("memory://grouping-sets", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=2)
                read = sl.read_vortex if fmt == "vortex" else sl.read_parquet
                full, fund, currency, total = ["fund", "currency"], ["fund"], ["currency"], []
                cases = [("sets", [full, fund, total, fund], False),
                         ("rollup", [full, fund, total], False),
                         ("cube", [full, fund, currency, total], False),
                         ("distinct", [full, fund, total], False),
                         ("empty", [full, total, total], True)]
                for kind, sets, empty in cases:
                    base = read(path, client=client)
                    typed = native.Relation.scan(str(path))
                    if empty:
                        base = base.filter(f.col("id") < 0)
                        typed = typed.filter(native.Expression.column("id") < native.Expression.literal(0))
                    if kind in {"rollup", "cube"}:
                        grouped = getattr(base, kind)("fund", "currency")
                        clause = f"{kind.upper()}(fund,currency)"
                    else:
                        declared_sets = [full, fund, total, fund] if kind == "distinct" else sets
                        grouped = base.grouping_sets(*declared_sets, distinct=kind == "distinct")
                        clause = ("DISTINCT " if kind == "distinct" else "") + "GROUPING SETS(" + ",".join("(" + ",".join(keys) + ")" for keys in declared_sets) + ")"
                    frame = grouped.agg(mask=f.grouping_id("fund", "currency"), n=f.count(),
                        observed=f.count("fund"), total=f.sum("value").filter(f.col("keep")),
                        variance=f.var_pop("value").filter(f.col("keep")),
                        items=f.list("value", order_by=[("id", True, "last")]).filter(f.col("keep")))
                    frame = frame.sort("mask", "fund", "currency", nulls="last")
                    relation = typed.aggregate(["fund", "currency"], [
                        native.AggregateMeasure("count", None, "n"), native.AggregateMeasure("count", "fund", "observed"),
                        native.AggregateMeasure("sum", "value", "total", filter_column="keep"),
                        native.AggregateMeasure("var_pop", "value", "variance", filter_column="keep"),
                        native.AggregateMeasure("list", "value", "items", filter_column="keep", order_by=[("id", True, "last")])],
                        grouping_sets=sets, grouping_indicators=[("mask", ["fund", "currency"])])
                    relation = relation.sort([(name, False, "last") for name in ("mask", "fund", "currency")])
                    sql = ("SELECT fund,currency,GROUPING_ID(fund,currency) AS mask,COUNT(*) AS n,COUNT(fund) AS observed,"
                           "SUM(value) FILTER (WHERE keep) AS total,VAR_POP(value) FILTER (WHERE keep) AS variance,"
                           f"LIST(value ORDER BY id DESC NULLS LAST) FILTER (WHERE keep) AS items FROM '{path}'"
                           + (" WHERE id < 0" if empty else "") + f" GROUP BY {clause} ORDER BY mask,fund NULLS LAST,currency NULLS LAST")
                    wanted = pa.Table.from_pylist(reference(sets, empty), schema=expected_schema)
                    demand = {"native_source_demand_projected_columns": "5", "native_source_demand_available_columns": "6"} if fmt == "parquet" else None
                    for actual in self.all_surfaces(frame, relation, sql, demand):
                        self.assertEqual(actual.schema, wanted.schema)
                        self.assertEqual(actual.num_rows, wanted.num_rows)
                        for got, expected in zip(actual.to_pylist(), wanted.to_pylist()):
                            if expected["variance"] is not None:
                                self.assertAlmostEqual(got["variance"], expected["variance"], delta=2e-12 * max(1, abs(expected["variance"])))
                                got["variance"] = expected["variance"]
                            self.assertEqual(got, expected, (fmt, kind))

    def test_aggregate_filters_match_all_five_surfaces(self):
        if __package__:
            from .native_aggregate_filter_cases import check_aggregate_filters
        else:
            from native_aggregate_filter_cases import check_aggregate_filters
        check_aggregate_filters(self)

    def test_statistical_reductions_match_exact_reference_on_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet
        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        a, b = 1 << 60, -(1 << 59)
        values = [(0, a + 1, b + 2), (0, a + 2, b + 1), (0, a + 3, b + 4),
                  (0, a + 4, b + 3), (0, None, b + 100), (0, a + 99, None),
                  (1, None, b), (1, None, None), (2, a, b),
                  (3, a + 7, b), (3, a + 7, b + 1)]
        rows = [{"fund": group, "number": x, "paired": y, "unused": "unrequested payload"}
                for group, x, y in values]
        schema = pa.schema([pa.field("fund", pa.uint8(), nullable=False),
                            pa.field("number", pa.uint64()), pa.field("paired", pa.int64()),
                            pa.field("unused", pa.string(), nullable=False)])
        table = pa.Table.from_pylist(rows, schema=schema)
        expected = [{"fund": group, **statistical_reference([row for row in rows if row["fund"] == group])}
                    for group in range(4)]
        names = tuple(name for name in expected[0] if name != "fund")
        with tempfile.TemporaryDirectory(prefix="shardloom-statistical-surfaces-") as directory:
            for format in ("vortex", "parquet"):
                path = Path(directory) / f"input.{format}"
                if format == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://statistics"),
                                 sources=[("memory://statistics", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=3)
                read = sl.read_vortex if format == "vortex" else sl.read_parquet
                frame = read(path, client=client).group_by("fund").agg(
                    var_pop=f.var_pop("number"), var_samp=f.variance("number"),
                    stddev_pop=f.stddev_pop("number"), stddev_samp=f.std("number"),
                    covar_pop=f.covar_pop("number", "paired"),
                    covar_samp=f.covar_samp("number", "paired"), corr=f.corr("number", "paired"),
                ).sort("fund")
                measures = [(name, "number", name) for name in names[:4]] + [
                    sl.native.AggregateMeasure(name, "number", name, secondary_column="paired")
                    for name in names[4:]]
                relation = native.Relation.scan(str(path)).aggregate(["fund"], measures).sort([("fund", False, None)])
                projection = ",".join(f"{name.upper()}(number{',paired' if name in names[4:] else ''}) AS {name}"
                                      for name in names)
                statement = f"SELECT fund,{projection} FROM '{path}' GROUP BY fund ORDER BY fund"
                for surface, actual in zip(("dataframe", "typed", "python_sql", "workflow", "cli_sql"),
                                           self.all_surfaces(frame, relation, statement)):
                    with self.subTest(format=format, surface=surface):
                        self.assertEqual(actual.column_names, ["fund", *names])
                        for name in names:
                            self.assertEqual(actual.schema.field(name).type, pa.float64())
                            self.assertTrue(actual.schema.field(name).nullable)
                        self.assertEqual(actual.num_rows, len(expected))
                        for observed, reference in zip(actual.to_pylist(), expected):
                            self.assertEqual(observed["fund"], reference["fund"])
                            for name in names:
                                if reference[name] is None:
                                    self.assertIsNone(observed[name], name)
                                else:
                                    self.assertAlmostEqual(observed[name], reference[name],
                                        delta=1e-12 * max(1.0, abs(reference[name])), msg=name)

    def test_statistical_windows_match_exact_frames_on_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet
        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{"id": index, "fund": index // 3,
                 "number": None if x is None else (1 << 60) + x, "paired": y}
                for index, (x, y) in enumerate([(1, 4), (3, None), (5, 8), (2, 9), (None, 10), (6, 7)])]
        schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
                            pa.field("fund", pa.uint8(), nullable=False),
                            pa.field("number", pa.uint64()), pa.field("paired", pa.int64())])
        names = tuple(statistical_reference(rows))
        with tempfile.TemporaryDirectory(prefix="shardloom-statistical-windows-") as directory:
            for format in ("vortex", "parquet"):
                path = Path(directory) / f"input.{format}"
                table = pa.Table.from_pylist(rows, schema=schema)
                if format == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://windows"),
                                 sources=[("memory://windows", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=2)
                for exclusion in ("no_others", "current_row"):
                    spec = sl.Window.partition_by("fund").order_by("id").rows_between(-1, 0).exclude(exclusion)
                    expressions = [(getattr(f, name)("number", "paired") if name in names[4:]
                                    else getattr(f, name)("number")).over(spec).alias(name) for name in names]
                    read = sl.read_vortex if format == "vortex" else sl.read_parquet
                    frame = read(path, client=client).select("id", *expressions).sort("id")
                    typed_frame = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
                        native.Expression.literal(1))), ("current_row", None), exclusion=exclusion)
                    relation = native.Relation.scan(str(path)).window(["id"], [
                        native.WindowExpression(name, name, source_column="number",
                            secondary_column="paired" if name in names[4:] else None,
                            partition_by=["fund"], order_by=[("id", False, None)], frame=typed_frame)
                        for name in names]).sort([("id", False, None)])
                    projection = ",".join(str(expression) for expression in expressions)
                    statement = f"SELECT id,{projection} FROM '{path}' ORDER BY id"
                    expected = [{"id": row["id"], **statistical_reference([
                        other for other in rows if other["fund"] == row["fund"]
                        and row["id"] - 1 <= other["id"] <= row["id"]
                        and (exclusion == "no_others" or other["id"] != row["id"])])} for row in rows]
                    for surface, actual in zip(("dataframe", "typed", "python_sql", "workflow", "cli_sql"),
                                               self.all_surfaces(frame, relation, statement)):
                        with self.subTest(format=format, exclusion=exclusion, surface=surface):
                            self.assertEqual(actual.column_names, ["id", *names])
                            self.assertEqual(actual.num_rows, len(expected))
                            for name in names:
                                self.assertEqual(actual.schema.field(name).type, pa.float64())
                                self.assertTrue(actual.schema.field(name).nullable)
                            for observed, reference in zip(actual.to_pylist(), expected):
                                self.assertEqual(observed["id"], reference["id"])
                                for name in names:
                                    if reference[name] is None:
                                        self.assertIsNone(observed[name], name)
                                    else:
                                        self.assertAlmostEqual(observed[name], reference[name], places=12, msg=name)

    def test_statistical_scaled_results_match_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet

        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        deltas = (1e-200, 2.0**1000, 2.0**-500)
        paired_deltas = (-1e-200, 2.0**-1000, 2.0**-572)
        rows = []
        for fund, (number, paired) in enumerate(zip(deltas, paired_deltas)):
            rows.extend([
                {"id": 2 * fund, "fund": fund, "number": 0.0, "paired": 0.0},
                {"id": 2 * fund + 1, "fund": fund, "number": number, "paired": paired},
            ])
        schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
                            pa.field("fund", pa.uint8(), nullable=False),
                            pa.field("number", pa.float64()), pa.field("paired", pa.float64())])
        grouped_expected = []
        for fund, (number, paired) in enumerate(zip(deltas, paired_deltas)):
            grouped_expected.append({
                "fund": fund,
                "deviation": abs(number) / 2,
                "covariance": float(Fraction.from_float(number) * Fraction.from_float(paired) / 4),
                "correlation": -1.0 if fund == 0 else 1.0,
            })
        output_names = ("deviation", "covariance", "correlation")

        def compare_number(actual, expected, name):
            if expected is None:
                self.assertIsNone(actual, name)
            elif expected == 0:
                self.assertEqual(actual, expected, name)
            else:
                self.assertLessEqual(abs(actual / expected - 1.0), 1e-12, name)

        with tempfile.TemporaryDirectory(prefix="shardloom-statistical-scaled-") as directory:
            table = pa.Table.from_pylist(rows, schema=schema)
            for format in ("vortex", "parquet"):
                path = Path(directory) / f"input.{format}"
                if format == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://scaled-statistics"),
                                 sources=[("memory://scaled-statistics", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=1)
                read = sl.read_vortex if format == "vortex" else sl.read_parquet
                frame = read(path, client=client).group_by("fund").agg(
                    deviation=f.stddev_pop("number"),
                    covariance=f.covar_pop("number", "paired"),
                    correlation=f.corr("number", "paired"),
                ).sort("fund")
                measures = [
                    ("stddev_pop", "number", "deviation"),
                    sl.native.AggregateMeasure("covar_pop", "number", "covariance",
                                               secondary_column="paired"),
                    sl.native.AggregateMeasure("corr", "number", "correlation",
                                               secondary_column="paired"),
                ]
                relation = native.Relation.scan(str(path)).aggregate(["fund"], measures).sort(
                    [("fund", False, None)])
                statement = (f"SELECT fund,STDDEV_POP(number) AS deviation,"
                             f"COVAR_POP(number,paired) AS covariance,CORR(number,paired) AS correlation "
                             f"FROM '{path}' GROUP BY fund ORDER BY fund")
                for surface, actual in zip(("dataframe", "typed", "python_sql", "workflow", "cli_sql"),
                                           self.all_surfaces(frame, relation, statement)):
                    with self.subTest(format=format, surface=surface, operation="grouped"):
                        self.assertEqual(actual.column_names, ["fund", *output_names])
                        self.assertEqual(actual.num_rows, len(grouped_expected))
                        for name in output_names:
                            self.assertEqual(actual.schema.field(name).type, pa.float64())
                            self.assertTrue(actual.schema.field(name).nullable)
                        for observed, expected in zip(actual.to_pylist(), grouped_expected):
                            self.assertEqual(observed["fund"], expected["fund"])
                            for name in output_names:
                                compare_number(observed[name], expected[name], name)

                spec = sl.Window.partition_by("fund").order_by("id").rows_between(-1, 0)
                expressions = [f.stddev_pop("number").over(spec).alias("deviation"),
                               f.covar_pop("number", "paired").over(spec).alias("covariance"),
                               f.corr("number", "paired").over(spec).alias("correlation")]
                frame = read(path, client=client).select("id", "fund", *expressions).sort("id")
                typed_frame = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
                    native.Expression.literal(1))), ("current_row", None))
                relation = native.Relation.scan(str(path)).window(["id", "fund"], [
                    native.WindowExpression("stddev_pop", "deviation", source_column="number",
                        partition_by=["fund"], order_by=[("id", False, None)], frame=typed_frame),
                    native.WindowExpression("covar_pop", "covariance", source_column="number",
                        secondary_column="paired", partition_by=["fund"],
                        order_by=[("id", False, None)], frame=typed_frame),
                    native.WindowExpression("corr", "correlation", source_column="number",
                        secondary_column="paired", partition_by=["fund"],
                        order_by=[("id", False, None)], frame=typed_frame),
                ]).sort([("id", False, None)])
                statement = (f"SELECT id,fund,{','.join(map(str, expressions))} "
                             f"FROM '{path}' ORDER BY id")
                expected_windows = []
                for fund in range(len(deltas)):
                    expected_windows.extend([
                        {"id": 2 * fund, "fund": fund, "deviation": 0.0,
                         "covariance": 0.0, "correlation": None},
                        {"id": 2 * fund + 1, "fund": fund, **grouped_expected[fund]},
                    ])
                for surface, actual in zip(("dataframe", "typed", "python_sql", "workflow", "cli_sql"),
                                           self.all_surfaces(frame, relation, statement)):
                    with self.subTest(format=format, surface=surface, operation="window"):
                        self.assertEqual(actual.column_names, ["id", "fund", *output_names])
                        self.assertEqual(actual.num_rows, len(expected_windows))
                        for name in output_names:
                            self.assertEqual(actual.schema.field(name).type, pa.float64())
                            self.assertTrue(actual.schema.field(name).nullable)
                        for observed, expected in zip(actual.to_pylist(), expected_windows):
                            self.assertEqual(observed["id"], expected["id"])
                            self.assertEqual(observed["fund"], expected["fund"])
                            for name in output_names:
                                compare_number(observed[name], expected[name], name)

    def test_distinct_additive_grouped_and_windows_match_all_five_surfaces(self):
        from decimal import Decimal
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet
        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        for helper in (f.sum, f.avg, f.mean):
            with self.assertRaises(TypeError):
                helper("value", distinct=1)
        with tempfile.TemporaryDirectory(prefix="shardloom-distinct-additive-") as directory:
            for decimal in (False, True):
                rows = [{"id": index, "fund": 0 if index < 6 else 1 if index < 8 else 2,
                         "value": None if value is None else Decimal(value) / 100 if decimal else value}
                        for index, value in enumerate((3, 3, -3, 3, None, -3, 12, 12, None))]
                schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
                                    pa.field("fund", pa.uint8(), nullable=False),
                                    pa.field("value", pa.decimal128(10, 2) if decimal else pa.int64())])
                def reference(selected):
                    values = {row["value"] for row in selected if row["value"] is not None}
                    total = sum(values) if values else None
                    average = total / len(values) if values else None
                    if not decimal and total is not None:
                        total, average = float(total), float(average)
                    return {"total": total, "average": average, "distinct": len(values)}
                for format in ("vortex", "parquet"):
                    path = Path(directory) / f"input-{decimal}.{format}"
                    table = pa.Table.from_pylist(rows, schema=schema)
                    if format == "vortex":
                        source = session.from_arrow(table)
                        session.plan(native.Relation.scan("memory://distinct"),
                                     sources=[("memory://distinct", source)]).write(path, "write_vortex")
                    else:
                        parquet.write_table(table, path, row_group_size=2)
                    read = sl.read_vortex if format == "vortex" else sl.read_parquet
                    frame = read(path, client=client).group_by("fund").agg(
                        total=f.sum("value", distinct=True), average=f.mean_distinct("value"),
                        distinct=f.count_distinct("value")).sort("fund")
                    relation = native.Relation.scan(str(path)).aggregate(["fund"], [
                        ("sum_distinct", "value", "total"), ("avg_distinct", "value", "average"),
                        ("count_distinct", "value", "distinct")]).sort([("fund", False, None)])
                    statement = (f"SELECT fund,SUM(DISTINCT value) AS total,AVG(DISTINCT value) AS average,"
                                 f"COUNT(DISTINCT value) AS distinct FROM '{path}' GROUP BY fund ORDER BY fund")
                    expected = [{"fund": group, **reference([row for row in rows if row["fund"] == group])}
                                for group in range(3)]
                    for actual in self.all_surfaces(frame, relation, statement):
                        with self.subTest(decimal=decimal, format=format, operation="grouped"):
                            self.assertEqual(actual.to_pylist(), expected)
                            self.assertEqual(actual.schema.field("total").type, pa.decimal128(38, 2) if decimal else pa.float64())
                            self.assertEqual(actual.schema.field("average").type, pa.decimal128(38, 12) if decimal else pa.float64())
                    spec = sl.Window.partition_by("fund").order_by("id").rows_between(-2, 0)
                    expressions = [f.sum_distinct("value").over(spec).alias("total"),
                                   f.avg("value", distinct=True).over(spec).alias("average"),
                                   f.count_distinct("value").over(spec).alias("distinct")]
                    frame = read(path, client=client).select("id", *expressions).sort("id")
                    typed_frame = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
                        native.Expression.literal(2))), ("current_row", None))
                    relation = native.Relation.scan(str(path)).window(["id"], [
                        native.WindowExpression(name, alias, source_column="value", partition_by=["fund"],
                            order_by=[("id", False, None)], frame=typed_frame)
                        for name, alias in (("sum_distinct", "total"), ("avg_distinct", "average"),
                                            ("count_distinct", "distinct"))]).sort([("id", False, None)])
                    statement = f"SELECT id,{','.join(map(str, expressions))} FROM '{path}' ORDER BY id"
                    expected = [{"id": row["id"], **reference([other for other in rows
                        if other["fund"] == row["fund"] and row["id"] - 2 <= other["id"] <= row["id"]])}
                        for row in rows]
                    for actual in self.all_surfaces(frame, relation, statement):
                        with self.subTest(decimal=decimal, format=format, operation="window"):
                            self.assertEqual(actual.to_pylist(), expected)
                            self.assertEqual(actual.schema.field("total").type, pa.decimal128(38, 2) if decimal else pa.float64())
                            self.assertEqual(actual.schema.field("average").type, pa.decimal128(38, 12) if decimal else pa.float64())

    def test_exact_quantiles_match_all_five_surfaces(self):
        import math
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet

        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with self.assertRaises(TypeError):
            f.quantile_cont("number", True)
        for level in (math.nan, math.inf, -0.1, 1.1):
            with self.subTest(level=level), self.assertRaises(ValueError):
                f.quantile_disc("number", level)
        for function, level, error in (("quantile_cont", True, TypeError),
                                       ("quantile_disc", math.nan, ValueError),
                                       ("quantile_cont", -0.1, ValueError),
                                       ("quantile_disc", 1.1, ValueError),
                                       ("median", 0.5, ValueError),
                                       ("sum", 0.5, ValueError)):
            with self.subTest(function=function, level=level):
                with self.assertRaises(error):
                    native.AggregateMeasure(function, "number", "out", quantile_level=level)
                with self.assertRaises(error):
                    native.WindowExpression(function, "out", source_column="number", quantile_level=level)
        for function in ("quantile_cont", "quantile_disc"):
            with self.assertRaises(ValueError):
                native.AggregateMeasure(function, "number", "out")
            with self.assertRaises(ValueError):
                native.WindowExpression(function, "out", source_column="number")

        rows = [
            {"fund": "A", "id": 0, "number": 1, "unused": "unused"},
            {"fund": "A", "id": 1, "number": 1, "unused": "unused"},
            {"fund": "A", "id": 2, "number": 5, "unused": "unused"},
            {"fund": "A", "id": 3, "number": None, "unused": "unused"},
            {"fund": "A", "id": 4, "number": 9, "unused": "unused"},
            {"fund": "B", "id": 5, "number": 2**60 + 3, "unused": "unused"},
            {"fund": "B", "id": 6, "number": 2**60 + 1, "unused": "unused"},
            {"fund": "B", "id": 7, "number": None, "unused": "unused"},
            {"fund": "B", "id": 8, "number": 2**60 + 2, "unused": "unused"},
            {"fund": None, "id": 9, "number": None, "unused": "unused"},
            {"fund": None, "id": 10, "number": None, "unused": "unused"},
        ]
        schema = pa.schema([pa.field("fund", pa.string()),
                            pa.field("id", pa.uint64(), nullable=False),
                            pa.field("number", pa.uint64()),
                            pa.field("unused", pa.string(), nullable=False)])
        continuous = ("median", "cont25", "cont75", "shifted_cont50")
        discrete = ("disc50", "disc100")
        names = ("median", "cont25", "cont75", "disc50", "disc100", "shifted_cont50")

        def reference(values, level, *, discrete_result=False):
            values = sorted(value for value in values if value is not None)
            if not values:
                return None
            probability = Fraction.from_float(level)
            if discrete_result:
                rank = probability * len(values)
                index = (rank.numerator + rank.denominator - 1) // rank.denominator - 1
                return values[min(max(index, 0), len(values) - 1)]
            rank = probability * (len(values) - 1)
            lower = rank.numerator // rank.denominator
            upper = min(lower + 1, len(values) - 1)
            fraction = rank - lower
            exact = Fraction(values[lower]) * (1 - fraction) + Fraction(values[upper]) * fraction
            return float(exact)

        levels = {"median": 0.5, "cont25": 0.25, "cont75": 0.75,
                  "disc50": 0.5, "disc100": 1.0, "shifted_cont50": 0.5}

        def expected_for(selected, identity):
            values = [row["number"] for row in selected]
            shifted = [None if value is None else value + 1 for value in values]
            return {
                **identity,
                "median": reference(values, levels["median"]),
                "cont25": reference(values, levels["cont25"]),
                "cont75": reference(values, levels["cont75"]),
                "disc50": reference(values, levels["disc50"], discrete_result=True),
                "disc100": reference(values, levels["disc100"], discrete_result=True),
                "shifted_cont50": reference(shifted, levels["shifted_cont50"]),
            }

        def check_rows(actual, expected, identity_columns):
            self.assertEqual(actual.num_rows, len(expected))
            for name in continuous:
                self.assertEqual(actual.schema.field(name).type, pa.float64())
                self.assertTrue(actual.schema.field(name).nullable)
            for name in discrete:
                self.assertEqual(actual.schema.field(name).type, pa.uint64())
                self.assertTrue(actual.schema.field(name).nullable)
            observed_rows = actual.to_pylist()
            expected_by_key = {tuple(row[key] for key in identity_columns): row for row in expected}
            observed_by_key = {tuple(row[key] for key in identity_columns): row for row in observed_rows}
            self.assertEqual(observed_by_key.keys(), expected_by_key.keys())
            for key, reference_row in expected_by_key.items():
                observed = observed_by_key[key]
                for name in continuous:
                    wanted = reference_row[name]
                    if wanted is None:
                        self.assertIsNone(observed[name], name)
                    elif wanted == 0:
                        self.assertEqual(observed[name], wanted, name)
                    else:
                        self.assertLessEqual(abs(observed[name] / wanted - 1.0), 1e-12, name)
                for name in discrete:
                    self.assertEqual(observed[name], reference_row[name], name)

        with tempfile.TemporaryDirectory(prefix="shardloom-exact-quantiles-") as directory:
            table = pa.Table.from_pylist(rows, schema=schema)
            for format in ("vortex", "parquet"):
                path = Path(directory) / f"input.{format}"
                if format == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://quantiles"),
                                 sources=[("memory://quantiles", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=1)
                read = sl.read_vortex if format == "vortex" else sl.read_parquet

                frame = read(path, client=client).group_by("fund").agg(
                    median=f.median("number"),
                    cont25=f.quantile_cont("number", 0.25),
                    cont75=f.quantile_cont("number", 0.75),
                    disc50=f.quantile_disc("number", 0.5),
                    disc100=f.quantile_disc("number", 1.0),
                    shifted_cont50=f.quantile_cont(sl.col("number") + f.lit(1).cast("uint64"), 0.5),
                ).sort("fund", nulls="last")
                expression = native.Expression
                grouped_measures = [
                    native.AggregateMeasure("median", "number", "median"),
                    native.AggregateMeasure("quantile_cont", "number", "cont25", quantile_level=0.25),
                    native.AggregateMeasure("quantile_cont", "number", "cont75", quantile_level=0.75),
                    native.AggregateMeasure("quantile_disc", "number", "disc50", quantile_level=0.5),
                    native.AggregateMeasure("quantile_disc", "number", "disc100", quantile_level=1.0),
                    native.AggregateMeasure("quantile_cont", "__quantile_shifted", "shifted_cont50",
                                             quantile_level=0.5),
                ]
                relation = (native.Relation.scan(str(path)).project([
                    ("fund", expression.column("fund")),
                    ("number", expression.column("number")),
                    ("__quantile_shifted", expression.column("number") + expression.uint64(1)),
                ]).aggregate(["fund"], grouped_measures).sort([("fund", False, "last")]))
                grouped_sql = (f"SELECT fund,MEDIAN(number) AS median,QUANTILE_CONT(number,0.25) AS cont25,"
                               f"QUANTILE_CONT(number,0.75) AS cont75,QUANTILE_DISC(number,0.5) AS disc50,"
                               f"QUANTILE_DISC(number,1.0) AS disc100,QUANTILE_CONT(number+CAST(1 AS UINT64),0.5) AS shifted_cont50 "
                               f"FROM '{path}' GROUP BY fund ORDER BY fund NULLS LAST")
                grouped_expected = [expected_for([row for row in rows if row["fund"] == fund], {"fund": fund})
                                    for fund in ("A", "B", None)]
                demand = {"native_source_demand_projected_columns": "2",
                          "native_source_demand_available_columns": "4"} if format == "parquet" else None
                for actual in self.all_surfaces(frame, relation, grouped_sql, demand):
                    self.assertEqual(actual.column_names, ["fund", *names])
                    self.assertTrue(actual.schema.field("fund").nullable)
                    self.assertEqual(actual.schema.field("fund").type, pa.string())
                    check_rows(actual, grouped_expected, ("fund",))
                    self.assertNotIn("unused", actual.column_names)

                spec = sl.Window.partition_by("fund").order_by("id").rows_between(-1, 1)
                window_expressions = [
                    f.median("number").over(spec).alias("median"),
                    f.quantile_cont("number", 0.25).over(spec).alias("cont25"),
                    f.quantile_cont("number", 0.75).over(spec).alias("cont75"),
                    f.quantile_disc("number", 0.5).over(spec).alias("disc50"),
                    f.quantile_disc("number", 1.0).over(spec).alias("disc100"),
                    f.quantile_cont(sl.col("number") + f.lit(1).cast("uint64"), 0.5).over(spec).alias("shifted_cont50"),
                ]
                window_frame = native.WindowFrame(
                    "rows", ("preceding", native.FrameOffset.number(expression.literal(1))),
                    ("following", native.FrameOffset.number(expression.literal(1))),
                )
                window_measures = [
                    native.WindowExpression("median", "median", source_column="number",
                        partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
                    native.WindowExpression("quantile_cont", "cont25", source_column="number",
                        quantile_level=0.25, partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
                    native.WindowExpression("quantile_cont", "cont75", source_column="number",
                        quantile_level=0.75, partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
                    native.WindowExpression("quantile_disc", "disc50", source_column="number",
                        quantile_level=0.5, partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
                    native.WindowExpression("quantile_disc", "disc100", source_column="number",
                        quantile_level=1.0, partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
                    native.WindowExpression("quantile_cont", "shifted_cont50", source_column="__quantile_shifted",
                        quantile_level=0.5, partition_by=["fund"], order_by=[("id", False, None)], frame=window_frame),
                ]
                window_relation = (native.Relation.scan(str(path)).project([
                    ("id", expression.column("id")), ("fund", expression.column("fund")),
                    ("number", expression.column("number")),
                    ("__quantile_shifted", expression.column("number") + expression.uint64(1)),
                ]).window(["id", "fund"], window_measures).sort([("id", False, None)]))
                window_sql = (f"SELECT id,fund,{','.join(map(str, window_expressions))} FROM '{path}' "
                              "ORDER BY id")
                window_frame_rows = []
                for row in rows:
                    selected = [other for other in rows if other["fund"] == row["fund"]
                                and abs(other["id"] - row["id"]) <= 1]
                    window_frame_rows.append(expected_for(selected, {"id": row["id"], "fund": row["fund"]}))
                demand = {"native_source_demand_projected_columns": "3",
                          "native_source_demand_available_columns": "4"} if format == "parquet" else None
                for actual in self.all_surfaces(read(path, client=client).select(
                    "id", "fund", *window_expressions).sort("id"), window_relation, window_sql, demand):
                    self.assertEqual(actual.column_names, ["id", "fund", *names])
                    self.assertEqual(actual.schema.field("id").type, pa.uint64())
                    self.assertFalse(actual.schema.field("id").nullable)
                    self.assertEqual(actual.schema.field("fund").type, pa.string())
                    self.assertTrue(actual.schema.field("fund").nullable)
                    check_rows(actual, window_frame_rows, ("id", "fund"))
                    self.assertNotIn("unused", actual.column_names)

    def test_ordered_selectors_match_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet

        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        values = [None, 2**60 + 1, 2**60 + 3, 2**60 + 2, None, 8, 9, None, None, None]
        keys = [0, 5, 5, 1, 4, None, 4, 8, None, 9]
        local_order = [3, 2, 1, None, 0, 2, 2, 1, 0, 1]
        rows = [
            {"id": index, "fund": "A" if index < 4 else "B" if index < 8 else "C",
             "value": values[index], "arg_key": keys[index], "local_order": local_order[index],
             "unused": "not requested"}
            for index in range(10)
        ]
        schema = pa.schema([
            pa.field("id", pa.uint64(), nullable=False),
            pa.field("fund", pa.string(), nullable=False),
            pa.field("value", pa.uint64()),
            pa.field("arg_key", pa.uint64()),
            pa.field("local_order", pa.int32()),
            pa.field("unused", pa.string(), nullable=False),
        ])
        table = pa.Table.from_pylist(rows, schema=schema)
        functions = ("first", "last", "arg_min", "arg_max")
        modes = (("default", None), ("asc", False), ("desc", True))
        names = [f"{function}_{mode}" for function in functions for mode, _ in modes]

        def ordered(candidates, descending):
            if descending is None:
                return sorted(candidates, key=lambda row: row["id"])
            return sorted(candidates, key=lambda row: (
                row["local_order"] is None,
                -(row["local_order"] or 0) if descending else (row["local_order"] or 0),
                row["id"],
            ))

        def reduce_rows(candidates, function, descending):
            selected = ordered(candidates, descending)
            if function == "first":
                return selected[0]["value"] if selected else None
            if function == "last":
                return selected[-1]["value"] if selected else None
            eligible = [row for row in selected if row["value"] is not None and row["arg_key"] is not None]
            if not eligible:
                return None
            extreme = min(row["arg_key"] for row in eligible) if function == "arg_min" else max(
                row["arg_key"] for row in eligible
            )
            return next(row["value"] for row in eligible if row["arg_key"] == extreme)

        with tempfile.TemporaryDirectory(prefix="shardloom-ordered-selectors-") as directory:
            for source_format in ("vortex", "parquet"):
                path = Path(directory) / f"input.{source_format}"
                if source_format == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://ordered-selectors"),
                                 sources=[("memory://ordered-selectors", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=1)
                read = sl.read_vortex if source_format == "vortex" else sl.read_parquet

                def dataframe_expression(function, mode):
                    order = () if mode is None else [("local_order", mode, "last")]
                    args = ("value", "arg_key") if function.startswith("arg_") else ("value",)
                    return getattr(f, function)(*args, order_by=order)

                frame = read(path, client=client).group_by("fund").agg(**{
                    name: dataframe_expression(function, direction)
                    for function in functions for mode, direction in modes
                    for name in [f"{function}_{mode}"]
                }).sort("fund")
                typed_measures = []
                sql_measures = []
                for function in functions:
                    for mode, direction in modes:
                        alias = f"{function}_{mode}"
                        order = [] if direction is None else [("local_order", direction, "last")]
                        kwargs = {"secondary_column": "arg_key"} if function.startswith("arg_") else {}
                        typed_measures.append(native.AggregateMeasure(
                            function, "value", alias, order_by=order, **kwargs
                        ))
                        suffix = "" if direction is None else (
                            f" ORDER BY local_order {'DESC' if direction else 'ASC'} NULLS LAST"
                        )
                        args = "value,arg_key" if function.startswith("arg_") else "value"
                        sql_measures.append(f"{function.upper()}({args}{suffix}) AS {alias}")
                relation = native.Relation.scan(str(path)).aggregate(["fund"], typed_measures).sort(
                    [("fund", False, None)]
                )
                grouped_sql = f"SELECT fund,{','.join(sql_measures)} FROM '{path}' GROUP BY fund ORDER BY fund"
                grouped_expected = []
                for fund in ("A", "B", "C"):
                    candidates = [row for row in rows if row["fund"] == fund]
                    grouped_expected.append({
                        "fund": fund,
                        **{f"{function}_{mode}": reduce_rows(candidates, function, direction)
                           for function in functions for mode, direction in modes},
                    })
                demand = {"native_source_demand_projected_columns": "4",
                          "native_source_demand_available_columns": "6"} if source_format == "parquet" else None
                for actual in self.all_surfaces(frame, relation, grouped_sql, demand):
                    self.assertEqual(actual.column_names, ["fund", *names])
                    self.assertEqual(actual.schema.field("fund").type, pa.string())
                    self.assertFalse(actual.schema.field("fund").nullable)
                    for name in names:
                        field = actual.schema.field(name)
                        self.assertEqual(field.type, pa.uint64())
                        self.assertTrue(field.nullable)
                    self.assertEqual(actual.to_pylist(), grouped_expected)

                spec = sl.Window.partition_by("fund").order_by("id").rows_between(-1, 1)
                window_exprs = [
                    dataframe_expression(function, direction).over(spec).alias(f"{function}_{mode}")
                    for function in functions for mode, direction in modes
                ]
                native_frame = native.WindowFrame(
                    "rows", ("preceding", native.FrameOffset.number(native.Expression.literal(1))),
                    ("following", native.FrameOffset.number(native.Expression.literal(1))),
                )
                window_measures = []
                window_sql_measures = []
                for function in functions:
                    for mode, direction in modes:
                        alias = f"{function}_{mode}"
                        order = [] if direction is None else [("local_order", direction, "last")]
                        kwargs = {"secondary_column": "arg_key"} if function.startswith("arg_") else {}
                        window_measures.append(native.WindowExpression(
                            function, alias, source_column="value", aggregate_order_by=order,
                            partition_by=["fund"], order_by=[("id", False, None)], frame=native_frame,
                            **kwargs,
                        ))
                        suffix = "" if direction is None else (
                            f" ORDER BY local_order {'DESC' if direction else 'ASC'} NULLS LAST"
                        )
                        args = "value,arg_key" if function.startswith("arg_") else "value"
                        window_sql_measures.append(f"{function.upper()}({args}{suffix}) OVER "
                                                   "(PARTITION BY fund ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) "
                                                   f"AS {alias}")
                window_relation = native.Relation.scan(str(path)).window(
                    ["id", "fund"], window_measures
                ).sort([("id", False, None)])
                window_sql = f"SELECT id,fund,{','.join(window_sql_measures)} FROM '{path}' ORDER BY id"
                window_frame_rows = []
                for row in rows:
                    candidates = [other for other in rows if other["fund"] == row["fund"]
                                  and abs(other["id"] - row["id"]) <= 1]
                    window_frame_rows.append({
                        "id": row["id"], "fund": row["fund"],
                        **{f"{function}_{mode}": reduce_rows(candidates, function, direction)
                           for function in functions for mode, direction in modes},
                    })
                demand = {"native_source_demand_projected_columns": "5",
                          "native_source_demand_available_columns": "6"} if source_format == "parquet" else None
                for actual in self.all_surfaces(
                    read(path, client=client).select("id", "fund", *window_exprs).sort("id"),
                    window_relation, window_sql, demand,
                ):
                    self.assertEqual(actual.column_names, ["id", "fund", *names])
                    self.assertEqual(actual.schema.field("id").type, pa.uint64())
                    self.assertFalse(actual.schema.field("id").nullable)
                    self.assertEqual(actual.schema.field("fund").type, pa.string())
                    self.assertFalse(actual.schema.field("fund").nullable)
                    for name in names:
                        field = actual.schema.field(name)
                        self.assertEqual(field.type, pa.uint64())
                        self.assertTrue(field.nullable)
                    self.assertEqual(actual.to_pylist(), window_frame_rows)

        with self.assertRaises(ValueError):
            native.WindowExpression("first", "bad", source_column="value", secondary_column="arg_key")
        with self.assertRaises(ValueError):
            native.WindowExpression("arg_min", "bad", source_column="value")
        with self.assertRaises(ValueError):
            native.WindowExpression("sum", "bad", source_column="value",
                                    aggregate_order_by=[("id", False, None)])

    def test_mixed_daily_report_ranking_replay_and_reopen(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        from shardloom import functions as f

        pa, native = self.pa, self.native
        with tempfile.TemporaryDirectory(prefix="shardloom-mixed-daily-") as directory:
            root = Path(directory)
            orders, customers = root / "orders.parquet", root / "customers.vortex"
            original = pa.table({
                "k": [7, 7, 8, 8, 7, 9, None, 111], "day": [1, 1, 1, 2, 2, 3, 4, 5],
                "amount": [1, 5, 3, None, 4, 999, 111, 555], "unused": ["s" * 4096] * 8,
            })
            parquet.write_table(original, orders, row_group_size=2)
            expected = [
                dict(region="east", day=2, daily=4.0, rolling=10.0, position=1),
                dict(region="east", day=1, daily=6.0, rolling=6.0, position=2),
                dict(region="west", day=2, daily=None, rolling=3.0, position=3),
            ]
            saved, ipc = root / "report.vortex", root / "report.arrow"
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                ctx.from_rows([dict(k=7, region="east", active=1), dict(k=8, region="west", active=1),
                               dict(k=9, region="south", active=0)]).write_vortex(customers, check=True)
                # The native file comes first. Its format alone cannot determine
                # whether this action needs a compatibility input adapter.
                joined = ctx.read_vortex(customers).filter(f.col("active") == 1).join(
                    ctx.read_parquet(orders), on="k").select(
                        "f.region AS region", "d.day AS day", "d.amount AS amount")
                daily = joined.group_by("region", "day").agg(daily=f.sum("amount"))
                moving = sl.Window.partition_by("region").order_by("day").rows_between(-1, 0)
                ranked = sl.Window.order_by("rolling", "region", "day", descending=True)
                frame = (daily.select("region", "day", "daily", f.sum("daily").over(moving).alias("rolling"))
                         .select("region", "day", "daily", "rolling", f.row_number().over(ranked).alias("position"))
                         .sort("position").limit(3))
                self.assertEqual(frame.route(check=True).route_id, "native_vortex_relational_collect")
                bound = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
                    native.Expression.literal(1))), ("current_row", None))
                typed = native.Relation.scan(str(customers)).filter(
                    native.Expression.column("active") == native.Expression.literal(1))
                typed = typed.join(native.Relation.scan(str(orders)), [("k", "k")], [
                    ("left", "region", "region"), ("right", "day", "day"), ("right", "amount", "amount"),
                ], kind="inner").aggregate(["region", "day"], [("sum", "amount", "daily")])
                typed = typed.window(["region", "day", "daily"], [native.WindowExpression(
                    "sum", "rolling", source_column="daily", partition_by=["region"],
                    order_by=[("day", False, None)], frame=bound)])
                typed = typed.window(["region", "day", "daily", "rolling"], [native.WindowExpression(
                    "row_number", "position", order_by=[(key, True, None) for key in ("rolling", "region", "day")]
                )]).sort([("position", False, None)]).limit(3)
                statement = (
                    "WITH grouped AS (SELECT c.region AS region, o.day AS day, SUM(o.amount) AS daily "
                    f"FROM '{customers}' c JOIN '{orders}' o ON c.k=o.k WHERE c.active=1 "
                    "GROUP BY c.region, o.day), totals AS (SELECT region, day, daily, SUM(daily) OVER "
                    "(PARTITION BY region ORDER BY day ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling "
                    "FROM grouped) SELECT region, day, daily, rolling, ROW_NUMBER() OVER "
                    "(ORDER BY rolling DESC, region DESC, day DESC) AS position FROM totals ORDER BY position LIMIT 3"
                )
                def check_report(wanted, width):
                    reads = []
                    def record(get):
                        parent = ("limit0+3/sorta_Some(3)/row_number0.d_d_d_/"
                                  "framed.Sum1.a_/group2.Sum/Inner1.3")
                        self.assert_execution_shape(
                            get, 7, parent + "(filter/file2,batch3)", parent + "(file_projection,batch3)",
                        )
                        # The source still filters on active. Only the key and
                        # region cross the scan boundary into the join.
                        scan, = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
                        self.assertEqual(scan["output_columns"], ["k", "region"])
                        self.assertIn("active", scan["pushed_predicate_columns"])
                        self.assertEqual(scan["residual_predicate_columns"], [])
                        # SQL and workflow reuse the typed caller's session.
                        # The frame, typed caller and CLI each open a fresh generation.
                        reused = len(reads) in (2, 3)
                        self.assertEqual(int(get("native_source_coverage_field_rows")), 24 if reused else 0)
                        self.assertEqual(int(get("native_source_coverage_regions")), 4 if reused else 0)
                        self.assertEqual(int(get("native_source_demand_row_groups_read")), 0 if reused else 4)
                        self.assertEqual(int(get("native_source_demand_rows_decoded")), 0 if reused else 8)
                        reads.append(int(get("native_source_demand_data_read_bytes")))

                    tables = self.all_surfaces(frame, typed, statement, {
                        "relational_provider_selection_reason": "native_operator_pipeline",
                        "relational_schema_binding": "during_preparation",
                        "execution_resource_admitted_memory_bytes": str(128 << 20),
                        "execution_resource_admitted_max_parallelism": "2",
                        "native_source_demand_available_columns": str(width),
                        "native_source_demand_projected_columns": "3",
                        "native_source_demand_physical_leaf_columns": "3",
                        "native_source_demand_row_groups_total": "4",
                        "native_source_demand_prepared_input_bytes_written": "0",
                    }, report_check=record)
                    self.assertGreater(reads[0], 0)
                    self.assertEqual(reads, [reads[0], reads[0], 0, 0, reads[0]])
                    for table in tables:
                        self.assertEqual(table.schema, tables[0].schema)
                        self.assertEqual(table.to_pylist(), wanted)
                    return reads[0]

                wide_bytes = check_report(expected, 4)
                repeated = frame.run().envelope
                self.assertEqual(repeated.field("output_row_count"), "3")
                self.assertEqual(repeated.field("native_source_coverage_field_rows"), "24")
                self.assertEqual(repeated.field("native_source_demand_data_read_bytes"), "0")
                # Restore the dependency. It must actually be read when requested.
                with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as other:
                    control = other.read_parquet(orders).collect(check=True)
                self.assertEqual(control.to_arrow().to_pylist(), original.to_pylist())
                self.assertGreater(int(control.envelope.field("native_source_demand_data_read_bytes")), wide_bytes)
                retained = frame.collect()
                with frame.iter_batches(batch_rows=1) as stream:
                    held = next(stream)
                existing = root / "existing.arrow"
                existing.write_bytes(b"unchanged")
                with self.assertRaises(sl.ShardLoomCommandError):
                    frame.fanout({"vortex": saved, "arrow_ipc": existing}, check=True)
                self.assertFalse(saved.exists())
                self.assertEqual(existing.read_bytes(), b"unchanged")
                report = frame.fanout({"vortex": saved, "arrow_ipc": ipc}, check=True).envelope
                self.assertEqual(report.field("native_vortex_result_export_replay_count"), "2")
                self.assertEqual(report.field("native_vortex_result_export_fanout_count"), "1")
                pinned = self.session.plan(typed)
                pinned.prepare()
                replacement = root / "replacement.parquet"
                parquet.write_table(original.drop(["unused"]), replacement, row_group_size=2)
                replacement.replace(orders)
                try:
                    with self.assertRaisesRegex(RuntimeError, "changed|identity|generation"):
                        pinned.collect()
                finally:
                    pinned.release_prepared()
                with self.assertRaisesRegex(sl.ShardLoomCommandError, "prepared source changed"):
                    frame.collect(check=True)
                ctx.client.release_prepared()
                self.assertEqual(check_report(expected, 3), wide_bytes)
                # Concentrate the matching keys on the other side of the join.
                # Equal totals must respect the explicit descending day tie key.
                shifted = original.set_column(0, "k", pa.array([8, 8, 8, 8, 7, 9, None, 111]))
                parquet.write_table(shifted, replacement, row_group_size=2)
                replacement.replace(orders)
                ctx.client.release_prepared()
                check_report([
                    dict(region="west", day=2, daily=None, rolling=9.0, position=1),
                    dict(region="west", day=1, daily=9.0, rolling=9.0, position=2),
                    dict(region="east", day=2, daily=4.0, rolling=4.0, position=3),
                ], 4)
            orders.unlink()
            customers.unlink()
            self.assertEqual(retained.to_arrow().to_pylist(), expected)
            self.assertEqual(held.to_arrow().to_pylist(), expected[:1])
            with pa.ipc.open_file(ipc) as independent:
                translated = independent.read_all()
                self.assertEqual(translated.to_pylist(), expected)
            # Neither the in-process prepared source nor its coverage cache
            # can satisfy a new process after both input files are gone.
            with self.fresh_cli(lanes=1) as cli:
                reopened = sl.read_vortex(saved, client=cli).collect(check=True)
                self.assertFalse(reopened.envelope.fallback.attempted)
                self.assertEqual(reopened.envelope.field("external_engine_invoked"), "false")
                self.assertEqual(reopened.to_arrow().schema, retained.to_arrow().schema)
                self.assertEqual(reopened.to_arrow().to_pylist(), expected)
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1) as reader:
                saved_frame = reader.read_vortex(saved)
                self.assertEqual(saved_frame.collect().to_arrow().to_pylist(), expected)
                self.assertEqual(saved_frame.filter("position = 1").select("region").collect().to_rows(),
                                 ({"region": "east"},))

    def test_typed_join_outputs_bind_before_narrowing_without_consuming_recursive_depth(self):
        import pyarrow.parquet as parquet

        native, pa = self.native, self.pa
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "keys.parquet"
            parquet.write_table(pa.table({"k": [1, 2], "v": [3, 4]}), path)
            source = native.Relation.scan(str(path))

            def join(left, outputs, asof):
                if asof:
                    return left.join_asof(source, ("k", "k"), outputs)
                return left.join(source, [("k", "k")], outputs, kind="inner")

            for asof in (False, True):
                scoped = join(source, [("left", "k", "f.k"), ("right", "v", "d.v")], asof)
                totals = scoped.aggregate(["k"], [("sum", "v", "total")]).sort([("k", False, None)])
                self.assertEqual(self.table(self.session.plan(totals).collect()).to_pylist(),
                                 [{"k": 1, "total": 3.0}, {"k": 2, "total": 4.0}])
                # A different output label does not give a field either
                # a guessed suffix or the old, pre-rename source name.
                renamed = join(source, [("right", "v", "d.amount")], asof)
                for name in ("amount", "v"):
                    with self.assertRaisesRegex(RuntimeError, f'column "{name}" is not present'):
                        self.session.plan(renamed.aggregate([], [("sum", name, "total")])).collect()
                for extra, message in (
                    ([("right", "missing", "d.v")], "missing"),
                    ([("left", "v", "d.v"), ("right", "v", "d.v")], "must be unique"),
                ):
                    for count in (1, 12):
                        with self.subTest(asof=asof, extra=extra, projections=count):
                            plan = join(source, [("left", "k", "f.k"), *extra], asof)
                            for _ in range(count):
                                plan = plan.project([("k", native.Expression.column("k"))])
                            with self.assertRaisesRegex(RuntimeError, message) as caught:
                                self.session.plan(plan).collect()
                            self.assertFalse(caught.exception.diagnostic["fallback"]["attempted"])

                with self.subTest(asof=asof):
                    # This is the existing native recursion limit. Declaring
                    # a join's output list must not spend a second level.
                    plan = source
                    output = [("left", "k", "k")]
                    for _ in range(24):
                        plan = join(plan, output, asof)
                    self.assertTrue(self.table(self.session.plan(plan).collect()).equals(
                        pa.table({"k": [1, 2]})))
                    with self.assertRaisesRegex(RuntimeError, "exceeds 24 levels") as caught:
                        self.session.plan(join(plan, output, asof)).collect()
                    self.assertFalse(caught.exception.diagnostic["fallback"]["attempted"])

    def test_star_selection_keeps_demand_and_probe_guards_in_both_orders(self):
        if __package__:
            from .native_join_selection_cases import check_star
        else:
            from native_join_selection_cases import check_star
        check_star(self)

    def test_selected_membership_groups_share_exact_positions_across_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_membership_groups
        else:
            from native_join_selection_cases import check_membership_groups
        check_membership_groups(self)

    def test_selected_outer_groups_keep_nulls_and_build_tail_across_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_outer_groups
        else:
            from native_join_selection_cases import check_outer_groups
        check_outer_groups(self)

    def test_selected_join_work_and_hidden_demand_on_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_surfaces
        else:
            from native_join_selection_cases import check_surfaces
        check_surfaces(self)

    def test_range_workers_count_filtered_sets_on_all_five_surfaces(self):
        if __package__:
            from .native_set_count_cases import check_filtered_set_counts
        else:
            from native_set_count_cases import check_filtered_set_counts
        check_filtered_set_counts(self)

    def test_range_workers_summarize_join_keys_on_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_join_key_ranges
        else:
            from native_join_selection_cases import check_join_key_ranges
        check_join_key_ranges(self)

    def test_range_workers_retain_join_builds_on_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_retained_build
        else:
            from native_join_selection_cases import check_retained_build
        check_retained_build(self)

    def test_ordered_witnesses_reuse_signed_ranges_on_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_ordered_witnesses
        else:
            from native_join_selection_cases import check_ordered_witnesses
        check_ordered_witnesses(self)

    def test_residual_join_keeps_exact_candidates_across_all_surfaces_and_formats(self):
        if __package__:
            from .native_join_selection_cases import check_residual_join
        else:
            from native_join_selection_cases import check_residual_join
        check_residual_join(self)

    def test_downstream_build_key_narrows_both_inputs_on_all_five_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_downstream_build
        else:
            from native_join_selection_cases import check_downstream_build
        check_downstream_build(self)

    def test_join_domains_retain_original_pairs_across_all_inputs_and_surfaces(self):
        if __package__:
            from .native_join_selection_cases import check_join_domains
        else:
            from native_join_selection_cases import check_join_domains
        check_join_domains(self)

    def test_wrapped_mixed_join_preserves_source_demand_and_validation(self):
        if __package__:
            from .native_join_selection_cases import check_wrapped_probe
        else:
            from native_join_selection_cases import check_wrapped_probe
        check_wrapped_probe(self)

    def test_hidden_join_columns_preserve_selected_and_complete_build_validation(self):
        import pyarrow.parquet as parquet
        import shardloom as sl

        native, pa = self.native, self.pa
        writer = native.Session(native.ExecutionResources(128 << 20, 2), float_policy="extended")
        self.addCleanup(writer.close)

        def write_vortex(path, table):
            source = writer.from_arrow(table)
            writer.plan(native.Relation.scan("memory://t"), sources=[("memory://t", source)]).write(
                path, "write_vortex")

        def project(path, names):
            return native.Relation.scan(str(path)).project([
                (name, native.Expression.column(name)) for name in names])

        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            facts = pa.table({"k": [1, 2], "amount": [3, 6]})
            for suffix in ("vortex", "parquet"):
                left = Path(directory) / f"facts.{suffix}"
                if suffix == "vortex":
                    write_vortex(left, facts)
                else:
                    parquet.write_table(facts, left, row_group_size=1)
                for invalid in ("matched", "unmatched", "neither"):
                    right = Path(directory) / f"{suffix}-{invalid}.vortex"
                    write_vortex(right, pa.table({
                        "k": [1, 91], "v": [float("inf") if row == invalid else 6.0
                                             for row in ("matched", "unmatched")],
                    }))
                    for selected, asof in ((True, False), (False, False), (True, True), (False, True)):
                        with self.subTest(facts=suffix, invalid=invalid, selected=selected, asof=asof):
                            columns = ["k", "v"] if selected else ["k"]
                            outputs = [("left", "k", "fk"), ("left", "amount", "amount"),
                                       ("right", "k", "dk")]
                            if selected:
                                outputs.append(("right", "v", "v"))
                            fact, dim = ctx.read(left), ctx.read(right).select(*columns)
                            lhs, rhs = project(left, ["k", "amount"]), project(right, columns)
                            if asof:
                                joined = fact.join_asof(dim, on="k")
                                typed = lhs.join_asof(rhs, ("k", "k"), outputs)
                                kind, condition = "ASOF LEFT JOIN", "MATCH_CONDITION (f.k >= d.k)"
                            else:
                                joined = fact.join(dim, on="k")
                                typed = lhs.join(rhs, [("k", "k")], outputs, kind="inner")
                                kind, condition = "JOIN", "ON f.k=d.k"
                            # Selecting a renamed column must preserve hidden
                            # values owed by the original join. The matched
                            # infinity is an error even when the only visible
                            # value comes from the other side.
                            scoped = joined.select("f.amount AS qty").agg("SUM(qty) AS total")
                            frame = joined.select("amount").agg("SUM(amount) AS total")
                            typed = (typed.project([("amount", native.Expression.column("amount"))])
                                     .aggregate([], [("sum", "amount", "total")]))
                            sql = (f"SELECT SUM(amount) AS total FROM (SELECT amount FROM "
                                   f"(SELECT * FROM (SELECT k,amount FROM '{left}') AS f {kind} "
                                   f"(SELECT {','.join(columns)} FROM '{right}') AS d "
                                   f"{condition}) AS joined) AS chosen")
                            # File pairs validate selected rows. A mixed join detaches
                            # the entire prepared build before probing the private input.
                            if selected and (invalid == "matched" or (
                                    suffix == "parquet" and invalid == "unmatched")):
                                with self.assertRaisesRegex(sl.ShardLoomCommandError, "finite") as error:
                                    scoped.collect()
                                self.assertFalse(error.exception.envelope.fallback.attempted)
                                self.refuse_all_surfaces(frame, typed, sql, "finite", compare_first=True)
                            else:
                                expected = pa.table({"total": [9.0 if asof else 3.0]})
                                self.assertTrue(scoped.collect().to_arrow().equals(expected))
                                for table in self.all_surfaces(frame, typed, sql):
                                    self.assertTrue(table.equals(expected), table)

    def test_mixed_file_join_window_prunes_the_private_side_on_every_surface(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        from shardloom import functions as f

        pa, native = self.pa, self.native
        with tempfile.TemporaryDirectory(prefix="shardloom-mixed-window-") as directory, (
            sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        ) as ctx:
            fact, dim = Path(directory) / "orders.parquet", Path(directory) / "customers.vortex"
            lo, hi = -(1 << 63), (1 << 63) - 1
            parquet.write_table(pa.table({
                "id": [1, 2, 3, 4], "k": [7, 8, 7, 9], "n": [lo, 8, hi, None],
                "unneeded": ["wide" * 1024] * 4,
            }), fact, row_group_size=2)
            ctx.from_rows([{"k": 7}]).write_vortex(dim, check=True)
            expected = pa.table({"id": [1, 3], "total": [float(lo), -1.0], "mean": [float(lo), -0.5]})
            window = sl.Window.order_by("id").rows_between(-1, 0)
            bounds = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
                native.Expression.literal(1))), ("current_row", None))
            for side, alias, left, right in (("left", "f", fact, dim), ("right", "d", dim, fact)):
                with self.subTest(fact_side=side):
                    joined = ctx.read(left).join(ctx.read(right), on="k").select(
                        f"{alias}.id AS id", f"{alias}.n AS n")
                    frame = joined.select("id", f.sum("n").over(window).alias("total"),
                                          f.avg("n").over(window).alias("mean")).sort("id")
                    typed = native.Relation.scan(str(left)).join(
                        native.Relation.scan(str(right)), [("k", "k")],
                        [(side, name, name) for name in ("id", "n", "unneeded")],
                        kind="inner").project([(name, native.Expression.column(name)) for name in ("id", "n")])
                    relation = typed.window(["id"], [
                        native.WindowExpression(op, name, source_column="n",
                            order_by=[("id", False, None)], frame=bounds)
                        for op, name in (("sum", "total"), ("avg", "mean"))
                    ]).sort([("id", False, None)])
                    over = f"OVER (ORDER BY {alias}.id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
                    sql = (f"SELECT {alias}.id AS id, SUM({alias}.n) {over} AS total, "
                           f"AVG({alias}.n) {over} AS mean FROM '{left}' AS f "
                           f"JOIN '{right}' AS d ON f.k=d.k ORDER BY id")
                    for table in self.all_surfaces(frame, relation, sql, {
                        "native_source_demand_available_columns": "4",
                        "native_source_demand_projected_columns": "3",
                        "native_source_demand_prepared_input_bytes_written": "0",
                    }):
                        self.assertEqual(table.schema, expected.schema)
                        self.assertEqual(table.to_pylist(), expected.to_pylist())

    def test_native_wide_prefix_and_sparse_nullable_counts_across_all_surfaces(self):
        from decimal import Decimal
        import shardloom as sl
        from shardloom import functions as f

        pa, native = self.pa, self.native
        count = 16_397
        schema = pa.schema([
            pa.field("row_id", pa.int64(), nullable=False),
            pa.field("score", pa.int64(), nullable=False),
            pa.field("bucket", pa.int64(), nullable=False),
            pa.field("amount", pa.decimal128(18, 2)),
            pa.field("label", pa.string()),
            pa.field("items", pa.list_(pa.int64())),
            pa.field("instant", pa.timestamp("us")),
        ])
        rows = [dict(row_id=i, score=(i * 43) % 137,
                     bucket=17 if i % 11 == 0 else (1 << 48) + i % 8193,
                     amount=None if i % 7 == 0 else Decimal(i).scaleb(-2),
                     label=None if i % 5 == 0 else f"group-{i % 13}-東京",
                     items=[i, None, -i] if i % 4 else None,
                     instant=i * 1_000_003 - 100_000) for i in range(count)]
        original = pa.Table.from_pylist(rows, schema=schema)
        with tempfile.TemporaryDirectory(prefix="shardloom-ranked-") as directory, (
            sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        ) as ctx:
            path = Path(directory) / "input.vortex"
            source = self.session.from_arrow(original)
            self.session.plan(native.Relation.scan("memory://input"),
                              sources=[("memory://input", source)]).write(path, "write_vortex")
            frame, typed = ctx.read_vortex(path), native.Relation.scan(str(path))
            fields = ["row_id", "amount", "label", "items", "instant"]
            winners = sorted(range(count), key=lambda i: (rows[i]["score"], i), reverse=True)[7:38]
            expected = original.select(fields).take(winners)

            def check_owner(get):
                proof = get("local_primitive_native_io_pushdown_proof_basis")
                self.assertIn(f"streaming_ordering_prefix_rows_validated={count}", proof.split())

            tables = self.all_surfaces(
                frame.sort("score", "row_id", descending=True).limit(31, offset=7).select(*fields),
                typed.sort([("score", True, None), ("row_id", True, None)]).limit(31, offset=7)
                    .project([(name, native.Expression.column(name)) for name in fields]),
                f"SELECT {','.join(fields)} FROM '{path}' ORDER BY score DESC, row_id DESC LIMIT 31 OFFSET 7",
                report_check=check_owner)
            for table in tables:
                self.assertEqual(table.schema, expected.schema)
                self.assertEqual(table.to_pylist(), expected.to_pylist())

            groups = {}
            for row in rows:
                key = row["bucket"]
                groups[key] = groups.get(key, 0) + int(row["amount"] is not None)
            ranked = sorted(groups, key=lambda key: (groups[key], key), reverse=True)[:31]
            tables = self.all_surfaces(
                frame.group_by("bucket").agg(n=f.count("amount")).sort("n", "bucket", descending=True).limit(31),
                typed.aggregate(["bucket"], [("count", "amount", "n")])
                    .sort([("n", True, None), ("bucket", True, None)]).limit(31),
                f"SELECT bucket, COUNT(amount) AS n FROM '{path}' GROUP BY bucket "
                "ORDER BY n DESC, bucket DESC LIMIT 31",
                {"relational_scan_rows_delivered": str(count)})
            for table in tables:
                self.assertEqual(table.schema, tables[0].schema)
                self.assertEqual(table.to_pylist(), [dict(bucket=k, n=groups[k]) for k in ranked])

    def test_group_counts_and_late_contributions_match_all_five_surfaces(self):
        if __package__:
            from .native_group_reach_cases import check_group_reach
        else:
            from native_group_reach_cases import check_group_reach
        check_group_reach(self)

    def test_renamed_grouped_count_filter_selects_shared_provider_on_every_surface(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        schema = pa.schema([pa.field("entity", pa.uint32(), nullable=False)])
        rows = [{"entity": value} for value in (2, 1, 2, 1, 3)]
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-alias-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            frame = (sl.read_vortex(path, client=client).group_by("entity").agg(rows="COUNT(*)")
                     .select("entity AS key", "rows AS total")
                     .filter(sl.col("total") > 1).sort("key").limit(2))
            relation = (native.Relation.scan(str(path)).aggregate(["entity"], [("count", None, "rows")])
                        .project([("first_key", expr.column("entity")), ("first_total", expr.column("rows"))])
                        .project([("key", expr.column("first_key")), ("total", expr.column("first_total"))])
                        .filter(expr.column("total") > expr.literal(1))
                        .sort([("key", False, None)]).limit(2))
            sql = (f"SELECT entity AS key,COUNT(*) AS total FROM '{path}' "
                   "GROUP BY entity HAVING total > 1 ORDER BY key LIMIT 2")
            tables = self.all_surfaces(frame, relation, sql, {
                "local_primitive_report_present": "true",
                "local_primitive_native_io_certificate_path_id": "native_vortex_source_to_scalar_aggregate_result",
                "local_primitive_scan_projection_columns": '["entity"]',
                "local_primitive_scan_predicate_columns": '[]',
            })
            for table in tables:
                self.assertEqual(table.to_pylist(), [{"key": 1, "total": 2}, {"key": 2, "total": 2}])
                self.assertEqual(table.schema, tables[0].schema)

    def test_partitioned_vortex_prefix_uses_held_files_on_every_surface(self):
        import shardloom as sl

        native, pa = self.native, self.pa
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            parts = Path(directory) / "ordered-parts.vortex"
            parts.mkdir()
            for name, ids, ranks in (
                ("a", [0, 1, 2, 3], [2, None, 1, 2]),
                ("b", [4, 5, 6, 7], [1, 0, None, 2]),
            ):
                source = self.session.from_arrow(pa.table({"id": ids, "ranking": ranks}))
                self.session.plan(
                    native.Relation.scan("memory://rows"), sources=[("memory://rows", source)]
                ).write(parts / f"{name}.vortex", "write_vortex")

            def check(get):
                scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
                ordering = [row for row in scans if row["route"] == "sort"]
                self.assertEqual(len({row["source"] for row in ordering}), 2, scans)
                self.assertEqual(sum(row["provider_scan_invocations"] for row in ordering), 2)
                self.assertEqual(sum(row["delivered_rows"] for row in ordering), 8)
                payload = [row for row in scans if row["route"] == "sort_payload"]
                self.assertEqual({row["source"] for row in payload}, {row["source"] for row in ordering})
                self.assertEqual(sum(row["delivered_rows"] for row in payload), 6)
                self.assertFalse(any(row["route"] == "relational_scan" for row in scans), scans)

            tables = self.all_surfaces(
                ctx.read_vortex(parts).sort("ranking", nulls="last").limit(6, offset=1),
                native.Relation.scan(str(parts)).sort([("ranking", False, "last")]).limit(6, offset=1),
                f"SELECT * FROM '{parts}' ORDER BY ranking NULLS LAST LIMIT 6 OFFSET 1",
                report_check=check,
            )
            expected = [{"id": key, "ranking": rank} for key, rank in (
                (2, 1), (4, 1), (0, 2), (3, 2), (7, 2), (1, None),
            )]
            for table in tables:
                self.assertEqual(table.to_pylist(), expected)
                self.assertEqual(table.schema, tables[0].schema)

    def test_strict_float_footer_and_alignment_match_all_surfaces(self):
        import shardloom as sl
        native, pa = self.native, self.pa
        writer = native.Session(native.ExecutionResources(128 << 20, 2), float_policy="extended")
        self.addCleanup(writer.close)
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            parts = Path(directory) / "parts.vortex"
            parts.mkdir()
            for name, value in (("a", 2.0), ("b", float("inf"))):
                table = pa.table({"id": [1, 2, 3], "v": [1.0, None, value]})
                source = writer.from_arrow(table)
                writer.plan(native.Relation.scan("memory://rows"), sources=[("memory://rows", source)]).write(
                    parts / f"{name}.vortex", "write_vortex")

            # A non-winning, non-key value can still fail while aligning
            # UNION ALL inputs. A bounded order must not hide that error.
            self.refuse_all_surfaces(
                ctx.read_vortex(parts).sort("id", nulls="last").limit(1),
                native.Relation.scan(str(parts)).sort([("id", False, "last")]).limit(1),
                f"SELECT * FROM '{parts}' ORDER BY id NULLS LAST LIMIT 1",
                "finite", compare_first=True)

            one = parts / "b.vortex"
            # A direct column count observes validity only. The minimum
            # observes every value, including the non-winning infinity.
            tables = self.all_surfaces(
                ctx.read_vortex(one).agg("COUNT(v) AS n"),
                native.Relation.scan(str(one)).aggregate([], [("count", "v", "n")]),
                f"SELECT COUNT(v) AS n FROM '{one}'")
            for table in tables:
                self.assertEqual(table.to_pylist(), [{"n": 2}])
            for path, function, column in (
                (one, "min", "v"), (parts, "min", "v"),
                (parts, "count", "v"), (parts, "count", "id"), (parts, "count", None),
            ):
                # UNION ALL alignment validates all bound fields. A later
                # count cannot erase its error, even on a different column.
                expression = f"{function}({column or '*'}) AS n"
                with self.subTest(source=path.name, expression=expression):
                    self.refuse_all_surfaces(
                        ctx.read_vortex(path).agg(expression),
                        native.Relation.scan(str(path)).aggregate([], [(function, column, "n")]),
                        f"SELECT {expression} FROM '{path}'", "finite", compare_first=True)

    def test_aliased_scalar_count_star_selects_shared_provider_on_every_surface(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        schema = pa.schema([pa.field("entity", pa.uint32(), nullable=False)])
        with tempfile.TemporaryDirectory(prefix="shardloom-aliased-count-star-") as directory:
            for name, rows, expected in (("nonempty", [{"entity": 4}, {"entity": 9}], 2),
                                         ("empty", [], 0)):
                path = Path(directory) / f"{name}.vortex"
                source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
                session.plan(native.Relation.scan("memory://input"),
                             sources=[("memory://input", source)]).write(path, "write_vortex")
                frame = sl.read_vortex(path, client=client).agg("COUNT(*) AS record_total")
                relation = native.Relation.scan(str(path)).aggregate(
                    [], [("count", None, "record_total")])
                sql = f"SELECT COUNT(*) AS record_total FROM '{path}'"
                tables = self.all_surfaces(frame, relation, sql, {
                    "local_primitive_arrays_read_count": "0",
                    "local_primitive_native_io_certificate_path_id": "native_vortex_source_to_scalar_count_result",
                    "local_primitive_scan_projection_columns": "[]",
                    "local_primitive_scan_metadata_completed": "true",
                    "local_primitive_footer_dtype_summary": "not_required_for_exact_footer_count",
                    "local_primitive_embedded_layout_status": "footer_row_count_available",
                }, report_check=lambda get: self.assert_execution_shape(
                    get, 1, "group0.Count/file1", "file_count",
                ))
                for table in tables:
                    self.assertEqual(table.to_pylist(), [{"record_total": expected}])
                    self.assertEqual(table.schema.field("record_total").type, pa.uint64())
                    self.assertEqual(table.schema, tables[0].schema)

    def test_scalar_aggregate_offset_preserves_empty_schema_on_every_surface(self):
        import shardloom as sl

        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "offset.vortex"
            data = self.session.from_arrow(self.pa.table({"amount": [3, None, 7]}))
            relation = self.native.Relation.scan("memory://input")
            self.session.plan(relation, sources=[("memory://input", data)]).write(path, "write_vortex")
            frame = sl.read_vortex(path, client=client).agg("COUNT(*) AS n", "SUM(amount) AS total")
            typed = self.native.Relation.scan(str(path)).aggregate(
                [], [("count", None, "n"), ("sum", "amount", "total")])
            sql = f"SELECT COUNT(*) AS n, SUM(amount) AS total FROM '{path}'"
            for offset, expected in ((0, [{"n": 3, "total": 10}]), (1, []), (2, [])):
                with self.subTest(offset=offset):
                    tables = self.all_surfaces(
                        frame.limit(1, offset=offset), typed.limit(1, offset=offset),
                        f"{sql} LIMIT 1 OFFSET {offset}")
                    for table in tables:
                        self.assertEqual(table.to_pylist(), expected)
                        self.assertEqual(table.column_names, ["n", "total"])
                        self.assertEqual(table.schema, tables[0].schema)

    def test_dictionary_integer_pages_feed_scalar_totals_on_all_five_surfaces(self):
        import pyarrow.parquet as parquet
        import shardloom as sl

        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        wide = [None, (1 << 63) - 1, -(1 << 63), 2, None, 5, None, -3] * 2051
        narrow = self.pa.array([3, -2, None, 0] * 4102, type=self.pa.int32())
        data = self.pa.table({"amount": wide, "units": narrow})
        measures = ("SUM(units) AS n", "AVG(amount) AS mean", "COUNT(*) AS rows",
                    "SUM(amount) AS net", "COUNT(amount) AS hits")
        expected = [{"n": 4102.0, "mean": 0.6, "rows": len(wide), "net": 6153.0, "hits": 10255}]
        with tempfile.TemporaryDirectory(prefix="shardloom-scalar-integers-") as directory:
            for version in ("1.0", "2.0"):
                path = Path(directory) / f"sales-{version}.parquet"
                parquet.write_table(data, path, row_group_size=4099, data_page_size=1024,
                                    data_page_version=version, use_dictionary=True, write_statistics=False)
                frame = sl.read_parquet(path, client=client).agg(*measures)
                typed = self.native.Relation.scan(str(path)).aggregate([], [
                    ("sum", "units", "n"), ("avg", "amount", "mean"), ("count", None, "rows"),
                    ("sum", "amount", "net"), ("count", "amount", "hits")])
                sql = f"SELECT {', '.join(measures)} FROM '{path}'"
                checks = {"native_source_demand_rows_decoded": str(len(wide)),
                          "native_source_demand_row_groups_read": "5", "native_input_batches": "0",
                          "native_source_metadata_count_sources": "0"}
                with self.subTest(version=version):
                    for result in self.all_surfaces(frame, typed, sql, checks, file_binding=(path, "parquet")):
                        self.assertEqual(result.to_pylist(), expected)
                # Without SUM or AVG, neither counts nor referenced extrema
                # need expansion when the footer has no statistics.
                measures_only = ("COUNT(*) AS rows", "COUNT(amount) AS hits",
                                 "MIN(units) AS lo", "MAX(units) AS hi")
                frame = sl.read_parquet(path, client=client).agg(*measures_only)
                typed = self.native.Relation.scan(str(path)).aggregate([], [
                    ("count", None, "rows"), ("count", "amount", "hits"),
                    ("min", "units", "lo"), ("max", "units", "hi")])
                sql = f"SELECT {', '.join(measures_only)} FROM '{path}'"
                with self.subTest(version=version, extrema=True):
                    for result in self.all_surfaces(frame, typed, sql, checks, file_binding=(path, "parquet")):
                        self.assertEqual(result.to_pylist(), [
                            {"rows": len(wide), "hits": 10255, "lo": -2, "hi": 3}
                        ])

    def test_numeric_writer_design_survives_reopen_dense_and_selected_reads(self):
        from decimal import Decimal
        import pyarrow.parquet as parquet
        import shardloom as sl

        rows = 8195
        costs = [None if i % 19 == 0 else Decimal((i - 4097) * 103).scaleb(-2)
                 for i in range(rows)]
        rates = [Decimal(i % 11).scaleb(-2) for i in range(rows)]
        dtype = self.pa.decimal128(15, 2)
        data = self.pa.table({"cost": self.pa.array(costs, type=dtype),
                              "rate": self.pa.array(rates, type=dtype)})
        with tempfile.TemporaryDirectory() as folder, sl.context(
            transport="native", memory_bytes=64 << 20, max_parallelism=2,
        ) as ctx:
            source = Path(folder) / "source.arrow"
            with self.pa.ipc.new_file(str(source), data.schema) as writer:
                writer.write_table(data, max_chunksize=2048)
            path = Path(folder) / "output.parquet"
            ctx.read_arrow_ipc(source).write_parquet(path, check=True)
            independent = parquet.ParquetFile(path)
            self.assertEqual(independent.read(), data)
            for i in range(independent.num_row_groups):
                group = independent.metadata.row_group(i)
                self.assertIn("BYTE_STREAM_SPLIT", group.column(0).encodings)
                self.assertIn("RLE_DICTIONARY", group.column(1).encodings)
                self.assertEqual(group.column(0).compression, "SNAPPY")
            frame = ctx.read_parquet(path)
            self.assertEqual(frame.collect(check=True).to_arrow(), data)
            for predicate in ("", " WHERE rate >= 0.07"):
                with self.subTest(predicate=predicate):
                    result = ctx.sql(
                        f"SELECT SUM(cost) AS total, COUNT(cost) AS n FROM sales{predicate}",
                        relations={"sales": frame},
                    ).collect(check=True, reuse=False)
                    self.assertFalse(result.fallback_attempted or result.external_engine_invoked)
                    included = [v for v, r in zip(costs, rates)
                                if v is not None and (not predicate or r >= Decimal("0.07"))]
                    self.assertEqual(result.to_arrow().to_pylist(), [
                        {"total": sum(included), "n": len(included)},
                    ])

    def test_numeric_prefix_is_independent_of_ipc_framing_and_destination_count(self):
        from decimal import Decimal
        import pyarrow.parquet as parquet
        import shardloom as sl

        with tempfile.TemporaryDirectory() as folder, sl.context(
            transport="native", memory_bytes=32 << 20, max_parallelism=1,
        ) as ctx:
            for n in (511, 512, 600, 639, 640, 1023, 1024, 1025):
                data = self.pa.table({
                    "price": self.pa.array([Decimal(i - 325).scaleb(-2) if i % 13 else None
                                            for i in range(n)], type=self.pa.decimal128(15, 2)),
                    "rate": self.pa.array([i % 11 for i in range(n)], type=self.pa.int64()),
                })
                for width in (2048, 79):
                    source = Path(folder) / f"{n}-{width}.arrow"
                    with self.pa.ipc.new_file(str(source), data.schema) as writer:
                        writer.write_table(data, max_chunksize=width)
                    for fanout in (False, True):
                        with self.subTest(rows=n, fragment=width, fanout=fanout):
                            path = Path(folder) / f"{n}-{width}-{fanout}.parquet"
                            frame = ctx.read_arrow_ipc(source)
                            if fanout:
                                frame.fanout({"parquet": path, "arrow_ipc": path.with_suffix(".ipc")},
                                             reuse=False, check=True)
                                with self.pa.ipc.open_file(str(path.with_suffix(".ipc"))) as reader:
                                    self.assertEqual(reader.read_all(), data)
                            else:
                                frame.write_parquet(path, check=True)
                            independent = parquet.ParquetFile(path)
                            self.assertEqual(independent.read(), data)
                            for i in range(independent.num_row_groups):
                                group = independent.metadata.row_group(i)
                                self.assertEqual("BYTE_STREAM_SPLIT" in group.column(0).encodings, n >= 512)
                                self.assertIn("RLE_DICTIONARY", group.column(1).encodings)

    def test_numeric_writer_objectives_survive_native_export_and_shared_fanout(self):
        from decimal import Decimal
        import pyarrow.parquet as parquet
        import shardloom as sl

        # One prefix scope per real output. Both distributions change after the
        # prefix. NULL density and physical coefficient width are independent.
        pa = self.pa
        rows = 65_537
        price = pa.decimal128(15, 2)

        def coefficient(i, diverse):
            return Decimal((i - 4097) * 103 if diverse else i % 11).scaleb(-2)

        data = pa.table({
            "id": pa.array(range(rows), pa.int64()),
            "price": pa.array([coefficient(i, i < 2048) for i in range(rows)], price),
            "rate": pa.array([coefficient(i, i >= 2048) for i in range(rows)], price),
            "sparse": pa.array([coefficient(i, True) if i % 17 == 3 else None
                                for i in range(rows)], price),
            "wide": pa.array([Decimal(10**21 + i).scaleb(-3)
                              for i in range(rows)], pa.decimal128(25, 3)),
        })
        with tempfile.TemporaryDirectory() as folder, sl.context(
            transport="native", memory_bytes=64 << 20, max_parallelism=2,
        ) as ctx:
            root = Path(folder)
            source = root / "source.arrow"
            with pa.ipc.new_file(str(source), data.schema) as writer:
                writer.write_table(data, max_chunksize=2048)
            frame = ctx.read_arrow_ipc(source)
            first = root / "ordinary.vortex"
            reports = [frame.write_vortex(first, check=True)]
            targets = {"vortex": root / "bulk.vortex", "parquet": root / "bulk.parquet"}
            shared = frame.fanout(targets, check=True)
            self.assertEqual(shared.envelope.field_int("native_vortex_result_export_execution_count"), 1)
            reports.append(shared)
            self.assertEqual(set(root.iterdir()), {source, first, *targets.values()})
            for path in (first, targets["vortex"]):
                actual = ctx.read_vortex(path).collect(check=True)
                reports.append(actual)
                self.assertEqual(actual.to_arrow(), data)
            independent = parquet.ParquetFile(targets["parquet"])
            self.assertEqual(independent.schema_arrow, data.schema)
            self.assertEqual(independent.read(), data)
            for i in range(independent.num_row_groups):
                group = independent.metadata.row_group(i)
                self.assertEqual([j for j in range(group.num_columns)
                                  if "BYTE_STREAM_SPLIT" in group.column(j).encodings], [1])
                self.assertEqual(group.column(1).physical_type, "INT64")
                self.assertEqual(group.column(1).compression, "SNAPPY")
                self.assertEqual(group.column(4).physical_type, "FIXED_LEN_BYTE_ARRAY")
            for report in reports:
                self.assertEqual(report.envelope.field_map["fallback_attempted"], "false")
                self.assertEqual(report.envelope.field_map["external_engine_invoked"], "false")

    def test_direct_parquet_metadata_count_all_five_surfaces_and_owned_outputs(self):
        if __package__:
            from .native_metadata_count_cases import check_counts_and_outputs
        else:
            from native_metadata_count_cases import check_counts_and_outputs
        check_counts_and_outputs(self)

    def test_regional_vortex_aggregate_partials_all_five_surfaces(self):
        if __package__:
            from .native_regional_aggregate_cases import check_surfaces
        else:
            from native_regional_aggregate_cases import check_surfaces
        check_surfaces(self)

    def test_regional_vortex_aggregate_owned_outputs_survive_source_teardown(self):
        if __package__:
            from .native_regional_aggregate_cases import check_owned_outputs
        else:
            from native_regional_aggregate_cases import check_owned_outputs
        check_owned_outputs(self)

    def test_text_membership_and_substring_on_all_five_surfaces(self):
        if __package__:
            from .native_dictionary_text_cases import check_text_alternatives
        else:
            from native_dictionary_text_cases import check_text_alternatives
        check_text_alternatives(self)

    def test_dictionary_text_consumers_all_five_surfaces(self):
        if __package__:
            from .native_dictionary_text_cases import check_surfaces
        else:
            from native_dictionary_text_cases import check_surfaces
        check_surfaces(self)

    def test_dictionary_text_owned_outputs_and_changed_source(self):
        if __package__:
            from .native_dictionary_text_cases import check_owned_and_changed_source
        else:
            from native_dictionary_text_cases import check_owned_and_changed_source
        check_owned_and_changed_source(self)

    def test_ipc_file_counts_across_all_five_surfaces(self):
        if __package__:
            from .native_metadata_count_cases import check_ipc_file_counts
        else:
            from native_metadata_count_cases import check_ipc_file_counts
        check_ipc_file_counts(self)

    def test_ipc_count_boundaries_across_all_five_surfaces(self):
        if __package__:
            from .native_metadata_count_cases import check_ipc_count_boundaries
        else:
            from native_metadata_count_cases import check_ipc_count_boundaries
        check_ipc_count_boundaries(self)

    def test_direct_parquet_metadata_count_declines_other_aggregate_domains(self):
        if __package__:
            from .native_metadata_count_cases import check_declines
        else:
            from native_metadata_count_cases import check_declines
        check_declines(self)

    def test_parquet_union_hive_count_and_pruning_survive_all_five_surfaces(self):
        if __package__:
            from .native_metadata_count_cases import check_mapped_sources
        else:
            from native_metadata_count_cases import check_mapped_sources
        check_mapped_sources(self)

    def test_staged_parquet_keys_and_payload_survive_different_batch_boundaries(self):
        if __package__:
            from .native_adaptive_resource_cases import check_staged_keys
        else:
            from native_adaptive_resource_cases import check_staged_keys
        check_staged_keys(self)

    def test_direct_vortex_imports_leave_columns_readable_separately_on_all_five_surfaces(self):
        if __package__:
            from .native_adaptive_resource_cases import check_direct_vortex
        else:
            from native_adaptive_resource_cases import check_direct_vortex
        check_direct_vortex(self)

    def test_reader_projection_rebinds_hidden_predicates_across_nine_inputs_and_five_surfaces(self):
        if __package__:
            from .native_adaptive_resource_cases import check_projection
        else:
            from native_adaptive_resource_cases import check_projection
        check_projection(self)

    def test_orc_decisions_preserve_complete_results_on_all_five_surfaces_and_two_grants(self):
        if __package__:
            from .native_metadata_count_cases import check_orc_decisions
        else:
            from native_metadata_count_cases import check_orc_decisions
        check_orc_decisions(self)

    def test_adaptive_file_and_output_matrix_preserves_all_five_surfaces_and_two_grants(self):
        if __package__:
            from .native_adaptive_resource_cases import check_matrix
        else:
            from native_adaptive_resource_cases import check_matrix
        check_matrix(self)

    def test_text_projection_retains_hidden_predicates_across_public_surfaces(self):
        if __package__:
            from .native_text_projection_cases import check_text_projection
        else:
            from native_text_projection_cases import check_text_projection
        check_text_projection(self)

    def test_delimited_discovery_reuses_group_inputs_across_public_surfaces(self):
        if __package__:
            from .native_text_projection_cases import check_declared_groups
        else:
            from native_text_projection_cases import check_declared_groups
        check_declared_groups(self)

    def test_text_discovery_rejects_invalid_skipped_values_after_limit(self):
        if __package__:
            from .native_text_projection_cases import check_text_discovery_errors
        else:
            from native_text_projection_cases import check_text_discovery_errors
        check_text_discovery_errors(self)

    def test_json_lines_aliases_and_compression_use_shared_direct_reads(self):
        import gzip
        import shardloom as sl

        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        records = [{"id": -1, "label": None}, {"id": 2, "label": "café雪"}]
        content = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in records).encode()
        expr = self.native.Expression
        with tempfile.TemporaryDirectory(prefix="shardloom-json-lines-alias-") as directory:
            root = Path(directory)
            for suffix, data in (
                ("jsonl", content), ("ndjson", content),
                ("ndjson.gz", gzip.compress(content)),
                ("ndjson.zst", self.pa.compress(content, codec="zstd").to_pybytes()),
            ):
                with self.subTest(suffix=suffix):
                    path = root / f"records.{suffix}"
                    path.write_bytes(data)
                    frame = sl.read(path, client=client).filter("id > 0").select("id", "label")
                    relation = self.native.Relation.scan(str(path)).filter(
                        expr.column("id") > expr.literal(0)).project([
                            ("id", expr.column("id")), ("label", expr.column("label"))])
                    sql = f"SELECT id,label FROM '{path}' WHERE id > 0"
                    checks = {"native_source_demand_sources": "1",
                              "native_source_demand_formats": "jsonl",
                              "native_source_demand_prepared_input_bytes_written": "0"}
                    for table in self.all_surfaces(frame, relation, sql, checks,
                                                   file_binding=(path, "ndjson")):
                        self.assertEqual(table.to_pylist(), [records[1]])
                    self.assertEqual(path.read_bytes(), data)
                    self.assertFalse((root / ".shardloom").exists())

    def test_constant_group_reads_only_real_keys_on_every_surface(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        schema = pa.schema([pa.field("unrelated", pa.uint64(), nullable=False),
                            pa.field("label", pa.string(), nullable=False)])
        with tempfile.TemporaryDirectory(prefix="shardloom-constant-group-") as directory:
            for empty in (False, True):
                path = Path(directory) / f"input-{empty}.vortex"
                rows = [] if empty else [dict(unrelated=index, label=label)
                                         for index, label in enumerate(("a", "b", "a", "a"))]
                source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
                session.plan(native.Relation.scan("memory://input"),
                             sources=[("memory://input", source)]).write(path, "write_vortex")
                frame = (sl.read_vortex(path, client=client).select("1 AS literal_1", "label")
                         .group_by("literal_1", "label").agg(c="COUNT(*)")
                         .sort("c", descending=True).limit(10))
                relation = (native.Relation.scan(str(path)).project([
                    ("literal_1", expr.literal(1)), ("label", expr.column("label"))])
                    .aggregate(["literal_1", "label"], [("count", None, "c")])
                    .sort([("c", True, None)]).limit(10))
                sql = (f"SELECT 1,label,COUNT(*) AS c FROM '{path}' "
                       "GROUP BY 1,label ORDER BY c DESC LIMIT 10")
                tables = self.all_surfaces(frame, relation, sql, {
                    "local_primitive_scan_projection_columns": '["label"]',
                    "local_primitive_scan_predicate_columns": '[]',
                })
                wanted = [] if empty else [dict(literal_1=1, label="a", c=3),
                                          dict(literal_1=1, label="b", c=1)]
                for table in tables:
                    self.assertEqual(table.to_pylist(), wanted)
                    self.assertEqual(table.schema, tables[0].schema)

    def test_nullable_projection_filter_preserves_rows_on_every_surface(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        schema = pa.schema([pa.field("entity", pa.uint32(), nullable=True),
                            pa.field("amount", pa.uint64(), nullable=False)])
        rows = [{"entity": 3, "amount": 10}, {"entity": None, "amount": 20},
                {"entity": 7, "amount": 30}, {"entity": 2, "amount": 40},
                {"entity": None, "amount": 5}]
        with tempfile.TemporaryDirectory(prefix="shardloom-nullable-filter-project-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            source_frame = sl.read_vortex(path, client=client)
            source_relation = native.Relation.scan(str(path))
            cases = [
                (source_frame.filter(sl.col("amount") >= 20).select("entity AS key", "amount AS paid"),
                 source_relation.filter(expr.column("amount") >= expr.literal(20)).project([
                     ("key", expr.column("entity")), ("paid", expr.column("amount"))]),
                 f"SELECT entity AS key,amount AS paid FROM '{path}' WHERE amount >= 20",
                 [{"key": None, "paid": 20}, {"key": 7, "paid": 30},
                  {"key": 2, "paid": 40}]),
                (source_frame.filter(sl.col("amount") > 100).select("entity AS key", "amount AS paid"),
                 source_relation.filter(expr.column("amount") > expr.literal(100)).project([
                     ("key", expr.column("entity")), ("paid", expr.column("amount"))]),
                 f"SELECT entity AS key,amount AS paid FROM '{path}' WHERE amount > 100", []),
            ]
            for index, (frame, relation, sql, wanted) in enumerate(cases):
                with self.subTest(case=index):
                    tables = self.all_surfaces(frame, relation, sql)
                    for table in tables:
                        self.assertEqual(table.to_pylist(), wanted)
                        self.assertEqual(table.schema, tables[0].schema)
                    self.assertTrue(tables[0].schema.field("key").nullable)
                    self.assertEqual(tables[0].schema.field("key").type, pa.uint32())
                    self.assertEqual(tables[0].schema.field("paid").type, pa.uint64())

    def test_grouped_nonnull_mean_ordering_selects_shared_provider_on_every_surface(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        schema = pa.schema([pa.field("key", pa.uint32(), nullable=False),
                            pa.field("text", pa.string(), nullable=False)])
        rows = [{"key": 2, "text": "é"}, {"key": 1, "text": "a"},
                {"key": 2, "text": "long"}, {"key": 1, "text": "longer"}]
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-grouped-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            frame = (sl.read_vortex(path, client=client)
                     .with_column("bytes", sl.col("text").byte_length())
                     .group_by("key").agg(mean="AVG(bytes)", rows="COUNT(*)")
                     .filter(sl.col("rows") > 1).sort("mean", descending=True).limit(2))
            relation = (native.Relation.scan(str(path)).project([
                ("key", expr.column("key")),
                ("bytes", expr.call("octet_length", [expr.column("text")]))])
                .aggregate(["key"], [("avg", "bytes", "mean"), ("count", None, "rows")])
                .filter(expr.column("rows") > expr.literal(1))
                .sort([("mean", True, None)]).limit(2))
            for predicate in ("rows > 1", "COUNT(*) > 1"):
                with self.subTest(predicate=predicate):
                    sql = (f"SELECT key,AVG(octet_length(text)) AS mean,COUNT(*) AS rows FROM '{path}' "
                           f"GROUP BY key HAVING {predicate} ORDER BY mean DESC LIMIT 2")
                    tables = self.all_surfaces(frame, relation, sql, {
                        "local_primitive_report_present": "true",
                        "local_primitive_native_io_certificate_path_id": "native_vortex_source_to_scalar_aggregate_result",
                        "local_primitive_projected_columns": "key,mean,rows",
                    })
                    for table in tables:
                        self.assertEqual(table.to_pylist(), [{"key": 1, "mean": 3.5, "rows": 2},
                                                             {"key": 2, "mean": 3.0, "rows": 2}])
                        self.assertEqual(table.schema, tables[0].schema)

    def test_mixed_numeric_having_is_exact_on_every_surface(self):
        import operator
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        cases = [
            ("sum", pa.float64(), [9007199254740992.0, 9007199254740994.0], 9007199254740993),
            ("avg", pa.float64(), [9007199254740992.0, 9007199254740994.0], 9007199254740993),
            ("min", pa.uint64(), [9223372036854775808, 9223372036854775809], 9223372036854775808.0),
            ("max", pa.int64(), [-9007199254740993, -9007199254740992], -9007199254740992.0),
        ]
        for case, (function, dtype, values, threshold) in enumerate(cases):
            schema = pa.schema([pa.field("key", pa.uint32(), nullable=False),
                                pa.field("value", dtype, nullable=False)])
            rows = [{"key": key, "value": value} for key, value in enumerate(values)]
            with tempfile.TemporaryDirectory(prefix="shardloom-numeric-having-") as directory:
                path = Path(directory) / "input.vortex"
                source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
                session.plan(native.Relation.scan("memory://input"),
                             sources=[("memory://input", source)]).write(path, "write_vortex")
                for op, spelling in [(operator.eq, "="), (operator.ne, "!="),
                                     (operator.lt, "<"), (operator.le, "<="),
                                     (operator.gt, ">"), (operator.ge, ">=")]:
                    with self.subTest(case=case, function=function, comparison=spelling):
                        frame = (sl.read_vortex(path, client=client).group_by("key")
                                 .agg(reduced=f"{function.upper()}(value)")
                                 .filter(op(sl.col("reduced"), threshold)).sort("key"))
                        relation = (native.Relation.scan(str(path))
                                    .aggregate(["key"], [(function, "value", "reduced")])
                                    .filter(op(expr.column("reduced"), expr.literal(threshold)))
                                    .sort([("key", False, None)]))
                        statement = (f"SELECT key,{function.upper()}(value) AS reduced FROM '{path}' "
                                     f"GROUP BY key HAVING reduced {spelling} {threshold!r} ORDER BY key")
                        tables = self.all_surfaces(frame, relation, statement)
                        # Python's int/float comparison also retains the exact integer.
                        expected_rows = [{"key": key, "reduced": value}
                                         for key, value in enumerate(values) if op(value, threshold)]
                        for surface, table in zip(
                                ("dataframe", "typed", "python_sql", "workflow", "cli_sql"), tables):
                            with self.subTest(surface=surface):
                                self.assertEqual(table.to_pylist(), expected_rows)
                                self.assertEqual(table.schema, tables[0].schema)

    def test_nullable_having_comparisons_preserve_unknown_on_every_surface(self):
        import operator
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{"key": 1, "value": None}, {"key": 1, "value": None},
                {"key": 2, "value": 0}, {"key": 2, "value": None},
                {"key": 2, "value": 2}, {"key": 3, "value": 1},
                {"key": None, "value": 1}]
        schema = pa.schema([pa.field("key", pa.uint32()), pa.field("value", pa.int64())])
        with tempfile.TemporaryDirectory(prefix="shardloom-nullable-having-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            groups = {1: {"key": 1, "minimum": None, "rows": 2},
                      2: {"key": 2, "minimum": 0, "rows": 3},
                      3: {"key": 3, "minimum": 1, "rows": 1}}
            for column, op, spelling, threshold, keys in [
                ("minimum", operator.lt, "<", 1, [2]),
                ("minimum", operator.ne, "!=", 1, [2]),
                ("key", operator.lt, "<", 2, [1]),
                ("key", operator.ne, "!=", 2, [1, 3]),
            ]:
                with self.subTest(column=column, comparison=spelling):
                    frame = (sl.read_vortex(path, client=client).group_by("key")
                             .agg(minimum="MIN(value)", rows="COUNT(*)")
                             .filter(op(sl.col(column), threshold)).sort("key", nulls="first"))
                    relation = (native.Relation.scan(str(path))
                                .aggregate(["key"], [("min", "value", "minimum"),
                                                     ("count", None, "rows")])
                                .filter(op(expr.column(column), expr.literal(threshold)))
                                .sort([("key", False, "first")]))
                    statement = (f"SELECT key,MIN(value) AS minimum,COUNT(*) AS rows FROM '{path}' "
                                 f"GROUP BY key HAVING {column} {spelling} {threshold} "
                                 "ORDER BY key NULLS FIRST")
                    tables = self.all_surfaces(frame, relation, statement)
                    for surface, table in zip(
                            ("dataframe", "typed", "python_sql", "workflow", "cli_sql"), tables):
                        with self.subTest(surface=surface):
                            self.assertEqual(table.to_pylist(), [groups[key] for key in keys])
                            self.assertEqual(table.schema, tables[0].schema)

            # Moving SQL through typed admission must retain the existing names
            # assigned by the primitive frontend to unaliased aggregate outputs.
            for predicate in ("MIN(value) < 1", "min_value_1 < 1"):
                with self.subTest(unaliased_having=predicate):
                    frame = (sl.read_vortex(path, client=client).group_by("key")
                             .agg(min_value_1="MIN(value)", count_all_2="COUNT(*)")
                             .filter(sl.col("min_value_1") < 1).sort("key", nulls="first"))
                    relation = (native.Relation.scan(str(path))
                                .aggregate(["key"], [("min", "value", "min_value_1"),
                                                     ("count", None, "count_all_2")])
                                .filter(expr.column("min_value_1") < expr.literal(1))
                                .sort([("key", False, "first")]))
                    statement = (f"SELECT key,MIN(value),COUNT(*) FROM '{path}' "
                                 f"GROUP BY key HAVING {predicate} ORDER BY key NULLS FIRST")
                    tables = self.all_surfaces(frame, relation, statement)
                    for table in tables:
                        self.assertEqual(table.to_pylist(),
                                         [{"key": 2, "min_value_1": 0, "count_all_2": 3}])
                        self.assertEqual(table.schema, tables[0].schema)

    def test_extended_having_keeps_existing_implicit_output_names(self):
        from decimal import Decimal
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory(prefix="shardloom-extended-having-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.table({
                "value": pa.array([Decimal("1.00"), None, Decimal("2.00")], pa.decimal128(10, 2)),
            }))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            frame = (sl.read_vortex(path, client=client)
                     .agg(min_value="MIN(value)", count_all="COUNT(*)")
                     .filter(sl.col("count_all") > 0))
            relation = (native.Relation.scan(str(path))
                        .aggregate([], [("min", "value", "min_value"), ("count", None, "count_all")])
                        .filter(expr.column("count_all") > expr.literal(0)))
            statement = f"SELECT MIN(value),COUNT(*) FROM '{path}' HAVING COUNT(*) > 0"
            tables = self.all_surfaces(frame, relation, statement)
            for table in tables:
                self.assertEqual(table.to_pylist(), [{"min_value": Decimal("1.00"), "count_all": 3}])
                self.assertEqual(table.schema, tables[0].schema)

    def test_string_comparisons_preserve_literal_content_on_every_surface(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        needles = ("", " ", "  text  ", "é", " O'Reilly ", "123", "a,b", "a;b", "a|b")
        values = [None, "text", *needles]
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-literals-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.table({"text": pa.array(values, type=pa.string())}))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            for needle in needles:
                for equal in (True, False):
                    with self.subTest(needle=needle, equal=equal):
                        predicate = sl.col("text") == needle if equal else sl.col("text") != needle
                        frame = sl.read_vortex(path, client=client).filter(predicate).select("text")
                        left, right = expr.column("text"), expr.literal(needle)
                        relation = native.Relation.scan(str(path)).filter(left == right if equal else left != right)
                        literal = "'" + needle.replace("'", "''") + "'"
                        sql = f"SELECT text FROM '{path}' WHERE text {'=' if equal else '!='} {literal}"
                        tables = self.all_surfaces(frame, relation, sql)
                        wanted = [{"text": value} for value in values
                                  if value is not None and (value == needle) == equal]
                        for surface, table in zip(
                            ("dataframe", "typed", "python_sql", "workflow", "cli_sql"), tables
                        ):
                            with self.subTest(surface=surface):
                                self.assertEqual(table.to_pylist(), wanted)
                                self.assertEqual(table.schema, tables[0].schema)
            for needle in (" ", "123", "a,b", "a;b", "a|b"):
                with self.subTest(contains=needle):
                    frame = sl.read_vortex(path, client=client).filter(sl.col("text").contains(needle))
                    relation = native.Relation.scan(str(path)).filter(
                        expr.call("contains", [expr.column("text"), expr.literal(needle)]))
                    sql = f"SELECT * FROM '{path}' WHERE text LIKE '%{needle}%'"
                    wanted = [{"text": value} for value in values if value is not None and needle in value]
                    for table in self.all_surfaces(frame, relation, sql):
                        self.assertEqual(table.to_pylist(), wanted)
            frame = sl.read_vortex(path, client=client).filter(sl.col("text").isin("", "123", "a,b"))
            column = expr.column("text")
            predicate = (column == expr.literal("")) | (column == expr.literal("123")) | (column == expr.literal("a,b"))
            relation = native.Relation.scan(str(path)).filter(predicate)
            sql = f"SELECT * FROM '{path}' WHERE text IN ('', '123', 'a,b')"
            wanted = [{"text": value} for value in values if value in ("", "123", "a,b")]
            for table in self.all_surfaces(frame, relation, sql):
                self.assertEqual(table.to_pylist(), wanted)

    def test_typed_unary_families_preserve_nulls_schema_order_and_reuse(self):
        native, session = self.native, self.session
        for shape, rows in (("mixed", ROWS), ("empty", []), ("nulls", [dict.fromkeys(SCHEMA)] * 3)):
            source = session.from_arrow(self.pa.Table.from_pylist(rows, schema=arrow_schema()))
            scan = native.Relation.scan("memory://unary").limit(len(rows))
            for kind in KINDS:
                with self.subTest(kind=kind, shape=shape):
                    relation = typed_unary(scan, kind)
                    plan = session.plan(relation, sources=[("memory://unary", source)])
                    wanted = self.pa.Table.from_pylist(expected(kind, rows), schema=arrow_schema(kind))
                    for repetition in range(2):
                        result = plan.collect()
                        actual = self.table(result)
                        self.assertTrue(actual.equals(wanted, check_metadata=True), (actual, wanted))
                        self.assertEqual(result.report["resident_relational_declaration_reused"],
                                         "true" if repetition else "false")

    def test_default_decimal_ratios_and_means_match_all_five_surfaces(self):
        from decimal import Decimal
        import pyarrow.parquet as parquet
        import shardloom as sl

        pa, native = self.pa, self.native
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory(prefix="shardloom-decimal-ratios-") as directory:
            path = Path(directory) / "amounts.parquet"
            values = [Decimal("1.00"), Decimal("-2.00"), None, Decimal("2.00")]
            parquet.write_table(pa.table({"amount": pa.array(values, pa.decimal128(12, 2))}),
                                path, row_group_size=2)
            base = sl.read_parquet(path, client=client)
            scan = native.Relation.scan(str(path))
            expr = native.Expression
            cases = [
                (base.select((sl.col("amount") / 3).alias("ratio")),
                 scan.project([("ratio", expr.column("amount") / expr.literal(3))]),
                 "amount / 3", ["0.333333333333", "-0.666666666667", None, "0.666666666667"]),
                (base.agg(ratio="AVG(amount)"),
                 scan.aggregate([], [("avg", "amount", "ratio")]),
                 "AVG(amount)", ["0.333333333333"]),
            ]
            for frame, relation, operation, ratios in cases:
                with self.subTest(operation=operation):
                    sql = f"SELECT {operation} AS ratio FROM '{path}'"
                    expected = [None if value is None else Decimal(value) for value in ratios]
                    shape = "group0.Avg/batch1" if operation == "AVG(amount)" else "project1.binary/batch1"
                    for result in self.all_surfaces(
                        frame, relation, sql,
                        report_check=lambda get, plan=shape: self.assert_execution_shape(get, 2, plan, plan),
                    ):
                        self.assertEqual(result.schema.field("ratio").type, pa.decimal128(38, 12))
                        self.assertEqual(result["ratio"].to_pylist(), expected)

    def test_sql_arithmetic_uses_shared_signed_float_and_nullable_binding(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        cases = [(pa.uint32(), [None, 0, 1, 2**32 - 1]),
                 (pa.int64(), [None, -(2**53) - 1, -1, 0]),
                 (pa.float64(), [None, -1.5, 0.0, 2.25])]
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-arithmetic-") as directory:
            for index, (dtype, values) in enumerate(cases):
                with self.subTest(dtype=dtype):
                    path = Path(directory) / f"input-{index}.vortex"
                    source = session.from_arrow(pa.table({"n": pa.array(values, type=dtype)}))
                    session.plan(native.Relation.scan("memory://input"),
                                 sources=[("memory://input", source)]).write(path, "write_vortex")
                    frame = (sl.read_vortex(path, client=client).with_column("shifted", sl.col("n") - 3)
                             .group_by("n", "shifted").agg(rows="COUNT(*)").sort("n", nulls="first"))
                    relation = (native.Relation.scan(str(path)).project([
                        ("n", expr.column("n")), ("shifted", expr.column("n") - expr.literal(3))])
                        .aggregate(["n", "shifted"], [("count", None, "rows")])
                        .sort([("n", False, "first")]))
                    sql = (f"SELECT n,n - 3 AS shifted,COUNT(*) AS rows FROM '{path}' "
                           "GROUP BY n,n - 3 ORDER BY n - 3 NULLS FIRST")
                    tables = self.all_surfaces(frame, relation, sql)
                    wanted = [dict(n=value, shifted=None if value is None else value-3, rows=1)
                              for value in values]
                    for table in tables:
                        self.assertEqual(table.to_pylist(), wanted)
                        self.assertEqual(table.schema, tables[0].schema)
                    # The primitive SUM offset also has to bind the expression
                    # before aggregation; cancellation and overflow stay terminal.
                    frame = sl.read_vortex(path, client=client).agg(total="SUM(n - 3)")
                    relation = (native.Relation.scan(str(path))
                                .project([("shifted", expr.column("n") - expr.literal(3))])
                                .aggregate([], [("sum", "shifted", "total")]))
                    tables = self.all_surfaces(frame, relation, f"SELECT SUM(n - 3) AS total FROM '{path}'")
                    for table in tables[1:]:
                        self.assertTrue(table.equals(tables[0], check_metadata=True), (table, tables[0]))
                    # Preserve the established unaliased primitive SQL names
                    # even when the complete statement needs typed binding.
                    frame = sl.read_vortex(path, client=client).agg(
                        sum_n_0="SUM(n)", sum_n_1="SUM(n - 3)")
                    relation = (native.Relation.scan(str(path)).project([
                        ("n", expr.column("n")), ("shifted", expr.column("n") - expr.literal(3))])
                        .aggregate([], [("sum", "n", "sum_n_0"), ("sum", "shifted", "sum_n_1")]))
                    tables = self.all_surfaces(
                        frame, relation, f"SELECT SUM(n),SUM(n - 3) FROM '{path}' ORDER BY SUM(n-3) NULLS FIRST")
                    for table in tables[1:]:
                        self.assertTrue(table.equals(tables[0], check_metadata=True), (table, tables[0]))

    def test_late_duplicate_winners_keep_source_order_on_all_five_surfaces(self):
        import pyarrow.parquet as parquet
        import shardloom as sl

        # The penultimate row adds a unique key. The final row updates a
        # much earlier key so first-seen order cannot stand in for last.
        keys = [None, 30, -7, 8] * 2048 + [9, -7]
        table = self.pa.table({"n": keys, "ordinal": range(len(keys))})
        winners = [
            ("first", [0, 1, 2, 3, 8192]),
            ("last", [8188, 8189, 8191, 8192, 8193]),
            ("false", [8192]),
        ]
        with tempfile.TemporaryDirectory() as folder, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            ipc = Path(folder) / "rows.arrow"
            with self.pa.OSFile(str(ipc), "wb") as stream, self.pa.ipc.new_file(stream, table.schema) as out:
                out.write_table(table, max_chunksize=257)
            paths = [ipc, ipc.with_suffix(".parquet"), ipc.with_suffix(".vortex")]
            parquet.write_table(table, paths[1], row_group_size=257)
            with self.fresh_cli() as cli:
                cli.vortex_prepare(ipc, paths[2], input_format="arrow-ipc", check=True)
            for path in paths:
                for keep, indices in winners:
                    with self.subTest(format=path.suffix, keep=keep):
                        frame = ctx.read(path).drop_duplicates("n", keep=False if keep == "false" else keep)
                        relation = typed_unary(self.native.Relation.scan(str(path)), "dedup-" + keep)
                        wanted = table.take(indices)
                        for result in self.all_surfaces(frame, relation, frame._relation_statement()):
                            self.assertTrue(result.equals(wanted, check_metadata=True), (result, wanted))

    def test_typed_unary_file_input_matches_existing_dataframe_and_sql(self):
        import shardloom as sl
        if __package__:
            from .test_native_unary_binding import apply
        else:
            from test_native_unary_binding import apply

        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-unary-") as directory:
            path = Path(directory) / "input.vortex"
            source = self.session.from_arrow(self.pa.Table.from_pylist(ROWS, schema=arrow_schema()))
            self.session.plan(self.native.Relation.scan("memory://rows"),
                              sources=[("memory://rows", source)]).write(path, "write_vortex")
            for kind in KINDS:
                with self.subTest(kind=kind):
                    typed = typed_unary(self.native.Relation.scan(str(path)), kind)
                    frame = apply(sl.read_vortex(path, client=client), kind)
                    statement = frame._relation_statement()
                    wanted = self.pa.Table.from_pylist(expected(kind, ROWS), schema=arrow_schema(kind))
                    tables = self.all_surfaces(frame, typed, statement)
                    for table in tables:
                        self.assertTrue(table.equals(wanted, check_metadata=True), (table, wanted))

    def test_typed_dynamic_pivot_keeps_downstream_binding_and_reuse(self):
        native, session = self.native, self.session
        expr = native.Expression
        rows = [{"entity": 1, "category": "a", "amount": 3},
                {"entity": 1, "category": "b", "amount": 5},
                {"entity": 2, "category": "a", "amount": 7}]
        source = session.from_rows(rows)
        options = json.dumps({"index": "entity", "columns": "category", "values": "amount", "aggregate": "sum"})
        relation = (native.Relation.scan("memory://pivot").unary("pivot", options)
                    .filter(expr.column("pivot_a") > expr.literal(4.0))
                    .project([("entity", expr.column("entity")), ("amount", expr.column("pivot_a"))]))
        plan = session.plan(relation, sources=[("memory://pivot", source)])
        for _ in range(2):
            self.assertEqual(self.table(plan.collect()).to_pylist(), [{"entity": 2, "amount": 7.0}])
        # The pivot binds its input before the outer projection has a schema.
        # Its join must resolve each declared slot at that same boundary.
        joined = native.Relation.scan("memory://pivot").join(
            native.Relation.scan("memory://keys"), [("entity", "key")],
            [("left", name, name) for name in ("entity", "category", "amount")]
            + [("right", "key", "hidden")], kind="inner")
        keys = session.from_rows([{"key": 1}])
        pivot = session.plan(joined.unary("pivot", options).project([
            ("entity", expr.column("entity")), ("amount", expr.column("pivot_b"))]),
            sources=[("memory://pivot", source), ("memory://keys", keys)])
        for _ in range(2):
            self.assertEqual(self.table(pivot.collect()).to_pylist(), [{"entity": 1, "amount": 5.0}])
        ranged = (native.Relation.scan("memory://pivot").unary("pivot", options)
                  .sort([("entity", False, "first")]).limit(1, offset=1)
                  .project([("entity", expr.column("entity")), ("amount", expr.column("pivot_a"))]))
        sql = ("SELECT entity,pivot_a AS amount FROM PIVOT((SELECT * FROM 'memory://pivot'), "
               f"'{options}') AS p ORDER BY entity NULLS FIRST LIMIT 1 OFFSET 1")
        for ranged_plan in (session.plan(ranged, sources=[("memory://pivot", source)]),
                            session.sql(sql, sources=[("memory://pivot", source)])):
            self.assertEqual(self.table(ranged_plan.collect()).to_pylist(), [{"entity": 2, "amount": 7.0}])
        invalid = native.Relation.scan("memory://pivot").unary("pivot", options).project(
            [("missing", expr.column("pivot_missing"))])
        with self.assertRaises(Exception):
            session.plan(invalid, sources=[("memory://pivot", source)]).collect()

    def test_typed_unary_rejects_invalid_metadata_before_source_access(self):
        scan = self.native.Relation.scan("missing-file-that-must-not-be-opened.vortex")
        cases = [("unknown", "*", None), ("tail", "0", None), ("tail", "-1", None),
                 ("tail", "1", "last"), ("drop_duplicates", "n", "middle"),
                 ("sample", '{"n":1,"fraction":0.5}', None),
                 ("sample", '{"n":1,"unknown":true}', None),
                 ("melt", '{"value_columns":["n"],"unknown":true}', None),
                 ("melt", '{"value_columns":["n"],"value_vars":["n"]}', None),
                 ("explode", '{"column":"n","column":"n"}', None),
                 ("pivot", " " * 65_537, None)]
        for operation, options, keep in cases:
            with self.subTest(operation=operation, options=options[:80]), self.assertRaises(Exception) as caught:
                scan.unary(operation, options, keep=keep)
            self.assertNotIn("No such file", str(caught.exception))

    def test_collection_metadata_and_ordered_fields_match_every_surface(self):
        import shardloom as sl
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            root = Path(directory)
            parts = root / "parts.vortex"
            parts.mkdir()
            source = self.session.from_range("value", 1, 1, 3)
            relation = self.native.Relation.scan("memory://part")
            def write_part(name, first, second):
                columns = [(key, self.native.Expression.column("value")) for key in (first, second)]
                self.session.plan(relation.project(columns), sources=[("memory://part", source)]).write(
                    parts / name, "write_vortex")

            write_part("a.vortex", "x", "y")
            write_part("b.vortex", "x", "y")
            manifest = root / "collection.vortex-manifest"
            manifest.write_text(json.dumps({"inputs": ["parts.vortex/b.vortex", "parts.vortex/a.vortex"]}),
                                encoding="utf8")
            for path in (parts, manifest):
                frame = ctx.read_vortex(path).agg("COUNT(*) AS n")
                typed = self.native.Relation.scan(str(path)).aggregate([], [("count", None, "n")])
                sql = f"SELECT COUNT(*) AS n FROM '{path}'"
                with self.subTest(source=path.name):
                    results = self.all_surfaces(frame, typed, sql, {
                        "local_primitive_arrays_read_count": "0", "data_read": "false",
                        "resident_relational_handle_retained": "false",
                        "resident_relational_declaration_reused": "false",
                        "relational_scan_rows_delivered": "0",
                    }, file_binding=(path, "vortex"),
                        report_check=lambda get: self.assert_execution_shape(
                            get, 1, "group0.Count/UnionAll(file2,file2)", "file_count",
                        ))
                    for table in results:
                        self.assertEqual(table.schema, results[0].schema)
                        self.assertEqual(table.to_pylist(), [{"n": 6}])

            write_part("c.vortex", "y", "x")
            self.refuse_all_surfaces(
                ctx.read_vortex(parts).select("x"),
                self.native.Relation.scan(str(parts)).project([("x", self.native.Expression.column("x"))]),
                f"SELECT x FROM '{parts}'", "different ordered columns", compare_first=True)

    def test_sql_collection_membership_is_rebound_for_directory_and_manifest(self):
        session, native = self.session, self.native
        with tempfile.TemporaryDirectory(prefix="shardloom-sql-collection-") as directory:
            root = Path(directory)
            parts = root / "parts"
            parts.mkdir()
            def write_part(name, start, count):
                source = session.from_range("value", start, 1, count)
                session.plan(native.Relation.scan("memory://part"),
                             sources=[("memory://part", source)]).write(parts / name, "write_vortex")

            write_part("a.vortex", 0, 2)
            manifest = root / "parts.json"
            manifest.write_text(json.dumps({"inputs": ["parts/a.vortex"]}), encoding="utf8")
            plans = [session.sql(f"SELECT COUNT(*) AS total FROM '{path}'", files=[(str(path), "vortex", None)])
                     for path in (parts, manifest)]
            for plan in plans:
                self.assertEqual(self.table(plan.collect()).to_pylist(), [{"total": 2}])
            write_part("b.vortex", 2, 3)
            manifest.write_text(json.dumps({"inputs": ["parts/b.vortex", "parts/a.vortex"]}), encoding="utf8")
            for index, plan in enumerate(plans):
                destination = root / f"current-{index}.vortex"
                report = plan.write(destination, "write_vortex")
                self.assertEqual(report["resident_relational_handle_retained"], "false")
                self.assertEqual(report["resident_native_preparation_reused"], "false")
                reopened = session.plan(native.Relation.scan(str(destination))).collect()
                self.assertEqual(self.table(reopened).to_pylist(), [{"total": 5}])
                result = plan.collect()
                self.assertEqual(self.table(result).to_pylist(), [{"total": 5}])
                self.assertEqual(result.report["resident_native_preparation_reused"], "false")
                self.assertEqual(result.report["resident_relational_handle_retained"], "false")

    def test_dataframe_offsets_keep_operator_position_and_match_typed_sql(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-offset-") as directory:
            path = Path(directory) / "input.vortex"
            data = pa.table({"value": [5, 0, 4, 1, 3, 2]},
                            schema=pa.schema([pa.field("value", pa.int64(), nullable=False)]))
            source = session.from_arrow(data)
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            frame = sl.read_vortex(path, client=client).sort("value")
            typed = native.Relation.scan(str(path)).sort([("value", False, None)])
            ordered = f"SELECT * FROM '{path}' ORDER BY value"
            ranged = f"SELECT * FROM ({ordered} LIMIT 4 OFFSET 1) AS input"
            cases = [
                (frame.limit(2, offset=2), typed.limit(2, offset=2), ordered + " LIMIT 2 OFFSET 2",
                 [{"value": 2}, {"value": 3}]),
                (frame.limit(0, offset=3), typed.limit(0, offset=3), ordered + " LIMIT 0 OFFSET 3", []),
                (frame.limit(4, offset=1).filter(sl.col("value") > 2).sort("value", descending=True),
                 typed.limit(4, offset=1).filter(expr.column("value") > expr.literal(2)).sort([("value", True, None)]),
                 ranged + " WHERE value > 2 ORDER BY value DESC", [{"value": 4}, {"value": 3}]),
                (frame.limit(4, offset=1).agg("SUM(value) AS total"),
                 typed.limit(4, offset=1).aggregate([], [("sum", "value", "total")]),
                 f"SELECT SUM(value) AS total FROM ({ordered} LIMIT 4 OFFSET 1) AS input", [{"total": 10}]),
                (frame.limit(4, offset=1).limit(2, offset=1), typed.limit(4, offset=1).limit(2, offset=1),
                 ranged + " LIMIT 2 OFFSET 1", [{"value": 2}, {"value": 3}]),
            ]
            for index, (declaration, relation, sql, wanted) in enumerate(cases):
                with self.subTest(case=index):
                    results = self.all_surfaces(declaration, relation, sql)
                    for result in results:
                        self.assertEqual(result.to_pylist(), wanted)
                    self.assertTrue(all(table.schema == results[0].schema for table in results))

    def test_shared_scalar_spellings_preserve_nulls_units_and_unicode(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        rows = [{"time": -1, "text": "https://www.example.com/α"},
                {"time": 3661, "text": "http://other.test/path"},
                {"time": None, "text": None}]
        with tempfile.TemporaryDirectory(prefix="shardloom-shared-scalars-") as directory:
            path = Path(directory) / "input.vortex"
            source = session.from_arrow(pa.Table.from_pylist(rows, schema=pa.schema([
                pa.field("time", pa.int64()), pa.field("text", pa.string())])))
            session.plan(native.Relation.scan("memory://input"),
                         sources=[("memory://input", source)]).write(path, "write_vortex")
            functions = [("m", "extract_minute", "time"), ("minute", "date_trunc_minute", "time"),
                         ("domain", "url_domain", "text"), ("regex", "regex_domain", "text"),
                         ("bytes", "octet_length", "text"), ("characters", "length", "text")]
            frame = sl.read_vortex(path, client=client)
            for alias, function, column in functions[:4]:
                frame = frame.with_column(alias, getattr(sl.col(column), function)())
            frame = frame.select("m", "minute", "domain", "regex", "octet_length(text) AS bytes", "length(text) AS characters")
            relation = native.Relation.scan(str(path)).project([
                (alias, expr.call(function, [expr.column(column)])) for alias, function, column in functions])
            sql = "SELECT " + ",".join(f"{function}({column}) AS {alias}" for alias, function, column in functions) + f" FROM '{path}'"
            wanted = [{"m": 59, "minute": -60, "domain": "example.com", "regex": "example.com",
                       "bytes": len(rows[0]["text"].encode()), "characters": len(rows[0]["text"])},
                      {"m": 1, "minute": 3660, "domain": "other.test", "regex": "other.test",
                       "bytes": len(rows[1]["text"].encode()), "characters": len(rows[1]["text"])},
                      dict.fromkeys(alias for alias, _, _ in functions)]
            results = self.all_surfaces(frame, relation, sql)
            for result in results:
                self.assertEqual(result.to_pylist(), wanted)
            self.assertTrue(all(table.schema == results[0].schema for table in results))

    def test_relational_families_share_five_frontdoors(self):
        import shardloom as sl
        native, session, pa = self.native, self.session, self.pa
        expr = native.Expression
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        left_rows = [{"key": 1, "value": 5, "tag": "a"}, {"key": 2, "value": 7, "tag": "b"},
                     {"key": 2, "value": 3, "tag": "b"}, {"key": 3, "value": 11, "tag": "c"}]
        right_rows = [{"key": 2, "value": 20, "tag": "b"}, {"key": 4, "value": 40, "tag": "d"}]
        schema = pa.schema([pa.field("key", pa.int64(), nullable=False),
                            pa.field("value", pa.int64(), nullable=False), pa.field("tag", pa.string(), nullable=False)])
        with tempfile.TemporaryDirectory(prefix="shardloom-five-surfaces-") as directory:
            paths = [Path(directory) / (name + ".vortex") for name in ("left", "right")]
            for path, rows in zip(paths, (left_rows, right_rows), strict=True):
                source = session.from_arrow(pa.Table.from_pylist(rows, schema=schema))
                session.plan(native.Relation.scan("memory://input"),
                             sources=[("memory://input", source)]).write(path, "write_vortex")
            left, right = [sl.read_vortex(path, client=client) for path in paths]
            a, b = [native.Relation.scan(str(path)) for path in paths]
            names = [(name, expr.column(name)) for name in ("key", "value", "tag")]
            inner = b.project([("key", expr.column("key"))])
            cases = [
                ("filter_project", left.filter(sl.col("value") > 4).select("key AS id", "value + 1 AS shifted", "UPPER(tag) AS text"),
                 a.filter(expr.column("value") > expr.literal(4)).project([
                     ("id", expr.column("key")), ("shifted", expr.column("value") + expr.literal(1)),
                     ("text", expr.call("upper", [expr.column("tag")]))]),
                 f"SELECT key AS id,value + 1 AS shifted,UPPER(tag) AS text FROM '{paths[0]}' WHERE value > 4",
                 [{"id": 1, "shifted": 6, "text": "A"}, {"id": 2, "shifted": 8, "text": "B"}, {"id": 3, "shifted": 12, "text": "C"}]),
                ("aggregate", left.group_by("tag").agg(total="SUM(value)", rows="COUNT(*)").sort("tag"),
                 a.aggregate(["tag"], [("sum", "value", "total"), ("count", None, "rows")]).sort([("tag", False, None)]),
                 f"SELECT tag,SUM(value) AS total,COUNT(*) AS rows FROM '{paths[0]}' GROUP BY tag ORDER BY tag",
                 [{"tag": "a", "total": 5, "rows": 1}, {"tag": "b", "total": 10, "rows": 2}, {"tag": "c", "total": 11, "rows": 1}]),
                ("join", left.join(right, on="key", how="left").select("f.key AS key", "f.value AS left_value", "d.value AS right_value"),
                 a.join(b, [("key", "key")], [("left", "key", "key"), ("left", "value", "left_value"), ("right", "value", "right_value")], kind="left"),
                 f"SELECT f.key AS key,f.value AS left_value,d.value AS right_value FROM '{paths[0]}' AS f LEFT JOIN '{paths[1]}' AS d ON f.key = d.key",
                 [dict(key=row["key"], left_value=row["value"], right_value=20 if row["key"] == 2 else None) for row in left_rows]),
                ("window", left.select("key", "value").window(sl.row_number(order_by="value", alias="position")).sort("value"),
                 a.window(["key", "value"], [native.WindowExpression("row_number", "position", order_by=[("value", False, None)])]).sort([("value", False, None)]),
                 f"SELECT key,value,ROW_NUMBER() OVER (ORDER BY value) AS position FROM '{paths[0]}' ORDER BY value",
                 [dict(key=row["key"], value=row["value"], position=i) for i, row in enumerate(sorted(left_rows, key=lambda row: row["value"]), 1)]),
            ]
            for method, kind, sql_op, keys in (("union_all", "union_all", "UNION ALL", [1, 2, 2, 2, 3, 4]),
                                              ("union", "union_distinct", "UNION", [1, 2, 3, 4]),
                                              ("intersect", "intersect", "INTERSECT", [2]),
                                              ("except_", "except", "EXCEPT", [1, 3])):
                cases.append((kind, getattr(left.select("key"), method)(right.select("key")).sort("key"),
                              a.project([("key", expr.column("key"))]).set_operation(inner, kind=kind).sort([("key", False, None)]),
                              f"SELECT key FROM '{paths[0]}' {sql_op} SELECT key FROM '{paths[1]}' ORDER BY key",
                              [{"key": key} for key in keys]))
            subqueries = [
                ("in", sl.col("key").isin_source(str(paths[1]), "key"), "key IN", {"kind": "in", "keys": [("key", "key")]}, [row for row in left_rows if row["key"] == 2]),
                ("exists", sl.exists_source(str(paths[1])), "EXISTS", {"kind": "exists"}, left_rows),
                ("any", sl.any_source("key", ">", str(paths[1]), "key"), "key > ANY", {"kind": "quantified", "keys": [("key", "key")], "comparison": "gt"}, [left_rows[3]]),
                ("all", sl.all_source("key", "<", str(paths[1]), "key"), "key < ALL", {"kind": "quantified", "keys": [("key", "key")], "comparison": "lt", "quantifier": "all"}, [left_rows[0]]),
            ]
            for name, predicate, sql_predicate, options, wanted in subqueries:
                relation = a.subquery(inner, "member", **options).filter(expr.column("member")).project(names)
                cases.append((name, left.filter(predicate), relation,
                              f"SELECT * FROM '{paths[0]}' WHERE {sql_predicate} (SELECT key FROM '{paths[1]}')", wanted))
            options = json.dumps({"index": "key", "columns": "tag", "values": "value", "aggregate": "sum"})
            cases.append(("pivot", left.pivot_table(index="key", columns="tag", values="value", aggfunc="sum").sort("key"),
                          a.unary("pivot", options).sort([("key", False, None)]),
                          f"SELECT * FROM PIVOT((SELECT * FROM '{paths[0]}'), '{options}') AS p ORDER BY key",
                          [{"key": 1, "pivot_a": 5.0, "pivot_b": None, "pivot_c": None},
                           {"key": 2, "pivot_a": None, "pivot_b": 10.0, "pivot_c": None},
                           {"key": 3, "pivot_a": None, "pivot_b": None, "pivot_c": 11.0}]))
            for name, frame, relation, sql, wanted in cases:
                with self.subTest(family=name):
                    tables = self.all_surfaces(frame, relation, sql)
                    for table in tables:
                        self.assertEqual(table.to_pylist(), wanted)
                    self.assertTrue(all(table.schema == tables[0].schema for table in tables),
                                    [str(table.schema) for table in tables])


    def test_avg_exact_reuses_the_window_total_through_public_requests(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        from shardloom import functions as f

        pa = self.pa
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=96 << 20, max_parallelism=2) as ctx:
            root = Path(directory)
            workspace = root / "runs"
            workspace.mkdir()
            path = root / "averages.parquet"
            table = pa.table({
                "g": [1, 2, 1, 1, 2, 3], "pos": list(range(6)),
                "x": [1e16, 2., 1., -1e16, None, None],
                "i": [2**62, 1, 3, -(2**62), None, None],
            })
            parquet.write_table(table, path, row_group_size=2)
            source = ctx.read_parquet(path)
            frame = source.group_by("g").agg(
                exact=f.avg_exact("x"), total=f.sum_exact("x"),
                integer_total=f.sum_exact("i"), integer_mean=f.avg_exact("i"),
                ordinary=f.avg("x"), repeated=f.avg_exact("x"),
            ).sort("g")
            relation = self.native.Relation.scan(str(path)).aggregate(["g"], [
                ("avg_exact", "x", "exact"), ("sum_exact", "x", "total"),
                ("sum_exact", "i", "integer_total"), ("avg_exact", "i", "integer_mean"),
                ("avg", "x", "ordinary"), ("avg_exact", "x", "repeated"),
            ]).sort([("g", False, None)])
            sql = ("SELECT g, avg_exact(x) AS exact, sum_exact(x) AS total, "
                   "sum_exact(i) AS integer_total, avg_exact(i) AS integer_mean, "
                   f"avg(x) AS ordinary, avg_exact(x) AS repeated FROM '{path}' GROUP BY g ORDER BY g")
            expected = {
                "g": [1, 2, 3], "exact": [1/3, 2., None], "total": [1., 2., None],
                "integer_total": [3., 1., None], "integer_mean": [1., 1., None],
                "ordinary": [0., 2., None], "repeated": [1/3, 2., None],
            }
            for result in self.all_surfaces(frame, relation, sql):
                self.assertEqual(result.to_pydict(), expected)
            spilled = frame.collect(check=True, spill={
                "workspace": str(workspace), "quota_bytes": 64 << 20, "buffer_bytes": 1 << 20,
            })
            self.assertEqual(spilled.to_arrow().to_pydict(), expected)
            self.assertFalse(list(workspace.iterdir()))
            multiple = ctx.sql(
                "SELECT avg_exact(x) FILTER (WHERE g=1) AS part, avg_exact(x) AS all_rows, "
                "sum_exact(x) FILTER (WHERE g=1) AS part_total, sum_exact(x) AS net, "
                "avg_exact(x) FILTER (WHERE x<0) AS negatives, stddev_pop(x) AS deviation FROM src",
                relations={"src": source},
            ).collect(check=True).to_arrow()
            self.assertEqual(multiple.column("part").to_pylist(), [1/3])
            self.assertEqual(multiple.column("part_total").to_pylist(), [1.])
            self.assertEqual(multiple.column("net").to_pylist(), [3.])
            self.assertEqual(multiple.column("all_rows").to_pylist(), [0.75])
            self.assertEqual(multiple.column("negatives").to_pylist(), [-1e16])
            self.assertGreater(multiple.column("deviation")[0].as_py(), 1e15)
            window = ctx.sql(
                "SELECT avg_exact(x) OVER (PARTITION BY g ORDER BY pos ROWS BETWEEN UNBOUNDED "
                "PRECEDING AND CURRENT ROW) AS running, sum_exact(x) OVER (PARTITION BY g "
                "ORDER BY pos ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS total, "
                "pos FROM src ORDER BY pos",
                relations={"src": source},
            ).collect(check=True).to_arrow()
            self.assertEqual(window.column("running").to_pylist(), [1e16, 2., 5e15, 1/3, 2., None])
            self.assertEqual(window.column("total").to_pylist(), [1e16, 2., 1e16, 1., 2., None])

    def test_collect_set_uses_distinct_native_values_across_surfaces_and_runs(self):
        import pyarrow.parquet as parquet
        import shardloom as sl
        from shardloom import functions as f

        pa = self.pa
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            root = Path(directory)
            workspace = root / "runs"
            workspace.mkdir()
            base = [("a", "猫", 2), ("a", "b", -3), ("a", "猫", 2), ("a", None, 2),
                    ("a", "", -3), ("b", "b", None), ("c", None, None)]
            records = base * 4
            table = pa.table({"g": [r[0] for r in records], "text": [r[1] for r in records],
                              "i": [r[2] for r in records]})
            expected = [
                {"g": "a", "terms": ["", "b", "猫"], "n": 3, "ids": [-3, 2], "med": 2.0},
                {"g": "b", "terms": ["b"], "n": 1, "ids": None, "med": None},
                {"g": "c", "terms": None, "n": 0, "ids": None, "med": None},
            ]
            for fmt in ("parquet", "vortex"):
                path = root / f"terms.{fmt}"
                if fmt == "parquet":
                    parquet.write_table(table, path, row_group_size=4, use_dictionary=True)
                    source = ctx.read_parquet(path)
                else:
                    ctx.from_arrow_table(table).write_vortex(path, check=True)
                    source = ctx.read_vortex(path)
                frame = source.group_by("g").agg(
                    terms=f.collect_set("text"), n=f.count_distinct("text"),
                    ids=f.collect_set("i"), med=f.median("i"),
                ).sort("g")
                relation = self.native.Relation.scan(str(path)).aggregate(["g"], [
                    ("collect_set", "text", "terms"), ("count_distinct", "text", "n"),
                    ("collect_set", "i", "ids"), ("median", "i", "med"),
                ]).sort([("g", False, None)])
                sql = ("SELECT g, collect_set(text) AS terms, count(DISTINCT text) AS n, "
                       f"collect_set(i) AS ids, median(i) AS med FROM '{path}' GROUP BY g ORDER BY g")
                with self.subTest(fmt=fmt):
                    for result in self.all_surfaces(frame, relation, sql):
                        self.assertEqual(result.to_pylist(), expected)
                    self.assertEqual(frame.collect(check=True, spill={
                        "workspace": str(workspace), "quota_bytes": 64 << 20, "buffer_bytes": 1 << 20,
                    }).to_arrow().to_pylist(), expected)
                    self.assertFalse(list(workspace.iterdir()))
            filtered = ctx.sql(
                "SELECT collect_set(text) FILTER (WHERE i > 0) AS chosen, "
                "collect_set(text) FILTER (WHERE i IS NULL AND text IS NULL) AS empty_set FROM src",
                relations={"src": source},
            )
            self.assertEqual(filtered.collect(check=True).to_arrow().to_pydict(),
                             {"chosen": [["猫"]], "empty_set": [None]})

    def test_collect_set_deduplicates_across_real_spill_boundaries(self):
        import shardloom as sl
        from shardloom import functions as f
        with tempfile.TemporaryDirectory() as directory, sl.context(
                transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            values = [str(i).zfill(1536) for i in reversed(range(21))]
            def batches():
                for _ in range(16):
                    yield self.pa.record_batch({"v": (values + [None] + values[::-1]) * 3})
            frame = ctx.from_batches(batches(), schema={"v": "utf8"}, streaming=True)
            result = frame.agg(items=f.collect_set("v"), count=f.count_distinct("v")).collect(
                check=True, spill={"workspace": directory, "quota_bytes": 64 << 20, "buffer_bytes": 1 << 20},
            )
            self.assertEqual(result.to_arrow().to_pydict(), {"items": [sorted(values)], "count": [len(values)]})
            self.assertGreater(result.envelope.field_int("relational_spill_runs_written"), 1)
            self.assertTrue(result.envelope.field_bool("relational_spill_owned_cleanup_completed"))
            self.assertFalse(result.envelope.fallback.attempted)
            self.assertFalse(list(Path(directory).iterdir()))

    def test_ordered_collections_match_all_five_surfaces(self):
        import shardloom as sl
        from shardloom import functions as f
        import pyarrow.parquet as parquet

        native, session, pa = self.native, self.session, self.pa
        for construct in (
            lambda: native.AggregateMeasure("string_agg", "text", "invalid"),
            lambda: native.AggregateMeasure("list", "value", "invalid", separator=""),
            lambda: native.WindowExpression("string_agg", "invalid", source_column="text"),
            lambda: native.WindowExpression("list", "invalid", source_column="value", separator=""),
        ):
            with self.assertRaisesRegex(ValueError, "separator"):
                construct()
        for separator in (3, True, [], {}):
            with self.assertRaises(TypeError):
                native.AggregateMeasure("string_agg", "text", "invalid", separator=separator)
            with self.assertRaises(TypeError):
                native.WindowExpression("string_agg", "invalid", source_column="text", separator=separator)
        client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(client.close)
        values = [None, 2**60 + 1, 2**60 + 1, 2**60 + 3, 2**60 + 2,
                  8, None, 9, None, None, 0, 1]
        texts = ["z", None, "東京", "", "a", "b", None, "b", None, None, "", ""]
        orders = [3, 2, 1, None, 1, 2, 0, 2, 0, 1, None, 0]
        rows = [{"id": i, "fund": "A" if i < 5 else "B" if i < 8 else "C" if i < 10 else "D",
                 "value": values[i], "text": texts[i], "local_order": orders[i], "unused": "not requested"}
                for i in range(12)]
        schema = pa.schema([pa.field("id", pa.uint64(), nullable=False),
                            pa.field("fund", pa.string(), nullable=False),
                            pa.field("value", pa.uint64()), pa.field("text", pa.string()),
                            pa.field("local_order", pa.int32()),
                            pa.field("unused", pa.string(), nullable=False)])
        table = pa.Table.from_pylist(rows, schema=schema)
        orderspecs = (("default", None), ("asc", False), ("desc", True))

        def ordered(candidates, direction):
            if direction is None:
                return sorted(candidates, key=lambda r: r["id"])
            return sorted(candidates, key=lambda r: (r["local_order"] is None,
                -(r["local_order"] or 0) if direction else (r["local_order"] or 0), r["id"]))

        def list_ref(candidates, direction):
            selected = ordered(candidates, direction)
            return [r["value"] for r in selected] if selected else None

        def string_ref(candidates, direction, separator):
            selected = [r["text"] for r in ordered(candidates, direction) if r["text"] is not None]
            return separator.join(selected) if selected else None

        with tempfile.TemporaryDirectory(prefix="shardloom-ordered-collections-") as directory:
            for source_format in ("vortex", "parquet"):
                path = Path(directory) / f"input.{source_format}"
                if source_format == "vortex":
                    source = session.from_arrow(table)
                    session.plan(native.Relation.scan("memory://ordered-collections"),
                        sources=[("memory://ordered-collections", source)]).write(path, "write_vortex")
                else:
                    parquet.write_table(table, path, row_group_size=1)
                read = sl.read_vortex if source_format == "vortex" else sl.read_parquet
                aliases = ["list_default", "list_asc", "list_desc", "string_default", "string_asc", "string_desc"]
                frame = read(path, client=client).group_by("fund").agg(
                    list_default=f.array_agg("value"),
                    list_asc=f.list("value", order_by=[("local_order", False, "last")]),
                    list_desc=f.array_agg("value", order_by=[("local_order", True, "last")]),
                    string_default=f.string_agg("text", " / "),
                    string_asc=f.string_agg("text", "'東京,", order_by=[("local_order", False, "last")]),
                    string_desc=f.string_agg("text", "", order_by=[("local_order", True, "last")]),
                ).sort("fund")
                measures = [native.AggregateMeasure("list", "value", "list_default"),
                    native.AggregateMeasure("array_agg", "value", "list_asc", order_by=[("local_order", False, "last")]),
                    native.AggregateMeasure("list", "value", "list_desc", order_by=[("local_order", True, "last")]),
                    native.AggregateMeasure("string_agg", "text", "string_default", separator=" / "),
                    native.AggregateMeasure("string_agg", "text", "string_asc", separator="'東京,", order_by=[("local_order", False, "last")]),
                    native.AggregateMeasure("string_agg", "text", "string_desc", separator="", order_by=[("local_order", True, "last")])]
                relation = native.Relation.scan(str(path)).aggregate(["fund"], measures).sort([("fund", False, None)])
                sql_items = ["LIST(value) AS list_default",
                    "ARRAY_AGG(value ORDER BY local_order ASC NULLS LAST) AS list_asc",
                    "LIST(value ORDER BY local_order DESC NULLS LAST) AS list_desc",
                    "STRING_AGG(text, ' / ') AS string_default",
                    "STRING_AGG(text, '''東京,' ORDER BY local_order ASC NULLS LAST) AS string_asc",
                    "STRING_AGG(text, '' ORDER BY local_order DESC NULLS LAST) AS string_desc"]
                grouped_sql = f"SELECT fund,{','.join(sql_items)} FROM '{path}' GROUP BY fund ORDER BY fund"
                expected = [{"fund": fund,
                    **{f"list_{mode}": list_ref([r for r in rows if r["fund"] == fund], direction)
                       for mode, direction in orderspecs},
                    "string_default": string_ref([r for r in rows if r["fund"] == fund], None, " / "),
                    "string_asc": string_ref([r for r in rows if r["fund"] == fund], False, "'東京,"),
                    "string_desc": string_ref([r for r in rows if r["fund"] == fund], True, "")}
                    for fund in ("A", "B", "C", "D")]
                demand = {"native_source_demand_projected_columns": "4",
                          "native_source_demand_available_columns": "6"} if source_format == "parquet" else None
                for actual in self.all_surfaces(frame, relation, grouped_sql, demand):
                    self.assertEqual(actual.column_names, ["fund", *aliases])
                    self.assertEqual(actual.schema.field("fund").type, pa.string())
                    self.assertFalse(actual.schema.field("fund").nullable)
                    for name in ("list_default", "list_asc", "list_desc"):
                        self.assertEqual(actual.schema.field(name).type, pa.list_(pa.field("item", pa.uint64(), nullable=True)))
                        self.assertTrue(actual.schema.field(name).nullable)
                    for name in aliases[3:]:
                        self.assertEqual(actual.schema.field(name).type, pa.string())
                        self.assertTrue(actual.schema.field(name).nullable)
                    self.assertEqual(actual.to_pylist(), expected)

                window_spec = sl.Window.partition_by("fund").order_by("id").rows_between(-1, 1)
                window_exprs = [
                    f.array_agg("value").over(window_spec).alias("list_default"),
                    f.list("value", order_by=[("local_order", False, "last")]).over(window_spec).alias("list_asc"),
                    f.array_agg("value", order_by=[("local_order", True, "last")]).over(window_spec).alias("list_desc"),
                    f.string_agg("text", " / ").over(window_spec).alias("string_default"),
                    f.string_agg("text", "'東京,", order_by=[("local_order", False, "last")]).over(window_spec).alias("string_asc"),
                    f.string_agg("text", "", order_by=[("local_order", True, "last")]).over(window_spec).alias("string_desc"),
                ]
                frame = native.WindowFrame(
                    "rows", ("preceding", native.FrameOffset.number(native.Expression.literal(1))),
                    ("following", native.FrameOffset.number(native.Expression.literal(1))),
                )
                window_measures = [
                    native.WindowExpression("list", "list_default", source_column="value",
                        partition_by=["fund"], order_by=[("id", False, None)], frame=frame),
                    native.WindowExpression("array_agg", "list_asc", source_column="value",
                        aggregate_order_by=[("local_order", False, "last")], partition_by=["fund"],
                        order_by=[("id", False, None)], frame=frame),
                    native.WindowExpression("list", "list_desc", source_column="value",
                        aggregate_order_by=[("local_order", True, "last")], partition_by=["fund"],
                        order_by=[("id", False, None)], frame=frame),
                    native.WindowExpression("string_agg", "string_default", source_column="text", separator=" / ",
                        partition_by=["fund"], order_by=[("id", False, None)], frame=frame),
                    native.WindowExpression("string_agg", "string_asc", source_column="text", separator="'東京,",
                        aggregate_order_by=[("local_order", False, "last")], partition_by=["fund"],
                        order_by=[("id", False, None)], frame=frame),
                    native.WindowExpression("string_agg", "string_desc", source_column="text", separator="",
                        aggregate_order_by=[("local_order", True, "last")], partition_by=["fund"],
                        order_by=[("id", False, None)], frame=frame),
                ]
                window_relation = native.Relation.scan(str(path)).window(["id", "fund"], window_measures).sort(
                    [("id", False, None)])
                clause = " OVER (PARTITION BY fund ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)"
                window_sql_items = [
                    f"LIST(value){clause} AS list_default",
                    f"ARRAY_AGG(value ORDER BY local_order ASC NULLS LAST){clause} AS list_asc",
                    f"LIST(value ORDER BY local_order DESC NULLS LAST){clause} AS list_desc",
                    f"STRING_AGG(text, ' / '){clause} AS string_default",
                    f"STRING_AGG(text, '''東京,' ORDER BY local_order ASC NULLS LAST){clause} AS string_asc",
                    f"STRING_AGG(text, '' ORDER BY local_order DESC NULLS LAST){clause} AS string_desc",
                ]
                window_sql = f"SELECT id,fund,{','.join(window_sql_items)} FROM '{path}' ORDER BY id"
                window_expected = []
                for row in rows:
                    candidates = [other for other in rows if other["fund"] == row["fund"]
                                  and abs(other["id"] - row["id"]) <= 1]
                    window_expected.append({"id": row["id"], "fund": row["fund"],
                        "list_default": list_ref(candidates, None),
                        "list_asc": list_ref(candidates, False),
                        "list_desc": list_ref(candidates, True),
                        "string_default": string_ref(candidates, None, " / "),
                        "string_asc": string_ref(candidates, False, "'東京,"),
                        "string_desc": string_ref(candidates, True, "")})
                window_demand = {"native_source_demand_projected_columns": "5",
                                 "native_source_demand_available_columns": "6"} if source_format == "parquet" else None
                for actual in self.all_surfaces(
                    read(path, client=client).select("id", "fund", *window_exprs).sort("id"),
                    window_relation, window_sql, window_demand,
                ):
                    self.assertEqual(actual.column_names, ["id", "fund", *aliases])
                    self.assertEqual(actual.schema.field("id").type, pa.uint64())
                    self.assertFalse(actual.schema.field("id").nullable)
                    self.assertEqual(actual.schema.field("fund").type, pa.string())
                    self.assertFalse(actual.schema.field("fund").nullable)
                    for name in ("list_default", "list_asc", "list_desc"):
                        self.assertEqual(actual.schema.field(name).type, pa.list_(pa.field("item", pa.uint64(), nullable=True)))
                        self.assertTrue(actual.schema.field(name).nullable)
                    for name in aliases[3:]:
                        self.assertEqual(actual.schema.field(name).type, pa.string())
                        self.assertTrue(actual.schema.field(name).nullable)
                    self.assertEqual(actual.to_pylist(), window_expected)

                # The empty filtered scalar aggregate checks empty-input NULLs on every surface.
                empty_frame = read(path, client=client).filter("id < 0").agg(
                    list_empty=f.array_agg("value"), string_empty=f.string_agg("text", ""))
                empty_relation = native.Relation.scan(str(path)).filter(
                    native.Expression.column("id") < native.Expression.literal(0)).aggregate([], [
                    native.AggregateMeasure("list", "value", "list_empty"),
                    native.AggregateMeasure("string_agg", "text", "string_empty", separator="")])
                empty_sql = f"SELECT LIST(value) AS list_empty, STRING_AGG(text, '') AS string_empty FROM '{path}' WHERE id < 0"
                for actual in self.all_surfaces(empty_frame, empty_relation, empty_sql):
                    self.assertEqual(actual.column_names, ["list_empty", "string_empty"])
                    self.assertEqual(actual.schema.field("list_empty").type,
                                     pa.list_(pa.field("item", pa.uint64(), nullable=True)))
                    self.assertTrue(actual.schema.field("list_empty").nullable)
                    self.assertEqual(actual.schema.field("string_empty").type, pa.string())
                    self.assertTrue(actual.schema.field("string_empty").nullable)
                    self.assertEqual(actual.to_pylist(), [{"list_empty": None, "string_empty": None}])


if __name__ == "__main__":
    unittest.main()
