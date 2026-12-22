# SPDX-License-Identifier: Apache-2.0
"""Public SQL coverage recovered from sql_local_source_runtime_smoke.rs at 42eb2a033.

The fixture identifies each statement by its original line. It checks 150
typed answers and 29 explicit rejections. The default decimal divisions at
lines 3186 and 3237 round once at scale 12, including repeating quotients.
Other cases cover typed temporal scalars, floating SUM results and a single
type per CSV column. The date fill at line 4504 casts CSV text explicitly.
The old CLI route is retired.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import tempfile
import unittest

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


FIXTURE = Path(__file__).parent / "fixtures" / "native_sql_regressions.json"


def expected_row(row, types):
    expected = dict(row)
    for name, dtype in types.items():
        value = expected[name]
        if value is None:
            continue
        if dtype == "decimal128":
            expected[name] = Decimal(value)
        elif dtype == "date32":
            expected[name] = date.fromisoformat(value)
        elif dtype == "timestamp_micros":
            # The old JSONL form used Z for naive UTC microseconds.
            if not value.endswith("Z"):
                raise ValueError("expected an archived UTC timestamp")
            expected[name] = datetime.fromisoformat(value[:-1])
    return expected


def typed_cells(row):
    # bool, int and float can compare equal in Python.
    return tuple(
        (name, type(value), value.as_tuple() if isinstance(value, Decimal) else value)
        for name, value in row.items()
    )


class NativeSqlRegressionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _load_native()
        import shardloom as sl

        cls.sl = sl

    def test_read_only_sql_on_original_source_values(self):
        from shardloom.errors import ShardLoomCommandError

        cases = json.loads(FIXTURE.read_text(encoding="utf-8"))
        self.assertEqual(len(cases), 179)
        self.assertEqual(sum("error" in case for case in cases), 29)
        self.assertEqual(len({case["line"] for case in cases}), len(cases))
        with tempfile.TemporaryDirectory() as directory, self.sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as context:
            for case in cases:
                line = case["line"]
                with self.subTest(line=line, sql=case["sql"]):
                    paths = []
                    for i, source in enumerate(case["inputs"]):
                        ext = source["format"]
                        self.assertIn(ext, ("csv", "json", "jsonl", "ndjson"))
                        path = Path(directory) / f"input-{line}-{i}.{ext}"
                        path.write_bytes(source["data"].encode("utf-8"))
                        paths.append(path.as_posix().replace("'", "''"))
                    sql = case["sql"].format(*paths)
                    if "error" in case:
                        self.assertNotIn("rows", case)
                        with self.assertRaises(ShardLoomCommandError) as caught:
                            context.sql(sql).collect(check=True)
                        self.assertEqual(caught.exception.diagnostics[0].code, "SL_INVALID_INPUT")
                        self.assertIn(case["error"], str(caught.exception))
                        self.assertFalse(caught.exception.envelope.fallback.attempted)
                        continue
                    result = context.sql(sql).collect(check=True)
                    self.assertFalse(result.fallback_attempted)
                    types = case.get("types", {})
                    schema = dict(result.schema)
                    for name, dtype in types.items():
                        self.assertEqual(schema[name].name, dtype)
                    expected = [typed_cells(expected_row(row, types)) for row in case["rows"]]
                    actual = [typed_cells(row) for row in result.to_rows()]
                    if case.get("unordered"):
                        self.assertCountEqual(actual, expected)
                    else:
                        self.assertEqual(actual, expected)

    def test_sql_admission_separates_unsupported_features_from_invalid_values(self):
        from shardloom.errors import ShardLoomCommandError

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "admission.csv"
            path.write_bytes(b"id,label\n1,alpha\n2,beta\n")
            source = "'" + path.as_posix().replace("'", "''") + "'"
            # Cover the canonical binder, specialized syntax, and failures
            # after binding. Both transports must retain the original reason.
            cases = (
                (f"SELECT label COLLATE nocase AS folded FROM {source}", "COLLATE", "SL_UNSUPPORTED_SQL"),
                (f"SELECT id FROM {source} WHERE label ILIKE 'a%'", "ILIKE", "SL_UNSUPPORTED_SQL"),
                (f"SELECT id FROM {source} WHERE id IN (SELECT a.id FROM {source} AS b)",
                 "subquery source qualifier", "SL_UNSUPPORTED_SQL"),
                (f"SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM {source} QUALIFY rn = 1",
                 "QUALIFY", "SL_UNSUPPORTED_SQL"),
                (f"SELECT CAST(id AS decimal(41,2)) FROM {source}", "decimal", "SL_INVALID_INPUT"),
                (f"SELECT missing FROM {source}", "missing", "SL_INVALID_INPUT"),
                ("SELECT value FROM range(0, 10, 0)", "step", "SL_INVALID_INPUT"),
            )
            for transport in ("native", "subprocess"):
                with self.context(transport) as context:
                    for sql, detail, expected in cases:
                        with self.subTest(transport=transport, sql=sql):
                            with self.assertRaises(ShardLoomCommandError) as caught:
                                context.sql(sql).collect(check=True)
                            error = caught.exception
                            self.assertIn(detail, str(error))
                            self.assertEqual(error.diagnostics[0].code, expected)
                            self.assertFalse(error.envelope.fallback.attempted)

    def test_incompatible_branches_name_the_operation_and_explain_the_cast(self):
        from shardloom.errors import ShardLoomCommandError

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.csv"
            path.write_bytes(b"id,event_date\n1,2026-05-19\n2,\n")
            for transport in ("native", "subprocess"):
                with self.context(transport) as context:
                    frame = context.read(path)
                    for operation, expression in (
                        ("COALESCE", "COALESCE(event_date, DATE '2026-01-01')"),
                        ("CASE", "CASE WHEN id > 1 THEN event_date ELSE DATE '2026-01-01' END"),
                    ):
                        with self.subTest(transport=transport, operation=operation):
                            with self.assertRaisesRegex(ShardLoomCommandError, operation + ".*explicit cast") as caught:
                                frame.select(expression + " AS event_day").collect(check=True)
                            self.assertFalse(caught.exception.envelope.fallback.attempted)
                    result = frame.select(
                        "COALESCE(CAST(event_date AS date32), DATE '2026-01-01') AS event_day",
                    ).collect(check=True)
                    self.assertFalse(result.fallback_attempted)
                    self.assertEqual(result.to_rows(), (
                        {"event_day": date(2026, 5, 19)}, {"event_day": date(2026, 1, 1)},
                    ))

    def test_generated_input_sql_on_both_transports(self):
        """Replay all distinct SQL in generated_source_runtime_smoke.rs at 42eb2a033."""
        from shardloom.errors import ShardLoomCommandError

        # Line numbers identify the original statements. Three old denials
        # (1893, 1923 and 1928) now have ordinary typed relational answers.
        answers = (
            (569, "VALUES (1, 'alpha'), (2, 'beta')",
             [{"column_1": 1, "column_2": "alpha"}, {"column_1": 2, "column_2": "beta"}]),
            (1186, "SELECT 1 AS id, 'alpha' AS label, true AS active, 1.5 AS score",
             [{"id": 1, "label": "alpha", "active": True, "score": 1.5}]),
            (1335, "SELECT * FROM generate_series(2, 8, 2)", [{"value": n} for n in (2, 4, 6, 8)]),
            (1343, "SELECT * FROM range(2, 8, 2)", [{"value": n} for n in (2, 4, 6)]),
            (1422, "SELECT value AS id, value + 10 AS shifted, value * 2 AS doubled, "
             "CASE WHEN value >= 3 THEN 1 ELSE 0 END AS is_high FROM range(2, 5)",
             [{"id": n, "shifted": n + 10, "doubled": 2 * n, "is_high": int(n >= 3)} for n in (2, 3, 4)]),
            (1488, "SELECT value AS id, value + 10 AS shifted, CASE WHEN value >= 5 THEN 1 ELSE 0 END "
             "AS is_high FROM range(1, 8) WHERE value >= 3 LIMIT 3",
             [{"id": n, "shifted": n + 10, "is_high": int(n >= 5)} for n in (3, 4, 5)]),
            (1560, "SELECT value AS id, value * 2 AS doubled FROM range(1, 6) WHERE value >= 2 "
             "ORDER BY doubled DESC LIMIT 2", [{"id": 5, "doubled": 10}, {"id": 4, "doubled": 8}]),
            (1631, "SELECT value AS id, value * 2 AS doubled FROM range(1, 6) ORDER BY doubled DESC LIMIT 2",
             [{"id": 5, "doubled": 10}, {"id": 4, "doubled": 8}]),
            (1751, "SELECT * FROM range(1, 3)", [{"value": 1}, {"value": 2}]),
            (1787, "SELECT value * 2 AS doubled FROM range(1, 6) ORDER BY value DESC LIMIT 2",
             [{"doubled": 10}, {"doubled": 8}]),
            (1821, "SELECT value * -1 AS value FROM range(1, 6) ORDER BY value DESC LIMIT 2",
             [{"value": -1}, {"value": -2}]),
            (1854, "SELECT value AS from_col FROM range(1, 3)", [{"from_col": 1}, {"from_col": 2}]),
            (1893, "SELECT CASE WHEN value BETWEEN 1 AND 2 THEN 1 ELSE 0 END AS bucket FROM range(1, 4)",
             [{"bucket": 1}, {"bucket": 1}, {"bucket": 0}]),
            (1923, "SELECT value + 1 FROM generate_series(1, 5)", [{"value_plus1": n} for n in range(2, 7)]),
            (1928, "SELECT SUM(value) AS total FROM generate_series(1, 5)", [{"total": 15.0}]),
        )
        invalid = (
            (1303, "SELECT id FROM events", 'unknown relation "events"'),
            (1878, "SELECT * FROM generate_series(1, 5, 0)", "step must be nonzero"),
            (1883, "SELECT * FROM generate_series(1)", "generate_series requires start, end and optional step"),
            (1888, "SELECT CASE WHEN value >= 3 THEN 'high' ELSE 0 END AS bucket FROM range(1, 4)",
             "CASE requires a lossless common scalar type. Use an explicit cast"),
            (1898, "SELECT * FROM range(1, 4) WHERE other >= 2", 'column "other"'),
            (1903, "SELECT * FROM range(1, 4) LIMIT -1", "non-negative integer"),
            (1908, "SELECT * FROM range(1, 4) LIMIT 1 ORDER BY value", "ORDER BY"),
            (1913, "SELECT value AS id FROM range(1, 4) ORDER BY missing LIMIT 1", 'column "missing"'),
            (1918, "SELECT * FROM range(1, 4) ORDER BY value, value LIMIT 1", "duplicate sort keys"),
        )
        self.assertEqual(len({sql for _, sql, _ in answers + invalid}), 24)
        for transport in ("native", "subprocess"):
            with self.context(transport) as context:
                for line, sql, rows in answers:
                    with self.subTest(transport=transport, line=line):
                        result = context.sql(sql).collect(check=True)
                        self.assertFalse(result.fallback_attempted)
                        self.assertEqual([typed_cells(r) for r in result.to_rows()], [typed_cells(r) for r in rows])
                for line, sql, detail in invalid:
                    with self.subTest(transport=transport, line=line):
                        with self.assertRaises(ShardLoomCommandError) as caught:
                            context.sql(sql).collect(check=True)
                        error = caught.exception
                        self.assertEqual(error.diagnostics[0].code, "SL_INVALID_INPUT")
                        self.assertIn(detail, str(error))
                        self.assertNotIn("smoke", str(error))
                        self.assertFalse(error.envelope.fallback.attempted)
                for expression in ("COUNT(DISTINCT *)", "COVAR_POP(DISTINCT value, value)"):
                    with self.subTest(transport=transport, expression=expression):
                        with self.assertRaisesRegex(ShardLoomCommandError, "DISTINCT") as caught:
                            context.sql(f"SELECT {expression} FROM range(1, 4)").collect(check=True)
                        self.assertEqual(caught.exception.diagnostics[0].code, "SL_UNSUPPORTED_SQL")
                        self.assertFalse(caught.exception.envelope.fallback.attempted)

    def test_generated_inputs_accept_the_same_bound_expressions_as_files(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ranges.vortex"
            with self.context("native") as context:
                context.range(1, 5).write_vortex(path, check=True)
            for transport in ("native", "subprocess"):
                with self.context(transport) as context:
                    for source in ("range(1, (5))", "generate_series(1, 4)", f"'{path}'"):
                        for sql, name in (
                            (f"SELECT r.* FROM {source} AS r ORDER BY 1 DESC", "value"),
                            (f"SELECT CAST(r.value AS BIGINT) AS id FROM {source} r ORDER BY 1 DESC", "id"),
                        ):
                            with self.subTest(transport=transport, sql=sql):
                                result = context.sql(sql).collect(check=True)
                                self.assertEqual(result.to_rows(), tuple({name: n} for n in (4, 3, 2, 1)))
                                self.assertFalse(result.fallback_attempted)

    def test_range_bounds_and_size_errors_match_across_surfaces(self):
        from shardloom.errors import ShardLoomCommandError

        low, high = -(1 << 63), (1 << 63) - 1
        cases = (
            (5, -2, -2, [5, 3, 1, -1]),
            (4, 4, 2, []),
            (0, 3_000_009, 3, [0, 3, 6, 9]),
            (low, high, high, [low, -1, high - 1]),
            (high, low, low, [high, -1]),
        )
        for transport in ("native", "subprocess"):
            with self.context(transport) as context:
                for start, end, step, expected in cases:
                    frames = (
                        context.range(start, end, step=step).limit(4),
                        context.sql(f"SELECT * FROM range({start}, {end}, {step}) LIMIT 4"),
                    )
                    for frame in frames:
                        with self.subTest(transport=transport, bounds=(start, end, step)):
                            result = frame.collect(check=True)
                            self.assertEqual(result.to_rows(), tuple({"value": value} for value in expected))
                            self.assertEqual(
                                result.envelope.field_int("relational_scan_rows_delivered"),
                                len(expected),
                            )
                for frame in (
                    context.range(low, high).limit(2),
                    context.sequence(low, high).limit(2),
                    context.sql(f"SELECT * FROM range({low}, {high}) LIMIT 2"),
                ):
                    with self.subTest(transport=transport):
                        with self.assertRaises(ShardLoomCommandError) as caught:
                            frame.collect(check=True)
                        error = caught.exception
                        self.assertEqual(error.diagnostics[0].code, "SL_INVALID_INPUT")
                        self.assertIn("range logical byte count overflow", str(error))
                        self.assertFalse(error.envelope.fallback.attempted)

    def test_nested_ranges_cross_only_position_preserving_stages(self):
        from shardloom.errors import ShardLoomCommandError

        cases = (
            ("SELECT * FROM generate_series(0, 1000003) LIMIT 4 OFFSET 800000", 4, [800000, 800001, 800002, 800003]),
            ("SELECT * FROM range(0, 12) LIMIT 3 OFFSET 20", 0, []),
            ("SELECT * FROM range(0, 12) LIMIT 3 OFFSET 11", 1, [11]),
            ("SELECT * FROM range(0, 12) LIMIT 0", 0, []),
            (
                "SELECT value FROM (SELECT value FROM range(0, 50) LIMIT 8 OFFSET 10) AS q "
                "WHERE value >= 13 LIMIT 2 OFFSET 1",
                8,
                [14, 15],
            ),
            (
                "SELECT value FROM (SELECT value FROM range(0, 50) LIMIT 3 OFFSET 9) AS q LIMIT 3 OFFSET 3",
                0,
                [],
            ),
            # The exact sequence interval starts at 21. OFFSET counts matches.
            ("SELECT * FROM range(0, 40) WHERE value > 20 LIMIT 3 OFFSET 2", 3, [23, 24, 25]),
            (
                "SELECT * FROM generate_series(60, -100, -3) WHERE value < 33 AND value >= -6 LIMIT 3 OFFSET 2",
                3,
                [24, 21, 18],
            ),
            ("SELECT * FROM range(-5, 25, 2) WHERE value = 0 LIMIT 2", 0, []),
            (
                "SELECT * FROM range(0, 1000000000000) WHERE value > 999999999900 LIMIT 2 OFFSET 97",
                2,
                [999999999998, 999999999999],
            ),
            ("SELECT * FROM range(0, 1000000) WHERE value >= 999998", 2, [999998, 999999]),
            (
                "SELECT * FROM range(-9223372036854775808, 9223372036854775807, 9223372036854775807) "
                "WHERE value > 0 LIMIT 2",
                1,
                [9223372036854775806],
            ),
            # The hole leaves two intervals. Keep the normal predicate and limit.
            ("SELECT * FROM range(0, 40) WHERE value <> 20 LIMIT 3 OFFSET 19", 39, [19, 21, 22]),
            ("SELECT value FROM range(0, 40) ORDER BY value DESC LIMIT 3 OFFSET 2", 40, [37, 36, 35]),
            (
                "SELECT value FROM (SELECT value FROM range(0, 40) UNION ALL "
                "SELECT value FROM range(500, 514)) AS q LIMIT 3 OFFSET 39",
                54,
                [39, 500, 501],
            ),
            (
                "WITH q AS (SELECT value FROM range(0, 40)) "
                "SELECT value FROM (SELECT value FROM q LIMIT 3 OFFSET 2) AS x "
                "UNION ALL SELECT value FROM (SELECT value FROM q LIMIT 2 OFFSET 19) AS y",
                5,
                [2, 3, 4, 19, 20],
            ),
        )
        for transport in ("native", "subprocess"):
            with self.context(transport) as context:
                for sql, delivered, expected in cases:
                    with self.subTest(transport=transport, sql=sql):
                        result = context.sql(sql).collect(check=True)
                        self.assertEqual(result.to_rows(), tuple({"value": value} for value in expected))
                        self.assertEqual(result.envelope.field_int("relational_scan_rows_delivered"), delivered)
                        self.assertFalse(result.fallback_attempted)

                # A limit may not suppress a failure in a computed projection.
                with self.assertRaisesRegex(ShardLoomCommandError, "division by zero") as caught:
                    context.sql("SELECT 1 / (value - 30) AS val FROM range(0, 40) LIMIT 3 OFFSET 2").collect(
                        check=True
                    )
                self.assertFalse(caught.exception.envelope.fallback.attempted)

    def test_hidden_resident_filters_survive_projection_and_aliases(self):
        rows = [
            {"key": key, "payload": payload, "unused": f"unused-{index}"}
            for index, (key, payload) in enumerate(((None, 12), (4, None), (-1, 99), (3, 42)))
        ]
        for transport in ("native", "subprocess"):
            with self.subTest(transport=transport), self.context(transport) as context:
                result = context.from_rows(rows).filter(self.sl.col("key") > 0).select("payload").collect(check=True)
                self.assertEqual(result.to_rows(), ({"payload": None}, {"payload": 42}))
                self.assertEqual(result.envelope.field_int("relational_scan_rows_delivered"), 2)
                self.assertFalse(result.fallback_attempted)

                for frame, name in (
                    (context.range(0, 40).filter(self.sl.col("value") > 20).limit(3, offset=2), "value"),
                    (
                        context.sql(
                            "SELECT n FROM (SELECT value AS n FROM range(0, 40)) AS x "
                            "WHERE n > 20 LIMIT 3 OFFSET 2"
                        ),
                        "n",
                    ),
                ):
                    filtered = frame.collect(check=True)
                    self.assertEqual(filtered.to_rows(), tuple({name: value} for value in (23, 24, 25)))
                    self.assertEqual(filtered.envelope.field_int("relational_scan_rows_delivered"), 3)
                    self.assertFalse(filtered.fallback_attempted)

    def test_file_range_reopens_with_the_same_position_across_transports(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "rows.vortex"
            with self.context("native") as context:
                context.range(0, 32_769, column="n").write_vortex(source, check=True)
            expected = ({"n": 9215}, {"n": 9216}, {"n": 9217})
            for transport in ("native", "subprocess"):
                with self.context(transport) as context:
                    ordered = context.read_vortex(source).limit(4096, offset=8191).limit(3, offset=1024)
                    sql = context.sql(
                        f"SELECT n FROM (SELECT n FROM '{source}' LIMIT 4096 OFFSET 8191) AS t "
                        "LIMIT 3 OFFSET 1024"
                    )
                    for frame in (sql, ordered):
                        with self.subTest(transport=transport, frame=type(frame).__name__):
                            result = frame.collect(check=True)
                            self.assertEqual(result.to_rows(), expected)
                            self.assertEqual(result.envelope.field_int("relational_scan_rows_delivered"), 3)
                            self.assertFalse(result.fallback_attempted)
                    output = Path(directory) / f"{transport}.vortex"
                    ordered.write_vortex(output, check=True)
                with self.context(transport) as reader:
                    self.assertEqual(reader.read_vortex(output).collect(check=True).to_rows(), expected)

    def test_plain_source_views_keep_consumer_demand_until_retention_is_requested(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.vortex"
            with self.context("native") as context:
                context.range(0, 40).write_vortex(path, check=True)
            for transport in ("native", "subprocess"):
                with self.context(transport) as context:
                    for source in ("range(0, 40)", f"'{path}'"):
                        for modifier, retained in (("", 0), ("NOT MATERIALIZED", 0), ("MATERIALIZED", 1)):
                            sql = (
                                f"WITH q AS {modifier} (SELECT value AS n FROM {source}) "
                                "SELECT n FROM (SELECT n FROM q LIMIT 3 OFFSET 2) AS a "
                                "UNION ALL SELECT n FROM (SELECT n FROM q LIMIT 2 OFFSET 19) AS b"
                            )
                            with self.subTest(transport=transport, source=source, modifier=modifier):
                                result = context.sql(sql).collect(check=True)
                                self.assertEqual(result.to_rows(), tuple({"n": n} for n in (2, 3, 4, 19, 20)))
                                for field, expected in (
                                    ("relational_scan_rows_delivered", 40 if retained else 5),
                                    ("relational_materialized_relations", retained),
                                    ("relational_materialized_reuses", retained),
                                    ("relational_materialized_rows", 40 * retained),
                                ):
                                    self.assertEqual(result.envelope.field_int(field), expected, field)
                                self.assertFalse(result.fallback_attempted)

    def test_range_plan_is_inert_and_rebinds_on_endpoint_changes(self):
        from shardloom._native_backend import NativePlanState, native_resources
        from shardloom.errors import ShardLoomCommandError

        with self.context("native") as context:
            state = NativePlanState()
            backend = context.client._native_backend_for(context.resources)
            session = backend.session
            ref = "memory://range"
            statement = f"SELECT n FROM '{ref}'"
            memory = dict(kind="range", column="n", start=1, end=5, step=2, inclusive=True)
            request = dict(
                surface="sql", sql_statement=statement, bounded=True, resources=context.resources,
                source_bindings={ref: {"input_format": "memory", "memory_input": memory}},
                _native_plan=state,
            )
            before = session.snapshot()
            self.assertFalse(before["native_owner_initialized"])
            plan = backend._plan(request, context.resources, inspect_only=True)
            self.assertIs(plan, backend._plan(request, context.resources, inspect_only=True))
            # The counted declaration used by direct Session callers stays supported.
            counted = session.sql(statement, ranges=[(ref, "n", 1, 2, 3)])
            self.assertEqual(session.snapshot(), before)

            def rows():
                result = context.client.public_workflow_run(**request)
                return result.envelope._native_result.row_export()[0]

            expected = [{"n": 1}, {"n": 3}, {"n": 5}]
            self.assertEqual(rows(), expected)
            self.assertIs(state.plan, plan)
            for field, bad_value in (("start", True), ("inclusive", 1), ("end", 5.0)):
                with self.subTest(field=field):
                    previous = memory[field]
                    memory[field] = bad_value
                    with self.assertRaises(TypeError):
                        rows()
                    memory[field] = previous
                    self.assertIs(state.plan, plan)
            resources = native_resources(backend.module, context.resources)
            self.assertEqual(counted.collect(resources=resources).row_export()[0], expected)
            memory["inclusive"] = False
            self.assertEqual(rows(), expected[:2])
            self.assertIsNot(state.plan, plan)
            memory.update(start=5, end=1, step=-2, inclusive=True)
            self.assertEqual(rows(), expected[::-1])
            memory["step"] = 0
            with self.assertRaises(ShardLoomCommandError) as caught:
                rows()
            self.assertIn("step must be nonzero", str(caught.exception))
            self.assertFalse(caught.exception.envelope.fallback.attempted)

    def context(self, transport):
        binary = os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY") if transport == "subprocess" else None
        return self.sl.context(transport=transport, binary=binary, memory_bytes=128 << 20, max_parallelism=2)

    def test_explicit_input_names_bind_once_across_shapes_and_transports(self):
        from shardloom.errors import ShardLoomCommandError

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.csv"
            path.write_bytes(b"id,label\n1,alpha\n2,beta\n")
            for transport in ("native", "subprocess"):
                with self.context(transport) as context:
                    for sql, ids in (
                        ("SELECT id FROM events", (1, 2)),
                        ("SELECT EVENTS.id AS id FROM EVENTS", (1, 2)),
                        ("SELECT id FROM (SELECT id FROM Events) AS e", (1, 2)),
                        ("SELECT id FROM events WHERE id IN (SELECT value FROM range(0, 2))", (1,)),
                        ("SELECT id FROM events WHERE id IN (SELECT id FROM EVENTS WHERE id > 1)", (2,)),
                        ("SELECT id FROM events WHERE label <> 'events'", (1, 2)),
                    ):
                        with self.subTest(transport=transport, sql=sql):
                            result = context.sql(sql, input=path).collect(check=True)
                            self.assertFalse(result.fallback_attempted)
                            self.assertEqual(result.to_rows(), tuple({"id": n} for n in ids))
                    qualified = context.sql("SELECT EVENTS.id FROM EVENTS", input=path).collect(check=True)
                    self.assertEqual(qualified.to_rows(), ({"EVENTS.id": 1}, {"EVENTS.id": 2}))
                    self.assertFalse(qualified.fallback_attempted)
                    for source in ("missing", "'events'"):
                        with self.subTest(transport=transport, source=source):
                            with self.assertRaises(ShardLoomCommandError) as caught:
                                context.sql(f"SELECT id FROM {source}", input=path).collect(check=True)
                            self.assertFalse(caught.exception.envelope.fallback.attempted)

    def test_same_stem_is_local_to_each_bound_plan(self):
        with tempfile.TemporaryDirectory() as directory, self.context("native") as context:
            parents = []
            for n in (11, 37):
                path = Path(directory) / str(n) / "events.parquet"
                path.parent.mkdir()
                context.range(n, n + 1, column="id").write_parquet(path, check=True)
                frame = context.sql("SELECT id FROM events", input=path)
                self.assertEqual([name for name, _ in frame.schema(check=True)], ["id"])
                parents.append(frame)
            result = context.sql(
                "SELECT id FROM a UNION ALL SELECT id FROM b ORDER BY id",
                relations=dict(zip(("a", "b"), parents)),
            ).collect(check=True)
            self.assertFalse(result.fallback_attempted)
            self.assertEqual(result.to_rows(), ({"id": 11}, {"id": 37}))
