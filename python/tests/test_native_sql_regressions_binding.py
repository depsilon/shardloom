# SPDX-License-Identifier: Apache-2.0
"""Public SQL coverage recovered from sql_local_source_runtime_smoke.rs at 42eb2a033.

The fixture identifies each statement by its original line. It restores 137
literal answers and adds 12 answers derived from the archived inputs and 30
explicit rejection checks. The current contract uses typed temporal scalars,
floating SUM results and a single type per CSV column. The date fill at line
4504 casts CSV text explicitly. The old CLI route is retired.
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
        self.assertEqual(sum("error" in case for case in cases), 30)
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

    def test_incompatible_branches_name_the_operation_and_explain_the_cast(self):
        from shardloom.errors import ShardLoomCommandError

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "events.csv"
            path.write_bytes(b"id,event_date\n1,2026-05-19\n2,\n")
            for transport in ("native", "subprocess"):
                binary = os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY") if transport == "subprocess" else None
                with self.sl.context(
                    transport=transport, binary=binary, memory_bytes=128 << 20, max_parallelism=2,
                ) as context:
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
