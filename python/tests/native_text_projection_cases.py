# SPDX-License-Identifier: Apache-2.0
"""Projection, hidden predicates and full discovery through each text adapter."""

import csv
from io import StringIO
import json
from pathlib import Path
import tempfile


def _record_file(extension):
    hidden = 'line one,\t"café"\n雪' * 256
    labels = ['a,\t"β"\nline', 'dropped', None, 'last']
    gates = [1, -3, 2, 9]
    if extension in ("csv", "tsv"):
        stream = StringIO(newline="")
        writer = csv.writer(stream, delimiter="," if extension == "csv" else "\t")
        writer.writerow(("id", "unused", "label", "gate", "other"))
        for index, (label, gate) in enumerate(zip(labels, gates)):
            writer.writerow((index, hidden, label, gate, "tail"))
        return stream.getvalue(), hidden

    rows = []
    for index, (label, gate) in enumerate(zip(labels, gates)):
        # First key order stays stable, last value wins. Absent keys still
        # observe the nullability discovered across the full generation.
        row = {"id": index, "unused": {"line": [hidden]}, "gate": gate, "other": "tail"}
        if label is not None:
            row["label"] = label
        rows.append('{"gate":-100,' + json.dumps(row, ensure_ascii=False)[1:])
    raw = "[" + ",\n".join(rows) + "]" if extension == "json" else "\n".join(rows) + "\n"
    return raw, json.dumps({"line": [hidden]}, separators=(",", ":"), ensure_ascii=False)


def check_text_projection(test):
    import shardloom as sl

    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    expr = test.native.Expression
    expected = [{"label": 'a,\t"β"\nline', "id": 0}, {"label": None, "id": 2},
                {"label": "last", "id": 3}]
    with tempfile.TemporaryDirectory(prefix="shardloom-text-projection-") as directory:
        for extension in ("csv", "tsv", "jsonl", "json"):
            with test.subTest(extension=extension):
                path = Path(directory) / f"input.{extension}"
                raw, hidden = _record_file(extension)
                path.write_bytes(raw.encode())
                source = sl.read(path, client=client)
                frame = source.filter("gate > 0").select("label", "id").sort("id")
                relation = (test.native.Relation.scan(str(path))
                            .filter(expr.column("gate") > expr.literal(0))
                            .project([("label", expr.column("label")), ("id", expr.column("id"))])
                            .sort([("id", False, None)]))
                sql = f"SELECT label,id FROM '{path}' WHERE gate > 0 ORDER BY id"
                checks = {
                    "native_source_demand_sources": "1",
                    "native_source_demand_formats": extension,
                    "native_source_demand_available_columns": "5",
                    "native_source_demand_projected_columns": "3",
                    "native_source_demand_prepared_input_bytes_written": "0",
                }
                tables = test.all_surfaces(frame, relation, sql, checks, file_binding=(path, extension))
                for table in tables:
                    test.assertEqual(table.column_names, ["label", "id"])
                    test.assertEqual(table.schema, tables[0].schema)
                    test.assertEqual(table.to_pylist(), expected)
                # Demand the previously omitted payload on the same source.
                result = source.select("unused").collect(check=True)
                test.assertEqual(result.envelope.field("native_source_demand_projected_columns"), "1")
                test.assertEqual(result.to_arrow().to_pylist(), [{"unused": hidden}] * 4)
                test.assertFalse(result.envelope.fallback.attempted)
                test.assertEqual(path.read_bytes(), raw.encode())
                test.assertFalse((path.parent / ".shardloom").exists())


def check_declared_groups(test):
    """Each entry point must preserve demand through grouping, ordering and a final range."""
    import shardloom as sl

    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-declared-groups-") as directory:
        for kind, delimiter in (("csv", ","), ("tsv", "\t")):
            with test.subTest(kind=kind):
                path = Path(directory) / f"groups.{kind}"
                schema = {"value": "int64", "label": "utf8", "hidden": "int64"}
                body = 'label|value|hidden\n' + '""|1|7\n"NULL"|2|8\nλ||9\n' * 6101
                data = body.replace("|", delimiter).encode()
                path.write_bytes(data)
                source = sl.read(path, client=client, schema=schema)
                frame = source.group_by("label").agg(hits="COUNT(value)").sort("label", nulls="last").limit(2)
                typed = test.native.Relation.scan(str(path)).aggregate(["label"], [("count", "value", "hits")])
                typed = typed.sort([("label", False, "last")]).limit(2)
                sql = (f"SELECT label, COUNT(value) AS hits FROM '{path}' "
                       "GROUP BY label ORDER BY label NULLS LAST LIMIT 2")
                checks = {
                    "native_source_demand_formats": kind,
                    "native_source_demand_projected_columns": "2",
                    "native_source_demand_schema_discovery_read_bytes": str(len(data)),
                    "native_source_demand_data_read_bytes": "0",
                    "native_source_demand_prepared_input_bytes_written": "0",
                }
                expected = [{"label": "", "hits": 6101}, {"label": "NULL", "hits": 6101}]
                for table in test.all_surfaces(frame, typed, sql, checks, file_binding=(path, kind), file_schema=schema):
                    test.assertEqual(table.to_pylist(), expected)
                test.assertEqual(path.read_bytes(), data)
                test.assertFalse((path.parent / ".shardloom").exists())


def check_text_discovery_errors(test):
    import shardloom as sl

    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-text-discovery-") as directory:
        for extension, content, reason in (
            ("csv", 'id,unused\n1,x\n2,"bad"suffix\n', "closing quote"),
            ("tsv", 'id\tunused\n1\tx\n2\tx\textra\n', "width must match"),
            ("jsonl", '{"id":1,"unused":0}\n{"id":2,"unused":18446744073709551616}\n', "exact int64"),
            ("json", r'[{"id":1,"unused":"ok"},{"id":2,"unused":"\uD800"}]', "valid JSON text"),
        ):
            with test.subTest(extension=extension):
                path = Path(directory) / f"invalid.{extension}"
                path.write_bytes(content.encode())
                frame = sl.read(path, client=client).select("id").limit(1)
                relation = (test.native.Relation.scan(str(path))
                            .project([("id", test.native.Expression.column("id"))]).limit(1))
                test.refuse_all_surfaces(frame, relation, f"SELECT id FROM '{path}' LIMIT 1", reason)
