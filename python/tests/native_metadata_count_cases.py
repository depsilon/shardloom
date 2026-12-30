# SPDX-License-Identifier: Apache-2.0
"""Direct file metadata cardinality across the five public entry points."""

from pathlib import Path
import tempfile

DECISIONS = "local_primitive_native_io_decision_"


def count_decisions(rows):
    return {DECISIONS + "schema_version": "shardloom.native_io_decisions.v1",
            DECISIONS + "metadata_count_considered": "1",
            DECISIONS + "metadata_count_admitted": "1",
            DECISIONS + "metadata_count_executed": "1",
            DECISIONS + "metadata_count_declined": "0",
            DECISIONS + "metadata_count_admission_reasons": "exact_held_metadata",
            DECISIONS + "metadata_count_observed_input_rows": str(rows)}


def region_decisions(total, retained):
    return {DECISIONS + "schema_version": "shardloom.native_io_decisions.v1",
            DECISIONS + "region_exclusion_considered": str(total),
            DECISIONS + "region_exclusion_admitted": str(total - retained),
            DECISIONS + "region_exclusion_executed": str(total - retained),
            DECISIONS + "region_exclusion_declined": str(retained),
            DECISIONS + "region_exclusion_observed_regions": str(total),
            DECISIONS + "region_exclusion_observed_excluded_regions": str(total - retained)}


def checked_output(test, label, destination, output_format, expected, report):
    """Read every persisted value and preserve the exact scalar schema."""
    import pyarrow.parquet as parquet

    test.assertEqual(report["fallback_attempted"], "false")
    test.assertEqual(report["external_engine_invoked"], "false")
    if output_format == "parquet":
        reopened = parquet.read_table(destination)
    elif output_format == "arrow-ipc":
        with test.pa.memory_map(str(destination), "r") as source:
            reopened = test.pa.ipc.open_file(source).read_all()
    else:
        reopened = test.table(test.session.sql(f"SELECT * FROM '{destination}'").collect())
    test.assertEqual(reopened.to_pylist(), expected, label)
    test.assertEqual(reopened.column_names, list(expected[0]), label)
    for field in reopened.schema:
        test.assertEqual(field.type, test.pa.uint64(), label)
        test.assertFalse(field.nullable, label)


def check_count_action(test, source, rows, checks):
    from unittest.mock import patch

    # The single-action DataFrame spelling must keep metadata admission
    # without rendering an intermediate SELECT or opening value buffers.
    with patch("shardloom._relational_sql._render_group", side_effect=AssertionError("count SQL")):
        result = source.count(check=True)
    test.assertEqual(result.to_rows(), ({"count": rows},))
    test.assertFalse(result.envelope.fallback.attempted)
    test.assertEqual(result.envelope.field("external_engine_invoked"), "false")
    for name, value in checks.items():
        test.assertEqual(result.envelope.field(name), value, name)


def check_counts_and_outputs(test):
    import pyarrow.parquet as parquet
    import shardloom as sl

    pa, native = test.pa, test.native
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    schema = pa.schema([pa.field("entity", pa.uint64()), pa.field("label", pa.string())])
    rows = [{"entity": None, "label": None}, {"entity": 0, "label": ""},
            {"entity": (1 << 64) - 1, "label": "λ"}]
    with tempfile.TemporaryDirectory(prefix="shardloom-direct-count-") as directory:
        root = Path(directory)
        for name, contents, files in (("empty", [], 1), ("nullable", rows, 1),
                                      ("collection", rows, 3)):
            table = pa.Table.from_pylist(contents, schema=schema)
            if files == 1:
                path = root / f"{name}.parquet"
                parquet.write_table(table, path, row_group_size=1, write_statistics=False)
            else:
                path = root / name
                path.mkdir()
                for index in range(files):
                    parquet.write_table(table, path / f"part-{index}.parquet",
                                        row_group_size=1, write_statistics=False)
            expected_count = len(contents) * files
            expected = [{"record_total": expected_count, "again": expected_count}]
            source = sl.read_parquet(path, client=client)
            frame = source.agg("COUNT(*) AS record_total", "COUNT(*) AS again")
            relation = native.Relation.scan(str(path)).aggregate(
                [], [("count", None, "record_total"), ("count", None, "again")])
            sql = f"SELECT COUNT(*) AS record_total,COUNT(*) AS again FROM '{path}'"
            checks = {
                "native_source_metadata_count_sources": "1",
                "native_source_metadata_count_rows": str(expected_count),
                "native_source_demand_files": str(files),
                "native_source_demand_projected_columns": "0",
                "native_source_demand_physical_leaf_columns": "0",
                "native_source_demand_rows_decoded": "0",
                "native_source_demand_row_groups_read": "0",
                "native_source_demand_data_read_bytes": "0",
                "native_source_demand_data_read_requests": "0",
                "native_input_batches": "0",
                "native_input_batch_rows": "0",
                "native_input_end_observed": "true",
            }
            checks.update(count_decisions(expected_count))
            check_count_action(test, source, expected_count, checks)
            for actual in test.all_surfaces(frame, relation, sql, checks, file_binding=(path, "parquet")):
                test.assertEqual(actual.to_pylist(), expected)
                for field in actual.schema:
                    test.assertEqual(field.type, pa.uint64())
                    test.assertFalse(field.nullable)
            for output_format in ("vortex", "parquet", "arrow-ipc"):
                destination = root / f"{name}-result.{output_format}"
                written = frame.write(destination, output_format=output_format, check=True)
                for key, value in checks.items():
                    test.assertEqual(written.envelope.field(key), value, key)
                test.assertFalse(written.envelope.fallback.attempted)
                checked_output(test, f"{name}-direct", destination, output_format,
                               expected, written.envelope.field_map)
            owner = native.Session(native.ExecutionResources(128 << 20, 2))
            retained = owner.sql(sql, files=[(str(path), "parquet", None)]).collect()
            owner.close()
            if path.is_dir():
                for member in path.iterdir():
                    member.unlink()
                path.rmdir()
            else:
                path.unlink()
            test.assertEqual(test.table(retained).to_pylist(), expected)
            reused = test.session.sql("SELECT * FROM 'memory://count-result'",
                sources=[("memory://count-result", retained.as_source())])
            for output_format in ("vortex", "parquet", "arrow-ipc"):
                destination = root / f"{name}-owned.{output_format}"
                report = reused.write(destination, f"write_{output_format.replace('-', '_')}")
                checked_output(test, f"{name}-owned", destination, output_format, expected, report)


def check_declines(test):
    import pyarrow.parquet as parquet
    import shardloom as sl

    pa = test.pa
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-count-domains-") as directory:
        path = Path(directory) / "input.parquet"
        parquet.write_table(pa.table({"entity": pa.array([None, 0, 9], type=pa.int64())}),
                            path, row_group_size=1)
        frame = sl.read_parquet(path, client=client)
        check_value_domains(test, frame, path, "parquet")


def check_ipc_file_counts(test):
    """Exact IPC counts read the footer and batch headers once, without a carrier."""
    import shardloom as sl

    pa, native = test.pa, test.native
    data = pa.table({"entity": [None, 0, 9, 12, None], "large": ["abc" * 8192] * 5})
    with tempfile.TemporaryDirectory() as directory, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        root = Path(directory)
        sizes = []
        files = []
        for name, table, compression in (("empty", data.slice(0, 0), None),
                                          ("raw", data, None), ("zipped", data, "zstd")):
            path = root / f"{name}.arrow"
            files.append(path)
            options = pa.ipc.IpcWriteOptions(compression=compression)
            with path.open("wb") as sink, pa.ipc.new_file(sink, data.schema, options=options) as writer:
                writer.write_table(table, max_chunksize=2)
            # Independent framing oracle. The writer uses the eight-byte continuation
            # prefix. The adapter reads the two magic markers and the footer length.
            raw = path.read_bytes()
            metadata = 16 + int.from_bytes(raw[-10:-6], "little")
            with pa.BufferReader(raw[8:]) as source:
                for message in pa.ipc.MessageReader.open_stream(source):
                    if message.type == "record batch":
                        metadata += 8 + message.metadata.size
            sizes.append(metadata)

        for path, rows, members, metadata in (
                (files[0], 0, 1, sizes[0]), (files[1], 5, 1, sizes[1]),
                (files[2], 5, 1, sizes[2]), (root, 10, 3, sum(sizes))):
            with test.subTest(source=path.name):
                source = ctx.read_arrow_ipc(path)
                frame = source.agg("COUNT(*) AS total", "COUNT(*) AS again")
                plan = native.Relation.scan(str(path)).aggregate(
                    [], [("count", None, "total"), ("count", None, "again")])
                sql = f"SELECT COUNT(*) AS total, COUNT(*) AS again FROM '{path}'"
                checks = {**count_decisions(rows), "native_source_metadata_count_sources": "1",
                          "native_source_metadata_count_rows": str(rows),
                          "native_source_demand_files": str(members),
                          "native_source_demand_metadata_read_bytes": str(metadata),
                          "native_input_end_observed": "true"}
                checks.update({f"native_source_demand_{name}": "0" for name in (
                    "projected_columns", "physical_leaf_columns", "rows_decoded",
                    "row_groups_read", "data_read_bytes", "data_read_requests")})
                checks.update({"native_input_batches": "0", "native_input_batch_rows": "0"})

                check_count_action(test, source, rows, checks)

                def proof(get):
                    test.assertIn("ipc_requires_dictionary_free_files_and_checked_batch_headers_without_body_reads",
                                  get("local_primitive_native_io_pushdown_proof_basis"))
                    test.assertIn("no_data_page_or_value_validation", get("native_source_demand_validation_scope"))
                    test.assertIn("metadata_counts_include_ipc_batch_headers_in_metadata_bytes",
                                  get("native_source_demand_byte_scope"))

                for table in test.all_surfaces(frame, plan, sql, checks,
                        file_binding=(path, "arrow-ipc"), report_check=proof):
                    test.assertEqual(table.to_pylist(), [{"total": rows, "again": rows}])
                    for field in table.schema:
                        test.assertEqual(field.type, pa.uint64())
                        test.assertFalse(field.nullable)


def check_ipc_count_boundaries(test):
    """A complete source and the ordinary bound count must both qualify."""
    import shardloom as sl

    pa, native = test.pa, test.native
    data = pa.table({"entity": pa.array([None, 0, 9], type=pa.int64())})
    with tempfile.TemporaryDirectory() as directory, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        root = Path(directory) / "mixed"
        root.mkdir()
        path = root / "a.arrow"
        stream = root / "b.arrow"
        dictionary = root.parent / "labels.arrow"
        labels = pa.table({"entity": pa.array(["left", None, "right"]).dictionary_encode()})
        with dictionary.open("wb") as sink, pa.ipc.new_file(sink, labels.schema) as out:
            out.write_table(labels)
        for target, writer in ((path, pa.ipc.new_file), (stream, pa.ipc.new_stream)):
            with target.open("wb") as sink, writer(sink, data.schema) as out:
                out.write_table(data, max_chunksize=2)

        def strict(source, where=""):
            return test.session.workflow([
                "sql", "--sql", f"SELECT COUNT(*) AS total FROM '{source}'{where}",
                "--input", str(source), "--input-format", "arrow-ipc", "--request", "collect",
                "--bounded", "true", "--materialization-policy", "zero_decode",
                "--memory-bytes", str(128 << 20), "--max-parallelism", "2"]).collect()

        exact = strict(path)
        test.assertEqual(test.table(exact).to_pylist(), [{"total": 3}])
        test.assertEqual(exact.report["native_source_demand_data_read_bytes"], "0")
        with test.assertRaisesRegex(RuntimeError, "metadata count|materialization|zero_decode"):
            strict(path, " WHERE entity = 9")
        for source, rows in ((stream, 3), (root, 6), (dictionary, 3)):
            with test.subTest(decline=source.name):
                with test.assertRaisesRegex(RuntimeError, "zero_decode count requires exact held source metadata"):
                    strict(source)
                frame = ctx.read_arrow_ipc(source).agg("COUNT(*) AS total")
                plan = native.Relation.scan(str(source)).aggregate([], [("count", None, "total")])
                sql = f"SELECT COUNT(*) AS total FROM '{source}'"
                checks = {"native_source_metadata_count_sources": "0",
                          "native_source_demand_rows_decoded": str(rows),
                          DECISIONS + "metadata_count_decline_reasons": "source_capability_unavailable"}
                for table in test.all_surfaces(frame, plan, sql, checks, file_binding=(source, "arrow-ipc")):
                    test.assertEqual(table.to_pylist(), [{"total": rows}])
        check_value_domains(test, ctx.read_arrow_ipc(path), path, "arrow-ipc")


def check_value_domains(test, frame, path, source_format):
    native = test.native
    relation = native.Relation.scan(str(path))
    for query, plan, sql, expected in (
        (frame.limit(2).agg("COUNT(*) AS rows"), relation.limit(2).aggregate([], [("count", None, "rows")]),
         f"SELECT COUNT(*) AS rows FROM (SELECT entity FROM '{path}' LIMIT 2) AS prefix", [{"rows": 2}]),
        (frame.agg("COUNT(entity) AS present"), relation.aggregate([], [("count", "entity", "present")]),
         f"SELECT COUNT(entity) AS present FROM '{path}'", [{"present": 2}]),
        (frame.agg("COUNT(*) AS rows", "SUM(entity) AS total"),
         relation.aggregate([], [("count", None, "rows"), ("sum", "entity", "total")]),
         f"SELECT COUNT(*) AS rows,SUM(entity) AS total FROM '{path}'", [{"rows": 3, "total": 9.0}]),
        (frame.filter("entity = 9").agg("COUNT(*) AS rows"),
         relation.filter(native.Expression.column("entity") == native.Expression.literal(9)).aggregate([], [("count", None, "rows")]),
         f"SELECT COUNT(*) AS rows FROM '{path}' WHERE entity = 9", [{"rows": 1}]),
    ):
        checks = {"native_source_metadata_count_sources": "0"}
        if " WHERE " in sql:
            checks.update({DECISIONS + "metadata_count_declined": "1",
                           DECISIONS + "metadata_count_executed": "0",
                           DECISIONS + "metadata_count_decline_reasons": "required_value_evaluation"})
        for actual in test.all_surfaces(query, plan, sql, checks, file_binding=(path, source_format)):
            test.assertEqual(actual.to_pylist(), expected)


def check_mapped_sources(test):
    """Schema unions and Hive constants preserve facts through all five routes."""
    import json
    import pyarrow.parquet as parquet
    import shardloom as sl

    pa, native = test.pa, test.native
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    col, lit = native.Expression.column, native.Expression.literal
    with tempfile.TemporaryDirectory(prefix="shardloom-mapped-count-") as directory:
        for mode in ("union", "hive", "both"):
            root = Path(directory) / mode
            root.mkdir()
            names = (["a.parquet", "b.parquet"] if mode == "union" else
                     ["country=US/a.parquet", "country=CA/b.parquet",
                      "country=__HIVE_DEFAULT_PARTITION__/c.parquet"])
            for index, name in enumerate(names):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                ids = list(range(index * 100, index * 100 + 8))
                payload = [n + 1000 for n in ids]
                fields = ({"right_value": payload, "n": ids}
                          if index == 1 and mode != "hive" else
                          {"n": ids, "left_value": payload})
                parquet.write_table(pa.table(fields), path, row_group_size=2)
            path = root / "dataset.manifest"
            path.write_text(json.dumps({"version": 1, "format": "parquet",
                "files": list(reversed(names)),
                "schema": "strict" if mode == "hive" else "union_by_name",
                "partitioning": "none" if mode == "union" else "hive"}))
            frame = sl.read_parquet(path, client=client)
            relation = native.Relation.scan(str(path))
            expected_count = len(names) * 8
            checks = {
                "native_source_metadata_count_sources": "1",
                "native_source_metadata_count_rows": str(expected_count),
                "native_source_demand_files": str(len(names)),
                "native_source_demand_projected_columns": "0",
                "native_source_demand_physical_leaf_columns": "0",
                "native_source_demand_rows_decoded": "0",
                "native_source_demand_row_groups_read": "0",
                "native_source_demand_data_read_bytes": "0",
                "native_source_demand_data_read_requests": "0",
                "native_input_batches": "0",
                "native_input_end_observed": "true",
            }
            checks.update(count_decisions(expected_count))
            tables = test.all_surfaces(frame.select("n AS renamed").agg("COUNT(*) AS total"),
                relation.project([("renamed", col("n"))]).aggregate([], [("count", None, "total")]),
                f"SELECT COUNT(*) AS total FROM (SELECT n AS renamed FROM '{path}') AS mapped",
                checks, file_binding=(path, "parquet"))
            for actual in tables:
                test.assertEqual(actual.to_pylist(), [{"total": expected_count}], mode)
                test.assertEqual(actual.schema.field("total").type, pa.uint64())
                test.assertFalse(actual.schema.field("total").nullable)
            cases = [(frame.filter("n = 105"), relation.filter(col("n") == lit(105)),
                      "n = 105", 105)]
            if mode != "hive":
                cases.append((frame.filter("right_value = 1105"),
                    relation.filter(col("right_value") == lit(1105)), "right_value = 1105", 105))
            if mode != "union":
                cases.append((frame.filter("country = 'US'").filter("n = 5"),
                    relation.filter(col("country") == lit("US")).filter(col("n") == lit(5)),
                    "country = 'US' AND n = 5", 5))
            for selected, typed, predicate, expected in cases:
                checks = {"native_source_metadata_count_sources": "0",
                          "native_source_demand_row_groups_read": "1",
                          "native_source_demand_rows_decoded": "2"}
                checks.update(region_decisions(len(names) * 4, 1))
                tables = test.all_surfaces(selected.select("n"), typed.project([("n", col("n"))]),
                    f"SELECT n FROM '{path}' WHERE {predicate}", checks, file_binding=(path, "parquet"))
                for actual in tables:
                    test.assertEqual(actual.to_pylist(), [{"n": expected}], (mode, predicate))
                    test.assertEqual(actual.schema, tables[0].schema)


def check_orc_decisions(test):
    """Held ORC counts and early stripe exclusion reach every public interface."""
    import pyarrow.orc as orc
    import shardloom as sl

    with tempfile.TemporaryDirectory(prefix="shardloom-orc-decisions-") as directory:
        root = Path(directory)
        for index in range(4):
            orc.write_table(test.pa.table({"n": list(range(index * 4, index * 4 + 4))}),
                            root / f"part-{index}.orc")
        for memory, lanes in ((16 << 20, 1), (128 << 20, 2)):
            client = sl.ShardLoomClient(transport="native", memory_bytes=memory, max_parallelism=lanes)
            owner = test.native.Session(test.native.ExecutionResources(memory, lanes))
            try:
                frame = sl.read_orc(root, client=client)
                relation = test.native.Relation.scan(str(root))
                for query, typed, sql, expected, checks in (
                    (frame.agg("COUNT(*) AS total"),
                     relation.aggregate([], [("count", None, "total")]),
                     f"SELECT COUNT(*) AS total FROM '{root}'", [{"total": 16}],
                     {**count_decisions(16), "native_source_demand_data_read_bytes": "0",
                      "native_source_demand_rows_decoded": "0"}),
                    (frame.agg("SUM(n) AS total", "AVG(n) AS mean", "COUNT(n) AS present",
                               "MIN(n) AS lo", "MAX(n) AS hi"),
                     relation.aggregate([], [("sum", "n", "total"), ("avg", "n", "mean"),
                                             ("count", "n", "present"), ("min", "n", "lo"),
                                             ("max", "n", "hi")]),
                     f"SELECT SUM(n) AS total, AVG(n) AS mean, COUNT(n) AS present, "
                     f"MIN(n) AS lo, MAX(n) AS hi FROM '{root}'",
                     [{"total": 120.0, "mean": 7.5, "present": 16, "lo": 0, "hi": 15}],
                     {"native_source_metadata_count_sources": "0",
                      "native_source_demand_data_read_bytes": "0",
                      "native_source_demand_rows_decoded": "0"}),
                    (frame.filter("n = 5"),
                     relation.filter(test.native.Expression.column("n") == test.native.Expression.literal(5)),
                     f"SELECT n FROM '{root}' WHERE n = 5", [{"n": 5}],
                     {**region_decisions(4, 1), "native_source_demand_row_groups_read": "1",
                      "native_source_demand_rows_decoded": "4"}),
                    (frame.filter("n = 99"),
                     relation.filter(test.native.Expression.column("n") == test.native.Expression.literal(99)),
                     f"SELECT n FROM '{root}' WHERE n = 99", [],
                     {**region_decisions(4, 0), "native_source_demand_data_read_bytes": "0",
                      "native_source_demand_rows_decoded": "0"}),
                ):
                    with test.subTest(memory=memory, lanes=lanes, sql=sql):
                        for table in test.all_surfaces(query, typed, sql, checks,
                                file_binding=(root, "orc"), execution_session=owner,
                                resources=(memory, lanes)):
                            test.assertEqual(table.to_pylist(), expected)
            finally:
                owner.close()
                client.close()
