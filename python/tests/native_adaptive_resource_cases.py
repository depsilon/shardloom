# SPDX-License-Identifier: Apache-2.0
"""Complete public file/translation results under two unchanged caller grants.

Owner-level tests force shrink/regrowth, denial, cancellation and cleanup. This
matrix proves that real public routes preserve the grants and complete values;
it does not infer allocator/RSS coverage or adaptation from a small fixture.
"""

import csv
import json
from pathlib import Path
import tempfile

FORMATS = ("vortex", "parquet", "arrow-ipc", "avro", "orc", "csv", "tsv", "json", "jsonl")
OUTPUTS = tuple(name for name in FORMATS if name != "tsv")
SURFACES = ("dataframe", "typed_relation", "python_sql", "embedded_workflow", "cli_sql")


def checks(memory, lanes):
    return {
        "fallback_attempted": "false",
        "external_engine_invoked": "false",
        "execution_resource_declared_memory_bytes": str(memory),
        "execution_resource_declared_max_parallelism": str(lanes),
        "local_primitive_native_io_decision_schema_version": "shardloom.native_io_decisions.v1",
    }


def fixtures(test, root):
    import pyarrow.parquet as parquet
    import pyarrow.orc as orc

    rows = [{"n": index - 128, "measure": None if index % 7 == 0 else -3 * index,
             "payload": f'row {index}, "λ" ' + "wide-" * (index % 43)}
            for index in range(257)]
    # Break key adjacency independently of the engine's ordering implementation.
    source_rows = rows[1::2] + list(reversed(rows[::2]))
    schema = test.pa.schema([("n", test.pa.int64()), ("measure", test.pa.int64()),
                             ("payload", test.pa.string())])
    table = test.pa.Table.from_pylist(source_rows, schema=schema)
    paths = {name: root / ("input.arrow" if name == "arrow-ipc" else f"input.{name}")
             for name in FORMATS}
    parquet.write_table(table, paths["parquet"], row_group_size=17, use_dictionary=True)
    orc.write_table(table, paths["orc"])
    with test.pa.ipc.new_file(str(paths["arrow-ipc"]), schema) as writer:
        writer.write_table(table, max_chunksize=17)
    with test.pa.ipc.new_stream(str(root / "stream.arrow"), schema) as writer:
        writer.write_table(table, max_chunksize=17)
    for name, delimiter in (("csv", ","), ("tsv", "\t")):
        with paths[name].open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=schema.names, delimiter=delimiter)
            writer.writeheader()
            writer.writerows(source_rows)
    paths["json"].write_text(json.dumps(source_rows, ensure_ascii=False), encoding="utf-8")
    paths["jsonl"].write_text("\n".join(json.dumps(row, ensure_ascii=False) for row in source_rows)
                              + "\n", encoding="utf-8")
    owner = test.native.Session(test.native.ExecutionResources(128 << 20, 2))
    try:
        plan = owner.sql(f"SELECT * FROM '{paths['arrow-ipc']}'")
        for name in ("vortex", "avro"):
            report = plan.write(paths[name], f"write_{name}")
            test.assertEqual(report["fallback_attempted"], "false")
        del plan
    finally:
        owner.close()
    return paths, rows


def input_variants(paths):
    # One format declaration. Only the physical IPC file has a directory.
    yield from paths.items()
    yield "arrow-ipc", paths["arrow-ipc"].with_name("stream.arrow")


def declaration(test, sl, client, path, peer=None):
    frame = sl.read(path, client=client)
    relation = test.native.Relation.scan(str(path))
    sql = f"SELECT n,measure,payload FROM '{path}'"
    if peer is not None:
        frame = frame.union_all(sl.read(peer, client=client))
        relation = relation.set_operation(test.native.Relation.scan(str(peer)), kind="union_all")
        sql = f"SELECT * FROM ({sql} UNION ALL SELECT n,measure,payload FROM '{peer}') AS combined"
    frame = frame.filter("n >= -3").select("n", "measure", "payload").sort("n")
    E = test.native.Expression
    relation = relation.filter(E.column("n") >= E.literal(-3)).project(
        [(name, E.column(name)) for name in ("n", "measure", "payload")]).sort([("n", False, None)])
    return frame, relation, sql + " WHERE n >= -3 ORDER BY n"


def write_surface(test, owner, declaration, surface, name, destination, memory, lanes):
    import shardloom as sl

    frame, relation, statement = declaration
    if surface == "dataframe":
        fields = frame.write(destination, output_format=name, check=True).envelope.field_map
    elif surface == "cli_sql":
        with test.fresh_cli(memory, lanes) as cli:
            fields = sl.sql(statement, client=cli).write(
                destination, output_format=name, check=True).envelope.field_map
    else:
        arguments = ["sql", "--sql", statement, "--request", "collect", "--bounded", "true",
                     "--memory-bytes", str(memory), "--max-parallelism", str(lanes)]
        plan = (owner.plan(relation) if surface == "typed_relation" else
                owner.sql(statement) if surface == "python_sql" else owner.workflow(arguments))
        fields = plan.write(destination, "write_" + name.replace("-", "_"))
    for key, value in checks(memory, lanes).items():
        test.assertEqual(fields[key], value, (surface, name, key))


def write_matrix(test, root, paths, wanted, memory, lanes, owner, client):
    import shardloom as sl

    plan = declaration(test, sl, client, paths["parquet"], paths["arrow-ipc"])
    expected = sorted(wanted * 2, key=lambda row: row["n"])
    for name in OUTPUTS:
        for surface in SURFACES:
            destination = root / f"result-{memory}-{surface}.{name}"
            with test.subTest(memory=memory, lanes=lanes, output=name, surface=surface):
                write_surface(test, owner, plan, surface, name, destination, memory, lanes)
                reopened = owner.sql(f"SELECT n,measure,payload FROM '{destination}'",
                    files=[(str(destination), name, None)]).collect()
                table = test.table(reopened)
                test.assertEqual(table.to_pylist(), expected)
                test.assertEqual(table.schema.names, ["n", "measure", "payload"])
                del table, reopened
                destination.unlink()


def check_import_columns(test, path, expected, memory, lanes):
    """Reopen in fresh sessions to exclude segment reuse from read counts."""
    reads = []
    for projection in ("n", "*"):
        session = test.native.Session(test.native.ExecutionResources(memory, lanes))
        try:
            result = session.sql(f"SELECT {projection} FROM '{path}'").collect()
            scans = json.loads(result.report["local_primitive_native_io_file_scans_json"])
            test.assertEqual(len(scans["sources"]), 1)
            reads.append(scans["sources"][0]["completed_read_bytes"])
            table = test.table(result)
            test.assertEqual(table.schema.names, list(expected[0]) if projection == "*" else ["n"])
            test.assertEqual(table.to_pylist(), expected if projection == "*" else
                             [{"n": row["n"]} for row in expected])
            del result, table
        finally:
            session.close()
    test.assertGreater(reads[0], 0)
    test.assertLess(reads[0], reads[1])


def check_direct_vortex(test):
    """Write scans and column projections through each public declaration."""
    import shardloom as sl

    memory, lanes = 128 << 20, 2
    with tempfile.TemporaryDirectory(prefix="shardloom-direct-write-") as directory:
        root = Path(directory)
        paths, rows = fixtures(test, root)
        expected = rows[1::2] + list(reversed(rows[::2]))
        client = sl.ShardLoomClient(transport="native", memory_bytes=memory, max_parallelism=lanes)
        try:
            for name in ("arrow-ipc", "parquet", "csv", "avro", "orc"):
                source = paths[name]
                frame = sl.read(source, client=client)
                relation = test.native.Relation.scan(str(source))
                if name == "arrow-ipc":
                    plan = frame, relation, f"SELECT * FROM '{source}'"
                    wanted = expected
                else:
                    column = test.native.Expression.column
                    plan = (frame.select(sl.col("payload").alias("label"), "n"),
                            relation.project([("label", column("payload")), ("n", column("n"))]),
                            f"SELECT payload AS label, n FROM '{source}'")
                    wanted = [{"label": row["payload"], "n": row["n"]} for row in expected]
                for surface in SURFACES:
                    with test.subTest(source=name, surface=surface):
                        path = root / f"import-{name}-{surface}.vortex"
                        write_surface(test, test.session, plan, surface, "vortex", path, memory, lanes)
                        check_import_columns(test, path, wanted, memory, lanes)
        finally:
            client.close()


def check_staged_keys(test):
    """Payload rows combine three disjoint batches of nullable filter keys."""
    import pyarrow.parquet as parquet
    import shardloom as sl

    rows = 18_031
    keys = [None if i % 23 == 0 else i % 97 for i in range(rows)]
    tags = [f"payload-{i}-λ" if i % 11 else None for i in range(rows)]
    expected = [{"n": i, "k": key, "tag": tags[i]} for i, key in enumerate(keys)
                if key is not None and key < 3]
    data = test.pa.table({"n": range(rows), "unused": ["unused"] * rows,
                          "k": keys, "tag": tags})
    with tempfile.TemporaryDirectory(prefix="shardloom-staged-keys-") as directory, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        path = Path(directory) / "keys.parquet"
        parquet.write_table(data, path, row_group_size=rows, use_dictionary=["tag"])
        frame = ctx.read(path).filter("k < 3").select("n", "k", "tag").sort("n")
        expr = test.native.Expression
        typed = test.native.Relation.scan(str(path)).filter(
            expr.column("k") < expr.literal(3)).project(
                [(name, expr.column(name)) for name in ("n", "k", "tag")]).sort([("n", False, None)])
        sql = f"SELECT n,k,tag FROM '{path}' WHERE k < 3 ORDER BY n"
        evidence = {
            "native_source_demand_available_columns": "4",
            "native_source_demand_projected_columns": "3",
            "native_input_parquet_key_filter_rows_decoded": str(rows),
            "native_input_parquet_key_filter_rows_selected": str(len(expected)),
            "native_input_parquet_payload_rows_decoded": str(len(expected)),
            "external_engine_invoked": "false",
            "fallback_attempted": "false",
        }
        tables = test.all_surfaces(frame, typed, sql, evidence, file_binding=(path, "parquet"))
        test.assertEqual(len(tables), 5)
        for table in tables:
            test.assertEqual(table.schema, tables[0].schema)
            test.assertEqual(table.to_pylist(), expected)


def check_projection(test):
    """Change both output and hidden filter columns on the same admitted files."""
    import shardloom as sl

    memory, lanes = 128 << 20, 2
    with tempfile.TemporaryDirectory(prefix="shardloom-reader-projection-") as directory:
        paths, rows = fixtures(test, Path(directory))
        client = sl.ShardLoomClient(transport="native", memory_bytes=memory, max_parallelism=lanes)
        try:
            expr = test.native.Expression
            for name, path in input_variants(paths):
                source = sl.read(path, client=client)
                relation = test.native.Relation.scan(str(path))
                for output, hidden, predicate, typed, wanted in (
                    ("n", "measure", "measure < -600", expr.column("measure") < expr.literal(-600),
                     [row["n"] for row in rows if row["measure"] is not None and row["measure"] < -600]),
                    ("payload", "n", "n >= 120", expr.column("n") >= expr.literal(120),
                     [row["payload"] for row in rows if row["n"] >= 120]),
                ):
                    with test.subTest(format=name, source=path.name, output=output, hidden=hidden):
                        frame = source.filter(predicate).select(output).sort(output)
                        projected = relation.filter(typed).project([(output, expr.column(output))])
                        ordered = projected.sort([(output, False, None)])
                        statement = f"SELECT {output} FROM '{path}' WHERE {predicate} ORDER BY {output}"

                        def demand(get):
                            if name == "vortex":
                                scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
                                test.assertEqual(len(scans), 1)
                                test.assertEqual(scans[0]["available_columns"], 3)
                                test.assertEqual(scans[0]["projected_columns"], [output])
                                test.assertEqual(scans[0]["pushed_predicate_columns"], [hidden])
                            else:
                                test.assertEqual(get("native_source_demand_available_columns"), "3")
                                test.assertEqual(get("native_source_demand_projected_columns"), "2")

                        tables = test.all_surfaces(frame, ordered, statement, checks(memory, lanes),
                            file_binding=(path, name), report_check=demand)
                        expected = [{output: value} for value in sorted(wanted)]
                        test.assertEqual(len(tables), 5)
                        for table in tables:
                            test.assertEqual(table.schema.names, [output])
                            test.assertEqual(table.schema, tables[0].schema)
                            test.assertEqual(table.to_pylist(), expected)
        finally:
            client.close()


def check_matrix(test):
    import shardloom as sl

    with tempfile.TemporaryDirectory(prefix="shardloom-adaptive-public-") as directory:
        root = Path(directory)
        paths, rows = fixtures(test, root)
        wanted = [row for row in rows if row["n"] >= -3]
        for memory, lanes in ((16 << 20, 1), (128 << 20, 2)):
            owner = test.native.Session(test.native.ExecutionResources(memory, lanes))
            client = sl.ShardLoomClient(transport="native", memory_bytes=memory, max_parallelism=lanes)
            try:
                for name, path in input_variants(paths):
                    for mixed in (False, True):
                        frame, relation, statement = declaration(test, sl, client, path,
                            paths["vortex"] if mixed else None)
                        expected = sorted(wanted * (2 if mixed else 1), key=lambda row: row["n"])
                        with test.subTest(memory=memory, lanes=lanes, input=name, source=path.name, mixed=mixed):
                            tables = test.all_surfaces(frame, relation, statement, checks(memory, lanes),
                                file_binding=(path, name), execution_session=owner, resources=(memory, lanes))
                            test.assertEqual(len(tables), 5)
                            for table in tables:
                                test.assertEqual(table.to_pylist(), expected)
                                test.assertEqual(table.schema, tables[0].schema)
                            del table, tables
                        del frame, relation
                write_matrix(test, root, paths, wanted, memory, lanes, owner, client)
                snapshot = owner.snapshot()
                test.assertEqual(snapshot["memory_limit_bytes"], memory)
                test.assertEqual(snapshot["admitted_max_parallelism"], lanes)
                test.assertLessEqual(snapshot["peak_reserved_bytes"], memory)
            finally:
                owner.close()
                client.close()
            test.assertEqual(owner.snapshot()["reserved_bytes"], 0)
