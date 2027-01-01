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


def mixed_peer(test, root):
    # Disjoint tails and a common range. The two sides disagree on NULLs,
    # payloads, row counts, order and physical batch boundaries.
    rows = [{"n": n, "measure": None if offset % 11 == 0 else n * 7,
             "payload": f"peer {452 - offset} λ"}
            for offset, n in enumerate(range(64, 453))]
    table = test.pa.Table.from_pylist(rows[::-1])
    ipc = root / "peer.arrow"
    with test.pa.ipc.new_file(str(ipc), table.schema) as writer:
        writer.write_table(table, max_chunksize=11)
    vortex = root / "peer.vortex"
    report = test.session.sql(f"SELECT * FROM '{ipc}'").write(vortex, "write_vortex")
    test.assertEqual(report["fallback_attempted"], "false")
    test.assertEqual(report["external_engine_invoked"], "false")
    return ipc, vortex, rows


def union_rows(left, right):
    rows = [dict(row, origin=side) for side, source in enumerate((left, right))
            for row in source if row["n"] >= -3]
    return sorted(rows, key=lambda row: (row["n"], row["origin"]))


def declaration(test, sl, client, path, peer=None):
    columns = ("n", "measure", "payload")
    E = test.native.Expression

    def source(file, side):
        frame = sl.read(file, client=client)
        relation = test.native.Relation.scan(str(file))
        if peer is None:
            return frame, relation, f"SELECT n,measure,payload FROM '{file}'"
        # Tag the operand here. Tagging the file in the fixture would make a
        # swapped pair undetectable for UNION ALL.
        frame = frame.select(*columns, f"{side} AS origin")
        relation = relation.project([(name, E.column(name)) for name in columns]
                                    + [("origin", E.literal(side))])
        return frame, relation, f"SELECT n,measure,payload,{side} AS origin FROM '{file}'"

    frame, relation, sql = source(path, 0)
    order = ["n"]
    if peer is not None:
        other, typed, query = source(peer, 1)
        frame = frame.union_all(other)
        relation = relation.set_operation(typed, kind="union_all")
        sql = f"SELECT * FROM ({sql} UNION ALL {query}) AS combined"
        columns += ("origin",)
        order.append("origin")
    frame = frame.filter("n >= -3").select(*columns).sort(*order)
    relation = relation.filter(E.column("n") >= E.literal(-3)).project(
        [(name, E.column(name)) for name in columns]).sort([(key, False, None) for key in order])
    return frame, relation, sql + " WHERE n >= -3 ORDER BY " + ", ".join(order)


def native_plan(owner, relation, statement, surface, memory, lanes):
    if surface == "typed_relation":
        return owner.plan(relation)
    if surface == "python_sql":
        return owner.sql(statement)
    assert surface == "embedded_workflow"
    return owner.workflow(["sql", "--sql", statement, "--request", "collect", "--bounded", "true",
                           "--memory-bytes", str(memory), "--max-parallelism", str(lanes)])


def write_surface(test, owner, declaration, surface, name, destination, memory, lanes):
    import shardloom as sl

    def write(frame):
        if name is None:
            return frame.fanout(destination, reuse=False, check=True).envelope.field_map
        return frame.write(destination, output_format=name, check=True).envelope.field_map

    frame, relation, statement = declaration
    if surface == "dataframe":
        fields = write(frame)
    elif surface == "cli_sql":
        with test.fresh_cli(memory, lanes) as cli:
            fields = write(sl.sql(statement, client=cli))
    else:
        plan = native_plan(owner, relation, statement, surface, memory, lanes)
        if name is None:
            fields = plan.write_many([(path, "write_" + kind) for kind, path in destination.items()])
        else:
            fields = plan.write(destination, "write_" + name.replace("-", "_"))
    for key, value in checks(memory, lanes).items():
        test.assertEqual(fields[key], value, (surface, name, key))
    return fields


def write_matrix(test, root, paths, peer, expected, memory, lanes, owner, client):
    import shardloom as sl
    if __package__:
        from .native_columnar_fanout_cases import check_delivery
    else:
        from native_columnar_fanout_cases import check_delivery

    def reopen(destination, name):
        result = owner.sql(f"SELECT * FROM '{destination}'",
                           files=[(str(destination), name, None)]).collect()
        table = test.table(result)
        test.assertEqual(table.schema.names, list(expected[0]))
        test.assertEqual(table.to_pylist(), expected)
        if name == "arrow-ipc":
            with test.pa.ipc.open_file(str(destination)) as reader:
                test.assertEqual(reader.read_all().to_pylist(), expected)

    plan = declaration(test, sl, client, paths["parquet"], peer)
    for surface in SURFACES:
        for name in OUTPUTS:
            destination = root / f"result-{memory}-{surface}.{name}"
            with test.subTest(memory=memory, lanes=lanes, output=name, surface=surface):
                fields = write_surface(test, owner, plan, surface, name, destination, memory, lanes)
                check_source_reads(test, fields.get, 2, [])
                reopen(destination, name)
                destination.unlink()
        with test.subTest(memory=memory, lanes=lanes, output="fanout", surface=surface):
            destinations = {"vortex": root / f"fan-{memory}-{surface}.vortex",
                            "arrow_ipc": root / f"fan-{memory}-{surface}.arrow"}
            fields = write_surface(test, owner, plan, surface, None, destinations, memory, lanes)
            check_delivery(test, fields, len(destinations), len(expected))
            check_source_reads(test, fields.get, 2, [])
            for name, destination in destinations.items():
                reopen(destination, name.replace("_", "-"))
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


def mixed_join(test, sl, client, left, right):
    fields = [("left", "n", "n"), ("left", "payload", "left_text"),
              ("right", "payload", "right_text"), ("left", "measure", "left_value"),
              ("right", "measure", "right_value")]
    names = [f"{'f' if side == 'left' else 'd'}.{name} AS {alias}"
             for side, name, alias in fields]
    frame = sl.read(left, client=client).join(sl.read(right, client=client), on="n")
    relation = test.native.Relation.scan(str(left)).join(test.native.Relation.scan(str(right)),
        [("n", "n")], fields, kind="inner")
    sql = (f"SELECT {', '.join(names)} FROM '{left}' AS f "
           f"JOIN '{right}' AS d ON f.n = d.n ORDER BY n")
    return frame.select(*names).sort("n"), relation.sort([("n", False, None)]), sql


def check_substitution(test, sl, client, owner, path, peer, left, right):
    expected = union_rows(left, right)
    # Run the wrong inputs through real SQL. Ensure each result matches the
    # incorrect population exactly and fails the original comparison.
    for one, two, result in ((path, path, union_rows(left, left)),
                             (peer, peer, union_rows(right, right)),
                             (peer, path, union_rows(right, left))):
        statement = declaration(test, sl, client, one, two)[2]
        actual = test.table(owner.sql(statement).collect()).to_pylist()
        test.assertEqual(actual, result)
        test.assertNotEqual(actual, expected)
    for side, source, rows in ((0, path, left), (1, peer, right)):
        statement = (f"SELECT n, measure, payload, {side} AS origin FROM '{source}' "
                     "WHERE n >= -3 ORDER BY n")
        actual = test.table(owner.sql(statement).collect()).to_pylist()
        test.assertEqual(actual, [dict(row, origin=side) for row in rows if row["n"] >= -3])
        test.assertNotEqual(actual, expected)


def check_source_reads(test, get, batch_files, native_extents):
    # A previously consumed projection can have zero new read bytes. Its
    # completed field coverage still accounts for the reused input.
    if batch_files:
        test.assertEqual(get("native_source_demand_sources"), str(batch_files))
        test.assertEqual(get("native_source_demand_files"), str(batch_files))
        if int(get("native_source_demand_rows_decoded")):
            test.assertGreater(int(get("native_source_demand_data_read_bytes")), 0)
        else:
            test.assertGreater(int(get("native_source_coverage_field_rows")), 0)
    if native_extents:
        scans = json.loads(get("local_primitive_native_io_file_scans_json"))
        test.assertCountEqual([scan["source_rows"] for scan in scans["contracts"]], native_extents)
        test.assertEqual(len(scans["sources"]), len(native_extents))
        for source in scans["sources"]:
            test.assertGreater(source["completed_read_bytes"], 0)


def check_mixed_stream(test, owner, declaration, expected, memory, lanes):
    import shardloom as sl

    frame, relation, statement = declaration
    window = 4 << 20
    for surface in SURFACES:
        with test.subTest(surface=surface, memory=memory, operation="mixed_stream"):
            if surface == "cli_sql":
                with test.fresh_cli(memory, lanes) as cli:
                    query = sl.sql(statement, client=cli)
                    with query.iter_batches(columnar=True) as stream:
                        test.assertEqual([row for batch in stream for row in batch.to_arrow().to_pylist()],
                                         expected)
                        test.assertFalse(stream.report.envelope.fallback.attempted)
                        test.assertEqual(stream.report.envelope.field("external_engine_invoked"), "false")
                    with test.assertRaisesRegex(ValueError, "output_window_bytes requires transport='native'"):
                        query.iter_batches(output_window_bytes=window)
                continue

            query = frame if surface == "dataframe" else native_plan(
                owner, relation, statement, surface, memory, lanes)
            for requested, policy in ((0, "ordinary_not_requested"), (window, "ordinary_ineligible")):
                with query.iter_batches(output_window_bytes=requested) as stream:
                    rows = []
                    for batch in stream:
                        test.assertIsNone(stream.report)
                        if surface == "dataframe":
                            rows.extend(batch.to_arrow().to_pylist())
                        else:
                            with test.pa.RecordBatchReader.from_stream(batch) as reader:
                                rows.extend(reader.read_all().to_pylist())
                    test.assertEqual(rows, expected)
                    fields = stream.report.envelope.field_map if surface == "dataframe" else stream.report
                    test.assertEqual(fields["columnar_output_window_selected_policy"], policy)
                    test.assertEqual(fields["columnar_output_window_requested_bytes"], str(requested))
                    test.assertEqual(fields["fallback_attempted"], "false")
                    test.assertEqual(fields["external_engine_invoked"], "false")


def check_matrix(test):
    import shardloom as sl

    with tempfile.TemporaryDirectory(prefix="shardloom-adaptive-public-") as directory:
        root = Path(directory)
        paths, rows = fixtures(test, root)
        wanted = [row for row in rows if row["n"] >= -3]
        ipc, peer, right = mixed_peer(test, root)
        expected_union = union_rows(rows, right)
        by_key = {row["n"]: row for row in right}
        expected_join = [{"n": row["n"], "left_text": row["payload"],
                          "right_text": by_key[row["n"]]["payload"], "left_value": row["measure"],
                          "right_value": by_key[row["n"]]["measure"]}
                         for row in rows if row["n"] in by_key]
        for memory, lanes in ((16 << 20, 1), (128 << 20, 2)):
            owner = test.native.Session(test.native.ExecutionResources(memory, lanes))
            client = sl.ShardLoomClient(transport="native", memory_bytes=memory, max_parallelism=lanes)
            try:
                check_substitution(test, sl, client, owner, paths["parquet"], peer, rows, right)
                for name, path in input_variants(paths):
                    for operation, expected in (("single", wanted), ("union", expected_union),
                                                ("join", expected_join)):
                        with test.subTest(memory=memory, lanes=lanes, input=name,
                                          source=path.name, operation=operation):
                            if operation == "join":
                                plan = mixed_join(test, sl, client, path, peer)
                            else:
                                plan = declaration(test, sl, client, path, peer if operation == "union" else None)
                            native = [len(rows)] if name == "vortex" else []
                            if operation != "single":
                                native.append(len(right))

                            def participation(get):
                                check_source_reads(test, get, int(name != "vortex"), native)

                            tables = test.all_surfaces(*plan, checks(memory, lanes), file_binding=(path, name),
                                execution_session=owner, resources=(memory, lanes), report_check=participation)
                            test.assertEqual(len(tables), 5)
                            for table in tables:
                                test.assertEqual(table.to_pylist(), expected)
                                test.assertEqual(table.schema, tables[0].schema)
                            del table, tables, plan
                check_mixed_stream(test, owner, declaration(test, sl, client, paths["parquet"], peer),
                                   expected_union, memory, lanes)
                write_matrix(test, root, paths, ipc, expected_union, memory, lanes, owner, client)
                snapshot = owner.snapshot()
                test.assertEqual(snapshot["memory_limit_bytes"], memory)
                test.assertEqual(snapshot["admitted_max_parallelism"], lanes)
                test.assertLessEqual(snapshot["peak_reserved_bytes"], memory)
            finally:
                owner.close()
                client.close()
            test.assertEqual(owner.snapshot()["reserved_bytes"], 0)
