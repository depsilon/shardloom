# SPDX-License-Identifier: Apache-2.0
"""New public compositions over independent existing semantic oracles."""
import json
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))


def write_fixture(test, path, table, extension, *, row_group_size=3):
    if extension == "vortex":
        source = test.session.from_arrow(table)
        test.session.plan(test.native.Relation.scan("memory://breadth-fixture"),
            sources=[("memory://breadth-fixture", source)]).write(path, "write_vortex")
    elif extension == "parquet":
        import pyarrow.parquet as parquet
        parquet.write_table(table, path, row_group_size=row_group_size, use_dictionary=True)
    else:
        with test.pa.OSFile(str(path), "wb") as stream, test.pa.ipc.new_file(stream, table.schema) as writer:
            writer.write_table(table, max_chunksize=row_group_size)


def assert_source_fields(test, get, extension, table, expected):
    """Check actual Vortex scan fields and compatibility readers' admitted projection."""
    if extension == "vortex":
        scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
        test.assertEqual(len(scans), 1)
        test.assertCountEqual(scans[0]["projected_columns"], expected)
    else:
        test.assertEqual(get("native_source_demand_available_columns"), str(table.num_columns))
        test.assertEqual(get("native_source_demand_projected_columns"), str(len(expected)))


def public_source(path, extension, client):
    import shardloom as sl
    return getattr(sl, {"vortex": "read_vortex", "parquet": "read_parquet", "arrow": "read_arrow_ipc"}[extension])(
        path, client=client)


def check_ipc_projection(test):
    """A hidden predicate needs its column, but no consumer needs the wide sibling."""
    import shardloom as sl

    pa, native = test.pa, test.native
    data = pa.table({
        "id": [1, None, 3, 4, 5, 6],
        "unused": ["x" * (64 << 10)] * 6,
        "gate": [0, 1, None, -1, 7, 0],
    })
    expected = data.select(["id"]).take([1, 4])
    with tempfile.TemporaryDirectory() as directory, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        path = Path(directory) / "orders.arrow"
        write_fixture(test, path, data, "arrow")
        # A writer may retain more integer values in the first batch than
        # its row count exposes. Compare against the actual IPC buffers.
        with pa.memory_map(str(path), "r") as stored:
            reader = pa.ipc.open_file(stored)
            capacities = [
                buffer.size
                for i in range(reader.num_record_batches)
                for column in reader.get_batch(i).select(["id", "gate"]).columns
                for buffer in column.buffers() if buffer is not None
            ]
        source = ctx.read_arrow_ipc(path)
        col = native.Expression.column
        relation = (native.Relation.scan(str(path))
                    .filter(col("gate") > native.Expression.literal(0))
                    .project([("id", col("id"))]))
        reads = []

        def check_input(get):
            reads.append(int(get("native_source_demand_data_read_bytes")))
            transferred = int(get("native_input_columnar_buffer_bytes_transferred"))
            copied = int(get("native_input_columnar_buffer_bytes_copied"))
            # Two i64 columns and two one-byte presence maps. The full text
            # payload belongs to a different, unrequested field.
            test.assertEqual(copied + transferred, 2 * 6 * 8 + 2)
            test.assertEqual(copied, 0)
            test.assertEqual(int(get("native_input_columnar_buffer_regions_transferred")), len(capacities))
            test.assertEqual(int(get("native_input_columnar_allocation_bytes_transferred")), sum(capacities))

        tables = test.all_surfaces(
            source.filter("gate > 0").select("id"), relation,
            f"SELECT id FROM '{path}' WHERE gate > 0",
            {"native_source_demand_available_columns": "3",
             "native_source_demand_projected_columns": "2",
             "native_source_demand_rows_decoded": "6"},
            file_binding=(path, "arrow-ipc"),
            report_check=check_input)
        for table in tables:
            test.assertEqual(table.schema, expected.schema)
            test.assertEqual(table.to_pylist(), expected.to_pylist())
        test.assertEqual(len(reads), 5)
        test.assertGreater(min(reads), 0)
        test.assertEqual(len(set(reads)), 1)
        test.assertLess(max(reads), 64 << 10, reads)
        complete = source.collect(check=True)
        test.assertTrue(complete.to_arrow().equals(data))
        test.assertEqual(complete.envelope.field("native_input_columnar_buffer_bytes_transferred"), "0")
        test.assertGreaterEqual(int(complete.envelope.field("native_source_demand_data_read_bytes")), 6 * (64 << 10))


def check_cast_comparisons(test):
    """Exercise the same literal domains directly and via SQL token binding."""
    import shardloom as sl

    key, amount = "東'01", "9007199254740993.01"
    data = test.pa.table({
        "id": [0, 1, 2, 3, 4, 5],
        "code": [key, key, "東'1", None, key, key],
        "amount": [amount, "9007199254740993.02", amount, amount, "pending", None],
    })
    expected = data.slice(0, 1)
    dtype = "decimal128(24,2)"
    expr = test.native.Expression
    typed = (expr.literal(amount) == expr.column("amount").cast(dtype, tolerant=True)) & (
        expr.literal(key) == expr.column("code").cast("binary")
    )
    predicate = (sl.col("amount").try_cast(dtype) == amount) & (sl.col("code").cast("binary") == key)
    with tempfile.TemporaryDirectory() as directory, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        for extension in ("vortex", "parquet", "arrow"):
            with test.subTest(extension=extension):
                path = Path(directory) / f"input.{extension}"
                write_fixture(test, path, data, extension)
                frame = ctx.read(path).filter(predicate)
                relation = test.native.Relation.scan(str(path)).filter(typed)
                sql_path = str(path).replace("'", "''")
                statement = (
                    f"SELECT * FROM '{sql_path}' WHERE "
                    "TRY_CAST(amount AS numeric(24,2)) = -(-9007199254740993.01) "
                    "AND '東''01' = CAST(code AS binary)"
                )
                for table in test.all_surfaces(frame, relation, statement):
                    test.assertEqual(table.schema, expected.schema)
                    test.assertEqual(table.to_pylist(), expected.to_pylist())


def check_full_order_workers(test):
    """Full sorting and window ranking agree on ties, nulls and source coordinates."""
    import shardloom as sl
    from shardloom import functions as f
    if __package__:
        from .native_group_dictionary_cases import write_columnar_inputs
    else:
        from native_group_dictionary_cases import write_columnar_inputs

    rows = 16417
    priority = [None if i % 13 == 0 else i % 23 - 11 for i in range(rows)]
    labels = [["b", "bb", "A", "ab", ""][i % 5] for i in range(rows)]
    data = test.pa.table({"id": range(rows), "priority": priority, "label": labels})
    order = sorted(range(rows), key=lambda i: (priority[i] is None, priority[i] or 0, labels[i]))
    positions = [0] * rows
    for index, row in enumerate(order, 1):
        positions[row] = index

    def check(get):
        workers = int(get("execution_resource_admitted_max_parallelism"))
        test.assertEqual(int(get("native_relational_operator_workers")), workers)

    with tempfile.TemporaryDirectory() as folder, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix, path in write_columnar_inputs(test, folder, data, parquet_group_rows=2917):
            with test.subTest(suffix=suffix):
                keys = [("priority", False, "last"), ("label", False, "last")]
                source = ctx.read(path)
                relation = test.native.Relation.scan(str(path))
                clause = "ORDER BY priority ASC NULLS LAST, label ASC NULLS LAST"
                statement = f"SELECT * FROM '{path}' {clause}"
                frame = source.sort("priority", "label", descending=False, nulls="last")
                for actual in test.all_surfaces(frame, relation.sort(keys), statement, report_check=check):
                    test.assertEqual(actual["id"].to_pylist(), order)
                by_keys = sl.Window.order_by("priority", "label", descending=False, nulls="last")
                ranked = source.select("id", f.row_number().over(by_keys).alias("pos"))
                typed = relation.window(["id"], [
                    test.native.WindowExpression("row_number", "pos", order_by=keys)
                ])
                sql = f"SELECT id, ROW_NUMBER() OVER ({clause}) AS pos FROM '{path}'"
                for actual in test.all_surfaces(ranked, typed, sql, report_check=check):
                    test.assertEqual(actual["id"].to_pylist(), list(range(rows)))
                    test.assertEqual(actual["pos"].to_pylist(), positions)


def check_partition_workers(test):
    """Ranking, ties and source publication share one order over disjoint pieces."""
    import shardloom as sl
    from shardloom import functions as f
    if __package__:
        from .native_group_dictionary_cases import write_columnar_inputs
    else:
        from native_group_dictionary_cases import write_columnar_inputs

    n = 18239
    records = range(n)
    parts = [None if i % 41 == 0 else (i * 797) % 227 - 107 for i in records]
    orders = [None if i % 17 == 0 else i % 13 for i in records]
    data = test.pa.table({"id": records, "bucket": parts, "priority": orders})
    groups = {}
    for i, key in enumerate(parts):
        groups.setdefault(key, []).append(i)
    positions, ranks = [0] * n, [0] * n
    for members in groups.values():
        first = {}
        members.sort(key=lambda i: (orders[i] is None, -(orders[i] or 0)))
        for pos, i in enumerate(members, 1):
            positions[i] = pos
            ranks[i] = first.setdefault(orders[i], pos)
    expected = test.pa.table({"id": records, "pos": positions, "ranking": ranks})

    def check(get):
        admitted = int(get("execution_resource_admitted_max_parallelism"))
        test.assertEqual(int(get("native_relational_operator_workers")), admitted)

    with tempfile.TemporaryDirectory() as folder, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix, path in write_columnar_inputs(test, folder, data, parquet_group_rows=3023):
            with test.subTest(format=suffix):
                by_key = sl.Window.partition_by("bucket").order_by("priority", descending=True, nulls="last")
                frame = ctx.read(path).select(
                    "id", f.row_number().over(by_key).alias("pos"), f.rank().over(by_key).alias("ranking"))
                relation = test.native.Relation.scan(str(path)).window(["id"], [
                    test.native.WindowExpression(kind, name, partition_by=["bucket"],
                                                 order_by=[("priority", True, "last")])
                    for kind, name in [("row_number", "pos"), ("rank", "ranking")]
                ])
                clause = "PARTITION BY bucket ORDER BY priority DESC NULLS LAST"
                sql = (f"SELECT id, ROW_NUMBER() OVER ({clause}) AS pos, "
                       f"RANK() OVER ({clause}) AS ranking FROM '{path}'")
                results = test.all_surfaces(frame, relation, sql, report_check=check)
                test.assertEqual(len(results), 5)
                for actual in results:
                    test.assertEqual(actual.column_names, expected.column_names)
                    for name in expected.column_names:
                        test.assertTrue(actual[name].equals(expected[name]), name)


def check_window_order(test):
    """A reverse order, interleaved nullable groups and long ties share one source."""
    import shardloom as sl
    from shardloom import functions as f

    pa, native = test.pa, test.native
    total = 1031
    rows = list(range(total))
    groups = [("west", None, "北", "west")[i % 4] for i in rows]
    priorities = [None if i % 17 == 0 else i // 131 for i in rows]
    labels = [None if i % 23 == 0 else ("東" if i % 5 == 0 else f"long label {i % 173:04d}") for i in rows]
    data = pa.table({"id": rows, "region": groups, "priority": priorities, "label": labels,
                     "unused": ["unrequested" * 512] * total})
    positions, ranks, previous, following, older = ([None] * total for _ in range(5))
    for group in set(groups):
        members = [i for i in rows if groups[i] == group]
        for position, row in enumerate(members[3:]):
            older[row] = members[position]
        order = sorted(members, key=lambda i: (priorities[i] is None, -(priorities[i] or 0)))
        first = {}
        for position, row in enumerate(order, 1):
            positions[row] = position
            ranks[row] = first.setdefault(priorities[row], position)
            if position > 3:
                previous[row] = labels[order[position - 4]]
            if position + 7 <= len(order):
                following[row] = order[position + 6]
    schema = pa.schema([data.schema.field("id"),
                        *[pa.field(k, pa.int64(), False) for k in ("backward", "position", "ranking")],
                        pa.field("prev_label", pa.string()), pa.field("next_id", pa.int64()),
                        pa.field("older", pa.int64())])
    expected = pa.Table.from_arrays(
        [rows, list(range(total, 0, -1)), positions, ranks, previous, following, older], schema=schema)
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-window-order-") as directory:
        for extension in ("vortex", "parquet", "arrow"):
            with test.subTest(format=extension):
                path = Path(directory) / ("input." + extension)
                write_fixture(test, path, data, extension, row_group_size=517)
                source = public_source(path, extension, client)
                reverse = sl.Window.order_by("id", descending=True, nulls="last")
                by_id = sl.Window.partition_by("region").order_by("id", descending=True, nulls="last")
                by_region = sl.Window.partition_by("region").order_by(
                    "priority", descending=True, nulls="last")
                frame = source.select(
                    "id", f.row_number().over(reverse).alias("backward"),
                    f.row_number().over(by_region).alias("position"), f.rank().over(by_region).alias("ranking"),
                    f.lag("label", 3).over(by_region).alias("prev_label"),
                    f.lead("id", 7).over(by_region).alias("next_id"),
                    f.lead("id", 3).over(by_id).alias("older"))
                relation = native.Relation.scan(str(path)).window(["id"], [
                    native.WindowExpression("row_number", "backward", order_by=[("id", True, "last")]),
                    native.WindowExpression("row_number", "position", partition_by=["region"],
                                            order_by=[("priority", True, "last")]),
                    native.WindowExpression("rank", "ranking", partition_by=["region"],
                                            order_by=[("priority", True, "last")]),
                    native.WindowExpression("lag", "prev_label", source_column="label", argument=3,
                                            partition_by=["region"], order_by=[("priority", True, "last")]),
                    native.WindowExpression("lead", "next_id", source_column="id", argument=7,
                                            partition_by=["region"], order_by=[("priority", True, "last")]),
                    native.WindowExpression("lead", "older", source_column="id", argument=3,
                                            partition_by=["region"], order_by=[("id", True, "last")]),
                ])
                clause = "PARTITION BY region ORDER BY priority DESC NULLS LAST"
                statement = ("SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC NULLS LAST) AS backward, "
                             f"ROW_NUMBER() OVER ({clause}) AS position, "
                             f"RANK() OVER ({clause}) AS ranking, "
                             f"LAG(label, 3) OVER ({clause}) AS prev_label, "
                             f"LEAD(id, 7) OVER ({clause}) AS next_id, "
                             f"LEAD(id, 3) OVER (PARTITION BY region ORDER BY id DESC NULLS LAST) "
                             f"AS older FROM '{path}'")

                def check(get):
                    assert_source_fields(test, get, extension, data, ["id", "region", "priority", "label"])
                    # A reverse view has to decline reuse of the unchanged input order.
                    key = "local_primitive_native_io_decision_existing_order_"
                    test.assertIn("observed_disorder", get(key + "decline_reasons").split(","))

                binding = (path, "arrow-ipc" if extension == "arrow" else extension)
                for actual in test.all_surfaces(frame, relation, statement, file_binding=binding,
                                                report_check=check):
                    test.assertTrue(actual.schema.equals(schema, check_metadata=True), actual.schema)
                    test.assertTrue(actual.equals(expected), actual)
                check_rolling_order(test, source, data, extension, binding)


def check_rolling_order(test, source, data, extension, binding):
    """Every row contributes to its frame. Only completed winners reach ordering."""
    import shardloom as sl
    from shardloom import functions as f

    native, pa = test.native, test.pa
    path, _ = binding
    by_region = sl.Window.partition_by("region").order_by("id", nulls="last")
    frame = (source.select("id", f.sum("priority").over(by_region.rows_between(-3, 0)).alias("rolling"))
             .sort("rolling", "id", descending=True, nulls="last").limit(31))
    bounds = native.WindowFrame("rows", ("preceding", native.FrameOffset.number(
        native.Expression.literal(3))), ("current_row", None))
    measure = native.WindowExpression("sum", "rolling", source_column="priority",
        partition_by=["region"], order_by=[("id", False, "last")], frame=bounds)
    relation = (native.Relation.scan(str(path)).window(["id"], [measure])
                .sort([("rolling", True, "last"), ("id", True, "last")]).limit(31))
    statement = (f"SELECT * FROM (SELECT id, SUM(priority) OVER (PARTITION BY region ORDER BY id "
                 f"ASC NULLS LAST ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS rolling FROM '{path}') AS w "
                 "ORDER BY rolling DESC NULLS LAST, id DESC NULLS LAST LIMIT 31")

    # The fixture stores increasing ids with interleaved nullable partitions.
    history, rows = {}, []
    for row in data.select(["id", "region", "priority"]).to_pylist():
        partition = history.setdefault(row["region"], [])
        partition.append(row["priority"])
        terms = [value for value in partition[-4:] if value is not None]
        rows.append(dict(id=row["id"], rolling=float(sum(terms)) if terms else None))
    rows.sort(key=lambda row: (row["rolling"] is None, -(row["rolling"] or 0), -row["id"]))
    schema = pa.schema([data.schema.field("id"), pa.field("rolling", pa.float64())])
    expected = pa.Table.from_pylist(rows[:31], schema=schema)

    def check(get):
        assert_source_fields(test, get, extension, data, ["id", "region", "priority"])
        proof = get("local_primitive_native_io_pushdown_proof_basis").split()
        test.assertIn(f"streaming_ordering_prefix_rows_validated={expected.num_rows}", proof)
        test.assertIn(f"streaming_ordering_rows_detached={expected.num_rows}", proof)
        detached = 0 if extension == "vortex" else data.num_rows
        test.assertIn(f"streaming_window_rows_detached={detached}", proof)

    for actual in test.all_surfaces(frame, relation, statement, file_binding=binding, report_check=check):
        test.assertTrue(actual.schema.equals(schema, check_metadata=True), actual.schema)
        test.assertTrue(actual.equals(expected), actual)


def check_multi_window_compositions(test):
    """Two window stages, ten framed measures, filtering and finite Sort output."""
    import shardloom as sl
    from native_window_frame_cases import declarations, MEASURES, COLUMNS
    from native_window_frame_reference import fixture_rows

    pa, native = test.pa, test.native
    source_schema = pa.schema([pa.field("id", pa.int64()), pa.field("cohort", pa.string()),
                               pa.field("priority", pa.int64()), pa.field("value", pa.int64())])
    wanted_schema = pa.schema([pa.field("id", pa.int64()),
        *[pa.field(name, pa.uint64(), False) for name in ("count_all", "nonnull", "distinct")],
        *[pa.field(name, pa.float64()) for name in ("total", "mean")],
        *[pa.field(name, pa.int64()) for name in ("minimum", "maximum", "first", "last", "nth")],
        pa.field("position", pa.int64(), False)])
    functions = ("count_all", "count", "count_distinct", "sum", "avg", "min", "max",
                 "first_value", "last_value", "nth_value")
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)

    def check_retention(get):
        # Both stages see the full input. Only the batch readers detach
        # incoming owners. Output slicing must preserve this accounting.
        proof = get("local_primitive_native_io_pushdown_proof_basis").split()
        test.assertIn("delivered_scan_rows=10", proof)
        if extension == "vortex":
            rows = batches = 0
        else:
            rows = int(get("native_input_window_rows_detached"))
            batches = int(get("native_input_window_batches_detached"))
            test.assertEqual(rows, 20)
            test.assertLessEqual(2, batches)
            test.assertLessEqual(batches, rows)
        test.assertIn(f"streaming_window_rows_detached={rows}", proof)
        test.assertIn(f"streaming_window_batches_detached={batches}", proof)

    matrix = list(declarations())
    test.assertEqual(len(matrix), 48)
    with tempfile.TemporaryDirectory(prefix="shardloom-multi-window-breadth-") as directory:
        for extension in ("vortex", "parquet", "arrow"):
            path = Path(directory) / ("input." + extension)
            write_fixture(test, path, pa.Table.from_pylist(fixture_rows(), schema=source_schema), extension)
            source = public_source(path, extension, client)
            for name, expressions, expected in matrix:
                unit = name.split("-", 1)[0]
                # Read declared syntax; the independent oracle above already
                # supplies every frame's result before any engine invocation.
                clause = expressions[0].split(" OVER (", 1)[1].split(") AS ", 1)[0]
                descending = "priority DESC" in clause
                nulls = "first" if "NULLS FIRST" in clause else "last"
                exclusion = clause.split(" EXCLUDE ", 1)[1].lower().replace(" ", "_")
                offset = native.FrameOffset.number(native.Expression.literal(1))
                frame = native.WindowFrame(unit, ("preceding", offset), ("following", offset), exclusion=exclusion)
                typed = [native.WindowExpression(function, alias,
                    source_column=None if function == "count_all" else "value",
                    argument=2 if function == "nth_value" else None,
                    partition_by=["cohort"], order_by=[("priority", descending, nulls)], frame=frame)
                    for function, (alias, _) in zip(functions, MEASURES, strict=True)]
                relation = native.Relation.scan(str(path)).window(["id"], typed)
                relation = relation.window(COLUMNS, [native.WindowExpression("row_number", "position",
                    order_by=[("id", True, "last")])])
                relation = relation.filter(native.Expression.column("count_all") > native.Expression.uint64(0))
                relation = relation.sort([("id", True, "last")]).limit(7)
                declaration = (source.window(*expressions).select(*COLUMNS)
                    .window("ROW_NUMBER() OVER (ORDER BY id DESC NULLS LAST) AS position")
                    .filter("count_all > 0").sort("id", descending=True, nulls="last").limit(7))
                first = f"SELECT id,{','.join(expressions)} FROM '{path}'"
                second = f"SELECT *,ROW_NUMBER() OVER (ORDER BY id DESC NULLS LAST) AS position FROM ({first}) AS framed"
                statement = f"SELECT * FROM ({second}) AS ranked WHERE count_all > 0 ORDER BY id DESC NULLS LAST LIMIT 7"
                wanted_rows = [dict(row, position=10 - row["id"]) for row in reversed(expected) if row["count_all"] > 0][:7]
                wanted = pa.Table.from_pylist(wanted_rows, schema=wanted_schema)
                with test.subTest(format=extension, frame=name):
                    results = test.all_surfaces(declaration, relation, statement, report_check=check_retention,
                        file_binding=(path, "arrow-ipc" if extension == "arrow" else extension))
                    for table in results:
                        test.assertTrue(table.schema.equals(wanted.schema, check_metadata=True), (table.schema, wanted.schema))
                        test.assertEqual(table.to_pylist(), wanted_rows)


def check_pivot_melt_seeded_sampling(test):
    """Dynamic schema, null sparse cells, two reshapes and seeded populations."""
    import shardloom as sl
    from native_unary_reference import sample_ordinals

    pa, native = test.pa, test.native
    rows = [dict(entity=n // 4, category="a" if n % 4 < 2 else "b",
                 amount=None if n % 7 == 0 else n - 8) for n in range(24)]
    sums = {}
    for row in rows:
        values = sums.setdefault(row["entity"], {"a": [], "b": []})
        if row["amount"] is not None:
            values[row["category"]].append(row["amount"])
    # Sort before sampling fixes the population order across dynamic pivot,
    # melt and file partitioning. Each seed is a separate declared request.
    population = [dict(entity=key, variable="pivot_" + category,
                       value=float(sum(values[category])) if values[category] else None)
                  for key, values in sorted(sums.items()) for category in ("a", "b")]
    schema = pa.schema([pa.field("entity", pa.int64(), False), pa.field("category", pa.string(), False),
                        pa.field("amount", pa.int64())])
    wanted_schema = pa.schema([pa.field("entity", pa.int64(), False),
                               pa.field("variable", pa.string(), False), pa.field("value", pa.float64())])
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    pivot = {"index": "entity", "columns": "category", "values": "amount", "aggregate": "sum"}
    melt = {"id_columns": ["entity"], "value_columns": ["pivot_a", "pivot_b"]}
    with tempfile.TemporaryDirectory(prefix="shardloom-reshape-sample-breadth-") as directory:
        for extension in ("vortex", "parquet", "arrow"):
            path = Path(directory) / ("input." + extension)
            write_fixture(test, path, pa.Table.from_pylist(rows, schema=schema), extension)
            source = public_source(path, extension, client)
            for seed, replace in ((7, False), (29, True)):
                options = {"n": 9, "seed": seed, "replace": replace}
                # Numeric pivot deliberately rejects observed null values;
                # select its supported population explicitly on every surface.
                relation = native.Relation.scan(str(path)).filter(native.Expression.column("amount").is_not_null())
                relation = relation.unary("pivot", json.dumps(pivot)).unary("melt", json.dumps(melt))
                relation = relation.sort([("entity", False, "last"), ("variable", False, "last")])
                relation = relation.unary("sample", json.dumps(options))
                declaration = (source.filter("amount IS NOT NULL")
                    .pivot_table(index="entity", columns="category", values="amount", aggfunc="sum")
                    .melt(id_vars=["entity"], value_vars=["pivot_a", "pivot_b"])
                    .sort("entity", "variable").sample(n=9, seed=seed, replace=replace))
                pivot_sql = f"SELECT * FROM PIVOT((SELECT * FROM '{path}' WHERE amount IS NOT NULL), '{json.dumps(pivot)}') AS p"
                melt_sql = f"SELECT * FROM MELT(({pivot_sql}), '{json.dumps(melt)}') AS m ORDER BY entity,variable"
                statement = f"SELECT * FROM SAMPLE(({melt_sql}), '{json.dumps(options)}') AS sampled"
                wanted_rows = [population[index] for index in sample_ordinals(len(population), 9, seed, replace=replace)]
                with test.subTest(format=extension, seed=seed, replace=replace):
                    results = test.all_surfaces(declaration, relation, statement,
                        file_binding=(path, "arrow-ipc" if extension == "arrow" else extension))
                    for table in results:
                        test.assertTrue(table.schema.equals(wanted_schema, check_metadata=True), (table.schema, wanted_schema))
                        test.assertEqual(table.to_pylist(), wanted_rows)


def check_scalar_projection(test):
    """Keep a shared inner measure and the surviving outer column, once each."""
    import shardloom as sl
    if __package__:
        from .native_group_dictionary_cases import write_columnar_inputs
    else:
        from native_group_dictionary_cases import write_columnar_inputs

    data = test.pa.table({
        "row_id": [7, 2, 5, 1, 8, 3, 6],
        "price": [1, None, 34, 8, 9, 3, 12],
        "passenger": [None, 3, 5, None, 9, 1, 0],
        "extra": [12] * 7,
    })
    expected = [{"row_id": row, "highest": 34} for row in data["row_id"].to_pylist()]
    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix, path in write_columnar_inputs(test, root, data, parquet_group_rows=3):
            with test.subTest(suffix=suffix):
                source = ctx.read(path)
                highest = source.agg("MAX(price) AS peak")
                frame = source.with_column("highest", sl.scalar_subquery(highest)).select("row_id", "highest")
                relation = test.native.Relation.scan(str(path))
                peak = relation.aggregate([], [("max", "price", "peak")])
                column = test.native.Expression.column
                typed = relation.subquery(peak, "highest").project([
                    ("row_id", column("row_id")), ("highest", column("highest")),
                ])
                sql = f"SELECT row_id, (SELECT MAX(price) FROM '{path}') AS highest FROM '{path}'"

                def demand(get):
                    if suffix == "vortex":
                        scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
                        test.assertEqual(len(scans), 2)
                        test.assertEqual({key for s in scans for key in s["projected_columns"]}, {"row_id", "price"})
                    else:
                        test.assertEqual(get("native_source_demand_available_columns"), "4")
                        test.assertEqual(get("native_source_demand_projected_columns"), "2")
                        test.assertEqual(get("native_input_replay_prefilled_sources"), "1")
                        test.assertEqual(get("native_input_replay_passes"), "2")

                for table in test.all_surfaces(frame, typed, sql, report_check=demand):
                    test.assertEqual(table.to_pylist(), expected)


def check_correlated_membership_compositions(test):
    """Independent three-valued answers after per-row correlation and filtering."""
    import shardloom as sl

    pa, native = test.pa, test.native
    rows = [dict(id=index, k=None if index % 7 == 0 else index % 4,
                 n=None if index % 5 == 0 else index % 9 - 3) for index in range(23)]
    schema = pa.schema([pa.field("id", pa.int64(), False), pa.field("k", pa.int64()),
                        pa.field("n", pa.int64())])
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-correlated-breadth-") as directory:
        for extension in ("vortex", "parquet", "arrow"):
            path = Path(directory) / ("input." + extension)
            write_fixture(test, path, pa.Table.from_pylist(rows, schema=schema), extension)
            source = public_source(path, extension, client)
            for kind in ("exists", "in", "not_in"):
                wanted_rows = []
                for row in reversed(rows):
                    candidates = [other["n"] for other in rows
                        if row["k"] is not None and other["k"] == row["k"]
                        and other["n"] is not None and other["n"] >= 0]
                    if kind == "exists":
                        answer = bool(candidates)
                    elif not candidates:
                        answer = False
                    elif row["n"] is None:
                        answer = None
                    else:
                        answer = row["n"] in candidates
                    if kind == "not_in" and answer is not None:
                        answer = not answer
                    wanted_rows.append(dict(row, answer=answer))
                wanted_rows = wanted_rows[:17]
                wanted_schema = schema.append(pa.field("answer", pa.bool_(), kind != "exists"))
                e = native.Expression
                inner = native.Relation.scan(str(path)).filter(e.column("n") >= e.literal(0))
                inner = inner.project([("k", e.column("k")), ("n", e.column("n"))])
                relation = native.Relation.scan(str(path)).subquery(inner, "answer",
                    kind="exists" if kind == "exists" else "in",
                    keys=[] if kind == "exists" else [("n", "n")],
                    correlation=[("k", "k")], negated=kind == "not_in")
                relation = relation.sort([("id", True, "last")]).limit(17)
                inner_sql = f"SELECT n FROM '{path}' WHERE k = outer.k AND n >= 0"
                expression = (f"EXISTS ({inner_sql})" if kind == "exists" else
                              f"n {'NOT IN' if kind == 'not_in' else 'IN'} ({inner_sql})")
                declaration = source.select("id", "k", "n", expression + " AS answer").sort(
                    "id", descending=True, nulls="last").limit(17)
                statement = (f"SELECT id,k,n,{expression} AS answer FROM '{path}' "
                             "ORDER BY id DESC NULLS LAST LIMIT 17")
                with test.subTest(format=extension, kind=kind):
                    for table in test.all_surfaces(declaration, relation, statement,
                            file_binding=(path, "arrow-ipc" if extension == "arrow" else extension)):
                        test.assertTrue(table.schema.equals(wanted_schema, check_metadata=True),
                                        (table.schema, wanted_schema))
                        test.assertEqual(table.to_pylist(), wanted_rows)


def check_vector_tensor_variant_composition(test):
    """Mixed native representations feed framed selection and finite Sort output."""
    import shardloom as sl
    from shardloom import functions as f
    if __package__:
        from .test_native_variant_expression_binding import _fixture
        from .vector_fixture import tagged
    else:
        from test_native_variant_expression_binding import _fixture
        from vector_fixture import tagged

    pa, native = test.pa, test.native
    table, variant_rows = _fixture(37)
    vectors = [None if index % 7 == 0 else [0.0, 0.0] if index % 3 == 0 else [3.0, 4.0]
               for index in range(37)]
    tensors = [None if index % 6 == 0 else [1, 2, 3, 4, 5, 6] for index in range(37)]
    table = table.append_column(pa.field("v", pa.list_(pa.float32(), 2)),
                                pa.array(vectors, pa.list_(pa.float32(), 2)))
    table = table.append_column(tagged(pa, "tensor", pa.list_(pa.int16(), 6),
        "arrow.fixed_shape_tensor", {"shape": [2, 3], "permutation": [1, 0]}),
        pa.array(tensors, pa.list_(pa.int16(), 6)))
    # Null parents, zero vectors, exact integer norms and permuted tensor axes
    # all have literal expected values, independent of the runtime output.
    values = [dict(id=index, k=None if row["n"] is None else index % 5, n=row["n"],
        norm=None if vectors[index] is None else 0.0 if index % 3 == 0 else 5.0,
        shape=None if tensors[index] is None else [3, 2]) for index, row in enumerate(variant_rows)]
    ranks = {}
    for key in (None, 0, 1, 2, 3, 4):
        group = sorted((row for row in values if row["k"] == key),
            key=lambda row: (row["norm"] is None, -(row["norm"] or 0.0), row["id"]))
        ranks.update((row["id"], rank) for rank, row in enumerate(group, 1))
    wanted_rows = [dict(row, rank=ranks[row["id"]]) for row in reversed(values)
                   if ranks[row["id"]] <= 2][:9]
    wanted_schema = pa.schema([pa.field("id", pa.int64()), pa.field("k", pa.int64()),
        pa.field("n", pa.int64()), pa.field("norm", pa.float64()),
        pa.field("shape", pa.list_(pa.field("item", pa.uint64(), False), 2)),
        pa.field("rank", pa.int64(), False)])
    client = sl.ShardLoomClient(transport="native", memory_bytes=128 << 20, max_parallelism=2)
    test.addCleanup(client.close)
    with tempfile.TemporaryDirectory(prefix="shardloom-rich-breadth-") as directory:
        for extension in ("vortex", "parquet", "arrow"):
            path = Path(directory) / ("input." + extension)
            write_fixture(test, path, table, extension)
            source = public_source(path, extension, client)
            projections = [f.try_variant_get("payload", "$.key", "int64").alias("k"),
                f.try_variant_get("payload", "$.number", "int64").alias("n"),
                f.vector_norm("v").alias("norm"), f.tensor_shape("tensor").alias("shape")]
            window = "ROW_NUMBER() OVER (PARTITION BY k ORDER BY norm DESC NULLS LAST,id) AS rank"
            declaration = source.select("id", *projections).window(window).filter("rank <= 2").sort(
                "id", descending=True, nulls="last").limit(9)
            e = native.Expression
            get = lambda path: e.call("try_variant_get", [e.column("payload"), e.literal(path), e.literal("int64")])
            relation = native.Relation.scan(str(path)).project([
                ("id", e.column("id")), ("k", get("$.key")), ("n", get("$.number")),
                ("norm", e.call("vector_norm", [e.column("v")])),
                ("shape", e.call("tensor_shape", [e.column("tensor")]))])
            relation = relation.window(["id", "k", "n", "norm", "shape"], [native.WindowExpression(
                "row_number", "rank", partition_by=["k"], order_by=[("norm", True, "last"), ("id", False, "last")])])
            relation = relation.filter(e.column("rank") <= e.literal(2)).sort([("id", True, "last")]).limit(9)
            first = f"SELECT id,{','.join(map(str, projections))} FROM '{path}'"
            second = f"SELECT *,{window} FROM ({first}) AS computed"
            statement = f"SELECT * FROM ({second}) AS ranked WHERE rank <= 2 ORDER BY id DESC NULLS LAST LIMIT 9"
            with test.subTest(format=extension):
                for result in test.all_surfaces(declaration, relation, statement,
                        file_binding=(path, "arrow-ipc" if extension == "arrow" else extension)):
                    test.assertTrue(result.schema.equals(wanted_schema, check_metadata=True),
                                    (result.schema, wanted_schema))
                    test.assertEqual(result.to_pylist(), wanted_rows)
