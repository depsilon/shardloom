"""Check executed join work independently of explain and optional instrumentation."""

from collections import Counter
from itertools import product
import json
from pathlib import Path
import tempfile


def _write(test, path, table):
    if path.suffix == ".parquet":
        import pyarrow.parquet as pq
        pq.write_table(table, path, row_group_size=1024)
    elif path.suffix == ".orc":
        import pyarrow.orc as orc
        orc.write_table(table, path)
    elif path.suffix == ".arrow":
        pa = test.pa
        with pa.OSFile(str(path), "wb") as output, pa.ipc.new_file(output, table.schema) as writer:
            writer.write_table(table, max_chunksize=1024)
    else:
        source = "memory://data"
        test.session.plan(
            test.native.Relation.scan(source),
            sources=[(source, test.session.from_arrow(table))],
        ).write(path, "write_vortex")


def _population(test, left, right, shape):
    # Keep a short final batch, null keys, repeated probes, missed keys,
    # nullable measures and unused columns of different validation classes.
    size = 8197
    keys = [None if i % 73 == 0 else i % 65 for i in range(size)]
    amounts = [None if i % 9 == 0 else i % 131 - 63 for i in range(size)]
    ids = [3, 7, 26, 61, 64] + ([7, 26] if shape == "duplicates" else [])
    facts = {
        "k": keys, "bucket": [i % 11 for i in range(size)], "amount": amounts,
        "label": [f"c{i % 13}" for i in range(size)],
        **{f"pad{j}": [i + j for i in range(size)] for j in range(9)},
    }
    dims = {"k": ids, "r_hidden": [7] * len(ids), "desc_": ["xxx"] * len(ids)}
    if shape in ("rich", "prepared"):
        facts["some_list"] = [[i % 4, 2] for i in range(size)]
        dims["extra_list"] = [["a"]] * len(ids)
    if shape == "prepared":
        # A prepared file can contain compressed leaves that the ordinary
        # write_vortex fixture never exercises. Keep both reader contracts.
        facts["label"] = [f"district/sector/{i:08d}" for i in range(size)]
        facts["fee"] = test.pa.array(amounts, type=test.pa.decimal128(18, 2))
        source = left.with_suffix(".arrow")
        _write(test, source, test.pa.table(facts))
        with test.fresh_cli() as cli:
            cli.vortex_prepare(source, left, input_format="arrow-ipc", check=True)
    else:
        _write(test, left, test.pa.table(facts))
    _write(test, right, test.pa.table(dims))

    frequency = Counter(ids)
    groups = {}
    for i, key in enumerate(keys):
        if frequency[key]:
            groups.setdefault(i % 11, []).extend([amounts[i]] * frequency[key])
    return [
        dict(bucket=bucket, hits=len(group), total=float(sum(x for x in group if x is not None)))
        for bucket, group in sorted(groups.items())
    ]


def _direct_work(test, get):
    report = json.loads(get("local_primitive_native_io_join_work_json"))
    test.assertEqual(report["schema_version"], "shardloom.native_join_work.v1")
    work = report["direct_aggregate"]
    test.assertEqual(work["strategy"], "exact_join_positions_in_original_update_order")
    return work


def _check_work(test, get, probe, build, shape, frame, hits):
    work = _direct_work(test, get)
    test.assertEqual(work["chains_considered"], 1)
    test.assertEqual(work["chains_declined_duplicates"], 0)
    test.assertEqual(work["chains_declined_representation"], 0)
    test.assertEqual(work["aggregate_rows"], hits)
    test.assertGreater(work["source_batches_direct"], 0)
    test.assertEqual(work["source_batches_declined"], 0)
    test.assertEqual(work["match_rows"], hits)
    if probe != "vortex":
        test.assertEqual(int(get("native_source_demand_projected_columns")), 4)
        return

    # A projection after the join retains validation of declared text and
    # nested inputs. An explicit output list never declared those inputs.
    fact = {"k", "bucket", "amount"}
    if frame:
        fact.add("label")
        if shape in ("rich", "prepared"):
            fact.add("some_list")
        # Exact decimal bounds discharge the prepared fee. Neither text nor
        # the nested payload inherits that proof.
    dimension = {"k"}
    requested = [fact]
    if build == "vortex":
        if frame:
            dimension.add("desc_")
            if shape in ("rich", "prepared"):
                dimension.add("extra_list")
        requested.append(dimension)
    else:
        test.assertEqual(int(get("native_source_demand_projected_columns")), 1)
    scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
    test.assertCountEqual([set(scan["output_columns"]) for scan in scans], requested)
    test.assertEqual(work["validated_cells"], hits * (len(fact) + len(dimension) - 2))


def _star_frame(ctx, path, order, mode):
    import shardloom as sl

    frame = ctx.read(path("f"))
    if mode == "projected":
        frame = frame.select("a", "b", "amount")
    if mode == "simple":
        frame = frame.filter(sl.col("gate") < 5)
    if mode == "computed":
        frame = frame.filter((sl.col("gate") % 3) == 1)
    first, second = order
    text = mode == "fact_text"
    carry = ["f.hidden_text AS category"] if text else []
    keep = ["f.category AS category"] if text else []
    groups_by = ["ga", "gb", "category"] if text else ["ga", "gb"]
    return (frame.join(ctx.read(path(first)), condition=f"f.{first}=d.id", how="inner")
             .select(f"f.{second} AS next_id", "f.amount AS amount", f"d.prefix AS g{first}", *carry)
             .join(ctx.read(path(second)), condition="f.next_id=d.id", how="inner")
             .select("f.amount AS amount", f"f.g{first} AS g{first}", f"d.prefix AS g{second}", *keep)
             .group_by(*groups_by).agg("COUNT(*) AS hits", "SUM(amount) AS total")
             .sort(*groups_by, nulls="last")), groups_by


def _star_result(test, ctx, path, order, mode, amounts, keys):
    frame, groups_by = _star_frame(ctx, path, order, mode)
    text = mode == "fact_text"
    groups = {}
    for i, amount in enumerate(amounts):
        a, b = i % 61, i % 43
        if a not in keys["a"] or b not in keys["b"]:
            continue
        if (mode == "simple" and i % 7 >= 5) or (mode == "computed" and i % 7 % 3 != 1):
            continue
        key = (f"a{a % 2}", f"b{b % 2}")
        if text:
            key += (f"word{i % 13}",)
        groups.setdefault(key, []).append(amount)
    expected = [dict(zip(groups_by, key), hits=len(group), total=float(sum(group)))
                for key, group in sorted(groups.items())]
    result = frame.collect(check=True)
    test.assertFalse(result.fallback_attempted)
    test.assertEqual(result.to_arrow().to_pylist(), expected)
    get = result.envelope.field
    work = _direct_work(test, get)
    test.assertEqual(work["chains_considered"], 1)
    test.assertGreater(work["source_batches_direct"], 0)
    test.assertEqual(work["source_batches_declined"], 0)
    test.assertEqual(work["aggregate_rows"], sum(map(len, groups.values())))
    # A computed predicate can fail before the first join. An unproved
    # fact payload can fail at that join, before the second filter. With
    # an explicit projection only checked build text crosses the barrier.
    held = path("f").suffix == ".vortex"
    hidden = held and mode != "projected"
    expected_filters = 0 if mode == "computed" else (1 if hidden else 2)
    test.assertEqual(work["probe_filters_pushed"], expected_filters)
    if text and not held:
        # Both dimension domains fit exact ordinal filters. Each survivor
        # should appear just once at each join, even through both aliases.
        test.assertEqual(work["match_rows"], 2 * work["aggregate_rows"])
    if held:
        contracts = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
        fact = {"a", "b", "amount"}
        if hidden:
            fact.add("hidden_text")
        if mode == "computed":
            fact.add("gate")
        test.assertCountEqual([set(c["output_columns"]) for c in contracts], [
            fact, {"id", "prefix", "hiddena"}, {"id", "prefix", "hiddenb"},
        ])
    else:
        test.assertEqual(int(get("native_source_demand_projected_columns")), 7 + (mode in ("simple", "computed", "fact_text")))


def _star_invalid_selected_text(test, ctx, path):
    from shardloom.errors import ShardLoomCommandError

    # Corrupt only the final surviving category in a fresh input. Metadata
    # must remain readable, and neither key filter may hide the bad value.
    marker = b"last-selected-star-category"
    target = path("bad_fact")
    table = test.pa.table({
        "a": [2] * 1025, "b": [3] * 1025, "amount": [7] * 1025,
        "hidden_text": ["ok"] * 1024 + [marker.decode()],
    })
    if target.suffix == ".parquet":
        import pyarrow.parquet as pq
        pq.write_table(table, target, row_group_size=1024, compression="NONE",
                       use_dictionary=False, write_statistics=False)
    else:
        _write(test, target, table)
    data = target.read_bytes()
    test.assertEqual(data.count(marker), 1)
    target.write_bytes(data.replace(marker, b"\xff" + marker[1:]))
    frame, _ = _star_frame(ctx, lambda name: target if name == "f" else path(name), "ab", "fact_text")
    with test.assertRaisesRegex(ShardLoomCommandError, "(?i)utf.?8") as failure:
        frame.collect(check=True)
    test.assertFalse(failure.exception.envelope.fallback.attempted)


def check_star(test):
    import shardloom as sl

    rows = range(4351)
    amounts = [i % 127 - 59 for i in rows]
    keys = {"a": [2, 7, 31, 59], "b": [0, 3, 8, 28, 36]}
    facts = test.pa.table({
        "a": [i % 61 for i in rows], "b": [i % 43 for i in rows],
        "amount": amounts, "gate": [i % 7 for i in rows],
        "hidden_text": [f"word{i % 13}" for i in rows],
        **{f"unused{j}": [i + 2 * j for i in rows] for j in range(12)},
    })
    for encoding in ("vortex", "parquet", "arrow"):
        with tempfile.TemporaryDirectory() as root, sl.context(
            transport="native", memory_bytes=128 << 20, max_parallelism=2,
        ) as ctx:
            def path(name):
                return Path(root) / f"{name}.{encoding}"

            _write(test, path("f"), facts)
            for name, ids in keys.items():
                _write(test, path(name), test.pa.table({
                    "id": ids, "prefix": [f"{name}{i % 2}" for i in ids],
                    "aux": [22] * len(ids), f"hidden{name}": ["ok"] * len(ids),
                }))
            for order in ("ab", "ba"):
                for mode in ("plain", "simple", "computed", "projected", "fact_text"):
                    with test.subTest(encoding=encoding, order=order, predicate=mode):
                        _star_result(test, ctx, path, order, mode, amounts, keys)
            if encoding != "vortex":
                with test.subTest(encoding=encoding, invalid="selected_text"):
                    _star_invalid_selected_text(test, ctx, path)


def _grouped_frame(probe, build):
    return (probe.join(build, on="k", how="inner")
            .select("bucket", "amount").group_by("bucket")
            .agg("COUNT(*) AS hits", "SUM(amount) AS total").sort("bucket", nulls="last"))


def check_wrapped_probe(test):
    import shardloom as sl

    for build, shape in product(("parquet", "arrow"), ("rich", "prepared")):
        with tempfile.TemporaryDirectory() as root, sl.context(
                transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            left, right = Path(root) / "f.vortex", Path(root) / f"d.{build}"
            expected = _population(test, left, right, shape)
            required = {"k", "bucket", "amount", "label", "some_list"}
            fact, dimension = ctx.read(left), ctx.read(right)
            renamed = fact.rename({"pad0": "renamed"})
            # All stages preserve the fixture's rows. The scanner still needs
            # the operands of expressions that can fail and unproved payloads.
            for stage, probe, operands in (
                ("rename", renamed, set()),
                ("limit", fact.limit(8197), set()),
                ("filter", fact.filter((sl.col("pad1") % 23) >= 0), {"pad1"}),
                ("computed", fact.with_columns({"calculated": sl.col("pad1") + sl.col("pad2")}),
                 {"pad1", "pad2"}),
                ("pipeline", renamed.filter(sl.col("pad1") >= 0).limit(8197), set()),
            ):
                with test.subTest(build=build, shape=shape, stage=stage):
                    result = _grouped_frame(probe, dimension).collect(check=True)
                    test.assertFalse(result.fallback_attempted)
                    test.assertEqual(result.to_arrow().to_pylist(), expected)
                    get = result.envelope.field
                    test.assertEqual(get("external_engine_invoked"), "false")
                    scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
                    test.assertEqual(len(scans), 1)
                    test.assertCountEqual(scans[0]["projected_columns"], required | operands)
                    test.assertEqual(int(get("native_source_demand_projected_columns")), 1)
                    work = _direct_work(test, get)
                    test.assertEqual(work["chains_declined_representation"], 0)
                    test.assertEqual(work["aggregate_rows"], sum(row["hits"] for row in expected))


def check_ordered_witnesses(test):
    """A later witness may match even when earlier ones for the key did not."""
    import pyarrow.orc as orc
    import shardloom as sl

    pa, relation, column = test.pa, test.native.Relation, test.native.Expression.column
    builds = [(3 * i, None if i == 41 or j == 1 else i + j) for i in range(320) for j in range(7)]
    builds.append((None, 999))
    probes = [(i, i, i // 3 + i % 7) for i in range(970)] + [(970, 3, None), (971, None, 0)]
    left_data = pa.table(dict(id=[p[0] for p in probes], k=[p[1] for p in probes],
                              amount=[p[2] for p in probes]))
    right_data = pa.table(dict(k=[b[0] for b in builds], threshold=[b[1] for b in builds]))
    ordered = {i for i, key, value in probes if key is not None and value is not None
               and any(k == key and n is not None and value < n for k, n in builds)}
    keys = {key for key, _ in builds if key is not None}
    present = {i for i, key, _ in probes if key in keys}
    conditions = (
        ("f.k=d.k", None, present, 320),
        ("f.k=d.k AND f.amount<d.threshold", column("left.amount") < column("right.threshold"), ordered, 319),
    )

    def check(get, expected_keys):
        work = json.loads(get("local_primitive_native_io_join_work_json"))["runtime_filter"]
        test.assertEqual(work["ordered_range_builds"], 1, work)
        test.assertEqual(work["build_keys"], expected_keys, work)

    with tempfile.TemporaryDirectory() as root, \
            sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        for suffix in ("parquet", "arrow", "orc", "vortex"):
            left, right = (Path(root) / f"{name}.{suffix}" for name in ("facts", "limits"))
            for path, table in ((left, left_data), (right, right_data)):
                if suffix == "orc":
                    orc.write_table(table, path, batch_size=512, stripe_size=8192)
                else:
                    _write(test, path, table)
            for condition, residual, matches, count in conditions:
                def verify(get, expected_keys=count):
                    check(get, expected_keys)

                for kind in ("semi", "anti"):
                    with test.subTest(suffix=suffix, kind=kind, condition=condition):
                        expected = [dict(left_id=i) for i, *_ in probes if (i in matches) == (kind == "semi")]
                        frame = (ctx.read(left).join(ctx.read(right), condition=condition, how=kind)
                                 .select("f.id AS left_id").sort("left_id", nulls="last"))
                        typed = (relation.scan(str(left)).join(
                            relation.scan(str(right)), [("k", "k")], [("left", "id", "left_id")],
                            kind=f"left_{kind}", condition=residual,
                        ).sort([("left_id", False, "last")]))
                        sql = (f"SELECT f.id AS left_id FROM '{left}' AS f LEFT {kind.upper()} JOIN '{right}' AS d "
                               f"ON {condition} ORDER BY left_id NULLS LAST")
                        for result in test.all_surfaces(frame, typed, sql, report_check=verify):
                            test.assertEqual(result.schema, pa.schema([("left_id", pa.int64())]))
                            test.assertEqual(result.to_pylist(), expected)


def check_join_key_ranges(test):
    """A six-row probe cannot hide a serial summary behind probe workers."""
    import pyarrow.orc as orc
    import shardloom as sl

    relation = test.native.Relation
    probes = [7, None, -1, 4096, 7, 0]
    keys = [None if i % 71 == 0 else (i + 1) // 2 for i in range(32_769)]
    keys[-4:] = [7, 4096, None, 0]
    frequencies = Counter(k for k in keys if k is not None)
    data = test.pa.table({"id": range(len(probes)), "k": probes})
    values = test.pa.table({"k": keys})

    def check(get):
        test.assertEqual(int(get("native_relational_operator_workers")), 2)

    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix in ("parquet", "vortex", "arrow", "orc"):
            left, right = (Path(root) / f"{n}.{suffix}" for n in ("probe", "build"))
            for path, table in ((left, data), (right, values)):
                if suffix == "orc":
                    orc.write_table(table, path, stripe_size=65536, batch_size=1024)
                else:
                    _write(test, path, table)
            for kind in ("semi", "anti"):
                with test.subTest(suffix=suffix, kind=kind):
                    expected = [{"id": i} for i, k in enumerate(probes)
                                if (k in frequencies) == (kind == "semi")]
                    frame = ctx.read(left).join(ctx.read(right), on="k", how=kind).select("id")
                    typed = relation.scan(str(left)).join(
                        relation.scan(str(right)), [("k", "k")],
                        [("left", "id", "id")], kind=f"left_{kind}",
                    )
                    sql = (f"SELECT p.id AS id FROM '{left}' p LEFT {kind.upper()} "
                           f"JOIN '{right}' b ON p.k=b.k")
                    for table in test.all_surfaces(frame, typed, sql, report_check=check):
                        test.assertEqual(table.to_pylist(), expected)
            with test.subTest(suffix=suffix, kind="count"):
                expected = [{"k": k, "n": n * max(1, frequencies[k])}
                            for k, n in Counter(probes).items()]
                frame = (ctx.read(left).join(ctx.read(right), condition="f.k=d.k", how="left")
                         .select("f.k AS k").group_by("k").agg("COUNT(*) AS n"))
                typed = relation.scan(str(left)).join(
                    relation.scan(str(right)), [("k", "k")],
                    [("left", "k", "k")], kind="left",
                ).aggregate(["k"], [("count", None, "n")])
                sql = (f"SELECT p.k AS k, COUNT(*) AS n FROM '{left}' p "
                       f"LEFT JOIN '{right}' b ON p.k=b.k GROUP BY p.k")
                for table in test.all_surfaces(frame, typed, sql, report_check=check):
                    test.assertEqual(table.to_pylist(), expected)


def check_retained_build(test):
    """Only the build is large enough to use more than one range."""
    import pyarrow.orc as orc
    import shardloom as sl

    keys = [4096, None, 7, 0, 4096, -1]
    total = 32_769
    data = test.pa.table({"id": range(len(keys)), "k": keys})
    tags = [(i + 1) // 2 for i in range(total)]
    values = test.pa.table({"k": tags, "n": range(total)})
    expected = []
    for row, key in enumerate(keys):
        hits = [i for i, tag in enumerate(tags) if tag == key]
        expected.extend({"id": row, "n": value} for value in hits or [None])

    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix in ("parquet", "vortex", "arrow", "orc"):
            with test.subTest(suffix=suffix):
                left, right = (Path(root) / f"{n}.{suffix}" for n in ("probe", "build"))
                for path, table in ((left, data), (right, values)):
                    if suffix == "orc":
                        orc.write_table(table, path, stripe_size=65536, batch_size=1024)
                    else:
                        _write(test, path, table)
                frame = ctx.read(left).join(ctx.read(right), on="k", how="left").select("id", "n")
                relation = test.native.Relation
                typed = relation.scan(str(left)).join(
                    relation.scan(str(right)), [("k", "k")],
                    [("left", "id", "id"), ("right", "n", "n")], kind="left",
                )
                sql = f"SELECT p.id AS id, b.n AS n FROM '{left}' p LEFT JOIN '{right}' b ON p.k=b.k"

                def check(get):
                    work = json.loads(get("local_primitive_native_io_join_work_json"))["runtime_filter"]
                    test.assertEqual(work["ordered_range_rows"], total)
                    test.assertEqual(int(get("native_relational_operator_workers")), 2)

                for table in test.all_surfaces(frame, typed, sql, report_check=check):
                    test.assertEqual(table.to_pylist(), expected)


def check_downstream_build(test):
    """The second dimension selects an attribute of the first dimension."""
    import shardloom as sl
    if __package__:
        from .native_group_dictionary_cases import write_columnar_inputs
    else:
        from native_group_dictionary_cases import write_columnar_inputs

    pa, relation = test.pa, test.native.Relation
    probes = pa.table({"pk": range(16), "src": range(100, 116)})
    builds = pa.table({"fk": range(16), "tag": range(200, 216)})
    limits = pa.table({"target": [205, None, 205], "ordinal": [2, 3, 1]})
    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        def inputs(name, table):
            directory = Path(root, name)
            directory.mkdir()
            return write_columnar_inputs(test, directory, table, parquet_group_rows=4)

        for (suffix, left), (_, right), (_, keys) in zip(
            inputs("a", probes), inputs("b", builds), inputs("c", limits), strict=True,
        ):
            with test.subTest(format=suffix):
                frame = (ctx.read(left).join(ctx.read(right), condition="f.pk=d.fk", how="inner")
                         .select("f.src AS src", "d.tag AS tag")
                         .join(ctx.read(keys), condition="f.tag=d.target", how="inner")
                         .select("f.src AS src", "d.ordinal AS ordinal").sort("ordinal", nulls="last"))
                first = relation.scan(str(left)).join(
                    relation.scan(str(right)), [("pk", "fk")],
                    [("left", "src", "src"), ("right", "tag", "tag")], kind="inner",
                )
                typed = first.join(
                    relation.scan(str(keys)), [("tag", "target")],
                    [("left", "src", "src"), ("right", "ordinal", "ordinal")], kind="inner",
                ).sort([("ordinal", False, "last")])
                sql = (f"SELECT a.src, c.ordinal FROM '{left}' AS a JOIN '{right}' AS b ON a.pk=b.fk "
                       f"JOIN '{keys}' AS c ON b.tag=c.target ORDER BY ordinal NULLS LAST")
                # A resident session can reuse an already opened row group.
                # Rejections and the rows handed to the builds stay invariant.
                checks = {} if suffix == "vortex" else {"native_input_join_build_rows_detached": "4"}
                if suffix == "parquet":
                    checks["native_input_parquet_row_groups_pruned"] = "6"
                for output in test.all_surfaces(frame, typed, sql, checks):
                    test.assertEqual(output.to_pylist(), [{"src": 105, "ordinal": i} for i in (1, 2)])


def check_join_domains(test):
    """Independent pair reference includes duplicate keys and nullable endpoints."""
    import shardloom as sl
    if __package__:
        from .native_group_dictionary_cases import write_columnar_inputs
        from .native_metadata_count_cases import region_decisions
    else:
        from native_group_dictionary_cases import write_columnar_inputs
        from native_metadata_count_cases import region_decisions

    pa, relation, expr = test.pa, test.native.Relation, test.native.Expression
    labels = ["north", "south", "east", None, "west", "west", "north", "south"]
    keys = [1, 1, 2, 1, 2, 2, 1, None]
    rows = list(enumerate(zip(keys, labels)))
    indexes = list(range(len(keys)))
    probes = pa.table({"pk": keys, "origin": labels, "src": indexes})
    builds = pa.table({"fk": keys, "target": labels, "dest": indexes})
    expected = [{"src": i, "dest": j} for i, (key, a) in rows for j, (other, b) in rows
                if key is not None and key == other and (a, b) in {("north", "south"), ("south", "north")}]
    restriction = ("(origin = 'north' AND target = 'south') OR "
                   "('south' = origin AND 'north' = target)")
    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        source, destination = Path(root, "probes"), Path(root, "builds")
        source.mkdir()
        destination.mkdir()
        for (suffix, left), (other, right) in zip(
            write_columnar_inputs(test, source, probes, parquet_group_rows=2),
            write_columnar_inputs(test, destination, builds, parquet_group_rows=2),
            strict=True,
        ):
            test.assertEqual(suffix, other)
            with test.subTest(format=suffix):
                order = ["src", "dest"]
                frame = (ctx.read(left).join(ctx.read(right), condition="f.pk=d.fk", how="inner")
                         .filter(restriction).select(*order).sort(*order, nulls="last"))
                a, b = expr.column("origin"), expr.column("target")
                n, s = expr.literal("north"), expr.literal("south")
                columns = [("left", "src", "src"), ("right", "dest", "dest"),
                           ("left", "origin", "origin"), ("right", "target", "target")]
                typed = (relation.scan(str(left)).join(relation.scan(str(right)), [("pk", "fk")],
                                                       columns, kind="inner")
                         .filter(((a == n) & (b == s)) | ((s == a) & (n == b)))
                         .project([(name, expr.column(name)) for name in order])
                         .sort([(name, False, "last") for name in order]))
                sql = (f"SELECT src, dest FROM '{left}' AS a, '{right}' AS b "
                       f"WHERE a.pk=b.fk AND ({restriction}) ORDER BY src, dest")
                checks = region_decisions(8, 4) if suffix == "parquet" else None
                for output in test.all_surfaces(frame, typed, sql, checks):
                    test.assertEqual(output.to_pylist(), expected)

                # Only the build has an equality in every alternative.
                # Keep the range paired with its own label after pruning.
                ranges = ("(src < 2 AND target = 'south') OR "
                          "(src >= 3 AND 'north' = target)")
                wanted = [{"src": i, "dest": j} for i, (key, _) in rows
                          for j, (other, label) in rows if key is not None and key == other
                          and ((i < 2 and label == "south") or (i >= 3 and label == "north"))]
                frame = (ctx.read(left).join(ctx.read(right), condition="f.pk=d.fk", how="inner")
                         .filter(ranges).select(*order).sort(*order, nulls="last"))
                src = expr.column("src")
                typed = (relation.scan(str(left)).join(relation.scan(str(right)), [("pk", "fk")],
                                                       columns, kind="inner")
                         .filter(((src < expr.literal(2)) & (b == s)) |
                                 ((src >= expr.literal(3)) & (n == b)))
                         .project([(name, expr.column(name)) for name in order])
                         .sort([(name, False, "last") for name in order]))
                sql = (f"SELECT src, dest FROM '{left}' AS a, '{right}' AS b "
                       f"WHERE a.pk=b.fk AND ({ranges}) ORDER BY src, dest")
                # Only the build has a scan predicate. Its four regions alone
                # receive exclusion decisions, two of which are admitted.
                checks = region_decisions(4, 2) if suffix == "parquet" else None
                for output in test.all_surfaces(frame, typed, sql, checks):
                    test.assertEqual(output.to_pylist(), wanted)

                # One mixed filter can prune both early probe regions.
                wanted = [{"src": i, "dest": j} for i, (key, _) in rows
                          for j, (other, _) in rows
                          if key is not None and key == other and key < i and i >= 4]
                frame = (ctx.read(left).join(ctx.read(right), condition="f.pk=d.fk", how="inner")
                         .filter("pk < src AND src >= 4")
                         .select(*order).sort(*order, nulls="last"))
                projection = [*columns[:2], ("left", "pk", "pk")]
                typed = (relation.scan(str(left)).join(relation.scan(str(right)), [("pk", "fk")],
                                                       projection, kind="inner")
                         .filter((expr.column("pk") < src) & (src >= expr.literal(4)))
                         .project([(name, expr.column(name)) for name in order])
                         .sort([(name, False, "last") for name in order]))
                sql = (f"SELECT src, dest FROM '{left}' AS a JOIN '{right}' AS b "
                       "ON a.pk=b.fk WHERE a.pk < a.src AND a.src >= 4 ORDER BY src, dest")
                for output in test.all_surfaces(frame, typed, sql, checks):
                    test.assertEqual(output.to_pylist(), wanted)


def check_residual_join(test):
    """An ON filter sees candidate rows before an outer join adds missing rows."""
    import shardloom as sl

    pa, relation, column = test.pa, test.native.Relation, test.native.Expression.column
    probes = [
        (10, 2, 7), (11, 1, 3), (12, 2, 9), (13, 8, 5), (14, None, 8),
        (15, 4, None), (16, 3, 1), (17, 2, 5),
    ]
    builds = [
        (20, 2, 8, False), (21, 1, 7, None), (22, 2, None, False),
        (23, 1, 4, False), (24, 2, 11, False), (25, 2, 12, True),
        (26, 4, 9, False), (27, None, 9, False), (28, 2, 6, False),
        (29, 3, 0, False), (30, 5, 7, False),
    ]
    left_schema = pa.schema([("id", pa.int64()), ("k", pa.int64()), ("amount", pa.int64()),
                             ("unused_left", pa.int64())])
    right_schema = pa.schema([("id", pa.int64()), ("k", pa.int64()), ("threshold", pa.int64()),
                              ("skip", pa.bool_()), ("unused_right", pa.int64())])
    left_data = pa.Table.from_pylist(
        [dict(id=i, k=k, amount=n, unused_left=-i) for i, k, n in probes], schema=left_schema,
    )
    right_data = pa.Table.from_pylist(
        [dict(id=i, k=k, threshold=n, skip=s, unused_right=-i) for i, k, n, s in builds],
        schema=right_schema,
    )
    matches = {i: [j for j, key, threshold, skip in builds
                   if k is not None and key == k and value is not None and threshold is not None
                   and value < threshold and skip is False]
               for i, k, value in probes}
    matched = {j for group in matches.values() for j in group}
    condition = "f.k=d.k AND f.amount<d.threshold AND NOT d.skip"
    residual = (column("left.amount") < column("right.threshold")) & ~column("right.skip")
    with tempfile.TemporaryDirectory() as root, \
            sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        for suffix in ("vortex", "parquet", "arrow"):
            left, right = (Path(root) / f"{side}.{suffix}" for side in ("fact", "dimension"))
            _write(test, left, left_data)
            _write(test, right, right_data)
            for kind in ("full", "semi", "anti"):
                with test.subTest(suffix=suffix, kind=kind):
                    columns = [("left", "id", "left_id")]
                    selectors, order = ["f.id AS left_id"], ["left_id"]
                    if kind == "full":
                        columns.append(("right", "id", "right_id"))
                        selectors.append("d.id AS right_id")
                        order.append("right_id")
                        expected = [dict(left_id=i, right_id=j) for i, group in matches.items()
                                    for j in group or [None]]
                        expected += [dict(left_id=None, right_id=j) for j, *_ in builds if j not in matched]
                    else:
                        expected = [dict(left_id=i) for i, group in matches.items() if bool(group) == (kind == "semi")]
                    typed_kind = {"semi": "left_semi", "anti": "left_anti"}.get(kind, kind)
                    frame = (ctx.read(left).join(ctx.read(right), condition=condition, how=kind)
                             .select(*selectors).sort(*order, nulls="last"))
                    typed = (relation.scan(str(left)).join(
                        relation.scan(str(right)), [("k", "k")], columns, kind=typed_kind, condition=residual,
                    ).sort([(name, False, "last") for name in order]))
                    sql_kind = typed_kind.replace("_", " ").upper()
                    sql = (f"SELECT {','.join(selectors)} FROM '{left}' AS f {sql_kind} JOIN '{right}' AS d "
                           f"ON {condition} ORDER BY " + ",".join(f"{name} NULLS LAST" for name in order))

                    def check(get):
                        expected_right = {"k", "threshold", "skip"}
                        if kind == "full":
                            expected_right.add("id")
                        if suffix == "vortex":
                            scans = json.loads(get("local_primitive_native_io_file_scans_json"))["contracts"]
                            test.assertCountEqual([set(s["projected_columns"]) for s in scans],
                                                  [{"id", "k", "amount"}, expected_right])
                        else:
                            test.assertEqual(int(get("native_source_demand_projected_columns")), 3 + len(expected_right))

                    for result in test.all_surfaces(frame, typed, sql, report_check=check):
                        test.assertEqual(result.schema, pa.schema([(name, pa.int64()) for name in order]))
                        test.assertEqual(result.to_pylist(), expected)


def check_membership_groups(test):
    """A build duplicate is a second witness, never a second contribution."""
    import shardloom as sl
    relation = test.native.Relation
    # Cross the shared scan threshold and leave a short final batch.
    keys = [None, 1, 2, 3, 4, 5, 7] * 2341
    buckets = [i % 5 for i in range(len(keys))]
    amounts = [None if i % 13 == 0 else i % 31 - 7 for i in range(len(keys))]
    witnesses = [1, 3, None, 3, 5]
    live = {key for key in witnesses if key is not None}
    for probe, build in (("vortex", "vortex"), ("parquet", "parquet"),
                         ("arrow", "arrow"), ("vortex", "parquet")):
        with test.subTest(probe=probe, build=build), tempfile.TemporaryDirectory() as root, \
                sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            left, right = Path(root) / f"f.{probe}", Path(root) / f"d.{build}"
            _write(test, left, test.pa.table({"k": keys, "bucket": buckets, "amount": amounts}))
            _write(test, right, test.pa.table({"k": witnesses}))
            for kind in ("semi", "anti"):
                with test.subTest(kind=kind):
                    groups = {}
                    for key, bucket, amount in zip(keys, buckets, amounts):
                        if (key in live) == (kind == "semi"):
                            groups.setdefault(bucket, []).append(amount)
                    expected = [
                        dict(bucket=bucket, hits=len(group), total=float(sum(x for x in group if x is not None)))
                        for bucket, group in sorted(groups.items())
                    ]
                    hits = sum(row["hits"] for row in expected)
                    frame = (ctx.read(left).join(ctx.read(right), on="k", how=kind)
                             .select("bucket", "amount").group_by("bucket")
                             .agg("COUNT(*) AS hits", "SUM(amount) AS total").sort("bucket", nulls="last"))
                    typed = (relation.scan(str(left)).join(
                        relation.scan(str(right)), [("k", "k")],
                        [("left", "bucket", "bucket"), ("left", "amount", "amount")], kind=f"left_{kind}",
                    ).aggregate(["bucket"], [("count", None, "hits"), ("sum", "amount", "total")])
                        .sort([("bucket", False, "last")]))
                    sql = (f"SELECT f.bucket AS bucket, COUNT(*) AS hits, SUM(f.amount) AS total "
                           f"FROM '{left}' AS f LEFT {kind.upper()} JOIN '{right}' AS d ON f.k=d.k "
                           "GROUP BY f.bucket ORDER BY bucket NULLS LAST")

                    def check(get):
                        work = _direct_work(test, get)
                        test.assertEqual(work["chains_considered"], 1)
                        test.assertEqual(work["chains_declined_duplicates"], 0)
                        test.assertGreater(work["source_batches_direct"], 0)
                        test.assertEqual(work["source_batches_declined"], 0)
                        test.assertEqual(work["aggregate_rows"], hits)
                        test.assertEqual(work["match_rows"], hits)
                        test.assertEqual(int(get("native_relational_operator_workers")), 2)
                        if kind == "anti":
                            test.assertEqual(work["probe_filters_pushed"], 0)

                    tables = test.all_surfaces(frame, typed, sql, report_check=check)
                    test.assertEqual(len(tables), 5)
                    for table in tables:
                        test.assertEqual(table.to_pylist(), expected)


def check_outer_groups(test):
    """Probe hits and preserved build rows reach one state in SQL, frame and typed plans."""
    import shardloom as sl
    relation = test.native.Relation
    # Cross the shared scan threshold and leave a short final batch.
    keys = [None, 1, 2, 3, 4, 5, 7] * 2341
    buckets = [None if i % 11 == 0 else i % 5 for i in range(len(keys))]
    amounts = [None if i % 13 == 0 else i % 31 - 7 for i in range(len(keys))]
    # A stored NULL and an unmatched build position share one group.
    # A matched empty string must stay separate on either side of that group.
    regions = [(1, "east"), (2, None), (None, "unknown"), (4, ""),
               (5, "east"), (7, "west"), (21, "south")]
    for probe, build in (("vortex", "vortex"), ("parquet", "parquet"),
                         ("arrow", "arrow"), ("vortex", "parquet")):
        with test.subTest(probe=probe, build=build), tempfile.TemporaryDirectory() as root, \
                sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            left, right = Path(root) / f"f.{probe}", Path(root) / f"d.{build}"
            _write(test, left, test.pa.table({"k": keys, "bucket": buckets, "amount": amounts}))
            _write(test, right, test.pa.table({"k": [k for k, _ in regions], "region": [r for _, r in regions]}))
            for kind in ("left", "right", "full"):
                with test.subTest(kind=kind):
                    seen, groups = set(), {}
                    direct = 0
                    for key, bucket, amount in zip(keys, buckets, amounts):
                        for build_key, region in regions:
                            if key is not None and key == build_key:
                                seen.add(key)
                                break
                        else:
                            if kind == "right":
                                continue
                            region = None
                        groups.setdefault((bucket, region), []).append(amount)
                        direct += 1
                    if kind != "left":
                        for key, region in regions:
                            if key not in seen:
                                groups.setdefault((None, region), []).append(None)
                    expected = []
                    for bucket, region in sorted(groups, key=lambda pair: tuple((v is None, v) for v in pair)):
                        rows = groups[bucket, region]
                        values = [x for x in rows if x is not None]
                        expected.append(dict(bucket=bucket, region=region, hits=len(rows), present=len(values),
                                             labeled=len(rows) if region is not None else 0,
                                             total=float(sum(values)) if values else None))
                    frame = (ctx.read(left).join(ctx.read(right), on="k", how=kind)
                             .select("bucket", "region", "amount").group_by("bucket", "region")
                             .agg("COUNT(*) AS hits", "COUNT(amount) AS present",
                                  "COUNT(region) AS labeled", "SUM(amount) AS total")
                             .sort("bucket", "region", nulls="last"))
                    typed = (relation.scan(str(left)).join(
                        relation.scan(str(right)), [("k", "k")],
                        [("left", "bucket", "bucket"), ("right", "region", "region"),
                         ("left", "amount", "amount")], kind=kind,
                    ).aggregate(["bucket", "region"], [("count", None, "hits"), ("count", "amount", "present"),
                                                       ("count", "region", "labeled"), ("sum", "amount", "total")])
                        .sort([("bucket", False, "last"), ("region", False, "last")]))
                    sql = (f"SELECT f.bucket AS bucket, d.region AS region, COUNT(*) AS hits, "
                           f"COUNT(f.amount) AS present, COUNT(d.region) AS labeled, SUM(f.amount) AS total "
                           f"FROM '{left}' AS f {kind.upper()} JOIN '{right}' AS d ON f.k=d.k "
                           "GROUP BY f.bucket,d.region ORDER BY bucket NULLS LAST, region NULLS LAST")

                    def check(get):
                        work = _direct_work(test, get)
                        test.assertEqual(work["chains_considered"], 1)
                        test.assertEqual(work["chains_declined_duplicates"], 0)
                        test.assertEqual(work["chains_declined_representation"], 0)
                        test.assertEqual(work["source_batches_declined"], 0)
                        test.assertEqual(work["aggregate_rows"], direct)
                        test.assertEqual(work["match_rows"], direct)
                        test.assertEqual(int(get("native_relational_operator_workers")), 2)
                        if kind != "right":
                            test.assertEqual(work["probe_filters_pushed"], 0)

                    tables = test.all_surfaces(frame, typed, sql, report_check=check)
                    test.assertEqual(len(tables), 5)
                    for table in tables:
                        test.assertEqual(table.to_pylist(), expected)


def check_adjacent_payloads(test):
    from decimal import Decimal

    import shardloom as sl

    pa = test.pa
    relation = test.native.Relation
    for suffix in ("parquet", "vortex", "arrow", "orc"):
        with test.subTest(suffix=suffix), tempfile.TemporaryDirectory() as root, \
                sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            events, shops, regions = [Path(root) / f"{name}.{suffix}" for name in ("e", "s", "r")]
            price = [Decimal("4.20"), None, Decimal("-3.01"), Decimal("0.02"), Decimal("2.80")]
            _write(test, events, pa.table({"shop": [0, 1, 2, 1, 3], "segment": ["a", "b", "a", "b", None],
                                           "price": pa.array(price, type=pa.decimal128(12, 2))}))
            _write(test, shops, pa.table({"id": [2, 0, 1, 3], "zone": [22, 20, 21, 23]}))
            for codes, expected in [
                ([23, 21, 20, 22], [("a", 2, "1.19"), ("b", 2, "0.02"), (None, 1, "2.80")]),
                ([23, 21, 20, 20], [("a", 2, "8.40"), ("b", 2, "0.02"), (None, 1, "2.80")]),
            ]:
                # Keep both source generations separate even if a session retains a handle.
                region = regions.with_stem(f"r{codes[-1]}")
                _write(test, region, pa.table({"code": codes}))
                frame = (ctx.read(events).join(ctx.read(shops), condition="f.shop=d.id", how="inner")
                         .select("f.segment AS segment", "f.price AS price", "d.zone AS zone")
                         .join(ctx.read(region), condition="f.zone=d.code", how="inner")
                         .select("f.segment AS segment", "f.price AS price")
                         .group_by("segment").agg("COUNT(*) AS hits", "SUM(price) AS total")
                         .sort("segment", nulls="last"))
                values = [("left", name, name) for name in ("segment", "price")]
                typed = (relation.scan(str(events)).join(
                    relation.scan(str(shops)), [("shop", "id")],
                    values + [("right", "zone", "zone")], kind="inner",
                ).join(relation.scan(str(region)), [("zone", "code")], values, kind="inner")
                    .aggregate(["segment"], [("count", None, "hits"), ("sum", "price", "total")])
                    .sort([("segment", False, "last")]))
                sql = (f"SELECT e.segment AS segment, COUNT(*) AS hits, SUM(e.price) AS total "
                       f"FROM '{events}' AS e JOIN '{shops}' AS s ON e.shop=s.id "
                       f"JOIN '{region}' AS r ON s.zone=r.code "
                       "GROUP BY e.segment ORDER BY segment NULLS LAST")
                wanted = [dict(segment=key, hits=n, total=Decimal(total)) for key, n, total in expected]
                for table in test.all_surfaces(frame, typed, sql):
                    test.assertEqual(table.to_pylist(), wanted)


def check_surfaces(test):
    import shardloom as sl
    relation = test.native.Relation
    for probe, build in (("vortex", "vortex"), ("parquet", "parquet"), ("arrow", "arrow"),
                         ("vortex", "parquet"), ("vortex", "arrow")):
        shapes = ("basic", "rich", "duplicates")
        if probe == "vortex":
            shapes += ("prepared",)
        for shape in shapes:
            with test.subTest(probe=probe, build=build, shape=shape), tempfile.TemporaryDirectory() as root, \
                    sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                left = Path(root) / f"f.{probe}"
                right = Path(root) / f"d.{build}"
                expected = _population(test, left, right, shape)
                hits = sum(row["hits"] for row in expected)
                frame = _grouped_frame(ctx.read(left), ctx.read(right))
                typed = (relation.scan(str(left)).join(
                    relation.scan(str(right)), [("k", "k")],
                    [("left", "bucket", "bucket"), ("left", "amount", "amount")], kind="inner",
                ).aggregate(["bucket"], [("count", None, "hits"), ("sum", "amount", "total")])
                    .sort([("bucket", False, "last")]))
                sql = (f"SELECT f.bucket AS bucket, COUNT(*) AS hits, SUM(f.amount) AS total "
                       f"FROM '{left}' AS f JOIN '{right}' AS d ON f.k=d.k "
                       "GROUP BY f.bucket ORDER BY bucket NULLS LAST")
                reports = []

                def check(get):
                    _check_work(test, get, probe, build, shape, not reports, hits)
                    reports.append(True)

                tables = test.all_surfaces(frame, typed, sql, report_check=check)
                test.assertEqual(len(reports), 5)
                for table in tables:
                    test.assertEqual(table.to_pylist(), expected)
