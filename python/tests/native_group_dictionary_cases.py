"""Exercise shared grouping and distinct aggregation through the same five public front doors."""

from pathlib import Path
import tempfile


def write_columnar_inputs(test, root, table, *, parquet_group_rows=16384):
    """Use different page and group boundaries for one logical table."""
    import pyarrow.orc as orc
    import pyarrow.parquet as pq

    pa, native = test.pa, test.native
    for suffix in ("parquet", "arrow", "orc", "vortex"):
        path = Path(root) / f"readings.{suffix}"
        if suffix == "parquet":
            pq.write_table(table, path, row_group_size=parquet_group_rows, use_dictionary=True)
        elif suffix == "orc":
            orc.write_table(table, path, stripe_size=65536)
        elif suffix == "arrow":
            with pa.OSFile(str(path), "wb") as output, pa.ipc.new_file(output, table.schema) as writer:
                writer.write_table(table, max_chunksize=4096)
        else:
            source = "memory://readings"
            test.session.plan(
                native.Relation.scan(source),
                sources=[(source, test.session.from_arrow(table))],
            ).write(path, "write_vortex")
        yield suffix, path


def check_small_groups(test):
    """The NULL key and an all-NULL group survive signed subtotal publication."""
    import shardloom as sl
    from shardloom import functions as f

    pa, native = test.pa, test.native
    groups, units, amounts = {}, [], []
    for i in range(65_573):
        group = None if i % 37 == 5 else (i * 11 + i // 8192) % 43 - 17
        value = None if group == 7 or i % 13 == 0 else (i * 19) % 347 - 89
        groups.setdefault(group, []).append(value)
        units.append(group)
        amounts.append(value)
    table = pa.table({"district": units, "amount": amounts})
    wanted = []
    for key in sorted(groups, key=lambda v: (v is not None, v)):
        live = [n for n in groups[key] if n is not None]
        wanted.append(dict(
            district=key, hits=len(groups[key]), present=len(live),
            total=float(sum(live)) if live else None,
            average=sum(live) / len(live) if live else None,
            lo=min(live, default=None), hi=max(live, default=None),
        ))
    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for suffix, path in write_columnar_inputs(test, root, table, parquet_group_rows=16_391):
            with test.subTest(layout=suffix):
                frame = ctx.read(path).group_by("district").agg(
                    f.count().alias("hits"), f.count("amount").alias("present"),
                    f.sum("amount").alias("total"), f.avg("amount").alias("average"),
                    f.min("amount").alias("lo"), f.max("amount").alias("hi"),
                ).sort("district", nulls="first")
                typed = native.Relation.scan(str(path)).aggregate(["district"], [
                    ("count", None, "hits"), ("count", "amount", "present"),
                    ("sum", "amount", "total"), ("avg", "amount", "average"),
                    ("min", "amount", "lo"), ("max", "amount", "hi"),
                ]).sort([("district", False, "first")])
                sql = ("SELECT district,COUNT(*) AS hits,COUNT(amount) AS present,"
                       "SUM(amount) AS total,AVG(amount) AS average,MIN(amount) AS lo,"
                       f"MAX(amount) AS hi FROM '{path}' GROUP BY district "
                       "ORDER BY district NULLS FIRST")
                tables = test.all_surfaces(frame, typed, sql)
                test.assertEqual(len(tables), 5)
                for result in tables:
                    test.assertEqual(result.to_pylist(), wanted)


def check_ordered_ranges(test):
    """A split key, a late local reversal and a returning key keep every contribution."""
    import shardloom as sl
    from collections import Counter

    pa, native = test.pa, test.native
    with tempfile.TemporaryDirectory() as root, sl.context(
        transport="native", memory_bytes=128 << 20, max_parallelism=2,
    ) as ctx:
        for reverse in (False, True):
            # Five per key splits the first 4096, 8192 and 16384 rows.
            keys = [i // 5 - 1803 for i in range(18030)]
            if reverse:
                keys.reverse()
                keys.extend([keys[0], keys[70], keys[-1], keys[0]])
            counts, totals = Counter(keys), Counter()
            units = [(i % 127) - 62 for i in range(len(keys))]
            for key, value in zip(keys, units):
                totals[key] += value
            wanted = [{"g": key, "hits": counts[key], "total": float(totals[key])}
                      for key in sorted(counts)]
            table = pa.table({"g": keys, "units": units})
            folder = Path(root) / str(reverse)
            folder.mkdir()
            for suffix, path in write_columnar_inputs(test, folder, table, parquet_group_rows=2053):
                with test.subTest(layout=suffix, returning=reverse):
                    frame = (ctx.read(path).group_by("g")
                             .agg(hits="COUNT(*)", total="SUM(units)").sort("g"))
                    relation = (native.Relation.scan(str(path)).aggregate(["g"], [
                        ("count", None, "hits"), ("sum", "units", "total"),
                    ]).sort([("g", False, None)]))
                    sql = (f"SELECT g, COUNT(*) AS hits, SUM(units) AS total "
                           f"FROM '{path}' GROUP BY g ORDER BY g")
                    for result in test.all_surfaces(frame, relation, sql):
                        test.assertEqual(result.to_pylist(), wanted)


def check_integer_distinct(test):
    import shardloom as sl
    from shardloom import functions as f

    # A compact first range, overlapping pages, and outliers on both sides.
    values = [None if i % 23 == 0 else (i * 73) % 8191 - 4095 for i in range(65559)]
    values[40960:40964] = [-(1 << 60), 1 << 60, -(1 << 60), 0]
    keep = [None if i % 31 == 0 else i % 3 == 0 for i in range(len(values))]
    wanted = [dict(unique_count=len({v for v in values if v is not None}),
                   accepted=len({v for v, k in zip(values, keep) if k and v is not None}))]
    native = test.native
    groups = [None if i % 19 == 0 else ((i // 4096) + i) % 13 for i in range(len(values))]
    grouped = {}
    for group, value, selected in zip(groups, values, keep):
        distinct, accepted = grouped.setdefault(group, (set(), set()))
        if value is not None:
            distinct.add(value)
            if selected:
                accepted.add(value)
    expected = [dict(g=g, unique_count=len(all_keys), accepted=len(accepted))
                for g, (all_keys, accepted) in grouped.items()]
    table = test.pa.table({"g": groups, "v": values, "keep": keep})
    with tempfile.TemporaryDirectory() as root, \
            sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        for suffix, path in write_columnar_inputs(test, root, table):
            with test.subTest(suffix=suffix):
                frame = ctx.read(path).agg(
                    f.count_distinct("v").alias("unique_count"),
                    f.count_distinct("v").filter(f.col("keep")).alias("accepted"),
                )
                typed = native.Relation.scan(str(path)).aggregate([], [
                    native.AggregateMeasure("count_distinct", "v", "unique_count"),
                    native.AggregateMeasure("count_distinct", "v", "accepted", filter_column="keep"),
                ])
                sql = ("SELECT COUNT(DISTINCT v) AS unique_count,"
                       f"COUNT(DISTINCT v) FILTER (WHERE keep) AS accepted FROM '{path}'")
                tables = test.all_surfaces(frame, typed, sql)
                test.assertEqual(len(tables), 5)
                for actual in tables:
                    test.assertEqual(actual.to_pylist(), wanted)
                by_group = ctx.read(path).group_by("g").agg(
                    f.count_distinct("v").alias("unique_count"),
                    f.count_distinct("v").filter(f.col("keep")).alias("accepted"),
                )
                measures = [
                    native.AggregateMeasure("count_distinct", "v", "unique_count"),
                    native.AggregateMeasure("count_distinct", "v", "accepted", filter_column="keep"),
                ]
                relation = native.Relation.scan(str(path)).aggregate(["g"], measures)
                statement = sql.replace("SELECT ", "SELECT g, ") + " GROUP BY g"
                for actual in test.all_surfaces(by_group, relation, statement):
                    test.assertEqual(actual.to_pylist(), expected)


def check_mixed_groups(test):
    import shardloom as sl
    from shardloom import functions as f

    pa, native = test.pa, test.native
    # Each row group changes its first dictionary code. Later groups introduce
    # new labels, different integer minima and a short final page.
    rows = []
    groups = {}
    for i in range(49173):
        page, offset = divmod(i, 16384)
        code = (offset * 23 + page * 17) % 127
        label = None if code == 5 else "" if code == 11 else f"zone/東京/{code + page:05}"
        number = None if offset % 97 == 0 else (offset // 127) % 13 - 9 + page
        value = None if i % 19 == 0 else i % 71 - 35
        rows.append((label, number, value))
        values = groups.setdefault((label, number), [])
        values.append(value)
    table = pa.table(dict(zip(("area", "band", "amount"), zip(*rows))))
    wanted = []
    for (area, band), values in sorted(
            groups.items(), key=lambda entry: tuple((v is not None, v) for v in entry[0])):
        present = [v for v in values if v is not None]
        wanted.append(dict(area=area, band=band, hits=len(values),
                           total=float(sum(present)) if present else None))
    with tempfile.TemporaryDirectory() as root, \
            sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
        for suffix, path in write_columnar_inputs(test, root, table):
            for keys in (["area", "band"], ["band", "area"]):
                with test.subTest(suffix=suffix, keys=keys):
                    order = ["area", "band"]
                    frame = ctx.read(path).group_by(*keys).agg(
                        f.count().alias("hits"), f.sum("amount").alias("total")
                    ).sort(*order, nulls="first")
                    measures = [native.AggregateMeasure("count", None, "hits"),
                                native.AggregateMeasure("sum", "amount", "total")]
                    typed = native.Relation.scan(str(path)).aggregate(keys, measures).sort(
                        [(key, False, "first") for key in order])
                    names = ",".join(keys)
                    sql = (f"SELECT {names},COUNT(*) AS hits,SUM(amount) AS total FROM '{path}' "
                           f"GROUP BY {names} ORDER BY area NULLS FIRST,band NULLS FIRST")
                    tables = test.all_surfaces(frame, typed, sql)
                    test.assertEqual(len(tables), 5)
                    for actual in tables:
                        test.assertEqual(actual.column_names, [*keys, "hits", "total"])
                        test.assertEqual(actual.to_pylist(), wanted)

                    # Bound the whole key, with nullable labels whose codes and
                    # integer ranges change between physical pages.
                    prefix = sql + " LIMIT 31 OFFSET 7"
                    for actual in test.all_surfaces(
                        frame.limit(31, offset=7), typed.limit(31, offset=7), prefix,
                    ):
                        test.assertEqual(actual.to_pylist(), wanted[7:38])
                    if keys[0] == "area":
                        counted = ctx.read(path).group_by(*keys).agg(
                            f.count().alias("hits")
                        ).sort(*order, nulls="first")
                        relation = native.Relation.scan(str(path)).aggregate(keys, measures[:1]).sort(
                            [(key, False, "first") for key in order])
                        counts = [{key: row[key] for key in (*keys, "hits")} for row in wanted[7:38]]
                        for actual in test.all_surfaces(
                            counted.limit(31, offset=7),
                            relation.limit(31, offset=7),
                            prefix.replace(",SUM(amount) AS total", ""),
                        ):
                            test.assertEqual(actual.to_pylist(), counts)
