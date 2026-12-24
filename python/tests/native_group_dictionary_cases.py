"""Exercise mixed grouping through the same five public front doors."""

from pathlib import Path
import tempfile


def check_mixed_groups(test):
    import pyarrow.orc as orc
    import pyarrow.parquet as pq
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
        for suffix in ("parquet", "arrow", "orc", "vortex"):
            path = Path(root) / f"readings.{suffix}"
            if suffix == "parquet":
                pq.write_table(table, path, row_group_size=16384, use_dictionary=True)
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
