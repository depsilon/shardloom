# SPDX-License-Identifier: Apache-2.0
"""A declaration may describe one field without projecting away the rest."""

from __future__ import annotations

import json
import os
from pathlib import Path
import tempfile
import unittest

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class NativeSourceSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _load_native()
        import pyarrow as pa
        import pyarrow.parquet as pq
        import shardloom as sl

        cls.pa, cls.sl = pa, sl
        directory = tempfile.TemporaryDirectory(prefix="sl-source-schema-")
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        cls.rows = [
            {"id": 1, "amount": 4, "hidden": "first"},
            {"id": 2, "amount": 7, "hidden": "東京"},
            {"id": 3, "amount": 10, "hidden": "O'Brien"},
        ]
        table = pa.Table.from_pylist(cls.rows)
        files = {ext: cls.root / f"data.{ext}" for ext in (
            "csv", "tsv", "json", "jsonl", "ndjson", "parquet", "arrow", "avro", "orc", "vortex",
        )}
        cls.files = tuple(files.values())
        cls.vortex = files["vortex"]
        for ext, sep in (("csv", ","), ("tsv", "\t")):
            records = [sep.join(cls.rows[0]), *(sep.join(map(str, row.values())) for row in cls.rows)]
            files[ext].write_text("\n".join(records) + "\n", encoding="utf-8")
        files["json"].write_text(json.dumps(cls.rows, ensure_ascii=False), encoding="utf-8")
        lines = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in cls.rows)
        for ext in ("jsonl", "ndjson"):
            files[ext].write_text(lines, encoding="utf-8")
        pq.write_table(table, files["parquet"], row_group_size=2)
        with pa.OSFile(str(files["arrow"]), "wb") as output, pa.ipc.new_file(output, table.schema) as writer:
            writer.write_table(table, max_chunksize=2)
        with cls.context("native") as ctx:
            ctx.read_parquet(files["parquet"]).fanout(
                {ext: files[ext] for ext in ("vortex", "avro", "orc")}, check=True,
            )

    @classmethod
    def context(cls, transport):
        binary = os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY") if transport == "subprocess" else None
        return cls.sl.context(transport=transport, binary=binary, memory_bytes=128 << 20, max_parallelism=2)

    def test_delimited_text_keys_and_decimal_tokens_keep_their_spelling(self):
        from decimal import Decimal

        from shardloom.errors import ShardLoomCommandError

        for ext, sep in (("csv", ","), ("tsv", "\t")):
            path = self.root / f"keys.{ext}"
            path.write_text(
                "id,code,amount\n1,0001,9007199254740993.01\n2,1,9007199254740993.02\n"
                "3,other,pending\n4,0001,NULL\n".replace(",", sep), encoding="utf-8",
            )
            sql_path = str(path).replace("'", "''")
            for transport in ("native", "subprocess"):
                with self.subTest(transport=transport, ext=ext), self.context(transport) as ctx:
                    frame = ctx.read(path, schema={"id": "int64"})
                    counts = frame.group_by("code").agg("COUNT(*) AS hits").sort("code")
                    self.assertEqual(counts.collect(check=True).to_rows(), (
                        {"code": "0001", "hits": 2}, {"code": "1", "hits": 1}, {"code": "other", "hits": 1},
                    ))
                    matched = ctx.sql(
                        f"SELECT id,code FROM '{sql_path}' WHERE "
                        "TRY_CAST(amount AS decimal(24,2)) = -(-9007199254740993.01)"
                    ).collect(check=True)
                    self.assertFalse(matched.fallback_attempted)
                    self.assertEqual(matched.to_rows(), ({"id": 1, "code": "0001"},))
                    amount = self.sl.col("amount").try_cast("decimal128(24,2)")
                    for predicate, ids in (
                        (amount == "9007199254740993.01", (1,)),
                        (amount == Decimal("9007199254740993.02"), (2,)),
                        (amount >= 10, (1, 2)),
                        (self.sl.col("code").cast("binary") == "0001", (1, 4)),
                    ):
                        with self.subTest(predicate=predicate.sql):
                            result = frame.filter(predicate).select("id").sort("id").collect(check=True)
                            self.assertFalse(result.fallback_attempted)
                            self.assertEqual(result.to_rows(), tuple({"id": i} for i in ids))
                    for predicate, reason in (
                        (amount >= 10.0, "explicit lossless cast"),
                        (amount == self.sl.col("code"), "explicit lossless cast"),
                        (amount == "1.000", "fractional digits"),
                    ):
                        with self.subTest(predicate=predicate.sql):
                            with self.assertRaisesRegex(ShardLoomCommandError, reason) as caught:
                                frame.filter(predicate).collect(check=True)
                            self.assertFalse(caught.exception.envelope.fallback.attempted)

    def test_replacement_preserves_unmentioned_columns_and_order(self):
        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                for path in self.files:
                    with self.subTest(transport=transport, source=path.suffix):
                        source = ctx.read(path, schema={"amount": "int64"})
                        original = source.collect(check=True).result_columns
                        self.assertCountEqual(original, ("id", "amount", "hidden"))
                        changed = source.with_column("amount", self.sl.col("amount") + 1)
                        result = changed.collect(check=True)
                        self.assertEqual(result.to_rows(), tuple(dict(r, amount=r["amount"] + 1) for r in self.rows))
                        self.assertEqual(result.result_columns, original)
                        self.assertFalse(result.fallback_attempted)
                        narrowed = source.select("amount").with_column("amount", self.sl.col("amount") + 1)
                        self.assertEqual(narrowed.collect(check=True).result_columns, ("amount",))

    def test_wildcard_edits_and_rewrites_observe_actual_input_slots(self):
        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                for path in self.files:
                    with self.subTest(transport=transport, source=path.suffix):
                        source = ctx.read(path, schema={"id": "int64", "amount": "int64"})
                        changed = (source.fillna({"amount": 0}).astype({"id": "int64"})
                                   .rename({"amount": "net"}).limit(2).drop("id"))
                        rows = [{"net": r["amount"], "hidden": r["hidden"]} for r in self.rows[:2]]
                        result = changed.collect(check=True)
                        self.assertEqual(result.result_columns, ("net", "hidden"))
                        self.assertEqual(list(result.to_rows()), rows)
                        self.assertEqual(changed.filter("net > 5").select("hidden").collect(check=True).to_rows(),
                                         ({"hidden": "東京"},))
                        target = self.root / f"{transport}-{path.suffix[1:]}.arrow"
                        changed.write_arrow_ipc(target, check=True)
                        with self.pa.ipc.open_file(target) as reader:
                            self.assertEqual(reader.read_all().to_pylist(), rows)
                        original = source.collect(check=True).result_columns
                        for frame in (source.fillna(method="ffill"), source.eval("amount = amount + 1")):
                            self.assertEqual(frame.collect(check=True).result_columns, original)

    def test_named_edits_bind_fields_absent_from_hints(self):
        from shardloom.errors import ShardLoomCommandError

        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                for path in self.files:
                    with self.subTest(transport=transport, source=path.suffix):
                        frame = ctx.read(path, schema={"id": "int64"})
                        kept = frame.dropna(subset=["amount"]).fillna({"amount": 0})
                        result = kept.astype({"amount": "int64"}).collect(check=True)
                        self.assertEqual(result.to_rows(), tuple(self.rows))
                        self.assertFalse(result.fallback_attempted)
                        self.assertEqual(frame.isna("hidden").collect(check=True).to_rows(),
                                         ({"hidden": False},) * len(self.rows))
                        self.assertEqual(frame.notna("amount").collect(check=True).to_rows(),
                                         ({"amount": True},) * len(self.rows))
                        with self.assertRaises(ShardLoomCommandError):
                            frame.fillna({"absent": 0}).limit(0).collect(check=True)
                        with self.assertRaisesRegex(ValueError, "unknown"):
                            frame.select("id").astype({"amount": "int64"})

    def test_dropna_axis_and_stage_guards_do_not_depend_on_source_format(self):
        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                for path in self.files:
                    with self.subTest(transport=transport, source=path.suffix):
                        frame = ctx.read(path, schema={"id": "int64"})
                        for result in (frame.dropna(subset=["id"], axis=1),
                                       frame.limit(2).dropna(subset=["id"])):
                            self.assertIsInstance(result, self.sl.UnsupportedWorkflowOperationReport)
                            self.assertFalse(result.runtime_execution)
                            self.assertFalse(result.fallback_attempted)

    def test_whole_row_null_work_uses_the_actual_fields_in_order(self):
        import pyarrow.parquet as parquet

        rows = [
            {"id": 1, "amount": 2, "other": 9},
            {"id": 2, "amount": None, "other": 8},
            {"id": 3, "amount": None, "other": None},
            {"id": None, "amount": None, "other": None},
        ]
        table = self.pa.Table.from_pylist(rows)
        path = self.root / "all-fields.parquet"
        native = self.root / "all-fields.vortex"
        parquet.write_table(table, path, row_group_size=2)
        with self.context("native") as ctx:
            ctx.read_parquet(path).write_vortex(native, check=True)
        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                for source in (path, native):
                    with self.subTest(transport=transport, source=source.suffix):
                        frame = ctx.read(source, schema={"id": "int64"})
                        self.assertEqual(frame.dropna().collect(check=True).to_rows(), tuple(rows[:1]))
                        self.assertEqual(frame.dropna(how="all").collect(check=True).to_rows(), tuple(rows[:3]))
                        self.assertEqual(frame.dropna(thresh=2).collect(check=True).to_rows(), tuple(rows[:2]))
                        self.assertEqual(frame.dropna(thresh=4).collect(check=True).to_rows(), ())
                        mask = frame.isna().collect(check=True)
                        self.assertEqual(mask.result_columns, ("id", "amount", "other"))
                        self.assertEqual(mask.to_rows(), tuple({k: v is None for k, v in r.items()} for r in rows))
                        filled = frame.fillna(-1).astype("float64")
                        expected = tuple({k: float(-1 if v is None else v) for k, v in r.items()} for r in rows)
                        self.assertEqual(filled.collect(check=True).to_rows(), expected)
                        narrowed = frame.select("id", "amount").dropna(thresh=1).collect(check=True)
                        self.assertEqual(narrowed.result_columns, ("id", "amount"))
                        self.assertEqual(len(narrowed.to_rows()), 3)
                        output = self.root / f"filled-{transport}-{source.suffix[1:]}.parquet"
                        filled.write_parquet(output, check=True)
                        self.assertEqual(parquet.read_table(output).to_pylist(), list(expected))
                        carried = frame.fillna(method="ffill", limit=1).collect(check=True)
                        self.assertEqual(carried.to_rows(), (rows[0], dict(rows[1], amount=2),
                                         dict(rows[2], other=8), dict(rows[3], id=3)))

    def test_wide_dropna_threshold_stays_linear_and_binds_every_name(self):
        import pyarrow.parquet as parquet
        from shardloom.errors import ShardLoomCommandError

        path = self.root / "many-fields.parquet"
        names = [f"x{i}" for i in range(32)]
        table = self.pa.table({name: [i, i if i < 15 else None, i if i < 16 else None]
                               for i, name in enumerate(names)})
        parquet.write_table(table, path)
        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                frame = ctx.read_parquet(path)
                self.assertIs(frame.dropna(thresh=0), frame)
                self.assertEqual(frame.dropna(subset=["x31"], thresh=0).collect(
                    check=True).to_rows(), tuple(table.to_pylist()))
                for threshold in (0, 2):
                    with self.subTest(transport=transport, threshold=threshold):
                        missing = frame.dropna(subset=["missing"], thresh=threshold)
                        with self.assertRaises(ShardLoomCommandError):
                            missing.collect(check=True)
                for subset in [None, names]:
                    kept = frame.dropna(subset=subset, thresh=16)
                    self.assertLess(len(kept.operations[-1].values[0]), 256)
                    self.assertEqual(kept.collect(check=True).to_rows(),
                                     (table.to_pylist()[0], table.to_pylist()[2]))
                for source, subset in [(frame.select(*names), None), (frame, names)]:
                    for how, expected in [("any", table.slice(0, 1)), ("all", table)]:
                        with self.subTest(transport=transport, explicit=subset is not None, how=how):
                            kept = source.dropna(subset=subset, how=how).collect(check=True)
                            self.assertEqual(kept.to_rows(), tuple(expected.to_pylist()))

    def test_wide_filters_share_the_same_source_and_memory_limit(self):
        import pyarrow.parquet as parquet

        for width in (128, 256):
            names = [f"x{i}" for i in range(width)]
            path = self.root / f"nullable-{width}.parquet"
            # Only the last field distinguishes the first two rows. The
            # middle row must survive OR even though its last value is null.
            parquet.write_table(self.pa.table({
                name: [i, None if i == width - 1 else i + 1, None]
                for i, name in enumerate(names)
            }), path)
            sql_path = path.as_posix().replace("'", "''")
            for transport in ("native", "subprocess"):
                with self.context(transport) as ctx:
                    source = ctx.read_parquet(path, schema={"x0": "int64"})
                    for how, op, rows in [("any", "AND", ({"x0": 0},)),
                                          ("all", "OR", ({"x0": 0}, {"x0": 1}))]:
                        clause = f" {op} ".join(f"{name} IS NOT NULL" for name in names)
                        requests = (
                            source.dropna(subset=names, how=how).select("x0"),
                            ctx.sql(f"SELECT x0 FROM '{sql_path}' WHERE {clause}"),
                        )
                        for surface, request in zip(("dataframe", "sql"), requests):
                            with self.subTest(width=width, transport=transport, op=op, surface=surface):
                                result = request.collect(check=True)
                                self.assertEqual(result.to_rows(), rows)
                                self.assertFalse(result.fallback_attempted)

    def test_melt_uses_every_remaining_value_field_from_the_preceding_stage(self):
        import pyarrow.parquet as parquet
        from shardloom.errors import ShardLoomCommandError

        path = self.root / "melt.parquet"
        parquet.write_table(self.pa.table({"id": [1, 2], "a": [5, 6], "b": [7, 8]}), path)
        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                for schema in (None, {"id": "int64", "a": "int64"}):
                    with self.subTest(transport=transport, schema=schema):
                        source = ctx.read_parquet(path, schema=schema)
                        frame = source.replace({"b": 7}, 9).rename({"a": "amount"})
                        expected = (
                            {"id": 1, "variable": "amount", "value": 5},
                            {"id": 1, "variable": "b", "value": 9},
                            {"id": 2, "variable": "amount", "value": 6},
                            {"id": 2, "variable": "b", "value": 8},
                        )
                        result = frame.melt(id_vars="id").collect(check=True)
                        self.assertEqual(result.to_rows(), expected)
                        indexed = frame.melt(id_vars="id", ignore_index=False).collect(check=True)
                        self.assertEqual(indexed.to_rows(), tuple(dict(row, index=row["id"] - 1)
                                                                 for row in expected))
                        explicit = frame.select("id", "amount").melt(id_vars="id").collect(check=True)
                        self.assertEqual(explicit.to_rows(), expected[::2])
                        with self.assertRaises(ShardLoomCommandError):
                            source.melt(id_vars="absent").limit(0).collect(check=True)

    def test_source_order_index_never_overwrites_a_column(self):
        import pyarrow.parquet as parquet
        from shardloom.errors import ShardLoomCommandError

        path = self.root / "index.parquet"
        parquet.write_table(self.pa.table({"index": [32, 17], "amount": [3, 4]}), path)
        for transport in ("native", "subprocess"):
            with self.subTest(transport=transport), self.context(transport) as ctx:
                frame = ctx.read_parquet(path, schema={"amount": "int64"})
                for operation in (frame.reset_index(), frame.melt(ignore_index=False)):
                    for result in (operation, operation.limit(0)):
                        with self.assertRaises(ShardLoomCommandError):
                            result.collect(check=True)
                selected = frame.select("index", "amount")
                reset = selected.reset_index().collect(check=True)
                self.assertEqual(reset.to_rows(), (
                    {"index": 32, "amount": 3, "__shardloom_row_number": 0},
                    {"index": 17, "amount": 4, "__shardloom_row_number": 1},
                ))
                reshaped = selected.melt(id_vars="index", ignore_index=False).collect(check=True)
                self.assertEqual(reshaped.to_rows(), (
                    {"__shardloom_row_number": 0, "index": 32, "variable": "amount", "value": 3},
                    {"__shardloom_row_number": 1, "index": 17, "variable": "amount", "value": 4},
                ))

    def test_partial_hints_never_become_implicit_duplicate_keys(self):
        import pyarrow.parquet as parquet

        rows = [{"id": 5, "tag": "a"}, {"id": 5, "tag": "b"}, {"id": 5, "tag": "a"}]
        path = self.root / "duplicates.parquet"
        parquet.write_table(self.pa.Table.from_pylist(rows), path, row_group_size=2)
        for transport in ("native", "subprocess"):
            with self.subTest(transport=transport), self.context(transport) as ctx:
                source = ctx.read_parquet(path, schema={"id": "int64"})
                self.assertEqual(source.drop_duplicates().collect(check=True).to_rows(), tuple(rows[:2]))
                self.assertEqual(source.duplicated().collect(check=True).to_rows(),
                                 ({"duplicated": False}, {"duplicated": False}, {"duplicated": True}))
                self.assertEqual(source.drop_duplicates("id").collect(check=True).to_rows(), tuple(rows[:1]))
                self.assertEqual(source.drop_duplicates("tag").collect(check=True).to_rows(), tuple(rows[:2]))
                self.assertEqual(source.duplicated("tag", keep=False).collect(check=True).to_rows(),
                                 ({"duplicated": True}, {"duplicated": False}, {"duplicated": True}))
                edited = source.rename({"id": "key"}).drop("key").drop_duplicates()
                self.assertEqual(edited.collect(check=True).to_rows(), ({"tag": "a"}, {"tag": "b"}))
                self.assertEqual(source.select("id").drop_duplicates().collect(check=True).to_rows(),
                                 ({"id": 5},))

    def test_rename_to_an_undeclared_existing_column_is_rejected(self):
        from shardloom.errors import ShardLoomCommandError

        for transport in ("native", "subprocess"):
            with self.context(transport) as ctx:
                source = ctx.read_vortex(self.vortex, schema={"id": "int64"})
                with self.assertRaises(ShardLoomCommandError):
                    source.rename({"id": "hidden"}).limit(0).collect(check=True)
