# SPDX-License-Identifier: Apache-2.0
"""Arrow IPC re-entry uses the same native ownership boundary as a caller table."""

from __future__ import annotations

import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_binding import _load_native, _unavailable
else:
    from test_native_binding import _load_native, _unavailable


class NativeArrowIpcInputTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _load_native()
        import shardloom as sl
        try:
            import pyarrow as pa
        except ImportError:
            _unavailable("optional PyArrow dependency is not installed")
        cls.sl, cls.pa = sl, pa

    def context(self, memory_bytes=64 << 20):
        ctx = self.sl.context(transport="native", memory_bytes=memory_bytes, max_parallelism=2)
        self.addCleanup(ctx.close)
        return ctx

    def encode(self, table, kind, batch_size=2):
        sink = self.pa.BufferOutputStream()
        create = self.pa.ipc.new_file if kind == "file" else self.pa.ipc.new_stream
        with create(sink, table.schema) as writer:
            for batch in table.to_batches(max_chunksize=batch_size):
                writer.write_batch(batch)
        return sink.getvalue().to_pybytes()

    def test_ipc_file_and_stream_keep_types_empty_schema_and_owned_batches(self):
        pa, ctx = self.pa, self.context()
        table = pa.table({
            "key": pa.array([2**63 + 1, 0, None, 7, 2**64 - 1], type=pa.uint64()),
            "label": pa.array(["東京", "a", "", None, "λ\0x"]),
            "items": pa.array([[1, None], None, [], [-2], [0, 7]], type=pa.list_(pa.int32())),
        })
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "snapshot.ipc"
            for part in (table, table.slice(0, 0)):
                expected = ctx.from_arrow_table(part).collect(check=True)
                for kind in ("file", "stream"):
                    payload = self.encode(part, kind)
                    path.write_bytes(payload)
                    mutable = bytearray(payload)
                    handle = io.BytesIO(payload)
                    with (
                        self.subTest(kind=kind, rows=len(part)),
                        patch("shardloom._arrow_ipc.read_rows", side_effect=AssertionError("Python rows")),
                        patch("shardloom._memory_sources._memory_rows_source", side_effect=AssertionError("row input")),
                        patch.object(self.sl.LazyFrame, "__post_init__", autospec=True,
                                     side_effect=self.sl.LazyFrame.__post_init__) as admitted,
                        patch("shardloom.client.subprocess.run", side_effect=AssertionError("subprocess")),
                        patch("shardloom.client.subprocess.Popen", side_effect=AssertionError("subprocess")),
                    ):
                        frames = [ctx.from_arrow_ipc(path, check=True),
                                  self.sl.from_arrow_ipc(memoryview(mutable), client=ctx.client,
                                                         resources=ctx.resources, check=True),
                                  ctx.from_arrow_ipc(handle, check=True)]
                        # Each IPC input should build only the frame returned
                        # to the caller, including for a typed empty payload.
                        self.assertEqual(admitted.call_count, len(frames))
                        for call, frame in zip(admitted.call_args_list, frames):
                            self.assertIs(call.args[0], frame)
                        path.unlink()
                        mutable[:] = bytes(len(mutable))
                        self.assertFalse(handle.closed)
                        handle.close()
                        for frame in frames:
                            self.assertIsNotNone(frame.source.native_input)
                            for _ in range(2):
                                result = frame.collect(check=True)
                                self.assertEqual(result.result_schema, expected.result_schema)
                                self.assertEqual(result.to_arrow().to_pylist(), part.to_pylist())
                                self.assertEqual(result.envelope.field("python_execution_transport"), "native")
                                self.assertIsNone(result.envelope.field("result_values_json"))

    def test_native_ipc_above_process_row_limit_flows_through_sql_to_reopened_vortex(self):
        pa = self.pa
        size = 65_537
        table = pa.table({"key": pa.array(range(size), type=pa.int32())})
        payload = self.encode(table, "file", batch_size=8192)
        with tempfile.TemporaryDirectory(prefix="shardloom-ipc-vortex-") as root:
            target = Path(root) / "selected.vortex"
            with self.sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
                with patch("shardloom._arrow_ipc.read_rows", side_effect=AssertionError("input rows")):
                    frame = ctx.from_arrow_ipc(payload, check=True)
                    query = ctx.sql(
                        "SELECT key FROM events WHERE key >= 65529 ORDER BY key DESC",
                        relations={"events": frame},
                    )
                    query.write_vortex(target, check=True)
                self.assertTrue(target.is_file())
            with self.sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as fresh:
                result = fresh.read_vortex(target).collect(check=True)
                self.assertEqual(result.result_schema[0][1].name, "int32")
                self.assertEqual(result.to_rows(), tuple({"key": i} for i in range(size - 1, 65528, -1)))
                self.assertFalse(result.envelope.fallback.attempted)

    def test_ipc_default_preserves_width_and_explicit_retyping_is_checked(self):
        pa, ctx = self.pa, self.context()
        table = pa.table({"key": pa.array([1, None, 320], type=pa.int32()), "name": ["a", "b", "c"]})
        for kind in ("file", "stream"):
            payload = self.encode(table, kind)
            frame = ctx.from_arrow_ipc(payload, check=True)
            self.assertEqual(frame.source.schema, (("key", "int32"), ("name", "utf8")))
            self.assertEqual(frame.filter("key > 1").collect(check=True).to_rows(), ({"key": 320, "name": "c"},))
            with patch("shardloom._memory_sources._memory_rows_source", side_effect=AssertionError("row input")):
                matching = ctx.from_arrow_ipc(payload, schema={"key": "int32", "name": "utf8"}, check=True)
                self.assertEqual(matching.collect(check=True).to_arrow().to_pylist(), table.to_pylist())
            changed = ctx.from_arrow_ipc(payload, schema={"name": "utf8", "key": "int64"}, check=True)
            self.assertEqual(changed.source.schema, (("name", "utf8"), ("key", "int64")))
            self.assertEqual(changed.collect(check=True).to_arrow().to_pylist(), table.to_pylist())
            with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
                ctx.from_arrow_ipc(payload, schema={"key": "int8", "name": "utf8"}, check=True)
            with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
                ctx.from_arrow_ipc(payload, schema={"key": "int32"}, check=True)

    def test_ipc_converts_only_retyped_columns_and_preserves_nonnullable_declarations(self):
        from shardloom._batches import BatchInput

        pa, ctx = self.pa, self.context()
        schema = {"name": {"type": "utf8", "nullable": False}, "id": "int64"}
        raw = pa.table({"id": pa.array([3, 5, 7], type=pa.int16()), "name": ["one", "two", "three"]})
        converted = []
        original = BatchInput.encode

        def observe(boundary, batch):
            converted.extend(tuple(row) for row in batch)
            return original(boundary, batch)

        with patch.object(BatchInput, "encode", observe):
            result = ctx.from_arrow_ipc(self.encode(raw, "file"), schema=schema, check=True).collect(check=True)
        self.assertEqual(result.to_arrow().to_pylist(), raw.to_pylist())
        self.assertEqual([name for name, _ in result.result_schema], ["name", "id"])
        self.assertFalse(result.result_schema[0][1].nullable)
        self.assertEqual(converted, [("id",)] * 3)

        invalid = pa.table({"name": ["one", "two", None], "id": [1, 2, 3]})
        with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
            ctx.from_arrow_ipc(self.encode(invalid, "stream"), schema=schema, check=True)

    def temporal_inputs(self):
        for transport in ("native", "subprocess"):
            with self.sl.context(transport=transport, memory_bytes=64 << 20, max_parallelism=1,
                                 binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")) as ctx:
                for kind in ("file", "stream"):
                    yield transport, kind, lambda table, schema, kind=kind, ctx=ctx: ctx.from_arrow_ipc(
                        self.encode(table, kind), schema=schema, check=True)
                if transport == "subprocess":
                    yield transport, "table", lambda table, schema, ctx=ctx: ctx.from_arrow_table(
                        table, schema=schema, check=True)

    def test_temporal_retyping_preserves_exact_ticks_and_rejects_changed_values(self):
        pa = self.pa
        for transport, kind, load in self.temporal_inputs():
            invalid = (
                (pa.time64("ns"), 1234, "time(us)"),
                (pa.timestamp("ns"), 1234, "timestamp_micros"),
                (pa.duration("ns"), -1, "duration(us)"),
                (pa.timestamp("s"), (1 << 63) - 1, "timestamp(ns)"),
                (pa.date64(), 1234, "date32"),
                (pa.time32("s"), 90_000, "time(ms)"),
                (pa.timestamp("us", tz="UTC"), -2, "timestamp_micros"),
                (pa.timestamp("ns"), -1, "duration(ns)"),
            )
            for source, tick, target in invalid:
                with self.subTest(transport=transport, kind=kind, source=source, target=target):
                    data = pa.table({"t": pa.array([None, 0, tick], type=source)})
                    with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
                        load(data, {"t": target})

            with self.subTest(transport=transport, kind=kind, exact=True):
                data = pa.table({
                    "t": pa.array([-2, None, 3], type=pa.timestamp("us", tz="UTC")),
                    "when": pa.array([2000, 0, None], type=pa.time64("ns")),
                    "d": pa.array([-1000, None, 7000], type=pa.duration("ns")),
                    "day": pa.array([0, -86_400_000, None], type=pa.date64()),
                })
                schema = {"day": "date32", "d": "duration(us)", "t": "timestamp(ns,UTC)", "when": "time(us)"}
                actual = load(data, schema).collect(check=True).to_arrow()
                expected = pa.table({
                    "day": pa.array([0, -1, None], type=pa.date32()),
                    "d": pa.array([-1, None, 7], type=pa.duration("us")),
                    "t": pa.array([-2000, None, 3000], type=pa.timestamp("ns", tz="UTC")),
                    "when": pa.array([2, 0, None], type=pa.time64("us")),
                })
                self.assertTrue(actual.equals(expected), actual)

    def test_nested_temporal_retyping_preserves_source_units(self):
        pa = self.pa
        source = pa.struct([("items", pa.list_(pa.duration("ns")))])
        target = {"x": {"type": "struct", "fields": {"items": {"type": "list", "item": "duration(us)"}}}}
        for transport, kind, load in self.temporal_inputs():
            with self.subTest(transport=transport, kind=kind):
                invalid = pa.table({"x": pa.array([{"items": [0, -1]}], type=source)})
                with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
                    load(invalid, target)
                valid = pa.table({"x": pa.array([None, {"items": [None, -2000]}, {"items": []}], type=source)})
                result = load(valid, target).collect(check=True).to_arrow()
                ticks = result.column("x").combine_chunks().field("items").values.view(pa.int64())
                self.assertEqual(ticks.to_pylist(), [None, -2])
                inferred = pa.table({"x": [{"items": [None]}, {"items": []}]})
                actual = load(inferred, target).collect(check=True).to_arrow()
                self.assertEqual(actual.to_pylist(), inferred.to_pylist())

    def test_temporal_dictionary_and_typed_null_columns_allow_exact_sibling_conversions(self):
        pa = self.pa
        # A nested null has no child buffers. Dictionary indices carry no time unit.
        data = pa.table({
            "empty": pa.nulls(3),
            "key": pa.array([b"abc", None, b"xyz"], type=pa.binary(3)),
            "t": pa.array([-2000, None, 1000], type=pa.timestamp("ns")).dictionary_encode(),
        })
        target = {"t": "timestamp_micros", "empty": {"type": "list", "item": "time(ns)"}, "key": "binary"}
        for transport, kind, load in self.temporal_inputs():
            with self.subTest(transport=transport, kind=kind):
                actual = load(data, target).collect(check=True).to_arrow()
                self.assertEqual(actual.column("t").combine_chunks().view(pa.int64()).to_pylist(), [-2, None, 1])
                self.assertEqual(actual.column("empty").null_count, 3)
                self.assertEqual(actual.column("key").to_pylist(), [b"abc", None, b"xyz"])

    def test_ipc_rejects_before_open_and_never_retries_corrupt_stream_as_a_file(self):
        pa, ctx = self.pa, self.context()
        data = self.encode(pa.table({"key": [1, 2, 3, 4]}), "stream")
        with patch.object(pa.ipc, "open_stream", side_effect=AssertionError("opened")) as opened:
            with self.assertRaises(self.sl.ShardLoomResourceConfigurationError):
                self.sl.from_arrow_ipc(data, memory_bytes=0)
            opened.assert_not_called()
        with patch.object(pa.ipc, "open_file", side_effect=AssertionError("retried")) as retried:
            with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
                ctx.from_arrow_ipc(data[:-12], check=True)
            retried.assert_not_called()
        self.assertEqual(ctx.from_arrow_ipc(data).collect(check=True).to_rows(),
                         tuple({"key": i} for i in range(1, 5)))

    def test_process_and_native_agree_on_typed_table_file_stream_and_empty_snapshot(self):
        from decimal import Decimal

        pa, native = self.pa, self.context()
        data = pa.table({
            "key": pa.array([0, 4, None], type=pa.int32()),
            "unsigned": pa.array([2**63 + 1, None, 5], type=pa.uint64()),
            "amount": pa.array([Decimal("2.43"), None, Decimal("-0.01")], type=pa.decimal128(9, 2)),
            "stamp": pa.array([123456789, None, -1], type=pa.timestamp("ns")),
            "items": pa.array([[None, 7], None, []], type=pa.list_(pa.int16())),
            "extra": pa.array([{"t": -13}, None, {"t": 7}], type=pa.struct([("t", pa.int8())])),
        })
        with self.sl.context(transport="subprocess", memory_bytes=64 << 20, max_parallelism=1,
                             binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")) as process:
            for table in (data, data.slice(0, 0)):
                expected = native.from_arrow_table(table).collect(check=True)
                for kind in ("table", "file", "stream"):
                    with self.subTest(kind=kind, rows=table.num_rows):
                        if kind == "table":
                            frame = process.from_arrow_table(table, check=True)
                        else:
                            frame = process.from_arrow_ipc(self.encode(table, kind), check=True)
                        actual = frame.collect(check=True)
                        self.assertEqual(actual.result_schema, expected.result_schema)
                        self.assertTrue(actual.to_arrow().equals(expected.to_arrow()))
                        declared = dict(expected.result_schema)
                        if kind == "table":
                            typed = process.from_arrow_table(table, schema=declared, check=True)
                        else:
                            typed = process.from_arrow_ipc(self.encode(table, kind), schema=declared, check=True)
                        self.assertTrue(typed.collect(check=True).to_arrow().equals(expected.to_arrow()))

    def test_explicit_schema_cannot_discard_an_unknown_extension_or_rename_an_empty_input(self):
        pa = self.pa
        extension = pa.field("k", pa.int32(), metadata={b"ARROW:extension:name": b"unknown.extension"})
        tagged = pa.Table.from_arrays([pa.array([1], type=pa.int32())], schema=pa.schema([extension]))
        empty = pa.table({"x": pa.array([], type=pa.int32())})
        for transport in ("native", "subprocess"):
            with self.sl.context(transport=transport, memory_bytes=64 << 20, max_parallelism=1,
                                 binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")) as ctx:
                for source in (tagged, empty):
                    with self.subTest(transport=transport, schema=source.schema):
                        with self.assertRaises((ValueError, self.sl.ShardLoomCommandError)):
                            ctx.from_arrow_ipc(self.encode(source, "stream"), schema={"k": "int32"}, check=True)

    def test_process_ipc_stops_at_the_declared_row_boundary_before_conversion(self):
        # A fake oversized batch proves that rejection happens before expansion.
        from shardloom._arrow_ipc import read_rows

        class TooManyRows:
            num_rows = 65_537

            def to_pylist(self):
                raise AssertionError("converted over-limit batch")

        with patch.object(self.pa.ipc, "open_stream", return_value=iter([TooManyRows()])):
            with self.assertRaisesRegex(ValueError, "65,536 rows"):
                read_rows(b"mock", self.pa)

        table = self.pa.table({"key": [1, 2, 3], "name": ["a", "東京", None]})
        with self.sl.context(transport="subprocess", memory_bytes=64 << 20, max_parallelism=1,
                             binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")) as ctx:
            for kind in ("file", "stream"):
                frame = ctx.from_arrow_ipc(self.encode(table, kind), check=True)
                self.assertEqual(frame.collect(check=True).to_rows(), tuple(table.to_pylist()))

    def test_ipc_single_pass_stream_and_receiver_denial_preserve_reuse(self):
        import gc

        pa, ctx = self.pa, self.context()
        table = pa.table({"i": pa.array(range(5), type=pa.int16())})
        payload = self.encode(table, "stream")

        class NonSeekable(io.BytesIO):
            def tell(self):
                raise io.UnsupportedOperation("one pass")

            def seek(self, *args):
                raise AssertionError("rewound a one-pass stream")

        denied = NonSeekable(payload)
        with patch.object(pa.ipc, "open_stream", side_effect=AssertionError("read before grant")) as opened:
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "memory reservation denied"):
                ctx.from_arrow_ipc(denied, memory_bytes=1, check=True)
            opened.assert_not_called()
        self.assertFalse(denied.closed)
        stream = denied
        frame = ctx.from_arrow_ipc(stream, check=True)
        self.assertFalse(stream.closed)
        stream.close()
        self.assertEqual(frame.collect(check=True).to_arrow().to_pylist(), table.to_pylist())
        self.assertEqual(frame.collect(check=True).result_schema[0][1].name, "int16")
        del frame
        gc.collect()
        read_then_denied = io.BytesIO(payload)
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "memory reservation denied"):
            ctx.from_arrow_ipc(read_then_denied, memory_bytes=4096, check=True)
        self.assertGreater(read_then_denied.tell(), 0)
        self.assertFalse(read_then_denied.closed)
        read_then_denied.close()
        # A malformed later batch cannot leave a partial source or leak credits.
        for _ in range(3):
            with self.assertRaises(self.sl.ShardLoomCommandError):
                ctx.from_arrow_ipc(payload[:-12], check=True)
        self.assertEqual(ctx.from_arrow_ipc(payload).collect(check=True).to_rows(), tuple(table.to_pylist()))
