# SPDX-License-Identifier: Apache-2.0
"""Table source declarations preserve selectors without reading during construction."""
from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import shardloom as sl
from shardloom._native_backend import NativeBackend
from shardloom.models import OutputEnvelope


class NativeTableDeclarationTests(unittest.TestCase):
    def setUp(self):
        self.client = sl.ShardLoomClient(binary="unused-shardloom", memory_gb=4, max_parallelism=2)
        self.context = sl.ShardLoomContext(self.client)
        self.reply = SimpleNamespace(envelope=OutputEnvelope.from_field_mapping({
            "result_jsonl": "", "result_payload_complete": "true", "output_row_count": "0",
            "result_schema_format": "vortex.dtype.serde.v1",
            "result_schema_json": json.dumps({"Struct": [{"names": ["id"],
                "dtypes": [{"Primitive": ["i64", True]}]}, False]}),
            "fallback_attempted": "false", "external_engine_invoked": "false",
        }, command="run"))

    def test_selectors_reach_collect_bindings_and_defaults_are_empty_without_eager_work(self):
        cases = (
            ("iceberg", {"snapshot_id": 17}, {"snapshot_id": 17}),
            ("iceberg", {"snapshot_id": -(1 << 63)}, {"snapshot_id": -(1 << 63)}),
            ("iceberg", {"snapshot_id": (1 << 63) - 1}, {"snapshot_id": (1 << 63) - 1}),
            ("delta", {"version": 23}, {"version": 23}),
            ("delta", {"version": (1 << 64) - 1}, {"version": (1 << 64) - 1}),
            ("hudi", {"instant": "20261102093000"}, {"instant": "20261102093000"}),
            ("iceberg", {}, {}), ("delta", {}, {}), ("hudi", {}, {}),
        )
        with mock.patch.object(self.client, "public_workflow_run", return_value=self.reply) as execute, \
                mock.patch.object(self.client, "vortex_prepare", side_effect=AssertionError("eager preparation")), \
                mock.patch.object(Path, "exists", side_effect=AssertionError("declaration probed path")), \
                mock.patch.object(Path, "open", side_effect=AssertionError("declaration opened path")):
            for input_format, selectors, selection in cases:
                path = f"missing-{input_format}-table"
                with self.subTest(format=input_format, selectors=selectors):
                    frame = sl.read(path, input_format=input_format, client=self.client, **selectors)
                    self.assertIsInstance(frame, sl.LazyFrame)
                    execute.assert_not_called()
                    frame.select("id").collect()
                    execute.assert_called_once()
                    binding = execute.call_args.kwargs["source_bindings"][path]
                    self.assertEqual(binding, {"input_format": input_format, "table_snapshot": selection})
                    execute.reset_mock()

    def test_table_selector_validation_and_authoritative_schema(self):
        invalid = (
            ({"input_format": "iceberg", "snapshot_id": True}, TypeError),
            ({"input_format": "iceberg", "snapshot_id": 1.5}, TypeError),
            ({"input_format": "iceberg", "snapshot_id": -(1 << 63) - 1}, ValueError),
            ({"input_format": "iceberg", "snapshot_id": 1 << 63}, ValueError),
            ({"input_format": "delta", "version": True}, TypeError),
            ({"input_format": "delta", "version": "1"}, TypeError),
            ({"input_format": "delta", "version": -1}, ValueError),
            ({"input_format": "delta", "version": 1 << 64}, ValueError),
            ({"input_format": "hudi", "instant": 123}, TypeError),
            ({"input_format": "hudi", "instant": ""}, ValueError),
            ({"input_format": "hudi", "instant": "１２３"}, ValueError),
            ({"input_format": "hudi", "instant": "12x"}, ValueError),
            ({"input_format": "hudi", "instant": "1" * 33}, ValueError),
            ({"input_format": "iceberg", "schema": {"id": "int64"}}, ValueError),
            ({"input_format": "delta", "snapshot_id": 1}, ValueError),
            ({"input_format": "hudi", "version": 1}, ValueError),
            ({"input_format": "parquet", "version": 1}, ValueError),
        )
        for kwargs, error in invalid:
            with self.subTest(kwargs=kwargs), self.assertRaises(error):
                sl.read("table-or-file", client=self.client, **kwargs)

    @staticmethod
    def backend():
        backend = NativeBackend.__new__(NativeBackend)
        backend._plans = __import__("weakref").WeakSet()
        backend._plans_lock = __import__("threading").Lock()
        backend.session = SimpleNamespace(sql=mock.Mock(side_effect=AssertionError("native plan called")))
        return backend

    def test_graph_and_mapping_share_native_inputs_and_do_not_open_producers(self):
        from shardloom._batch_input import BatchInput
        from shardloom._batches import BatchInput as ProcessBatchInput
        from shardloom._native_backend import NativePlanState
        from shardloom._native_inputs import graph_arguments
        from shardloom._workflow_io import _workflow_source_bindings
        from shardloom.query import WorkflowSource

        factory = mock.Mock(side_effect=AssertionError("input opened during binding"))
        schema = (("id", "int64"),)
        self.assertIs(BatchInput, ProcessBatchInput)
        producer = BatchInput(factory, schema)
        owned = object()
        sources = (
            WorkflowSource("csv", "missing.csv", schema),
            WorkflowSource("json", "missing.ndjson", schema),
            WorkflowSource("parquet", "missing.parquet", schema),
            WorkflowSource("vortex", "missing.vortex", schema),
            WorkflowSource("delta", "missing.delta", table_snapshot=(("version", 1),)),
            WorkflowSource("iceberg", "missing.iceberg", table_snapshot=(("snapshot_id", -3),)),
            WorkflowSource("hudi", "missing.hudi", table_snapshot=(("instant", "0001"),)),
            WorkflowSource("memory", "memory://native", native_input=owned),
            WorkflowSource("memory", "memory://r", memory_input=tuple(
                dict(kind="range", column="n", start=0, end=4, step=1, inclusive=True).items(),
            )),
            WorkflowSource("memory", "memory://b", schema,
                           (("kind", "batches"), ("schema", schema), ("streaming", True)), producer),
        )
        args = graph_arguments((*sources, sources[0]), mock.Mock(side_effect=AssertionError("relation")))
        self.assertEqual(args.pop("relations"), [])
        self.assertEqual(args["files"], [
            ("missing.csv", "csv", "id:int64"), ("missing.ndjson", "ndjson", "id:int64"),
            ("missing.parquet", "parquet", None), ("missing.vortex", "vortex", None),
        ])
        self.assertEqual(args["tables"], [
            ("missing.delta", "delta", None, 1, None), ("missing.iceberg", "iceberg", -3, None, None),
            ("missing.hudi", "hudi", None, None, "0001"),
        ])
        self.assertEqual(args["sources"], [("memory://native", owned)])
        self.assertEqual(args["ranges"], [("memory://r", "n", 0, 4, 1, True)])
        self.assertIs(args["batches"][0][1], producer)
        producers = {}
        bindings = _workflow_source_bindings(sources, batches=producers)
        request = dict(sql_statement="SELECT 1", source_bindings=bindings, input_batches=producers,
                       _native_plan=NativePlanState())
        backend = self.backend()
        backend.session.sql = mock.Mock(side_effect=lambda *args, **kwargs: object())
        first = backend._plan(request, None)
        self.assertIs(backend._plan(request, None), first)
        backend.session.sql.assert_called_once_with("SELECT 1", **args, spill=None)
        for memory, field, invalid in (
            (bindings["missing.delta"]["table_snapshot"], "version", True),
            (bindings["memory://r"]["memory_input"], "step", True),
            (bindings["memory://b"]["memory_input"], "streaming", 1),
        ):
            with self.subTest(field=field), mock.patch.dict(memory, {field: invalid}):
                with self.assertRaises(TypeError):
                    backend._plan(request, None)
        for invalid in ({}, {"memory://b": BatchInput(factory, (("wrong", "int64"),))}):
            with self.assertRaisesRegex(ValueError, "batch input"):
                backend._plan(dict(request, input_batches=invalid), None)
        backend.session.sql.assert_called_once()
        bindings["missing.delta"]["table_snapshot"]["version"] = 2
        second = backend._plan(request, None)
        self.assertIsNot(second, first)
        producers["memory://b"] = BatchInput(factory, schema)
        self.assertIsNot(backend._plan(request, None), second)
        self.assertEqual(backend.session.sql.call_count, 3)
        factory.assert_not_called()

    def test_process_and_native_input_reject_wrong_snapshot_domains(self):
        from shardloom._native_request import request_arguments
        from shardloom._workflow_arguments import _source_bindings_command_arg

        for fmt, selection, error in (
            ("delta", {"version": True}, TypeError),
            ("delta", {"version": 1 << 64}, ValueError),
            ("iceberg", {"snapshot_id": 1 << 63}, ValueError),
            ("hudi", {"instant": "１"}, ValueError),
            ("hudi", {"version": 2}, ValueError),
            ("csv", {"instant": "1"}, ValueError),
        ):
            bindings = {"absent": {"input_format": fmt, "table_snapshot": selection}}
            with self.subTest(fmt=fmt, selection=selection):
                with self.assertRaises(error):
                    request_arguments({"source_bindings": bindings})
                with self.assertRaises(error):
                    _source_bindings_command_arg(bindings)
        for invalid in (None, "range", 2):
            with self.assertRaisesRegex(ValueError, "memory_input"):
                request_arguments({"source_bindings": {
                    "memory://x": {"input_format": "memory", "memory_input": invalid},
                }})

    def test_raw_native_bindings_reject_invalid_table_snapshot_before_plan(self):
        invalid = (
            ("iceberg", {"other": 1}, ValueError),
            ("delta", {"snapshot_id": 1}, ValueError),
            ("hudi", "20261102", TypeError),
            ("parquet", {}, ValueError),
        )
        for input_format, selection, error in invalid:
            with self.subTest(format=input_format, selection=selection):
                backend = self.backend()
                request = {"sql_statement": "SELECT * FROM 'source'", "source_bindings": {
                    "source": {"input_format": input_format, "table_snapshot": selection},
                }}
                with self.assertRaises(error):
                    backend._plan(request, allocation=None)
                backend.session.sql.assert_not_called()


if __name__ == "__main__":
    unittest.main()
