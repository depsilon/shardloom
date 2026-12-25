# SPDX-License-Identifier: Apache-2.0
"""Contract and native integration tests for shardloom.ai workflows."""

from __future__ import annotations

from datetime import datetime
import importlib.util
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "python" / "src"
if importlib.util.find_spec("shardloom") is None and str(SRC) not in sys.path:
    sys.path.append(str(SRC))

from shardloom.errors import ShardLoomCommandError
from shardloom.ai import (
    AIWorkflowBoundaryError,
    FeaturePipelineSpec,
    FittedFeaturePipeline,
    IndexedDataset,
    LexicalIndex,
    SourceGenerationToken,
    StreamingDataset,
    TypedBatchSpec,
    VectorRetrievalSpec,
    as_hf_iterable_dataset,
    as_torch_iterable_dataset,
    as_torch_map_dataset,
    assign_deterministic_splits,
    deliver_typed_batches,
    evaluate_scalar_quantized_retrieval,
    exact_vector_search,
    hybrid_search,
    point_in_time_feature_join,
)

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


def _optional_pyarrow():
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as error:
        if os.environ.get("SHARDLOOM_REQUIRE_NATIVE_PYTHON") == "1":
            raise AssertionError(f"pyarrow required for AI integration suite: {error}") from error
        raise unittest.SkipTest("optional pyarrow is not installed") from error
    return pa, pq


class AIWorkflowContractTests(unittest.TestCase):
    def test_ai_import_stays_lazy_and_clean(self) -> None:
        script = r"""
import sys
import shardloom as sl
root_dir = dir(sl)
import shardloom.ai as ai
assert dir(sl) == root_dir
for forbidden in (
    "shardloom._native",
    "shardloom.native",
    "shardloom._native_backend",
    "shardloom.context",
    "shardloom.query",
    "pyarrow",
    "numpy",
    "pandas",
    "torch",
    "datasets",
):
    assert forbidden not in sys.modules, f"unexpected eager import: {forbidden}"
assert hasattr(ai, "exact_vector_search")
"""
        import shardloom as sl

        env = os.environ.copy()
        in_source_checkout = SRC.resolve() in Path(sl.__file__).resolve().parents
        if in_source_checkout:
            env["PYTHONPATH"] = str(SRC)
        cmd = [sys.executable, *([] if in_source_checkout else ["-I"]), "-c", script]
        completed = subprocess.run(
            cmd,
            cwd=ROOT if in_source_checkout else None,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)

    def test_contract_validation_and_missing_optional_consumer_boundaries(self) -> None:
        with self.assertRaises(AIWorkflowBoundaryError) as dev_err:
            TypedBatchSpec(feature_columns=("x",), device="cuda")
        self.assertEqual(dev_err.exception.code, "SL_AI_UNSUPPORTED_DEVICE")
        self.assertFalse(dev_err.exception.fallback_attempted)

        with self.assertRaises(AIWorkflowBoundaryError) as np_err:
            TypedBatchSpec(feature_columns=("x",), null_policy="ignore")
        self.assertEqual(np_err.exception.code, "SL_AI_INVALID_NULL_POLICY")

        with self.assertRaises(AIWorkflowBoundaryError) as metric_err:
            VectorRetrievalSpec(id_column="id", vector_column="v", query_vector=[1.0, 0.0], k=2, metric="hamming")
        self.assertEqual(metric_err.exception.code, "SL_AI_UNSUPPORTED_METRIC")

        with self.assertRaises(AIWorkflowBoundaryError) as dim_err:
            VectorRetrievalSpec(id_column="id", vector_column="v", query_vector=[1.0, 0.0], k=2, dimensions=4)
        self.assertEqual(dim_err.exception.code, "SL_AI_DIMENSION_MISMATCH")

        with self.assertRaises(AIWorkflowBoundaryError) as space_err:
            VectorRetrievalSpec(
                id_column="id",
                vector_column="v",
                query_vector=[1.0, 0.0],
                k=2,
                embedding_space="model-a",
                expected_embedding_space="model-b",
            )
        self.assertEqual(space_err.exception.code, "SL_AI_EMBEDDING_SPACE_MISMATCH")

        with self.assertRaises(AIWorkflowBoundaryError) as z_err:
            VectorRetrievalSpec(id_column="id", vector_column="v", query_vector=[0.0, 0.0], k=2, metric="cosine")
        self.assertEqual(z_err.exception.code, "SL_AI_ZERO_NORM_QUERY")

        with patch.dict(sys.modules, {"torch": None, "torch.utils": None, "torch.utils.data": None, "datasets": None}):
            dummy_spec = TypedBatchSpec(feature_columns=("x",))
            ds = StreamingDataset(lambda: None, dummy_spec, batch_size=2)
            with self.assertRaises(AIWorkflowBoundaryError) as t_err:
                as_torch_iterable_dataset(ds)
            self.assertEqual(t_err.exception.code, "SL_AI_OPTIONAL_DEPENDENCY_MISSING")
            with self.assertRaises(AIWorkflowBoundaryError) as hf_err:
                as_hf_iterable_dataset(ds)
            self.assertEqual(hf_err.exception.code, "SL_AI_OPTIONAL_DEPENDENCY_MISSING")


class AIWorkflowNativeIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.native = _load_native()
        cls.pa, cls.pq = _optional_pyarrow()

    def setUp(self) -> None:
        popen_patch = patch("subprocess.Popen", side_effect=AssertionError("external subprocess prohibited"))
        popen_patch.start()
        self.addCleanup(popen_patch.stop)
        tmp = tempfile.TemporaryDirectory(prefix="shardloom-ai-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_batch_contract_respects_sliced_vectors_and_nullable_large_lists(self) -> None:
        pa = self.pa
        for kind in (pa.list_, pa.large_list):
            feature = pa.array([[95, 96], [1, 2], [3, 4], [97, 98]], type=kind(pa.int32()))
            view = pa.table({"x": feature}).slice(1, 2)
            spec = TypedBatchSpec(("x",), expected_shapes={"x": (2,)}, expected_dtypes={"x": "int32"})
            expected = [[1, 2], [3, 4]]
            with self.subTest(layout=kind.__name__):
                observed = list(deliver_typed_batches(view, spec))
                self.assertEqual([b.num_rows for b in observed], [2])
                self.assertEqual(observed[0].features["x"].to_pylist(), expected)
                with IndexedDataset(view, spec) as index:
                    self.assertEqual(index.take_batch([1, 0, 1]).features["x"].to_pylist(), expected[::-1] + [[3, 4]])
                allowed = TypedBatchSpec(("x",), expected_shapes={"x": (2,)}, null_policy="allow")
                view = pa.table({"x": pa.array([[0, 1], None, [4, 5]], type=kind(pa.int32()))}).slice(1, 2)
                result = next(deliver_typed_batches(view, allowed))
                self.assertEqual(result.features["x"].type, pa.list_(pa.int32(), 2))
                self.assertEqual(result.features["x"].to_pylist(), [None, [4, 5]])

    def test_batch_contract_streams_join_once_without_collecting_or_reopening(self) -> None:
        import shardloom as sl
        from shardloom.query import LazyFrame

        path = self.root / "rows.parquet"
        self.pq.write_table(self.pa.table({"id": [2, 1, 3], "value": [5, 3, -8]}), path)
        spec = TypedBatchSpec(("value",), ("label",), "id")
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            labels = ctx.from_arrow_table(self.pa.table({"id": [1, 1, 2], "label": [9, 10, 7]}))
            plan = ctx.sql(
                "SELECT a.id AS id, a.value AS value, b.label AS label FROM a JOIN b ON a.id = b.id "
                "WHERE a.value > 0 ORDER BY a.id, b.label",
                relations={"a": ctx.read_parquet(path), "b": labels},
            )
            streams = []
            produce = LazyFrame.iter_batches

            def stream(source, **kwargs):
                streams.append(produce(source, **kwargs))
                return streams[-1]

            with patch.object(LazyFrame, "collect", side_effect=AssertionError("eager row collection")), \
                    patch.object(LazyFrame, "iter_batches", stream):
                for batches in (
                    deliver_typed_batches(plan, spec, batch_size=2),
                    StreamingDataset(lambda: plan, spec, batch_size=2),
                ):
                    first, last = batches
                    self.assertEqual(first.ids.to_pylist(), [1, 1])
                    self.assertEqual(first.labels["label"].to_pylist(), [9, 10])
                    self.assertEqual(last.ids.to_pylist(), [2])
                with IndexedDataset(plan, spec) as retained:
                    self.assertEqual(retained.take_batch([2, 0, 1]).labels["label"].to_pylist(), [7, 9, 10])
            self.assertEqual(len(streams), 3)
            self.assertTrue(all(s.report.envelope.status == "success" for s in streams))
        self.assertEqual(first.features["value"].to_pylist(), [3, 3])

    def test_batch_contract_stops_on_close_and_validates_empty_schema(self) -> None:
        source = self.pa.table({"n": range(15)})
        spec = TypedBatchSpec(("n",))
        for shuffle in (0, 7):
            loader = StreamingDataset(lambda: source, spec, batch_size=3, shuffle_buffer_size=shuffle)
            it = iter(loader)
            first = next(it)
            loader.close()
            self.assertEqual(list(it), [])
            self.assertEqual(first.num_rows, 3)
        with self.assertRaises(AIWorkflowBoundaryError) as missing:
            list(deliver_typed_batches(source.slice(0, 0), TypedBatchSpec(("wrong",))))
        self.assertEqual(missing.exception.code, "SL_AI_MISSING_COLUMN")

    def test_batch_contract_shuffle_is_independent_of_source_chunks_and_flushes_once(self) -> None:
        source = self.pa.table({"n": range(31)})
        spec = TypedBatchSpec(("n",))
        variants = [source, self.pa.Table.from_batches(source.to_batches(max_chunksize=4))]
        orders = []
        for table in variants:
            loader = StreamingDataset(lambda: table, spec, batch_size=3, shuffle_buffer_size=7, seed=5)
            batches = list(loader)
            self.assertEqual([b.num_rows for b in batches], [3] * 10 + [1])
            self.assertEqual([b.batch_index for b in batches], list(range(11)))
            order = [v for b in batches for v in b.features["n"].to_pylist()]
            self.assertEqual(sorted(order), list(range(31)))
            orders.append(order)
        self.assertEqual(*orders)

    def test_batch_contract_retains_tensor_shape_permutation_and_writable_slices(self) -> None:
        import shardloom as sl
        from shardloom import types as t

        tensor = t.fixed_shape_tensor(t.int32(nullable=False), [2, 2], permutation=[1, 0])
        rows = [{"id": 4, "x": [5, 6, 7, 8]}, {"id": 5, "x": [2, 3, 4, 5]}]
        spec = TypedBatchSpec(("x",), id_column="id", expected_shapes={"x": (2, 2)}, writable=True)
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            plan = ctx.from_rows(rows, schema={"id": t.int64(), "x": tensor})
            result = plan.collect()
            table = result.to_arrow()
            for source in (plan, result, table):
                first, second = deliver_typed_batches(source, spec, batch_size=1)
                self.assertTrue(first.record_batch.schema.equals(table.schema, check_metadata=True))
                self.assertEqual(second.features["x"].to_pylist(), [[2, 3, 4, 5]])
                self.assertEqual(len(second.writable_feature_buffers("x")[0]), 16)
                values = second.features["x"].values
                self.assertEqual(values.offset, 0)
                memoryview(values.buffers()[1]).cast("i")[0] = 99
                self.assertEqual(second.features["x"].to_pylist(), [[99, 3, 4, 5]])
                self.assertEqual(first.features["x"].to_pylist(), [[5, 6, 7, 8]])
                self.assertEqual(result.to_arrow().column("x").to_pylist()[1], [2, 3, 4, 5])
            with self.assertRaises(AIWorkflowBoundaryError) as rank:
                list(deliver_typed_batches(plan, TypedBatchSpec(("x",), expected_shapes={"x": (4,)})))
            self.assertEqual(rank.exception.code, "SL_AI_INVALID_SHAPE")

    def test_batch_contract_vector_null_policy_aligns_ids_and_labels_before_sharding(self) -> None:
        pa = self.pa
        for kind in (pa.list_(pa.int32(), 2), pa.list_(pa.int32()), pa.large_list(pa.int32())):
            values = pa.array([[None, 0], [1, 2], [3, None], None, [5, 6], [7, 8], [9, None]], type=kind)
            source = pa.table({"id": range(7), "x": values, "label": range(10, 17)}).slice(1, 5)
            with self.assertRaises(AIWorkflowBoundaryError) as nulls:
                list(deliver_typed_batches(source.slice(0, 2), TypedBatchSpec(("x",))))
            self.assertEqual(nulls.exception.code, "SL_AI_NULL_POLICY_VIOLATION")
            valid = source.slice(0, 1)
            self.assertEqual(next(deliver_typed_batches(valid, TypedBatchSpec(("x",)))).num_rows, 1)
            spec = TypedBatchSpec(("x",), ("label",), "id", null_policy="drop_rows",
                                  expected_shapes={"x": (2,)}, expected_dtypes={"x": "float32"}, allow_cast=True)
            for worker, expected in enumerate(([1, 5], [4])):
                batches = list(StreamingDataset(lambda: source, spec, batch_size=2,
                                                 worker_id=worker, num_workers=2))
                self.assertEqual(len(batches), 1)
                self.assertEqual(batches[0].ids.to_pylist(), expected)
                self.assertEqual(batches[0].labels["label"].to_pylist(), [10 + i for i in expected])
                self.assertEqual(batches[0].features["x"].type, pa.list_(pa.float32(), 2))

    def test_batch_contract_generation_rejects_replaced_and_retargeted_sources(self) -> None:
        source = self.root / "original"
        source.write_bytes(b"old")
        alias = self.root / "reference"
        alias.symlink_to(source)
        original = source.stat()
        gen = SourceGenerationToken.from_paths([source])
        rebound = SourceGenerationToken.from_paths([alias])
        other = self.root / "other"
        other.write_bytes(b"new")
        os.utime(other, ns=(original.st_atime_ns, original.st_mtime_ns))
        alias.unlink()
        alias.symlink_to(other)
        with self.assertRaises(AIWorkflowBoundaryError):
            rebound.verify_unchanged()
        gen.verify_unchanged()
        table = self.pa.table({"id": range(4)})
        spec = TypedBatchSpec(("id",))
        with StreamingDataset(lambda: table, spec, batch_size=1, source_generation=gen) as stream:
            it = iter(stream)
            self.assertEqual(next(it).features["id"].to_pylist(), [0])
            os.replace(other, source)
            with self.assertRaises(AIWorkflowBoundaryError) as changed:
                next(it)
            self.assertEqual(changed.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")
            self.assertFalse(stream._active_readers)

    def test_batch_contract_source_failure_and_partial_close_drain_native_owners(self) -> None:
        import shardloom as sl
        from shardloom.query import LazyFrame

        spec = TypedBatchSpec(("x",))
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            frame = ctx.from_arrow_table(self.pa.table({"x": range(13)}))
            stream = StreamingDataset(lambda: frame, spec, batch_size=2)
            iterator = iter(stream)
            retained = next(iterator)
            self.assertTrue(frame.client._batch_streams)
            stream.close()
            self.assertFalse(frame.client._batch_streams)
            self.assertEqual(list(iterator), [])
            self.assertEqual(retained.features["x"].to_pylist(), [0, 1])
            with self.assertRaisesRegex(ShardLoomCommandError, "absent"):
                list(deliver_typed_batches(frame, TypedBatchSpec(("absent",))))
            self.assertFalse(frame.client._batch_streams)
            produce = LazyFrame.iter_batches

            def incomplete(source, **kwargs):
                reader = produce(source, **kwargs)

                class Truncated:
                    report = None

                    def __enter__(self):
                        return self

                    def __exit__(self, *args):
                        reader.close()

                    def __iter__(self):
                        yield next(reader)

                return Truncated()

            with patch.object(LazyFrame, "iter_batches", incomplete):
                with self.assertRaises(AIWorkflowBoundaryError) as missing:
                    list(deliver_typed_batches(frame, spec, batch_size=2))
                self.assertEqual(missing.exception.code, "SL_AI_INVALID_SOURCE")
            self.assertFalse(frame.client._batch_streams)

    def test_batch_contract_no_foreign_collect_and_bad_indices_or_batch_sizes(self) -> None:
        class Foreign:
            def collect(self, **kwargs):
                raise AssertionError("foreign evaluation")

        spec = TypedBatchSpec(("id",))
        with self.assertRaises(AIWorkflowBoundaryError) as bad:
            list(deliver_typed_batches(Foreign(), spec))
        self.assertEqual(bad.exception.code, "SL_AI_INVALID_SOURCE")
        with IndexedDataset(self.pa.table({"id": [4, 2, 1]}), spec) as ds:
            for invalid in (True, 0, -1):
                with self.assertRaises(AIWorkflowBoundaryError):
                    list(ds.iter_epoch_batches(invalid))
            self.assertEqual(ds.take_batch([0, 1]).features["id"].to_pylist(), [4, 2])
            with self.assertRaises(AIWorkflowBoundaryError):
                ds.take_batch([3])

    def test_batch_contract_pushes_only_the_declared_columns_into_the_shared_scan(self) -> None:
        import shardloom as sl
        from shardloom.query import LazyFrame

        source = self.root / "project.parquet"
        self.pq.write_table(self.pa.table({
            "id": range(2100), "x": range(2100), "decision": [True] * 2100,
            "payload": [b"hidden media"] * 2100, "other": ["unused"] * 2100,
        }), source)
        native = LazyFrame.iter_batches
        readers = []

        def capture(frame, **options):
            stream = native(frame, **options)
            readers.append(stream)
            return stream

        spec = TypedBatchSpec(("x",), id_column="id")
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            frame = ctx.read_parquet(source)
            with patch.object(LazyFrame, "iter_batches", capture):
                for loader in (deliver_typed_batches(frame, spec), StreamingDataset(lambda: frame, spec)):
                    self.assertEqual([value for batch in loader for value in batch.ids.to_pylist()], list(range(2100)))
                with IndexedDataset(frame, spec) as ds:
                    self.assertEqual(ds.take_batch([2099, 4, 4]).ids.to_pylist(), [2099, 4, 4])
            self.assertEqual(len(readers), 3)
            for reader in readers:
                evidence = reader.report.envelope
                self.assertEqual(evidence.field_int("native_source_demand_available_columns"), 5)
                self.assertEqual(evidence.field_int("native_source_demand_projected_columns"), 2)
                self.assertEqual(evidence.field_int("native_source_demand_physical_leaf_columns"), 2)
            self.assertEqual(frame.collect().to_arrow().num_columns, 5)

    def test_batch_contract_retained_index_caps_buffers_and_releases_rejected_sources(self) -> None:
        import shardloom as sl

        values = self.pa.table({"x": range(256)})
        split = self.pa.Table.from_batches(values.to_batches(max_chunksize=1))
        size = values.get_total_buffer_size()
        spec = TypedBatchSpec(("x",))
        with IndexedDataset(split, spec, max_retained_bytes=size) as ds:
            self.assertEqual(ds.retained_bytes, size)
            self.assertEqual(ds.take_batch([42, 1, 42]).features["x"].to_pylist(), [42, 1, 42])
        with self.assertRaises(AIWorkflowBoundaryError) as denied:
            IndexedDataset(values.slice(4, 1), spec, max_retained_bytes=size - 1)
        self.assertEqual(denied.exception.code, "SL_AI_INDEX_BUDGET")
        for limit in (-2, True, 0):
            with self.assertRaises(AIWorkflowBoundaryError):
                IndexedDataset(values, spec, max_retained_bytes=limit)
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            frame = ctx.from_arrow_table(values)
            with self.assertRaises(AIWorkflowBoundaryError):
                IndexedDataset(frame, spec, max_retained_bytes=1)
            self.assertFalse(frame.client._batch_streams)
            self.assertEqual(next(deliver_typed_batches(frame, spec)).num_rows, 256)

    def test_batch_contract_writable_view_and_dictionary_buffers_are_detached(self) -> None:
        pa = self.pa
        strings = ["a" * 128, "b" * 64]
        array = pa.array(strings).dictionary_encode()
        data = pa.table({"dict": array, "view": pa.array(strings, type=pa.string_view())})
        batch = next(deliver_typed_batches(data, TypedBatchSpec(("dict", "view"), writable=True)))
        for name in ("dict", "view"):
            source = data.column(name).chunk(0)
            delivered = batch.features[name]
            if name == "dict":
                source, delivered = source.dictionary, delivered.dictionary
            self.assertFalse({b.address for b in source.buffers() if b}
                             & {b.address for b in delivered.buffers() if b})
            self.assertTrue(all(b.is_mutable for b in delivered.buffers() if b))
        self.assertEqual(data.to_pydict(), batch.record_batch.to_pydict())

    def test_batch_contract_bad_cast_and_invalid_declarations_fail_closed(self) -> None:
        column = self.pa.array([1024, -511])
        dtype = {"x": "uint8"}
        spec = TypedBatchSpec(("x",), expected_dtypes=dtype, allow_cast=True)
        dtype.clear()
        with self.assertRaises(AIWorkflowBoundaryError) as err:
            next(deliver_typed_batches(self.pa.table({"x": column}), spec))
        self.assertEqual(err.exception.code, "SL_AI_DTYPE_MISMATCH")
        for bad in ({"expected_dtypes": {"y": "int64"}}, {"writable": 1}, {"expected_shapes": {"x": (True,)}}):
            with self.subTest(bad=bad), self.assertRaises(AIWorkflowBoundaryError):
                TypedBatchSpec(("x",), **bad)

    def test_batch_contract_disjoint_manual_workers_drop_only_incomplete_tail(self) -> None:
        spec = TypedBatchSpec(("id",))
        data = self.pa.table({"id": range(20)})
        chunked = self.pa.Table.from_batches(data.to_batches(max_chunksize=2))
        with IndexedDataset(chunked, spec) as index:
            for worker in range(3):
                options = dict(worker_id=worker, num_workers=3, drop_last=True, batch_size=3)
                expected = list(range(worker, 20, 3))[:6]
                stream = StreamingDataset(lambda: chunked, spec, **options)
                for batches in (stream, index.iter_epoch_batches(shuffle=False, **options)):
                    self.assertEqual([v for b in batches for v in b.features["id"].to_pylist()], expected)

    def test_workload_1_typed_batch_delivery_shapes_and_ownership(self) -> None:
        import shardloom as sl

        src_path = self.root / "mixed.parquet"
        labels_path = self.root / "labels.parquet"
        self.pq.write_table(
            self.pa.Table.from_pylist(
                [
                    {"id": 1, "x": 1.0, "vec": [1.0, 0.0, 0.5, 0.25], "media": b"img1", "meta": {"tag": "ok"}, "keep": True},
                    {"id": 2, "x": 2.0, "vec": [0.0, 1.0, 0.5, 0.25], "media": b"img2", "meta": {"tag": "ok"}, "keep": False},
                    {"id": 3, "x": 3.0, "vec": [0.5, 0.5, 0.5, 0.5], "media": b"img3", "meta": {"tag": "ok"}, "keep": True},
                    {"id": 4, "x": 4.0, "vec": [0.2, 0.8, 0.1, 0.4], "media": b"img4", "meta": {"tag": "ok"}, "keep": True},
                ],
                schema=self.pa.schema(
                    [
                        self.pa.field("id", self.pa.int64()),
                        self.pa.field("x", self.pa.float64()),
                        self.pa.field("vec", self.pa.list_(self.pa.float32(), 4)),
                        self.pa.field("media", self.pa.binary()),
                        self.pa.field("meta", self.pa.struct([self.pa.field("tag", self.pa.string())])),
                        self.pa.field("keep", self.pa.bool_()),
                    ]
                ),
            ),
            src_path,
        )
        self.pq.write_table(
            self.pa.Table.from_pylist([{"id": 1, "y": 0}, {"id": 3, "y": 1}, {"id": 4, "y": 1}]),
            labels_path,
        )

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            joined = ctx.sql(
                "SELECT m.id AS id, m.vec AS vec, m.x AS x, l.y AS y "
                "FROM m AS m JOIN l AS l ON m.id = l.id WHERE m.keep = true ORDER BY m.id",
                relations={"m": ctx.read_parquet(src_path), "l": ctx.read_parquet(labels_path)},
            )
            ro_spec = TypedBatchSpec(
                feature_columns=("x", "vec"),
                label_columns=("y",),
                id_column="id",
                expected_shapes={"vec": (4,)},
                expected_dtypes={"x": "float32"},
                allow_cast=True,
                writable=False,
            )
            ro_batches = list(deliver_typed_batches(joined, ro_spec, batch_size=2))
            self.assertEqual([b.num_rows for b in ro_batches], [2, 1])
            self.assertFalse(ro_batches[0].python_rows_constructed)
            self.assertEqual(ro_batches[0].feature_columns, ("x", "vec"))
            self.assertEqual(ro_batches[0].ownership, "shared_read_only")
            self.assertEqual(ro_batches[0].features["x"].type, self.pa.float32())
            with self.assertRaises(AIWorkflowBoundaryError) as ro_err:
                ro_batches[0].writable_feature_buffers("x")
            self.assertEqual(ro_err.exception.code, "SL_AI_READONLY_BATCH")

            wr_spec = TypedBatchSpec(
                feature_columns=("x", "vec"),
                label_columns=("y",),
                id_column="id",
                expected_shapes={"vec": (4,)},
                writable=True,
            )
            res = joined.collect(check=True)
            wr_batches = list(deliver_typed_batches(res, wr_spec, batch_size=3))
            self.assertEqual(wr_batches[0].ownership, "exclusive_copy")
            bufs = wr_batches[0].writable_feature_buffers("x")
            bufs[0][0] = 0xFF
            # Original ShardLoom result remains unmutated.
            orig_x = res.to_arrow().column("x").to_pylist()
            self.assertEqual(orig_x, [1.0, 3.0, 4.0])

            # Invalid shape fails explicitly.
            bad_shape_spec = TypedBatchSpec(feature_columns=("vec",), expected_shapes={"vec": (5,)})
            with self.assertRaises(AIWorkflowBoundaryError) as shape_err:
                list(deliver_typed_batches(res, bad_shape_spec))
            self.assertEqual(shape_err.exception.code, "SL_AI_INVALID_SHAPE")

        # Delivered batches survive closing source/context and unlinking files.
        src_path.unlink()
        self.assertEqual(wr_batches[0].ids.to_pylist(), [1, 3, 4])

    def test_workload_2_streaming_and_indexed_datasets(self) -> None:
        import shardloom as sl

        data_path = self.root / "epoch_data.parquet"
        self.pq.write_table(
            self.pa.Table.from_pylist([{"id": i, "x": float(i), "label": i % 2} for i in range(10)]),
            data_path,
        )
        gen = SourceGenerationToken.from_paths([data_path])
        spec = TypedBatchSpec(feature_columns=("x",), label_columns=("label",), id_column="id")

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            def plan_fn():
                return ctx.sql("SELECT id, x, label FROM s WHERE id >= 2 ORDER BY id", relations={"s": ctx.read_parquet(data_path)})

            # Multi-worker partitioning covers all 8 filtered rows once with zero duplicates/losses.
            seen_ids: list[int] = []
            for wid in range(3):
                with StreamingDataset(
                    plan_fn,
                    spec,
                    batch_size=2,
                    shuffle_buffer_size=4,
                    seed=7,
                    epoch=1,
                    worker_id=wid,
                    num_workers=3,
                    source_generation=gen,
                ) as ds:
                    for b in ds:
                        seen_ids.extend(b.ids.to_pylist())
            self.assertEqual(sorted(seen_ids), list(range(2, 10)))

            # Bounded-buffer shuffle reproducibility with identical (seed, epoch).
            with StreamingDataset(plan_fn, spec, batch_size=3, shuffle_buffer_size=5, seed=9, epoch=2) as d1, \
                 StreamingDataset(plan_fn, spec, batch_size=3, shuffle_buffer_size=5, seed=9, epoch=2) as d2:
                seq1 = [idx for b in d1 for idx in b.ids.to_pylist()]
                seq2 = [idx for b in d2 for idx in b.ids.to_pylist()]
                self.assertEqual(seq1, seq2)

            # Indexed dataset: strictly increasing unique read + exact scatter multiplicity/order.
            with IndexedDataset(plan_fn(), spec, source_generation=gen) as idx_ds:
                self.assertEqual(len(idx_ds), 8)
                req = [5, 1, 5, 0, 1]
                batch = idx_ds.take_batch(req)
                self.assertEqual(idx_ds.last_unique_sorted_read, (0, 1, 5))
                self.assertEqual(batch.ids.to_pylist(), [7, 3, 7, 2, 3])
                ep = list(idx_ds.iter_epoch_batches(3, epoch=4, seed=99, shuffle=True))
                self.assertEqual(sorted(i for b in ep for i in b.ids.to_pylist()), list(range(2, 10)))
            with self.assertRaises(AIWorkflowBoundaryError) as closed_err:
                idx_ds.take_batch([0])
            self.assertEqual(closed_err.exception.code, "SL_AI_DATASET_CLOSED")

            # Source modification invalidates active generation mid-epoch.
            self.pq.write_table(self.pa.Table.from_pylist([{"id": 99, "x": 99.0, "label": 1}]), data_path)
            with self.assertRaises(AIWorkflowBoundaryError) as gen_err:
                with StreamingDataset(plan_fn, spec, batch_size=2, source_generation=gen) as stale_ds:
                    list(stale_ds)
            self.assertEqual(gen_err.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")

    def test_feature_join_requires_both_clocks_before_choosing_a_match(self) -> None:
        import shardloom as sl

        pa = self.pa
        with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
            def table(**columns):
                return ctx.from_arrow_table(pa.table(columns))

            obs = table(entity=[1, 2, 1, 1, None, 1, 1, 1, 1, 3],
                        decision=[12, 12, 24, None, 99, 9, 14, 13, 25, 5])
            facts = table(entity=[1, 1, 1, 2, 1, None, 1, 1, 1, 3],
                          seen=[8, 10, 14, 8, None, 1, 13, 13, 24, 3],
                          active=[7, 22, 2, 15, 1, 1, 11, 25, None, None],
                          value=[42, 99, 14, 5, 10, 4, 70, 71, 80, 100])
            def matches(effective):
                plan = point_in_time_feature_join(
                    obs, facts, entity_column="entity", decision_time_column="decision",
                    availability_time_column="seen", effective_time_column=effective,
                )
                rows = plan.collect(check=True).to_arrow()
                self.assertEqual(rows.column_names, [
                    "f.entity", "f.decision", "d.entity", "d.seen", "d.active", "d.value",
                ])
                return rows["d.value"].to_pylist()

            self.assertEqual(matches(None), [99, 5, 80, None, None, 42, 14, 71, 80, 100])
            self.assertEqual(matches("active"), [42, None, 14, None, None, 42, 14, 70, 14, None])

    def test_group_split_preserves_null_keys_and_input_order(self) -> None:
        import shardloom as sl

        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            frame = ctx.from_arrow_table(self.pa.table({"id": [1, 2, 3, 4], "g": ["x", None, None, "y"]}))
            plan = assign_deterministic_splits(ctx, frame, id_column="id", group_column="g")
            rows = plan.collect(check=True).to_arrow().to_pydict()
            self.assertEqual(rows["id"], [1, 2, 3, 4])
            self.assertEqual(rows["split"][1], rows["split"][2])

    def test_group_split_reads_one_producer_once_and_keeps_nulls(self) -> None:
        import shardloom as sl

        calls = []

        def batches():
            calls.append("begin")
            yield self.pa.record_batch(dict(id=[2, 1, 4], g=["猫", None, "x"]))
            yield self.pa.record_batch(dict(id=[3, 5, 6], g=["猫", None, ""]))
            calls.append("end")

        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            frame = ctx.from_batches(batches(), schema={"id": "int64", "g": "utf8"}, streaming=True)
            plan = assign_deterministic_splits(
                ctx, frame, id_column="id", group_column="g", seed="train",
                train_ratio=0.15, val_ratio=0.69,
            )
            self.assertEqual(calls, [])
            result = plan.collect(check=True)
            self.assertEqual(calls, ["begin", "end"])
            self.assertFalse(result.envelope.fallback.attempted)
            self.assertEqual(result.to_arrow().to_pydict(), {
                "id": [2, 1, 4, 3, 5, 6],
                "g": ["猫", None, "x", "猫", None, ""],
                "split": ["train", "validation", "validation", "train", "validation", "test"],
            })

    def test_split_empty_existing_target_cutoffs_and_invalid_controls(self) -> None:
        import shardloom as sl

        data = self.pa.table(dict(id=[1, 2, 3, 4], ts=[None, 1, 2, 3], split=["old"] * 4))
        with sl.context(transport="native") as ctx, sl.context(transport="native") as other:
            frame = ctx.from_arrow_table(data)
            by_time = assign_deterministic_splits(
                ctx, frame, id_column="id", time_column="ts", train_end=1, validation_end=2,
            ).collect(check=True).to_arrow()
            self.assertEqual(by_time.column_names, data.column_names)
            self.assertEqual(by_time.column("split").to_pylist(), ["test", "train", "validation", "test"])
            for ratio, val, expected in ((0, 0, "test"), (1, 0, "train"), (0, 1, "validation")):
                by_key = assign_deterministic_splits(
                    ctx, frame, id_column="id", group_column="ts", train_ratio=ratio, val_ratio=val,
                ).collect(check=True).to_arrow()
                self.assertEqual(by_key.column_names, data.column_names)
                self.assertEqual(by_key.column("split").to_pylist(), [expected] * 4)
            empty = assign_deterministic_splits(
                ctx, ctx.from_arrow_table(data.drop(["split"]).slice(0, 0)), id_column="id", group_column="ts",
            ).collect(check=True).to_arrow()
            self.assertEqual(empty.column_names, data.column_names)
            self.assertEqual(empty.num_rows, 0)
            for invalid in (
                dict(train_ratio=-1), dict(val_ratio=1.1), dict(val_ratio=float("nan")),
                dict(train_ratio=0.8, val_ratio=0.21), dict(train_ratio=True), dict(seed=None),
                dict(split_column="id"), dict(split_column="ts"),
            ):
                with self.subTest(invalid=invalid), self.assertRaises(AIWorkflowBoundaryError):
                    assign_deterministic_splits(ctx, frame, id_column="id", group_column="ts", **invalid)
            with self.assertRaises(AIWorkflowBoundaryError):
                assign_deterministic_splits(other, frame, id_column="id", group_column="ts")
            with self.assertRaises(AIWorkflowBoundaryError):
                assign_deterministic_splits(
                    ctx, frame, id_column="id", time_column="ts", train_end=4, validation_end=2,
                )

    def test_fitting_reduces_once_for_projected_files_and_one_shot_batches(self) -> None:
        import shardloom as sl
        from shardloom.query import LazyFrame

        table = self.pa.table({
            "id": [91, 93, 93, 96, 97, 99],
            "x": [1., 3., None, 9., 12., None],
            "g": ["猫", "red", None, "", "red", "猫"],
            "ignored": [True] * 6,
        })
        path = self.root / "train.parquet"
        self.pq.write_table(table, path, row_group_size=1)
        calls, summaries = [], []
        collect = LazyFrame.collect

        def batches():
            calls.append("begin")
            yield from table.select(["x", "g"]).to_batches(max_chunksize=2)
            calls.append("end")

        def record(frame, *args, **kwargs):
            result = collect(frame, *args, **kwargs)
            summaries.append(result)
            return result

        spec = FeaturePipelineSpec(numeric_columns=("x",), categorical_columns=("g",), impute_strategy="median")
        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            stream = ctx.from_batches(batches(), schema={"x": "float64", "g": "utf8"}, streaming=True)
            with patch.object(LazyFrame, "collect", record):
                disk = FittedFeaturePipeline.fit(ctx, ctx.read_parquet(path), spec)
                self.assertEqual(calls, [])
                live = FittedFeaturePipeline.fit(ctx, stream, spec)
            self.assertEqual(calls, ["begin", "end"])
            self.assertEqual(len(summaries), 2)
            for receipt in summaries:
                self.assertEqual(receipt.to_arrow().num_rows, 1)
            for field in ("projected", "physical_leaf"):
                self.assertEqual(summaries[0].envelope.field_int(f"native_source_demand_{field}_columns"), 2)
            self.assertEqual(disk.input_schema, (("x", "float64"), ("g", "utf8")))
            self.assertEqual(disk.to_dict(), live.to_dict())
            self.assertEqual(live.numeric_params["x"]["impute_value"], 6.0)
            self.assertEqual(live.category_vocabularies["g"], {"": 1, "red": 2, "猫": 3})

    def test_fitting_parameters_match_population_after_imputation(self) -> None:
        import statistics
        import shardloom as sl

        data = {
            "mixed": [2, 9, None, 20, 12, None],
            "odd": [3, 3, 7, 8, 13, None],
            "empty": [None] * 6,
            "full": [8, 2, 5, 7, 1, 3],
            "constant": [8] * 6,
        }
        table = self.pa.table({k: self.pa.array(v, self.pa.int32()) for k, v in data.items()})
        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            frame = ctx.from_arrow_table(table)
            for impute in ("mean", "median", "constant"):
                for scale in ("standard", "minmax", "none"):
                    spec = FeaturePipelineSpec(tuple(data), impute_strategy=impute, impute_constant=-9, scale_strategy=scale)
                    model = FittedFeaturePipeline.fit(ctx, frame, spec)
                    actual = model.transform(ctx, frame).collect(check=True).to_arrow()
                    for name, values in data.items():
                        with self.subTest(impute=impute, scale=scale, name=name):
                            observed = [x for x in values if x is not None]
                            fill = -9.
                            if observed and impute != "constant":
                                fill = (statistics.fmean if impute == "mean" else statistics.median)(observed)
                            complete = [x if x is not None else fill for x in values]
                            center, spread = 0., 1.
                            if scale == "standard":
                                center, spread = statistics.fmean(complete), statistics.pstdev(complete)
                            if scale == "minmax":
                                center, spread = min(complete), max(complete) - min(complete)
                            spread = spread or 1.
                            params = model.numeric_params[name]
                            self.assertAlmostEqual(params["impute_value"], fill)
                            self.assertAlmostEqual(params["center"], center)
                            self.assertAlmostEqual(params["scale"], spread)
                            for got, value in zip(actual.column(name).to_pylist(), complete, strict=True):
                                self.assertAlmostEqual(got, (value - center) / spread)

    def test_fitting_uses_typed_lookups_and_preserves_unrelated_payload(self) -> None:
        from decimal import Decimal
        import shardloom as sl

        pa = self.pa
        source = pa.table({
            "category_id": [10, -2, 10, None],
            "category_position": ["O'Reilly", "", None, "猫"],
            "x": pa.array([Decimal("1.20"), Decimal("-0.20"), None, Decimal("1.20")], pa.decimal128(5, 2)),
            "flag": [False, True, None, True],
            "bin": [b"\xff", None, b"", b"\xff"],
            "zero": pa.array([-0., 0., None, 1.], pa.float32()),
            "absent": pa.array([None] * 4, pa.string()),
        })
        example = pa.table({
            "id": [3, 2, 4, 1],
            "category_id": [10, None, -2, 99],
            "category_position": ["猫", "O'Reilly", None, "new"],
            "x": pa.array([Decimal("-0.20"), Decimal("9.99"), None, Decimal("1.20")], pa.decimal128(5, 2)),
            "flag": [False, None, True, False],
            "bin": [None, b"\xff", b"new", b""],
            "zero": pa.array([0., None, -0., 4.], pa.float32()),
            "absent": ["known?", None, None, "missing"],
            "__cat_category_id": ["a", "b", "c", "d"],
        })
        spec = FeaturePipelineSpec(categorical_columns=tuple(source.column_names))
        with sl.context(transport="native", memory_bytes=128 << 20) as ctx:
            model = FittedFeaturePipeline.fit(ctx, ctx.from_arrow_table(source), spec)
            saved = model.save(self.root / "model.json")
            self.assertEqual(model.category_vocabularies["zero"], {"0.0": 1, "1.0": 2})
            with self.assertRaises(TypeError):
                model.category_vocabularies["flag"]["True"] = 5
        with sl.context(transport="native", memory_bytes=128 << 20) as ctx:
            reopened = FittedFeaturePipeline.load(saved)
            self.assertEqual(model.to_dict(), reopened.to_dict())
            result = reopened.transform(ctx, ctx.from_arrow_table(example)).collect(check=True).to_arrow()
            self.assertEqual(result.column_names, example.column_names)
            self.assertEqual(result.to_pydict(), {
                "id": [3, 2, 4, 1], "category_id": [2, -1, 1, 0], "category_position": [3, 2, -1, 0],
                "x": [1, 0, -1, 2], "flag": [1, -1, 2, 1], "bin": [-1, 2, 0, 1],
                "zero": [1, -1, 1, 0], "absent": [0, -1, -1, 0], "__cat_category_id": ["a", "b", "c", "d"],
            })

    def test_fitting_rejects_invalid_declarations_and_nonfinite_values(self) -> None:
        import shardloom as sl

        for invalid in (
            {}, {"numeric_columns": "n"}, {"numeric_columns": ("x", "x")},
            {"numeric_columns": ["x"], "categorical_columns": ["x"]},
            {"numeric_columns": ("n",), "impute_constant": math.nan},
            {"categorical_columns": ["a"], "unknown_category_id": -1},
            {"categorical_columns": ["a"], "unknown_category_id": 1 << 63},
            {"categorical_columns": ["a"], "unknown_category_id": True},
        ):
            with self.subTest(invalid=invalid), self.assertRaises(AIWorkflowBoundaryError):
                FeaturePipelineSpec(**invalid)
        with sl.context(transport="native", float_policy="extended") as ctx:
            for x in (math.nan, math.inf, -math.inf):
                frame = ctx.from_arrow_table(self.pa.table({"x": [None, x, 1.]}))
                for spec in (
                    FeaturePipelineSpec(("x",), impute_strategy="constant", scale_strategy="none"),
                    FeaturePipelineSpec(("x",), impute_strategy="median"),
                    FeaturePipelineSpec(categorical_columns=("x",)),
                ):
                    with self.subTest(x=x, spec=spec), self.assertRaises(AIWorkflowBoundaryError) as error:
                        FittedFeaturePipeline.fit(ctx, frame, spec)
                    self.assertEqual(error.exception.code, "SL_AI_NONFINITE_FEATURE")

    def test_fitting_keeps_small_terms_in_large_averages(self) -> None:
        import shardloom as sl

        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            source = ctx.from_arrow_table(self.pa.table({
                "floating": [1e16, None, 1., -1e16],
                "integer": [2**62, 1, 2, -(2**62)],
                "constant": [sys.float_info.max] * 4,
            }))
            spec = FeaturePipelineSpec(("floating", "integer", "constant"), scale_strategy="none")
            fitted = FittedFeaturePipeline.fit(ctx, source, spec)
            for name, expected in (("floating", 1/3), ("integer", .75), ("constant", sys.float_info.max)):
                self.assertEqual(fitted.numeric_params[name]["impute_value"], expected)
            self.assertEqual(fitted.transform(ctx, source).collect(check=True).to_arrow()
                             .column("floating").to_pylist(), [1e16, 1/3, 1., -1e16])

    def test_fitting_preserves_a_finite_standard_score_across_opposite_extremes(self) -> None:
        import shardloom as sl

        limit = sys.float_info.max
        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            frame = ctx.from_arrow_table(self.pa.table({"x": [limit, limit, None]}))
            spec = FeaturePipelineSpec(("x",), impute_strategy="constant", impute_constant=-limit)
            fitted = FittedFeaturePipeline.fit(ctx, frame, spec)
            actual = fitted.transform(ctx, frame).collect(check=True).to_arrow().column("x").to_pylist()
            for value, expected in zip(actual, [math.sqrt(.5), math.sqrt(.5), -math.sqrt(2)], strict=True):
                self.assertAlmostEqual(value, expected)

    def test_fitting_empty_training_and_many_categories_use_one_lookup(self) -> None:
        import shardloom as sl
        from shardloom.query import LazyFrame

        pa = self.pa
        table = pa.table({"n": range(4097), "token": pa.array(range(4097), pa.int16())})
        spec = FeaturePipelineSpec(("n",), ("token",), impute_strategy="median", impute_constant=13)
        with sl.context(transport="native", memory_bytes=64 << 20) as ctx:
            empty = FittedFeaturePipeline.fit(ctx, ctx.from_arrow_table(table.slice(0, 0)), spec)
            self.assertEqual(empty.numeric_params["n"], {"impute_value": 13., "center": 13., "scale": 1.})
            self.assertEqual(empty.category_vocabularies["token"], {})
            rows = pa.table({"n": [1, None, 3, 4], "token": pa.array([4096, None, -1, 1], pa.int16())})
            frame = ctx.from_arrow_table(rows)
            model = FittedFeaturePipeline.fit(ctx, ctx.from_arrow_table(table), spec)
            with patch.object(LazyFrame, "join", autospec=True, side_effect=LazyFrame.join) as lookup:
                for fitted, want in ((empty, [0, -1, 0, 0]), (model, [4097, -1, 0, 2])):
                    result = fitted.transform(ctx, frame).collect(check=True).to_arrow()
                    self.assertEqual(result.column("token").to_pylist(), want)
                self.assertEqual(lookup.call_count, 1)
            changed = ctx.from_arrow_table(pa.table({"n": [1], "token": [1]}))
            with self.assertRaises(AIWorkflowBoundaryError) as error:
                model.transform(ctx, changed)
            self.assertEqual(error.exception.code, "SL_AI_FEATURE_SCHEMA")
            with self.assertRaises(AIWorkflowBoundaryError):
                FittedFeaturePipeline.fit(ctx, frame, FeaturePipelineSpec(categorical_columns=("token",), null_category_id=1))

    def test_fitting_reopen_rejects_corrupt_or_lossy_typed_state(self) -> None:
        import json
        import shardloom as sl

        spec = FeaturePipelineSpec(("n",), ("token",))
        with sl.context(transport="native") as ctx:
            frame = ctx.from_arrow_table(self.pa.table({"n": [1, 3], "token": [-1, 128]}))
            model = FittedFeaturePipeline.fit(ctx, frame, spec)
        payloads = []
        for dtype, bad in (
            ("int8", {"128": 1}), ("uint64", {"-1": 1}), ("float32", {"1.000000000001": 1}),
            ("float16", {"70000.0": 1}), ("int64", {"1": 1, "2": 1}), ("int64", {"2": 1, "1": 2}),
            ("bool", {"false": 1}), ("binary", {"ff": 0}), ("decimal128(4,2)", {"100.00": 1}),
            ("decimal128(4,2)", {"0.01": 1, "1.0": 2}), ("utf8", {"\ud800": 1}),
        ):
            payload = model.to_dict()
            payload["input_schema"][1]["type"] = dtype
            payload["category_vocabularies"]["token"] = bad
            payloads.append(payload)
        payloads.extend([
            {**model.to_dict(), "schema_version": "shardloom.ai_fitted_feature_pipeline.v1"},
            {**model.to_dict(), "feature_order": ["token", "n"]},
            {**model.to_dict(), "algorithm_version": "future"},
            {**model.to_dict(), "unrecognized": 1},
        ])
        for value in (0., -1., math.nan, True, math.inf):
            payload = model.to_dict()
            payload["numeric_params"]["n"]["scale"] = value
            payloads.append(payload)
        path = self.root / "invalid.json"
        for raw in [*(json.dumps(p) for p in payloads), '{"spec":{}, "spec":{}}', '{"broken"']:
            with self.subTest(raw=raw), self.assertRaises(AIWorkflowBoundaryError) as error:
                path.write_text(raw, encoding="utf-8")
                FittedFeaturePipeline.load(path)
            self.assertEqual(error.exception.code, "SL_AI_CORRUPT_PIPELINE")

    def test_workload_3_fitted_feature_prep_splits_and_point_in_time_joins(self) -> None:
        import shardloom as sl

        pipeline_path = self.root / "fitted" / "pipeline.json"
        spec = FeaturePipelineSpec(
            numeric_columns=("income", "const_col"),
            categorical_columns=("tier",),
            impute_strategy="mean",
            scale_strategy="standard",
        )

        # Fit ONLY on training split; persist atomically.
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as fit_ctx:
            full_df = fit_ctx.from_arrow_table(
                self.pa.Table.from_pylist(
                    [
                        {"id": 1, "entity": "e1", "ts": 100, "income": 10.0, "const_col": 5.0, "tier": "gold"},
                        {"id": 2, "entity": "e1", "ts": 120, "income": 30.0, "const_col": 5.0, "tier": "silver"},
                        {"id": 3, "entity": "e2", "ts": 130, "income": None, "const_col": 5.0, "tier": "gold"},
                        {"id": 4, "entity": "e3", "ts": 220, "income": 50.0, "const_col": 5.0, "tier": "bronze"},
                    ],
                    schema=self.pa.schema(
                        [
                            self.pa.field("id", self.pa.int64()),
                            self.pa.field("entity", self.pa.string()),
                            self.pa.field("ts", self.pa.int64()),
                            self.pa.field("income", self.pa.float64()),
                            self.pa.field("const_col", self.pa.float64()),
                            self.pa.field("tier", self.pa.string()),
                        ]
                    ),
                )
            )
            group_split = assign_deterministic_splits(fit_ctx, full_df, id_column="id", group_column="entity")
            gs_rows = group_split.collect(check=True).to_arrow().to_pylist()
            e1_splits = {r["split"] for r in gs_rows if r["entity"] == "e1"}
            self.assertEqual(len(e1_splits), 1)

            time_split = assign_deterministic_splits(fit_ctx, full_df, id_column="id", time_column="ts", train_end=150, validation_end=210)
            train_df = time_split.filter(sl.col("split") == "train")
            fitted = FittedFeaturePipeline.fit(fit_ctx, train_df, spec)
            self.assertEqual(fitted.feature_order, ("income", "const_col", "tier"))
            self.assertEqual(fitted.numeric_params["const_col"]["scale"], 1.0)
            fitted.save(pipeline_path)

        # Reopen in a fresh context and apply without refitting (handling nulls and unseen categories).
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as inf_ctx:
            reloaded = FittedFeaturePipeline.load(pipeline_path)
            inf_df = inf_ctx.from_arrow_table(
                self.pa.Table.from_pylist(
                    [
                        {"id": 10, "income": None, "const_col": 5.0, "tier": "platinum"},
                        {"id": 11, "income": 20.0, "const_col": 5.0, "tier": None},
                        {"id": 12, "income": 30.0, "const_col": 5.0, "tier": "gold"},
                    ],
                    schema=self.pa.schema(
                        [
                            self.pa.field("id", self.pa.int64()),
                            self.pa.field("income", self.pa.float64()),
                            self.pa.field("const_col", self.pa.float64()),
                            self.pa.field("tier", self.pa.string()),
                        ]
                    ),
                )
            )
            transformed = reloaded.transform(inf_ctx, inf_df).collect(check=True).to_arrow().to_pylist()
            by_id = {r["id"]: r for r in transformed}
            self.assertEqual(by_id[10]["tier"], reloaded.spec.unknown_category_id)
            self.assertEqual(by_id[11]["tier"], reloaded.spec.null_category_id)
            self.assertEqual(by_id[12]["tier"], reloaded.category_vocabularies["tier"]["gold"])
            # income train mean == (10 + 30 + 20)/3 == 20.0, std == sqrt(((10-20)^2 + (30-20)^2 + 0)/3)
            self.assertAlmostEqual(by_id[10]["income"], 0.0, places=9)
            self.assertAlmostEqual(by_id[10]["const_col"], 0.0, places=9)

            # Point-in-time join: availability_ts prevents late-arriving backfill leakage!
            obs = inf_ctx.from_arrow_table(
                self.pa.Table.from_pylist(
                    [
                        {"entity": "a", "decision_ts": datetime(2026, 1, 10, 0, 0)},
                        {"entity": "a", "decision_ts": datetime(2026, 1, 20, 0, 0)},
                    ],
                    schema=self.pa.schema(
                        [self.pa.field("entity", self.pa.string()), self.pa.field("decision_ts", self.pa.timestamp("us"))]
                    ),
                )
            )
            feats = inf_ctx.from_arrow_table(
                self.pa.Table.from_pylist(
                    [
                        {"entity": "a", "available_ts": datetime(2026, 1, 5, 0, 0), "effective_ts": datetime(2026, 1, 1, 0, 0), "feat": 10},
                        {"entity": "a", "available_ts": datetime(2026, 1, 15, 0, 0), "effective_ts": datetime(2026, 1, 2, 0, 0), "feat": 99},
                    ],
                    schema=self.pa.schema(
                        [
                            self.pa.field("entity", self.pa.string()),
                            self.pa.field("available_ts", self.pa.timestamp("us")),
                            self.pa.field("effective_ts", self.pa.timestamp("us")),
                            self.pa.field("feat", self.pa.int64()),
                        ]
                    ),
                )
            )
            pit_rows = point_in_time_feature_join(
                obs,
                feats,
                entity_column="entity",
                decision_time_column="decision_ts",
                availability_time_column="available_ts",
                effective_time_column="effective_ts",
            ).collect(check=True).to_arrow().to_pylist()
            self.assertEqual([r["d.feat"] for r in pit_rows], [10, 99])

    def test_workload_4_exact_filtered_vector_retrieval_vs_oracle(self) -> None:
        import shardloom as sl

        rows = [
            {"id": 1, "eligible": True, "vec": [1.0, 0.0, 0.0], "media": b"doc1"},
            {"id": 2, "eligible": False, "vec": [1.0, 0.0, 0.0], "media": b"ineligible"},
            {"id": 3, "eligible": True, "vec": [0.8, 0.6, 0.0], "media": b"doc3"},
            {"id": 4, "eligible": True, "vec": [0.8, 0.6, 0.0], "media": b"doc4_tie"},
            {"id": 5, "eligible": True, "vec": [0.0, 0.0, 0.0], "media": b"zero_norm"},
            {"id": 6, "eligible": True, "vec": None, "media": b"null_vec"},
        ]
        q = [1.0, 0.0, 0.0]

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            df = ctx.from_arrow_table(
                self.pa.Table.from_pylist(
                    rows,
                    schema=self.pa.schema(
                        [
                            self.pa.field("id", self.pa.int64()),
                            self.pa.field("eligible", self.pa.bool_()),
                            self.pa.field("vec", self.pa.list_(self.pa.float32(), 3)),
                            self.pa.field("media", self.pa.binary()),
                        ]
                    ),
                )
            )
            for metric in ("cosine", "l2", "dot"):
                res, rep = exact_vector_search(
                    ctx,
                    df,
                    VectorRetrievalSpec(
                        id_column="id",
                        vector_column="vec",
                        query_vector=q,
                        k=3,
                        metric=metric,
                        dimensions=3,
                        eligibility_predicate=sl.col("eligible") == True,
                        payload_columns=("media",),
                    ),
                )
                self.assertTrue(rep["exact"])
                self.assertTrue(rep["eligibility_applied_before_topk"])
                self.assertFalse(rep["late_payload_fetch"])
                self.assertFalse(rep["payload_rejoin"])
                got = res.to_arrow().to_pylist()
                self.assertNotIn(2, [r["id"] for r in got])
                if metric == "cosine":
                    self.assertEqual([r["id"] for r in got], [1, 3, 4])
                    self.assertAlmostEqual(got[0]["score"], 1.0, places=6)
                    self.assertEqual(got[2]["media"], b"doc4_tie")
                elif metric == "l2":
                    self.assertEqual([r["id"] for r in got], [1, 3, 4])
                    self.assertAlmostEqual(got[0]["score"], 0.0, places=6)
                else:
                    self.assertEqual([r["id"] for r in got], [1, 3, 4])

    def test_workload_5_lexical_hybrid_and_compact_int8_evaluation(self) -> None:
        import shardloom as sl

        src = self.root / "corpus.parquet"
        idx_file = self.root / "index" / "bm25.vortex"
        corpus_rows = []
        for i in range(32):
            base_vec = [math.cos(i * 0.2), math.sin(i * 0.2), 0.5, 0.25, -0.3, 0.7, -0.1, 0.4]
            corpus_rows.append(
                {
                    "id": i,
                    "eligible": (i % 5 != 0),
                    "text": "vortex columnar native kernel execution" if i in (1, 7) else f"record document item {i}",
                    "vec": base_vec,
                    "payload": f"p-{i}".encode("utf-8"),
                }
            )
        self.pq.write_table(
            self.pa.Table.from_pylist(
                corpus_rows,
                schema=self.pa.schema(
                    [
                        self.pa.field("id", self.pa.int64()),
                        self.pa.field("eligible", self.pa.bool_()),
                        self.pa.field("text", self.pa.string()),
                        self.pa.field("vec", self.pa.list_(self.pa.float32(), 8)),
                        self.pa.field("payload", self.pa.binary()),
                    ]
                ),
            ),
            src,
        )
        gen = SourceGenerationToken.from_paths([src])

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            df = ctx.read_parquet(src)
            idx = LexicalIndex.build(ctx, df, id_column="id", text_column="text", source_generation=gen)
            idx.save(idx_file)
            reopened = LexicalIndex.load(ctx, idx_file, source_generation=gen)

            eligible_set = {r["id"] for r in corpus_rows if r["eligible"]}
            lex_hits = reopened.search("columnar kernel", k=3, eligible_ids=eligible_set)
            self.assertEqual([h["id"] for h in lex_hits], [1, 7])

            vec_spec = VectorRetrievalSpec(
                id_column="id",
                vector_column="vec",
                query_vector=corpus_rows[1]["vec"],
                k=5,
                metric="cosine",
                dimensions=8,
                eligibility_predicate=sl.col("eligible") == True,
                payload_columns=("payload",),
            )
            h_res, h_rep = hybrid_search(
                ctx,
                df,
                vector_spec=vec_spec,
                lexical_index=reopened,
                lexical_query="vortex kernel",
                fusion="rrf",
                k=3,
            )
            h_rows = h_res.to_arrow().to_pylist()
            self.assertEqual(h_rows[0]["id"], 1)
            self.assertEqual(h_rows[0]["payload"], b"p-1")
            self.assertFalse(h_rep["late_payload_fetch"])
            self.assertFalse(h_rep["payload_rejoin"])

            ev = evaluate_scalar_quantized_retrieval(
                ctx,
                df,
                spec=vec_spec,
                rescore_candidates=10,
            )
            self.assertEqual(ev["schema_version"], "shardloom.ai_compact_vector_evaluation.v2")
            self.assertGreater(ev["compression_ratio"], 1.0)
            self.assertGreaterEqual(ev["recall_at_k_rescored"], ev["recall_at_k_quantized"])
            self.assertFalse(ev["exact_globally"])
            self.assertTrue(ev["rescoring_cannot_recover_omitted_candidates"])
            self.assertFalse(ev["turboquant_upstream_adopted"])
            self.assertFalse(ev["fallback_attempted"])

    def test_mixed_dataset_selective_projection_and_adversarial_edge_cases(self) -> None:
        import shardloom as sl

        pa, _ = self.pa, self.pq
        mixed_schema = pa.schema(
            [
                pa.field("record_id", pa.int64()),
                pa.field("label", pa.int64()),
                pa.field("quality_score", pa.float64()),
                pa.field("eligible", pa.bool_()),
                pa.field("text", pa.string()),
                pa.field("vec", pa.list_(pa.float32(), 8)),
                pa.field("media", pa.binary()),
                pa.field(
                    "model_output",
                    pa.struct(
                        [
                            pa.field("confidence", pa.float64()),
                            pa.field("tags", pa.list_(pa.string())),
                        ]
                    ),
                ),
            ]
        )
        rows = [
            {
                "record_id": i,
                "label": i % 3,
                "quality_score": 0.25 if i % 4 == 0 else 0.85,
                "eligible": i % 2 == 0,
                "text": f"vortex native document {i}",
                "vec": [float((i + j) % 7) * 0.125 + 0.1 for j in range(8)],
                "media": b"\x00\xfe\xed" + f"img-{i}".encode("utf-8"),
                "model_output": {"confidence": 0.9 - (i % 3) * 0.1, "tags": [f"t{i % 2}", "ok"]},
            }
            for i in range(16)
        ]
        src_vtx = self.root / "mixed_ai.vortex"
        filtered_vtx = self.root / "mixed_ai_filtered.vortex"
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=2) as ctx:
            ctx.from_arrow_table(pa.Table.from_pylist(rows, schema=mixed_schema)).write_vortex(src_vtx, check=True)
            vtx_frame = ctx.read_vortex(src_vtx)

            # Ordinary selective projection avoids vector/media/nested columns in schema & result.
            scalar_tbl = ctx.sql(
                "SELECT record_id, label, quality_score FROM src WHERE quality_score >= 0.5 ORDER BY record_id",
                relations={"src": vtx_frame},
            ).collect(check=True).to_arrow()
            self.assertEqual([f.name for f in scalar_tbl.schema], ["record_id", "label", "quality_score"])
            expected_ids = [r["record_id"] for r in rows if r["quality_score"] >= 0.5]
            self.assertEqual(scalar_tbl.column("record_id").to_pylist(), expected_ids)

            # Full mixed-dataset retention & .vortex write/reopen fidelity across vectors, media, and nested Struct/List.
            kept = ctx.sql(
                "SELECT record_id, label, quality_score, eligible, text, vec, media, model_output "
                "FROM src WHERE quality_score >= 0.5 ORDER BY record_id",
                relations={"src": vtx_frame},
            ).collect(check=True)
            ctx.from_arrow_table(kept.to_arrow()).write_vortex(filtered_vtx, check=True)
            reopened = ctx.read_vortex(filtered_vtx).collect(check=True).to_arrow().to_pylist()
            expected_rows = [r for r in rows if r["quality_score"] >= 0.5]
            self.assertEqual(len(reopened), len(expected_rows))
            for actual, expected in zip(reopened, expected_rows):
                self.assertEqual(actual["record_id"], expected["record_id"])
                self.assertEqual(actual["media"], expected["media"])
                self.assertEqual(actual["model_output"], expected["model_output"])
                for av, ev in zip(actual["vec"], expected["vec"]):
                    self.assertAlmostEqual(av, ev, places=5)

            # Empty 0-row inputs succeed cleanly across TypedBatch, StreamingDataset, IndexedDataset, Vector, and Hybrid.
            empty_frame = ctx.from_arrow_table(pa.Table.from_pylist([], schema=mixed_schema))
            empty_spec = TypedBatchSpec(
                feature_columns=("quality_score", "vec"),
                label_columns=("label",),
                id_column="record_id",
                expected_shapes={"vec": (8,)},
            )
            self.assertEqual(list(deliver_typed_batches(empty_frame, empty_spec, batch_size=4)), [])
            with StreamingDataset(lambda: empty_frame, empty_spec, batch_size=4) as empty_stream:
                self.assertEqual(list(empty_stream), [])
            with IndexedDataset(empty_frame, empty_spec) as empty_idx:
                self.assertEqual(len(empty_idx), 0)
                self.assertEqual(empty_idx.take_batch([]).num_rows, 0)
                self.assertEqual(list(empty_idx.iter_epoch_batches(4)), [])
            vec_spec = VectorRetrievalSpec(
                id_column="record_id",
                vector_column="vec",
                query_vector=[0.2] * 8,
                k=3,
                dimensions=8,
                payload_columns=("media", "model_output"),
            )
            empty_vec_res, _ = exact_vector_search(ctx, empty_frame, vec_spec)
            self.assertEqual(empty_vec_res.to_arrow().num_rows, 0)
            empty_lex = LexicalIndex.build(ctx, empty_frame, id_column="record_id", text_column="text")
            empty_hyb_res, _ = hybrid_search(ctx, empty_frame, vector_spec=vec_spec, lexical_index=empty_lex, lexical_query="vortex")
            self.assertEqual(empty_hyb_res.to_arrow().num_rows, 0)

            # Non-empty IndexedDataset empty-take_batch and mutation isolation.
            nonempty_idx = IndexedDataset(vtx_frame.select("record_id", "quality_score", "vec", "label"), TypedBatchSpec(
                feature_columns=("quality_score", "vec"), label_columns=("label",), id_column="record_id", expected_shapes={"vec": (8,)}, writable=True
            ))
            with nonempty_idx:
                self.assertEqual(nonempty_idx.take_batch([]).num_rows, 0)
                b_mut = nonempty_idx.take_batch([2, 0, 2])
                bufs = b_mut.writable_feature_buffers("quality_score")
                bufs[0][0] ^= 0xFF
                b_fresh = nonempty_idx.take_batch([2, 0, 2])
                self.assertAlmostEqual(b_fresh.features["quality_score"].to_pylist()[0], rows[2]["quality_score"])

        # Partial publication failure (injected os.replace error) preserves prior committed state & leaves no temp files.
        pipe_path = self.root / "atomic_pipe.json"
        pipe_path.write_text('{"sentinel": "prior"}\n', encoding="utf-8")
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            fit_tbl = pa.Table.from_pylist([{"id": 1, "x": 10.0, "c": "a"}, {"id": 2, "x": 20.0, "c": "b"}])
            fitted = FittedFeaturePipeline.fit(ctx, ctx.from_arrow_table(fit_tbl), FeaturePipelineSpec(numeric_columns=("x",), categorical_columns=("c",)))
            lex = LexicalIndex.build(
                ctx,
                ctx.from_arrow_table(pa.Table.from_pylist([{"id": 1, "text": "hello"}])),
                id_column="id",
                text_column="text",
            )
            idx_path = self.root / "atomic_lex.vortex"
            idx_path.write_text('{"sentinel": "prior"}\n', encoding="utf-8")
            with patch("os.replace", side_effect=OSError("simulated partial publish abort")):
                with self.assertRaises(OSError):
                    fitted.save(pipe_path)
                with self.assertRaises(OSError):
                    lex.save(idx_path)
        self.assertEqual(pipe_path.read_text(encoding="utf-8"), '{"sentinel": "prior"}\n')
        self.assertEqual(idx_path.read_text(encoding="utf-8"), '{"sentinel": "prior"}\n')
        self.assertEqual(list(self.root.glob(".sl-ai-*")), [])

        # Worker failure in one worker does not break valid execution or corrupt source generation.
        with self.assertRaises(AIWorkflowBoundaryError) as bad_w:
            StreamingDataset(lambda: None, empty_spec, worker_id=2, num_workers=2)
        self.assertEqual(bad_w.exception.code, "SL_AI_INVALID_PARAM")

        # Modification invalidates LexicalIndex source generation too.
        gen_vtx = SourceGenerationToken.from_paths([src_vtx])
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
            lex_gen = LexicalIndex.build(ctx, ctx.read_vortex(src_vtx), id_column="record_id", text_column="text", source_generation=gen_vtx)
        src_vtx.write_bytes(src_vtx.read_bytes() + b"\x00")
        with self.assertRaises(AIWorkflowBoundaryError) as lex_stale:
            lex_gen.search("vortex", k=2)
        self.assertEqual(lex_stale.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")


class AIWorkflowSubprocessReopenTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.native = _load_native()
        cls.pa, cls.pq = _optional_pyarrow()

    def test_real_cli_columnar_batches_preserve_typed_results_and_early_close(self) -> None:
        import shardloom as sl

        binary = os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")
        if not binary:
            client = sl.ShardLoomClient()
            try:
                binary = client.binary_command()[0]
            finally:
                client.close()
        spec = TypedBatchSpec(("value",), ("label",), "id", null_policy="allow")
        data = self.pa.table({"id": [5, 3, 1, 2], "value": [None, 2, 7, 9], "label": [False, True, False, True]})
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "input.parquet"
            self.pq.write_table(data, source)
            with sl.context(transport="subprocess", binary=binary, memory_bytes=128 << 20, max_parallelism=1) as ctx:
                frame = ctx.read_parquet(source).sort("id")
                with self.assertRaisesRegex(ValueError, "columnar"):
                    frame.iter_batches(columnar="yes")
                with frame.iter_batches(batch_rows=3) as ordinary:
                    self.assertEqual(ordinary._wire_format, "json")
                with patch("shardloom._batches.arrow_table_python_rows", side_effect=AssertionError("Python rows")), \
                        patch("shardloom._batches.ResultBatch.__init__", side_effect=AssertionError("JSON batch")):
                    with frame.iter_batches(columnar=True, batch_rows=1) as it:
                        self.assertEqual(it._wire_format, "arrow_ipc")
                        first = next(it)
                        self.assertIsNone(it.report)
                    self.assertEqual(first.to_arrow().to_pydict(), {"id": [1], "value": [7], "label": [False]})
                    batches = list(deliver_typed_batches(frame, spec, batch_size=3))
                    self.assertEqual([batch.num_rows for batch in batches], [3, 1])
                    self.assertEqual(self.pa.Table.from_batches([b.record_batch for b in batches]).to_pydict(),
                                     {"id": [1, 2, 3, 5], "value": [7, 9, 2, None], "label": [False, True, True, False]})
                    self.assertEqual(list(deliver_typed_batches(frame.limit(0), spec)), [])
                    with self.assertRaisesRegex(ShardLoomCommandError, "missing"):
                        list(deliver_typed_batches(frame.limit(0), TypedBatchSpec(("missing",))))
                self.assertFalse(ctx.client._batch_streams)

    def test_tight_memory_spill_refusal_and_separate_process_vortex_reopen(self) -> None:
        import shardloom as sl

        pa = self.pa
        with tempfile.TemporaryDirectory(prefix="shardloom-ai-reopen-") as tmp_dir:
            root = Path(tmp_dir)
            out_vtx = root / "mixed_4k.vortex"
            mixed_schema = pa.schema(
                [
                    pa.field("record_id", pa.int64()),
                    pa.field("label", pa.int64()),
                    pa.field("quality_score", pa.float64()),
                    pa.field("text", pa.string()),
                    pa.field("vec", pa.list_(pa.float32(), 8)),
                    pa.field("media", pa.binary()),
                    pa.field(
                        "model_output",
                        pa.struct(
                            [
                                pa.field("confidence", pa.float64()),
                                pa.field("tags", pa.list_(pa.string())),
                            ]
                        ),
                    ),
                ]
            )
            n_rows = 2048
            table = pa.table(
                {
                    "record_id": pa.array(list(range(n_rows)), type=pa.int64()),
                    "label": pa.array([i % 4 for i in range(n_rows)], type=pa.int64()),
                    "quality_score": pa.array([float(i % 100) / 100.0 for i in range(n_rows)], type=pa.float64()),
                    "text": pa.array([f"sample document {i} vortex" for i in range(n_rows)], type=pa.string()),
                    "vec": pa.array([[float((i + k) % 11) * 0.1 for k in range(8)] for i in range(n_rows)], type=pa.list_(pa.float32(), 8)),
                    "media": pa.array([b"\x00\x01bin-" + str(i).encode("utf-8") for i in range(n_rows)], type=pa.binary()),
                    "model_output": pa.array(
                        [{"confidence": 0.5 + (i % 5) * 0.1, "tags": [f"k{i % 3}", "v1"]} for i in range(n_rows)],
                        type=mixed_schema.field("model_output").type,
                    ),
                },
                schema=mixed_schema,
            )

            # 1. Impossibly tiny memory limit fails deterministically without crashing or fallback.
            with sl.context(transport="native", memory_bytes=512, max_parallelism=1) as tiny_ctx:
                with self.assertRaises(Exception):
                    tiny_ctx.from_arrow_table(table).filter(sl.col("record_id") >= 0).collect(check=True)

            # 2. Bounded memory sort + spill/write to durable .vortex file.
            spill_dir = root / "spill"
            spill_dir.mkdir()
            with sl.context(transport="native", memory_bytes=16 << 20, max_parallelism=2) as ctx:
                sorted_tbl = ctx.sql(
                    "SELECT record_id, label, quality_score, text, vec, media, model_output "
                    "FROM s WHERE quality_score >= 0.5 ORDER BY record_id DESC",
                    relations={"s": ctx.from_arrow_table(table)},
                ).collect(check=True).to_arrow()
                ctx.from_arrow_table(sorted_tbl).write_vortex(out_vtx, check=True)
            expected_count = sorted_tbl.num_rows
            self.assertEqual(expected_count, 1000)

            # 3. Separate fresh Python process reopens the .vortex output and verifies nested/vector/media fidelity.
            child_script = """
import os, sys
from pathlib import Path
lib = os.environ.get("SHARDLOOM_NATIVE_TEST_LIBRARY")
if lib:
    import importlib, importlib.machinery, importlib.util
    importlib.import_module("shardloom")
    spec = importlib.util.spec_from_file_location(
        "shardloom._native", lib,
        loader=importlib.machinery.ExtensionFileLoader("shardloom._native", lib),
    )
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
import shardloom as sl
vtx_path = Path(sys.argv[1])
expected_count = int(sys.argv[2])
with sl.context(transport="native", memory_bytes=32 << 20, max_parallelism=1) as ctx:
    got = ctx.read_vortex(vtx_path).collect(check=True).to_arrow()
assert got.num_rows == expected_count, (got.num_rows, expected_count)
first = got.slice(0, 1).to_pylist()[0]
assert first["record_id"] == 1999
assert first["media"] == b"\\x00\\x01bin-1999"
assert first["model_output"] == {"confidence": 0.9, "tags": [f"k{1999 % 3}", "v1"]}
assert len(first["vec"]) == 8
"""
            env = os.environ.copy()
            in_source_checkout = SRC.resolve() in Path(sl.__file__).resolve().parents
            if in_source_checkout:
                env["PYTHONPATH"] = str(SRC)
            cmd = [sys.executable, *([] if in_source_checkout else ["-I"]), "-c", child_script, str(out_vtx), str(expected_count)]
            completed = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
            self.assertEqual(completed.returncode, 0, completed.stderr or completed.stdout)


if __name__ == "__main__":
    unittest.main()
