# SPDX-License-Identifier: Apache-2.0
"""Offline optional-client proof. Run with python -I against a freshly installed native wheel."""

from __future__ import annotations

from contextlib import closing
from pathlib import Path
import sys
import tempfile
import unittest

import datasets
import pyarrow as pa
import pyarrow.parquet as pq
import torch
from torch.utils.data import DataLoader

import shardloom as sl
from shardloom import _native, ai


SPEC = ai.TypedBatchSpec(("x",), ("label",), "id")
EXPECTED = {"id": [1, 1, 2, 3], "x": [35, 45, 72, 76], "label": [30, 40, 70, 70]}


class FilePlan:
    """A serializable declaration. Only the process consuming it opens the native plan."""

    def __init__(self, directory: Path):
        self.directory = directory
        self.context = None
        self.calls = 0

    def __call__(self):
        self.calls += 1
        # The same factory must not run in each DataLoader worker. A second
        # producer is observable even if the caller discarded its batches.
        with (self.directory / "producer").open("x") as created:
            created.write(str(self.calls))
        self.context = sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1)
        return joined(self.context, self.directory)

    def __del__(self):
        if self.context is not None:
            self.context.close()


def joined(ctx, root):
    return ctx.sql(
        "SELECT r.id AS id, r.cost + d.y AS x, d.y AS label FROM src r "
        "JOIN dim d ON r.k = d.k WHERE r.cost > 0 ORDER BY r.id, d.y",
        relations={"src": ctx.read_parquet(root / "rows.parquet"), "dim": ctx.read_parquet(root / "dim.parquet")},
    )


def from_batches(batches):
    return pa.Table.from_batches([batch.record_batch for batch in batches]).to_pydict()


class InstalledClients(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not sys.flags.isolated or not __debug__:
            raise RuntimeError("use python -I without optimization to test the installed distribution")
        for module in (sl, _native, pa, torch, datasets):
            if Path(sys.prefix).resolve() not in Path(module.__file__).resolve().parents:
                raise RuntimeError(f"{module.__name__} must come from the isolated test environment")
        print(f"ShardLoom {sl.__version__}, PyArrow {pa.__version__}, "
              f"torch {torch.__version__}, datasets {datasets.__version__}", flush=True)
        torch.set_num_threads(1)

    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="shardloom-optional-handoff-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        pq.write_table(pa.table({"id": [2, 4, 1, 3], "k": [2, 1, 1, 2], "cost": [2, 0, 5, 6]}),
                       self.root / "rows.parquet")
        pq.write_table(pa.table({"k": [1, 1, 2], "y": [30, 40, 70]}), self.root / "dim.parquet")
        self.ctx = sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1)
        self.addCleanup(self.ctx.close)
        self.frame = joined(self.ctx, self.root)

    def test_hf_native_join_keeps_duplicate_ids_labels_and_empty_schema(self):
        with ai.StreamingDataset(lambda: self.frame, SPEC, batch_size=2) as ds:
            data = ai.as_hf_iterable_dataset(ds)
            self.assertIsInstance(data, datasets.IterableDataset)
            for size in (1, 3, 12):
                tables = list(data.iter(batch_size=size))
                self.assertTrue(all(isinstance(t, pa.Table) for t in tables))
                self.assertEqual(pa.concat_tables(tables).to_pydict(), EXPECTED)
            tensors = next(data.with_format("torch").iter(batch_size=4))
            self.assertEqual({key: col.tolist() for key, col in tensors.items()}, EXPECTED)
        with ai.StreamingDataset(lambda: self.frame.limit(0), SPEC, batch_size=3) as empty:
            self.assertEqual(list(ai.as_hf_iterable_dataset(empty).iter(batch_size=2)), [])

    def test_hf_early_close_and_stream_error_restore_demand(self):
        with ai.StreamingDataset(lambda: self.frame, SPEC, batch_size=1) as ds:
            with closing(ai.as_hf_iterable_dataset(ds).iter(batch_size=1)) as it:
                first = next(it)
            self.assertEqual(first.to_pydict(), {key: values[:1] for key, values in EXPECTED.items()})
            self.assertFalse(self.ctx.client._batch_streams)
            self.assertEqual(from_batches(ds), EXPECTED)
        with ai.StreamingDataset(lambda: self.frame, ai.TypedBatchSpec(("absent",))) as bad:
            from shardloom.errors import ShardLoomCommandError

            with self.assertRaisesRegex(ShardLoomCommandError, "absent"):
                list(ai.as_hf_iterable_dataset(bad).iter(batch_size=1))
        self.assertFalse(self.ctx.client._batch_streams)

    def test_torch_stream_is_prebatched_and_retains_cpu_ownership(self):
        with ai.StreamingDataset(lambda: self.frame, SPEC, batch_size=3) as ds:
            loader = DataLoader(ai.as_torch_iterable_dataset(ds), batch_size=None)
            batches = list(loader)
            self.assertEqual([b.num_rows for b in batches], [3, 1])
            self.assertEqual(from_batches(batches), EXPECTED)
            self.assertTrue(all(not (b.python_rows_constructed or b.fallback_attempted
                                     or b.external_engine_invoked) for b in batches))
        self.ctx.close()
        tensor = torch.tensor(batches[0].features["x"].to_numpy())
        tensor[0] = 0
        self.assertEqual(batches[0].features["x"].to_pylist(), EXPECTED["x"][:3])

    def test_spawned_workers_do_not_rerun_the_same_stream(self):
        with ai.StreamingDataset(FilePlan(self.root), SPEC, batch_size=3) as ds:
            loader = DataLoader(ai.as_torch_iterable_dataset(ds), batch_size=None,
                                num_workers=2, multiprocessing_context="spawn", timeout=60)
            self.assertEqual(from_batches(loader), EXPECTED)
        self.assertEqual((self.root / "producer").read_text(), "1")

    def test_torch_indexed_repeated_samples_after_source_release(self):
        with ai.IndexedDataset(self.frame, SPEC) as ds:
            self.ctx.close()
            (self.root / "rows.parquet").unlink()
            (self.root / "dim.parquet").unlink()
            for workers in (0, 2):
                options = {"multiprocessing_context": "spawn", "timeout": 60} if workers else {}
                loader = DataLoader(ai.as_torch_map_dataset(ds), batch_size=None, num_workers=workers,
                                    sampler=[[2, 1, 2], [0], [3, 1]], **options)
                order = [2, 1, 2, 0, 3, 1]
                self.assertEqual(from_batches(loader), {k: [v[i] for i in order] for k, v in EXPECTED.items()})

    def test_torch_failure_stays_a_failure(self):
        with ai.IndexedDataset(self.frame, SPEC) as ds:
            loader = DataLoader(ai.as_torch_map_dataset(ds), batch_size=None, sampler=[9], num_workers=1,
                                multiprocessing_context="spawn", timeout=60)
            with self.assertRaisesRegex((RuntimeError, ai.AIWorkflowBoundaryError), "out of range"):
                list(loader)

    def test_nullable_slice_identity_and_torch_mutation(self):
        vectors = pa.array([[90, 91], None, [1, 2], [3, 4], [98, 99]], type=pa.large_list(pa.int32()))
        data = pa.table({"id": range(5), "x": vectors, "label": range(10, 15)}).slice(1, 3)
        spec = ai.TypedBatchSpec(("x",), ("label",), "id", expected_shapes={"x": (2,)},
                                 writable=True, null_policy="drop_rows")
        with ai.StreamingDataset(lambda: data, spec, batch_size=2) as ds:
            batch, = DataLoader(ai.as_torch_iterable_dataset(ds), batch_size=None)
            values = batch.features["x"].values
            tensor = torch.frombuffer(values.buffers()[1], dtype=torch.int32).reshape(2, 2)
            self.assertEqual(tensor.tolist(), [[1, 2], [3, 4]])
            tensor[0, 0] = 12
            self.assertEqual(batch.features["x"].to_pylist(), [[12, 2], [3, 4]])
            self.assertEqual(data["x"].to_pylist(), [None, [1, 2], [3, 4]])
            tables = list(ai.as_hf_iterable_dataset(ds).iter(batch_size=2))
            self.assertEqual(pa.concat_tables(tables).to_pydict(),
                             {"id": [2, 3], "x": [[1, 2], [3, 4]], "label": [12, 13]})


if __name__ == "__main__":
    unittest.main(verbosity=2)
