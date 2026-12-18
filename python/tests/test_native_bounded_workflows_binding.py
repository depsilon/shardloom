# SPDX-License-Identifier: Apache-2.0
"""Bounded diagnostics must describe and write the exact same typed rows."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class NativeBoundedWorkflows(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import pyarrow as pa
        import shardloom as sl
        cls.sl, cls.pa = sl, pa

    def setUp(self):
        process = patch("subprocess.Popen", side_effect=AssertionError("external execution"))
        process.start()
        self.addCleanup(process.stop)
        directory = tempfile.TemporaryDirectory(prefix="shardloom-bounded-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.ctx = self.sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(self.ctx.close)

    def inputs(self):
        import pyarrow.parquet as parquet
        entries = self.pa.table({
            "id": [1, 2, 3, 4, 5, 6, 7],
            "label": ["ok", None, "bad", "bad", None, "ok", "unseen"],
        })
        pq, ipc = self.root / "data.parquet", self.root / "data.arrow"
        parquet.write_table(entries, pq, row_group_size=2)
        with self.pa.OSFile(str(ipc), "wb") as output, self.pa.ipc.new_file(output, entries.schema) as writer:
            writer.write_table(entries, max_chunksize=3)
        source = self.ctx.read_parquet(pq)
        outputs = {ext: self.root / f"data.{ext}" for ext in ("vortex", "avro", "orc", "json", "jsonl")}
        source.fanout(outputs, check=True)
        return (source, *(self.ctx.read(path) for path in outputs.values()), self.ctx.read_arrow_ipc(ipc),
                self.ctx.from_rows(entries.to_pylist()),
                self.ctx.sql("SELECT * FROM items", relations={"items": source}))

    def test_summary_aliases_use_visible_rows_after_projection_offset_and_filter(self):
        for frame in self.inputs():
            with self.subTest(source=frame.source.source_format):
                view = frame.sort("id").limit(5, offset=1).filter("id <> 5").select("label")
                self.assertEqual(view.nunique("label").collect(check=True).to_rows(), ({"unique_count": 2},))
                self.assertEqual(view.value_counts("label").collect(check=True).to_rows(), (
                    {"label": "bad", "rows": 2}, {"label": "ok", "rows": 1},
                ))
                actual = view.value_counts("label", dropna=False, sort=False).collect(check=True)
                self.assertCountEqual(actual.to_rows(), (
                    {"label": None, "rows": 1}, {"label": "bad", "rows": 2}, {"label": "ok", "rows": 1},
                ))
                self.assertFalse(actual.fallback_attempted)

    def test_quarantine_writes_only_the_inspected_rows_once(self):
        from shardloom.query import Result

        for index, frame in enumerate(self.inputs()):
            with self.subTest(source=frame.source.source_format):
                exports = []
                export = Result.result_rows.fget

                def counted(result):
                    exports.append(id(result))
                    return export(result)

                target = self.root / f"bad-{index}.vortex"
                with patch.object(Result, "result_rows", property(counted)):
                    report = frame.limit(3).quarantine(target, "not_null:label", limit=2, check=True)
                    self.assertEqual(report.rows, ({"id": 2, "label": None},))
                    self.assertEqual(report.row_count, 2)
                    self.assertEqual(report.quality_report.checks[0].failing_row_count, 1)
                    self.assertEqual(len(exports), 1)
                self.assertEqual(report.quarantine_status, "written")
                self.assertFalse(report.fallback_attempted)
                self.assertEqual(self.ctx.read_vortex(target).collect(check=True).to_rows(), report.rows)

    def test_one_shot_quarantine_uses_one_classification_across_chunks(self):
        calls = []
        n = 4_351
        rows = [{"id": i, "label": "ok" if i % 4 else None, "payload": 2**54 + i} for i in range(n)]

        def producer():
            calls.append(1)
            self.assertEqual(len(calls), 1)
            for start in range(0, n, 129):
                yield rows[start:start + 129]

        frame = self.ctx.from_batches(producer, streaming=True,
                                      schema={"id": "int64", "label": "utf8", "payload": "int64"})
        target = self.root / "selected.arrow"
        report = frame.limit(n - 101, offset=71).quarantine(
            target, "not_null:label", "regex:label:^(?=ok)ok$", limit=n, check=True)
        expected = tuple(row for row in rows[71:-30] if row["label"] is None)
        self.assertEqual(calls, [1])
        self.assertEqual(report.rows, expected)
        self.assertEqual([c.failing_row_count for c in report.quality_report.checks], [len(expected)] * 2)
        self.assertEqual(report.quarantine_status, "written")
        with self.pa.ipc.open_file(target) as reader:
            self.assertEqual(reader.read_all().to_pylist(), list(expected))

    def test_unsupported_and_empty_selections_do_not_open_a_sink(self):
        source = self.ctx.from_rows([{"v": 1}, {"v": 1}, {"v": 2}])
        target = self.root / "absent.vortex"
        duplicates = source.quarantine(target, "unique:v", check=True)
        self.assertEqual(duplicates.rows, ({"v": 1}, {"v": 1}))
        self.assertEqual(duplicates.quality_report.checks[0].failing_row_count, 1)
        self.assertEqual(duplicates.quarantine_status, "not_emitted_non_pushdown_check")
        clean = source.quarantine(target, "not_null:v", check=True)
        self.assertEqual(clean.quarantine_status, "not_emitted_no_quarantine_rows")
        missing = source.quarantine(target, "not_null:other", check=True)
        self.assertEqual(missing.quarantine_status, "not_emitted_non_pushdown_check")
        self.assertEqual(missing.quarantined_row_count, 3)
        self.assertFalse(target.exists())

    def test_summary_aliases_do_not_ignore_unsupported_options(self):
        from shardloom.query import UnsupportedWorkflowOperationReport

        frame = self.ctx.from_rows([{"a": 1, "b": 2}])
        for result in (frame.nunique("a", dropna=False), frame.nunique("a", "b"),
                       frame.value_counts("b", ascending=True), frame.value_counts("b", normalize=True)):
            self.assertIsInstance(result, UnsupportedWorkflowOperationReport)

    def test_rejected_destination_keeps_its_diagnostic(self):
        check_existing_destination(self, self.ctx, self.root)


def check_existing_destination(test, ctx, root):
    from shardloom.errors import ShardLoomCommandError

    frame = ctx.from_rows([{"id": 1, "v": "ok"}, {"id": 2, "v": None}])
    target = root / "protected.arrow"
    target.write_bytes(b"keep")
    report = frame.quarantine(target, "not_null:v", check=False)
    test.assertEqual(report.rows, ({"id": 2, "v": None},))
    test.assertEqual(report.quarantine_status, "write_failed")
    test.assertEqual(report.sink_report.status, "error")
    test.assertFalse(report.write_io)
    test.assertFalse(report.fallback_attempted)
    test.assertFalse(report.result_replay_verified)
    with test.assertRaises(ShardLoomCommandError):
        frame.quarantine(target, "not_null:v", check=True)
    test.assertEqual(target.read_bytes(), b"keep")


class ProcessBoundedWorkflows(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        _load_native()

    def test_process_delivery_uses_completed_typed_rows_after_source_disappears(self):
        import pyarrow as pa
        import pyarrow.parquet as parquet
        import shardloom as sl
        from shardloom import _workflow_quality

        with tempfile.TemporaryDirectory(prefix="shardloom-process-") as directory, sl.context(
            transport="subprocess", binary=os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY"),
            memory_bytes=128 << 20, max_parallelism=1,
        ) as ctx:
            root = Path(directory)
            check_existing_destination(self, ctx, root)
            rows = [{"id": 2**54 + i, "label": label}
                    for i, label in enumerate(("ok", None, "ok", None, "unseen"))]
            source = root / "sample.parquet"
            inspect = _workflow_quality.inspect_sample

            def remove_after_collect(workflow, result):
                sample = inspect(workflow, result)
                source.unlink()
                return sample

            for index in range(5):
                parquet.write_table(pa.Table.from_pylist(rows), source, row_group_size=2)
                file = ctx.read_parquet(source)
                frame = (file, file.limit(3), ctx.from_rows(rows), file.sort("id"),
                         ctx.sql(f"SELECT * FROM '{source}'"))[index]
                with self.subTest(index=index):
                    target = root / f"bad-{index}.vortex"
                    with patch.object(_workflow_quality, "inspect_sample", side_effect=remove_after_collect) as audited:
                        report = frame.quarantine(target, "not_null:label", limit=2, check=True)
                    audited.assert_called_once()
                    self.assertEqual(report.rows, (rows[1],))
                    self.assertEqual(report.quarantine_status, "written")
                    self.assertFalse(report.fallback_attempted)
                    self.assertEqual(ctx.read_vortex(target).collect(check=True).to_rows(), report.rows)
