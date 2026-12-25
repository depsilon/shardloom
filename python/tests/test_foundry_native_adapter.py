# SPDX-License-Identifier: Apache-2.0
"""Contract and real native integration tests for shardloom.foundry."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "python" / "src"
if importlib.util.find_spec("shardloom") is None and str(SRC) not in sys.path:
    sys.path.append(str(SRC))

from shardloom.errors import ShardLoomCommandError, ShardLoomError
from shardloom.execution_resources import (
    ExecutionResourceLimits,
    ShardLoomResourceConfigurationError,
)
from shardloom.foundry import (
    FoundryBoundaryError,
    FoundryInputSpec,
    FoundryOutputSpec,
    FoundryRoute,
    IncrementalAggregateSpec,
    IncrementalCheckpointStore,
    execute_foundry_transform,
    execute_incremental_aggregate_transform,
    map_foundry_resources,
    redact_sensitive_text,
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
            raise AssertionError(f"pyarrow is required for integration suite: {error}") from error
        raise unittest.SkipTest("optional pyarrow is not installed") from error
    return pa, pq


class _MockArrowInput:
    def __init__(self, table, *, rid="ri.foundry.main.dataset.arrow", branch="master", tx="tx-1"):
        self._table = table
        self.rid = rid
        self.branch = branch
        self.end_transaction_rid = tx

    def arrow(self):
        return self._table


class _MockPathInput:
    def __init__(self, path: Path, *, rid="ri.foundry.main.dataset.path", branch="master", tx="tx-1"):
        self._path = path
        self.rid = rid
        self.branch = branch
        self.end_transaction_rid = tx

    def path(self):
        return self._path


class _MockFilesystem:
    def __init__(self, root: Path):
        self._root = root

    def ls(self):
        out = []
        for entry in sorted(self._root.rglob("*")):
            if entry.is_file():
                out.append(entry.relative_to(self._root).as_posix())
        return out

    def open(self, relpath: str, mode: str = "rb"):
        target = self._root / relpath
        target.parent.mkdir(parents=True, exist_ok=True)
        return target.open(mode)


class _MockFilesystemInput:
    def __init__(self, root: Path, *, rid="ri.foundry.main.dataset.fs", branch="master", tx="tx-1"):
        self._root = root
        self.rid = rid
        self.branch = branch
        self.end_transaction_rid = tx

    def filesystem(self):
        return _MockFilesystem(self._root)


class _MockArrowOutput:
    def __init__(
        self,
        dest_file: Path,
        *,
        rid="ri.foundry.main.dataset.out",
        branch="master",
        fail_on_write: Exception | None = None,
    ):
        self.dest_file = dest_file
        self.rid = rid
        self.branch = branch
        self.mode_history: list[str] = []
        self.write_calls = 0
        self.fail_on_write = fail_on_write
        self.last_table = None

    def set_mode(self, mode: str) -> None:
        self.mode_history.append(mode)

    def write_table(self, table) -> None:
        self.write_calls += 1
        if self.fail_on_write is not None:
            raise self.fail_on_write
        import pyarrow.parquet as pq

        self.dest_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.dest_file.with_suffix(".tmp.parquet")
        pq.write_table(table, tmp)
        tmp.replace(self.dest_file)
        self.last_table = table


class _MockPathContextOutput:
    def __init__(self, dest_dir: Path, *, rid="ri.foundry.main.table.iceberg", branch="master"):
        self.dest_dir = dest_dir
        self.rid = rid
        self.branch = branch
        self.modes: list[str] = []
        self.committed = 0
        self._pending_dir: Path | None = None
        self._seq = 0

    def set_mode(self, mode: str) -> None:
        self.modes.append(mode)

    @contextmanager
    def path_for_write_table(self):
        self._seq += 1
        staging = self.dest_dir.parent / f".tx-staging-{self.dest_dir.name}-{self._seq}"
        shutil.rmtree(staging, ignore_errors=True)
        staging.mkdir(parents=True, exist_ok=True)
        self._pending_dir = staging
        try:
            yield staging
        except BaseException:
            self._pending_dir = None
            shutil.rmtree(staging, ignore_errors=True)
            raise

    def commit(self) -> None:
        if self._pending_dir is None:
            raise RuntimeError("no staged transaction directory to commit")
        staging = self._pending_dir
        self._pending_dir = None
        try:
            self.dest_dir.mkdir(parents=True, exist_ok=True)
            for staged in sorted(staging.glob("*.parquet")):
                tmp = self.dest_dir / f".tmp-{staged.name}"
                shutil.copyfile(staged, tmp)
                tmp.replace(self.dest_dir / staged.name)
            self.committed += 1
        finally:
            shutil.rmtree(staging, ignore_errors=True)


class _MockVortexFsOutput:
    def __init__(self, dest_dir: Path, *, rid="ri.foundry.main.dataset.vortex"):
        self.dest_dir = dest_dir
        self.rid = rid
        self.branch = "master"

    def filesystem(self):
        return _MockFilesystem(self.dest_dir)


class _MockModeAwareIcebergInput:
    """Mock TableInput/IcebergInput supporting mode=('current'|'added'|'previous')."""

    provides_resolved_snapshot = True

    def __init__(self, *, current_dir: Path, added_dir: Path | None = None, previous_dir: Path | None = None, rid="ri.iceberg.tbl.1"):
        self._paths = {"current": current_dir, "added": added_dir, "previous": previous_dir}
        self.rid = rid
        self.branch = "master"

    def path(self, mode: str = "current") -> Path:
        selected = self._paths.get(mode)
        if selected is None:
            raise FileNotFoundError(f"no path staged for mode={mode!r}")
        return selected


class FoundryAdapterContractTests(unittest.TestCase):
    def test_foundry_import_stays_lazy_and_clean(self) -> None:
        script = r"""
import sys
import shardloom as sl
root_dir = dir(sl)
import shardloom.foundry as foundry
assert dir(sl) == root_dir, "importing shardloom.foundry altered top-level dir(shardloom)"
for forbidden in (
    "shardloom._native",
    "shardloom.native",
    "shardloom._native_backend",
    "shardloom.context",
    "shardloom.query",
    "pyarrow",
    "numpy",
    "pandas",
):
    assert forbidden not in sys.modules, f"unexpected eager import: {forbidden}"
assert hasattr(foundry, "execute_foundry_transform")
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

    def test_resource_mapping_reserves_headroom_and_rejects_invalid_allocations(self) -> None:
        profile = map_foundry_resources(
            container_memory_gb=16,
            max_parallelism=4,
            python_headroom_fraction=0.25,
            limits=ExecutionResourceLimits(memory_bytes=16 << 30, max_parallelism=8),
        )
        self.assertEqual(profile.container_memory_bytes, 16 << 30)
        self.assertEqual(profile.reserved_headroom_bytes, 4 << 30)
        self.assertEqual(profile.engine_memory_bytes, 12 << 30)
        self.assertFalse(profile.engine_credit_is_container_ceiling)
        self.assertEqual(profile.execution_resources.memory_origin, "platform")
        self.assertEqual(profile.execution_resources.parallelism_origin, "platform")

        with self.assertRaises(ShardLoomResourceConfigurationError):
            map_foundry_resources(container_memory_gb=True, max_parallelism=2)  # type: ignore[arg-type]
        with self.assertRaises(ShardLoomResourceConfigurationError):
            map_foundry_resources(container_memory_bytes=128 << 20, max_parallelism=True)  # type: ignore[arg-type]
        with self.assertRaises(ShardLoomResourceConfigurationError):
            map_foundry_resources(
                container_memory_bytes=256 << 20,
                max_parallelism=2,
                python_headroom_bytes=256 << 20,
            )
        with self.assertRaises(ShardLoomResourceConfigurationError):
            map_foundry_resources(
                container_memory_gb=8,
                max_parallelism=2,
                limits=ExecutionResourceLimits(memory_bytes=4 << 30),
            )

    def test_boundary_and_security_rejections_and_credential_redaction(self) -> None:
        dummy = object()
        for external_kind in ("virtual_table", "external_pushdown", "snowflake", "databricks", "bigquery"):
            with self.assertRaises(FoundryBoundaryError) as ctx_err:
                FoundryInputSpec(alias="src", handle=dummy, resource_kind=external_kind)
            self.assertEqual(ctx_err.exception.code, "SL_FOUNDRY_UNSUPPORTED_RESOURCE")
            self.assertFalse(ctx_err.exception.fallback_attempted)
            self.assertFalse(ctx_err.exception.external_engine_invoked)

        with self.assertRaises(FoundryBoundaryError) as rm_err:
            FoundryInputSpec(alias="src", handle=dummy, read_mode="changelog")
        self.assertEqual(rm_err.exception.code, "SL_FOUNDRY_UNSUPPORTED_READ_MODE")

        with self.assertRaises(FoundryBoundaryError) as wm_err:
            FoundryOutputSpec(handle=dummy, write_mode="changelog")
        self.assertEqual(wm_err.exception.code, "SL_FOUNDRY_UNSUPPORTED_WRITE_MODE")

        with self.assertRaises(FoundryBoundaryError) as op_err:
            IncrementalAggregateSpec(
                source_rid="ri.tbl.1",
                group_by=("k",),
                retracted_operators=("min",),
            )
        self.assertEqual(op_err.exception.code, "SL_INCREMENTAL_UNSUPPORTED_OPERATOR")

        # Naive added + replace aggregate without checkpoint fails explicitly.
        res = map_foundry_resources(container_memory_bytes=128 << 20, max_parallelism=1)
        with self.assertRaises(FoundryBoundaryError) as mode_err:
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec(alias="cur", handle=dummy),
                added_input=FoundryInputSpec(alias="add", handle=dummy, read_mode="added"),
                output=FoundryOutputSpec(handle=dummy, write_mode="replace"),
                spec=IncrementalAggregateSpec(source_rid="ri.tbl.1", group_by=("k",)),
                checkpoint_store=None,
                resources=res,
                current_transaction_rid="tx-2",
            )
        self.assertEqual(mode_err.exception.code, "SL_INCREMENTAL_INVALID_MODE")

        # Permission error + secret redaction check.
        raw_secret = "Bearer eyJ.super.secret token=abc123xyz https://svc:topsecret@foundry.internal/api"
        redacted = redact_sensitive_text(raw_secret)
        self.assertNotIn("eyJ.super.secret", redacted)
        self.assertNotIn("abc123xyz", redacted)
        self.assertNotIn("topsecret", redacted)
        self.assertIn("[REDACTED]", redacted)

        class _DeniedInput:
            def path(self):
                raise PermissionError("access denied with Bearer secret-token-999 and api_key=key42")

        with tempfile.TemporaryDirectory(prefix="shardloom-foundry-deny-") as tmp:
            err = FoundryBoundaryError("SL_TEST", "dummy")
            _ = err
            with self.assertRaises(FoundryBoundaryError) as denied_err:
                execute_foundry_transform(
                    inputs=[FoundryInputSpec(alias="src", handle=_DeniedInput())],
                    output=FoundryOutputSpec(handle=_MockArrowOutput(Path(tmp) / "out.parquet")),
                    resources=map_foundry_resources(
                        container_memory_bytes=128 << 20,
                        max_parallelism=1,
                        spill_dir=Path(tmp) / "spill",
                    ),
                    sql="SELECT * FROM src",
                )
            msg = str(denied_err.exception)
            self.assertNotIn("secret-token-999", msg)
            self.assertNotIn("key42", msg)
            self.assertIn("access denied", msg)


class FoundryNativeAdapterIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.native = _load_native()
        cls.pa, cls.pq = _optional_pyarrow()

    def setUp(self) -> None:
        popen_patch = patch("subprocess.Popen", side_effect=AssertionError("external subprocess prohibited"))
        popen_patch.start()
        self.addCleanup(popen_patch.stop)
        tmp = tempfile.TemporaryDirectory(prefix="shardloom-foundry-native-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.resources = map_foundry_resources(
            container_memory_bytes=128 << 20,
            max_parallelism=2,
            spill_dir=self.root / "job_spill",
        )

    def test_explicit_input_mode_requires_support_and_binds_the_view_once(self) -> None:
        events = []
        table = self.pa.table({"k": ["added"], "n": [7]})

        class SnapshotOnly:
            def arrow(self):
                events.append("snapshot")
                return table

        class Files:
            def filesystem(inner, mode="added"):
                events.append(mode)
                return _MockFilesystem(self.root / mode)

        for mode in ("added", "previous"):
            with self.subTest(mode=mode), self.assertRaises(FoundryBoundaryError) as refused:
                execute_foundry_transform(
                    inputs=[FoundryInputSpec("src", SnapshotOnly(), read_mode=mode)],
                    output=FoundryOutputSpec(_MockArrowOutput(self.root / "never.parquet")),
                    resources=self.resources, sql="SELECT * FROM src",
                )
            self.assertEqual(refused.exception.code, "SL_FOUNDRY_UNSUPPORTED_READ_MODE")
        self.assertEqual(events, [])
        (self.root / "added").mkdir()
        self.pq.write_table(table, self.root / "added" / "part.parquet")
        output = _MockArrowOutput(self.root / "added.parquet")
        execute_foundry_transform(
            inputs=[FoundryInputSpec("src", Files(), read_mode="added")],
            output=FoundryOutputSpec(output), resources=self.resources, sql="SELECT * FROM src",
        )
        self.assertEqual(events, ["added"])
        self.assertEqual(output.last_table.to_pylist(), table.to_pylist())

    def test_parquet_property_handoff_uses_one_file_finalization_and_no_table_read(self) -> None:
        target = self.root / "for-publication"
        target.mkdir()
        calls = []
        class Output:
            def set_mode(self, mode):
                calls.append(mode)

            @property
            def path_for_write_table(self):
                calls.append("path")
                return target

            def write_table(self, data):
                calls.append(data)

        src = self.pa.table({"k": ["x", "y"], "v": [1, 2]})
        with patch.object(self.pq, "read_table", side_effect=AssertionError("unbounded readback")), \
                patch.object(self.pq, "ParquetFile", side_effect=AssertionError("duplicate footer read")):
            report = execute_foundry_transform(
                inputs=[FoundryInputSpec("src", _MockArrowInput(src))],
                output=FoundryOutputSpec(Output()), resources=self.resources,
                sql="SELECT k, v FROM src",
            )
        self.assertEqual(calls, ["replace", "path", target])
        self.assertEqual(report.output["row_count"], 2)
        self.assertEqual(report.output["commit_status"], "handed_to_host")
        self.assertEqual([f["name"] for f in report.output["schema_fields"]], ["k", "v"])
        self.assertEqual(self.pq.read_table(target).to_pylist(), src.to_pylist())
        self.assertTrue(report.scratch_cleaned)

    def test_rejected_property_finalization_removes_only_our_staged_file(self) -> None:
        target = self.root / "unsent"
        target.mkdir()
        class Fails:
            path_for_write_table = target

            def write_table(self, data):
                raise OSError("host finalization failed")

        with self.assertRaises(FoundryBoundaryError) as error:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", _MockArrowInput(self.pa.table({"k": [1]})))],
                output=FoundryOutputSpec(Fails()), resources=self.resources,
                sql="SELECT k FROM src",
            )
        self.assertEqual(error.exception.code, "SL_FOUNDRY_PUBLICATION_FAILED")
        self.assertEqual(list(target.iterdir()), [])
        self.assertEqual(list((self.root / "job_spill").iterdir()), [])

    def test_pinned_views_require_host_evidence_before_any_data_read(self) -> None:
        reads = []

        class Unpinned:
            def arrow(inner, mode="current"):
                reads.append(mode)
                return self.pa.table({"k": [1]})

        for field, wanted in (("snapshot_id", "snap9"), ("transaction_rid", "tx9"),
                              ("branch", "dev"), ("rid", "ri.missing")):
            source = Unpinned()
            out = _MockArrowOutput(self.root / "unused.parquet")
            with self.subTest(field=field), self.assertRaises(FoundryBoundaryError) as refused:
                execute_foundry_transform(
                    inputs=[FoundryInputSpec("a", source), FoundryInputSpec("b", source, **{field: wanted})],
                    output=FoundryOutputSpec(out), resources=self.resources,
                    sql="SELECT a.k FROM a JOIN b ON a.k = b.k",
                )
            self.assertEqual(refused.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
            self.assertEqual(reads, [])
            self.assertEqual(out.write_calls, 0)

        for snapshot in (True, 1.0, "", "  ", object()):
            handle = Unpinned()
            handle.snapshot_id = snapshot
            with self.subTest(snapshot=snapshot), self.assertRaises(FoundryBoundaryError):
                execute_foundry_transform(
                    inputs=[FoundryInputSpec("a", handle, snapshot_id=str(snapshot))],
                    output=FoundryOutputSpec(out), resources=self.resources, sql="SELECT * FROM a",
                )
        self.assertEqual(reads, [])

    def test_previous_managed_view_uses_its_own_pin_and_declared_empty_schema(self) -> None:
        calls = []

        class Managed:
            rid = "ri.managed"
            branch = "master"
            snapshot_id = 45

            def arrow(inner, *, mode="added", schema=None):
                calls.append((mode, schema))
                if mode == "previous":
                    if schema is None:
                        raise ValueError("the first previous view requires a schema")
                    return self.pa.Table.from_batches([], schema=schema)
                return self.pa.table({"k": [3]})

        source = Managed()
        out = _MockArrowOutput(self.root / "previous.parquet")

        def read(pin):
            return execute_foundry_transform(
                inputs=[FoundryInputSpec("src", source, resource_kind="foundry_managed_iceberg",
                                         read_mode="previous", schema={"k": "int64"}, snapshot_id=pin)],
                output=FoundryOutputSpec(out), resources=self.resources, sql="SELECT * FROM src",
            )

        with self.assertRaises(FoundryBoundaryError) as missing:
            read(45)
        self.assertEqual(missing.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(calls, [])
        initial = read(None)
        self.assertIsNone(initial.inputs[0]["snapshot_id"])
        self.assertEqual(out.last_table.num_rows, 0)
        self.assertEqual(out.last_table.schema.field("k").type, self.pa.int64())
        source.previous_snapshot_id = 44
        replay = read(44)
        self.assertEqual(replay.inputs[0]["snapshot_id"], 44)
        self.assertEqual([mode for mode, _ in calls], ["previous", "previous"])
        for _, schema in calls:
            self.assertEqual(schema.names, ["k"])
            self.assertEqual(schema.field("k").type, self.pa.int64())

    def test_pinned_managed_aliases_share_only_one_mode_and_reject_lost_generation(self) -> None:
        calls = []

        class Managed:
            rid = "ri.managed"
            branch = "master"
            snapshot_id = 44
            previous_snapshot_id = 43

            def arrow(inner, mode, /):
                calls.append(mode)
                return self.pa.table({"k": [{"current": 4, "previous": 3, "added": 1}[mode]]})

        source = Managed()
        def request(alias, mode, pin):
            return FoundryInputSpec(alias, source, read_mode=mode, snapshot_id=pin,
                                    resource_kind="foundry_managed_iceberg")

        out = _MockArrowOutput(self.root / "four.parquet")
        views = [request("a", "current", 44), request("b", "current", 44),
                 request("p", "previous", 43), request("c", "added", 44)]
        report = execute_foundry_transform(
            inputs=views, output=FoundryOutputSpec(out), resources=self.resources,
            sql="SELECT a.k+b.k+p.k+c.k AS n FROM a CROSS JOIN b CROSS JOIN p CROSS JOIN c",
        )
        self.assertEqual([v["snapshot_id"] for v in report.inputs], [44, 44, 43, 44])
        self.assertEqual(calls, ["current", "previous", "added"])
        self.assertEqual(out.last_table.to_pydict(), {"n": [12]})

        def lose_pin(_ctx, relations):
            source.snapshot_id = None
            return relations["a"]

        with self.assertRaises(FoundryBoundaryError) as missing:
            execute_foundry_transform(
                inputs=[views[0]], output=FoundryOutputSpec(out), resources=self.resources, transform=lose_pin,
            )
        self.assertEqual(missing.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(out.write_calls, 1)
        self.assertEqual(self.pq.read_table(out.dest_file).to_pydict(), {"n": [12]})

    def test_managed_table_uses_declared_view_and_publishes_through_arrow(self) -> None:
        input_table = self.pa.table({"k": ["a", "a", "b"], "n": [1, 3, 2]})
        modes = []

        class Table:
            def arrow(self, mode="added"):
                modes.append(mode)
                return input_table

            def path(self):
                raise AssertionError("a managed table cannot be scanned as unmanaged files")

        out = _MockArrowOutput(self.root / "table.parquet")
        with patch.object(self.pq, "read_table", side_effect=AssertionError("redundant read")):
            report = execute_foundry_transform(
                inputs=[FoundryInputSpec("src", Table(), resource_kind="foundry_managed_iceberg")],
                output=FoundryOutputSpec(out, resource_kind="foundry_managed_iceberg"),
                resources=self.resources,
                sql="SELECT k, SUM(n) AS total FROM src GROUP BY k ORDER BY k",
            )
        self.assertEqual(modes, ["current"])
        self.assertEqual(out.write_calls, 1)
        self.assertEqual(out.last_table.to_pylist(), [{"k": "a", "total": 4}, {"k": "b", "total": 2}])
        self.assertEqual(report.output["commit_status"], "handed_to_host")
        self.assertFalse(report.live_foundry_enrollment_proved)

    def test_duplicate_alias_is_refused_before_any_handle_read(self) -> None:
        calls = []
        class Input:
            def arrow(inner):
                calls.append("read")
                return self.pa.table({"k": ["a"]})
        with self.assertRaises(FoundryBoundaryError) as refused:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", Input()), FoundryInputSpec("SRC", Input())],
                output=FoundryOutputSpec(_MockArrowOutput(self.root / "never.parquet")),
                resources=self.resources, sql="SELECT * FROM src",
            )
        self.assertEqual(refused.exception.code, "SL_FOUNDRY_DUPLICATE_ALIAS")
        self.assertEqual(calls, [])

    def test_file_views_cannot_strip_snapshot_or_delete_metadata(self) -> None:
        for marker in (
            "_delta_log/00000000000000000000.json", ".hoodie/hoodie.properties",
            "metadata/version-hint.text", "metadata/current.metadata.json",
            "archive/metadata/123.metadata.json",
        ):
            root = self.root / marker.replace("/", "-")
            (root / marker).parent.mkdir(parents=True, exist_ok=True)
            (root / marker).write_bytes(b"{}")
            self.pq.write_table(self.pa.table({"a": [1]}), root / "stale.parquet")
            for source in (_MockPathInput(root), _MockFilesystemInput(root)):
                with self.subTest(marker=marker, source=type(source).__name__):
                    out = _MockArrowOutput(self.root / "invalid.parquet")
                    with self.assertRaises(FoundryBoundaryError) as error:
                        execute_foundry_transform(
                            inputs=[FoundryInputSpec("raw", source, input_format="parquet")],
                            output=FoundryOutputSpec(out), sql="SELECT * FROM raw", resources=self.resources,
                        )
                    self.assertEqual(error.exception.code, "SL_FOUNDRY_UNRESOLVED_TABLE")
                    self.assertIsNone(out.last_table)

    def test_declared_local_file_cannot_expand_into_a_glob_or_manifest(self) -> None:
        self.pq.write_table(self.pa.table({"a": [10]}), self.root / "other.parquet")
        for name in ("*.parquet", "input.manifest", "input.vortex-manifest", "input.json"):
            with self.subTest(name=name):
                path = self.root / name
                fmt = "vortex" if name.endswith(".json") else "parquet"
                path.write_bytes(b"{}")
                with self.assertRaises(FoundryBoundaryError) as error:
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("raw", _MockPathInput(path), input_format=fmt)],
                        output=FoundryOutputSpec(_MockArrowOutput(self.root / "unsafe.parquet")),
                        sql="SELECT * FROM raw", resources=self.resources,
                    )
                self.assertEqual(error.exception.code, "SL_FOUNDRY_INVALID_PATH")

    def test_auto_file_selection_never_drops_an_unrecognized_part(self) -> None:
        root = self.root / "multi"
        root.mkdir()
        self.pq.write_table(self.pa.table({"a": [1]}), root / "part-0.parquet")
        (root / "part-1.bin").write_bytes(b"unrecognized")
        for source in (_MockPathInput(root), _MockFilesystemInput(root)):
            with self.assertRaises(FoundryBoundaryError) as error:
                execute_foundry_transform(
                    inputs=[FoundryInputSpec("parts", source)],
                    output=FoundryOutputSpec(_MockArrowOutput(self.root / "invalid.parquet")),
                    sql="SELECT * FROM parts", resources=self.resources,
                )
            self.assertEqual(error.exception.code, "SL_FOUNDRY_UNKNOWN_FORMAT")
            out = _MockArrowOutput(self.root / "selected.parquet")
            execute_foundry_transform(
                inputs=[FoundryInputSpec("parts", source, input_format="parquet")],
                output=FoundryOutputSpec(out), sql="SELECT * FROM parts", resources=self.resources,
            )
            self.assertEqual(out.last_table.to_pylist(), [{"a": 1}])

    def test_rejected_host_edit_does_not_withdraw_or_replace_host_bytes(self) -> None:
        target = self.root / "written"

        class Reject:
            path_for_write_table = target

            def write_table(self, path):
                (path / "my.parquet").write_bytes(b"host edit")
                return False

        with self.assertRaises(FoundryBoundaryError):
            execute_foundry_transform(
                inputs=[FoundryInputSpec("s", _MockArrowInput(self.pa.table({"x": [8]})))],
                output=FoundryOutputSpec(Reject(), target_filename="my.parquet"),
                resources=self.resources, sql="SELECT * FROM s",
            )
        self.assertEqual((target / "my.parquet").read_bytes(), b"host edit")

    def test_cross_device_staging_failure_withdraws_only_the_owned_part(self) -> None:
        import errno
        target = self.root / "written"
        link = os.link

        def different_device(source, dest, *args, **kwargs):
            if Path(dest).parent == target and Path(source).parent.parent != target:
                raise OSError(errno.EXDEV, "separate staging volume")
            return link(source, dest, *args, **kwargs)

        class Reject:
            path_for_write_table = target

            def write_table(inner, path):
                self.assertEqual([part.name for part in path.iterdir()], ["my.parquet"])
                self.assertEqual(self.pq.read_table(path)["x"].to_pylist(), [8])
                (path / "host.txt").write_bytes(b"unchanged")
                return False

        with patch("os.link", side_effect=different_device), self.assertRaises(FoundryBoundaryError) as error:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("s", _MockArrowInput(self.pa.table({"x": [8]})))],
                output=FoundryOutputSpec(Reject(), target_filename="my.parquet"),
                resources=self.resources, sql="SELECT * FROM s",
            )
        self.assertEqual(error.exception.code, "SL_FOUNDRY_PUBLICATION_FAILED")
        self.assertEqual(list(target.iterdir()), [target / "host.txt"])
        self.assertEqual((target / "host.txt").read_bytes(), b"unchanged")

    def test_output_filename_is_preserved_or_rejected_before_host_handoff(self) -> None:
        paths = []

        class Stage:
            def write_table_from_path(self, file):
                paths.append(file.name)

        class Fixed:
            def path_for_write_table(inner):
                return self.root / "fixed.parquet"

        def run(handle):
            return execute_foundry_transform(
                inputs=[FoundryInputSpec("s", _MockArrowInput(self.pa.table({"x": [8]})))],
                output=FoundryOutputSpec(handle, target_filename="chosen.parquet"),
                resources=self.resources, sql="SELECT * FROM s",
            )

        arrow = _MockArrowOutput(self.root / "arrow.parquet")
        for handle in (arrow, Fixed()):
            with self.subTest(handle=handle), self.assertRaises(FoundryBoundaryError):
                run(handle)
        self.assertEqual(arrow.write_calls, 0)
        self.assertFalse((self.root / "fixed.parquet").exists())
        run(Stage())
        self.assertEqual(paths, ["chosen.parquet"])

    def test_a_valid_receipt_for_another_path_or_missing_a_required_check_cannot_publish(self) -> None:
        from shardloom.query import LazyFrame
        from shardloom.models import OutputEnvelope

        source = _MockArrowInput(self.pa.table({"k": [1, 2]}))
        output = _MockPathContextOutput(self.root / "unpublished")
        write = LazyFrame.write
        field_bool = OutputEnvelope.field_bool

        def different_path(frame, path, **kwargs):
            actual = write(frame, path, **kwargs)
            other = Path(path).with_name("different.parquet")
            backup = write(frame, other, **kwargs)
            self.assertEqual(actual.rows_written, backup.rows_written)
            return backup

        for missing in (
            "native_vortex_array_sink_source_generation_validated",
            "native_vortex_array_sink_dtype_and_row_count_validated",
            "different_path",
        ):
            def hide(envelope, name, *args, **kwargs):
                if name == missing:
                    return None
                return field_bool(envelope, name, *args, **kwargs)

            with self.subTest(missing=missing), patch.object(OutputEnvelope, "field_bool", hide), \
                    patch.object(LazyFrame, "write", different_path if missing == "different_path" else write):
                with self.assertRaises(FoundryBoundaryError) as invalid:
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("t", source)],
                        output=FoundryOutputSpec(output), resources=self.resources, sql="SELECT * FROM t",
                    )
                self.assertEqual(invalid.exception.code, "SL_FOUNDRY_STAGED_OUTPUT_INVALID")
                self.assertEqual(output.modes, [])
                self.assertEqual(output.committed, 0)
                self.assertFalse(output.dest_dir.exists())

    def test_uncommitted_files_never_contribute_to_a_host_view(self) -> None:
        folder = self.root / "current"
        pending = folder / "_temporary" / "attempt"
        pending.mkdir(parents=True)
        self.pq.write_table(self.pa.table({"k": [10]}), folder / "part.parquet")
        self.pq.write_table(self.pa.table({"k": [-20]}), pending / "part.parquet")
        for adapter in (_MockPathInput, _MockFilesystemInput):
            output = _MockArrowOutput(self.root / "visible.parquet")
            result = execute_foundry_transform(
                inputs=[FoundryInputSpec("src", adapter(folder))], output=FoundryOutputSpec(output),
                resources=self.resources, sql="SELECT * FROM src",
            )
            self.assertEqual(result.inputs[0]["physical_file_count"], 1)
            self.assertEqual(output.last_table.to_pylist(), [{"k": 10}])

    def test_repeated_pinned_handle_is_shared_only_within_a_view_and_job(self) -> None:
        reads = []

        class Counted:
            rid = "ri.immutable"
            branch = "master"
            end_transaction_rid = "tx-9"

            def arrow(inner, mode):
                reads.append((inner, mode))
                return self.pa.table({"k": [3 if mode == "current" else 5]})

        handle = Counted()
        for second in (handle, Counted()):
            output = _MockArrowOutput(self.root / "joined.parquet")
            report = execute_foundry_transform(
                inputs=[
                    FoundryInputSpec("a", handle), FoundryInputSpec("b", second),
                    FoundryInputSpec("c", handle, read_mode="added"),
                ],
                output=FoundryOutputSpec(output), resources=self.resources,
                sql="SELECT a.k + b.k + c.k AS n FROM a JOIN b ON a.k=b.k CROSS JOIN c",
            )
            self.assertEqual([item["alias"] for item in report.inputs], ["a", "b", "c"])
            self.assertEqual(output.last_table.to_pylist(), [{"n": 11}])
            self.assertEqual(reads, [(handle, "current")] + (
                [(second, "current")] if handle is not second else []
            ) + [(handle, "added")])
            reads.clear()

    def test_reject_raw_managed_storage_and_ambiguous_incremental_modes(self) -> None:
        reads = []

        class Unsafe:
            def path(self, **kw):
                reads.append(kw)
                return "unresolved"

        for spec in (
            FoundryInputSpec("a", Unsafe(), resource_kind="foundry_managed_iceberg"),
            FoundryInputSpec("a", Unsafe(), resource_kind="foundry_managed_iceberg", read_strategy="staged_path"),
            FoundryInputSpec("a", Unsafe(), read_mode="previous"),
        ):
            with self.subTest(strategy=spec.read_strategy), self.assertRaises(FoundryBoundaryError):
                execute_foundry_transform(
                    inputs=[spec], output=FoundryOutputSpec(_MockArrowOutput(self.root / "unused.parquet")),
                    resources=self.resources, sql="SELECT * FROM a",
                )
        self.assertEqual(reads, [])

    def test_repeated_declared_arrow_view_uses_one_read_and_one_exchange_charge(self) -> None:
        calls = []
        table = self.pa.table({"k": range(400)})

        class Declared(_MockArrowInput):
            def arrow(inner):
                calls.append(True)
                return super().arrow()

        source = Declared(table)
        profile = map_foundry_resources(
            container_memory_bytes=64 << 20, max_parallelism=1, python_headroom_bytes=5000,
        )
        out = _MockArrowOutput(self.root / "declared.parquet")
        report = execute_foundry_transform(
            inputs=[FoundryInputSpec(alias, source, schema={"k": "int64"}) for alias in ("a", "b")],
            output=FoundryOutputSpec(out), resources=profile,
            sql="SELECT COUNT(*) AS n FROM a JOIN b ON a.k = b.k",
        )
        self.assertEqual(calls, [True])
        self.assertEqual(out.last_table.to_pydict(), {"n": [400]})
        self.assertEqual(report.resource_allocation["arrow_exchange_bytes"],
                         table.get_total_buffer_size() + out.last_table.get_total_buffer_size())

    def test_managed_file_view_must_remain_resolved_through_publication(self) -> None:
        part = self.root / "managed.parquet"
        self.pq.write_table(self.pa.table({"k": [42]}), part)
        for stage in ("acquire", "declare", "staging"):
            with self.subTest(stage=stage):
                class Managed(_MockPathInput):
                    provides_resolved_snapshot = True

                    def path(inner):
                        if stage == "acquire":
                            inner.provides_resolved_snapshot = False
                        return super().path()

                handle = Managed(part)

                def transform(_ctx, frames):
                    if stage == "declare":
                        handle.provides_resolved_snapshot = False
                    return frames["t"]

                class Output(_MockPathContextOutput):
                    @contextmanager
                    def path_for_write_table(inner):
                        with super().path_for_write_table() as path:
                            yield path
                            if stage == "staging":
                                handle.provides_resolved_snapshot = False

                output = Output(self.root / stage)
                with self.assertRaises(FoundryBoundaryError) as changed:
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("t", handle, resource_kind="foundry_managed_iceberg")],
                        output=FoundryOutputSpec(output), transform=transform, resources=self.resources,
                    )
                self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
                self.assertEqual(output.committed, 0)
                self.assertFalse(output.dest_dir.exists())
                if stage == "staging":
                    self.assertEqual(list(output._pending_dir.iterdir()), [])
                else:
                    self.assertEqual(output.modes, [])

    def test_file_aliases_share_only_a_matching_immutable_declaration(self) -> None:
        part = self.root / "source.parquet"
        self.pq.write_table(self.pa.table({"k": [7]}), part)
        reads = []

        class Input(_MockPathInput):
            def path(inner):
                reads.append(True)
                return super().path()

        handle = Input(part)
        schema = {"k": "int64"}
        first = FoundryInputSpec("a", handle, schema=schema)
        schema["k"] = "utf8"
        with self.assertRaises(TypeError):
            first.schema["k"] = "utf8"
        specs = [first, FoundryInputSpec("b", handle, schema={"k": "int64"}),
                 FoundryInputSpec("c", handle, schema=schema)]
        out = _MockArrowOutput(self.root / "aliased.parquet")
        execute_foundry_transform(
            inputs=specs, output=FoundryOutputSpec(out), resources=self.resources, sql="SELECT k FROM a",
        )
        self.assertEqual(reads, [True, True])
        self.assertEqual(out.last_table.to_pydict(), {"k": [7]})

    def test_declared_previous_schemas_cannot_change_during_host_reads_or_cross_aliases(self) -> None:
        fields = {"k": {"type": "int64", "nullable": True}}
        collected = []

        class Previous:
            rid = "ri.previous"
            branch = "master"
            previous_snapshot_id = 3

            def arrow(inner, *, mode, schema):
                self.assertEqual(mode, "previous")
                collected.append(schema.field("k").type)
                fields["k"]["type"] = "utf8"
                return self.pa.Table.from_batches([], schema=schema)

        source = Previous()
        inputs = [
            FoundryInputSpec(name, source, schema=schema, read_mode="previous")
            for name, schema in (("a", fields), ("b", {"k": "int64"}), ("c", {"k": "utf8"}))
        ]
        out = _MockArrowOutput(self.root / "empty.parquet")
        execute_foundry_transform(
            inputs=inputs, output=FoundryOutputSpec(out),
            resources=self.resources, sql="SELECT * FROM a",
        )
        self.assertEqual(collected, [self.pa.int64(), self.pa.string()])
        self.assertEqual(out.last_table.num_rows, 0)
        self.assertEqual(out.last_table.schema.field("k").type, self.pa.int64())

    def test_injected_pending_record_at_install_preserves_owner_without_an_orphan(self) -> None:
        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        first = self.pa.table({"k": ["x"], "v": [5]})
        self._maintain(first, store=store)
        parent = store.path.read_bytes()
        prior_state = next(self.root.rglob("groups.vortex"))
        original = os.link

        def competing_writer(src, dst, *args, **kwargs):
            if Path(dst) == store._pending:
                store._pending.write_bytes(parent)
            return original(src, dst, *args, **kwargs)

        output = _MockPathContextOutput(self.root / "target")
        with patch("os.link", side_effect=competing_writer), self.assertRaises(FoundryBoundaryError) as error:
            self._maintain(
                first, tx="tx-2", previous="tx-1", store=store, output=FoundryOutputSpec(output),
            )
        self.assertEqual(error.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
        self.assertEqual(output.committed, 0)
        self.assertEqual(store.path.read_bytes(), parent)
        self.assertEqual(store._pending.read_bytes(), parent)
        self.assertEqual(list(self.root.rglob("groups.vortex")), [prior_state])
        self.assertEqual(list(self.root.glob(".ckpt-*")), [])

    def test_pending_confirmation_checks_the_last_directory_sync_before_commit(self) -> None:
        from shardloom import _foundry_checkpoint as checkpoint

        original = checkpoint._sync_directory
        for what in ("destination", "slot"):
            with self.subTest(what=what):
                store = IncrementalCheckpointStore(self.root / f"{what}.json")
                out = _MockPathContextOutput(self.root / what)
                first = self.pa.table({"k": ["x"], "v": [3]})
                changed = []

                def change_after_install(directory):
                    original(directory)
                    if directory == self.root and not changed and store._pending.exists():
                        changed.append(True)
                        if what == "destination":
                            out.branch = "other"
                        else:
                            store._pending.write_bytes(b"unexpected record")

                with patch.object(checkpoint, "_sync_directory", change_after_install), \
                        self.assertRaises(FoundryBoundaryError) as error:
                    self._maintain(first, store=store, output=FoundryOutputSpec(out))
                self.assertEqual(changed, [True])
                self.assertEqual(out.committed, 0)
                self.assertFalse(out.dest_dir.exists())
                self.assertFalse(store.path.exists())
                if what == "destination":
                    self.assertEqual(error.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
                    self.assertFalse(store._pending.exists())
                    self.assertFalse(list(self.root.rglob("groups.vortex")))
                else:
                    self.assertEqual(error.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
                    self.assertEqual(store._pending.read_bytes(), b"unexpected record")

    def test_staged_input_mutations_during_checkpoint_io_cannot_reach_commit(self) -> None:
        from shardloom import _foundry_checkpoint as checkpoint

        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        first = self.pa.table({"k": ["x"], "v": [5]})
        out = _MockPathContextOutput(self.root / "target")
        original = checkpoint._payload_checksum

        def change_part(file):
            digest = original(file)
            part, = out._pending_dir.glob("*.parquet")
            part.write_bytes(b"host edited the output")
            return digest

        with patch.object(checkpoint, "_payload_checksum", change_part), self.assertRaises(FoundryBoundaryError) as bad:
            self._maintain(first, store=store, output=FoundryOutputSpec(out))
        self.assertEqual(bad.exception.code, "SL_FOUNDRY_PUBLICATION_FAILED")
        self.assertEqual(out.committed, 0)
        self.assertFalse(store.path.exists())
        self.assertFalse(store._pending.exists())
        self.assertEqual(list(self.root.rglob("groups.vortex")), [])
        self.assertEqual((out._pending_dir / "part-00000.parquet").read_bytes(), b"host edited the output")

    def test_checkpoint_rechecks_both_slots_before_publishing_or_replaying(self) -> None:
        for phase in ("parent", "pending", "replay"):
            with self.subTest(phase=phase):
                store = IncrementalCheckpointStore(self.root / f"{phase}.json")
                target = self.root / phase
                first = self.pa.table({"k": ["x"], "v": [5]})
                self._maintain(first, store=store, output=FoundryOutputSpec(_MockPathContextOutput(target)))
                prior = store.path.read_bytes()
                delta = self.pa.table({"k": ["x"], "v": [2], "op": ["insert"]})
                if phase == "replay":
                    rejected = _MockPathContextOutput(target)
                    with patch.object(rejected, "commit", return_value=False), self.assertRaises(FoundryBoundaryError):
                        self._maintain(None, tx="tx-2", previous="tx-1", delta=delta, store=store,
                                       output=FoundryOutputSpec(rejected))
                    self.assertTrue(store._pending.exists())

                class Output(_MockPathContextOutput):
                    @contextmanager
                    def path_for_write_table(inner):
                        with super().path_for_write_table() as path:
                            yield path
                            if phase == "parent":
                                store.path.unlink()
                            else:
                                store._pending.write_bytes(prior)

                out = Output(target)
                with self.assertRaises(FoundryBoundaryError) as error:
                    self._maintain(None, tx="tx-2", previous="tx-1", delta=delta, store=store,
                                   output=FoundryOutputSpec(out))
                self.assertEqual(error.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
                self.assertEqual(out.committed, 0)
                self.assertEqual(self.pq.read_table(target)["sum_v"].to_pylist(), [5])
                if phase == "parent":
                    self.assertFalse(store._pending.exists())
                else:
                    self.assertEqual(store._pending.read_bytes(), prior)

    def test_only_a_bound_interval_can_share_prior_or_added_aliases(self) -> None:
        calls = []

        class View:
            rid = "ri.view"
            branch = "master"
            end_transaction_rid = "tx-2"
            snapshot_id = 44

            def arrow(inner, mode):
                calls.append(mode)
                return self.pa.table({"k": [len(calls)]})

        for mode in ("previous", "added"):
            for pinned in (False, True):
                calls.clear()
                source = View()
                if pinned:
                    source.start_transaction_rid = "tx-1"
                with self.subTest(mode=mode, pinned=pinned):
                    out = _MockArrowOutput(self.root / "range.parquet")
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec(name, source, read_mode=mode) for name in ("a", "b")],
                        output=FoundryOutputSpec(out), resources=self.resources,
                        sql="SELECT a.k + b.k AS n FROM a CROSS JOIN b",
                    )
                    self.assertEqual(calls, [mode] * (1 if pinned else 2))
                    self.assertEqual(out.last_table.to_pydict(), {"n": [2 if pinned else 3]})

    def test_changing_another_handle_during_binding_cannot_open_its_new_view(self) -> None:
        calls = []

        class Source:
            end_transaction_rid = "tx-1"

            def arrow(inner, mode):
                calls.append(inner)
                other.end_transaction_rid = "tx-2"
                return self.pa.table({"k": [3]})

        first, other = Source(), Source()
        with self.assertRaises(FoundryBoundaryError) as changed:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("a", first), FoundryInputSpec("b", other)],
                output=FoundryOutputSpec(_MockArrowOutput(self.root / "unpublished.parquet")),
                resources=self.resources, sql="SELECT * FROM b",
            )
        self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(calls, [first])

    def test_single_part_directory_keeps_its_membership_through_a_sql_declaration(self) -> None:
        root = self.root / "parts"
        root.mkdir()
        (root / "a.jsonl").write_text('{"k":3}\n', encoding="utf-8")
        out = _MockArrowOutput(self.root / "unpublished.parquet")

        def plan(ctx, frames):
            result = ctx.sql("SELECT k FROM src", relations=frames)
            (root / "b.jsonl").write_text('{"k":9}\n', encoding="utf-8")
            return result

        with self.assertRaises(FoundryBoundaryError) as changed:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", _MockPathInput(root), schema={"k": "int64"})],
                output=FoundryOutputSpec(out), resources=self.resources, transform=plan,
            )
        self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(out.write_calls, 0)

    def test_transform_rejects_transport_without_a_resident_source_owner_before_reading(self) -> None:
        reads = []

        class Source:
            def path(inner):
                reads.append(True)
                return self.root / "other.parquet"

        with self.assertRaises(FoundryBoundaryError) as refused:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", Source())],
                output=FoundryOutputSpec(_MockArrowOutput(self.root / "unpublished.parquet")),
                resources=self.resources, sql="SELECT * FROM src", transport="subprocess",
            )
        self.assertEqual(refused.exception.code, "SL_FOUNDRY_INVALID_TRANSPORT")
        self.assertEqual(reads, [])

    def test_plan_checks_share_one_native_declaration_for_each_input_and_result(self) -> None:
        from shardloom import _connected

        path = self.root / "one.parquet"
        self.pq.write_table(self.pa.table({"k": [1, 2, 3]}), path)
        spill = map_foundry_resources(
            container_memory_bytes=128 << 20, max_parallelism=2,
            spill_dir=self.root / "spill", spill_quota_bytes=64 << 20, spill_buffer_bytes=1 << 20,
        )
        for profile in (self.resources, spill):
            calls = []
            original = _connected._source_plan

            def count(backend, source, *args):
                calls.append("file" if source.relation is None else "SQL")
                return original(backend, source, *args)

            with self.subTest(spill=profile is spill), patch.object(_connected, "_source_plan", count):
                out = _MockArrowOutput(self.root / "one-output.parquet")
                execute_foundry_transform(
                    inputs=[FoundryInputSpec("src", _MockPathInput(path))],
                    output=FoundryOutputSpec(out), resources=profile,
                    sql="SELECT k FROM src ORDER BY k DESC",
                )
                self.assertEqual(out.last_table.to_pydict(), {"k": [3, 2, 1]})
                self.assertEqual(calls, ["file", "SQL"])

    def test_result_plan_cannot_introduce_files_outside_the_host_inputs(self) -> None:
        path = self.root / "unlisted.parquet"
        self.pq.write_table(self.pa.table({"k": [3]}), path)
        authorized = self.root / "allowed.parquet"
        self.pq.write_table(self.pa.table({"k": [1]}), authorized)
        out = _MockArrowOutput(self.root / "unpublished.parquet")

        def join(ctx, frames):
            return ctx.sql("SELECT a.k + b.k AS n FROM a CROSS JOIN b",
                           relations={"a": frames["a"], "b": ctx.read_parquet(path)})

        for label, request in (
            ("other", {"transform": lambda ctx, _inputs: ctx.read_parquet(path)}),
            ("join", {"transform": join}),
            ("quoted", {"sql": f"SELECT k FROM '{path}'"}),
            ("cte", {"sql": f"WITH more AS (SELECT k FROM '{path}') SELECT k FROM more"}),
            ("missing", {"transform": lambda ctx, _inputs: ctx.read_parquet(self.root / "missing.parquet")}),
            ("different reader", {"transform": lambda ctx, _inputs: ctx.read_vortex(authorized)}),
        ):
            with self.subTest(label=label):
                with self.assertRaises(FoundryBoundaryError) as denied:
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("a", _MockPathInput(authorized))],
                        output=FoundryOutputSpec(out), resources=self.resources, **request,
                    )
                self.assertEqual(denied.exception.code, "SL_FOUNDRY_UNDECLARED_SOURCE")
        self.assertEqual(out.mode_history, [])
        self.assertEqual(out.write_calls, 0)

    def test_result_plan_admits_declared_files_and_ignores_unused_relations(self) -> None:
        path = self.root / "input.jsonl"
        path.write_text('{"k":1}\n', encoding="utf-8")
        out = _MockArrowOutput(self.root / "published.parquet")

        def plan(ctx, frames):
            return ctx.sql("WITH live AS (SELECT k FROM a) SELECT k FROM live",
                           relations={"a": frames["a"], "more": ctx.read_parquet(self.root / "unused.parquet")})

        spec = FoundryInputSpec("a", _MockPathInput(path), schema={"k": "int64"})
        execute_foundry_transform(
            inputs=[spec], output=FoundryOutputSpec(out), resources=self.resources, transform=plan,
        )
        self.assertEqual(out.last_table.to_pydict(), {"k": [1]})
        with self.assertRaises(FoundryBoundaryError) as denied:
            execute_foundry_transform(
                inputs=[spec], output=FoundryOutputSpec(out), resources=self.resources,
                transform=lambda ctx, _inputs: ctx.read(path, input_format="jsonl", schema={"k": "float64"}),
            )
        self.assertEqual(denied.exception.code, "SL_FOUNDRY_UNDECLARED_SOURCE")
        self.assertEqual(out.write_calls, 1)

    def test_set_mode_cannot_replace_the_source_before_a_table_handoff(self) -> None:
        path = self.root / "part.parquet"
        self.pq.write_table(self.pa.table({"k": [1]}), path)

        class Output(_MockArrowOutput):
            def set_mode(inner, mode):
                super().set_mode(mode)
                self.pq.write_table(self.pa.table({"k": [2]}), path)

        out = Output(self.root / "unused.parquet")
        with self.assertRaises(FoundryBoundaryError) as changed:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", _MockPathInput(path))],
                output=FoundryOutputSpec(out), resources=self.resources, sql="SELECT * FROM src",
            )
        self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(out.write_calls, 0)
        self.assertFalse(out.dest_file.exists())

    def test_staged_generation_change_is_rejected_before_publication_or_commit(self) -> None:
        for phase in ("plan", "commit"):
            with self.subTest(phase=phase):
                folder = self.root / phase
                folder.mkdir()
                table = self.pa.table({"k": [1, 2]})
                for name in ("first", "second"):
                    self.pq.write_table(table, folder / f"{name}.parquet")
                source = _MockModeAwareIcebergInput(current_dir=folder)
                source.snapshot_id = 42
                staged = []

                class Output(_MockPathContextOutput):
                    @contextmanager
                    def path_for_write_table(inner):
                        with super().path_for_write_table() as path:
                            staged.append(path)
                            yield path
                            if phase == "commit":
                                self.pq.write_table(table, folder / "added.parquet")

                def change(_ctx, frames):
                    if phase == "plan":
                        replacement = self.root / "replacement.parquet"
                        self.pq.write_table(self.pa.table({"k": [8, 9]}), replacement)
                        replacement.replace(folder / "first.parquet")
                    return frames["src"]

                out = Output(self.root / "stable")
                with self.assertRaises(FoundryBoundaryError) as changed:
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("src", source, snapshot_id=42,
                                                 resource_kind="foundry_managed_iceberg")],
                        output=FoundryOutputSpec(out), resources=self.resources, transform=change,
                    )
                self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
                self.assertEqual(len(staged), int(phase == "commit"))
                self.assertEqual(out.committed, 0)
                self.assertFalse(out.dest_dir.exists())
                self.assertFalse(any(path.is_file() for d in staged if d.exists() for path in d.iterdir()))

    def test_changed_generation_during_incremental_staging_cannot_advance_checkpoint(self) -> None:
        source = self.root / "input.parquet"
        table = self.pa.table({"k": ["a", "b"], "v": [3, 4]})
        self.pq.write_table(table, source)

        class Output(_MockPathContextOutput):
            @contextmanager
            def path_for_write_table(inner):
                with super().path_for_write_table() as pending:
                    yield pending
                    replacement = self.root / "new-input.parquet"
                    self.pq.write_table(table, replacement)
                    replacement.replace(source)

        handle = _MockPathInput(source)
        out = Output(self.root / "stable")
        checkpoint = IncrementalCheckpointStore(self.root / "state.json")
        with self.assertRaises(FoundryBoundaryError) as changed:
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec("src", handle), output=FoundryOutputSpec(out),
                spec=IncrementalAggregateSpec(source_rid=handle.rid, group_by=("k",), sum_columns=("v",)),
                checkpoint_store=checkpoint, resources=self.resources, current_transaction_rid="tx-1",
            )
        self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(out.committed, 0)
        self.assertFalse(checkpoint.path.exists())
        self.assertFalse(checkpoint._pending.exists())
        self.assertEqual(list(self.root.rglob("groups.vortex")), [])
        self.pq.write_table(self.pa.table({"k": ["c"], "v": [8]}), source)
        retry = _MockPathContextOutput(out.dest_dir)
        result = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec("src", handle), output=FoundryOutputSpec(retry),
            spec=IncrementalAggregateSpec(source_rid=handle.rid, group_by=("k",), sum_columns=("v",)),
            checkpoint_store=checkpoint, resources=self.resources, current_transaction_rid="tx-1",
        )
        self.assertEqual(result.incremental["action"], "initial_snapshot")
        self.assertEqual(self.pq.read_table(retry.dest_dir).to_pydict(),
                         {"k": ["c"], "row_count": [1], "sum_v": [8]})

    def test_no_second_view_after_host_error_or_generation_change(self) -> None:
        calls = []
        class Unstable:
            rid = "ri.a"
            end_transaction_rid = "tx-1"
            branch = "master"

            def path(inner, mode, /):
                calls.append(mode)
                if mode == "current":
                    raise TypeError("host failure token=do-not-echo")
                inner.end_transaction_rid = "tx-2"
                return self.root / "input.parquet"

            def arrow(inner, mode):
                raise AssertionError("a failed read must not retry on another provider")

        self.pq.write_table(self.pa.table({"k": [7]}), self.root / "input.parquet")
        for mode, expected in (("current", "SL_FOUNDRY_INPUT_ERROR"), ("added", "SL_FOUNDRY_RESOURCE_MISMATCH")):
            with self.assertRaises(FoundryBoundaryError) as error:
                execute_foundry_transform(
                    inputs=[FoundryInputSpec("src", Unstable(), read_mode=mode)],
                    output=FoundryOutputSpec(_MockArrowOutput(self.root / "unused.parquet")),
                    resources=self.resources, sql="SELECT * FROM src",
                )
            self.assertNotIn("do-not-echo", str(error.exception))
            self.assertEqual(error.exception.code, expected)
        self.assertEqual(calls, ["current", "added"])

    def test_hidden_parts_never_enter_a_directory_and_invalid_names_are_refused(self) -> None:
        folder = self.root / "parts"
        folder.mkdir()
        for part, value in (("a", 1), ("b", 2), (".backup", 99), ("_committed_7", 17)):
            self.pq.write_table(self.pa.table({"k": [value]}), folder / f"{part}.parquet")
        for source in (_MockPathInput(folder), _MockFilesystemInput(folder)):
            output = _MockArrowOutput(self.root / "parts.parquet")
            result = execute_foundry_transform(
                inputs=[FoundryInputSpec("parts", source)], output=FoundryOutputSpec(output),
                resources=self.resources, sql="SELECT k FROM parts ORDER BY k",
            )
            self.assertEqual(result.inputs[0]["physical_file_count"], 2)
            self.assertEqual(output.last_table.to_pylist(), [{"k": 1}, {"k": 2}])

        class Escaping:
            def filesystem(self):
                return self

            def ls(self):
                return ["a.parquet", "other/../escape.parquet"]

            def open(self, *args):
                raise AssertionError("validate all names before opening any file")

        with self.assertRaises(FoundryBoundaryError) as bad:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("bad", Escaping())],
                output=FoundryOutputSpec(output), resources=self.resources, sql="SELECT * FROM bad",
            )
        self.assertEqual(bad.exception.code, "SL_FOUNDRY_INVALID_PATH")

    def test_refused_commit_and_host_replacement_preserve_only_host_files(self) -> None:
        folder = self.root / "transaction"
        table = self.pa.table({"k": [1]})

        class Refused:
            path_for_write_table = folder

            def write_table(self, dest):
                part = next(dest.glob("*.parquet"))
                part.unlink()
                part.write_bytes(b"host owned")

            def commit(self):
                return False

        with self.assertRaises(FoundryBoundaryError) as bad:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("a", _MockArrowInput(table))],
                output=FoundryOutputSpec(Refused()), resources=self.resources, sql="SELECT * FROM a",
            )
        self.assertEqual(bad.exception.code, "SL_FOUNDRY_PUBLICATION_FAILED")
        self.assertEqual(next(folder.glob("*.parquet")).read_bytes(), b"host owned")

    def test_filtered_local_views_share_original_files_without_linking_or_copying(self) -> None:
        import pyarrow.orc as orc
        import shardloom as sl

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as writer:
            for kind, ext in (("parquet", "parquet"), ("arrow-ipc", "ipc"), ("vortex", "vtx"),
                              ("orc", "orc"), ("jsonl", "ndjson")):
                folder = self.root / kind
                (folder / "nested").mkdir(parents=True)
                (folder / "_SUCCESS").write_bytes(b"")
                (folder / f".backup.{ext}").write_bytes(b"ignored")
                for i in (1, 2):
                    path = folder / "nested" / f"δ-{i}.{ext}"
                    table = self.pa.table({"k": [i]})
                    if kind == "parquet":
                        self.pq.write_table(table, path)
                    elif kind == "arrow-ipc":
                        with self.pa.ipc.new_file(str(path), table.schema) as stream:
                            stream.write_table(table)
                    elif kind == "vortex":
                        writer.from_arrow_table(table).write_vortex(path, check=True)
                    elif kind == "orc":
                        orc.write_table(table, str(path))
                    else:
                        path.write_text(json.dumps({"k": i}) + "\n", encoding="utf-8")
                with self.subTest(kind=kind), patch("os.link", wraps=os.link) as link, \
                        patch("shutil.copyfile", wraps=shutil.copyfile) as copy:
                    out = _MockArrowOutput(self.root / "filtered.parquet")
                    report = execute_foundry_transform(
                        inputs=[FoundryInputSpec(alias, _MockPathInput(folder)) for alias in ("a", "b")],
                        output=FoundryOutputSpec(out), resources=self.resources,
                        sql="SELECT SUM(a.k + b.k) AS total FROM a JOIN b ON a.k=b.k",
                    )
                    self.assertEqual([source["physical_file_count"] for source in report.inputs], [2, 2])
                    self.assertEqual(out.last_table.to_pylist(), [{"total": 6}])
                    link.assert_not_called()
                    copy.assert_not_called()
                    self.assertTrue(report.scratch_cleaned)

    def test_private_manifest_guards_final_membership_across_native_formats(self) -> None:
        import shardloom as sl

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as writer:
            for label, fmt, phase in (
                ("added", "parquet", "plan"), ("added", "vortex", "commit"),
                ("table", "parquet", "commit"), ("link", "parquet", "plan"),
                ("reparent", "parquet", "commit"), ("mixed", "parquet", "plan"),
            ):
                with self.subTest(change=label, format=fmt, phase=phase):
                    folder = self.root / f"{fmt}-{label}"
                    nested = folder / "parts"
                    nested.mkdir(parents=True)
                    part = nested / f"one.{fmt}"
                    table = self.pa.table({"k": [2]})
                    if fmt == "parquet":
                        self.pq.write_table(table, part)
                    else:
                        writer.from_arrow_table(table).write_vortex(part, check=True)

                    def change():
                        if label == "added":
                            (nested / f"two.{fmt}").write_bytes(part.read_bytes())
                        elif label == "table":
                            (folder / "_delta_log").mkdir()
                        elif label == "link":
                            (nested / "other.parquet").symlink_to(part)
                        elif label == "reparent":
                            moved = self.root / "moved"
                            nested.rename(moved)
                            nested.symlink_to(moved, target_is_directory=True)
                        else:
                            (nested / "extra.csv").write_text("k\n3\n")

                    def plan(ctx, frames):
                        result = ctx.sql("SELECT SUM(k) AS s FROM src", relations=frames)
                        if phase == "plan":
                            change()
                        return result

                    class Output(_MockPathContextOutput):
                        @contextmanager
                        def path_for_write_table(inner):
                            with super().path_for_write_table() as path:
                                yield path
                                if phase == "commit":
                                    change()

                    out = Output(self.root / (folder.name + "-output"))
                    with self.assertRaises(FoundryBoundaryError) as error:
                        execute_foundry_transform(
                            inputs=[FoundryInputSpec("src", _MockPathInput(folder))],
                            output=FoundryOutputSpec(out), resources=self.resources, transform=plan,
                        )
                    self.assertEqual(error.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
                    self.assertEqual(out.committed, 0)
                    self.assertFalse(out.dest_dir.exists())
                    if phase == "plan":
                        self.assertEqual(out.modes, [])
                    else:
                        self.assertEqual(list(out._pending_dir.iterdir()), [])

    def test_filtered_view_ignores_unselected_changes_but_keeps_tracking_new_directories(self) -> None:
        for change in (False, True):
            with self.subTest(change=change):
                folder = self.root / f"parts-{change}"
                folder.mkdir()
                first = folder / "one.parquet"
                self.pq.write_table(self.pa.table({"k": [4]}), first)
                (folder / "ignored.jsonl").write_text("{}")

                def plan(_ctx, frames):
                    (folder / ".ignore.parquet").write_bytes(b"ignored")
                    (folder / "extra.tsv").write_text("k")
                    (folder / "nested").mkdir()
                    return frames["src"]

                class Output(_MockArrowOutput):
                    def set_mode(inner, mode):
                        super().set_mode(mode)
                        if change:
                            (folder / "nested/two.parquet").write_bytes(first.read_bytes())

                out = Output(self.root / f"filtered-{change}.parquet")

                def run():
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("src", _MockPathInput(folder), input_format="parquet")],
                        output=FoundryOutputSpec(out), resources=self.resources, transform=plan,
                    )

                if change:
                    with self.assertRaises(FoundryBoundaryError) as error:
                        run()
                    self.assertEqual(error.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
                    self.assertEqual(out.write_calls, 0)
                else:
                    run()
                    self.assertEqual(out.last_table.to_pydict(), {"k": [4]})

    def test_resolving_upload_directory_must_not_change_the_view_before_handoff(self) -> None:
        source = _MockArrowInput(self.pa.table({"k": [8]}))
        folder = self.root / "upload"
        handed = []

        class Output:
            @property
            def path_for_write_table(inner):
                source.branch = "different"
                return folder

            def write_table(inner, path):
                handed.append(path)

        with self.assertRaises(FoundryBoundaryError) as error:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", source)], output=FoundryOutputSpec(Output()),
                resources=self.resources, sql="SELECT * FROM src",
            )
        self.assertEqual(error.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(handed, [])
        self.assertFalse(folder.exists())

    def test_native_part_is_still_the_certified_file_at_the_host_boundary(self) -> None:
        for fmt in ("parquet", "vortex"):
            for phase in ("mode", "property"):
                with self.subTest(fmt=fmt, phase=phase):
                    delivered = []

                    def replace():
                        file, = self.resources.spill_dir.glob(f"shardloom-foundry-job-*/publish-*/*.{fmt}")
                        changed = file.with_suffix(".changed")
                        changed.write_bytes(b"X" * file.stat().st_size)
                        changed.replace(file)

                    class Output:
                        def set_mode(inner, mode):
                            if phase == "mode":
                                replace()

                        @property
                        def write_table_from_path(inner):
                            if phase == "property" and any(self.resources.spill_dir.glob("*/publish-*/*.parquet")):
                                replace()
                            return delivered.append

                        @property
                        def write_vortex_file(inner):
                            if phase == "property":
                                replace()
                            return delivered.append

                    with self.assertRaises(FoundryBoundaryError) as error:
                        execute_foundry_transform(
                            inputs=[FoundryInputSpec("src", _MockArrowInput(self.pa.table({"k": [8]})))],
                            output=FoundryOutputSpec(Output(), output_format=fmt),
                            resources=self.resources, sql="SELECT * FROM src",
                        )
                    self.assertEqual(error.exception.code, "SL_FOUNDRY_STAGED_OUTPUT_INVALID")
                    self.assertEqual(delivered, [])
                    self.assertEqual(list(self.resources.spill_dir.iterdir()), [])

    def test_replaced_groups_are_rejected_before_checkpoint_reads(self) -> None:
        from shardloom import _foundry_checkpoint as checkpoint

        class Output(_MockPathContextOutput):
            @contextmanager
            def path_for_write_table(inner):
                with super().path_for_write_table() as directory:
                    yield directory
                    payload, = self.root.rglob("groups.vortex")
                    payload.unlink()
                    payload.write_bytes(b"unexpected")

        out = Output(self.root / "replaced-state")
        with patch.object(checkpoint, "_payload_checksum", side_effect=AssertionError("read replaced state")) as read:
            with self.assertRaises(FoundryBoundaryError) as error:
                self._maintain(self.pa.table({"k": ["x"], "v": [5]}), output=FoundryOutputSpec(out))
        self.assertEqual(error.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        read.assert_not_called()
        self.assertEqual(out.committed, 0)
        replacement, = self.root.rglob("groups.vortex")
        self.assertEqual(replacement.read_bytes(), b"unexpected")

    @unittest.skipUnless(os.name == "posix", "redirecting a state directory requires symbolic links")
    def test_failed_handoff_does_not_follow_an_exchanged_state_directory(self) -> None:
        outside = self.root / "unrelated"
        outside.mkdir()
        target = outside / "groups.vortex"
        target.write_bytes(b"unrelated state")
        store = IncrementalCheckpointStore(self.root / "redirect.json")

        class Output(_MockPathContextOutput):
            @contextmanager
            def path_for_write_table(inner):
                with super().path_for_write_table() as path:
                    yield path
                    directory, = self.root.glob(".redirect.json.state-*")
                    directory.rename(self.root / "moved")
                    directory.symlink_to(outside, target_is_directory=True)

        out = Output(self.root / "target")
        with self.assertRaises(FoundryBoundaryError) as error:
            self._maintain(self.pa.table({"k": ["x"], "v": [7]}), output=FoundryOutputSpec(out), store=store)
        self.assertEqual(error.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(out.committed, 0)
        self.assertFalse(store.path.exists())
        self.assertFalse(store._pending.exists())
        self.assertEqual(target.read_bytes(), b"unrelated state")
        self.assertTrue((self.root / "moved" / "groups.vortex").is_file())

    def test_checkpoint_never_publishes_or_deletes_an_exchanged_manifest_draft(self) -> None:
        for change in ("replace", "edit"):
            with self.subTest(change=change):
                store = IncrementalCheckpointStore(self.root / f"{change}.json")
                drafts = []

                class Output(_MockPathContextOutput):
                    @property
                    def branch(inner):
                        if not drafts:
                            for draft in self.root.glob(".ckpt-*.json"):
                                if draft not in previous:
                                    drafts.append(draft)
                                    if change == "replace":
                                        other = draft.with_suffix(".new")
                                        other.write_bytes(b"unrelated")
                                        other.replace(draft)
                                    else:
                                        draft.write_bytes(b"unrelated")
                        return inner._branch

                    @branch.setter
                    def branch(inner, value):
                        inner._branch = value

                previous = set(self.root.glob(".ckpt-*.json"))
                output = Output(self.root / change)
                with self.assertRaises(FoundryBoundaryError) as error:
                    self._maintain(self.pa.table({"k": ["x"], "v": [7]}), store=store, output=FoundryOutputSpec(output))
                self.assertEqual(error.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
                self.assertEqual(len(drafts), 1)
                self.assertEqual(drafts[0].read_bytes(), b"unrelated")
                self.assertEqual(output.committed, 0)
                self.assertFalse(store._pending.exists())
                self.assertFalse(store.path.exists())
                self.assertFalse(list(self.root.rglob("groups.vortex")))

    def test_cleanup_preserves_replaced_parent_and_foreign_files_after_commit(self) -> None:
        for change in ("swap", "edit", "extra", "moved"):
            with self.subTest(change=change):
                store = IncrementalCheckpointStore(self.root / f"{change}.json")
                table = self.pa.table({"k": ["x"], "v": [3]})
                self._maintain(table, store=store)
                prior = store._payload(store.load())
                target = prior.parent / "note" if change == "extra" else prior
                original = prior.parent.with_suffix(".previous")

                class Output(_MockPathContextOutput):
                    def commit(inner):
                        super().commit()
                        if change == "swap":
                            part = target.with_suffix(".tmp")
                            part.write_bytes(b"other owner")
                            part.replace(target)
                        elif change == "moved":
                            prior.parent.rename(original)
                            prior.parent.mkdir()
                            target.write_bytes(b"other owner")
                        else:
                            target.write_bytes(b"other owner")

                output = Output(self.root / change)
                self._maintain(table, store=store, tx="tx-2", previous="tx-1",
                               output=FoundryOutputSpec(output))
                self.assertEqual(output.committed, 1)
                self.assertEqual(store.load()["last_transaction_rid"], "tx-2")
                self.assertEqual(target.read_bytes(), b"other owner")
                self.assertFalse(store._pending.exists())
                if change == "extra":
                    self.assertFalse(prior.exists())
                if change == "moved":
                    self.assertTrue((original / "groups.vortex").is_file())

    def test_changed_part_cannot_commit_or_create_replayable_incremental_state(self) -> None:
        for change in ("replace", "remove", "edit", "append", "link"):
            with self.subTest(change=change):
                store = IncrementalCheckpointStore(self.root / f"{change}.json")

                class Output(_MockPathContextOutput):
                    @contextmanager
                    def path_for_write_table(inner):
                        with super().path_for_write_table() as directory:
                            yield directory
                            part, = directory.glob("*.parquet")
                            if change == "replace":
                                part.unlink()
                                part.write_bytes(b"other")
                            elif change == "remove":
                                part.unlink()
                            elif change == "edit":
                                part.write_bytes(b"overwritten")
                            elif change == "append":
                                (directory / "host.parquet").write_bytes(b"other")
                            else:
                                moved = self.root / "other.parquet"
                                part.rename(moved)
                                part.symlink_to(moved)

                out = Output(self.root / change)
                with self.assertRaises(FoundryBoundaryError) as error:
                    self._maintain(self.pa.table({"k": ["a"], "v": [5]}), store=store,
                                   output=FoundryOutputSpec(out))
                self.assertEqual(error.exception.code, "SL_FOUNDRY_PUBLICATION_FAILED")
                self.assertEqual(out.committed, 0)
                self.assertFalse(store.path.exists())
                self.assertFalse(store._pending.exists())
                self.assertFalse(out.dest_dir.exists())
                part = out._pending_dir / "part-00000.parquet"
                if change in ("edit", "replace"):
                    self.assertEqual(part.read_bytes(), b"overwritten" if change == "edit" else b"other")
                elif change == "link":
                    self.assertTrue(part.is_symlink())
                else:
                    self.assertFalse(part.exists())
                    if change == "append":
                        self.assertEqual((out._pending_dir / "host.parquet").read_bytes(), b"other")

    def test_replacing_a_selected_nested_part_rejects_the_view_without_a_host_handoff(self) -> None:
        root = self.root / "filtered"
        (root / "keep").mkdir(parents=True)
        part = root / "keep" / "a.parquet"
        self.pq.write_table(self.pa.table({"k": [1]}), part)
        self.pq.write_table(self.pa.table({"k": [2]}), root / "b.parquet")
        (root / "_SUCCESS").write_bytes(b"")

        def change(_ctx, frames):
            replacement = self.root / "replacement.parquet"
            replacement.write_bytes(part.read_bytes())
            replacement.replace(part)
            return frames["a"]

        out = _MockArrowOutput(self.root / "filtered.parquet")
        with self.assertRaises(FoundryBoundaryError) as changed:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("a", _MockPathInput(root))],
                output=FoundryOutputSpec(out), resources=self.resources, transform=change,
            )
        self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(out.write_calls, 0)
        self.assertEqual(list(self.resources.spill_dir.iterdir()), [])

    def test_mixed_ipc_suffixes_use_the_same_declared_input_set(self) -> None:
        folder = self.root / "snap"
        folder.mkdir()
        for i, suffix in enumerate([".arrow", ".ipc", ".feather"]):
            table = self.pa.table({"k": [i + 1]})
            with self.pa.ipc.new_file(str(folder / ("part" + suffix)), table.schema) as writer:
                writer.write_table(table)
        for source in (_MockPathInput(folder), _MockFilesystemInput(folder)):
            with self.subTest(source=type(source).__name__):
                out = _MockArrowOutput(self.root / "ipc-result.parquet")
                report = execute_foundry_transform(
                    inputs=[FoundryInputSpec("src", source)],
                    output=FoundryOutputSpec(out), resources=self.resources,
                    sql="SELECT SUM(k) AS total FROM src",
                )
                self.assertEqual(report.inputs[0]["input_format"], "arrow-ipc")
                self.assertEqual(report.inputs[0]["physical_file_count"], 3)
                self.assertEqual(out.last_table.to_pylist(), [{"total": 6}])

    def test_arrow_fixture_transform_and_truthful_report(self) -> None:
        table = self.pa.table(
            {
                "id": self.pa.array([1, 2, 3], type=self.pa.int64()),
                "region": self.pa.array(["us", "eu", "us"]),
                "amount": self.pa.array([10, 20, 35], type=self.pa.int64()),
            }
        )
        inp = _MockArrowInput(table)
        out_file = self.root / "arrow_out.parquet"
        out = _MockArrowOutput(out_file)

        report = execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="sales", handle=inp)],
            output=FoundryOutputSpec(handle=out, output_format="parquet", write_mode="replace"),
            resources=self.resources,
            sql="SELECT region, COUNT(*) AS n, SUM(amount) AS total FROM sales GROUP BY region ORDER BY region",
        )
        payload = report.as_dict()
        self.assertEqual(payload["schema_version"], "shardloom.foundry_native_transform_report.v1")
        self.assertEqual(payload["route"], FoundryRoute.SINGLE_NODE_NATIVE_TRANSFORM)
        self.assertEqual(payload["query_engine"], "shardloom_native")
        self.assertFalse(payload["fallback_attempted"])
        self.assertFalse(payload["external_engine_invoked"])
        self.assertFalse(payload["foundry_spark_invoked"])
        self.assertFalse(payload["foundry_runtime_invoked"])
        self.assertFalse(payload["foundry_compute_invoked"])
        self.assertFalse(payload["live_foundry_enrollment_proved"])
        self.assertEqual(payload["claim_gate_status"], "not_claim_grade")
        self.assertTrue(payload["scratch_cleaned"])
        self.assertEqual(out.write_calls, 1)
        self.assertEqual(out.mode_history, ["replace"])

        readback = self.pq.read_table(out_file).to_pylist()
        self.assertEqual(
            readback,
            [
                {"region": "eu", "n": 1, "total": 20.0},
                {"region": "us", "n": 2, "total": 45.0},
            ],
        )

    def test_multi_file_logical_relation_join_and_global_aggregation(self) -> None:
        orders_dir = self.root / "orders"
        customers_dir = self.root / "customers"
        orders_dir.mkdir()
        customers_dir.mkdir()
        (orders_dir / "_SUCCESS").write_text("", encoding="utf-8")

        # Customer 10 spans three separate Parquet files; per-file agg + concat would emit duplicates.
        self.pq.write_table(
            self.pa.table({"oid": [1, 2], "cid": [10, 20], "amt": [100, 200]}),
            orders_dir / "part-000.parquet",
        )
        self.pq.write_table(
            self.pa.table({"oid": [3, 4], "cid": [10, 30], "amt": [50, 75]}),
            orders_dir / "part-001.parquet",
        )
        self.pq.write_table(
            self.pa.table({"oid": [5], "cid": [10], "amt": [25]}),
            orders_dir / "part-002.parquet",
        )
        self.pq.write_table(
            self.pa.table({"cid": [10, 20], "segment": ["enterprise", "smb"]}),
            customers_dir / "part-000.parquet",
        )
        self.pq.write_table(
            self.pa.table({"cid": [30], "segment": ["enterprise"]}),
            customers_dir / "part-001.parquet",
        )

        out_dir = self.root / "joined_out"
        out_handle = _MockPathContextOutput(out_dir)
        report = execute_foundry_transform(
            inputs=[
                FoundryInputSpec(alias="orders", handle=_MockPathInput(orders_dir)),
                FoundryInputSpec(alias="customers", handle=_MockPathInput(customers_dir)),
            ],
            output=FoundryOutputSpec(handle=out_handle, output_format="parquet", write_mode="snapshot"),
            resources=self.resources,
            sql=(
                "SELECT c.segment AS segment, COUNT(*) AS order_count, SUM(o.amt) AS revenue "
                "FROM orders AS o JOIN customers AS c ON o.cid = c.cid "
                "GROUP BY c.segment ORDER BY c.segment"
            ),
        )
        self.assertEqual(report.inputs[0]["physical_file_count"], 3)
        self.assertEqual(report.inputs[1]["physical_file_count"], 2)
        self.assertTrue(all(inp["logical_relation_bound"] for inp in report.inputs))
        self.assertEqual(out_handle.modes, ["replace"])
        self.assertEqual(out_handle.committed, 1)

        readback = self.pq.read_table(out_dir / "part-00000.parquet").to_pylist()
        self.assertEqual(
            readback,
            [
                {"segment": "enterprise", "order_count": 4, "revenue": 250.0},
                {"segment": "smb", "order_count": 1, "revenue": 200.0},
            ],
        )

    def test_filesystem_staged_rich_types_and_empty_dataset_fidelity(self) -> None:
        schema = self.pa.schema(
            [
                self.pa.field("id", self.pa.int64()),
                self.pa.field("amount", self.pa.decimal128(12, 2)),
                self.pa.field("ts", self.pa.timestamp("us")),
                self.pa.field("payload", self.pa.binary()),
                self.pa.field("items", self.pa.list_(self.pa.int32())),
                self.pa.field("meta", self.pa.struct([self.pa.field("k", self.pa.string())])),
            ]
        )
        rich_dir = self.root / "fs_rich"
        (rich_dir / "sub").mkdir(parents=True)
        rows = [
            {
                "id": -(1 << 62),
                "amount": Decimal("1234.56"),
                "ts": datetime(2026, 2, 3, 4, 5, 6),
                "payload": b"\x00\xab\xff",
                "items": [1, None, 9],
                "meta": {"k": "alpha"},
            },
            {
                "id": 1 << 62,
                "amount": None,
                "ts": None,
                "payload": None,
                "items": None,
                "meta": None,
            },
        ]
        self.pq.write_table(self.pa.Table.from_pylist(rows[:1], schema=schema), rich_dir / "a.parquet")
        self.pq.write_table(self.pa.Table.from_pylist(rows[1:], schema=schema), rich_dir / "sub" / "b.parquet")

        out_rich = self.root / "out_rich.parquet"
        out_handle = _MockArrowOutput(out_rich)
        report = execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="events", handle=_MockFilesystemInput(rich_dir))],
            output=FoundryOutputSpec(handle=out_handle),
            resources=self.resources,
            transform=lambda _ctx, rels: rels["events"],
        )
        self.assertEqual(report.inputs[0]["physical_file_count"], 2)
        actual = self.pq.read_table(out_rich)
        self.assertEqual([f.name for f in actual.schema], [f.name for f in schema])
        self.assertEqual(sorted(actual.to_pylist(), key=lambda r: r["id"]), sorted(rows, key=lambda r: r["id"]))

        # Empty dataset preserves exact schema and zero rows.
        empty_dir = self.root / "fs_empty"
        empty_dir.mkdir()
        self.pq.write_table(self.pa.Table.from_pylist([], schema=schema), empty_dir / "part-0.parquet")
        out_empty = self.root / "out_empty.parquet"
        empty_report = execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="events", handle=_MockFilesystemInput(empty_dir))],
            output=FoundryOutputSpec(handle=_MockArrowOutput(out_empty)),
            resources=self.resources,
            transform=lambda _ctx, rels: rels["events"],
        )
        self.assertEqual(empty_report.output["row_count"], 0)
        read_empty = self.pq.read_table(out_empty)
        self.assertEqual(read_empty.num_rows, 0)
        self.assertTrue(read_empty.schema.equals(schema, check_metadata=False))

    def test_failed_publication_preserves_prior_snapshot_and_cleans_scratch(self) -> None:
        in_table = self.pa.table({"k": ["ok"], "v": [42]})
        out_file = self.root / "published.parquet"
        prior_table = self.pa.table({"k": ["prior"], "v": [99]})
        self.pq.write_table(prior_table, out_file)
        prior_bytes = out_file.read_bytes()

        failing_out = _MockArrowOutput(
            out_file, fail_on_write=RuntimeError("simulated commit failure https://user:secretpw@host")
        )
        with self.assertRaises(FoundryBoundaryError) as ctx_err:
            execute_foundry_transform(
                inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(in_table))],
                output=FoundryOutputSpec(handle=failing_out),
                resources=self.resources,
                transform=lambda _ctx, rels: rels["src"],
            )
        self.assertNotIn("secretpw", str(ctx_err.exception))
        self.assertEqual(out_file.read_bytes(), prior_bytes)
        self.assertEqual(self.pq.read_table(out_file).to_pylist(), [{"k": "prior", "v": 99}])
        leftover_jobs = list((self.root / "job_spill").glob("shardloom-foundry-job-*"))
        self.assertEqual(leftover_jobs, [])

    def test_managed_iceberg_incremental_lifecycle_vs_full_recomputation(self) -> None:
        import shardloom as sl

        cur_dir = self.root / "iceberg_current"
        add_dir = self.root / "iceberg_added"
        out_dir = self.root / "iceberg_out"
        ckpt_path = self.root / "state" / "ckpt.json"
        cur_dir.mkdir()
        add_dir.mkdir()

        def write_dir(target: Path, rows: list[dict]) -> None:
            for old in target.glob("*.parquet"):
                old.unlink()
            self.pq.write_table(
                self.pa.Table.from_pylist(
                    rows,
                    schema=self.pa.schema(
                        [
                            self.pa.field("region", self.pa.string()),
                            self.pa.field("amount", self.pa.int64()),
                            self.pa.field("_op", self.pa.string()),
                        ]
                    ),
                ),
                target / "part-000.parquet",
            )

        def full_recompute_truth(rows: list[dict]) -> list[dict]:
            if not rows:
                return []
            with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as ctx:
                tbl = self.pa.Table.from_pylist(
                    [{"region": r["region"], "amount": r["amount"]} for r in rows],
                    schema=self.pa.schema(
                        [self.pa.field("region", self.pa.string()), self.pa.field("amount", self.pa.int64())]
                    ),
                )
                agg = ctx.sql(
                    "SELECT region, COUNT(*) AS row_count, SUM(amount) AS sum_amount "
                    "FROM s GROUP BY region ORDER BY region",
                    relations={"s": ctx.from_arrow_table(tbl)},
                ).collect(check=True).to_arrow().to_pylist()
                return [
                    {
                        "region": r["region"],
                        "row_count": r["row_count"],
                        "sum_amount": None if r["sum_amount"] is None else int(r["sum_amount"]),
                    }
                    for r in agg
                ]

        spec = IncrementalAggregateSpec(
            source_rid="ri.iceberg.main.table.sales",
            group_by=("region",),
            sum_columns=("amount",),
            delta_op_column="_op",
        )
        ckpt = IncrementalCheckpointStore(ckpt_path)
        out_handle = _MockPathContextOutput(out_dir)

        # tx-001 initial snapshot
        tx1_rows = [
            {"region": "us", "amount": 10, "_op": "insert"},
            {"region": "us", "amount": 5, "_op": "insert"},
            {"region": "eu", "amount": None, "_op": "insert"},
            {"region": "apac", "amount": 100, "_op": "insert"},
        ]
        write_dir(cur_dir, tx1_rows)
        ice_in = _MockModeAwareIcebergInput(
            current_dir=cur_dir, added_dir=add_dir, rid="ri.iceberg.main.table.sales",
        )
        ice_in.end_transaction_rid = "tx-001"
        r1 = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-001", resource_kind="foundry_managed_iceberg", read_mode="current"),
            output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg", write_mode="replace"),
            spec=spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-001",
        )
        self.assertEqual(r1.incremental["action"], "initial_snapshot")
        self.assertEqual(self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(), full_recompute_truth(tx1_rows))

        # tx-002 incremental append
        add2_rows = [
            {"region": "us", "amount": 20, "_op": "insert"},
            {"region": "eu", "amount": 7, "_op": "insert"},
        ]
        tx2_rows = tx1_rows + add2_rows
        write_dir(add_dir, add2_rows)
        ice_in.end_transaction_rid = "tx-002"
        r2 = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-002", resource_kind="foundry_managed_iceberg", read_mode="current"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-002", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg", write_mode="replace"),
            spec=spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-002",
            previous_transaction_rid="tx-001",
        )
        self.assertEqual(r2.incremental["action"], "incremental_retraction_and_append")
        self.assertEqual(self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(), full_recompute_truth(tx2_rows))

        # Duplicate tx-002 skipped idempotently
        ice_in.end_transaction_rid = "tx-002"
        r_dup = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-002", resource_kind="foundry_managed_iceberg", read_mode="current"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-002", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg", write_mode="replace"),
            spec=spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-002",
            previous_transaction_rid="tx-001",
        )
        self.assertEqual(r_dup.incremental["action"], "duplicate_skipped_idempotent")
        self.assertEqual(self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(), full_recompute_truth(tx2_rows))

        # Gap fails explicitly without mutating state
        with self.assertRaises(FoundryBoundaryError) as gap_err:
            ice_in.end_transaction_rid = "tx-009"
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-009", resource_kind="foundry_managed_iceberg", read_mode="current"),
                added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-009", resource_kind="foundry_managed_iceberg", read_mode="added"),
                output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg", write_mode="replace"),
                spec=spec,
                checkpoint_store=ckpt,
                resources=self.resources,
                current_transaction_rid="tx-009",
                previous_transaction_rid="tx-008",
            )
        self.assertEqual(gap_err.exception.code, "SL_INCREMENTAL_SEQUENCE_GAP")
        self.assertEqual(ckpt.load()["last_transaction_rid"], "tx-002")

        # tx-003 deletions/retractions (removes 'apac' completely and deletes eu's non-null 7 leaving NULL sum)
        add3_rows = [
            {"region": "apac", "amount": 100, "_op": "delete"},
            {"region": "eu", "amount": 7, "_op": "delete"},
            {"region": "us", "amount": 5, "_op": "delete"},
        ]
        tx3_rows = [
            {"region": "us", "amount": 10, "_op": "insert"},
            {"region": "us", "amount": 20, "_op": "insert"},
            {"region": "eu", "amount": None, "_op": "insert"},
        ]
        write_dir(add_dir, add3_rows)
        ice_in.end_transaction_rid = "tx-003"
        r3 = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-003", resource_kind="foundry_managed_iceberg", read_mode="current"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-003", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg", write_mode="replace"),
            spec=spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-003",
            previous_transaction_rid="tx-002",
        )
        self.assertEqual(r3.incremental["maintained_group_count"], 2)
        self.assertEqual(self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(), full_recompute_truth(tx3_rows))

        # Deliberate publication failure on tx-004 keeps checkpoint at tx-003 & prior output intact
        add4_rows = [{"region": "latam", "amount": 55, "_op": "insert"}]
        write_dir(add_dir, add4_rows)
        prior_ckpt_bytes = ckpt_path.read_bytes()
        prior_out_bytes = (out_dir / "part-00000.parquet").read_bytes()

        class _FailingOutputHandle(_MockPathContextOutput):
            def commit(self) -> None:
                if self._pending_dir is not None:
                    shutil.rmtree(self._pending_dir, ignore_errors=True)
                    self._pending_dir = None
                raise IOError("injected transaction commit abort")

        with self.assertRaises(FoundryBoundaryError):
            ice_in.end_transaction_rid = "tx-004"
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-004", resource_kind="foundry_managed_iceberg", read_mode="current"),
                added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-004", resource_kind="foundry_managed_iceberg", read_mode="added"),
                output=FoundryOutputSpec(handle=_FailingOutputHandle(out_dir), resource_kind="foundry_managed_iceberg"),
                spec=spec,
                checkpoint_store=ckpt,
                resources=self.resources,
                current_transaction_rid="tx-004",
                previous_transaction_rid="tx-003",
            )
        self.assertEqual(ckpt_path.read_bytes(), prior_ckpt_bytes)
        self.assertEqual((out_dir / "part-00000.parquet").read_bytes(), prior_out_bytes)

        # Clean retry of tx-004 succeeds and matches full recomputation
        tx4_rows = tx3_rows + add4_rows
        ice_in.end_transaction_rid = "tx-004"
        execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-004", resource_kind="foundry_managed_iceberg", read_mode="current"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-004", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg"),
            spec=spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-004",
            previous_transaction_rid="tx-003",
        )
        self.assertEqual(self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(), full_recompute_truth(tx4_rows))

        # Upstream snapshot replacement (tx-005) recomputes from current
        tx5_rows = [{"region": "ca", "amount": 88, "_op": "insert"}]
        write_dir(cur_dir, tx5_rows)
        ice_in.end_transaction_rid = "tx-005"
        r5 = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-005", resource_kind="foundry_managed_iceberg", read_mode="current"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-005", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_handle, resource_kind="foundry_managed_iceberg"),
            spec=spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-005",
            is_snapshot_replacement=True,
        )
        self.assertEqual(r5.incremental["action"], "snapshot_replacement_recomputed")
        self.assertEqual(self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(), full_recompute_truth(tx5_rows))

        # Floating sum column rejected for direct incremental maintenance
        float_table = self.pa.table({"region": ["us"], "fval": self.pa.array([1.25], type=self.pa.float64())})
        with self.assertRaises(FoundryBoundaryError) as float_err:
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec(alias="cur", handle=_MockArrowInput(float_table, rid="ri.float.1", tx="tx-f1")),
                output=FoundryOutputSpec(handle=out_handle),
                spec=IncrementalAggregateSpec(source_rid="ri.float.1", group_by=("region",), sum_columns=("fval",)),
                checkpoint_store=IncrementalCheckpointStore(self.root / "state" / "float_ckpt.json"),
                resources=self.resources,
                current_transaction_rid="tx-f1",
            )
        self.assertEqual(float_err.exception.code, "SL_INCREMENTAL_UNSUPPORTED_TYPE")

    def test_governed_vortex_output_roundtrip_and_non_tabular_boundary(self) -> None:
        import shardloom as sl

        table = self.pa.table({"k": ["x", "y"], "v": [11, 22]})
        vtx_dir = self.root / "vortex_ds"
        out_handle = _MockVortexFsOutput(vtx_dir)
        report = execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(table))],
            output=FoundryOutputSpec(handle=out_handle, output_format="vortex", target_filename="data.vortex"),
            resources=self.resources,
            sql="SELECT k, v * 2 AS v2 FROM src ORDER BY k",
        )
        self.assertFalse(report.output["general_foundry_tabular_support"])
        self.assertEqual(report.output["output_format"], "vortex")
        self.assertEqual(report.output["schema_fields"], [
            {"name": "k", "type": "utf8"}, {"name": "v2", "type": "int64"},
        ])
        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as reader:
            actual = reader.read_vortex(vtx_dir / "data.vortex").collect(check=True).to_arrow().to_pylist()
        self.assertEqual(actual, [{"k": "x", "v2": 22}, {"k": "y", "v2": 44}])

    def test_append_write_mode_and_failed_append_preservation(self) -> None:
        import shardloom as sl

        class _DirectAppendDirOutput:
            def __init__(self, dest_dir: Path) -> None:
                self.dest_dir = dest_dir
                self.modes: list[str] = []

            def set_mode(self, mode: str) -> None:
                self.modes.append(mode)

            def path_for_write_table(self) -> Path:
                return self.dest_dir

        pq_dir = self.root / "append_pq"
        out_h = _DirectAppendDirOutput(pq_dir)
        t1 = self.pa.table({"k": ["a"], "v": [1]})
        t2 = self.pa.table({"k": ["b"], "v": [2]})
        execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(t1))],
            output=FoundryOutputSpec(handle=out_h, output_format="parquet", write_mode="append"),
            resources=self.resources,
            transform=lambda _ctx, rels: rels["src"],
        )
        execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(t2))],
            output=FoundryOutputSpec(handle=out_h, output_format="parquet", write_mode="append"),
            resources=self.resources,
            transform=lambda _ctx, rels: rels["src"],
        )
        self.assertTrue((pq_dir / "part-00000.parquet").is_file())
        self.assertTrue((pq_dir / "part-00001.parquet").is_file())
        self.assertEqual(out_h.modes, ["append", "append"])

        with sl.context(transport="native", memory_bytes=64 << 20, max_parallelism=1) as reader:
            union_rows = sorted(
                reader.read_parquet(pq_dir).collect(check=True).to_arrow().to_pylist(),
                key=lambda r: r["k"],
            )
        self.assertEqual(union_rows, [{"k": "a", "v": 1}, {"k": "b", "v": 2}])

        # Injected failure on a subsequent append preserves existing committed parts untouched.
        class _FailingAppendDirOutput(_DirectAppendDirOutput):
            def path_for_write_table(self) -> Path:
                raise IOError("injected append publication abort")

        before_parts = {p.name: p.read_bytes() for p in sorted(pq_dir.glob("*.parquet"))}
        with self.assertRaises(FoundryBoundaryError):
            execute_foundry_transform(
                inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(t2))],
                output=FoundryOutputSpec(handle=_FailingAppendDirOutput(pq_dir), output_format="parquet", write_mode="append"),
                resources=self.resources,
                transform=lambda _ctx, rels: rels["src"],
            )
        after_parts = {p.name: p.read_bytes() for p in sorted(pq_dir.glob("*.parquet"))}
        self.assertEqual(after_parts, before_parts)

        # Vortex filesystem append creates sequential part-00000.vortex and part-00001.vortex.
        vtx_dir = self.root / "append_vtx"
        vtx_out = _MockVortexFsOutput(vtx_dir)
        execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(t1))],
            output=FoundryOutputSpec(handle=vtx_out, output_format="vortex", write_mode="append"),
            resources=self.resources,
            transform=lambda _ctx, rels: rels["src"],
        )
        execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(t2))],
            output=FoundryOutputSpec(handle=vtx_out, output_format="vortex", write_mode="append"),
            resources=self.resources,
            transform=lambda _ctx, rels: rels["src"],
        )
        self.assertTrue((vtx_dir / "part-00000.vortex").is_file())
        self.assertTrue((vtx_dir / "part-00001.vortex").is_file())

    def test_job_resources_limit_the_arrow_exchange_and_constrain_new_declarations(self) -> None:
        small = map_foundry_resources(
            container_memory_bytes=64 << 20, max_parallelism=1, python_headroom_bytes=4096,
            spill_dir=self.root / "scratch",
        )
        self.assertEqual(small.execution_resources.limits, ExecutionResourceLimits(small.engine_memory_bytes, 1))
        data = self.pa.table({"k": range(300), "payload": ["x" * 200] * 300})
        out = _MockArrowOutput(self.root / "oversize.parquet")
        path = self.root / "source.parquet"
        self.pq.write_table(data, path)
        for alias, handle in (("source", _MockArrowInput(data)), ("source", _MockPathInput(path))):
            with self.subTest(handle=type(handle).__name__), self.assertRaises(FoundryBoundaryError) as denied:
                execute_foundry_transform(
                    inputs=[FoundryInputSpec(alias, handle)], output=FoundryOutputSpec(out),
                    resources=small, sql="SELECT * FROM source",
                )
            self.assertEqual(denied.exception.code, "SL_FOUNDRY_EXCHANGE_BUDGET")
            self.assertEqual(out.write_calls, 0)
            self.assertEqual(out.mode_history, [])
            self.assertEqual(list(small.spill_dir.iterdir()), [])

        file = _MockPathContextOutput(self.root / "bulk")
        report = execute_foundry_transform(
            inputs=[FoundryInputSpec("source", _MockPathInput(path))], output=FoundryOutputSpec(file),
            resources=small, sql="SELECT * FROM source",
        )
        self.assertEqual(self.pq.read_table(file.dest_dir).to_pydict(), data.to_pydict())
        self.assertEqual(report.resource_allocation["arrow_exchange_bytes"], 0)

    def test_job_resources_charge_distinct_arrow_inputs_and_reuse_the_same_pinned_view(self) -> None:
        profile = map_foundry_resources(
            container_memory_bytes=64 << 20, max_parallelism=1, python_headroom_bytes=5000,
        )
        table = self.pa.table({"k": range(400)})
        first = _MockArrowInput(table)
        out = _MockArrowOutput(self.root / "total.parquet")

        def run(second):
            return execute_foundry_transform(
                inputs=[FoundryInputSpec("a", first), FoundryInputSpec("b", second)],
                output=FoundryOutputSpec(out), resources=profile,
                sql="SELECT COUNT(*) AS n FROM a JOIN b ON a.k = b.k",
            )

        with self.assertRaises(FoundryBoundaryError) as denied:
            run(_MockArrowInput(table, rid="ri.other"))
        self.assertEqual(denied.exception.code, "SL_FOUNDRY_EXCHANGE_BUDGET")
        self.assertEqual(out.write_calls, 0)
        report = run(first)
        self.assertEqual(out.last_table.to_pydict(), {"n": [400]})
        self.assertEqual(report.resource_allocation["arrow_exchange_bytes"],
                         table.get_total_buffer_size() + out.last_table.get_total_buffer_size())

    def test_job_resources_spill_sort_and_grouped_state_and_clean_up_on_refusal(self) -> None:
        scratch = self.root / "scratch"
        scratch.mkdir()
        (scratch / "user.txt").write_text("preserve")
        parts = self.root / "parts"
        parts.mkdir()
        size = 8193
        table = self.pa.table({"id": range(size), "k": [i % 19 for i in range(size)],
                               "v": [i % 10 for i in range(size)], "data": ["Z" * 268 + str(i) for i in range(size)]})
        for start in range(0, size, 4096):
            self.pq.write_table(table.slice(start, 4096), parts / f"{start}.parquet")
        def profile(quota):
            return map_foundry_resources(
                container_memory_bytes=64 << 20, max_parallelism=1, spill_dir=scratch,
                spill_quota_bytes=quota, spill_buffer_bytes=1 << 20,
            )
        out = _MockPathContextOutput(self.root / "sorted")
        def run(resources):
            return execute_foundry_transform(
                inputs=[FoundryInputSpec("src", _MockPathInput(parts))],
                output=FoundryOutputSpec(out), resources=resources, sql="SELECT * FROM src ORDER BY id DESC",
            )
        with self.assertRaises(ShardLoomCommandError):
            run(profile(32 << 10))
        self.assertEqual(out.committed, 0)
        self.assertEqual(out.modes, [])
        self.assertEqual(list(scratch.iterdir()), [scratch / "user.txt"])

        self.resources = profile(64 << 20)
        report = run(self.resources)
        self.assertEqual(out.committed, 1)
        self.assertEqual(self.pq.read_table(out.dest_dir).to_pydict(),
                         {name: values[::-1] for name, values in table.to_pydict().items()})
        self.assertGreater(report.resource_allocation["spill_runs_written"], 0)
        self.assertGreater(report.resource_allocation["spill_peak_disk_bytes"], 0)
        self.assertLessEqual(report.resource_allocation["spill_peak_disk_bytes"], 64 << 20)
        self.assertEqual(report.resource_allocation["spill_actions_checked"], 1)
        maintained = self._maintain(table.select(["k", "v"]))
        self.assertEqual(maintained.resource_allocation["spill_actions_checked"], 3)
        self.assertGreater(maintained.resource_allocation["spill_runs_written"], 0)
        result = self.pq.read_table(self.root / "target")
        self.assertEqual(result.to_pylist(), [
            {"k": k, "row_count": len(range(k, size, 19)), "sum_v": sum(i % 10 for i in range(k, size, 19))}
            for k in range(19)
        ])
        self.assertEqual(list(scratch.iterdir()), [scratch / "user.txt"])
        self.assertEqual((scratch / "user.txt").read_text(), "preserve")

    def test_job_resources_cancellation_closes_producer_and_preserves_published_output(self) -> None:
        import shardloom as sl

        profile = map_foundry_resources(
            container_memory_bytes=64 << 20, max_parallelism=1, spill_dir=self.root / "scratch",
            spill_quota_bytes=32 << 20, spill_buffer_bytes=1 << 20,
        )
        inp = _MockArrowInput(self.pa.table({"k": [1, 2]}))
        out = _MockPathContextOutput(self.root / "unchanged")
        out.dest_dir.mkdir()
        original = out.dest_dir / "part-00000.parquet"
        self.pq.write_table(self.pa.table({"k": [55]}), original)
        prior = original.read_bytes()
        events = []

        def interrupted(ctx, relations):
            def produce():
                try:
                    events.append("opened")
                    yield self.pa.table({"k": range(4096)})
                    ctx.cancel()
                    events.append("cancelled")
                finally:
                    events.append("closed")

            stream = sl.from_batches(produce, schema={"k": "int64"}, streaming=True, client=ctx.client)
            return ctx.sql(
                "SELECT r.k AS k FROM r JOIN l ON r.k = l.k ORDER BY r.k",
                relations={"r": stream, "l": relations["src"]},
            )

        with self.assertRaisesRegex(ShardLoomCommandError, "cancelled"):
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", inp)], output=FoundryOutputSpec(out),
                resources=profile, transform=interrupted,
            )
        self.assertEqual(events, ["opened", "cancelled", "closed"])
        self.assertEqual(out.committed, 0)
        self.assertFalse(out.modes)
        self.assertEqual(list(profile.spill_dir.iterdir()), [])
        self.assertEqual(original.read_bytes(), prior)
        self.assertEqual(list(out.dest_dir.iterdir()), [original])
        execute_foundry_transform(
            inputs=[FoundryInputSpec("src", inp)], output=FoundryOutputSpec(out),
            resources=profile, sql="SELECT k FROM src ORDER BY k",
        )
        self.assertEqual(out.committed, 1)
        self.assertEqual(self.pq.read_table(original).to_pydict(), {"k": [1, 2]})
        self.assertEqual(list(profile.spill_dir.iterdir()), [])

    def test_job_resources_refuse_an_incomplete_spill_receipt_before_host_mutation(self) -> None:
        from shardloom.models import OutputEnvelope

        profile = map_foundry_resources(
            container_memory_bytes=64 << 20, max_parallelism=1, spill_dir=self.root / "scratch",
            spill_quota_bytes=8 << 20, spill_buffer_bytes=1 << 20,
        )
        inp = _MockArrowInput(self.pa.table({"k": [4, 2]}))
        out = _MockPathContextOutput(self.root / "empty")
        read = OutputEnvelope.field_bool

        def missing(envelope, name, *args, **kwargs):
            if name == "relational_spill_owned_cleanup_completed":
                return None
            return read(envelope, name, *args, **kwargs)

        with patch.object(OutputEnvelope, "field_bool", missing), self.assertRaises(FoundryBoundaryError) as err:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("src", inp)], output=FoundryOutputSpec(out),
                resources=profile, sql="SELECT k FROM src ORDER BY k",
            )
        self.assertEqual(err.exception.code, "SL_FOUNDRY_SPILL_INVALID")
        self.assertEqual(out.modes, [])
        self.assertEqual(out.committed, 0)
        self.assertFalse(out.dest_dir.exists())
        self.assertEqual(list(profile.spill_dir.iterdir()), [])

    def test_job_resources_require_a_complete_explicit_spill_grant(self) -> None:
        explicit = dict(spill_dir=self.root, spill_quota_bytes=64 << 20, spill_buffer_bytes=1 << 20)
        for wrong in ({"spill_dir": None}, {"spill_dir": ""}, {"spill_quota_bytes": None},
                      {"spill_buffer_bytes": None}, {"spill_buffer_bytes": 1024}, {"spill_quota_bytes": 128},
                      {"spill_quota_bytes": True}, {"spill_buffer_bytes": 128 << 20}):
            with self.subTest(change=wrong), self.assertRaises(ShardLoomResourceConfigurationError):
                map_foundry_resources(container_memory_bytes=64 << 20, max_parallelism=1,
                                      **{**explicit, **wrong})

    def test_tight_memory_refusal_on_multi_file_join_and_scratch_cleanup(self) -> None:
        d1 = self.root / "tight_left"
        d2 = self.root / "tight_right"
        d1.mkdir()
        d2.mkdir()
        self.pq.write_table(self.pa.table({"id": list(range(100)), "v": list(range(100))}), d1 / "p0.parquet")
        self.pq.write_table(self.pa.table({"id": list(range(100)), "w": list(range(100))}), d2 / "p0.parquet")
        tight = map_foundry_resources(
            container_memory_bytes=4096,
            python_headroom_bytes=2048,
            max_parallelism=1,
            spill_dir=self.root / "tight_spill",
        )
        with self.assertRaisesRegex(ShardLoomCommandError, 'memory reservation denied') as denied:
            execute_foundry_transform(
                inputs=[
                    FoundryInputSpec(alias="l", handle=_MockPathInput(d1)),
                    FoundryInputSpec(alias="r", handle=_MockPathInput(d2)),
                ],
                output=FoundryOutputSpec(handle=_MockArrowOutput(self.root / "never.parquet")),
                resources=tight,
                sql="SELECT l.id, l.v + r.w AS s FROM l AS l JOIN r AS r ON l.id = r.id",
            )
        self.assertFalse(denied.exception.envelope.fallback.attempted)
        self.assertFalse((self.root / "never.parquet").exists())
        self.assertEqual(list((self.root / "tight_spill").glob("shardloom-foundry-job-*")), [])

    def _maintain(
        self, table, *, tx="tx-1", previous=None, replacement=False, delta=None,
        output=None, aggregate=None, store=None, source_rid="ri.source", branch="master",
        handle_tx=None, snapshot=None, unpinned=False, start_tx=None, schema=None,
        source_strategy="auto", source_format=None,
    ):
        class Input:
            rid = source_rid
            end_transaction_rid = None if unpinned else (handle_tx or tx)
            start_transaction_rid = start_tx
            snapshot_id = snapshot

            def arrow(inner, mode):
                self.views.append(mode)
                return {"current": table, "added": delta}[mode]

        current = Input()
        current.branch = branch
        if not hasattr(self, "views"):
            self.views = []
        return execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(
                "cur", current, schema=schema, read_strategy=source_strategy, input_format=source_format,
            ),
            added_input=FoundryInputSpec("diff", current, read_mode="added") if delta is not None else None,
            output=output or FoundryOutputSpec(_MockPathContextOutput(self.root / "target")),
            spec=aggregate or IncrementalAggregateSpec(
                source_rid=source_rid, branch=branch, group_by=("k",), sum_columns=("v",), delta_op_column="op",
            ),
            checkpoint_store=store or IncrementalCheckpointStore(self.root / "checkpoint.json"),
            resources=self.resources, current_transaction_rid=tx, previous_transaction_rid=previous,
            is_snapshot_replacement=replacement,
        )

    def test_incremental_source_range_and_view_identity_are_enforced_before_reads(self) -> None:
        start = self.pa.table({"k": ["a"], "v": [5]})
        delta = self.pa.table({"k": ["a"], "v": [3], "op": ["insert"]})
        with self.assertRaises(FoundryBoundaryError) as missing:
            self._maintain(start, unpinned=True)
        self.assertEqual(missing.exception.code, "SL_INCREMENTAL_SOURCE_MISMATCH")
        self.assertEqual(self.views, [])
        self._maintain(start)
        for kwargs in (
            {"start_tx": "tx-old", "delta": delta, "tx": "tx-2", "previous": "tx-1"},
            {"replacement": "false"}, {"schema": {"k": "utf8", "v": "int32"}},
            {"source_strategy": "arrow"}, {"source_format": "orc"},
        ):
            with self.subTest(change=list(kwargs)), self.assertRaises(FoundryBoundaryError):
                self._maintain(None, **kwargs)
        self.assertEqual(self.views, ["current"])
        self.assertEqual(self.pq.read_table(self.root / "target")["sum_v"].to_pylist(), [5])
        self._maintain(None, start_tx="tx-1", delta=delta, tx="tx-2", previous="tx-1")
        self.assertEqual(self.views, ["current", "added"])
        self.assertEqual(self.pq.read_table(self.root / "target")["sum_v"].to_pylist(), [8])

    def test_output_must_stay_bound_during_computation_and_before_acknowledgement(self) -> None:
        from shardloom.query import LazyFrame
        table = self.pa.table({"k": ["a"], "v": [5]})
        host = _MockPathContextOutput(self.root / "target")
        output = FoundryOutputSpec(host)
        write = LazyFrame.write

        def drift(frame, *args, **kwargs):
            result = write(frame, *args, **kwargs)
            host.branch = "changed"
            return result

        for maintained in (True, False):
            host.branch = "master"
            with self.subTest(maintained=maintained), patch.object(LazyFrame, "write", drift), \
                    self.assertRaises(FoundryBoundaryError) as failed:
                if maintained:
                    self._maintain(table, output=output)
                else:
                    execute_foundry_transform(
                        inputs=[FoundryInputSpec("a", _MockArrowInput(table))],
                        output=output, resources=self.resources, sql="SELECT * FROM a",
                    )
            self.assertIn(failed.exception.code, {"SL_INCREMENTAL_SOURCE_MISMATCH", "SL_FOUNDRY_RESOURCE_MISMATCH"})
            self.assertEqual(host.committed, 0)
            self.assertEqual(host.modes, [])
            self.assertFalse(host.dest_dir.exists())
            self.assertFalse((self.root / "checkpoint.json.pending").exists())
            self.assertEqual(list(self.root.rglob("groups.vortex")), [])

    def test_multiple_exact_measures_and_null_groups_without_an_empty_probe(self) -> None:
        from shardloom.query import LazyFrame
        spec = IncrementalAggregateSpec(
            "ri.source", ("k", "part"), ("v", "extra"), sum_aliases={"extra": "other"},
            delta_op_column="op",
        )
        table = self.pa.table({
            "k": ["a", "a", None], "part": [2, 2, 1], "v": [-(1 << 63), (1 << 63) - 1, None],
            "extra": [None, None, 4],
        })
        changes = self.pa.table({
            "k": ["a", "a", None], "part": [2, 2, 1], "op": ["delete", "insert", "delete"],
            "v": [-(1 << 63), -(1 << 63) + 8, None], "extra": [None, 12, 4],
        })
        with patch.object(LazyFrame, "limit", side_effect=AssertionError("queries cannot probe types")):
            self._maintain(table, aggregate=spec)
            self._maintain(None, aggregate=spec, tx="tx-2", previous="tx-1", delta=changes)
        self.assertEqual(self.pq.read_table(self.root / "target").to_pylist(), [
            {"k": "a", "part": 2, "row_count": 2, "sum_v": 7, "other": 12},
        ])

    def test_aggregate_declarations_cannot_change_after_validation(self) -> None:
        aliases = {}
        spec = IncrementalAggregateSpec("ri.source", ("k",), ("v",), sum_aliases=aliases)
        aliases["v"] = "__sl_rows"
        self.assertEqual(spec.output_sum_name("v"), "sum_v")
        for fields in (
            {"group_by": ("K", "k")}, {"group_by": ("__SL_rows",)},
            {"count_column": "K"}, {"sum_aliases": {"v": "K"}}, {"sum_aliases": {"bogus": "m"}},
            {"sum_columns": ("v", "v")}, {"retracted_operators": ("median",)},
        ):
            with self.subTest(fields=fields), self.assertRaises(FoundryBoundaryError):
                IncrementalAggregateSpec(**{"source_rid": "ri.source", "group_by": ("k",), "sum_columns": ("v",), **fields})

    def test_checkpoint_is_typed_vortex_and_only_reduces_the_new_change_view(self) -> None:
        table = self.pa.table({
            "k": ["a", "a", "b", None, "c"],
            "v": [(1 << 53) + 1, -(1 << 53), None, 9, 2],
        })
        first = self._maintain(table)
        self.assertEqual(first.incremental["state_format"], "vortex")
        self.assertEqual(first.incremental["maintained_group_count"], 4)
        self.assertEqual(self.views, ["current"])
        manifest = IncrementalCheckpointStore(self.root / "checkpoint.json").load()
        self.assertNotIn("groups", manifest)
        self.assertTrue((self.root / manifest["state_directory"] / "groups.vortex").is_file())
        snapshot = self.root / "target" / "part-00000.parquet"
        self.assertEqual(self.pq.read_table(snapshot).to_pylist(), [
            {"k": None, "row_count": 1, "sum_v": 9},
            {"k": "a", "row_count": 2, "sum_v": 1},
            {"k": "b", "row_count": 1, "sum_v": None},
            {"k": "c", "row_count": 1, "sum_v": 2},
        ])
        delta = self.pa.table({
            "k": ["a", "c", "b", None, None],
            "op": ["insert", "delete", "insert", "delete", "insert"],
            "v": [2, 2, 0, 9, None],
        })
        report = self._maintain(None, delta=delta, tx="tx-2", previous="tx-1")
        self.assertEqual(report.incremental["maintained_group_count"], 3)
        self.assertEqual(self.views, ["current", "added"])
        self.assertFalse((self.root / manifest["state_directory"]).exists())
        self.assertEqual(self.pq.read_table(snapshot).to_pylist(), [
            {"k": None, "row_count": 1, "sum_v": None},
            {"k": "a", "row_count": 3, "sum_v": 3},
            {"k": "b", "row_count": 2, "sum_v": 0},
        ])
        self._maintain(None, tx="tx-3", previous="tx-2", delta=delta.slice(0, 0))
        self.assertEqual(len(list(self.root.rglob("groups.vortex"))), 1)
        self.assertEqual(self.pq.read_table(snapshot).num_rows, 3)

    def test_invalid_changes_and_merged_precision_fail_before_publication(self) -> None:
        table = self.pa.table({"k": ["a", "b", "c"], "v": [1 << 53, None, -(1 << 53)]})
        self._maintain(table)
        manifest = self.root / "checkpoint.json"
        target = self.root / "target" / "part-00000.parquet"
        original = (manifest.read_bytes(), target.read_bytes())
        for key, op, value, reason in (
            ("a", "insert", 1, "PRECISION_BOUND"), ("c", "insert", -1, "PRECISION_BOUND"),
            ("a", "overwrite", 1, "INVALID_OPERATION"), ("a", None, 1, "INVALID_OPERATION"),
            ("a", "delete", 1, "NEGATIVE_RETRACT"), ("b", "delete", 0, "NEGATIVE_RETRACT"),
            ("a", "delete", None, "NEGATIVE_RETRACT"),
        ):
            delta = self.pa.table({
                "k": [key], "op": self.pa.array([op], type=self.pa.string()),
                "v": self.pa.array([value], type=self.pa.int64()),
            })
            with self.subTest(op=op, key=key, value=value), self.assertRaises(FoundryBoundaryError) as error:
                self._maintain(None, delta=delta, tx="tx-2", previous="tx-1")
            self.assertEqual(error.exception.code, "SL_INCREMENTAL_" + reason)
            self.assertEqual(original, (manifest.read_bytes(), target.read_bytes()))
            self.assertEqual(len(list(self.root.rglob("groups.vortex"))), 1)
            self.assertFalse((self.root / "checkpoint.json.pending").exists())

    def test_replay_identity_is_not_just_the_transaction_name(self) -> None:
        table = self.pa.table({"k": ["a"], "v": [6]})
        self._maintain(table, snapshot="s1")
        duplicate = self._maintain(None, snapshot="s1")
        self.assertEqual(duplicate.incremental["action"], "duplicate_skipped_idempotent")
        for changes in (
            {"source_rid": "different"}, {"branch": "other"}, {"snapshot": "s2"},
            {"previous": "other"}, {"tx": " "}, {"handle_tx": "other"}, {"replacement": True},
            {"output": FoundryOutputSpec(_MockPathContextOutput(self.root / "bad", rid="different"))},
            {"output": FoundryOutputSpec(_MockPathContextOutput(self.root / "bad"), write_mode="append")},
            {"output": FoundryOutputSpec(_MockArrowOutput(self.root / "bad"))},
            {"aggregate": IncrementalAggregateSpec("ri.source", ("k",), ("v",), count_column="count_all")},
        ):
            with self.subTest(change=list(changes)), self.assertRaises(FoundryBoundaryError):
                self._maintain(None, **{"snapshot": "s1", **changes})
        self.assertEqual(self.views, ["current"])
        self.assertFalse((self.root / "bad").exists())

    def test_staged_groups_are_bound_through_handoff_and_commit(self) -> None:
        def change():
            payload, = self.root.rglob("groups.vortex")
            replacement = payload.with_suffix(".replacement")
            replacement.write_bytes(b"unvalidated")
            replacement.replace(payload)

        class Output(_MockPathContextOutput):
            @contextmanager
            def path_for_write_table(inner):
                with super().path_for_write_table() as path:
                    yield path
                    if phase == "handoff":
                        change()

            def commit(inner):
                super().commit()
                if phase == "commit":
                    change()

        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        for phase in ("handoff", "commit"):
            with self.subTest(phase=phase):
                output = Output(self.root / phase)
                with self.assertRaises(FoundryBoundaryError) as changed:
                    self._maintain(self.pa.table({"k": ["x"], "v": [5]}), output=FoundryOutputSpec(output))
                self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
                self.assertEqual(output.committed, int(phase == "commit"))
                self.assertFalse(store.path.exists())
                self.assertEqual(store._pending.exists(), phase == "commit")
                if phase == "handoff":
                    replaced, = self.root.rglob("groups.vortex")
                    self.assertEqual(replaced.read_bytes(), b"unvalidated")
                    replaced.unlink()
                if phase == "commit":
                    with self.assertRaises(FoundryBoundaryError) as corrupt:
                        self._maintain(None, output=FoundryOutputSpec(output))
                    self.assertEqual(corrupt.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
                    self.assertEqual(output.committed, 1)

    def test_changed_confirmed_state_is_rejected_before_the_next_reduction(self) -> None:
        from shardloom.query import LazyFrame

        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        self._maintain(self.pa.table({"k": ["x"], "v": [3]}))
        first = store.path.read_bytes()
        file = store._payload(store.load())
        original = LazyFrame.schema

        def replace_state(frame, *args, **kwargs):
            result = original(frame, *args, **kwargs)
            replacement = file.with_suffix(".new")
            replacement.write_bytes(file.read_bytes())
            replacement.replace(file)
            return result

        delta = self.pa.table({"k": ["x"], "v": [2], "op": ["insert"]})
        with patch.object(LazyFrame, "schema", replace_state), \
                patch.object(LazyFrame, "write", side_effect=AssertionError("read a changed parent")), \
                self.assertRaises(FoundryBoundaryError) as denied:
            self._maintain(None, previous="tx-1", tx="tx-2", delta=delta)
        self.assertEqual(denied.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(store.path.read_bytes(), first)
        self.assertFalse(store._pending.exists())

    def test_oversize_checkpoint_is_never_committed_or_replayed(self) -> None:
        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        host = _MockPathContextOutput(self.root / "target")
        with patch("shardloom._foundry_checkpoint._MAX_MANIFEST_BYTES", 256), \
                self.assertRaises(FoundryBoundaryError) as error:
            self._maintain(self.pa.table({"k": ["x"], "v": [3]}), output=FoundryOutputSpec(host))
        self.assertEqual(error.exception.code, "SL_INCREMENTAL_CHECKPOINT_TOO_LARGE")
        self.assertEqual(host.committed, 0)
        self.assertFalse(store.path.exists())
        self.assertFalse(store._pending.exists())
        self.assertFalse(list(self.root.rglob("groups.vortex")))

    def test_bounded_checkpoint_reads_and_tampered_confirmation_leave_the_parent_in_place(self) -> None:
        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        self._maintain(self.pa.table({"k": ["x"], "v": [3]}))
        first = store.path.read_bytes()

        class Output(_MockPathContextOutput):
            def commit(inner):
                super().commit()
                store._pending.write_bytes(first)

        out = Output(self.root / "target")
        with self.assertRaises(FoundryBoundaryError) as corrupt:
            self._maintain(self.pa.table({"k": ["x"], "v": [6]}), previous="tx-1", tx="tx-2",
                           output=FoundryOutputSpec(out))
        self.assertEqual(corrupt.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
        self.assertEqual(out.committed, 1)
        self.assertEqual(store.path.read_bytes(), first)
        self.assertEqual(store.load()["last_transaction_rid"], "tx-1")
        # A checksum alone cannot bound JSON parsing. Legal trailing whitespace
        # beyond the envelope size must fail before deserialization.
        store.path.write_bytes(first + b" " * (1 << 20))
        with patch("json.loads", side_effect=AssertionError("parsed an oversized manifest")):
            with self.assertRaises(FoundryBoundaryError) as oversized:
                store.load()
        self.assertEqual(oversized.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")

    def test_recover_after_host_commit_before_checkpoint_advances(self) -> None:
        table = self.pa.table({"k": ["x"], "v": [5]})
        delta = self.pa.table({"k": ["x"], "v": [2], "op": ["insert"]})
        self._maintain(table)
        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        result = self.root / "target" / "part-00000.parquet"
        original_replace = os.replace

        def fail_confirmation(src, dst):
            if Path(dst) == store.path:
                raise OSError("interrupted after host commit")
            return original_replace(src, dst)

        with patch("os.replace", side_effect=fail_confirmation), self.assertRaises(FoundryBoundaryError) as error:
            self._maintain(None, tx="tx-2", previous="tx-1", delta=delta)
        self.assertEqual(error.exception.code, "SL_INCREMENTAL_CHECKPOINT_COMMIT_FAILED")
        self.assertEqual(store.load()["last_transaction_rid"], "tx-1")
        self.assertEqual(self.pq.read_table(result)["sum_v"].to_pylist(), [7])
        with self.assertRaises(FoundryBoundaryError) as busy:
            self._maintain(None, tx="tx-3", previous="tx-2", delta=delta)
        self.assertEqual(busy.exception.code, "SL_INCREMENTAL_PENDING_DELIVERY")
        replay = self._maintain(None, tx="tx-2", previous="tx-1", delta=delta)
        self.assertEqual(replay.incremental["action"], "pending_snapshot_replayed")
        self.assertEqual(self.views, ["current", "added"])
        self.assertEqual(store.load()["last_transaction_rid"], "tx-2")
        self.assertEqual(self.pq.read_table(result)["sum_v"].to_pylist(), [7])
        self.assertEqual(len(list(self.root.rglob("groups.vortex"))), 1)

    def test_pending_snapshot_requires_its_exact_confirmed_parent(self) -> None:
        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        first = self.pa.table({"k": ["x"], "v": [2]})
        delta = self.pa.table({"k": ["x"], "v": [3], "op": ["insert"]})
        self._maintain(first)
        parent = store.path.read_bytes()
        target = _MockPathContextOutput(self.root / "target")
        request = dict(tx="tx-2", previous="tx-1", delta=delta, output=FoundryOutputSpec(target))
        with patch.object(target, "commit", return_value=False), self.assertRaises(FoundryBoundaryError):
            self._maintain(None, **request)
        self.assertTrue(store._pending.exists())
        store.path.unlink()  # restoring only the unconfirmed half of a checkpoint
        with self.assertRaises(FoundryBoundaryError) as missing:
            self._maintain(None, **request)
        self.assertEqual(missing.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
        self.assertEqual(target.committed, 0)
        store.path.write_bytes(parent)
        self._maintain(None, **request)
        self.assertEqual(target.committed, 1)
        self.assertEqual(self.views, ["current", "added"])
        self.assertEqual(self.pq.read_table(target.dest_dir)["sum_v"].to_pylist(), [5])

    def test_checkpoint_rejects_incomplete_or_inconsistent_metadata_before_reading(self) -> None:
        from shardloom._foundry_checkpoint import _checksum

        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        self._maintain(self.pa.table({"k": ["x"], "v": [3]}))
        original = store.path.read_bytes()
        for route, key, value in (
            ((), "last_transaction_rid", "someone-else"),
            ((), "column_types", ["utf8"]),
            (("delivery",), "views", []),
            (("identity",), "source", []),
            (("identity", "operator"), "group_by", None),
            (("delivery", "views", 0), "transaction_rid", "different"),
            (("delivery", "views", 0), "read_mode", "previous"),
            (("delivery", "views", 0), "snapshot_id", "  "),
            (("delivery", "views", 0), "start_transaction_rid", False),
            (("delivery", "views", 0), "input_format", "iceberg"),
        ):
            data = json.loads(original)
            part = data["content"]
            for item in route:
                part = part[item]
            part[key] = value
            data["sha256"] = _checksum(data["content"])
            store.path.write_text(json.dumps(data), encoding="utf-8")
            with self.subTest(key=key):
                with self.assertRaises(FoundryBoundaryError) as corrupt:
                    store.load()
                self.assertEqual(corrupt.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
        self.assertEqual(self.views, ["current"])

    def test_corrupt_state_and_overlapping_writers_cannot_skip_or_publish(self) -> None:
        store = IncrementalCheckpointStore(self.root / "checkpoint.json")
        self._maintain(self.pa.table({"k": ["x"], "v": [5]}))
        with store._exclusive(), self.assertRaises(FoundryBoundaryError) as busy:
            self._maintain(None)
        self.assertEqual(busy.exception.code, "SL_INCREMENTAL_CHECKPOINT_BUSY")
        file = next(self.root.rglob("groups.vortex"))
        file.write_bytes(file.read_bytes()[:-1])
        with self.assertRaises(FoundryBoundaryError) as corrupt:
            self._maintain(None)
        self.assertEqual(corrupt.exception.code, "SL_INCREMENTAL_CORRUPT_CHECKPOINT")
        store.path.write_text('{"schema_version":"shardloom.foundry_incremental_state.v1"}', encoding="utf-8")
        with self.assertRaises(FoundryBoundaryError):
            store.load()
        self.assertEqual(self.views, ["current"])

    def test_multi_transaction_changes_match_independent_complete_reductions(self) -> None:
        import random

        # Compare every published result with an independent scan of all live
        # values. The consumer can verify changes without a second query engine.
        rng = random.Random(619)
        source_schema = self.pa.schema([
            ("k", self.pa.string()), ("dept", self.pa.int64()),
            ("v", self.pa.int64()), ("credit", self.pa.int64()),
        ])
        change_schema = source_schema.append(self.pa.field("op", self.pa.string()))
        spec = IncrementalAggregateSpec(
            "ri.source", ("k", "dept"), ("v", "credit"), delta_op_column="op",
            sum_aliases={"credit": "credited"},
        )
        live = []
        for generation in range(7):
            tx = f"batch-{generation}"
            changes = []
            for _ in range(25):
                if live and (generation == 6 or rng.randrange(3) == 0):
                    row = live.pop(rng.randrange(len(live)))
                    op = "delete"
                else:
                    row = dict(k=rng.choice((None, "a", "b", "首")), dept=rng.choice((None, 7, 9)),
                               v=rng.choice((None, 1, -5, 20)), credit=rng.choice((None, -1, 0, 15)))
                    live.append(row)
                    op = "insert"
                changes.append(dict(row, op=op))
            if generation == 6:
                changes.extend(dict(row, op="delete") for row in live)
                live.clear()
            previous = f"batch-{generation - 1}" if generation else None
            self._maintain(
                self.pa.Table.from_pylist(live, schema=source_schema) if not generation else None,
                tx=tx, previous=previous, start_tx=previous, aggregate=spec,
                delta=self.pa.Table.from_pylist(changes, schema=change_schema) if generation else None,
            )
            actual = self.pq.read_table(self.root / "target")
            self.assertEqual(actual.column_names, ["k", "dept", "row_count", "sum_v", "credited"])
            expected = {}
            for row in live:
                key = (row["k"], row["dept"])
                count, values, credits = expected.get(key, (0, None, None))
                if row["v"] is not None:
                    values = (values or 0) + row["v"]
                if row["credit"] is not None:
                    credits = (credits or 0) + row["credit"]
                expected[key] = count + 1, values, credits
            self.assertEqual(actual.num_rows, len(expected))
            self.assertEqual({
                (row["k"], row["dept"]): (row["row_count"], row["sum_v"], row["credited"])
                for row in actual.to_pylist()
            }, expected)
            self.assertEqual(len(list(self.root.rglob("groups.vortex"))), 1)
        self.assertEqual(self.views, ["current"] + ["added"] * 6)

    def test_changed_current_schema_is_checked_before_using_a_matching_delta(self) -> None:
        self._maintain(self.pa.table({"k": ["x"], "v": [5]}))
        delta = self.pa.table({"k": ["x"], "v": [6], "op": ["insert"]})
        changed = self.pa.table({"k": ["x", "x"], "v": self.pa.array([5, 6], type=self.pa.int32())})
        completed = self._maintain(
            changed, tx="tx-2", previous="tx-1", delta=delta, schema={"k": "utf8", "v": "int32"},
        )
        self.assertEqual(completed.incremental["action"], "schema_change_full_recompute")
        self.assertEqual(self.views, ["current", "current"])
        self.assertEqual(self.pq.read_table(self.root / "target")["sum_v"].to_pylist(), [11])

    def test_source_change_during_host_staging_prevents_explicit_commit(self) -> None:
        source = _MockArrowInput(self.pa.table({"k": [5]}))
        source.branch = "initial"
        calls = []

        class Output:
            path_for_write_table = self.root / "staging"

            def write_table(self, path):
                source.branch = "moved"

            def commit(self):
                calls.append("committed")

        with self.assertRaises(FoundryBoundaryError) as changed:
            execute_foundry_transform(
                inputs=[FoundryInputSpec("t", source)], output=FoundryOutputSpec(Output()),
                sql="SELECT * FROM t", resources=self.resources,
            )
        self.assertEqual(changed.exception.code, "SL_FOUNDRY_RESOURCE_MISMATCH")
        self.assertEqual(calls, [])
        self.assertEqual(list(Output.path_for_write_table.iterdir()), [])

    def test_count_only_and_empty_typed_state_recover_via_native_append(self) -> None:
        keys = self.pa.table({"k": ["us", "us", "eu"], "dept": [1, 1, 2]})
        spec = IncrementalAggregateSpec("ri.source", ("k", "dept"))
        first = self._maintain(keys.slice(0, 0), aggregate=spec)
        self.assertEqual(first.output["row_count"], 0)
        report = self._maintain(None, tx="tx-2", previous="tx-1", delta=keys, aggregate=spec)
        self.assertEqual(report.incremental["action"], "incremental_append")
        self.assertEqual(self.views, ["current", "added"])
        self.assertEqual(self.pq.read_table(self.root / "target").to_pylist(), [
            {"k": "eu", "dept": 2, "row_count": 1}, {"k": "us", "dept": 1, "row_count": 2},
        ])

    def test_type_change_reads_the_complete_current_view_and_preserves_unsigned_values(self) -> None:
        table = self.pa.table({"k": ["x"], "v": [5]})
        self._maintain(table)
        rows = self.pa.table({"k": ["x", "x"], "v": self.pa.array([5, 11], type=self.pa.uint64())})
        delta = rows.slice(1).append_column("op", self.pa.array(["insert"]))
        report = self._maintain(rows, tx="tx-2", previous="tx-1", delta=delta)
        self.assertEqual(report.incremental["action"], "schema_change_full_recompute")
        self.assertEqual(self.views, ["current", "added", "current"])
        self.assertEqual(self.pq.read_table(self.root / "target")["sum_v"].to_pylist(), [16])

    def test_adversarial_incremental_gap_recompute_previous_mode_and_bounds(self) -> None:
        cur_dir = self.root / "adv_cur"
        prev_dir = self.root / "adv_prev"
        add_dir = self.root / "adv_add"
        out_dir = self.root / "adv_out"
        ckpt_path = self.root / "adv_ckpt.json"
        for d in (cur_dir, prev_dir, add_dir):
            d.mkdir()
        schema = self.pa.schema([self.pa.field("region", self.pa.string()), self.pa.field("amount", self.pa.int64()), self.pa.field("_op", self.pa.string())])
        self.pq.write_table(self.pa.Table.from_pylist([{"region": "us", "amount": 5, "_op": "insert"}], schema=schema), prev_dir / "p0.parquet")
        self.pq.write_table(self.pa.Table.from_pylist([{"region": "us", "amount": 10, "_op": "insert"}, {"region": "eu", "amount": 7, "_op": "insert"}], schema=schema), cur_dir / "p0.parquet")

        ice_in = _MockModeAwareIcebergInput(
            current_dir=cur_dir, added_dir=add_dir, previous_dir=prev_dir, rid="ri.iceberg.adv",
        )
        # Verify explicit 'previous' read mode preserves metadata and executes cleanly.
        prev_rep = execute_foundry_transform(
            inputs=[FoundryInputSpec(alias="prev_tbl", handle=ice_in, resource_kind="foundry_managed_iceberg", read_mode="previous")],
            output=FoundryOutputSpec(handle=_MockArrowOutput(self.root / "prev_out.parquet")),
            resources=self.resources,
            sql="SELECT region, amount FROM prev_tbl",
        )
        self.assertEqual(prev_rep.inputs[0]["read_mode"], "previous")

        # Initial snapshot & gap recovery under on_gap='recompute'.
        recompute_spec = IncrementalAggregateSpec(
            source_rid="ri.iceberg.adv",
            group_by=("region",),
            sum_columns=("amount",),
            delta_op_column="_op",
            on_gap="recompute",
        )
        ckpt = IncrementalCheckpointStore(ckpt_path)
        out_h = _MockPathContextOutput(out_dir)
        ice_in.end_transaction_rid = "tx-1"
        execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-1", resource_kind="foundry_managed_iceberg"),
            output=FoundryOutputSpec(handle=out_h, resource_kind="foundry_managed_iceberg"),
            spec=recompute_spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-1",
        )
        cur_rows_v2 = [{"region": "us", "amount": 100, "_op": "insert"}, {"region": "apac", "amount": 40, "_op": "insert"}]
        self.pq.write_table(self.pa.Table.from_pylist(cur_rows_v2, schema=schema), cur_dir / "p0.parquet")
        ice_in.end_transaction_rid = "tx-10"
        gap_rep = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-10", resource_kind="foundry_managed_iceberg"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-10", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_h, resource_kind="foundry_managed_iceberg"),
            spec=recompute_spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-10",
            previous_transaction_rid="tx-9",
        )
        self.assertEqual(gap_rep.incremental["action"], "gap_fallback_full_recompute")
        self.assertEqual(
            self.pq.read_table(out_dir / "part-00000.parquet").to_pylist(),
            [{"region": "apac", "row_count": 1, "sum_amount": 40}, {"region": "us", "row_count": 1, "sum_amount": 100}],
        )

        # Negative retraction rejection preserves checkpoint and output intact.
        self.pq.write_table(
            self.pa.Table.from_pylist([{"region": "apac", "amount": 10, "_op": "delete"}, {"region": "apac", "amount": 10, "_op": "delete"}], schema=schema),
            add_dir / "p0.parquet",
        )
        prior_ckpt = ckpt_path.read_text(encoding="utf-8")
        with self.assertRaises(FoundryBoundaryError) as neg_err:
            ice_in.end_transaction_rid = "tx-11"
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-11", resource_kind="foundry_managed_iceberg"),
                added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-11", resource_kind="foundry_managed_iceberg", read_mode="added"),
                output=FoundryOutputSpec(handle=out_h, resource_kind="foundry_managed_iceberg"),
                spec=recompute_spec,
                checkpoint_store=ckpt,
                resources=self.resources,
                current_transaction_rid="tx-11",
                previous_transaction_rid="tx-10",
            )
        self.assertEqual(neg_err.exception.code, "SL_INCREMENTAL_NEGATIVE_RETRACT")
        self.assertEqual(ckpt_path.read_text(encoding="utf-8"), prior_ckpt)

        # Schema-signature change automatically triggers full recomputation.
        self.pq.write_table(
            self.pa.Table.from_pylist([{"region": "apac", "dept": "d1", "amount": 40, "_op": "insert"}], schema=self.pa.schema([
                self.pa.field("region", self.pa.string()), self.pa.field("dept", self.pa.string()), self.pa.field("amount", self.pa.int64()), self.pa.field("_op", self.pa.string())
            ])),
            cur_dir / "p0.parquet",
        )
        schema_spec = IncrementalAggregateSpec(
            source_rid="ri.iceberg.adv",
            group_by=("region", "dept"),
            sum_columns=("amount",),
            delta_op_column="_op",
        )
        ice_in.end_transaction_rid = "tx-12"
        schema_rep = execute_incremental_aggregate_transform(
            current_input=FoundryInputSpec(alias="cur", handle=ice_in, transaction_rid="tx-12", resource_kind="foundry_managed_iceberg"),
            added_input=FoundryInputSpec(alias="add", handle=ice_in, transaction_rid="tx-12", resource_kind="foundry_managed_iceberg", read_mode="added"),
            output=FoundryOutputSpec(handle=out_h, resource_kind="foundry_managed_iceberg"),
            spec=schema_spec,
            checkpoint_store=ckpt,
            resources=self.resources,
            current_transaction_rid="tx-12",
            previous_transaction_rid="tx-10",
        )
        self.assertEqual(schema_rep.incremental["action"], "schema_change_full_recompute")

        # Integer sum exceeding 2^53 boundary fails deterministically.
        huge_tbl = self.pa.table({"region": ["us"], "amount": self.pa.array([(1 << 53) + 1], type=self.pa.int64())})
        with self.assertRaises(FoundryBoundaryError) as prec_err:
            execute_incremental_aggregate_transform(
                current_input=FoundryInputSpec(alias="cur", handle=_MockArrowInput(huge_tbl, rid="ri.huge", tx="tx-h1")),
                output=FoundryOutputSpec(handle=_MockPathContextOutput(self.root / "prec")),
                spec=IncrementalAggregateSpec(source_rid="ri.huge", group_by=("region",), sum_columns=("amount",)),
                checkpoint_store=IncrementalCheckpointStore(self.root / "huge_ckpt.json"),
                resources=self.resources,
                current_transaction_rid="tx-h1",
            )
        self.assertEqual(prec_err.exception.code, "SL_INCREMENTAL_PRECISION_BOUND")


class FoundrySubprocessReadbackTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.native = _load_native()
        cls.pa, cls.pq = _optional_pyarrow()

    def test_independent_process_parquet_and_vortex_readback(self) -> None:
        import shardloom as sl

        with tempfile.TemporaryDirectory(prefix="shardloom-foundry-reopen-") as tmp_dir:
            root = Path(tmp_dir)
            resources = map_foundry_resources(
                container_memory_bytes=128 << 20,
                max_parallelism=2,
                spill_dir=root / "spill",
            )
            tbl = self.pa.table({"id": [1, 2, 3], "grp": ["a", "b", "a"], "val": [10, 20, 30]})
            pq_out = root / "published.parquet"
            vtx_dir = root / "vtx_ds"
            rep_pq = execute_foundry_transform(
                inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(tbl))],
                output=FoundryOutputSpec(handle=_MockArrowOutput(pq_out), output_format="parquet"),
                resources=resources,
                sql="SELECT grp, SUM(val) AS total FROM src GROUP BY grp ORDER BY grp",
            )
            rep_vtx = execute_foundry_transform(
                inputs=[FoundryInputSpec(alias="src", handle=_MockArrowInput(tbl))],
                output=FoundryOutputSpec(handle=_MockVortexFsOutput(vtx_dir), output_format="vortex", target_filename="part-00000.vortex"),
                resources=resources,
                sql="SELECT grp, SUM(val) AS total FROM src GROUP BY grp ORDER BY grp",
            )
            self.assertFalse(rep_pq.live_foundry_enrollment_proved)
            self.assertFalse(rep_vtx.live_foundry_enrollment_proved)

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
import pyarrow.parquet as pq
import shardloom as sl
pq_rows = pq.read_table(sys.argv[1]).to_pylist()
expected = [{"grp": "a", "total": 40.0}, {"grp": "b", "total": 20.0}]
assert pq_rows == expected, pq_rows
with sl.context(transport="native", memory_bytes=32 << 20, max_parallelism=1) as ctx:
    vtx_rows = ctx.read_vortex(Path(sys.argv[2])).collect(check=True).to_arrow().to_pylist()
assert vtx_rows == expected, vtx_rows
"""
            env = os.environ.copy()
            in_source_checkout = SRC.resolve() in Path(sl.__file__).resolve().parents
            if in_source_checkout:
                env["PYTHONPATH"] = str(SRC)
            cmd = [sys.executable, *([] if in_source_checkout else ["-I"]), "-c", child_script, str(pq_out), str(vtx_dir / "part-00000.vortex")]
            completed = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
            self.assertEqual(completed.returncode, 0, completed.stderr or completed.stdout)


if __name__ == "__main__":
    unittest.main()
