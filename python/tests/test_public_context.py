"""Application context/result contracts, including real native ownership."""

from __future__ import annotations

import os
from pathlib import Path
import runpy
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import shardloom as sl
from shardloom import _native_backend
from shardloom.client import ShardLoomClient
from shardloom.errors import (
    ShardLoomClosedError, ShardLoomCommandError, ShardLoomError,
    ShardLoomInstallationError, ShardLoomProtocolError,
)
from shardloom.query import Result, VortexWorkflowExecutionReport
from shardloom.models import OutputEnvelope
try:
    from .test_native_binding import _load_native
except ImportError:
    from test_native_binding import _load_native


GRANT = {"memory_bytes": 64 << 20, "max_parallelism": 2}


class PublicContextContractTests(unittest.TestCase):
    def test_each_scoped_reader_declares_exactly_the_returned_source_and_frame(self):
        cases = (
            ("read", "unused.jsonl", "json"),
            ("read_csv", "unused.csv", "csv"),
            ("read_tsv", "unused.tsv", "tsv"),
            ("read_json", "unused.json", "json"),
            ("read_parquet", "unused.parquet", "parquet"),
            ("read_arrow_ipc", "unused.arrow", "arrow-ipc"),
            ("read_orc", "unused.orc", "orc"),
            ("read_avro", "unused.avro", "avro"),
            ("read_vortex", "unused.vortex", "vortex"),
        )
        with sl.context(transport="native", **GRANT) as ctx:
            session = ctx.session()
            for owner in (ctx, session):
                for method, path, kind in cases:
                    with self.subTest(method=method, owner=type(owner).__name__), mock.patch.object(
                        sl.LazyFrame, "__post_init__", autospec=True, side_effect=sl.LazyFrame.__post_init__,
                    ) as admitted:
                        fields = {} if kind == "vortex" else {"schema": {"id": "int64"}}
                        frame = getattr(owner, method)(path, **fields)
                        self.assertEqual(admitted.call_count, 1)
                        self.assertIs(admitted.call_args.args[0], frame)
                        self.assertEqual(frame.source.source_format, kind)
                        self.assertEqual(frame.source.schema_map, fields.get("schema", {}))
                        self.assertIs(frame.source._session, session if owner is session else None)
                        self.assertIs(frame.client, ctx.client)
                        self.assertEqual(frame.resources, owner.resources)
            self.assertIsNone(ctx.client._native_backend)
            self.assertIsNone(ctx.client._worker_process)
        with self.assertRaises(ShardLoomClosedError):
            session.read_parquet("unused.parquet")

    def test_first_registry_publication_is_shared_only_by_the_same_scope(self):
        from concurrent.futures import ThreadPoolExecutor

        with sl.context(transport="native", **GRANT) as ctx, ThreadPoolExecutor(max_workers=4) as pool:
            session = ctx.session()
            for name in ("catalog", "batch_functions"):
                with self.subTest(name=name):
                    self.assertNotIn(name, vars(ctx))
                    self.assertNotIn(name, vars(session))
                    barrier = threading.Barrier(4, timeout=10)

                    def lookup():
                        barrier.wait()
                        return getattr(ctx, name)

                    entries = [pool.submit(lookup) for _ in range(4)]
                    values = [entry.result(timeout=15) for entry in entries]
                    self.assertTrue(all(value is getattr(ctx, name) for value in values))
                    self.assertIsNot(getattr(session, name), values[0])
                    self.assertIs(getattr(session, name), getattr(session, name))
                    self.assertIs(getattr(session, name)._client, ctx.client)
            self.assertIsNone(ctx.client._native_backend)
            self.assertIsNone(ctx.client._worker_process)

    def test_installation_selects_once_without_loading_native_or_allocating(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            _native_backend, "load_native", side_effect=AssertionError("eager extension load")
        ), mock.patch("shardloom.client.subprocess.Popen", side_effect=AssertionError("child")):
            for platform, expected in [("linux", "native"), ("darwin", "native"), ("win32", "subprocess")]:
                with self.subTest(platform=platform), mock.patch.object(sys, "platform", platform):
                    with sl.context() as ctx:
                        self.assertEqual(ctx.transport, expected)
                        self.assertIsNone(ctx.resources)
                        with mock.patch.dict(os.environ, {"SHARDLOOM_BIN": "later"}):
                            self.assertEqual(ctx.transport, expected)
            for configuration in ({"binary": "declared-cli"}, {"repo_root": "/declared/source"},
                                  {"env": {"SHARDLOOM_BIN": "declared-cli"}},
                                  {"transport": "subprocess"}):
                with sl.context(**configuration) as ctx:
                    self.assertEqual(ctx.transport, "subprocess")
            with mock.patch.object(sys, "platform", "unadmitted-os"):
                with self.assertRaises(ShardLoomInstallationError) as failure:
                    sl.context()
                self.assertEqual(failure.exception.diagnostics[0].code, "SL_NATIVE_UNAVAILABLE")
            with mock.patch.object(sys, "platform", "linux"):
                self.assertEqual(sl.read_csv("unopened.csv").client.transport, "native")

    def test_malformed_resources_precede_extension_or_dataset_access(self):
        with mock.patch.object(_native_backend, "load_native", side_effect=AssertionError("native load")):
            with sl.context(transport="native") as ctx:
                plan = ctx.read_csv("must-not-be-opened.csv").select("id")
                for resources in ({"max_parallelism": -1}, {"memory_bytes": 0, "max_parallelism": 1},
                                  {"memory_bytes": 1 << 20, "max_parallelism": True}):
                    with self.subTest(resources=resources), self.assertRaises(sl.ShardLoomResourceConfigurationError):
                        plan.collect(**resources)
                with self.assertRaises(sl.ShardLoomResourceConfigurationError):
                    ctx.from_result(object(), max_parallelism=0)

    def test_missing_selected_native_backend_is_typed_and_never_starts_cli(self):
        with sl.context(transport="native", **GRANT) as ctx:
            with mock.patch("shardloom.client.subprocess.Popen", side_effect=AssertionError("backend replay")), \
                 mock.patch.object(_native_backend.importlib, "import_module", side_effect=ImportError("missing")):
                with self.assertRaises(ShardLoomInstallationError) as failure:
                    ctx.sql("SELECT 1 AS id").collect()
                self.assertIsInstance(failure.exception, (ShardLoomError, ImportError))
                self.assertFalse(failure.exception.diagnostics[0].fallback.attempted)

    def test_context_session_close_revokes_shared_work_for_both_backends(self):
        for transport in ("native", "subprocess"):
            with self.subTest(transport=transport):
                ctx = sl.context(transport=transport, **GRANT)
                session = ctx.session()
                self.assertIs(ctx.session(), session)
                # Isolate the shared-owner lifecycle from optional native SQL
                # declaration binding; real binding has its own installed tests.
                backend = mock.Mock()
                with mock.patch.object(ctx.client, "_native_backend_for", return_value=backend):
                    plan = ctx.sql("SELECT 1 AS id")
                if transport == "native":
                    backend.declaration.assert_called_once_with(plan)
                else:
                    backend.declaration.assert_not_called()
                session.close()
                self.assertTrue(ctx.closed)
                self.assertTrue(session.closed)
                with self.assertRaises(ShardLoomClosedError):
                    plan.collect()
                with self.assertRaises(ShardLoomClosedError):
                    ctx.sql("SELECT 2 AS id")
                with self.assertRaises(ShardLoomClosedError):
                    ctx.cancel()
                ctx.close()

    def test_result_legacy_name_is_the_same_owner_type(self):
        self.assertIs(Result, VortexWorkflowExecutionReport)
        self.assertIs(sl.Result, sl.VortexWorkflowExecutionReport)

    def test_worker_request_exit_is_never_replayed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            trace, peer = root / "requests", root / "peer.py"
            peer.write_text(
                "import sys\nfrom pathlib import Path\n"
                f"trace = Path({str(trace)!r})\n"
                "if sys.argv[1] == 'python-worker':\n"
                "    request = sys.stdin.readline()\n"
                "    trace.write_text('admitted: ' + request)\n"
                "    raise SystemExit(5)\n"
                "with trace.open('a') as output: output.write('REPLAYED')\n"
            )
            client = ShardLoomClient(binary=[sys.executable, str(peer)], use_persistent_worker=True, timeout=3)
            self.addCleanup(client.close)
            with mock.patch.object(client, "_run_subprocess", side_effect=AssertionError("replayed")):
                with self.assertRaisesRegex(ShardLoomProtocolError, "No request was replayed"):
                    client.run(["run", "sql", "--sql", "SELECT 1"])
            self.assertEqual(trace.read_text().count("admitted:"), 1)
            self.assertNotIn("REPLAYED", trace.read_text())
            self.assertIsNone(client._worker_process)

    def test_cancelling_process_calls_reports_uncertain_publication_and_allows_reuse(self):
        for persistent in (False, True):
            with self.subTest(persistent=persistent), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                entered, peer = root / "entered", root / "peer.py"
                peer.write_text(
                    "import json, sys, time\nfrom pathlib import Path\n"
                    "if sys.argv[1] == 'python-worker': sys.stdin.readline()\n"
                    f"entered = Path({str(entered)!r})\n"
                    "if entered.exists():\n"
                    f"    print(json.dumps({dict(OutputEnvelope.from_field_mapping({'test_reused': 'true'}, command='status').raw)!r}), flush=True)\n"
                    "    raise SystemExit(0)\n"
                    "entered.write_text('entered')\n"
                    "while True: time.sleep(0.1)\n"
                )
                client = ShardLoomClient(binary=[sys.executable, str(peer)], use_persistent_worker=persistent)
                self.addCleanup(client.close)
                outcomes = []

                def run():
                    try:
                        outcomes.append(client.run(["run"]))
                    except BaseException as error:
                        outcomes.append(error)

                thread = threading.Thread(target=run, daemon=True)
                thread.start()
                try:
                    deadline = time.monotonic() + 5
                    while not entered.exists() and thread.is_alive() and time.monotonic() < deadline:
                        time.sleep(0.01)
                    self.assertTrue(entered.exists())
                    client.cancel()
                    thread.join(5)
                    self.assertFalse(thread.is_alive())
                    self.assertEqual(len(outcomes), 1)
                    self.assertIsInstance(outcomes[0], ShardLoomCommandError)
                    self.assertEqual(outcomes[0].diagnostics[0].code, "SL_EXECUTION_CANCELLED")
                    self.assertIn("cannot be confirmed", str(outcomes[0]))
                    self.assertEqual(client._active_processes, set())
                    self.assertFalse(client.closed)
                    self.assertEqual(client.status().field("test_reused"), "true")
                finally:
                    client.close()
                    thread.join(5)


class PublicNativeContextTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()

    def context(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            context = sl.context(**GRANT)
        self.assertEqual(context.transport, "native")
        self.addCleanup(context.close)
        return context

    def test_scoped_sql_attaches_the_session_at_binding_and_keeps_catalog_snapshots(self):
        from shardloom import _connected

        ctx = self.context()
        session = ctx.session()
        original = ctx.sql("SELECT 10 AS id")
        self.assertNotIn("catalog", vars(ctx))
        session.register("items", original)
        ctx.register("items", ctx.sql("SELECT 30 AS id"))
        with mock.patch.object(
            sl.LazyFrame, "__post_init__", autospec=True, side_effect=sl.LazyFrame.__post_init__,
        ) as admitted, mock.patch.object(
            _connected, "normalize_relations", wraps=_connected.normalize_relations,
        ) as normalize:
            snapshot = session.sql("SELECT id FROM items")
            self.assertEqual(admitted.call_count, 1)
            self.assertIs(admitted.call_args.args[0], snapshot)
            self.assertIs(snapshot.source._session, session)
            self.assertEqual(normalize.call_count, 1)
        session.register("items", ctx.sql("SELECT 20 AS id"), replace=True)
        derived = snapshot.sql("SELECT id FROM this")
        self.assertIs(derived.source._session, session)
        self.assertEqual(derived.collect().to_rows(), ({"id": 10},))
        self.assertEqual(session.sql("SELECT id FROM items").collect().to_rows(), ({"id": 20},))
        self.assertEqual(ctx.sql("SELECT id FROM items").collect().to_rows(), ({"id": 30},))
        override = session.sql("SELECT id FROM items", relations={"ITEMS": original})
        self.assertEqual(override.collect().to_rows(), ({"id": 10},))
        with self.assertRaisesRegex(ValueError, "duplicate relation"):
            session.sql("SELECT id FROM items", relations={"ITEMS": original, "items": original})

    def test_automatic_local_resources_cover_sql_frames_and_inherited_overrides(self):
        limits = sl.ExecutionResourceLimits(memory_bytes=256 << 20, max_parallelism=2)
        with sl.context(transport="native", resource_limits=limits) as ctx:
            self.assertIsNone(ctx.resources)
            frame = ctx.range(0, 4).limit(2)
            self.assertIsNone(ctx.client._native_backend)
            for options, memory, lanes in (
                ({}, "automatic", "automatic"),
                (dict(memory_bytes=(64 << 20) + 1), "execution_call", "automatic"),
                (dict(max_parallelism=1), "automatic", "execution_call"),
                ({}, "automatic", "automatic"),
            ):
                with self.subTest(options=options):
                    result = frame.collect(check=True, **options)
                    self.assertEqual(result.to_rows(), ({"value": 0}, {"value": 1}))
                    field = result.details.field
                    self.assertEqual(field("execution_resource_memory_origin"), memory)
                    self.assertEqual(field("execution_resource_parallelism_origin"), lanes)
                    declared = int(field("execution_resource_declared_memory_bytes"))
                    workers = int(field("execution_resource_declared_max_parallelism"))
                    self.assertTrue(0 < declared <= limits.memory_bytes)
                    self.assertTrue(0 < workers <= limits.max_parallelism)
                    if "memory_bytes" in options:
                        self.assertEqual(declared, options["memory_bytes"])
                    if "max_parallelism" in options:
                        self.assertEqual(workers, options["max_parallelism"])
                    self.assertEqual(field("execution_resource_admission_status"), "admitted")
            with self.assertRaises(sl.ShardLoomResourceConfigurationError):
                frame.collect(max_parallelism=3)
            self.assertIsNone(ctx.resources)
            sql = ctx.sql("SELECT 7 AS id").collect(check=True)
            self.assertEqual(sql.to_rows(), ({"id": 7},))
            self.assertEqual(sql.details.field("execution_resource_memory_origin"), "automatic")

        with sl.context(transport="native", memory_bytes=128 << 20) as ctx:
            self.assertIsNone(ctx.client._native_backend)
            session = ctx.session(max_parallelism=1)
            self.assertEqual(session.resources.memory_origin, "context")
            self.assertEqual(session.resources.parallelism_origin, "session")
            frame = ctx.from_rows([{"n": 1}, {"n": 3}]).select("n")
            result = frame.collect(check=True)
            self.assertEqual(result.to_rows(), ({"n": 1}, {"n": 3}))
            self.assertEqual(result.details.field("execution_resource_memory_origin"), "context")
            self.assertEqual(result.details.field("execution_resource_parallelism_origin"), "automatic")
            self.assertEqual(ctx.session().sql("SELECT 3 AS v").collect(check=True).to_rows(), ({"v": 3},))

    def test_raw_local_commands_keep_partial_client_defaults_and_limits_across_transports(self):
        commands = ["run", "sql", "--sql", "SELECT 9 AS n", "--request", "collect",
                    "--bounded", "true", "--materialization-policy", "bounded"]
        binary = os.environ.get("SHARDLOOM_SURFACE_TEST_BINARY")
        transports = [{"transport": "native"}]
        if binary:
            transports.extend({"binary": binary, "use_persistent_worker": worker} for worker in (False, True))
        limit = sl.ExecutionResourceLimits(memory_bytes=64 << 20, max_parallelism=2)
        for transport in transports:
            for key, value in (("memory_bytes", 32 << 20), ("max_parallelism", 1)):
                with self.subTest(transport=transport, setting=key):
                    client = ShardLoomClient(**transport, resource_limits=limit, **{key: value})
                    try:
                        self.assertFalse(client.status().is_error)
                        if client.transport == "native":
                            self.assertFalse(client._native_backend.session.snapshot()["native_owner_initialized"])
                        self.assertTrue(client.run([*commands, "--max-parallelism", "3",
                                                    "--parallelism-limit", "8"], check=False).is_error)
                        result = client.run(commands)
                        self.assertEqual(result.field("result_jsonl"), '{"n":9}\n')
                        self.assertEqual(result.field_int("execution_resource_declared_" + key), value)
                        self.assertEqual(result.field("execution_resource_memory_origin"),
                                         "automatic" if key == "max_parallelism" else "execution_call")
                        self.assertEqual(result.field("execution_resource_parallelism_origin"),
                                         "automatic" if key == "memory_bytes" else "execution_call")
                        self.assertLessEqual(result.field_int("execution_resource_declared_memory_bytes"), 64 << 20)
                        overridden = client.run([*commands, "--max-parallelism", "2", "--memory-bytes", str(48 << 20)])
                        self.assertEqual(overridden.field_int("execution_resource_declared_memory_bytes"), 48 << 20)
                        self.assertEqual(overridden.field_int("execution_resource_declared_max_parallelism"), 2)
                        self.assertEqual(client.run(commands).field_int("execution_resource_declared_" + key), value)
                    finally:
                        client.close()

    def test_local_limits_apply_to_commands_bound_by_another_client(self):
        sender = ShardLoomClient(transport="native", memory_bytes=64 << 20, max_parallelism=3)
        self.addCleanup(sender.close)
        args = sender._public_workflow_facade_args(
            "run", "sql", sql_statement="SELECT 1 AS n", requested_output="collect",
            materialization_policy="bounded", bounded=True,
        )
        self.assertEqual(sender.run(args).field("result_jsonl"), '{"n":1}\n')
        receiver = ShardLoomClient(transport="native", resource_limits=sl.ExecutionResourceLimits(max_parallelism=2))
        self.addCleanup(receiver.close)
        self.assertTrue(receiver.run(args, check=False).is_error)
        self.assertFalse(receiver._native_backend.session.snapshot()["native_owner_initialized"])

    def test_automatic_sizing_is_deferred_for_limited_local_declarations(self):
        with mock.patch.object(_native_backend, "load_native", side_effect=AssertionError("native load")):
            for config in ({"memory_bytes": 1024}, {"max_parallelism": 1}):
                with sl.context(transport="native", **config) as ctx:
                    ctx.read_csv("unopened.csv").select("id")
                    self.assertIsNone(ctx.client._native_backend)
        # SQL binds its declaration using Rust, without starting a resident
        # owner or a capacity probe.
        with sl.context(transport="native", max_parallelism=1) as ctx:
            with mock.patch.object(_native_backend, "native_resources", side_effect=AssertionError("sized")):
                ctx.sql("SELECT 1 AS n")
                self.assertFalse(ctx.client._native_backend.session.snapshot()["native_owner_initialized"])
        declared = self.native.ExecutionResources._local(
            memory_limit_bytes=1234567, parallelism_limit=1,
        )
        self.assertEqual((declared.memory_bytes, declared.max_parallelism), (1234567, 1))
        self.assertEqual(declared.memory_origin, "automatic")
        self.assertEqual(declared.parallelism_origin, "automatic")
        for options in (dict(origin="platform"), dict(memory_bytes=False), dict(max_parallelism=0),
                        dict(memory_bytes=123, memory_limit_bytes=122), dict(parallelism_limit=0)):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.native.ExecutionResources._local(**options)

    def test_automatic_grants_cover_local_readers_and_both_vortex_inputs(self):
        import pyarrow as pa
        import pyarrow.orc as orc
        try:
            from .native_table_fixtures import Fixture
        except ImportError:
            from native_table_fixtures import Fixture

        rows = [{"id": 4, "state": "paid"}, {"id": 1, "state": "open"}, {"id": 2, "state": "paid"}]
        limits = sl.ExecutionResourceLimits(memory_bytes=128 << 20, max_parallelism=2)
        with tempfile.TemporaryDirectory() as directory, sl.context(transport="native", resource_limits=limits) as ctx:
            root = Path(directory)
            csv = root / "orders.csv"
            csv.write_text("id,state\n4,paid\n1,open\n2,paid\n", encoding="utf-8")
            avro = Fixture(root).avro("orders.avro", {
                "type": "record", "name": "Order",
                "fields": [{"name": "id", "type": "long"}, {"name": "state", "type": "string"}],
            }, rows)
            stripe = root / "orders.orc"
            orc.write_table(pa.Table.from_pylist(rows), stripe)
            direct = root / "direct.vortex"
            prepared = root / "prepared.vortex"
            ctx.read_csv(csv).write_vortex(direct)
            ctx.prepare_vortex(csv, prepared)
            for path in (csv, avro, stripe, direct, prepared):
                with self.subTest(path=path.name):
                    frame = ctx.read(path).filter(sl.col("state") == "paid").select("id").sort("id")
                    with self.assertRaises(sl.ShardLoomResourceConfigurationError):
                        frame.collect(max_parallelism=3)
                    result = frame.collect()
                    self.assertEqual(result.to_rows(), ({"id": 2}, {"id": 4}))
                    self.assertEqual(result.details.field("execution_resource_configuration_status"),
                                     "automatic_validated")
                    self.assertTrue(0 < result.details.field_int("execution_resource_declared_memory_bytes") <= 128 << 20)
                    self.assertIn(result.details.field_int("execution_resource_declared_max_parallelism"), (1, 2))
                    self.assertEqual(result.details.field("fallback_attempted"), "false")

    def test_sql_dataframe_use_actual_shared_native_plan_and_values(self):
        ctx = self.context()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "orders.csv"
            source.write_text("id,total,status\n1,12,paid\n2,8,open\n3,25,paid\n")
            frame = ctx.read_csv(source).filter(sl.col("status") == "paid").select("id", "total").sort("id")
            sql = ctx.sql(f"SELECT id,total FROM '{source}' WHERE status = 'paid' ORDER BY id")
            plans = []
            original = _native_backend.NativeBackend._plan

            def track(backend, *args, **kwargs):
                plan = original(backend, *args, **kwargs)
                plans.append(plan)
                return plan

            with mock.patch.object(_native_backend.NativeBackend, "_plan", track), \
                 mock.patch("shardloom.client.subprocess.Popen", side_effect=AssertionError("worker launch")):
                results = [frame.collect(), sql.collect()]
            self.assertEqual(len(plans), 2)
            self.assertTrue(all(type(plan) is self.native.Plan for plan in plans))
            for result in results:
                self.assertIsInstance(result, Result)
                self.assertEqual(result.to_rows(), ({"id": 1, "total": 12}, {"id": 3, "total": 25}))
                self.assertIs(result.details, result.envelope)
                self.assertEqual(result.details.field("python_result_ownership"), "retained_native")
                self.assertEqual(result.details.field("resident_provider_crate"), "vortex")
                self.assertEqual(result.details.field("resident_provider_version"), "=0.93.0")
                self.assertEqual(tuple(name for name, _ in result.schema), ("id", "total"))

    def test_native_chaining_keeps_exact_values_after_context_close_without_export(self):
        ctx = self.context()
        schema = {"id": "int64", "items": {"type": "list", "item": "int64"},
                  "record": {"type": "struct", "fields": {"label": "utf8"}}}
        rows = [{"id": 1, "items": [7, None, -2], "record": {"label": "港"}},
                {"id": 2, "items": None, "record": None}]
        result = ctx.from_rows(rows, schema=schema).collect()
        empty = ctx.from_rows([], schema=schema).collect()
        ctx.close()
        receiver = self.context()
        with mock.patch.object(Result, "to_rows", side_effect=AssertionError("row conversion")), \
             mock.patch.object(Result, "to_arrow", side_effect=AssertionError("Arrow conversion")), \
             mock.patch.object(Result, "python_objects", new_callable=mock.PropertyMock, side_effect=AssertionError("row export")):
            chained = receiver.from_result(result).select("id", "items", "record").collect()
            empty_chain = receiver.from_result(empty).collect()
        receiver.close()
        self.assertEqual(chained.to_rows(), tuple(rows))
        self.assertEqual(empty_chain.to_rows(), ())
        self.assertEqual(chained.schema, result.schema)
        self.assertEqual(empty_chain.schema, empty.schema)

    def test_development_example_reuses_completed_data_after_close(self):
        path = Path(__file__).resolve().parents[2] / "examples/paid-orders/context-result.py"
        example = runpy.run_path(str(path))
        result = example["reuse_completed_result"]("native")
        self.assertEqual(result.to_rows(), ({"id": 1}, {"id": 3}))
        self.assertIsNotNone(result.native_result)

    def test_execution_conveniences_raise_typed_errors_by_default(self):
        ctx = self.context()
        with tempfile.TemporaryDirectory() as directory:
            missing = Path(directory) / "missing.csv"
            frame = ctx.read_csv(missing)
            sql = ctx.sql(f"SELECT * FROM '{missing}'")
            for plan in (frame, sql):
                for name, arguments in (
                    ("collect", ()), ("preview", ()), ("head", ()),
                    ("take", (2,)), ("profile", ()), ("to_python_objects", ()),
                    ("to_arrow", ()), ("to_arrow_table", ()), ("to_arrow_ipc", ()),
                ):
                    with self.subTest(plan=type(plan).__name__, terminal=name):
                        with self.assertRaises(ShardLoomCommandError) as failure:
                            getattr(plan, name)(*arguments)
                        self.assertTrue(failure.exception.diagnostics)
                        self.assertFalse(failure.exception.envelope.fallback.attempted)
                self.assertTrue(plan.collect(check=False).is_error)
            with self.assertRaises(ShardLoomCommandError):
                frame.count()

    def test_file_plan_rejects_changed_generation_without_replaying_completed_data(self):
        ctx = self.context()
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "changing.csv"
            source.write_text("id\n1\n2\n", encoding="utf-8")
            plan = ctx.read_csv(source).sort("id")
            retained = plan.collect()
            self.assertEqual(plan.collect().to_rows(), ({"id": 1}, {"id": 2}))
            source.write_text("id\n7\n8\n9\n", encoding="utf-8")
            with self.assertRaises(ShardLoomCommandError) as changed:
                plan.collect()
            self.assertEqual(changed.exception.diagnostics[0].code, "SL_INVALID_INPUT")
            self.assertIn("prepared source changed; prepare the source again", str(changed.exception))
            self.assertFalse(changed.exception.envelope.fallback.attempted)
            prepared = Path(directory) / "generation-2.vortex"
            ctx.prepare_vortex(source, prepared)
            fresh = ctx.read_vortex(prepared).sort("id").collect()
            self.assertEqual(fresh.to_rows(), ({"id": 7}, {"id": 8}, {"id": 9}))
            self.assertEqual(retained.to_rows(), ({"id": 1}, {"id": 2}))

    def test_session_reuse_false_releases_preparation_without_closing_context(self):
        ctx = self.context()
        session = ctx.session()
        for _ in range(2):
            result = session.sql("SELECT 7 AS id").collect(reuse=False)
            self.assertIsInstance(result, Result)
            self.assertEqual(result.to_rows(), ({"id": 7},))
            self.assertFalse(ctx.closed)
            self.assertEqual(ctx.from_result(result).collect().to_rows(), ({"id": 7},))
        ctx.close()
        self.assertEqual(result.to_rows(), ({"id": 7},))

    def test_session_python_conversion_preserves_logical_binary_values(self):
        from shardloom.session import _session_frame
        ctx = self.context()
        rows = ({"id": 1, "payload": b"\x00\xff"}, {"id": 2, "payload": None})
        frame = ctx.from_rows(rows, schema={"id": "int64", "payload": "binary"})
        session_frame = _session_frame(ctx.session(), frame)
        self.assertEqual(session_frame.to_python_objects(), rows)

    def test_context_cancel_closes_paused_stream_and_preserves_delivered_values(self):
        ctx = self.context()
        with ctx.range(0, 120_013, column="id").iter_batches(batch_rows=2048) as stream:
            batches = list(stream)
            self.assertIsNotNone(stream.report)
        self.assertEqual(sum(len(batch.to_rows()) for batch in batches), 120_013)
        self.assertEqual(batches[-1].to_rows()[-1], {"id": 120_012})
        stream = ctx.range(0, 50, column="id").iter_batches(batch_rows=3)
        retained = next(stream)
        ctx.cancel()
        self.assertIsNone(stream.report)
        with self.assertRaises(sl.ShardLoomCommandError) as cancelled:
            next(stream)
        self.assertEqual(cancelled.exception.diagnostics[0].code, "SL_EXECUTION_CANCELLED")
        with self.assertRaises(StopIteration):
            next(stream)
        self.assertEqual(ctx.sql("SELECT 9 AS id").collect().to_rows(), ({"id": 9},))
        unopened = ctx.range(0, 10, column="id").iter_batches()
        ctx.close()
        with self.assertRaises(sl.ShardLoomCommandError):
            next(unopened)
        self.assertEqual(retained.to_rows(), ({"id": 0}, {"id": 1}, {"id": 2}))

    def test_close_and_cancel_do_not_wait_for_a_running_native_producer(self):
        for action in ("cancel", "close"):
            with self.subTest(action=action):
                ctx = self.context()
                entered, release = threading.Event(), threading.Event()
                outcomes, stops = [], []

                def producer():
                    entered.set()
                    if not release.wait(5):
                        raise RuntimeError("test producer was not released")
                    yield [{"id": 7}]

                stream = ctx.from_batches(
                    producer, schema={"id": "int64"}, streaming=True,
                ).iter_batches()

                def pull():
                    try:
                        outcomes.append(next(stream))
                    except BaseException as error:
                        outcomes.append(error)

                def stop():
                    try:
                        getattr(ctx, action)()
                        stops.append("returned")
                    except BaseException as error:
                        stops.append(error)

                worker = threading.Thread(target=pull, daemon=True)
                stopper = threading.Thread(target=stop, daemon=True)
                worker.start()
                try:
                    self.assertTrue(entered.wait(5))
                    stopper.start()
                    stopper.join(2)
                    self.assertEqual(stops, ["returned"])
                finally:
                    release.set()
                    worker.join(5)
                    if stopper.ident is not None:
                        stopper.join(5)
                    ctx.close()
                self.assertFalse(worker.is_alive())
                self.assertEqual(len(outcomes), 1)
                self.assertIsInstance(outcomes[0], ShardLoomCommandError)
                self.assertIsNone(stream.report)
                self.assertEqual(ctx.closed, True)

    def test_write_receipt_and_reopen_report_real_publication(self):
        ctx = self.context()
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "result.vortex"
            frame = ctx.from_rows([{"id": 1}, {"id": 3}], schema={"id": "int64"})
            receipt = frame.write_vortex(target)
            self.assertIsInstance(receipt, Result)
            self.assertEqual(receipt.output_commit_status, "committed")
            self.assertEqual(ctx.read_vortex(target).collect().to_rows(), ({"id": 1}, {"id": 3}))
            before = target.read_bytes()
            with self.assertRaises(ShardLoomCommandError):
                frame.write_vortex(target)
            self.assertEqual(target.read_bytes(), before)
            with self.assertRaises(ValueError):
                ctx.from_result(receipt)


@unittest.skipUnless(os.environ.get("SHARDLOOM_TEST_INSTALLED_QUICKSTART") == "1",
                     "requires an explicitly selected clean installed package")
class InstalledProcessResultTests(unittest.TestCase):
    def test_sql_null_results_chain_with_exact_schema_across_transports(self):
        for statement in ("SELECT NULL AS n", "SELECT NULL AS n WHERE FALSE",
                          "SELECT NULL AS n, NULL AS other, 7 AS id"):
            for source_transport in ("native", "subprocess"):
                with sl.context(transport=source_transport, **GRANT) as source:
                    result = source.sql(statement).collect()
                for receiver_transport in ("native", "subprocess"):
                    with self.subTest(statement=statement, source=source_transport,
                                      receiver=receiver_transport):
                        with sl.context(transport=receiver_transport, **GRANT) as receiver:
                            chained = receiver.from_result(result).collect()
                        self.assertEqual(chained.to_rows(), result.to_rows())
                        self.assertEqual(chained.schema, result.schema)
                        for name, dtype in chained.schema:
                            if name != "id":
                                self.assertEqual(dtype.name, "bool")
                                self.assertTrue(dtype.nullable)
                        self.assertFalse(chained.fallback_attempted)
                        self.assertFalse(chained.external_engine_invoked)

    def test_process_result_chaining_preserves_empty_nested_nullable_and_exact_types(self):
        schema = {
            "id": "uint64", "items": {"type": "list", "item": "int64"},
            "record": {"type": "struct", "fields": {"label": "utf8"}},
            "payload": "binary",
        }
        rows = ({"id": (1 << 64) - 1, "items": [7, None, -2],
                 "record": {"label": "港"}, "payload": b"\x00\xff"},
                {"id": 2, "items": None, "record": None, "payload": None})
        for source_transport in ("native", "subprocess"):
            with self.subTest(source_transport=source_transport):
                with sl.context(transport=source_transport, **GRANT) as source:
                    result = source.from_rows(rows, schema=schema).collect()
                    empty = source.from_rows([], schema=schema).collect()
                with sl.context(transport="subprocess", **GRANT) as receiver:
                    chained = receiver.from_result(result).select("id", "items", "record", "payload").collect()
                    empty_chain = receiver.from_result(empty).collect()
                self.assertEqual(chained.to_rows(), rows)
                self.assertEqual(empty_chain.to_rows(), ())
                self.assertEqual(chained.schema, result.schema)
                self.assertEqual(empty_chain.schema, empty.schema)
                for completed in (chained, empty_chain):
                    self.assertIsNone(completed.native_result)
                    self.assertFalse(completed.fallback_attempted)
                    self.assertFalse(completed.external_engine_invoked)


if __name__ == "__main__":
    unittest.main()
