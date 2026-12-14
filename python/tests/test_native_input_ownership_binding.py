# SPDX-License-Identifier: Apache-2.0
"""Exact source identities and input lifetimes across native SQL and typed plans."""

import gc
from pathlib import Path
import tempfile
import unittest

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class NativeInputOwnershipTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        from shardloom._input_schema import normalize_schema
        from shardloom._native_backend import _native_fields

        cls.fields = _native_fields(normalize_schema({"x": "int64"}))
        cls.text_fields = _native_fields(normalize_schema({"x": "utf8"}))

    def setUp(self):
        self.session = self.native.Session(self.native.ExecutionResources(64 << 20, 1))
        self.addCleanup(self.session.close)

    def test_native_input_owners_are_unique_ordered_and_live_after_parent_release(self):
        session = self.session
        fields = self.fields
        opened = []

        def leaf(name, value):
            def produce():
                opened.append(name)
                yield [{"x": value}]

            return session.plan(self.native.Relation.scan(name), batches=[(name, produce, fields, False)])

        first = leaf("memory://z", 7)
        second = leaf("memory://a", 3)
        parent = session.sql("SELECT x FROM a UNION ALL SELECT x FROM b",
                             relations=[("a", first), ("b", second)])
        result = session.sql("SELECT x FROM p UNION ALL SELECT x FROM q",
                             relations=[("p", parent), ("q", first)])
        del first, second, parent
        gc.collect()
        self.assertEqual(set(result.source_references), {"memory://a", "memory://z"})
        result.schema_json()
        self.assertEqual(opened, [])
        for _ in range(2):
            opened.clear()
            values, _ = result.collect().row_export()
            self.assertEqual(tuple(values), ({"x": 7}, {"x": 3}, {"x": 7}))
            self.assertEqual(opened, ["memory://a", "memory://z"])

    def test_native_conflicting_owners_fail_before_a_producer_or_file_opens(self):
        session = self.session
        scan = self.native.Relation.scan("memory://source")
        fields = self.fields
        other = self.text_fields
        opened = []

        def producer():
            opened.append(True)
            yield [{"x": 1}]

        def batch(factory=producer, schema=fields, streaming=False):
            return session.plan(scan, batches=[("memory://source", factory, schema, streaming)])

        original = batch()
        for different in (batch(lambda: iter(())), batch(schema=other), batch(streaming=True)):
            with self.assertRaisesRegex(RuntimeError, "SL_INVALID_INPUT.*conflicting producer owners"):
                session.plan(scan, inputs=[original, different])
        memory = session.from_range("x", 1, 1, 1)
        same = session.plan(scan, sources=[("memory://source", memory)])
        variants = [
            same,
            session.plan(scan, sources=[("memory://source", session.from_range("x", 1, 1, 1))]),
            session.plan(scan, tables=[("memory://source", "delta", None, 5, None)]),
            session.plan(scan, tables=[("memory://source", "delta", None, 6, None)]),
            session.plan(scan, files=[("memory://source", "parquet", None)]),
            session.plan(scan, files=[("memory://source", "parquet", "x:int64")]),
            session.plan(scan, files=[("memory://source", "arrow-ipc", None)]),
            session.plan(scan, ranges=[("memory://source", "x", 0, 4, 1, False)]),
            session.plan(scan, ranges=[("memory://source", "x", 1, 5, 1, False)]),
            original,
        ]
        for index, left in enumerate(variants):
            for right in variants[index + 1:]:
                for parents in ([left, right], [right, left]):
                    with self.assertRaisesRegex(RuntimeError, "SL_INVALID_INPUT.*conflicting input owners"):
                        session.plan(scan, inputs=parents)
        retained = session.plan(scan, inputs=[same], sources=[("memory://source", memory)])
        self.assertEqual(tuple(retained.collect().row_export()[0]), ({"x": 1},))
        compatible = session.plan(scan, inputs=[original, batch()])
        self.assertEqual(opened, [])
        self.assertEqual(tuple(compatible.collect().row_export()[0]), ({"x": 1},))
        self.assertEqual(opened, [True])

    def test_native_source_names_remain_exact_through_preparation(self):
        session = self.session
        scan = self.native.Relation.scan
        left = "memory://used"
        for right in (left, "memory://used/", "memory://./used", "memory:///used", "memory://used//"):
            ranges = [(left, "x", 1, 2, 1, False)]
            if right != left:
                ranges.append((right, "x", 5, 6, 1, False))
            for first, second in dict.fromkeys(((left, right), (right, left))):
                plans = (
                    session.sql(f"SELECT x FROM '{first}' UNION ALL SELECT x FROM '{second}'",
                                ranges=ranges),
                    session.plan(scan(first).set_operation(scan(second), kind="union_all"),
                                 ranges=ranges),
                )
                expected = tuple({"x": 1 if name == left else 5} for name in (first, second))
                for surface, plan in zip(("sql", "typed"), plans, strict=True):
                    with self.subTest(surface=surface, first=first, second=second):
                        self.assertCountEqual(plan.source_references, {first, second})
                        plan.schema_json()
                        plan.prepare()
                        self.assertEqual(tuple(plan.collect().row_export()[0]), expected)

    def test_native_invalid_declarations_do_not_open_callbacks_or_files(self):
        session = self.session
        fields = self.fields
        opened = []

        def produce():
            opened.append(True)
            yield [{"x": 9}]

        def read_first(plan):
            with plan.iter_batches() as stream:
                next(stream)

        name = "memory://used"
        query = f"SELECT x FROM '{name}'"
        constant = "SELECT 1 AS x"
        inline, = session.sql(constant).source_references
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "result.vortex"
            targets = [(target, "write_vortex"), (Path(directory) / "result.jsonl", "write_jsonl")]
            for streaming in (False, True):
                def batch(uri):
                    return (uri, produce, fields, streaming)

                declared = [batch(name), batch(name + "/")]
                plans = (
                    (session.sql(query, batches=declared), "not referenced"),
                    (session.plan(self.native.Relation.scan(name), batches=declared), "not referenced"),
                    (session.sql(constant, batches=[batch(name)]), "not referenced"),
                    (session.sql(constant, batches=[batch(inline)]), "conflicts with an inline"),
                    (session.sql(query + f" UNION ALL SELECT x FROM '{name}/'",
                                 batches=[batch(name)]), "format is not declared"),
                )
                for plan, reason in plans:
                    actions = (
                        ("inspect", lambda: plan.check_action("sql", "collect", inspect=True)),
                        ("prepare", plan.prepare),
                        ("collect", plan.collect),
                        ("stream", lambda: read_first(plan)),
                        ("write", lambda: plan.write(target, "write_vortex")),
                        ("fanout", lambda: plan.write_many(targets)),
                    )
                    for action, invoke in actions:
                        with self.subTest(streaming=streaming, reason=reason, action=action):
                            with self.assertRaisesRegex(RuntimeError, f"SL_INVALID_INPUT.*{reason}"):
                                invoke()
                            self.assertEqual(opened, [])
                            self.assertEqual(list(Path(directory).iterdir()), [])
                    schema_reason = ("schema inspection requires" if reason == "format is not declared"
                                     else reason)
                    with self.assertRaisesRegex(RuntimeError, f"SL_INVALID_INPUT.*{schema_reason}"):
                        plan.schema_json()
            missing = Path(directory) / "absent.parquet"
            plan = session.sql(f"SELECT x FROM '{missing}'", batches=[(name, produce, fields, False)])
            with self.assertRaisesRegex(RuntimeError, "SL_INVALID_INPUT.*not referenced"):
                plan.schema_json()
            self.assertEqual(list(Path(directory).iterdir()), [])
        self.assertEqual(opened, [])
        valid = session.sql(query, batches=[(name, produce, fields, False)])
        self.assertEqual(tuple(valid.collect().row_export()[0]), ({"x": 9},))
        self.assertEqual(opened, [True])

    def test_all_native_batch_declarations_are_admitted_before_first_demand(self):
        session = self.session
        fields = self.fields
        opened = []

        def producer(value):
            def read():
                opened.append(value)
                yield [{"x": value}]

            return read

        def union(other, schema, streaming):
            return session.sql(
                f"SELECT x FROM 'memory://a' UNION ALL SELECT x FROM '{other}'",
                batches=[("memory://a", producer(1), fields, False),
                         (other, producer(2), schema, streaming)],
            )

        for streaming in (False, True):
            bad = [("memory://a", producer(1), fields, False), ("memory://b", None, fields, streaming)]
            with self.assertRaisesRegex(TypeError, "producer must be callable"):
                session.sql("SELECT x FROM 'memory://a' UNION ALL SELECT x FROM 'memory://b'",
                            batches=bad)
            self.assertEqual(opened, [])
            # Preflight must identify the same registration owner as execution,
            # even though it now rejects the URI before consuming either reader.
            batch_error = "SL-NATIVE-BATCH: streaming input requires"
            action_error = batch_error if streaming else "native relational execution: memory source requires"
            for name in ("memory://", "events.parquet"):
                with self.subTest(streaming=streaming, name=name):
                    plan = union(name, fields, streaming)
                    # Schema inspection always registers just the batch schema.
                    with self.assertRaisesRegex(RuntimeError, f"SL_INVALID_INPUT: {batch_error}"):
                        plan.schema_json()
                    for action in (plan.prepare, plan.collect):
                        with self.assertRaisesRegex(RuntimeError, f"SL_INVALID_INPUT: {action_error}"):
                            action()
                    self.assertEqual(opened, [])
            for name, schema, reason in (
                ("memory://" + "b" * 16376, fields, "16384 bytes"),
                ("memory://z", [], "at least one field"),
                ("memory://z", fields * 2, "nonempty and distinct"),
            ):
                with self.subTest(streaming=streaming, reason=reason):
                    opened.clear()
                    plan = union(name, schema, streaming)
                    with self.assertRaisesRegex(RuntimeError, f"SL_INVALID_INPUT.*{reason}"):
                        plan.collect()
                    self.assertEqual(opened, [])
            opened.clear()
            valid = union("memory://a/", fields, streaming)
            valid.schema_json()
            self.assertEqual(opened, [])
            self.assertEqual(tuple(valid.collect().row_export()[0]), ({"x": 1}, {"x": 2}))
            self.assertEqual(opened, [1, 2])
            opened.clear()

    def test_native_limits_apply_to_distinct_sources_before_callbacks(self):
        scan = self.native.Relation.scan

        def union(names):
            if len(names) == 1:
                return scan(names[0])
            half = len(names) // 2
            return union(names[:half]).set_operation(union(names[half:]), kind="union_all")

        def unopened():
            self.fail("admission must not demand a batch")

        names = [f"memory://row{i}" for i in range(129)]
        batches = [(name, unopened, self.fields, False) for name in names]
        accepted = self.session.plan(union(names[:128] + names[:1]), batches=batches[:128])
        accepted.check_action("sql", "collect", inspect=True)
        self.assertEqual(len(accepted.source_references), 128)
        rejected = self.session.plan(union(names), batches=batches)
        for action in (lambda: rejected.check_action("sql", "collect", inspect=True), rejected.collect):
            with self.assertRaisesRegex(RuntimeError, "SL_INVALID_INPUT.*exceeds 128"):
                action()

        longest = "memory://" + "a" * (16384 - len("memory://"))
        valid = self.session.plan(scan(longest), batches=[(longest, unopened, self.fields, True)])
        valid.check_action("sql", "collect", inspect=True)
        valid.schema_json()
