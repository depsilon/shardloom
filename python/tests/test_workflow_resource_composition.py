from __future__ import annotations

import unittest

import shardloom as sl
from shardloom.models import OutputEnvelope


class WorkflowResourceCompositionTests(unittest.TestCase):
    def setUp(self):
        self.client = sl.ShardLoomClient(binary="unresolved")
        self.addCleanup(self.client.close)
        self.calls = []

        def run(args, *, check=True):
            self.calls.append(list(args))
            return OutputEnvelope.from_field_mapping({
                "result_jsonl": '{"id":1}\n', "output_row_count": "1",
                "result_payload_complete": "true", "fallback_attempted": "false",
                "external_engine_invoked": "false",
            }, command=args[0])

        self.client.run = run
        self.left_limits = sl.ExecutionResourceLimits(96 << 20, 2)
        self.right_limits = sl.ExecutionResourceLimits(64 << 20, 4)
        self.combined_limits = sl.ExecutionResourceLimits(64 << 20, 2)

    def workflow(self, kind, side, *, configured=True, source_free=False, memory_bytes=32 << 20):
        options = {"client": self.client,
                   "resource_limits": self.left_limits if side == "left" else self.right_limits}
        if configured:
            options.update(memory_bytes=memory_bytes, max_parallelism=1)
        path = f"missing-{side}.csv"
        if kind == "sql":
            if source_free:
                return sl.sql("SELECT 1 AS id", **options)
            return sl.sql(f"SELECT id FROM '{path}'", input=path, input_format="csv", **options)
        return sl.read_csv(path, schema={"id": "int64"}, **options).select("id")

    def assert_policy(self, workflow, *, configured=True):
        self.assertIsInstance(workflow, sl.LazyFrame)
        self.assertEqual(workflow.resource_limits, self.combined_limits)
        self.assertEqual(self.calls, [])
        for request in ({"memory_bytes": (64 << 20) + 1, "max_parallelism": 1},
                        {"memory_bytes": 32 << 20, "max_parallelism": 3}):
            with self.subTest(request=request), self.assertRaises(sl.ShardLoomResourceConfigurationError):
                workflow.collect(**request)
            self.assertEqual(self.calls, [])
        if configured:
            workflow.collect()
        else:
            self.assertIsNone(workflow.resources)
            workflow.collect(memory_bytes=32 << 20, max_parallelism=1)
        self.assertTrue(self.calls)
        for command in self.calls:
            self.assertEqual(command[command.index("--memory-limit-bytes") + 1], str(64 << 20))
            self.assertEqual(command[command.index("--parallelism-limit") + 1], "2")
        self.calls.clear()

    def test_all_set_compositions_intersect_both_ceilings(self):
        for left_kind in ("frame", "sql"):
            for right_kind in ("frame", "sql"):
                for configured in (False, True):
                    for method in ("union", "union_all", "intersect", "except_"):
                        with self.subTest(left=left_kind, right=right_kind, configured=configured, method=method):
                            left = self.workflow(left_kind, "left", configured=configured)
                            right = self.workflow(right_kind, "right", configured=configured)
                            self.assert_policy(getattr(left, method)(right).filter("id > 0"),
                                               configured=configured)

    def test_native_set_declarations_need_no_session_and_keep_both_ceilings(self):
        client = sl.ShardLoomClient(transport="native")
        self.addCleanup(client.close)
        left = sl.read_parquet("absent.parquet", client=client, resource_limits=self.left_limits)
        right = sl.read_vortex("absent.vortex", client=client, resource_limits=self.right_limits)
        for method in ("union", "union_all", "intersect", "except_", "except_rows", "subtract"):
            with self.subTest(method=method):
                query = getattr(left, method)(right).limit(3)
                self.assertEqual(query.resource_limits, self.combined_limits)
                self.assertIsNone(query.resources)
                with self.assertRaises(sl.ShardLoomResourceConfigurationError):
                    query.collect(memory_bytes=80 << 20, max_parallelism=1)
                self.assertIsNone(client._native_backend)
        with self.assertRaisesRegex(ValueError, "another context"):
            left.union(self.workflow("frame", "right"))
        self.assertIsNone(client._native_backend)
        client.close()
        with self.assertRaises(sl.ShardLoomClosedError):
            left.union_all(right)

    def test_join_merge_and_concat_keep_the_right_context_ceiling(self):
        for left_kind in ("frame", "sql"):
            for right_kind in ("frame", "sql"):
                with self.subTest(left=left_kind, right=right_kind):
                    left = self.workflow(left_kind, "left")
                    right = self.workflow(right_kind, "right")
                    self.assert_policy(left.join(right, on="id").select("f.id AS id"))
        left = self.workflow("frame", "left")
        right = self.workflow("frame", "right")
        self.assert_policy(left.merge(right, on="id"))
        self.assert_policy(left.concat(right))

    def test_incompatible_inherited_grant_is_rejected_without_reducing_it(self):
        left = self.workflow("sql", "left", memory_bytes=80 << 20)
        right = self.workflow("sql", "right")
        for method in ("union", "union_all", "intersect", "except_"):
            with self.subTest(method=method), self.assertRaises(sl.ShardLoomResourceConfigurationError):
                getattr(left, method)(right)
        with self.assertRaises(sl.ShardLoomResourceConfigurationError):
            left.join(right, on="id")
        self.assertEqual(self.calls, [])
        self.assertEqual(left.resources.memory_bytes, 80 << 20)

    def test_subquery_expressions_keep_policy_through_composition_and_projection(self):
        for left_kind in ("frame", "sql"):
            for right_kind in ("frame", "sql"):
                with self.subTest(left=left_kind, right=right_kind):
                    left = self.workflow(left_kind, "left")
                    right = self.workflow(right_kind, "right")
                    scalar = sl.scalar_subquery(right.limit(1) if right_kind == "frame" else right)
                    computed = (-scalar).abs().cast("int64").fill_null(0) + 1
                    self.assert_policy(left.with_column("other", computed))
                    predicate = (sl.col("id") >= computed) & ~sl.col("id").isin_source(right, "id")
                    self.assert_policy(left.filter(predicate))
                    self.assert_policy(left.filter(sl.exists_source(right, where=sl.col("id") > 0)))

    def test_simple_sources_resolve_inherited_settings_once(self):
        from unittest.mock import patch
        from shardloom import execution_resources

        for config in ({"resource_limits": self.left_limits},
                       {"memory_bytes": 8 << 20}, {"memory_bytes": 8 << 20, "max_parallelism": 1}):
            client = sl.ShardLoomClient(binary="unresolved", **config)
            self.addCleanup(client.close)
            for declare in (lambda: sl.read("absent.avro", client=client),
                            lambda: sl.read_vortex("absent.vtx", client=client),
                            lambda: sl.sql("SELECT 1", client=client),
                            lambda: sl.range(0, 3, client=client)):
                with self.subTest(config=config), patch.object(
                    execution_resources, "_resolve", wraps=execution_resources._resolve,
                ) as resolve:
                    frame = declare()
                    self.assertIs(frame.resources, client.resources)
                    self.assertIs(frame.resource_limits, client.resource_limits)
                    self.assertEqual(resolve.call_count, int(client.resources is not None))
            self.assertIsNone(client._native_backend)
            client.close()
            with self.assertRaises(sl.ShardLoomClosedError):
                sl.read("absent.vtx", client=client)

    def test_new_declarations_and_actions_recheck_the_current_client_ceiling(self):
        client = sl.ShardLoomClient(binary="unresolved", memory_bytes=16 << 20, max_parallelism=1)
        self.addCleanup(client.close)
        frame = sl.read_parquet("absent.parquet", client=client)
        client._resource_limits = sl.ExecutionResourceLimits(8 << 20, 1)
        for operation in (lambda: frame.limit(1), lambda: frame.with_engine("batch"),
                          lambda: sl.read_parquet("absent.parquet", client=client), frame.collect):
            with self.subTest(operation=operation), self.assertRaisesRegex(
                sl.ShardLoomResourceConfigurationError, "memory_bytes ceiling",
            ):
                operation()
        override = sl.read_parquet("absent.parquet", client=client, memory_bytes=6 << 20)
        self.assertEqual(override.resources.memory_bytes, 6 << 20)
        self.assertEqual(override.resources.max_parallelism, 1)
        self.assertEqual(override.resources.limits, client.resource_limits)
        self.assertEqual(frame.resources.memory_bytes, 16 << 20)
        self.assertIsNone(client._native_backend)

    def test_extensions_check_only_the_new_operations_and_keep_the_prior_ceiling(self):
        from dataclasses import replace
        from unittest.mock import patch
        from shardloom import query

        base = self.workflow("frame", "left")
        constrained = base._append(query.WorkflowOperation(
            "filter", ("id > 0",), resource_limits=self.right_limits,
        ))
        original = constrained.operations
        parent_plan = constrained._native_plan
        calls = []
        merge = query.merge_resource_limits

        def record_limits(*limits):
            calls.append(len(limits))
            return merge(*limits)

        with patch.object(query, "merge_resource_limits", record_limits):
            extended = constrained
            for _ in range(64):
                extended = extended.filter(sl.col("id") > 0)
        # A growing operations tuple must not make the resource walk quadratic.
        self.assertLessEqual(sum(calls), 64 * 6)
        self.assertEqual(len(extended.operations), len(original) + 64)
        self.assertIs(constrained.operations, original)
        self.assertIsNot(extended._native_plan, parent_plan)
        self.assertIs(extended.source, base.source)
        self.assertEqual(extended.resource_limits, self.combined_limits)
        self.assertEqual(base.resource_limits, self.left_limits)
        self.assertEqual(self.calls, [])

        first = query.WorkflowOperation("select", ("id",))
        denied = query.WorkflowOperation("limit", ("1",),
                                         resource_limits=sl.ExecutionResourceLimits(1, 1))
        for create in (
            lambda: extended._append(first, denied),
            lambda: replace(base, operations=(first, denied)),
            lambda: query.LazyFrame(base.source, base.client, (denied,), resources=base.resources),
        ):
            with self.assertRaisesRegex(ValueError, "memory_bytes ceiling"):
                create()
        self.assertEqual(self.calls, [])

    def test_a_mutable_operation_collection_cannot_change_an_admitted_frame(self):
        from shardloom import query

        base = self.workflow("frame", "left")
        operations = list(base.operations)
        declared = query.LazyFrame(base.source, base.client, operations, resources=base.resources)
        operations.append(query.WorkflowOperation("limit", ("1",),
                                                  resource_limits=sl.ExecutionResourceLimits(1, 1)))
        self.assertEqual(declared.operations, base.operations)
        self.assertEqual(declared.limit(1).operations, base.limit(1).operations)
        self.assertEqual(self.calls, [])

    def test_expression_metadata_uses_the_same_values_for_bindings_and_ceilings(self):
        from shardloom.query import _expression_inputs

        left = self.workflow("frame", "left")
        right = self.workflow("frame", "right")
        scalar = sl.scalar_subquery(right.limit(1))
        source_free = sl.scalar_subquery(self.workflow("sql", "left", source_free=True))

        class NamedExpressions(dict):
            calls = 0

            def values(self):
                self.calls += 1
                if self.calls > 1:
                    raise AssertionError("a second walk could observe different values")
                return super().values()

        named = NamedExpressions(total=[scalar, (source_free, scalar)])
        sources, limits = _expression_inputs((named, left))
        self.assertEqual(named.calls, 1)
        self.assertEqual(sources, (*scalar.source_bindings, *scalar.source_bindings, *left._declared_sources()))
        self.assertEqual(limits, self.combined_limits)
        self.assertEqual(self.calls, [])

    def test_expression_sequences_use_the_objects_rendered_in_the_statement(self):
        from collections import UserList

        left = self.workflow("frame", "left")
        right = sl.scalar_subquery(self.workflow("frame", "right").limit(1))
        for build in (
            lambda: left.select(UserList([right])),
            lambda: left.group_by(UserList([right])).count(),
            lambda: left.sort(UserList([right])),
            lambda: left.aggregate(UserList([sl.count_distinct(right)])),
            lambda: left.window(UserList([sl.row_number(order_by=right)])),
            lambda: left.window(sl.functions.rank().over(sl.Window.order_by(UserList([right])))),
            lambda: left.grouping_sets(iter([right]), []).count(),
            lambda: left.rollup(iter([right])).count(),
            lambda: left.cube(iter([right])).count(),
        ):
            with self.subTest(source=build.__code__.co_firstlineno):
                query = build()
                self.assertEqual(query._declared_sources(), (*left._declared_sources(), *right.source_bindings))
                self.assert_policy(query)

        class Once(list):
            visits = 0

            def __iter__(self):
                self.visits += 1
                if self.visits > 1:
                    raise AssertionError("do not reread a mutable list after rendering")
                return super().__iter__()

        for build in (left.select, left.sort, left.group_by, sl.Window.order_by):
            with self.subTest(method=build.__name__):
                columns = Once([right])
                declaration = build(columns)
                self.assertEqual(columns.visits, 1)
                self.assertIsNotNone(declaration.resource_limits)

    def test_window_partition_and_order_keep_sources_and_source_free_limits(self):
        left = self.workflow("frame", "left")
        scalar = sl.scalar_subquery(left.limit(1))
        tighter = sl.scalar_subquery(self.workflow("sql", "right", source_free=True))
        spec = sl.Window.partition_by(scalar).order_by(tighter)
        self.assertEqual(spec.source_bindings, scalar.source_bindings)
        self.assertEqual(spec.resource_limits, self.combined_limits)
        self.assert_policy(left.window(sl.functions.rank().over(spec).alias("position")))

    def test_window_replacement_keeps_only_live_inputs_in_sql_order(self):
        from copy import copy
        import pickle

        left = sl.scalar_subquery(self.workflow("frame", "left").limit(1))
        right = sl.scalar_subquery(self.workflow("frame", "right").limit(1))
        restricted = sl.scalar_subquery(self.workflow("sql", "right", source_free=True))
        spec = sl.Window.order_by(right).partition_by(left).rows_between(-1, 0).exclude("ties")
        self.assertEqual(spec.source_bindings, left.source_bindings + right.source_bindings)
        self.assertEqual(spec.resource_limits, self.combined_limits)
        # A file declaration owns a process-local plan lock. Only the
        # source-free window is portable across processes.
        portable = sl.Window.partition_by(restricted).order_by("id")
        restored = pickle.loads(pickle.dumps(portable))
        self.assertEqual(restored.resource_limits, self.right_limits)
        self.assertIsNone(restored.partition_by("id").resource_limits)
        for original in (spec, copy(spec)):
            ordered = original.partition_by("id")
            self.assertEqual(ordered.source_bindings, right.source_bindings)
            self.assertEqual(ordered.resource_limits, self.right_limits)
            self.assertIn("EXCLUDE TIES", ordered.sql)
            repeated = original.order_by(left)
            self.assertEqual(repeated.source_bindings, left.source_bindings * 2)
            self.assertEqual(repeated.resource_limits, self.left_limits)
            free = repeated.order_by(restricted)
            self.assertEqual(free.source_bindings, left.source_bindings)
            self.assertEqual(free.resource_limits, self.combined_limits)
            self.assertEqual(free.order_by("id").resource_limits, self.left_limits)
            cleared = ordered.order_by("id")
            self.assertEqual(cleared.source_bindings, ())
            self.assertIsNone(cleared.resource_limits)
        self.assertEqual(spec.resource_limits, self.combined_limits)
        self.assertEqual(self.calls, [])

    def test_explicit_window_bindings_and_limits_remain_inherited(self):
        left = sl.scalar_subquery(self.workflow("frame", "left").limit(1))
        explicit = sl.WindowSpec(source_bindings=left.source_bindings, resource_limits=self.left_limits)
        right = sl.scalar_subquery(self.workflow("frame", "right").limit(1))
        both = explicit.partition_by(right).order_by("id")
        self.assertEqual(both.source_bindings, left.source_bindings + right.source_bindings)
        self.assertEqual(both.resource_limits, self.combined_limits)
        edited = both.partition_by("id")
        self.assertEqual(edited.source_bindings, left.source_bindings)
        self.assertEqual(edited.resource_limits, self.left_limits)

    def test_source_free_subquery_still_carries_its_execution_ceiling(self):
        left = self.workflow("sql", "left", source_free=True)
        right = self.workflow("sql", "right", source_free=True)
        self.assert_policy(left.union_all(right))
        self.assert_policy(left.with_column("nested", -sl.scalar_subquery(right)))
        self.assert_policy(left.filter(sl.col("id") == sl.scalar_subquery(right)))

    def test_aggregates_windows_and_nested_branches_preserve_expression_limits(self):
        right = self.workflow("sql", "right", source_free=True)
        scalar = sl.scalar_subquery(right)
        distinct = sl.count_distinct(scalar)
        for kind in ("frame", "sql"):
            with self.subTest(kind=kind):
                left = self.workflow(kind, "left")
                self.assert_policy(left.agg(unique_ids=distinct))
                self.assert_policy(left.group_by("id").agg(unique_ids=distinct))
                self.assert_policy(left.window(sl.row_number(order_by=scalar)))
                self.assert_policy(left.sort(scalar))
                self.assert_policy(left.group_by(scalar).agg(rows="count(*)"))
                branch = sl.case_when(sl.col("id") > 0, scalar, -scalar)
                self.assert_policy(left.with_columns({"other": branch}))
                filtered = left.filter(sl.col("id") == branch)
                self.assert_policy(filtered.dropna(subset="id") if kind == "frame" else filtered)
        grouped = self.workflow("sql", "left").group_by("id").agg(rows="count(*)")
        self.assert_policy(grouped.having(sl.col("rows") >= scalar))

    def test_ceiling_intersection_is_order_independent_and_transitive(self):
        left = self.workflow("frame", "left")
        right = self.workflow("sql", "right")
        self.assert_policy(right.union_all(left))
        third = sl.sql("SELECT 1 AS id", client=self.client,
                       memory_bytes=32 << 20, max_parallelism=1,
                       resource_limits=sl.ExecutionResourceLimits(48 << 20, 1))
        combined = left.union_all(right).intersect(third)
        self.assertEqual(combined.resource_limits, sl.ExecutionResourceLimits(48 << 20, 1))
        self.assertEqual(combined.resources.memory_bytes, 32 << 20)
        for request in ({"memory_bytes": (48 << 20) + 1}, {"max_parallelism": 2}):
            with self.subTest(request=request), self.assertRaises(sl.ShardLoomResourceConfigurationError):
                combined.collect(**request)
        self.assertEqual(self.calls, [])


if __name__ == "__main__":
    unittest.main()
