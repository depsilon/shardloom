"""Caller allocation is explicit, exact, immutable and independent of ambient state."""

from dataclasses import replace
import os
import unittest
from unittest.mock import patch

from shardloom.execution_resources import (
    BYTES_PER_GIB, MAX_MEMORY_BYTES, ExecutionResourceLimits, ExecutionResources,
    ShardLoomResourceConfigurationError, resolve_resources, local_declaration, local_resources,
    merge_resource_limits,
)


class ExecutionResourcesTests(unittest.TestCase):
    def test_missing_fields_have_a_stable_configuration_diagnostic(self):
        for kwargs, missing in [({}, "memory_gb (or memory_bytes) and max_parallelism"),
                                ({"memory_gb": 16}, "max_parallelism"),
                                ({"max_parallelism": 8}, "memory_gb (or memory_bytes)")]:
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ShardLoomResourceConfigurationError) as caught:
                    resolve_resources(**kwargs)
                self.assertIn(missing, str(caught.exception))
                self.assertEqual(caught.exception.diagnostics[0].code, "SL_CONFIGURATION_ERROR")
                self.assertFalse(caught.exception.fallback.attempted)

    def test_exact_bytes_and_binary_gib_do_not_round_platform_allocations(self):
        resources = resolve_resources(memory_bytes=1_500_000_001, max_parallelism=3, origin="platform")
        self.assertEqual(resources.memory_bytes, 1_500_000_001)
        self.assertIsNone(resources.whole_gib)
        whole = ExecutionResources.from_gib(16, 8, origin="context")
        self.assertEqual(whole.memory_bytes, 17_179_869_184)
        self.assertEqual(whole.whole_gib, 16)
        self.assertEqual(whole.memory_origin, "context")
        self.assertEqual(whole.parallelism_origin, "context")

    def test_invalid_supplied_values_never_use_valid_inheritance(self):
        inherited = ExecutionResources.from_gib(16, 8, origin="context")
        for field in ("memory_gb", "memory_bytes", "max_parallelism"):
            for value in (0, -1, True, False, 1.0, "8", [], MAX_MEMORY_BYTES + 1):
                with self.subTest(field=field, value=value):
                    with self.assertRaises(ShardLoomResourceConfigurationError):
                        resolve_resources(inherited=inherited, **{field: value})
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=inherited, memory_gb=MAX_MEMORY_BYTES // BYTES_PER_GIB + 1)
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=inherited, memory_gb=1, memory_bytes=BYTES_PER_GIB)

    def test_overrides_preserve_each_origin_and_never_mutate_context_allocation(self):
        inherited = ExecutionResources.from_gib(16, 8, origin="context")
        changed = resolve_resources(inherited=inherited, max_parallelism=4)
        self.assertEqual(changed.memory_bytes, inherited.memory_bytes)
        self.assertEqual(changed.memory_origin, "context")
        self.assertEqual(changed.parallelism_origin, "execution_call")
        self.assertEqual(changed.max_parallelism, 4)
        self.assertEqual(inherited.max_parallelism, 8)
        self.assertEqual(resolve_resources(inherited=changed, origin="session"), changed)

    def test_unchanged_allocation_is_reused_only_after_validation(self):
        limits = ExecutionResourceLimits(800, 8)
        base = ExecutionResources(400, 2, "context", "session", limits)
        self.assertIs(resolve_resources(inherited=base), base)
        self.assertIs(local_declaration(inherited=base, resources=base, limits=limits), base)
        self.assertIs(merge_resource_limits(limits, limits), limits)
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=base, origin="missing")
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=base, resources=base, max_parallelism=False)
        override = resolve_resources(inherited=base, resources=base, max_parallelism=2)
        self.assertEqual(override.parallelism_origin, "execution_call")
        self.assertEqual(override.memory_origin, "context")
        self.assertIsNot(override, base)
        tight = ExecutionResourceLimits(600, 4)
        changed = resolve_resources(inherited=base, resources=base, limits=tight)
        self.assertEqual(changed.limits, tight)
        self.assertEqual(base.limits, limits)
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=changed, resources=ExecutionResources(700, 2))
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=base, resources=base, limits=ExecutionResourceLimits(399, 2))

    def test_pending_local_reuse_cannot_complete_or_override_a_managed_request(self):
        limits = ExecutionResourceLimits(1024, 8)
        pending = local_declaration(memory_bytes=512, limits=limits)
        self.assertIs(local_declaration(resources=pending), pending)
        self.assertIs(local_resources(inherited=pending, limits=limits), pending)
        self.assertIsNone(pending.max_parallelism)
        with self.assertRaisesRegex(ShardLoomResourceConfigurationError, "max_parallelism"):
            resolve_resources(inherited=pending)
        with self.assertRaisesRegex(ShardLoomResourceConfigurationError, "max_parallelism"):
            local_resources(inherited=pending, origin="platform")
        changed = local_resources(inherited=pending, origin="context")
        self.assertEqual(changed.memory_origin, "execution_call")
        self.assertEqual(changed.parallelism_origin, "context")
        self.assertIsNone(changed.max_parallelism)
        complete = local_resources(resources=pending, inherited=ExecutionResources(768, 4))
        self.assertIsInstance(complete, ExecutionResources)
        self.assertEqual((complete.memory_bytes, complete.max_parallelism), (512, 4))
        with self.assertRaisesRegex(ShardLoomResourceConfigurationError, "memory_bytes ceiling"):
            local_resources(resources=pending, limits=ExecutionResourceLimits(511))
        object.__setattr__(pending, "memory_bytes", False)
        with self.assertRaises(ShardLoomResourceConfigurationError):
            local_declaration(inherited=pending)

    def test_untrusted_allocations_cannot_bypass_validation_by_reuse(self):
        class ExternalAllocation(ExecutionResources):
            pass

        external = ExternalAllocation(400, 2)
        self.assertIs(type(resolve_resources(inherited=external)), ExecutionResources)
        damaged = ExecutionResources(400, 2)
        object.__setattr__(damaged, "max_parallelism", False)
        for args in (dict(inherited=damaged), dict(resources=damaged)):
            with self.subTest(args=args), self.assertRaises(ShardLoomResourceConfigurationError):
                resolve_resources(**args)
        limits = ExecutionResourceLimits(500, 3)
        inherited = ExecutionResources(400, 2, limits=limits)
        object.__setattr__(limits, "memory_bytes", float("inf"))
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=inherited, limits=limits)

    def test_invalid_ceiling_cannot_be_hidden_by_a_tighter_valid_value(self):
        for name, invalid in (("memory_bytes", float("inf")), ("max_parallelism", True)):
            limits = ExecutionResourceLimits(500, 4)
            grant = ExecutionResources(400, 1, limits=limits)
            object.__setattr__(limits, name, invalid)
            tighter = ExecutionResourceLimits(450, 1)
            for check in (
                lambda: merge_resource_limits(limits),
                lambda: merge_resource_limits(tighter, limits),
                lambda: merge_resource_limits(limits, tighter),
                lambda: local_declaration(limits=limits),
                lambda: local_resources(inherited=grant, limits=tighter),
                lambda: resolve_resources(inherited=grant, memory_bytes=400),
            ):
                with self.subTest(name=name, check=check), self.assertRaisesRegex(
                    ShardLoomResourceConfigurationError, name + " ceiling",
                ):
                    check()

    def test_inherited_ceilings_cannot_be_removed_or_raised(self):
        inherited = ExecutionResources.from_gib(1, 2, origin="platform",
            limits=ExecutionResourceLimits(2 * BYTES_PER_GIB, 4))
        for limits in (None, ExecutionResourceLimits(), ExecutionResourceLimits(9 * BYTES_PER_GIB, 12)):
            for supplied in ({"memory_gb": 3}, {"max_parallelism": 5}):
                with self.subTest(limits=limits, supplied=supplied):
                    with self.assertRaises(ShardLoomResourceConfigurationError):
                        resolve_resources(inherited=inherited, limits=limits, **supplied)
        exact = resolve_resources(inherited=inherited, memory_gb=2, max_parallelism=4)
        self.assertEqual(exact.limits, inherited.limits)
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(inherited=exact, limits=ExecutionResourceLimits(BYTES_PER_GIB, None))

    def test_environment_is_only_read_by_explicit_loading_and_never_repaired(self):
        with patch.dict(os.environ, {"SHARDLOOM_MEMORY_GB": "invalid", "SHARDLOOM_MAX_PARALLELISM": "eight"}):
            explicit = resolve_resources(memory_gb=1, max_parallelism=1)
            self.assertEqual(explicit.memory_bytes, BYTES_PER_GIB)
            with self.assertRaises(ShardLoomResourceConfigurationError):
                ExecutionResources.from_env()
        loaded = ExecutionResources.from_env({"SHARDLOOM_MEMORY_BYTES": "1500000001", "SHARDLOOM_MAX_PARALLELISM": "3"})
        self.assertEqual(loaded.memory_bytes, 1_500_000_001)
        self.assertEqual((loaded.memory_origin, loaded.parallelism_origin), ("environment", "environment"))
        for env in ({}, {"SHARDLOOM_MEMORY_GB": "1"}, {"SHARDLOOM_MAX_PARALLELISM": "2"},
                    {"SHARDLOOM_MEMORY_GB": "1", "SHARDLOOM_MEMORY_BYTES": str(BYTES_PER_GIB), "SHARDLOOM_MAX_PARALLELISM": "2"}):
            with self.assertRaises(ShardLoomResourceConfigurationError):
                ExecutionResources.from_env(env)
        for invalid in ("0", "-1", "1.5", "eight", "", " 2", "+2", "２", "9" * 5000):
            with self.subTest(invalid=invalid[:12]):
                with self.assertRaises(ShardLoomResourceConfigurationError):
                    ExecutionResources.from_env({"SHARDLOOM_MEMORY_GB": "1", "SHARDLOOM_MAX_PARALLELISM": invalid})

    def test_replacing_a_pending_request_cannot_skip_validation(self):
        pending = local_declaration(memory_bytes=64, limits=ExecutionResourceLimits(128, 2))
        for changes in (dict(memory_bytes=0), dict(memory_bytes=129), dict(max_parallelism=True),
                        dict(max_parallelism=3), dict(limits=object()), dict(memory_origin="automatic"),
                        dict(parallelism_origin="environment"), dict(memory_origin="platform")):
            with self.subTest(changes=changes):
                with self.assertRaises(ShardLoomResourceConfigurationError):
                    replace(pending, **changes)

    def test_ceiling_only_configuration_is_inert_and_partial_settings_are_inherited(self):
        limits = ExecutionResourceLimits(1024, 2)
        self.assertIsNone(local_declaration(limits=limits))
        for invalid in ({}, 1, "1024", False):
            with self.assertRaises(ShardLoomResourceConfigurationError):
                local_declaration(limits=invalid)
        for supplied in ({"memory_bytes": 512}, {"max_parallelism": 1}):
            partial = local_declaration(origin="session", limits=limits, **supplied)
            self.assertEqual(partial.memory_bytes, supplied.get("memory_bytes"))
            self.assertEqual(partial.max_parallelism, supplied.get("max_parallelism"))
            self.assertEqual(partial.limits, limits)
            complete = local_resources(inherited=partial, **(
                {"max_parallelism": 1} if partial.memory_bytes is not None else {"memory_bytes": 512}
            ))
            self.assertEqual((complete.memory_bytes, complete.max_parallelism), (512, 1))
            self.assertEqual(complete.limits, limits)
            self.assertEqual(complete.memory_origin, "session" if partial.memory_bytes else "execution_call")
            self.assertEqual(complete.parallelism_origin, "session" if partial.max_parallelism else "execution_call")
            with self.assertRaises(ShardLoomResourceConfigurationError):
                resolve_resources(inherited=partial)
            for origin in ("platform", "environment"):
                with self.assertRaises(ShardLoomResourceConfigurationError):
                    local_declaration(origin=origin, **supplied)
        self.assertEqual(merge_resource_limits(limits, ExecutionResourceLimits(2048, 1)),
                         ExecutionResourceLimits(1024, 1))
        with self.assertRaises(ShardLoomResourceConfigurationError):
            resolve_resources(memory_bytes=1025, max_parallelism=1, limits=limits)


if __name__ == "__main__":
    unittest.main()
