# SPDX-License-Identifier: Apache-2.0
"""A retained result, a refused query and a retry share the same native owner."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class NativeRetainedPressureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()

    def setUp(self):
        self.session = self.native.Session(self.native.ExecutionResources(64 << 20, 2))
        self.addCleanup(self.session.close)

    def test_prepared_collection_peaks_are_independent_of_session_order(self):
        root = Path(__file__).resolve().parents[2]
        original = sys.path[:]
        try:
            sys.path[:0] = [str(root / "benchmarks/traditional_analytics"), str(root / "scripts")]
            from query_surface.reservation_evidence import reservation_controls

            controls = reservation_controls(self.native)
        finally:
            sys.path[:] = original
        self.assertEqual(sum(map(len, controls.values())), 6)
        for runs in controls.values():
            for proof in runs:
                self.assertGreater(proof["retained_start_bytes"], 0)
                self.assertGreater(proof["output_retained_bytes"], 0)
                self.assertGreaterEqual(proof["incremental_peak_above_start_bytes"],
                                        proof["output_retained_bytes"])
                self.assertIsNone(proof["untracked_bytes"])

    def retain_previous_result(self):
        values = self.session.from_range("h", 50, 1, 196_609)
        holder = self.session.sql(
            "SELECT h * 2 AS h FROM 'memory://hold'", sources=[("memory://hold", values)]
        )
        result = holder.collect()
        holder.release_prepared()
        return result

    def check_retry(self, query, expected, *, join=False):
        session = self.session
        sources = [("memory://data", session.from_range("id", 0, 1, 16_385))]
        if join:
            sources.append(("memory://keys", session.from_range("x", 0, 2, 8_193)))
        source_bytes = session.snapshot()["reserved_bytes"]
        retained = self.retain_previous_result()
        plan = session.sql(query, sources=sources)
        before = session.snapshot()
        self.assertGreater(before["reserved_bytes"], source_bytes)
        # Allow binding and preparation alongside the old output, but leave
        # too little room for the scan or the operator's working state.
        grant = before["reserved_bytes"] + (448 << 10)
        resources = self.native.ExecutionResources(grant, 2)
        plan.prepare(resources=resources)
        prepared = session.snapshot()
        with self.assertRaises(RuntimeError) as denied:
            plan.collect(resources=resources)
        after = session.snapshot()
        self.assertEqual(after["completed_executions"], before["completed_executions"])
        self.assertEqual(after["reserved_bytes"], prepared["reserved_bytes"])
        self.assertLessEqual(after["allocation_peak_reserved_bytes"], grant)
        fields = denied.exception.resource_fields
        self.assertEqual(fields["execution_resource_admission_status"], "admitted")
        self.assertEqual(fields["execution_resource_admitted_memory_bytes"], str(grant))
        self.assertEqual(fields["execution_resource_observed_native_reserved_bytes"],
                         str(after["reserved_bytes"]))
        self.assertEqual(fields["execution_resource_observed_native_denied_reservations"],
                         str(after["denied_reservations"]))
        plan.release_prepared()
        self.assertEqual(session.snapshot()["reserved_bytes"], before["reserved_bytes"])

        rows, info = retained.row_export()
        self.assertTrue(info["complete"])
        self.assertEqual(len(rows), 196_609)
        self.assertTrue(all(row == {"h": 2 * (50 + i)} for i, row in enumerate(rows)))
        del rows, retained
        self.assertEqual(session.snapshot()["reserved_bytes"], source_bytes)

        retry = plan.collect(resources=resources)
        self.assertEqual(retry.report["fallback_attempted"], "false")
        self.assertEqual(retry.report["external_engine_invoked"], "false")
        done = session.snapshot()
        self.assertEqual(done["completed_executions"], before["completed_executions"] + 1)
        self.assertLessEqual(done["allocation_peak_reserved_bytes"], grant)
        rows, info = retry.row_export()
        self.assertTrue(info["complete"])
        for actual, wanted in zip(rows, expected, strict=True):
            self.assertEqual(actual, wanted)
        plan.release_prepared()
        del retry, plan, sources
        self.assertEqual(session.snapshot()["reserved_bytes"], 0)
        diagnostic = denied.exception.diagnostic
        self.assertFalse(diagnostic["fallback"]["allowed"])
        self.assertFalse(diagnostic["fallback"]["attempted"])
        self.assertEqual(diagnostic["code"], "SL_RESOURCE_BUDGET_EXCEEDED")
        self.assertEqual(diagnostic["category"], "resource_budget")

    def test_group_state_growth_with_retained_result(self):
        self.check_retry(
            "SELECT id, SUM(id) AS total, COUNT(*) AS n FROM 'memory://data' "
            "GROUP BY id ORDER BY id",
            ({"id": i, "total": float(i), "n": 1} for i in range(16_385)),
        )

    def test_join_with_retained_result(self):
        self.check_retry(
            "SELECT d.id AS id, t.x AS x FROM 'memory://data' AS d "
            "INNER JOIN 'memory://keys' AS t ON d.id = t.x ORDER BY d.id",
            ({"id": i, "x": i} for i in range(0, 16_385, 2)),
            join=True,
        )

    def test_partitioned_window_with_retained_result(self):
        self.check_retry(
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY id % 7 ORDER BY id DESC) AS pos "
            "FROM 'memory://data' ORDER BY id",
            ({"id": i, "pos": (16_384 - i) // 7 + 1} for i in range(16_385)),
        )
