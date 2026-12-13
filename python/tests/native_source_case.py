# SPDX-License-Identifier: Apache-2.0
"""Shared native fixture setup. Fail if a query launches a subprocess."""

import os
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_expression_binding import _load_native
else:
    from test_native_expression_binding import _load_native

_REQUIRE_NATIVE = os.environ.get("SHARDLOOM_REQUIRE_NATIVE_PYTHON") == "1"


class NativeSourceCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.native = _load_native()
        try:
            import pyarrow as pa
            import pyarrow.compute as pc
            import pyarrow.ipc as ipc
            import pyarrow.parquet as pq
        except ImportError as error:
            if _REQUIRE_NATIVE:
                raise AssertionError("required PyArrow fixture dependency is absent") from error
            raise unittest.SkipTest("optional PyArrow dependency is absent") from error
        cls.pa = pa
        cls.pc = pc
        cls.ipc = ipc
        cls.pq = pq

    def setUp(self) -> None:
        self._no_proc_run = patch(
            "shardloom.client.subprocess.run", side_effect=AssertionError("unexpected CLI subprocess run")
        )
        self._no_proc_popen = patch(
            "shardloom.client.subprocess.Popen", side_effect=AssertionError("unexpected CLI subprocess popen")
        )
        self._no_proc_run.start()
        self._no_proc_popen.start()
        self.addCleanup(self._no_proc_popen.stop)
        self.addCleanup(self._no_proc_run.stop)
