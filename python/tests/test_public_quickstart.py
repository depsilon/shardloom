"""Exercise the exact maintained guide program against a clean installed package.

Opt in with SHARDLOOM_TEST_INSTALLED_QUICKSTART=1 from that package's Python.
The ordinary unit suite checks the snippet structure without starting an engine.
"""

from __future__ import annotations

import ast
import contextlib
import io
import os
from pathlib import Path
import re
import runpy
import unittest

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "examples/paid-orders/quickstart.py"
REPEAT_BUYERS = SOURCE.with_name("repeat-buyers.py")
BUYERS = ({"customer": "Ada", "purchases": 2},)
EXPECTED = ({"order_id": 1, "status": "paid"}, {"order_id": 3, "status": "paid"})


def snippets() -> dict[str, str]:
    return {
        name: code.strip()
        for name, code in re.findall(
            r"^# snippet: (\w+)\n([\s\S]*?)(?=^# snippet: |\Z)",
            SOURCE.read_text(encoding="utf-8"), re.MULTILINE,
        )
        if name != "end"
    }


class PublicQuickstartStructureTests(unittest.TestCase):
    def test_readme_composition_matches_the_runnable_example(self) -> None:
        example = REPEAT_BUYERS.read_text(encoding="utf-8")
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        program = example[example.index("from pathlib import Path"):].strip()
        self.assertEqual(readme.count(f"```python\n{program}\n```"), 1)
        self.assertIn(repr(BUYERS), readme)
        ast.parse(example)

    def test_all_published_snippets_are_executable_python(self) -> None:
        regions = snippets()
        self.assertEqual(set(regions), {"setup", "dataframe", "sql", "write", "cleanup"})
        for name, code in regions.items():
            with self.subTest(region=name):
                ast.parse(code)


@unittest.skipUnless(os.environ.get("SHARDLOOM_TEST_INSTALLED_QUICKSTART") == "1",
                     "requires an explicitly selected clean installed package")
class InstalledPublicQuickstartTests(unittest.TestCase):
    def _exercise(self, transport: str | None) -> None:
        import shardloom as sl

        self.assertFalse(Path(sl.__file__).resolve().is_relative_to(ROOT / "python/src"))
        if expected_version := os.environ.get("SHARDLOOM_TEST_PACKAGE_VERSION"):
            self.assertEqual(sl.__version__, expected_version)
        regions = snippets()
        namespace: dict[str, object] = {}
        setup = regions["setup"]
        self.assertEqual(setup.count("ctx = sl.context()"), 1)
        if transport is not None:
            setup = setup.replace("sl.context()", f'sl.context(transport="{transport}")')
        try:
            exec(compile(setup, str(SOURCE), "exec"), namespace)
            self.assertEqual(namespace["ctx"].transport, transport or "native")
            with contextlib.redirect_stdout(io.StringIO()) as output:
                for name in ("dataframe", "sql", "write"):
                    exec(compile(regions[name], str(SOURCE), "exec"), namespace)
            self.assertEqual(output.getvalue().splitlines(), [repr(EXPECTED)] * 3)
            for name in ("result", "sql_result", "reopened"):
                result = namespace[name]
                self.assertIsInstance(result, sl.Result)
                self.assertEqual(result.to_rows(), EXPECTED)
                self.assertEqual(result.result_columns, ("order_id", "status"))
                self.assertFalse(result.fallback_attempted)
                self.assertFalse(result.external_engine_invoked)
            self.assertEqual(namespace["result"].schema, namespace["sql_result"].schema)
            self.assertFalse(namespace["written"].fallback_attempted)
            self.assertFalse(namespace["written"].external_engine_invoked)
        finally:
            if "ctx" in namespace:
                namespace["ctx"].close()
            if "workspace" in namespace:
                namespace["workspace"].cleanup()
        # Complete native data remains usable after client close and source cleanup.
        self.assertTrue(namespace["ctx"].closed)
        self.assertEqual(namespace["result"].to_rows(), EXPECTED)

    def test_repeat_buyers_from_sql_through_vortex(self) -> None:
        with contextlib.redirect_stdout(io.StringIO()) as output:
            values = runpy.run_path(str(REPEAT_BUYERS))
        self.assertEqual(output.getvalue().splitlines(), [repr(BUYERS)])
        self.assertTrue(values["ctx"].closed)
        self.assertFalse(values["path"].exists())
        self.assertEqual(values["receipt"].output_commit_status, "committed")
        self.assertEqual(values["reopened"].to_rows(), BUYERS)
        for result in (values["receipt"], values["reopened"]):
            self.assertFalse(result.fallback_attempted)
            self.assertFalse(result.external_engine_invoked)

    def test_installed_default(self) -> None:
        self._exercise(None)

    def test_explicit_native(self) -> None:
        self._exercise("native")

    def test_explicit_process(self) -> None:
        self._exercise("subprocess")


if __name__ == "__main__":
    unittest.main()
