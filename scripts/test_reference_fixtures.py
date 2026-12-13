"""Keep the independent decimal and window oracles in sync with the Rust fixtures."""

from __future__ import annotations

import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class ReferenceFixtures(unittest.TestCase):
    def test_decimal_output_reference(self) -> None:
        fixture = ROOT / "shardloom-core/src/decimal_output_reference.tsv"
        with tempfile.TemporaryDirectory() as directory:
            generated = Path(directory) / fixture.name
            subprocess.run(
                [sys.executable, "-B", "scripts/generate_decimal_output_reference.py",
                 "--output", str(generated)],
                check=True,
                cwd=ROOT,
            )
            self.assertTrue(
                generated.read_text(encoding="utf-8") == fixture.read_text(encoding="utf-8"),
                f"{fixture.name} differs from the exact decimal reference",
            )

    def test_window_float_reference(self) -> None:
        subprocess.run(
            [sys.executable, "-B", "scripts/generate_native_window_float_reference.py", "--check"],
            check=True,
            cwd=ROOT,
        )


if __name__ == "__main__":
    unittest.main()
