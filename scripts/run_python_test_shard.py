#!/usr/bin/env python
# SPDX-License-Identifier: Apache-2.0
"""Run a CI Python unittest shard or the isolated script test suites."""

from __future__ import annotations

import argparse
from fnmatch import fnmatchcase
from glob import escape
import json
import subprocess
import sys
import time
import unittest
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
SCHEMA_VERSION = "shardloom.python_test_shard_evidence.v2"
DEFAULT_OUTPUT_DIR = ROOT / "target" / "python-test-shards"
SHARDS: dict[str, tuple[str, ...]] = {
    "release_scripts": ("test_release_scripts",),
    "front_door_benchmark_publication": ("test_front_door_benchmark_publication",),
}
SHARD_ORDER = ("core", "front_door_benchmark_publication", "release_scripts")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--script-tests", action="store_true", help="Discover and run script tests.")
    action.add_argument(
        "--shard",
        choices=SHARD_ORDER,
        help="Shard id to run.",
    )
    parser.add_argument("--repo-root", type=Path, default=ROOT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    return parser.parse_args()


# These tests run in jobs that supply their platform, site or workflow inputs.
# Everything else in scripts/test_*.py belongs to the Python tests job.
DEDICATED_PATTERNS = (
    "test_ci_*.py",
    "test_*native_python*.py",
    "test_python_license_bundle.py",
    "test_website_links.py",
)


def script_test_files(repo_root: Path) -> list[str]:
    return [
        path.name for path in sorted((repo_root / "scripts").glob("test_*.py"))
        if path.is_file() and not any(fnmatchcase(path.name, pattern) for pattern in DEDICATED_PATTERNS)
    ]


def run_script_tests(repo_root: Path) -> int:
    files = script_test_files(repo_root)
    if not files:
        raise SystemExit("No script test files were discovered")
    # A packet suite can retain a large expanded archive in class fixtures.
    # Keep the existing process boundary and release it before the next suite.
    failed = []
    for name in files:
        print(f"::group::{name}", flush=True)
        result = subprocess.run(
            [sys.executable, "-B", "-m", "unittest", "discover", "-s", "scripts", "-p", escape(name), "-v"],
            cwd=repo_root,
            check=False,
        )
        print("::endgroup::", flush=True)
        if result.returncode:
            failed.append(name)
    if failed:
        print(f"Failed script suites {', '.join(failed)}", file=sys.stderr)
        return 1
    print(f"Passed all {len(files)} script suites")
    return 0


def discover_test_modules(repo_root: Path) -> list[str]:
    test_root = repo_root / "python" / "tests"
    return [path.stem for path in sorted(test_root.glob("test*.py"))]


def module_stems_for_shard(shard: str, repo_root: Path = ROOT) -> list[str]:
    if shard == "core":
        slow_module_stems = {stem for stems in SHARDS.values() for stem in stems}
        return [
            stem
            for stem in discover_test_modules(repo_root)
            if stem not in slow_module_stems
        ]
    return list(SHARDS[shard])


def module_names_for_shard(shard: str, repo_root: Path = ROOT) -> list[str]:
    return [f"python.tests.{stem}" for stem in module_stems_for_shard(shard, repo_root)]


def ensure_import_paths(repo_root: Path) -> None:
    for path in (repo_root / "python" / "src", repo_root):
        path_text = str(path)
        if path_text not in sys.path:
            sys.path.insert(0, path_text)


class ShardResult(unittest.TextTestResult):
    # A class fixture can skip many methods with one event. Subtest skips
    # can also produce several events during one method.
    passed_count = 0

    def addSuccess(self, test: unittest.TestCase) -> None:
        self.passed_count += 1
        super().addSuccess(test)


def run_unittest_modules(modules: list[str]) -> tuple[ShardResult, float, int]:
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromNames(modules)
    test_count = suite.countTestCases()
    started = time.perf_counter()
    result = unittest.TextTestRunner(verbosity=1, resultclass=ShardResult).run(suite)
    elapsed = time.perf_counter() - started
    return result, elapsed, test_count


def write_evidence(
    *,
    output_path: Path,
    shard: str,
    modules: list[str],
    test_count: int,
    elapsed_seconds: float,
    result: ShardResult,
) -> dict[str, Any]:
    payload = {
        "schema_version": SCHEMA_VERSION,
        "status": "passed" if result.wasSuccessful() else "failed",
        "shard_id": shard,
        "module_count": len(modules),
        "test_count": test_count,
        "started_count": result.testsRun,
        "not_started_count": test_count - result.testsRun,
        "passed_count": result.passed_count,
        "expected_failure_count": len(result.expectedFailures),
        "unexpected_success_count": len(result.unexpectedSuccesses),
        "modules": modules,
        "command": f"python scripts/run_python_test_shard.py --shard {shard}",
        "elapsed_seconds": round(elapsed_seconds, 3),
        "failure_count": len(result.failures),
        "error_count": len(result.errors),
        "skipped_count": len(result.skipped),
        "fallback_attempted": False,
        "external_engine_invoked": False,
    }
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return payload


def main() -> int:
    args = parse_args()
    repo_root = args.repo_root.resolve()
    if args.script_tests:
        return run_script_tests(repo_root)
    ensure_import_paths(repo_root)
    modules = module_names_for_shard(args.shard, repo_root)
    result, elapsed_seconds, test_count = run_unittest_modules(modules)
    output_dir = args.output_dir if args.output_dir.is_absolute() else repo_root / args.output_dir
    payload = write_evidence(
        output_path=output_dir / f"{args.shard}.json",
        shard=args.shard,
        modules=modules,
        test_count=test_count,
        elapsed_seconds=elapsed_seconds,
        result=result,
    )
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
