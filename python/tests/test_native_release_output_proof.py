# SPDX-License-Identifier: Apache-2.0
"""Release proofs must validate committed values and the native execution result."""
import contextlib
import io
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import release_dry_run_proof as proof
from release_dry_run_proof import generated_range_runtime_script, generated_user_rows_runtime_script


class NativeReleaseOutputProofTests(unittest.TestCase):
    def run_proof(self, factory, rows, **report_changes):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "quoted ' native output.jsonl"
            report = SimpleNamespace(
                envelope=SimpleNamespace(status="success", human_text="native success"),
                output_commit_status="committed", fallback_attempted=False,
                external_engine_invoked=False, native_io_certificate_status="certified",
                claim_gate_status="not_claim_grade",
            )
            for key, value in report_changes.items():
                setattr(report, key, value)

            def write_output(path, **options):
                self.assertFalse(options.get("allow_overwrite", False))
                self.assertEqual(Path(path), target)
                target.write_text("".join(json.dumps(row) + "\n" for row in rows))
                return report

            frame = SimpleNamespace(write=write_output)
            context = SimpleNamespace(from_rows=Mock(return_value=frame), range=Mock(return_value=frame))
            output = io.StringIO()
            with patch("shardloom.context", return_value=contextlib.nullcontext(context)) as create_context, contextlib.redirect_stdout(output):
                exec(compile(factory(target), "<output-proof>", "exec", optimize=2), {})
            create_context.assert_called_once_with(
                memory_gb=4, max_parallelism=2, transport="subprocess",
            )
            return output.getvalue()

    def test_user_rows_and_range_validate_complete_committed_files(self):
        user_rows = [{"id": 1, "label": "alpha"}, {"id": 2, "label": "beta"}]
        for factory, rows in (
            (generated_user_rows_runtime_script, user_rows),
            (generated_range_runtime_script, [{"id": value} for value in range(8)]),
        ):
            with self.subTest(factory=factory.__name__):
                self.assertIn(f"native_result_rows_validated={len(rows)}", self.run_proof(factory, rows))

    def test_generated_outputs_are_fresh_for_each_run_and_clean_up_after_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old = root / "generated-user-rows.jsonl"
            old.write_bytes(b"prior evidence")
            destinations = []

            def build(path):
                self.assertFalse(path.exists())
                path.write_bytes(b"test output")
                destinations.append(path)
                return "pass"

            with (
                patch.object(proof, "generated_user_rows_runtime_script", build),
                patch.object(proof, "generated_range_runtime_script", build),
                patch.object(proof, "run_step", return_value={"returncode": 1}),
            ):
                for _ in range(2):
                    steps = proof.generated_output_steps(root, root, Path(sys.executable), {})
                    self.assertEqual([step["returncode"] for step in steps], [1, 1])
                    self.assertEqual(list(root.iterdir()), [old])
            self.assertEqual(old.read_bytes(), b"prior evidence")
            self.assertEqual(len(set(destinations)), 4)

    def test_resolved_shared_target_wins_over_an_unrelated_checkout_binary(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            local = root / "target" / "debug" / proof.bundled_cli_executable_name()
            local.parent.mkdir(parents=True)
            local.write_bytes(b"stale")
            shared = root / "cache"
            with patch.dict(os.environ, {"CARGO_TARGET_DIR": str(shared)}):
                self.assertEqual(proof.shardloom_binary(root), shared / "debug" / local.name)
            self.assertEqual(local.read_bytes(), b"stale")

    def test_client_smoke_checks_the_installed_owner_even_with_optimized_python(self):
        with tempfile.TemporaryDirectory() as directory:
            package = Path(directory) / "site" / "shardloom"
            binary = package / "bin" / "platform" / "shardloom"
            binary.parent.mkdir(parents=True)
            binary.touch()
            client = Mock()
            client.binary_command.return_value = [str(binary)]
            client.smoke_check.return_value = SimpleNamespace(fallback_attempted=False)
            client.capabilities.return_value = SimpleNamespace(command="capabilities")
            outside = Path(directory) / "other" / "shardloom" / "bin" / "shardloom"
            for include_capabilities in (False, True):
                code = compile(proof.bundled_client_smoke(capabilities=include_capabilities),
                               "<bundled-client-proof>", "exec", optimize=2)
                with (
                    patch("shardloom.__file__", str(package / "__init__.py")),
                    patch("shardloom.ShardLoomClient", return_value=client),
                    contextlib.redirect_stdout(io.StringIO()),
                ):
                    client.binary_command.return_value = [str(binary)]
                    exec(code, {})
                    client.binary_command.return_value = [str(outside)]
                    with self.assertRaises(AssertionError):
                        exec(code, {})
            client.capabilities.assert_called_once()

    def test_success_without_correct_values_or_safe_commit_fails(self):
        expected = [{"id": value} for value in range(8)]
        for rows, changes in (
            (expected[:-1], {}),
            ([{"id": 999}, *expected[1:]], {}),
            (expected, {"fallback_attempted": True}),
            (expected, {"external_engine_invoked": True}),
            (expected, {"output_commit_status": "not_committed"}),
            (expected, {"native_io_certificate_status": "unverified"}),
            (expected, {"envelope": SimpleNamespace(status="unsupported", human_text="denied")}),
        ):
            with self.subTest(changes=changes, rows=rows), self.assertRaises(AssertionError):
                self.run_proof(generated_range_runtime_script, rows, **changes)


if __name__ == "__main__":
    unittest.main()
