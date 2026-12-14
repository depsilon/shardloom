# SPDX-License-Identifier: Apache-2.0
"""Exercise the real dry-run producer, exact CI selection and both download roots."""
from __future__ import annotations

import io
import json
import re
import shutil
import sys
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

import ci_release_package as package
import merge_release_evidence_artifacts as merger
import release_provenance_dry_run as producer
from check_ci_gate_matrix import workflow_job_section
from check_package_channel_readiness import validate_github_prerelease_asset_bundle


class ReleasePackageTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.source = self.root / "producer"
        self.revision = "7" * 40
        self.stage = package.DRY_RUN / "python-package-stage"
        self.cli = self.stage / "src/shardloom/bin/linux-x86_64/shardloom"
        self.wheel = Path("python/dist/shardloom-1-py3-none-any.whl")
        self.installed = self.stage / "dist" / self.wheel.name
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as wheel:
            wheel.writestr(self.cli.relative_to(self.stage / "src").as_posix(), b"bundled CLI")
        files = {
            "Cargo.toml": b'[workspace.package]\nversion = "1"\n',
            "Cargo.lock": b"version = 4\n",
            "python/pyproject.toml": b'[project]\nname = "shardloom"\n',
            ".github/workflows/pypi-publish-draft.yml": b"on: workflow_dispatch\n",
            self.cli: b"bundled CLI", self.wheel: archive.getvalue(), self.installed: archive.getvalue(),
            "python/dist/shardloom-1.tar.gz": b"sdist",
            package.TRANSCRIPT: json.dumps({
                "proof_status": "passed", "clean_venv_install_status": "passed",
                "local_wheel": self.installed.as_posix(), "local_cli_binary": self.cli.as_posix(),
            }).encode(),
        }
        for name, data in files.items():
            path = self.source / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)

        def archive(name, command, cwd):
            self.assertEqual(command[:3], ["git", "archive", "--format=tar.gz"])
            Path(command[4]).write_bytes(b"test source archive")
            return {"name": name, "returncode": 0}

        argv = ["release_provenance_dry_run.py", "--repo-root", str(self.source),
                "--skip-build", "--packaged-cli", str(self.cli)]
        with (patch.object(sys, "argv", argv), patch.object(producer, "run_step", archive),
              patch.object(producer, "git_value", return_value=self.revision), patch("builtins.print")):
            self.assertEqual(producer.main(), 0)
        self.digest = package.package_digest(self.source, self.revision)

    def compact(self) -> Path:
        """Select the actual workflow upload globs, then apply the production merger."""
        workflow = (package.ROOT / ".github/workflows/ci.yml").read_text()
        block = workflow_job_section(workflow, "python-package")
        paths = re.search(r"name: release-local-smoke-evidence\s+path: \|\n((?:            .+\n)+)", block)
        self.assertIsNotNone(paths)
        root = self.root / "consumer"
        download = root / "target/downloads"
        proof = download / "release-local-smoke-evidence"
        for pattern in paths[1].split():
            for path in self.source.glob(pattern):
                self.assertTrue(path.is_file())
                target = proof / path.relative_to(self.source)
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(path, target)
        self.assertEqual(list((proof / package.ASSETS).iterdir()), [proof / package.RECEIPT])
        self.assertEqual(merger.merge_artifact(root, proof)["status"], "passed")
        self.assertFalse((root / self.installed).exists())
        return root

    def test_user_surface_receives_only_the_installation_transcript(self) -> None:
        workflow = (package.ROOT / ".github/workflows/ci.yml").read_text()
        publisher = workflow_job_section(workflow, "python-package")
        consumer = workflow_job_section(workflow, "release-user-surface")
        self.assertIn("name: release-smoke-transcript\n          path: " + package.TRANSCRIPT.as_posix(), publisher)
        self.assertIn("name: release-smoke-transcript", consumer)
        self.assertIn("--artifact target/downloads/release-smoke-transcript", consumer)
        self.assertNotIn("release-local-smoke-evidence", consumer)
        root = self.root / "user"
        download = root / "target/downloads/release-smoke-transcript"
        download.mkdir(parents=True)
        shutil.copy2(self.source / package.TRANSCRIPT, download)
        self.assertEqual(merger.merge_artifact(root, download)["status"], "passed")
        self.assertEqual((root / package.TRANSCRIPT).read_bytes(), (self.source / package.TRANSCRIPT).read_bytes())
        self.assertFalse((root / package.PROOF).exists())

    def test_audit_and_package_are_independent_until_governance(self) -> None:
        workflow = (package.ROOT / ".github/workflows/ci.yml").read_text()
        audit = workflow_job_section(workflow, "dependency-security")
        self.assertNotIn("release_provenance_dry_run.py", workflow)
        self.assertNotIn("cargo build", audit)
        self.assertNotIn("python-package", audit)
        self.assertEqual(workflow.count("python scripts/release_dry_run_proof.py"), 1)
        self.assertEqual(workflow.count("python scripts/check_release_security_gate.py"), 1)
        for job, command in (("release-package-governance", "check_release_security_gate.py"),
                             ("release-readiness", "final_release_rehearsal.py")):
            with self.subTest(job=job):
                section = workflow_job_section(workflow, job)
                self.assertIn("PACKAGE_SHA256: ${{ needs.python-package.outputs.package_sha256 }}", section)
                restore = 'python scripts/ci_release_package.py --restore "$PACKAGE_SHA256"'
                self.assertEqual(section.count(restore), 1)
                for artifact in ("dependency-security-evidence", "release-local-smoke-evidence"):
                    self.assertLess(section.index("--artifact target/downloads/" + artifact), section.index(restore))
                self.assertLess(section.index(restore), section.index(command))

    def test_transfers_one_copy_and_restores_exact_tested_assets(self) -> None:
        root = self.compact()
        self.assertEqual(package.package_digest(root, self.revision, expected=self.digest), self.digest)
        for asset in (self.source / package.ASSETS).iterdir():
            self.assertEqual((root / package.ASSETS / asset.name).read_bytes(), asset.read_bytes())
        proof = json.loads((root / package.REPORT).read_bytes())
        _, blockers = validate_github_prerelease_asset_bundle(root, proof)
        self.assertEqual(blockers, [])
        with self.assertRaisesRegex(ValueError, "staged package contents"):
            package.package_digest(root, self.revision, expected=self.digest)

    def test_producer_rejects_a_different_installed_wheel_and_staged_source(self) -> None:
        for path in (self.installed, package.ASSETS / producer.source_archive_name(self.revision)):
            with self.subTest(path=path):
                data = (self.source / path).read_bytes()
                (self.source / path).write_bytes(b"!" * len(data))
                with self.assertRaisesRegex(ValueError, "SHA-256"):
                    package.package_digest(self.source, self.revision)
                (self.source / path).write_bytes(data)

    def test_wheel_requires_the_exact_cli_once_under_its_platform(self) -> None:
        member = self.cli.relative_to(self.stage / "src").as_posix()
        other = "shardloom/bin/foreign/shardloom"
        relocated = "shardloom-1.data/purelib/" + member
        wheel = self.source / self.wheel
        refs = json.loads((self.source / package.RECEIPT).read_bytes())["staged_asset_refs"]
        cli = next(row for row in refs if row["kind"] == "release_binary")
        for files in ({member: b"foreign CLI"}, {other: b"bundled CLI"},
                      {member: b"bundled CLI", relocated: b"bundled CLI"}, {}):
            with self.subTest(files=files), zipfile.ZipFile(wheel, "w") as archive:
                for name, data in files.items():
                    archive.writestr(name, data)
            with self.assertRaisesRegex(ValueError, "bundled CLI"):
                package.verify_wheel_cli(wheel, member, cli)
        with zipfile.ZipFile(wheel, "w") as archive:
            archive.writestr(relocated, b"bundled CLI")
        package.verify_wheel_cli(wheel, member, cli)

    def test_receipt_and_content_failures_precede_any_copy(self) -> None:
        root = self.compact()
        for path in (package.RECEIPT, package.TRANSCRIPT, package.REPORT,
                     package.PROOF / "manifest.json", package.PROOF / "workflow-policy-snapshot.json",
                     self.cli, self.wheel, package.PROOF / "checksums.sha256"):
            with self.subTest(path=path):
                data = (root / path).read_bytes()
                (root / path).write_bytes(b"!" * len(data))
                with self.assertRaises(ValueError):
                    package.package_digest(root, self.revision, expected=self.digest)
                (root / path).write_bytes(data)
        for revision, digest in (("0" * 40, self.digest), (self.revision, ""), (self.revision, "a" * 64)):
            with self.subTest(revision=revision, digest=digest), self.assertRaises(ValueError):
                package.package_digest(root, revision, expected=digest)
        self.assertEqual(list((root / package.ASSETS).iterdir()), [root / package.RECEIPT])

    def test_misplaced_sources_unexpected_files_and_redirection_fail_closed(self) -> None:
        root = self.compact()
        unexpected = root / self.wheel.parent / "shardloom-2.whl"
        unexpected.write_bytes(b"extra")
        with self.assertRaisesRegex(ValueError, "expected one packaged"):
            package.package_digest(root, self.revision, expected=self.digest)
        unexpected.unlink()
        real = root / self.wheel
        other = real.with_name("foreign.whl")
        real.rename(other)
        with self.assertRaises(ValueError):
            package.package_digest(root, self.revision, expected=self.digest)
        try:
            real.symlink_to(other)
        except OSError:
            self.skipTest("symlinks unavailable")
        with self.assertRaisesRegex(ValueError, "unexpected package source"):
            package.package_digest(root, self.revision, expected=self.digest)
        self.assertEqual(list((root / package.ASSETS).iterdir()), [root / package.RECEIPT])
