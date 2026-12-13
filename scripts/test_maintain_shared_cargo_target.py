"""Unit tests for shared Cargo target resolution, config wiring, and superseded-hash pruning."""

import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

from maintain_shared_cargo_target import (
    _workspace_tests,
    ensure_worktree_cargo_config,
    fcntl,
    prune_superseded_artifacts,
    resolve_cargo_target_dir,
)


class SharedCargoTargetTests(unittest.TestCase):
    def test_ensure_worktree_cargo_config_preserves_existing_sections_and_flags_conflicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            wt = Path(tmp) / "worktree"
            wt.mkdir()
            shared = Path(tmp) / "shared-target"
            other_shared = Path(tmp) / "other-target"
            cfg = ensure_worktree_cargo_config(wt, shared)
            self.assertTrue(cfg.is_file())
            text = cfg.read_text(encoding="utf-8")
            self.assertIn(f'target-dir = "{shared.resolve()}"', text)
            self.assertIn("incremental = false", text)
            self.assertEqual(ensure_worktree_cargo_config(wt, shared), cfg)

            # Existing custom sections and flags under [build] must survive intact.
            cfg.write_text(
                '[build]\n'
                'rustflags = ["-C", "target-cpu=native"]\n'
                'jobs = 8\n\n'
                '[net]\n'
                'offline = true\n\n'
                '[target.x86_64-unknown-linux-gnu]\n'
                'linker = "clang"\n',
                encoding="utf-8",
            )
            ensure_worktree_cargo_config(wt, shared)
            updated = cfg.read_text(encoding="utf-8")
            self.assertIn('rustflags = ["-C", "target-cpu=native"]', updated)
            self.assertIn("jobs = 8", updated)
            self.assertIn("[net]\noffline = true", updated)
            self.assertIn('[target.x86_64-unknown-linux-gnu]\nlinker = "clang"', updated)
            self.assertIn(f'target-dir = "{shared.resolve()}"', updated)
            self.assertIn("incremental = false", updated)

            # Conflicting target-dir is refused unless force=True (including non-ASCII paths).
            non_ascii_shared = Path(tmp) / "東京-target"
            with self.assertRaisesRegex(ValueError, "already sets"):
                ensure_worktree_cargo_config(wt, other_shared)
            ensure_worktree_cargo_config(wt, non_ascii_shared, force=True)
            # Re-running with identical non-ASCII target-dir succeeds idempotently.
            ensure_worktree_cargo_config(wt, non_ascii_shared)
            self.assertIn(
                f'target-dir = "{non_ascii_shared.resolve()}"',
                cfg.read_text(encoding="utf-8"),
            )

            # Malformed TOML fails loudly rather than silently overwriting configuration.
            cfg.write_text("[build\nbroken = [1, 2", encoding="utf-8")
            with self.assertRaises(ValueError):
                ensure_worktree_cargo_config(wt, shared, force=True)

    def test_resolve_honors_env_override(self):
        with tempfile.TemporaryDirectory() as tmp:
            old = os.environ.get("CARGO_TARGET_DIR")
            try:
                os.environ["CARGO_TARGET_DIR"] = tmp
                self.assertEqual(
                    resolve_cargo_target_dir(Path(__file__).resolve().parents[1]),
                    Path(tmp).resolve(),
                )
            finally:
                if old is None:
                    os.environ.pop("CARGO_TARGET_DIR", None)
                else:
                    os.environ["CARGO_TARGET_DIR"] = old

    def test_prune_superseded_artifacts_keeps_newest_hashes_and_unhashed_objects(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "cargo-target"
            deps = target / "debug" / "deps"
            fp = target / "debug" / ".fingerprint"
            inc = target / "debug" / "incremental" / "stale_unit"
            deps.mkdir(parents=True)
            fp.mkdir(parents=True)
            inc.mkdir(parents=True)
            (inc / "query.bin").write_bytes(b"incremental-cache")
            (deps / "chunk.rcgu.o").write_bytes(b"obj")

            hashes = [
                ("0000000000000001", 100.0),
                ("0000000000000002", 200.0),
                ("0000000000000003", 300.0),
            ]
            for h, ts in hashes:
                exe = deps / f"shardloom-{h}"
                dfile = deps / f"shardloom-{h}.d"
                fpdir = fp / f"shardloom-{h}"
                fpdir.mkdir()
                (fpdir / "bin").write_text("ok", encoding="utf-8")
                exe.write_bytes(b"binary-payload")
                dfile.write_text("dep", encoding="utf-8")
                os.utime(exe, (ts, ts))
                os.utime(dfile, (ts, ts))

            for h, ts in hashes:
                rlib = deps / f"libserde-{h}.rlib"
                rlib.write_bytes(b"rlib")
                os.utime(rlib, (ts, ts))

            report = prune_superseded_artifacts(
                target,
                keep_workspace_hashes=1,
                keep_dep_hashes=2,
                check_open_handles=False,
            )
            self.assertEqual(report["profiles_scanned"], ["debug"])
            self.assertFalse((inc / "query.bin").exists())
            # Unhashed intermediate objects are not deleted aggressively.
            self.assertTrue((deps / "chunk.rcgu.o").exists())
            self.assertFalse((deps / "shardloom-0000000000000001").exists())
            self.assertFalse((fp / "shardloom-0000000000000001").exists())
            self.assertFalse((deps / "shardloom-0000000000000002").exists())
            self.assertTrue((deps / "shardloom-0000000000000003").exists())
            self.assertTrue((fp / "shardloom-0000000000000003").exists())
            self.assertFalse((deps / "libserde-0000000000000001.rlib").exists())
            self.assertTrue((deps / "libserde-0000000000000002.rlib").exists())
            self.assertTrue((deps / "libserde-0000000000000003.rlib").exists())

    def test_prune_never_traverses_symlinks_into_external_directories(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            outside = root / "outside"
            outside.mkdir()
            secret = outside / "important.txt"
            secret.write_text("do-not-delete", encoding="utf-8")

            target = root / "cargo-target"
            deps = target / "debug" / "deps"
            fp = target / "debug" / ".fingerprint"
            inc = target / "debug" / "incremental"
            deps.mkdir(parents=True)
            fp.mkdir(parents=True)
            inc.mkdir(parents=True)

            # Directory symlinks placed under incremental and superseded .fingerprint.
            (inc / "linked-inc").symlink_to(outside, target_is_directory=True)
            (fp / "shardloom-0000000000000001").symlink_to(outside, target_is_directory=True)
            for h, ts in [("0000000000000001", 100.0), ("0000000000000002", 200.0)]:
                exe = deps / f"shardloom-{h}"
                exe.write_bytes(b"bin")
                os.utime(exe, (ts, ts))

            report = prune_superseded_artifacts(
                target,
                keep_workspace_hashes=1,
                keep_dep_hashes=1,
                check_open_handles=False,
            )
            self.assertEqual(secret.read_text(encoding="utf-8"), "do-not-delete")
            self.assertTrue((inc / "linked-inc").is_symlink())
            self.assertTrue((fp / "shardloom-0000000000000001").is_symlink())
            self.assertGreaterEqual(len(report["skipped_symlinks"]), 2)

            symlink_target = root / "target-link"
            symlink_target.symlink_to(target, target_is_directory=True)
            with self.assertRaisesRegex(ValueError, "must not be a symlink"):
                prune_superseded_artifacts(symlink_target, check_open_handles=False)

    @staticmethod
    def build_test(target, number, *, package="shardloom-cli", name="public_workflow_route",
                   features="[]", kind="integration-test", profile=1, timestamp=None, executable=True):
        suffix = f"{number:016x}"
        debug = target / "debug"
        deps = debug / "deps"
        deps.mkdir(parents=True, exist_ok=True)
        fingerprint = debug / ".fingerprint" / f"{package}-{suffix}"
        fingerprint.mkdir(parents=True)
        marker = fingerprint / f"test-{kind}-{name}"
        marker.write_text(f"{number:016x}")
        (fingerprint / ("dep-" + marker.name)).write_bytes(b"dependencies")
        (fingerprint / "invoked.timestamp").write_bytes(b"started")
        manifest = marker.with_name(marker.name + ".json")
        manifest.write_text(json.dumps(dict(rustc=17, target=8, profile=profile, path=5, features=features,
                                            rustflags=[], config=19, compile_kind=0)))
        path = deps / f"{name}-{suffix}"
        if executable:
            path.write_bytes(b"test executable")
            path.chmod(0o755)
            stamp = timestamp if timestamp is not None else number * 100
            os.utime(path, (stamp, stamp))
        else:
            (deps / f"lib{name}-{suffix}.rmeta").write_bytes(b"check only")
        (deps / f"{name}-{suffix}.d").write_bytes(b"dep-info")
        return path, fingerprint

    def test_prune_matches_executable_features_and_removes_the_matching_package_fingerprint(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            old, old_fp = self.build_test(target, 1)
            obj = old.with_name(old.name + ".public_workflow_route.abc-cgu.00.rcgu.o")
            obj.write_bytes(b"object")
            current, current_fp = self.build_test(target, 2)
            feature, feature_fp = self.build_test(target, 3, features='["vortex-write"]')
            profile, profile_fp = self.build_test(target, 4, profile=90)
            check, check_fp = self.build_test(target, 5, executable=False)
            # Neither modern dependency files nor check metadata replace a runnable test.
            os.utime(old.with_suffix(".d"), (999, 999))
            prune_superseded_artifacts(target, keep_workspace_hashes=1, check_open_handles=False)
            for path in (old, old.with_suffix(".d"), obj, old_fp):
                self.assertFalse(path.exists(), path)
            for path in (current, current_fp, feature, feature_fp, profile, profile_fp, check_fp,
                         check.with_suffix(".d"), check.with_name("lib" + check.name + ".rmeta")):
                self.assertTrue(path.exists(), path)

    def test_test_only_mode_protects_unrelated_artifacts_and_ambiguous_or_incomplete_builds(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp)
            old, _ = self.build_test(target, 1)
            current, _ = self.build_test(target, 2)
            tied, _ = self.build_test(target, 3, timestamp=200)
            other, _ = self.build_test(target, 4, package="other", name="other_suite")
            self.build_test(target, 5, package="other", name="other_suite")
            invalid, fp = self.build_test(target, 6)
            next(fp.glob("*.json")).write_text("not valid JSON")
            incomplete, fp = self.build_test(target, 7)
            next(fp.glob("*.json")).unlink()
            incremental = target / "debug" / "incremental" / "current" / "cache"
            incremental.parent.mkdir(parents=True)
            incremental.write_bytes(b"active")
            library = current.parent / "libserde-0000000000000001.rlib"
            library.write_bytes(b"rlib")
            release = target / "release" / "deps" / old.name
            release.parent.mkdir(parents=True)
            release.write_bytes(b"reference")
            unrelated = (current, tied, other, invalid, incomplete, incremental, library, release)
            before = {path: path.read_bytes() for path in unrelated}
            args = dict(keep_workspace_hashes=1, check_open_handles=False,
                        debug_tests={("shardloom-cli", "integration-test", "public_workflow_route")})
            report = prune_superseded_artifacts(target, **args)
            self.assertEqual(report["profiles_scanned"], ["debug"])
            self.assertFalse(old.exists())
            self.assertEqual({path: path.read_bytes() for path in unrelated}, before)
            self.assertEqual(prune_superseded_artifacts(target, **args)["removed_files"], 0)

    def test_open_or_unverifiable_files_preserve_the_test_and_its_companions(self):
        for handles in ("busy", "error", "no tool"):
            with self.subTest(handles=handles), tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp).resolve()
                old, fp = self.build_test(target, 1)
                self.build_test(target, 2)
                response = subprocess.CompletedProcess([], 0, stdout=f"p931\nn{old}\n", stderr="")
                if handles == "error":
                    response = subprocess.CompletedProcess([], 1, stdout="", stderr="incomplete enumeration")
                kwargs = {"side_effect": FileNotFoundError} if handles == "no tool" else {"return_value": response}
                with mock.patch("maintain_shared_cargo_target.subprocess.run", **kwargs):
                    report = prune_superseded_artifacts(target, keep_workspace_hashes=1)
                self.assertEqual(report["removed_files"], 0)
                for path in (old, old.with_suffix(".d"), fp):
                    self.assertTrue(path.exists(), path)

    @unittest.skipIf(fcntl is None, "requires POSIX file locks")
    def test_inventory_requires_own_profile_lock_and_ignores_other_profiles(self):
        for case in ("missing", "foreign", "active", "incomplete", "idle"):
            with self.subTest(case=case), tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp).resolve()
                old, _ = self.build_test(target, 1)
                current, _ = self.build_test(target, 2)
                lock = target / "debug" / ".cargo-lock"
                pid = os.getpid()
                inventory = f"p{pid + 1}\nn{target}/debug-other/deps/reference\n"
                if case == "foreign":
                    inventory += f"n{lock}\n"
                elif case != "missing":
                    inventory += f"p{pid}\nn{lock}\n"
                if case == "active":
                    inventory += f"p{pid + 1}\nn{old}\n"
                result = subprocess.CompletedProcess([], int(case == "incomplete"), stdout=inventory, stderr="")
                with mock.patch("maintain_shared_cargo_target.subprocess.run", return_value=result):
                    report = prune_superseded_artifacts(target, keep_workspace_hashes=1)
                self.assertEqual(report["skipped_busy"], case != "idle")
                self.assertEqual(old.exists(), case != "idle")
                self.assertTrue(current.exists())

    def test_interrupted_build_or_unrecognized_companion_never_proves_supersession(self):
        for issue in ("unfinished", "damaged", "dep-info", "metadata", "extra", "linked", "ambiguous"):
            with self.subTest(issue=issue), tempfile.TemporaryDirectory() as tmp:
                target = Path(tmp)
                old, old_fp = self.build_test(target, 1)
                newest, newest_fp = self.build_test(target, 2)
                if issue == "unfinished":
                    next(newest_fp.glob("*.json")).with_suffix("").write_bytes(b"")
                elif issue == "damaged":
                    next(newest_fp.glob("*.json")).with_suffix("").write_bytes(b"broken")
                elif issue == "dep-info":
                    newest.with_suffix(".d").unlink()
                elif issue == "metadata":
                    next(newest_fp.glob("dep-test-*")).unlink()
                elif issue == "extra":
                    old.with_suffix(".notes").write_text("user data")
                elif issue == "linked":
                    os.link(old, target / "retained-binary")
                else:
                    (old_fp.parent / "other-0000000000000001").mkdir()
                report = prune_superseded_artifacts(
                    target, keep_workspace_hashes=1, check_open_handles=False,
                    debug_tests={("shardloom-cli", "integration-test", "public_workflow_route")},
                )
                self.assertEqual(report["removed_files"], 0)
                self.assertTrue(all(p.exists() for p in (old, old_fp, newest, newest_fp)))

    def test_workspace_tests_require_the_selected_cargo_target_and_workspace_membership(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            metadata = {
                "target_directory": str(root),
                "workspace_members": ["workspace"],
                "packages": [
                    {
                        "id": identifier,
                        "name": identifier,
                        "targets": [
                            {"name": name, "kind": [kind], "test": enabled}
                            for name, kind, enabled in (
                                ("native-demo", "test", True), ("cli", "bin", True),
                                ("library", "rlib", True), ("not-built", "test", False),
                                ("helper", "example", True),
                            )
                        ],
                    }
                    for identifier in ("workspace", "external")
                ],
            }
            with mock.patch("maintain_shared_cargo_target.subprocess.check_output",
                            return_value=json.dumps(metadata)) as cargo:
                self.assertEqual(
                    _workspace_tests(root, root),
                    {("workspace", "integration-test", "native_demo"),
                     ("workspace", "bin", "cli"), ("workspace", "lib", "library")},
                )
                self.assertIn("--offline", cargo.call_args.args[0])
                self.assertIn("--locked", cargo.call_args.args[0])
                with self.assertRaisesRegex(ValueError, "disagree"):
                    _workspace_tests(root, root / "different")

    def test_retention_must_preserve_at_least_one_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            for limit in (0, -1):
                for option in ("keep_workspace_hashes", "keep_dep_hashes"):
                    with self.assertRaises(ValueError):
                        prune_superseded_artifacts(Path(tmp), check_open_handles=False, **{option: limit})

    @unittest.skipIf(fcntl is None, 'requires POSIX file locks')
    def test_prune_skips_profile_when_cargo_lock_is_held(self):
        with tempfile.TemporaryDirectory() as tmp:
            target = Path(tmp) / "cargo-target"
            deps = target / "debug" / "deps"
            deps.mkdir(parents=True)
            old_exe = deps / "shardloom-0000000000000001"
            new_exe = deps / "shardloom-0000000000000002"
            old_exe.write_bytes(b"old")
            new_exe.write_bytes(b"new")
            os.utime(old_exe, (100.0, 100.0))
            os.utime(new_exe, (200.0, 200.0))
            lock_file = target / "debug" / ".cargo-lock"
            with lock_file.open("a+b") as lock_fd:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                try:
                    report = prune_superseded_artifacts(
                        target,
                        keep_workspace_hashes=1,
                        keep_dep_hashes=1,
                        check_open_handles=False,
                    )
                finally:
                    fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
            self.assertEqual(report["skipped_locked_profiles"], ["debug"])
            self.assertEqual(report["profiles_scanned"], [])
            self.assertTrue(old_exe.exists())


if __name__ == "__main__":
    unittest.main()
