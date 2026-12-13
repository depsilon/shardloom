"""Resolve shared Cargo target locations and safely prune superseded build hashes.

Without shared location configuration, separate git worktrees create isolated
100+ GiB `target/` directories, and repeated Cargo builds accumulate older
`<crate>-<16hex>*` binaries alongside the newest one. This utility keeps builds
reusing one non-synced local target directory and prunes superseded hashes
only when explicitly invoked and no active Cargo build lock holds the target.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import subprocess
import sys

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]

try:
    import tomllib
except ImportError:  # pragma: no cover - Python 3.10 fallback
    tomllib = None  # type: ignore[assignment]

DEFAULT_SHARED_TARGET = Path.home() / ".cache" / "shardloom" / "cargo-target"
_HASHED_ARTIFACT_RE = re.compile(r"^(?:lib)?(.+?)-([0-9a-f]{16})(?:\.|$)")
_WORKSPACE_PREFIX_RE = re.compile(
    r"^(?:shardloom|sql_|cg\d+|local_|public_|v1_|native_|weighted_|exact_|"
    r"typed_|delta_|sqlite_|session_|version_|vortex_prepare|adaptive_|agent_|"
    r"api_|backpressure_|benchmark_|capability_|ci_|claim_|commit_|compute_|"
    r"correctness_|cpu_|dynamic_|effect_|encoded_|sizing_|stateful_|streaming_|"
    r"table_|universal_|workflow_|workload_|non_unix_|_native\b)"
)
_TOML_TABLE_RE = re.compile(r"^\s*\[([^\[\]]+)\]\s*(?:#.*)?$")
_TOML_KV_RE = re.compile(r"^\s*([A-Za-z0-9_-]+)\s*=\s*(.+?)\s*$")


def resolve_cargo_target_dir(repo_root: Path, cargo: str = "cargo") -> Path:
    """Resolve Cargo's active target_directory via `cargo metadata` or CARGO_TARGET_DIR."""
    env_target = os.environ.get("CARGO_TARGET_DIR")
    if env_target:
        candidate = Path(env_target)
        return (candidate if candidate.is_absolute() else repo_root / candidate).resolve()
    for extra in (["--offline"], []):
        try:
            raw = subprocess.check_output(
                [cargo, "metadata", *extra, "--no-deps", "--format-version", "1"],
                cwd=repo_root,
                stderr=subprocess.DEVNULL,
                text=True,
                encoding="utf-8",
            )
            data = json.loads(raw)
            target_dir = data.get("target_directory")
            if target_dir:
                return Path(target_dir).resolve()
        except (OSError, subprocess.CalledProcessError, json.JSONDecodeError):
            continue
    return (repo_root / "target").resolve()


def _strip_inline_comment(raw: str) -> str:
    quote: str | None = None
    escaped = False
    for idx, ch in enumerate(raw):
        if escaped:
            escaped = False
            continue
        if quote == '"':
            if ch == "\\":
                escaped = True
            elif ch == '"':
                quote = None
            continue
        if quote == "'":
            if ch == "'":
                quote = None
            continue
        if ch in {'"', "'"}:
            quote = ch
        elif ch == "#":
            return raw[:idx].rstrip()
    return raw.rstrip()


def _parse_toml_string_literal(raw: str) -> str:
    value = _strip_inline_comment(raw).strip()
    if tomllib is not None and (
        (len(value) >= 2 and value[0] == '"' and value[-1] == '"')
        or (len(value) >= 2 and value[0] == "'" and value[-1] == "'")
    ):
        return str(tomllib.loads(f"v = {value}")["v"])
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        return str(json.loads(value))
    if len(value) >= 2 and value[0] == "'" and value[-1] == "'":
        return value[1:-1]
    raise ValueError(f"expected TOML string literal, found: {raw!r}")


def _toml_basic_string(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _validate_toml_text(text: str) -> None:
    if tomllib is not None:
        tomllib.loads(text)
        return
    bracket_depth = 0
    for lineno, raw_line in enumerate(text.splitlines(), start=1):
        stripped = _strip_inline_comment(raw_line).strip()
        if not stripped:
            continue
        if bracket_depth == 0:
            if stripped.startswith("["):
                if not _TOML_TABLE_RE.match(raw_line):
                    raise ValueError(f"invalid TOML table header at line {lineno}: {raw_line!r}")
                continue
            if "=" not in stripped:
                raise ValueError(f"invalid TOML entry at line {lineno}: {raw_line!r}")
        for ch in stripped:
            if ch == "[":
                bracket_depth += 1
            elif ch == "]":
                bracket_depth -= 1
                if bracket_depth < 0:
                    raise ValueError(f"unmatched `]` in TOML at line {lineno}")
    if bracket_depth != 0:
        raise ValueError("unclosed `[` in TOML configuration")


def _update_build_table_toml(
    existing_text: str,
    desired_target: str,
    *,
    force: bool,
) -> tuple[str, bool]:
    _validate_toml_text(existing_text)
    lines = existing_text.splitlines(keepends=True)
    build_start: int | None = None
    build_end = len(lines)
    bracket_depth = 0
    for idx, raw_line in enumerate(lines):
        stripped = _strip_inline_comment(raw_line).strip()
        if bracket_depth == 0:
            table_match = _TOML_TABLE_RE.match(raw_line)
            if table_match:
                section_name = table_match.group(1).strip()
                if section_name == "build":
                    if build_start is not None:
                        raise ValueError("duplicate [build] section in .cargo/config.toml")
                    build_start = idx
                elif build_start is not None:
                    build_end = idx
                    break
        for ch in stripped:
            if ch == "[":
                bracket_depth += 1
            elif ch == "]":
                bracket_depth = max(0, bracket_depth - 1)

    desired_line = f"target-dir = {_toml_basic_string(desired_target)}\n"
    incremental_line = "incremental = false\n"

    if build_start is None:
        prefix = existing_text
        if prefix and not prefix.endswith("\n"):
            prefix += "\n"
        if prefix and not prefix.endswith("\n\n"):
            prefix += "\n"
        updated = (
            prefix
            + "# Local-only build output: share one non-synced Cargo target directory across checkouts/worktrees.\n"
            + "[build]\n"
            + desired_line
            + incremental_line
        )
        _validate_toml_text(updated)
        return updated, True

    target_idx: int | None = None
    incremental_idx: int | None = None
    in_multiline = 0
    for idx in range(build_start + 1, build_end):
        stripped = _strip_inline_comment(lines[idx]).strip()
        if in_multiline == 0:
            kv = _TOML_KV_RE.match(_strip_inline_comment(lines[idx]))
            if kv:
                key, val = kv.group(1), kv.group(2)
                if key == "target-dir":
                    current_target = str(Path(_parse_toml_string_literal(val)).expanduser().resolve())
                    if current_target != desired_target and not force:
                        raise ValueError(
                            f".cargo/config.toml already sets [build].target-dir = {current_target!r} "
                            f"(differs from {desired_target!r}); pass force=True to update it"
                        )
                    target_idx = idx
                elif key == "incremental":
                    incremental_idx = idx
        for ch in stripped:
            if ch in {"[", "{"}:
                in_multiline += 1
            elif ch in {"]", "}"}:
                in_multiline = max(0, in_multiline - 1)

    changed = False
    new_lines = list(lines)
    if target_idx is not None:
        if new_lines[target_idx].strip() != desired_line.strip():
            new_lines[target_idx] = desired_line
            changed = True
    else:
        new_lines.insert(build_start + 1, desired_line)
        changed = True
        if incremental_idx is not None and incremental_idx > build_start:
            incremental_idx += 1
        build_end += 1

    if incremental_idx is not None:
        if _strip_inline_comment(new_lines[incremental_idx]).strip() != "incremental = false":
            new_lines[incremental_idx] = incremental_line
            changed = True
    else:
        insert_at = (target_idx + 1) if target_idx is not None else (build_start + 2)
        new_lines.insert(insert_at, incremental_line)
        changed = True

    updated = "".join(new_lines)
    _validate_toml_text(updated)
    return updated, changed


def ensure_worktree_cargo_config(
    worktree_root: Path,
    shared_target_dir: Path = DEFAULT_SHARED_TARGET,
    *,
    force: bool = False,
) -> Path:
    """Point a checkout/worktree `.cargo/config.toml` at `shared_target_dir`."""
    resolved_root = worktree_root.resolve()
    config_dir = resolved_root / ".cargo"
    if config_dir.is_symlink():
        raise ValueError(".cargo directory must not be a symlink")
    config_dir.mkdir(parents=True, exist_ok=True)
    config_path = config_dir / "config.toml"
    if config_path.is_symlink():
        raise ValueError(".cargo/config.toml must not be a symlink")

    desired_target = str(shared_target_dir.expanduser().resolve())
    if config_path.exists():
        existing_text = config_path.read_text(encoding="utf-8")
        updated_text, changed = _update_build_table_toml(
            existing_text, desired_target, force=force
        )
        if not changed:
            return config_path
        config_path.write_text(updated_text, encoding="utf-8")
        return config_path

    content = (
        "# Local-only build output: share one non-synced Cargo target directory across checkouts/worktrees.\n"
        "[build]\n"
        f"target-dir = {_toml_basic_string(desired_target)}\n"
        "incremental = false\n"
    )
    _validate_toml_text(content)
    config_path.write_text(content, encoding="utf-8")
    return config_path


def _profile_is_idle(lock: Path) -> bool:
    """Require a successful handle inventory that includes our held lock."""
    if sys.platform not in {"darwin", "linux"}:
        return False
    # Some lsof builds return failure for +D even when they print our
    # lock. Enumerate open descriptors once without walking the whole
    # target and discard unrelated records without logging them.
    try:
        completed = subprocess.run(
            ["lsof", "-nP", "-Fn"], capture_output=True, text=True, check=False,
        )
    except (OSError, UnicodeError):
        return False
    if completed.stderr or completed.returncode:
        return False
    own_pid = f"p{os.getpid()}"
    root = f"n{lock.parent}"
    own_lock = f"n{lock}"
    ours = False
    found = False
    for line in completed.stdout.splitlines():
        if line.startswith("p"):
            ours = line == own_pid
        elif line == own_lock and ours:
            found = True
        elif line == root or line.startswith(root + os.sep):
            return False
    return found


@contextmanager
def _try_nonblocking_flock(lock_path: Path, *, create: bool):
    if fcntl is None:
        yield True
        return
    if lock_path.is_symlink():
        yield False
        return
    if not create and not lock_path.exists():
        yield True
        return
    mode = "a+b" if create else "r+b"
    try:
        handle = lock_path.open(mode)
    except OSError:
        yield False
        return
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
            return
        try:
            yield True
        finally:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
    finally:
        handle.close()


def _is_safe_contained_path(path: Path, real_target: Path) -> bool:
    if path.is_symlink():
        return False
    try:
        resolved = path.resolve(strict=True)
    except OSError:
        return False
    return resolved != real_target and resolved.is_relative_to(real_target)


def _remove_file(path: Path, real_target: Path) -> tuple[int, int]:
    if path.is_symlink():
        return 0, 0
    if not _is_safe_contained_path(path, real_target):
        return 0, 0
    try:
        st = path.lstat()
        if path.is_symlink() or not path.is_file():
            return 0, 0
        size = st.st_size
        path.unlink()
        return 1, size
    except OSError:
        return 0, 0


def _remove_tree_scandir(
    dir_path: Path,
    real_target: Path,
    skipped_symlinks: list[str],
) -> tuple[int, int, bool]:
    if not _is_safe_contained_path(dir_path, real_target):
        return 0, 0, False
    files_removed = 0
    bytes_reclaimed = 0
    had_skipped = False
    try:
        with os.scandir(dir_path) as it:
            entries = list(it)
    except OSError:
        return 0, 0, False

    for entry in entries:
        entry_path = Path(entry.path)
        if entry.is_symlink():
            skipped_symlinks.append(entry.path)
            had_skipped = True
            continue
        if entry.is_dir(follow_symlinks=False):
            cnt, sz, sub_clean = _remove_tree_scandir(
                entry_path, real_target, skipped_symlinks
            )
            files_removed += cnt
            bytes_reclaimed += sz
            if not sub_clean:
                had_skipped = True
        elif entry.is_file(follow_symlinks=False):
            cnt, sz = _remove_file(entry_path, real_target)
            files_removed += cnt
            bytes_reclaimed += sz
            if cnt == 0:
                had_skipped = True

    if not had_skipped:
        try:
            dir_path.rmdir()
        except OSError:
            had_skipped = True
    return files_removed, bytes_reclaimed, not had_skipped


def _remove_tree(
    path: Path,
    real_target: Path,
    skipped_symlinks: list[str],
) -> tuple[int, int]:
    if path.is_symlink():
        skipped_symlinks.append(str(path))
        return 0, 0
    if not path.exists():
        return 0, 0
    if not _is_safe_contained_path(path, real_target):
        return 0, 0
    if path.is_file():
        return _remove_file(path, real_target)
    cnt, sz, _ = _remove_tree_scandir(path, real_target, skipped_symlinks)
    return cnt, sz


# Cargo names the fingerprint after the package and the executable after
# the target. Integration tests often have entirely different names.
_TestTarget = tuple[str, str, str]


def _workspace_tests(repo_root: Path, target_dir: Path) -> set[_TestTarget]:
    metadata = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--offline", "--locked", "--no-deps", "--format-version", "1"],
        cwd=repo_root, text=True,
    ))
    if Path(metadata["target_directory"]).resolve() != target_dir.resolve():
        raise ValueError("Cargo metadata and the selected target directory disagree")
    tests = set()
    for package in metadata["packages"]:
        if package["id"] not in metadata["workspace_members"]:
            continue
        for target in package["targets"]:
            if not target["test"]:
                continue
            kinds = target["kind"]
            if "test" in kinds:
                kind = "integration-test"
            elif "bin" in kinds:
                kind = "bin"
            elif set(kinds).intersection({"lib", "rlib", "cdylib"}):
                kind = "lib"
            else:
                continue
            tests.add((package["name"], kind, target["name"].replace("-", "_")))
    return tests


def _test_fingerprints(directory: Path, skipped_symlinks: list[str]) -> dict[str, Path | None]:
    """Index by Cargo hash. Ambiguous, damaged or linked builds are ineligible."""
    builds: dict[str, Path | None] = {}
    seen = set()
    for entry in directory.iterdir():
        package, _, suffix = entry.name.rpartition("-")
        if not package or not re.fullmatch("[0-9a-f]{16}", suffix):
            continue
        if suffix in seen or entry.is_symlink() or not entry.is_dir():
            if entry.is_symlink():
                skipped_symlinks.append(str(entry))
            builds[suffix] = None
        elif any(path.name.startswith(("test-", "dep-test-", "output-test-")) for path in entry.iterdir()):
            builds[suffix] = entry
        seen.add(suffix)
    return builds


def _test_build(
    fingerprint: Path,
    files: list[Path],
    debug_tests: set[_TestTarget] | None,
) -> tuple[tuple, int] | None:
    """Prove that an executable exists and identify interchangeable builds."""
    package, _, suffix = fingerprint.name.rpartition("-")
    entries = list(fingerprint.iterdir())
    manifests = [p for p in entries if p.name.startswith("test-") and p.suffix == ".json"]
    if len(manifests) != 1:
        return None
    manifest = manifests[0]
    match = re.fullmatch(r"test-(lib|integration-test|bin)-([\w-]+)\.json", manifest.name)
    if not match:
        return None
    name = match[2].replace("-", "_")
    identity = (package, match[1], name)
    if debug_tests is not None and identity not in debug_tests:
        return None
    executable = fingerprint.parent.parent / "deps" / f"{name}-{suffix}"
    marker = manifest.with_suffix("")
    if executable not in files or executable.with_suffix(".d") not in files or not os.access(executable, os.X_OK):
        return None
    required = {marker.name, manifest.name, "dep-" + marker.name, "invoked.timestamp"}
    names = {path.name for path in entries}
    if not required <= names <= required | {"output-" + marker.name}:
        return None
    member = re.compile(re.escape(executable.name) + r"(?:\.d|\.[\w.-]+\.rcgu\.o)?")
    if any(not member.fullmatch(p.name) for p in files):
        return None
    try:
        if any(p.is_symlink() or not p.is_file() or p.stat().st_nlink != 1 for p in entries + files):
            return None
        if not executable.stat().st_size or marker.stat().st_size != 16 or not re.fullmatch(
            rb"[0-9a-f]{16}", marker.read_bytes()
        ):
            return None
        # Check-only metadata and incomplete links can be newer than a working
        # binary. Only the executable participates in the retention order.
        data = json.loads(manifest.read_bytes())
        fields = ("target", "profile", "path", "features", "rustc", "rustflags", "config", "compile_kind")
        signature = json.dumps([data[key] for key in fields], sort_keys=True)
        return (*identity, signature), executable.stat().st_mtime_ns
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _prune_profile_dir(
    profile_dir: Path,
    real_target: Path,
    *,
    keep_workspace_hashes: int,
    keep_dep_hashes: int,
    debug_tests: set[_TestTarget] | None,
    skipped_symlinks: list[str],
) -> tuple[int, int]:
    files_removed = 0
    bytes_reclaimed = 0

    inc_dir = profile_dir / "incremental"
    if (debug_tests is None and not inc_dir.is_symlink()
            and _is_safe_contained_path(inc_dir, real_target) and inc_dir.is_dir()):
        for entry in inc_dir.iterdir():
            cnt, sz = _remove_tree(entry, real_target, skipped_symlinks)
            files_removed += cnt
            bytes_reclaimed += sz

    deps_dir = profile_dir / "deps"
    fp_dir = profile_dir / ".fingerprint"
    if deps_dir.is_symlink() or not _is_safe_contained_path(deps_dir, real_target) or not deps_dir.is_dir():
        return files_removed, bytes_reclaimed

    fp_safe = (
        not fp_dir.is_symlink()
        and _is_safe_contained_path(fp_dir, real_target)
        and fp_dir.is_dir()
    )
    tests = _test_fingerprints(fp_dir, skipped_symlinks) if fp_safe else {}
    artifacts: dict[tuple[str, str], list[Path]] = {}
    for entry in deps_dir.iterdir():
        match = _HASHED_ARTIFACT_RE.match(entry.name)
        if match:
            artifacts.setdefault(match.groups(), []).append(entry)

    grouped: dict[tuple, list[tuple[int, list[Path], Path | None]]] = {}
    for (prefix, suffix), files in artifacts.items():
        if suffix in tests:
            fingerprint = tests[suffix]
            if fingerprint is None:
                continue
            build = _test_build(fingerprint, files, debug_tests)
            if not build:
                continue
            identity, stamp = build
            key = (True, *identity)
        elif debug_tests is None and all(p.is_file() and not p.is_symlink() for p in files):
            # Keep check results separate from runnable artifacts.
            kind = "check" if all(p.suffix in {".rmeta", ".d"} for p in files) else "build"
            key = (bool(_WORKSPACE_PREFIX_RE.match(prefix)), prefix, kind)
            stamp = max(p.stat().st_mtime_ns for p in files)
            fingerprint = fp_dir / f"{prefix}-{suffix}" if fp_safe else None
        else:
            continue
        grouped.setdefault(key, []).append((stamp, files, fingerprint))

    for key, builds in grouped.items():
        keep = keep_workspace_hashes if key[0] else keep_dep_hashes
        if len(builds) <= keep:
            continue
        builds.sort(key=lambda build: build[0], reverse=True)
        cutoff = builds[keep - 1][0]
        for stamp, files, fingerprint in builds[keep:]:
            if stamp >= cutoff:
                continue
            for artifact in files:
                cnt, sz = _remove_file(artifact, real_target)
                files_removed += cnt
                bytes_reclaimed += sz
            if fingerprint is not None and not any(path.exists() for path in files):
                cnt, sz = _remove_tree(fingerprint, real_target, skipped_symlinks)
                files_removed += cnt
                bytes_reclaimed += sz

    return files_removed, bytes_reclaimed


def _discover_profile_dirs(real_target: Path) -> list[Path]:
    candidates: list[Path] = []
    for child in real_target.iterdir():
        if child.is_symlink() or not child.is_dir():
            continue
        deps = child / "deps"
        if not deps.is_symlink() and deps.is_dir():
            candidates.append(child)
            continue
        for nested in child.iterdir():
            if nested.is_symlink() or not nested.is_dir():
                continue
            nested_deps = nested / "deps"
            if not nested_deps.is_symlink() and nested_deps.is_dir():
                candidates.append(nested)
    return sorted(candidates)


def prune_superseded_artifacts(
    target_dir: Path,
    *,
    keep_workspace_hashes: int = 2,
    keep_dep_hashes: int = 3,
    check_open_handles: bool = True,
    debug_tests: set[_TestTarget] | None = None,
) -> dict[str, object]:
    """Prune superseded hashed build artifacts inside `target_dir` in place."""
    if min(keep_workspace_hashes, keep_dep_hashes) < 1:
        raise ValueError("Cargo retention must keep at least one build per configuration")
    if target_dir.is_symlink():
        raise ValueError("Cargo target directory must not be a symlink")
    real_target = target_dir.resolve()
    total_files = 0
    total_bytes = 0
    scanned_profiles: list[str] = []
    skipped_locked_profiles: list[str] = []
    skipped_symlinks: list[str] = []
    skipped_busy = False

    if real_target.is_dir():
        maintain_lock = real_target / ".shardloom-maintain.lock"
        cargo_root_lock = real_target / ".cargo-lock"
        with _try_nonblocking_flock(maintain_lock, create=True) as have_maintain, _try_nonblocking_flock(
            cargo_root_lock, create=False
        ) as have_root_cargo:
            if not have_maintain or not have_root_cargo:
                skipped_busy = True
            else:
                for profile_dir in _discover_profile_dirs(real_target):
                    if debug_tests is not None and profile_dir != real_target / "debug":
                        continue
                    rel_name = str(profile_dir.relative_to(real_target))
                    profile_lock = profile_dir / ".cargo-lock"
                    with _try_nonblocking_flock(profile_lock, create=True) as have_profile:
                        if not have_profile:
                            skipped_locked_profiles.append(rel_name)
                            continue
                        # Inspect while Cargo cannot start a fresh build. A test
                        # may still be running after Cargo released its lock.
                        if check_open_handles and not _profile_is_idle(profile_lock):
                            skipped_busy = True
                            continue
                        cnt, sz = _prune_profile_dir(
                            profile_dir,
                            real_target,
                            keep_workspace_hashes=keep_workspace_hashes,
                            keep_dep_hashes=keep_dep_hashes,
                            debug_tests=debug_tests,
                            skipped_symlinks=skipped_symlinks,
                        )
                        total_files += cnt
                        total_bytes += sz
                        scanned_profiles.append(rel_name)

    return {
        "schema_version": "shardloom.cargo_target_maintenance.v1",
        "target_directory": str(real_target),
        "profiles_scanned": scanned_profiles,
        "skipped_locked_profiles": skipped_locked_profiles,
        "skipped_symlinks": skipped_symlinks,
        "skipped_busy": skipped_busy,
        "keep_workspace_hashes": keep_workspace_hashes,
        "keep_dep_hashes": keep_dep_hashes,
        "removed_files": total_files,
        "reclaimed_bytes": total_bytes,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--shared-target-dir", type=Path, default=DEFAULT_SHARED_TARGET)
    parser.add_argument("--ensure-config", action="store_true")
    parser.add_argument("--force-config", action="store_true")
    parser.add_argument("--keep-workspace-hashes", type=int, default=2)
    parser.add_argument("--keep-dep-hashes", type=int, default=3)
    parser.add_argument("--skip-lsof", action="store_true")
    parser.add_argument(
        "--workspace-tests-only", action="store_true",
        help="Limit cleanup to superseded debug test executables of current workspace targets",
    )
    args = parser.parse_args(argv)

    repo_root = args.repo_root.resolve()
    config_path = None
    if args.ensure_config:
        config_path = str(
            ensure_worktree_cargo_config(
                repo_root, args.shared_target_dir, force=args.force_config
            )
        )
    target_dir = resolve_cargo_target_dir(repo_root)
    report = prune_superseded_artifacts(
        target_dir,
        keep_workspace_hashes=args.keep_workspace_hashes,
        keep_dep_hashes=args.keep_dep_hashes,
        check_open_handles=not args.skip_lsof,
        debug_tests=_workspace_tests(repo_root, target_dir) if args.workspace_tests_only else None,
    )
    if config_path is not None:
        report["cargo_config_path"] = config_path
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
