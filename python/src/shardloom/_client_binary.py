# SPDX-License-Identifier: Apache-2.0
"""Resolve CLI binaries only when the process transport needs one."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Mapping, Sequence

from .client import BUNDLED_CLI_RESOURCE_DIR, ENV_BINARY, ENV_PERSISTENT_WORKER, Binary, CommandPart, _env_truthy
from .errors import ShardLoomBinaryNotFoundError


class BinaryResolution:
    """Search once per client, honoring explicit configuration first."""

    def _effective_env(self) -> Mapping[str, str]:
        if self._env is None:
            return os.environ
        effective_env = dict(os.environ)
        effective_env.update(self._env)
        return effective_env

    def _command(self, args: Sequence[CommandPart]) -> list[str]:
        command = self._binary_parts()
        command.extend(self._command_args(args))
        return command

    def _command_args(self, args: Sequence[CommandPart]) -> list[str]:
        command_args = [str(arg) for arg in args]
        if any(arg == "--float-policy" or arg.startswith("--float-policy=") for arg in command_args):
            raise ValueError("--float-policy is fixed by the ShardLoomClient configuration")
        if any(arg == "--recursion-limit" or arg.startswith("--recursion-limit=") for arg in command_args):
            raise ValueError("--recursion-limit is fixed by the ShardLoomClient configuration")
        if self.float_policy != "strict":
            command_args.extend(("--float-policy", self.float_policy))
        if self.recursion_limit != 1000:
            command_args.extend(("--recursion-limit", str(self.recursion_limit)))
        _append_json_format(command_args)
        return command_args

    def _worker_enabled(self) -> bool:
        if self._worker_disabled:
            return False
        if self._timeout is not None and os.name == "nt":
            return False
        configured = self._effective_env().get(ENV_PERSISTENT_WORKER)
        if configured is not None:
            return _env_truthy(configured)
        if self._use_persistent_worker is not None:
            return self._use_persistent_worker
        return True

    def _binary_parts(self) -> list[str]:
        binary = self._resolved_binary()
        if isinstance(binary, (str, os.PathLike)):
            return [str(binary)]
        if not binary:
            raise ValueError("ShardLoom binary command cannot be empty")
        return [str(part) for part in binary]

    def _resolved_binary(self) -> Binary:
        if self._binary is not None:
            return self._binary
        if self._resolved_binary_cache is not None:
            return self._resolved_binary_cache

        effective_env = self._effective_env()
        env_binary = effective_env.get(ENV_BINARY)
        if env_binary:
            self._resolved_binary_cache = self._resolve_configured_binary(
                env_binary, effective_env
            )
            return self._resolved_binary_cache

        if self._repo_root is not None:
            candidate = self._repo_binary_candidate()
            if candidate is not None:
                self._resolved_binary_cache = candidate
                return self._resolved_binary_cache

        bundled_binary = self._bundled_binary_candidate()
        if bundled_binary is not None:
            self._resolved_binary_cache = bundled_binary
            return self._resolved_binary_cache

        import shutil

        path_binary = shutil.which("shardloom", path=effective_env.get("PATH"))
        if path_binary is not None:
            self._resolved_binary_cache = path_binary
            return self._resolved_binary_cache

        raise ShardLoomBinaryNotFoundError(
            "ShardLoom CLI binary could not be resolved. Install a supported "
            "ShardLoom wheel with a bundled CLI, install the ShardLoom CLI "
            "package, put `shardloom` on PATH, set SHARDLOOM_BIN to a valid "
            "binary, or set SHARDLOOM_REPO_ROOT to a checkout with "
            "target/release or target/debug binaries."
        )

    def _resolve_configured_binary(self, value: str, env: Mapping[str, str]) -> str:
        configured = value.strip()
        if configured == "":
            raise ShardLoomBinaryNotFoundError(f"{ENV_BINARY} must not be empty")
        if _looks_like_path(configured):
            candidate = Path(configured).expanduser()
            if not candidate.is_absolute():
                candidate = (self._cwd or Path.cwd()) / candidate
            if candidate.is_file():
                return str(candidate)
            raise ShardLoomBinaryNotFoundError(
                f"{ENV_BINARY} points to {configured!r}, but that file does "
                "not exist. Set SHARDLOOM_BIN to the compiled ShardLoom CLI "
                "binary or remove it to use PATH discovery."
            )
        import shutil

        resolved = shutil.which(configured, path=env.get("PATH"))
        if resolved is not None:
            return resolved
        raise ShardLoomBinaryNotFoundError(
            f"{ENV_BINARY}={configured!r} was not found on PATH. Install the "
            "ShardLoom CLI package, put the binary on PATH, or set "
            "SHARDLOOM_BIN to an absolute binary path."
        )

    def _repo_binary_candidate(self) -> Path | None:
        suffixes = (".exe", "") if os.name == "nt" else ("",)
        for profile in self._profile_order:
            for suffix in suffixes:
                candidate = self._repo_root / "target" / profile / f"shardloom{suffix}"
                if candidate.is_file():
                    return candidate
        return None

    def _bundled_binary_candidate(self) -> str | None:
        from importlib import resources as importlib_resources

        executable = "shardloom.exe" if os.name == "nt" else "shardloom"
        for tag in _bundled_cli_platform_tags():
            resource = importlib_resources.files("shardloom").joinpath(
                BUNDLED_CLI_RESOURCE_DIR,
                tag,
                executable,
            )
            try:
                if not resource.is_file():
                    continue
                with importlib_resources.as_file(resource) as candidate:
                    candidate_path = Path(candidate)
                    if _is_executable_file(candidate_path):
                        return str(candidate_path)
            except (FileNotFoundError, ModuleNotFoundError, OSError):
                continue
        return None


def _append_json_format(command: list[str]) -> None:
    if "--format" not in command:
        command.extend(["--format", "json"])
        return
    index = command.index("--format")
    try:
        value = command[index + 1]
    except IndexError as exc:
        raise ValueError("--format requires a value") from exc
    if value != "json":
        raise ValueError("ShardLoom Python client requires --format json")

def _bundled_cli_platform_tags() -> tuple[str, ...]:
    system = _normalized_bundled_cli_system_tag()
    arch = _normalized_bundled_cli_arch_tag()
    primary = f"{system}-{arch}"
    aliases: list[str] = [primary]
    if system == "macos" and arch == "aarch64":
        aliases.append("macos-arm64")
    if system == "windows":
        aliases.append(f"win-{arch}")
    return tuple(dict.fromkeys(aliases))


def _normalized_bundled_cli_system_tag() -> str:
    import platform

    raw = platform.system().strip().lower()
    if raw == "darwin":
        return "macos"
    if raw.startswith("msys") or raw.startswith("mingw") or raw == "windows":
        return "windows"
    return raw or "unknown"


def _normalized_bundled_cli_arch_tag() -> str:
    import platform

    raw = platform.machine().strip().lower()
    if raw in {"amd64", "x64"}:
        return "x86_64"
    if raw == "arm64":
        return "aarch64"
    return raw or "unknown"


def _is_executable_file(path: Path) -> bool:
    if not path.is_file():
        return False
    if os.name == "nt":
        return True
    return os.access(path, os.X_OK)


def _looks_like_path(value: str) -> bool:
    path = Path(value)
    separators = [os.sep]
    if os.altsep is not None:
        separators.append(os.altsep)
    return path.is_absolute() or any(separator in value for separator in separators)
