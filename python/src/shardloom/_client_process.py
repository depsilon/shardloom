# SPDX-License-Identifier: Apache-2.0
"""One-shot and persistent CLI I/O. The client owns cancellation and cleanup."""

from __future__ import annotations

import json
import os
import re
import selectors
import subprocess
import time
from typing import Sequence

from .client import CommandPart, ShardLoomClient, _ShardLoomWorkerStartupError
from .errors import (
    ShardLoomBinaryNotFoundError,
    ShardLoomCommandError,
    ShardLoomProtocolError,
    ShardLoomTimeoutError,
)
from .models import OutputEnvelope


_URI_WITH_AUTHORITY_RE = re.compile(
    r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*)://(?P<body>[^\s'\"<>)\],;]+)"
)
_MAX_COMMAND_PART_REDACTION_CHARS = 16_384


def _parse_stdout(stdout: str, command: Sequence[str]) -> OutputEnvelope:
    first_line = stdout.splitlines()[0] if stdout else ""
    if not first_line:
        raise ShardLoomProtocolError(
            f"ShardLoom command emitted no JSON output: {' '.join(command)}"
        )
    try:
        payload = json.loads(first_line)
    except json.JSONDecodeError as exc:
        raise ShardLoomProtocolError(
            f"ShardLoom command emitted invalid JSON: {exc}"
        ) from exc
    if not isinstance(payload, dict):
        raise ShardLoomProtocolError("ShardLoom JSON output envelope must be an object")
    try:
        return OutputEnvelope.from_json(payload)
    except ValueError as exc:
        raise ShardLoomProtocolError(str(exc)) from exc


def _redact_command_for_error(command: Sequence[str]) -> tuple[str, ...]:
    return tuple(_redact_command_part_for_error(part) for part in command)


def _redact_command_part_for_error(part: str) -> str:
    if len(part) > _MAX_COMMAND_PART_REDACTION_CHARS:
        return f"<redacted-large-arg:{len(part)}chars>"
    return _URI_WITH_AUTHORITY_RE.sub(_redact_uri_match_for_error, part)


def _redact_uri_match_for_error(match: re.Match[str]) -> str:
    scheme = match.group("scheme")
    body = match.group("body")
    body_without_query = re.split(r"[?#]", body, maxsplit=1)[0]
    authority, separator, path = body_without_query.partition("/")
    redacted_authority = _redact_uri_authority_for_error(scheme, authority)
    return f"{scheme}://{redacted_authority}{separator}{path}"


def _redact_uri_authority_for_error(scheme: str, authority: str) -> str:
    normalized_scheme = scheme.lower()
    if normalized_scheme in {"abfs", "abfss"} and not _adls_authority_has_userinfo(
        authority
    ):
        return authority
    if "@" not in authority:
        return authority
    return "<redacted>@" + authority.rsplit("@", 1)[1]


def _adls_authority_has_userinfo(authority: str) -> bool:
    if authority.count("@") > 1:
        return True
    container, separator, _account = authority.partition("@")
    return bool(separator and ":" in container)


def finish_worker(process) -> None:
    if process.stdin is not None:
        try:
            process.stdin.close()
        except OSError:
            pass
    if process.poll() is None:
        try:
            process.wait(timeout=0.2)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=0.5)
    for pipe in (process.stdout, process.stderr):
        if pipe is not None:
            try:
                pipe.close()
            except OSError:
                pass


def run_subprocess(
    client: ShardLoomClient, args: Sequence[CommandPart], *, check: bool = True
) -> OutputEnvelope:
    command = client._command(args)
    redacted_command = _redact_command_for_error(command)
    try:
        with client._native_backend_lock:
            client._ensure_open()
            process = subprocess.Popen(
                command, cwd=client._cwd, env=client._effective_env(), text=True,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            client._active_processes.add(process)
    except FileNotFoundError as exc:
        raise ShardLoomBinaryNotFoundError(
            "ShardLoom CLI binary was not found while running "
            f"{command[0]!r}. Install the ShardLoom CLI package, put "
            "`shardloom` on PATH, or set SHARDLOOM_BIN to a valid binary."
        ) from exc
    try:
        try:
            stdout, stderr = process.communicate(timeout=client._timeout)
        except subprocess.TimeoutExpired as error:
            process.kill()
            process.communicate()
            raise ShardLoomTimeoutError(
                redacted_command, client._timeout, error.output, error.stderr,
            ) from error
        except BaseException:
            # KeyboardInterrupt, cancellation and communication failures
            # must not leave a detached child running an output operation.
            if process.poll() is None:
                process.kill()
            process.communicate()
            raise
        client._check_process_cancelled(process, redacted_command)
        envelope = _parse_stdout(stdout, redacted_command)
        if check and (process.returncode != 0 or envelope.is_error):
            raise ShardLoomCommandError(redacted_command, process.returncode, envelope, stderr)
        return envelope
    finally:
        client._release_process(process)
        for pipe in (process.stdout, process.stderr):
            if pipe is not None:
                pipe.close()


def run_worker(
    client: ShardLoomClient, args: Sequence[CommandPart], *, check: bool = True
) -> OutputEnvelope:
    command_args = client._command_args(args)
    redacted_command = _redact_command_for_error(
        [*client._binary_parts(), *command_args]
    )
    with client._worker_lock:
        client._ensure_open()
        process = _ensure_worker(client)
        if process.stdin is None or process.stdout is None:
            client._worker_disabled = True
            raise _ShardLoomWorkerStartupError("worker pipes were not available")
        request = json.dumps({"args": command_args}, separators=(",", ":"))
        deadline = (
            time.monotonic() + client._timeout
            if client._timeout is not None and os.name != "nt"
            else None
        )
        try:
            client._register_process(process)
            try:
                # From this point on the request may have reached the engine.
                # A missing response never authorizes replay, even on call one.
                _write_worker_request(client, process, request + "\n", redacted_command, deadline)
                response_line = _read_worker_response_line(client, process, redacted_command, deadline)
                client._check_process_cancelled(process, redacted_command)
                if not response_line:
                    raise ShardLoomProtocolError(
                        "ShardLoom worker exited without a response; execution may have begun. No request was replayed."
                    )
                envelope = _parse_stdout(response_line, redacted_command)
                expected_command = command_args[0] if command_args else ""
                if expected_command and envelope.command == "python-worker":
                    raise ShardLoomProtocolError(
                        "ShardLoom worker returned a startup envelope instead of the requested command; no request was replayed. "
                        "For an older CLI, explicitly configure use_persistent_worker=False."
                    )
            except ShardLoomTimeoutError:
                # The compatibility timeout also inherits OSError through
                # TimeoutError; preserve its type and structured diagnostic.
                raise
            except (BrokenPipeError, OSError, ValueError) as exc:
                client._check_process_cancelled(process, redacted_command)
                raise ShardLoomProtocolError(
                    "ShardLoom worker communication failed after request admission; no request was replayed."
                ) from exc
            if check and envelope.is_error:
                raise ShardLoomCommandError(redacted_command, 2, envelope, "")
            return envelope
        except BaseException:
            client._close_worker()
            raise
        finally:
            client._release_process(process)


def _write_worker_request(
    client: ShardLoomClient,
    process: subprocess.Popen[str],
    payload: str,
    redacted_command: Sequence[str],
    deadline: float | None,
) -> None:
    if process.stdin is None:
        return
    if deadline is None:
        process.stdin.write(payload)
        process.stdin.flush()
        return
    _write_worker_request_with_timeout(client, process, payload, redacted_command, deadline)


def _write_worker_request_with_timeout(
    client: ShardLoomClient,
    process: subprocess.Popen[str],
    payload: str,
    redacted_command: Sequence[str],
    deadline: float,
) -> None:
    if process.stdin is None:
        return
    fd = process.stdin.fileno()
    data = payload.encode("utf-8")
    view = memoryview(data)
    offset = 0
    selector = selectors.DefaultSelector()
    previous_blocking = os.get_blocking(fd)
    timed_out = False
    try:
        os.set_blocking(fd, False)
        selector.register(fd, selectors.EVENT_WRITE)
        while offset < len(view):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                raise ShardLoomTimeoutError(redacted_command, client._timeout)
            try:
                written = os.write(fd, view[offset:])
            except BlockingIOError:
                written = 0
            if written:
                offset += written
                continue
            events = selector.select(remaining)
            if not events:
                timed_out = True
                raise ShardLoomTimeoutError(redacted_command, client._timeout)
    finally:
        selector.close()
        try:
            os.set_blocking(fd, previous_blocking)
        except OSError:
            pass
        if timed_out:
            client._close_worker()


def _read_worker_response_line(
    client: ShardLoomClient,
    process: subprocess.Popen[str],
    redacted_command: Sequence[str],
    deadline: float | None,
) -> str:
    if process.stdout is None:
        return ""
    if deadline is None:
        buffered_line = _pop_worker_stdout_buffered_line(client)
        if buffered_line is not None:
            return buffered_line
        if client._worker_stdout_buffer:
            prefix = _decode_worker_stdout(client._worker_stdout_buffer)
            client._worker_stdout_buffer = b""
            return prefix + process.stdout.readline()
        return process.stdout.readline()
    return _read_worker_response_line_with_timeout(
        client,
        process,
        redacted_command,
        deadline,
    )


def _read_worker_response_line_with_timeout(
    client: ShardLoomClient,
    process: subprocess.Popen[str],
    redacted_command: Sequence[str],
    deadline: float,
) -> str:
    selector = selectors.DefaultSelector()
    try:
        if process.stdout is None:
            return ""
        selector.register(process.stdout, selectors.EVENT_READ)
        while True:
            buffered_line = _pop_worker_stdout_buffered_line(client)
            if buffered_line is not None:
                return buffered_line
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                client._close_worker()
                raise ShardLoomTimeoutError(redacted_command, client._timeout)
            events = selector.select(remaining)
            if not events:
                client._close_worker()
                raise ShardLoomTimeoutError(redacted_command, client._timeout)
            chunk = os.read(process.stdout.fileno(), 8192)
            if not chunk:
                if client._worker_stdout_buffer:
                    line = _decode_worker_stdout(client._worker_stdout_buffer)
                    client._worker_stdout_buffer = b""
                    return line
                return ""
            client._worker_stdout_buffer += chunk
    finally:
        selector.close()


def _pop_worker_stdout_buffered_line(client: ShardLoomClient) -> str | None:
    if not client._worker_stdout_buffer:
        return None
    line, separator, remainder = client._worker_stdout_buffer.partition(b"\n")
    if not separator:
        return None
    client._worker_stdout_buffer = remainder
    return _decode_worker_stdout(line + separator)


def _decode_worker_stdout(chunk: bytes) -> str:
    return chunk.decode("utf-8")


def _ensure_worker(client: ShardLoomClient) -> subprocess.Popen[str]:
    if client._worker_process is not None and client._worker_process.poll() is None:
        return client._worker_process
    command = client._binary_parts()
    command.append("python-worker")
    try:
        client._worker_process = subprocess.Popen(
            command,
            cwd=client._cwd,
            env=client._effective_env(),
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=1,
        )
    except FileNotFoundError as exc:
        raise ShardLoomBinaryNotFoundError(
            "ShardLoom CLI binary was not found while starting the "
            "persistent Python worker. Install the ShardLoom CLI package, "
            "put `shardloom` on PATH, or set SHARDLOOM_BIN to a valid binary."
        ) from exc
    except OSError as exc:
        raise _ShardLoomWorkerStartupError(
            f"ShardLoom persistent worker could not be started: {exc}"
        ) from exc
    client._worker_stdout_buffer = b""
    return client._worker_process
