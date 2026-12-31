"""Local tools, protocol tool schemas and argument validation for LangGraph.

Tools are confined to the configured workspace for ``read``/``write``/``edit``;
``bash`` runs with a sanitized environment, a bounded timeout and bounded output.
``call_agent`` and ``wait_for_event`` never execute network calls: they only
validate the fixed protocol schemas and park through ``interrupt()``.
"""

from __future__ import annotations

import json
import math
import os
import selectors
import signal
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from vela_runtime_sdk.protocol import (
    MAX_TOOL_OUTPUT_BYTES,
    json_dumps_compact,
    normalize_call_agent_arguments,
    pending_arguments_max_bytes,
    utf8_len,
)

DEFAULT_BASH_TIMEOUT_SECONDS = 120
MAX_BASH_TIMEOUT_SECONDS = 600
MAX_LOCAL_OUTPUT_BYTES = MAX_TOOL_OUTPUT_BYTES

# Keep in sync with runtime/src/safe-env.ts SAFE_SHELL_ENV_KEYS.
_SAFE_ENV_KEYS = (
    "PATH",
    "HOME",
    "LANG",
    "LC_ALL",
    "LC_CTYPE",
    "LC_MESSAGES",
    "LC_NUMERIC",
    "LC_TIME",
    "TZ",
    "TERM",
    "COLORTERM",
    "USER",
    "LOGNAME",
    "SHELL",
    "TMPDIR",
    "TMP",
    "TEMP",
    "NODE_ENV",
    "PAGER",
    "EDITOR",
    "VISUAL",
    "NO_COLOR",
    "FORCE_COLOR",
    "CLICOLOR",
    "CLICOLOR_FORCE",
)


@dataclass
class ToolExecutionResult:
    """Bounded result of one local tool execution."""

    output: str
    is_error: bool = False
    error: str | None = None
    truncated: bool = False
    original_bytes: int | None = None


@dataclass
class CappedOutput:
    """Bounded output plus v1 truncation metadata."""

    text: str
    truncated: bool = False
    original_bytes: int | None = None


@dataclass
class WorkspaceTarget:
    """Resolved workspace root and in-workspace target path."""

    root: Path
    target: Path


@dataclass
class ParentDirectory:
    """An opened parent directory descriptor plus the target's entry name."""

    fd: int
    name: str


@dataclass
class ToolArgumentValidation:
    """Normalized tool arguments or a validation error."""

    arguments: dict[str, Any] | None = None
    error: str | None = None


def sanitized_env(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Return a minimal environment without host secrets (VELA_*, API keys)."""

    env: dict[str, str] = {}
    for key in _SAFE_ENV_KEYS:
        value = os.environ.get(key)
        if value is not None:
            env[key] = value
    env.setdefault("PATH", "/usr/local/bin:/usr/bin:/bin")
    env.setdefault("LANG", "C.UTF-8")
    if extra:
        env.update(extra)
    return env


def _slice_utf8(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    low = 0
    high = len(text)
    while low < high:
        mid = (low + high + 1) // 2
        if len(text[:mid].encode("utf-8")) <= max_bytes:
            low = mid
        else:
            high = mid - 1
    return text[:low]


def _slice_utf8_tail(text: str, max_bytes: int) -> str:
    if max_bytes <= 0:
        return ""
    raw = text.encode("utf-8")
    if len(raw) <= max_bytes:
        return text
    start = len(raw) - max_bytes
    while start < len(raw) and (raw[start] & 0xC0) == 0x80:
        start += 1
    return raw[start:].decode("utf-8", errors="replace")


def _decode_utf8_tail(raw: bytes) -> str:
    start = 0
    while start < len(raw) and (raw[start] & 0xC0) == 0x80:
        start += 1
    return raw[start:].decode("utf-8", errors="replace")


def _append_tail(buffer: bytearray, chunk: bytes, limit: int) -> None:
    if len(chunk) >= limit:
        buffer.clear()
        buffer.extend(chunk[-limit:])
        return
    buffer.extend(chunk)
    overflow = len(buffer) - limit
    if overflow > 0:
        del buffer[:overflow]


def _bounded_bash_output(
    stdout_raw: bytes,
    stderr_raw: bytes,
    total_bytes: int,
) -> CappedOutput:
    """Keep bounded tails of both stdout and stderr under one output cap."""

    if total_bytes <= MAX_LOCAL_OUTPUT_BYTES:
        combined = (stdout_raw + stderr_raw).decode("utf-8", errors="replace")
        if len(combined.encode("utf-8")) <= MAX_LOCAL_OUTPUT_BYTES:
            return CappedOutput(combined, False, None)
        return cap_tool_output(combined, original_bytes=total_bytes)
    marker = f"[truncated: {total_bytes} bytes total]\n"
    budget = max(0, MAX_LOCAL_OUTPUT_BYTES - len(marker.encode("utf-8")))
    stdout_tail = _decode_utf8_tail(stdout_raw)
    stderr_tail = _decode_utf8_tail(stderr_raw)
    stdout_len = len(stdout_tail.encode("utf-8"))
    stderr_len = len(stderr_tail.encode("utf-8"))
    if stdout_len + stderr_len <= budget:
        stdout_part, stderr_part = stdout_tail, stderr_tail
    elif stdout_len == 0:
        stdout_part, stderr_part = "", _slice_utf8_tail(stderr_tail, budget)
    elif stderr_len == 0:
        stdout_part, stderr_part = _slice_utf8_tail(stdout_tail, budget), ""
    else:
        half = budget // 2
        if stdout_len <= half:
            stdout_budget = stdout_len
            stderr_budget = budget - stdout_budget
        elif stderr_len <= half:
            stderr_budget = stderr_len
            stdout_budget = budget - stderr_budget
        else:
            stdout_budget = half
            stderr_budget = budget - stdout_budget
        stdout_part = _slice_utf8_tail(stdout_tail, stdout_budget)
        stderr_part = _slice_utf8_tail(stderr_tail, stderr_budget)
    return CappedOutput(marker + stdout_part + stderr_part, True, total_bytes)


def cap_tool_output(
    text: str,
    *,
    original_bytes: int | None = None,
    max_bytes: int = MAX_LOCAL_OUTPUT_BYTES,
) -> CappedOutput:
    """Cap tool output at ``max_bytes`` UTF-8 bytes with a visible marker."""

    raw = text.encode("utf-8")
    original = original_bytes if original_bytes is not None else len(raw)
    if original <= max_bytes and len(raw) <= max_bytes:
        return CappedOutput(text, False, None)
    marker = f"[truncated: {original} bytes total]\n"
    budget = max(0, max_bytes - len(marker.encode("utf-8")))
    body = _slice_utf8(text, budget)
    return CappedOutput(marker + body, True, original)


def _resolve_workspace_path(root: Path, raw_path: Any) -> WorkspaceTarget:
    if not isinstance(raw_path, str) or raw_path.strip() == "":
        raise ValueError("path must be a non-empty string")
    root_resolved = root.resolve()
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        candidate = root_resolved / candidate
    resolved = candidate.resolve(strict=False)
    if not resolved.is_relative_to(root_resolved):
        raise ValueError("path escapes the workspace")
    if resolved == root_resolved:
        raise ValueError("path must name a file inside the workspace")
    return WorkspaceTarget(root_resolved, resolved)


def _within_workspace(root: Path, raw_path: Any) -> Path:
    return _resolve_workspace_path(root, raw_path).target


def _open_parent_dir(
    workspace: WorkspaceTarget,
    *,
    create_dirs: bool,
) -> ParentDirectory:
    """Open the target's parent directory with dirfd + O_NOFOLLOW traversal."""

    relative = workspace.target.relative_to(workspace.root)
    parts = relative.parts
    if not parts:
        raise ValueError("path must name a file inside the workspace")
    directory_flag = getattr(os, "O_DIRECTORY", 0)
    nofollow_flag = getattr(os, "O_NOFOLLOW", 0)
    root_fd = os.open(str(workspace.root), os.O_RDONLY | directory_flag)
    current_fd = root_fd
    try:
        for part in parts[:-1]:
            if part in ("", ".", ".."):
                raise ValueError("path escapes the workspace")
            try:
                next_fd = os.open(
                    part,
                    os.O_RDONLY | directory_flag | nofollow_flag,
                    dir_fd=current_fd,
                )
            except FileNotFoundError:
                if not create_dirs:
                    raise
                try:
                    os.mkdir(part, dir_fd=current_fd)
                except FileExistsError:
                    pass
                next_fd = os.open(
                    part,
                    os.O_RDONLY | directory_flag | nofollow_flag,
                    dir_fd=current_fd,
                )
            if current_fd != root_fd:
                os.close(current_fd)
            current_fd = next_fd
        if current_fd != root_fd:
            os.close(root_fd)
        return ParentDirectory(current_fd, parts[-1])
    except BaseException:
        if current_fd != root_fd:
            try:
                os.close(current_fd)
            except OSError:
                pass
        try:
            os.close(root_fd)
        except OSError:
            pass
        raise


def normalize_bash_timeout(value: Any) -> int:
    """Normalize a model-supplied timeout to whole seconds in ``[1, 600]``.

    Missing/non-numeric/non-finite/non-positive values use the 120s default.
    Positive fractional values round up (ceil) so ``0.5`` becomes ``1`` rather
    than an immediate timeout; values above the cap clamp to 600s.
    """

    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return DEFAULT_BASH_TIMEOUT_SECONDS
    numeric = float(value)
    if not math.isfinite(numeric) or numeric <= 0:
        return DEFAULT_BASH_TIMEOUT_SECONDS
    return min(max(1, int(math.ceil(numeric))), MAX_BASH_TIMEOUT_SECONDS)


def _kill_process_group(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
    except OSError:
        try:
            proc.kill()
        except OSError:
            pass


def _run_bash(
    arguments: dict[str, Any],
    workspace_root: Path,
    cancel_event: threading.Event | None = None,
) -> ToolExecutionResult:
    command = arguments.get("command")
    if not isinstance(command, str) or command == "":
        return ToolExecutionResult("", True, "bash command must be a non-empty string")
    timeout = normalize_bash_timeout(arguments.get("timeout"))
    workspace_root.mkdir(parents=True, exist_ok=True)
    try:
        proc = subprocess.Popen(
            command,
            shell=True,
            cwd=str(workspace_root),
            env=sanitized_env(),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
    except OSError as error:
        return ToolExecutionResult("", True, f"bash failed to start: {error}")
    assert proc.stdout is not None and proc.stderr is not None
    selector = selectors.DefaultSelector()
    stdout_buf = bytearray()
    stderr_buf = bytearray()
    total_stdout = 0
    total_stderr = 0
    timed_out = False
    cancelled = False
    deadline = time.monotonic() + timeout
    try:
        for stream in (proc.stdout, proc.stderr):
            os.set_blocking(stream.fileno(), False)
            selector.register(stream, selectors.EVENT_READ)
        while True:
            if cancel_event is not None and cancel_event.is_set():
                cancelled = True
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            events = selector.select(min(0.05, remaining))
            for key, _ in events:
                stream = key.fileobj
                try:
                    chunk = os.read(key.fd, 65536)
                except (BlockingIOError, InterruptedError):
                    continue
                except OSError:
                    chunk = b""
                if not chunk:
                    try:
                        selector.unregister(stream)
                    except Exception:
                        pass
                    continue
                if stream is proc.stdout:
                    total_stdout += len(chunk)
                    _append_tail(stdout_buf, chunk, MAX_LOCAL_OUTPUT_BYTES)
                else:
                    total_stderr += len(chunk)
                    _append_tail(stderr_buf, chunk, MAX_LOCAL_OUTPUT_BYTES)
            if proc.poll() is not None and not selector.get_map():
                break
    finally:
        try:
            selector.close()
        except Exception:
            pass
    if timed_out or cancelled:
        _kill_process_group(proc)
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            try:
                proc.kill()
            except OSError:
                pass
    else:
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            _kill_process_group(proc)
    try:
        proc.stdout.close()
    except OSError:
        pass
    try:
        proc.stderr.close()
    except OSError:
        pass

    total_bytes = total_stdout + total_stderr
    bounded = _bounded_bash_output(bytes(stdout_buf), bytes(stderr_buf), total_bytes)
    output = bounded.text
    truncated = bounded.truncated
    original_bytes = bounded.original_bytes
    if cancelled:
        return ToolExecutionResult(output, True, "bash cancelled", truncated, original_bytes)
    if timed_out:
        return ToolExecutionResult(
            output,
            True,
            f"bash timed out after {timeout}s",
            truncated,
            original_bytes,
        )
    returncode = proc.returncode if proc.returncode is not None else -1
    if returncode != 0:
        snippet = _slice_utf8(output.strip(), 512)
        detail = f"exit code {returncode}"
        if snippet:
            detail = f"{detail}: {snippet}"
        return ToolExecutionResult(output, True, detail, truncated, original_bytes)
    return ToolExecutionResult(output, False, None, truncated, original_bytes)


def _read_file(
    arguments: dict[str, Any],
    workspace_root: Path,
    cancel_event: threading.Event | None = None,
) -> ToolExecutionResult:
    try:
        workspace = _resolve_workspace_path(workspace_root, arguments.get("path"))
    except ValueError as error:
        return ToolExecutionResult("", True, str(error))
    try:
        parent = _open_parent_dir(workspace, create_dirs=False)
        try:
            nofollow = getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(parent.name, os.O_RDONLY | nofollow, dir_fd=parent.fd)
            with os.fdopen(fd, "rb") as handle:
                size = os.fstat(handle.fileno()).st_size
                data = handle.read(MAX_LOCAL_OUTPUT_BYTES + 1)
        finally:
            os.close(parent.fd)
    except OSError as error:
        return ToolExecutionResult("", True, f"read failed: {error}")
    original_bytes = max(size, len(data))
    text = data[:MAX_LOCAL_OUTPUT_BYTES].decode("utf-8", errors="replace")
    bounded = cap_tool_output(text, original_bytes=original_bytes)
    return ToolExecutionResult(
        bounded.text,
        False,
        None,
        bounded.truncated,
        bounded.original_bytes,
    )


def _write_file(
    arguments: dict[str, Any],
    workspace_root: Path,
    cancel_event: threading.Event | None = None,
) -> ToolExecutionResult:
    content = arguments.get("content")
    if not isinstance(content, str):
        return ToolExecutionResult("", True, "write content must be a string")
    try:
        workspace_root.mkdir(parents=True, exist_ok=True)
        workspace = _resolve_workspace_path(workspace_root, arguments.get("path"))
    except ValueError as error:
        return ToolExecutionResult("", True, str(error))
    data = content.encode("utf-8")
    try:
        parent = _open_parent_dir(workspace, create_dirs=True)
        try:
            nofollow = getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(
                parent.name,
                os.O_WRONLY | os.O_CREAT | os.O_TRUNC | nofollow,
                0o666,
                dir_fd=parent.fd,
            )
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
        finally:
            os.close(parent.fd)
    except OSError as error:
        return ToolExecutionResult("", True, f"write failed: {error}")
    return ToolExecutionResult(
        f"wrote {len(data)} bytes to {arguments.get('path')}",
        False,
        None,
    )


def _edit_file(
    arguments: dict[str, Any],
    workspace_root: Path,
    cancel_event: threading.Event | None = None,
) -> ToolExecutionResult:
    old_text = arguments.get("oldText")
    new_text = arguments.get("newText")
    if not isinstance(old_text, str) or old_text == "":
        return ToolExecutionResult("", True, "edit oldText must be a non-empty string")
    if not isinstance(new_text, str):
        return ToolExecutionResult("", True, "edit newText must be a string")
    try:
        workspace = _resolve_workspace_path(workspace_root, arguments.get("path"))
    except ValueError as error:
        return ToolExecutionResult("", True, str(error))
    try:
        parent = _open_parent_dir(workspace, create_dirs=False)
        try:
            nofollow = getattr(os, "O_NOFOLLOW", 0)
            fd = os.open(parent.name, os.O_RDWR | nofollow, dir_fd=parent.fd)
            with os.fdopen(fd, "r+b") as handle:
                raw = handle.read()
                try:
                    current = raw.decode("utf-8")
                except UnicodeDecodeError as error:
                    return ToolExecutionResult("", True, f"edit failed to read file: {error}")
                if old_text not in current:
                    return ToolExecutionResult("", True, "edit oldText not found in file")
                updated = current.replace(old_text, new_text, 1)
                handle.seek(0)
                handle.truncate(0)
                handle.write(updated.encode("utf-8"))
                handle.flush()
        finally:
            os.close(parent.fd)
    except OSError as error:
        return ToolExecutionResult("", True, f"edit failed to write file: {error}")
    return ToolExecutionResult(f"edited {arguments.get('path')}", False, None)


_LOCAL_EXECUTORS = {
    "bash": _run_bash,
    "read": _read_file,
    "write": _write_file,
    "edit": _edit_file,
}

_LOCAL_TOOL_FIELDS = {
    "bash": {"command", "timeout"},
    "read": {"path"},
    "write": {"path", "content"},
    "edit": {"path", "oldText", "newText"},
}


def _unknown_field_error(name: str, arguments: dict[str, Any]) -> ToolExecutionResult | None:
    allowed = _LOCAL_TOOL_FIELDS.get(name, set())
    for key in arguments:
        if key not in allowed:
            return ToolExecutionResult(
                "",
                True,
                f"Validation failed: {name} arguments contain unknown field {key}",
            )
    return None


def execute_local_tool_result(
    name: str,
    arguments: dict[str, Any],
    workspace_root: Path,
    cancel_event: threading.Event | None = None,
) -> ToolExecutionResult:
    """Execute one local tool and return bounded output plus truncation metadata."""

    executor = _LOCAL_EXECUTORS.get(name)
    if executor is None:
        return ToolExecutionResult("", True, f"unknown tool: {name}")
    checked_arguments = arguments if isinstance(arguments, dict) else {}
    unknown_error = _unknown_field_error(name, checked_arguments)
    if unknown_error is not None:
        return unknown_error
    try:
        return executor(checked_arguments, workspace_root, cancel_event)
    except Exception as error:  # noqa: BLE001 - tool errors are returned to the model
        return ToolExecutionResult("", True, f"{name} failed: {error}")


def execute_local_tool(
    name: str,
    arguments: dict[str, Any],
    workspace_root: Path,
    cancel_event: threading.Event | None = None,
) -> ToolExecutionResult:
    """Execute one local tool and return its bounded result."""

    return execute_local_tool_result(name, arguments, workspace_root, cancel_event)


def _function_tool(name: str, description: str, parameters: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": parameters,
        },
    }


@dataclass(frozen=True)
class McpTool:
    """An MCP tool whose calls are dispatched through a local bridge."""

    server: str
    tool: str
    name: str
    description: str
    parameters: dict[str, Any]
    execute: Callable[[dict[str, Any]], ToolExecutionResult]

    @property
    def canonical(self) -> str:
        return f"mcp:{self.server}/{self.tool}"

    def definition(self) -> dict[str, Any]:
        return _function_tool(self.name, self.description, self.parameters)


LOCAL_TOOL_DEFINITIONS = [
    _function_tool(
        "bash",
        "Run a shell command in the workspace.",
        {
            "type": "object",
            "properties": {
                "command": {"type": "string"},
                "timeout": {"type": "integer"},
            },
            "required": ["command"],
            "additionalProperties": False,
        },
    ),
    _function_tool(
        "read",
        "Read a UTF-8 text file inside the workspace.",
        {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
            "additionalProperties": False,
        },
    ),
    _function_tool(
        "write",
        "Write a UTF-8 text file inside the workspace.",
        {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "content": {"type": "string"},
            },
            "required": ["path", "content"],
            "additionalProperties": False,
        },
    ),
    _function_tool(
        "edit",
        "Replace a substring in a workspace file.",
        {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "oldText": {"type": "string"},
                "newText": {"type": "string"},
            },
            "required": ["path", "oldText", "newText"],
            "additionalProperties": False,
        },
    ),
]

PUBLISH_ARTIFACT_TOOL_NAME = "publish_artifact"


def tool_recovery_policy(name: str) -> str:
    if name in ("read", PUBLISH_ARTIFACT_TOOL_NAME):
        return "idempotent"
    return "requiresManualResolution"


PUBLISH_ARTIFACT_DEFINITION = _function_tool(
    PUBLISH_ARTIFACT_TOOL_NAME,
    "Publish a workspace file as an immutable artifact. Later source changes do not change it.",
    {
        "type": "object",
        "properties": {
            "path": {"type": "string", "minLength": 1, "maxLength": 4096},
            "name": {"type": "string", "minLength": 1, "maxLength": 1024},
            "mediaType": {"type": "string", "minLength": 1, "maxLength": 255},
        },
        "required": ["path"],
        "additionalProperties": False,
    },
)

# Fixed §4.5 schema: control plane parses this shape, adapters must not relax it.
CALL_AGENT_DEFINITION = _function_tool(
    "call_agent",
    "Request another Agent by configured alias; this parks until the control plane returns a result.",
    {
        "type": "object",
        "properties": {
            "agent": {"type": "string", "maxLength": 64},
            "prompt": {"type": "string", "maxLength": 32768},
            "artifacts": {
                "type": "array",
                "maxItems": 64,
                "items": {
                    "type": "object",
                    "required": ["uri"],
                    "properties": {"uri": {"type": "string"}},
                },
            },
        },
        "required": ["agent", "prompt"],
        "additionalProperties": False,
    },
)

# Fixed §4.6 schema for external event waits.
WAIT_FOR_EVENT_DEFINITION = _function_tool(
    "wait_for_event",
    "Wait for an external event or timer; this parks until the control plane returns a result.",
    {
        "type": "object",
        "oneOf": [
            {
                "properties": {
                    "source": {"const": "webhook"},
                    "key": {"type": "string", "maxLength": 200},
                },
                "required": ["source", "key"],
                "additionalProperties": False,
            },
            {
                "properties": {
                    "source": {"const": "timer"},
                    "at": {"type": "integer"},
                },
                "required": ["source", "at"],
                "additionalProperties": False,
            },
        ],
    },
)


def build_tool_definitions(durable_pending: bool) -> list[dict[str, Any]]:
    tools = [item for item in LOCAL_TOOL_DEFINITIONS if item["function"]["name"] in _LOCAL_EXECUTORS]
    tools.append(PUBLISH_ARTIFACT_DEFINITION)
    if durable_pending:
        tools.append(CALL_AGENT_DEFINITION)
        tools.append(WAIT_FOR_EVENT_DEFINITION)
    return tools


def pending_size_error(kind: str, arguments: dict[str, Any]) -> str | None:
    try:
        serialized = json_dumps_compact(arguments)
    except (TypeError, ValueError):
        serialized = json.dumps(arguments, ensure_ascii=False, separators=(",", ":"))
    if utf8_len(serialized) > pending_arguments_max_bytes(kind):
        return "arguments_too_large: pending arguments exceed the protocol bound"
    return None


def validate_call_agent(arguments: dict[str, Any]) -> ToolArgumentValidation:
    if not isinstance(arguments, dict):
        return ToolArgumentValidation(None, "Validation failed: call_agent arguments must be an object")
    allowed = {"agent", "prompt", "artifacts"}
    unknown = [key for key in arguments if key not in allowed]
    if unknown:
        return ToolArgumentValidation(
            None,
            f"Validation failed: unknown call_agent field {unknown[0]}",
        )
    agent = arguments.get("agent")
    prompt = arguments.get("prompt")
    if not isinstance(agent, str) or agent == "" or len(agent) > 64:
        return ToolArgumentValidation(
            None,
            "Validation failed: call_agent.agent must be a non-empty string up to 64 characters",
        )
    if not isinstance(prompt, str) or len(prompt) > 32768:
        return ToolArgumentValidation(
            None,
            "Validation failed: call_agent.prompt must be a string up to 32768 characters",
        )
    normalized: dict[str, Any] = {"agent": agent, "prompt": prompt}
    if "artifacts" in arguments:
        checked, error = normalize_call_agent_arguments(arguments)
        if error is not None:
            return ToolArgumentValidation(None, f"invalid_artifacts: {error}")
        assert checked is not None
        normalized["artifacts"] = checked.get("artifacts", [])
    return ToolArgumentValidation(normalized, None)


def validate_wait_for_event(arguments: dict[str, Any]) -> ToolArgumentValidation:
    if not isinstance(arguments, dict):
        return ToolArgumentValidation(
            None,
            "Validation failed: wait_for_event arguments must be an object",
        )
    source = arguments.get("source")
    if source == "webhook":
        if set(arguments) != {"source", "key"}:
            return ToolArgumentValidation(
                None,
                "Validation failed: wait_for_event webhook requires only source and key",
            )
        key = arguments.get("key")
        if not isinstance(key, str) or key == "" or len(key) > 200:
            return ToolArgumentValidation(
                None,
                "Validation failed: wait_for_event.key must be a non-empty string up to 200 characters",
            )
        return ToolArgumentValidation({"source": "webhook", "key": key}, None)
    if source == "timer":
        if set(arguments) != {"source", "at"}:
            return ToolArgumentValidation(
                None,
                "Validation failed: wait_for_event timer requires only source and at",
            )
        at = arguments.get("at")
        if isinstance(at, bool) or not isinstance(at, int):
            return ToolArgumentValidation(
                None,
                "Validation failed: wait_for_event.at must be an integer epoch ms",
            )
        return ToolArgumentValidation({"source": "timer", "at": at}, None)
    return ToolArgumentValidation(
        None,
        "Validation failed: wait_for_event.source must be webhook or timer",
    )
