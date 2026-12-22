"""Local tools, protocol tool schemas and argument validation for LangGraph.

Tools are confined to the configured workspace for ``read``/``write``/``edit``;
``bash`` runs with a sanitized environment and a bounded timeout. ``call_agent``
and ``wait_for_event`` never execute network calls: they only validate the fixed
protocol schemas and park through ``interrupt()``.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
from pathlib import Path
from typing import Any

from vela_runtime_sdk.protocol import (
    json_dumps_compact,
    normalize_call_agent_arguments,
    pending_arguments_max_bytes,
    utf8_len,
)

DEFAULT_BASH_TIMEOUT_SECONDS = 120
MAX_BASH_TIMEOUT_SECONDS = 600

_SAFE_ENV_KEYS = (
    "PATH",
    "HOME",
    "LANG",
    "LC_ALL",
    "LC_MESSAGES",
    "TZ",
    "TERM",
    "USER",
    "SHELL",
    "TMPDIR",
    "SYSTEMROOT",
    "WINDIR",
)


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


def _within_workspace(root: Path, raw_path: Any) -> Path:
    if not isinstance(raw_path, str) or raw_path.strip() == "":
        raise ValueError("path must be a non-empty string")
    root_resolved = root.resolve()
    candidate = Path(raw_path)
    if not candidate.is_absolute():
        candidate = root_resolved / candidate
    resolved = candidate.resolve(strict=False)
    if not resolved.is_relative_to(root_resolved):
        raise ValueError("path escapes the workspace")
    return resolved


def normalize_bash_timeout(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return DEFAULT_BASH_TIMEOUT_SECONDS
    if value <= 0:
        return DEFAULT_BASH_TIMEOUT_SECONDS
    return min(int(value), MAX_BASH_TIMEOUT_SECONDS)


def _run_bash(arguments: dict[str, Any], workspace_root: Path) -> tuple[str, bool, str | None]:
    command = arguments.get("command")
    if not isinstance(command, str) or command == "":
        return "", True, "bash command must be a non-empty string"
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
            text=True,
            start_new_session=True,
        )
    except OSError as error:
        return "", True, f"bash failed to start: {error}"
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except OSError:
            try:
                proc.kill()
            except OSError:
                pass
        try:
            stdout, stderr = proc.communicate(timeout=2)
        except Exception:
            stdout, stderr = "", ""
        return stdout + stderr, True, f"bash timed out after {timeout}s"
    combined = (stdout or "") + (stderr or "")
    if proc.returncode != 0:
        detail = f"exit code {proc.returncode}"
        if combined:
            detail = f"{detail}: {combined.strip()}"
        return combined, True, detail
    return combined, False, None


def _read_file(arguments: dict[str, Any], workspace_root: Path) -> tuple[str, bool, str | None]:
    try:
        target = _within_workspace(workspace_root, arguments.get("path"))
    except ValueError as error:
        return "", True, str(error)
    try:
        return target.read_text(encoding="utf-8", errors="replace"), False, None
    except OSError as error:
        return "", True, f"read failed: {error}"


def _write_file(arguments: dict[str, Any], workspace_root: Path) -> tuple[str, bool, str | None]:
    try:
        target = _within_workspace(workspace_root, arguments.get("path"))
    except ValueError as error:
        return "", True, str(error)
    content = arguments.get("content")
    if not isinstance(content, str):
        return "", True, "write content must be a string"
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
    except OSError as error:
        return "", True, f"write failed: {error}"
    return f"wrote {len(content.encode('utf-8'))} bytes to {arguments.get('path')}", False, None


def _edit_file(arguments: dict[str, Any], workspace_root: Path) -> tuple[str, bool, str | None]:
    try:
        target = _within_workspace(workspace_root, arguments.get("path"))
    except ValueError as error:
        return "", True, str(error)
    old_text = arguments.get("oldText", arguments.get("old_string"))
    new_text = arguments.get("newText", arguments.get("new_string"))
    if not isinstance(old_text, str) or old_text == "":
        return "", True, "edit oldText must be a non-empty string"
    if not isinstance(new_text, str):
        return "", True, "edit newText must be a string"
    try:
        current = target.read_text(encoding="utf-8")
    except OSError as error:
        return "", True, f"edit failed to read file: {error}"
    if old_text not in current:
        return "", True, "edit oldText not found in file"
    updated = current.replace(old_text, new_text, 1)
    try:
        target.write_text(updated, encoding="utf-8")
    except OSError as error:
        return "", True, f"edit failed to write file: {error}"
    return f"edited {arguments.get('path')}", False, None


_LOCAL_EXECUTORS = {
    "bash": _run_bash,
    "read": _read_file,
    "write": _write_file,
    "edit": _edit_file,
}


def execute_local_tool(
    name: str,
    arguments: dict[str, Any],
    workspace_root: Path,
) -> tuple[str, bool, str | None]:
    """Execute one local tool. Returns ``(output_text, is_error, error_text)``."""

    executor = _LOCAL_EXECUTORS.get(name)
    if executor is None:
        return "", True, f"unknown tool: {name}"
    try:
        return executor(arguments if isinstance(arguments, dict) else {}, workspace_root)
    except Exception as error:  # noqa: BLE001 - tool errors are returned to the model
        return "", True, f"{name} failed: {error}"


def _function_tool(name: str, description: str, parameters: dict[str, Any]) -> dict[str, Any]:
    return {
        "type": "function",
        "function": {
            "name": name,
            "description": description,
            "parameters": parameters,
        },
    }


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
    tools = list(LOCAL_TOOL_DEFINITIONS)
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


def validate_call_agent(arguments: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(arguments, dict):
        return None, "Validation failed: call_agent arguments must be an object"
    allowed = {"agent", "prompt", "artifacts"}
    unknown = [key for key in arguments if key not in allowed]
    if unknown:
        return None, f"Validation failed: unknown call_agent field {unknown[0]}"
    agent = arguments.get("agent")
    prompt = arguments.get("prompt")
    if not isinstance(agent, str) or agent == "" or len(agent) > 64:
        return None, "Validation failed: call_agent.agent must be a non-empty string up to 64 characters"
    if not isinstance(prompt, str) or len(prompt) > 32768:
        return None, "Validation failed: call_agent.prompt must be a string up to 32768 characters"
    normalized: dict[str, Any] = {"agent": agent, "prompt": prompt}
    if "artifacts" in arguments:
        checked, error = normalize_call_agent_arguments(arguments)
        if error is not None:
            return None, f"invalid_artifacts: {error}"
        assert checked is not None
        normalized["artifacts"] = checked.get("artifacts", [])
    return normalized, None


def validate_wait_for_event(arguments: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(arguments, dict):
        return None, "Validation failed: wait_for_event arguments must be an object"
    source = arguments.get("source")
    if source == "webhook":
        if set(arguments) != {"source", "key"}:
            return None, "Validation failed: wait_for_event webhook requires only source and key"
        key = arguments.get("key")
        if not isinstance(key, str) or key == "" or len(key) > 200:
            return None, "Validation failed: wait_for_event.key must be a non-empty string up to 200 characters"
        return {"source": "webhook", "key": key}, None
    if source == "timer":
        if set(arguments) != {"source", "at"}:
            return None, "Validation failed: wait_for_event timer requires only source and at"
        at = arguments.get("at")
        if isinstance(at, bool) or not isinstance(at, int):
            return None, "Validation failed: wait_for_event.at must be an integer epoch ms"
        return {"source": "timer", "at": at}, None
    return None, "Validation failed: wait_for_event.source must be webhook or timer"
