"""Resolve a verified revision's tool rules against the local dispatch registry."""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from typing import Any, TypedDict

from vela_runtime_sdk.protocol import json_loads_strict

_SEGMENT = r"[A-Za-z0-9][A-Za-z0-9_-]*"
_SERVER = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
PROVIDER_NAME = re.compile(_SEGMENT)
MCP_NAME = re.compile(rf"mcp:{_SERVER}/{_SEGMENT}")
_SELECTOR = re.compile(rf"(?:{_SEGMENT}|mcp:{_SERVER}/(?:{_SEGMENT}|\*))")


class ToolPolicy(TypedDict):
    allowed: dict[str, str]
    approvals: list[str]


class InvalidToolPolicy(ValueError):
    """The error message is a fixed field path safe to log."""


def _rules(
    config: dict[str, Any], section: str, field: str, limit: int, *, wildcard: bool = False,
) -> set[str] | None:
    obj = config.get(section, {})
    if not isinstance(obj, dict):
        raise InvalidToolPolicy(section)
    size = len(json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8", "backslashreplace"))
    if size > limit:
        raise InvalidToolPolicy(section)
    if field not in obj:
        return None
    entries = obj[field]
    path = f"{section}.{field}"
    if not isinstance(entries, list) or len(entries) > 64:
        raise InvalidToolPolicy(path)
    names: set[str] = set()
    for name in entries:
        if (
            not isinstance(name, str) or len(name) > 128 or not _SELECTOR.fullmatch(name)
            or (not wildcard and name.endswith("/*")) or name in names
        ):
            raise InvalidToolPolicy(path)
        names.add(name)
    return names


def resolve_tool_policy(
    data: bytes, registry: Mapping[str, str], env_approvals: frozenset[str],
) -> ToolPolicy:
    config = json_loads_strict(data.decode("utf-8"))
    allow = _rules(config, "toolConfig", "allow", 16 << 10, wildcard=True)
    deny = _rules(config, "toolConfig", "deny", 16 << 10, wildcard=True) or set()
    approvals = _rules(config, "approvalConfig", "tools", 8 << 10) or set()
    if allow is not None and allow & deny:
        raise InvalidToolPolicy("toolConfig.deny")

    allowed = {}
    required = []
    for name, canonical in registry.items():
        selectors = {name, canonical}
        if canonical.startswith("mcp:"):
            selectors.add(canonical.split("/", 1)[0] + "/*")
        if (allow is None or allow & selectors) and not deny & selectors:
            allowed[name] = canonical
            if name in env_approvals or name in approvals or canonical in approvals:
                required.append(name)
    return {"allowed": allowed, "approvals": required}


def permits(policy: ToolPolicy, registry: Mapping[str, str], name: str) -> bool:
    return name in registry and policy["allowed"].get(name) == registry[name]
