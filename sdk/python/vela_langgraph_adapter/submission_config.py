"""Read the materialized config for a new verify-mode admission."""

from __future__ import annotations

import hashlib
import os
import re
import stat
from pathlib import Path

from vela_runtime_sdk.errors import HttpError
from vela_runtime_sdk.protocol import json_loads_strict

_DIGEST = re.compile(r"sha256:([0-9a-f]{64})")
_MAX_CONFIG_BYTES = 128 * 1024
CONFIG_APPLICATION_VERSION = 1


def config_system_texts(data: bytes, application_version: int | None = None) -> list[str]:
    config = json_loads_strict(data.decode("utf-8"))
    if not isinstance(config, dict):
        raise ValueError("config must be an object")
    texts = []
    for name in ("instructions", "prompt"):
        value = config.get(name, "")
        if not isinstance(value, str):
            raise ValueError("invalid config text")
        value.encode("utf-8")
        if value:
            texts.append(value)
    if texts and application_version == CONFIG_APPLICATION_VERSION:
        return ["\n\n".join(texts)]
    return texts


def _open_nonblocking(path: str, flags: int) -> int:
    return os.open(path, flags | getattr(os, "O_NONBLOCK", 0))


def load_config_snapshot(config_dir: Path, digest: str) -> bytes:
    match = _DIGEST.fullmatch(digest) if isinstance(digest, str) else None
    if match is None:
        raise HttpError(400, "invalid config")
    hex_digest = match[1]
    path = config_dir / "revisions" / f"sha256-{hex_digest}" / "config.json"
    try:
        with open(path, "rb", opener=_open_nonblocking) as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise ValueError("config is not a regular file")
            data = stream.read(_MAX_CONFIG_BYTES + 1)
        if len(data) > _MAX_CONFIG_BYTES or hashlib.sha256(data).hexdigest() != hex_digest:
            raise ValueError("config digest mismatch")
        config_system_texts(data)
    except (OSError, ValueError, RecursionError):
        raise HttpError(409, "config mismatch") from None
    return data
