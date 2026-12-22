"""Thread-safe pluggable state stores for submission state and checkpoints.

Adapters use a :class:`StateStore` for submission idempotency, status, retained
records and durable checkpoints. Two implementations ship with the SDK:

- :class:`MemoryStateStore` — process-local, for tests and ephemeral adapters.
- :class:`FileStateStore` — one JSON file per key under a root directory, written
  via temp-file + ``fsync`` + ``os.replace`` so readers never observe a partial file.

Keys are opaque strings. The file backend encodes keys with base64url, so arbitrary
request ids / idempotency keys can never escape their namespace directory; namespaces
are restricted to a safe path segment. Neither backend logs values.
"""

from __future__ import annotations

import base64
import binascii
import copy
import json
import os
import re
import tempfile
import threading
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Callable, Iterator, Optional

_NAMESPACE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
_MAX_KEY_BYTES = 1024
_CHECKPOINT_NAMESPACE = "checkpoints"

_ROOT_LOCKS_GUARD = threading.Lock()
_ROOT_LOCKS: dict[str, threading.RLock] = {}


def _validate_namespace(namespace: str) -> str:
    if not isinstance(namespace, str) or not _NAMESPACE_PATTERN.fullmatch(namespace):
        raise ValueError(
            "namespace must be 1-64 characters of [A-Za-z0-9_-] and start alphanumeric"
        )
    return namespace


def _validate_key(key: str) -> str:
    if not isinstance(key, str) or key == "":
        raise ValueError("key must be a non-empty string")
    if len(key.encode("utf-8")) > _MAX_KEY_BYTES:
        raise ValueError("key exceeds 1024 UTF-8 bytes")
    return key


def _encode_key(key: str) -> str:
    encoded = base64.urlsafe_b64encode(key.encode("utf-8")).decode("ascii")
    return encoded.rstrip("=")


def _decode_key(encoded: str) -> str:
    padded = encoded + "=" * (-len(encoded) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8")


def atomic_write_json(path: str | os.PathLike[str], value: Any) -> None:
    """Atomically replace ``path`` with ``value`` serialized as strict JSON."""

    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    data = (
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=str(target.parent),
    )
    temp_path = Path(temp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_path, target)
        try:
            dir_fd = os.open(str(target.parent), os.O_RDONLY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except OSError:
            # Directory fsync is a durability nicety, not available everywhere.
            pass
    except BaseException:
        try:
            temp_path.unlink()
        except OSError:
            pass
        raise


class StateStore(ABC):
    """Minimal durable key/value seam used by adapters.

    Implementations are thread-safe within a process. ``update`` performs an atomic
    read-modify-write under the store lock, which is the primitive idempotency
    receipts, submission counters and checkpoints build on.
    """

    def __init__(self) -> None:
        self._lock = self._make_lock()

    def _make_lock(self) -> threading.RLock:
        return threading.RLock()

    @abstractmethod
    def get(self, namespace: str, key: str) -> Any | None:
        """Return a deep copy of the stored JSON value, or ``None``."""

    @abstractmethod
    def put(self, namespace: str, key: str, value: Any) -> None:
        """Store a JSON-serializable value."""

    @abstractmethod
    def delete(self, namespace: str, key: str) -> bool:
        """Delete a key; returns ``True`` when something was removed."""

    @abstractmethod
    def list(self, namespace: str) -> dict[str, Any]:
        """Return all key/value pairs in a namespace."""

    def update(
        self,
        namespace: str,
        key: str,
        updater: Callable[[Any | None], Any],
    ) -> Any:
        """Atomically replace ``key`` with ``updater(old_value)`` and return the new value."""

        with self._lock:
            previous = self.get(namespace, key)
            updated = updater(copy.deepcopy(previous))
            self.put(namespace, key, updated)
            return copy.deepcopy(updated)

    # Convenience helpers for durable pending/interrupt checkpoints (v2 §4 / LangGraph).
    def load_checkpoint(self, submission_id: int) -> Any | None:
        return self.get(_CHECKPOINT_NAMESPACE, str(submission_id))

    def save_checkpoint(self, submission_id: int, checkpoint: Any) -> None:
        self.put(_CHECKPOINT_NAMESPACE, str(submission_id), checkpoint)

    def update_checkpoint(
        self,
        submission_id: int,
        updater: Callable[[Any | None], Any],
    ) -> Any:
        return self.update(_CHECKPOINT_NAMESPACE, str(submission_id), updater)

    def delete_checkpoint(self, submission_id: int) -> bool:
        return self.delete(_CHECKPOINT_NAMESPACE, str(submission_id))


class MemoryStateStore(StateStore):
    """In-process, thread-safe state store (deep-copied values)."""

    def __init__(self) -> None:
        super().__init__()
        self._data: dict[str, dict[str, Any]] = {}

    def get(self, namespace: str, key: str) -> Any | None:
        _validate_namespace(namespace)
        _validate_key(key)
        with self._lock:
            if key not in self._data.get(namespace, {}):
                return None
            return copy.deepcopy(self._data[namespace][key])

    def put(self, namespace: str, key: str, value: Any) -> None:
        _validate_namespace(namespace)
        _validate_key(key)
        # Round-trip through JSON so the in-memory backend has the same value
        # semantics (JSON types only) as the file backend.
        stored = json.loads(json.dumps(value, allow_nan=False))
        with self._lock:
            self._data.setdefault(namespace, {})[key] = stored

    def delete(self, namespace: str, key: str) -> bool:
        _validate_namespace(namespace)
        _validate_key(key)
        with self._lock:
            bucket = self._data.get(namespace)
            if bucket is None or key not in bucket:
                return False
            del bucket[key]
            if not bucket:
                self._data.pop(namespace, None)
            return True

    def list(self, namespace: str) -> dict[str, Any]:
        _validate_namespace(namespace)
        with self._lock:
            bucket = self._data.get(namespace, {})
            return {key: copy.deepcopy(value) for key, value in bucket.items()}


class FileStateStore(StateStore):
    """File-backed state store using atomic temp-file + rename writes.

    Layout: ``<root>/<namespace>/<base64url(key)>.json``. Values are persisted
    across adapter instances/process restarts. Locks are shared per resolved root
    inside one process so concurrent stores on the same directory serialize.
    """

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self.root = Path(root).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True)
        super().__init__()

    def _make_lock(self) -> threading.RLock:
        key = str(self.root)
        with _ROOT_LOCKS_GUARD:
            lock = _ROOT_LOCKS.get(key)
            if lock is None:
                lock = threading.RLock()
                _ROOT_LOCKS[key] = lock
            return lock

    def _namespace_dir(self, namespace: str) -> Path:
        _validate_namespace(namespace)
        directory = (self.root / namespace).resolve()
        if not directory.is_relative_to(self.root):
            raise ValueError("namespace escapes state root")
        return directory

    def _path(self, namespace: str, key: str) -> Path:
        _validate_key(key)
        directory = self._namespace_dir(namespace)
        path = (directory / f"{_encode_key(key)}.json").resolve()
        if not path.is_relative_to(self.root):
            raise ValueError("key escapes state root")
        return path

    def get(self, namespace: str, key: str) -> Any | None:
        path = self._path(namespace, key)
        with self._lock:
            try:
                text = path.read_text(encoding="utf-8")
            except FileNotFoundError:
                return None
            try:
                return json.loads(text)
            except ValueError as error:
                raise ValueError(f"{path} is corrupt: {error}") from None

    def put(self, namespace: str, key: str, value: Any) -> None:
        path = self._path(namespace, key)
        with self._lock:
            # Serialize first so a non-JSON value fails before touching the filesystem.
            json.dumps(value, allow_nan=False)
            atomic_write_json(path, value)

    def delete(self, namespace: str, key: str) -> bool:
        path = self._path(namespace, key)
        with self._lock:
            try:
                path.unlink()
                return True
            except FileNotFoundError:
                return False

    def list(self, namespace: str) -> dict[str, Any]:
        directory = self._namespace_dir(namespace)
        with self._lock:
            if not directory.is_dir():
                return {}
            out: dict[str, Any] = {}
            for entry in sorted(directory.iterdir()):
                if not entry.is_file() or entry.suffix != ".json":
                    continue
                if entry.name.startswith("."):
                    continue
                try:
                    key = _decode_key(entry.stem)
                except (ValueError, binascii.Error, UnicodeDecodeError):
                    continue
                try:
                    out[key] = json.loads(entry.read_text(encoding="utf-8"))
                except ValueError as error:
                    raise ValueError(f"{entry} is corrupt: {error}") from None
            return out


def iter_store_entries(store: StateStore, namespace: str) -> Iterator[tuple[str, Any]]:
    """Iterate ``(key, value)`` pairs in deterministic key order."""

    items = store.list(namespace)
    for key in sorted(items):
        yield key, items[key]
