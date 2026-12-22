"""LangGraph checkpointer backed by the SDK :class:`StateStore`.

``InMemorySaver`` owns the LangGraph checkpoint serialization logic; this
subclass snapshots its internal typed-byte storage into ``StateStore`` after
every ``put``/``put_writes`` and reloads it when a new adapter process opens the
same state directory. That makes ``interrupt()`` checkpoints and pending graph
state survive process restarts without a separate database.
"""

from __future__ import annotations

import base64
import threading
from collections import defaultdict
from typing import Any, Iterator

from langgraph.checkpoint.base import CheckpointTuple
from langgraph.checkpoint.memory import InMemorySaver
from langchain_core.runnables import RunnableConfig

from vela_runtime_sdk.store import StateStore

_NAMESPACE = "langgraph_checkpoints"


def _encode_typed(value: tuple[str, bytes]) -> list[Any]:
    return [value[0], base64.b64encode(value[1]).decode("ascii")]


def _decode_typed(value: list[Any]) -> tuple[str, bytes]:
    return (str(value[0]), base64.b64decode(str(value[1]).encode("ascii")))


class StateStoreCheckpointSaver(InMemorySaver):
    """Persist LangGraph checkpoints in a Vela SDK ``StateStore``."""

    def __init__(self, store: StateStore, namespace: str = _NAMESPACE) -> None:
        super().__init__()
        self._store = store
        self._namespace = namespace
        self._sync_lock = threading.RLock()
        self._load()

    def _load(self) -> None:
        with self._sync_lock:
            stored = self._store.list(self._namespace)
        for thread_id, data in stored.items():
            if not isinstance(data, dict):
                continue
            storage = data.get("storage")
            if isinstance(storage, dict):
                for checkpoint_ns, checkpoints in storage.items():
                    if not isinstance(checkpoints, dict):
                        continue
                    for checkpoint_id, entry in checkpoints.items():
                        if not isinstance(entry, list) or len(entry) < 3:
                            continue
                        self.storage[thread_id][checkpoint_ns][checkpoint_id] = (
                            _decode_typed(entry[0]),
                            _decode_typed(entry[1]),
                            entry[2],
                        )
            for entry in data.get("writes", []):
                if not isinstance(entry, list) or len(entry) != 9:
                    continue
                (
                    thread,
                    checkpoint_ns,
                    checkpoint_id,
                    task_id_key,
                    idx,
                    task_id,
                    channel,
                    typed,
                    task_path,
                ) = entry
                self.writes[(thread, checkpoint_ns, checkpoint_id)][(task_id_key, idx)] = (
                    task_id,
                    channel,
                    _decode_typed(typed),
                    task_path,
                )
            for entry in data.get("blobs", []):
                if not isinstance(entry, list) or len(entry) != 5:
                    continue
                thread, checkpoint_ns, channel, version, typed = entry
                self.blobs[(thread, checkpoint_ns, channel, version)] = _decode_typed(typed)

    def _snapshot(self) -> dict[str, dict[str, Any]]:
        by_thread: dict[str, dict[str, Any]] = {}
        for thread_id, namespaces in self.storage.items():
            thread_entry = by_thread.setdefault(
                str(thread_id), {"storage": {}, "writes": [], "blobs": []}
            )
            for checkpoint_ns, checkpoints in namespaces.items():
                thread_entry["storage"][checkpoint_ns] = {
                    checkpoint_id: [
                        _encode_typed(saved[0]),
                        _encode_typed(saved[1]),
                        saved[2],
                    ]
                    for checkpoint_id, saved in checkpoints.items()
                }
        for (thread, checkpoint_ns, checkpoint_id), inner in self.writes.items():
            thread_entry = by_thread.setdefault(
                str(thread), {"storage": {}, "writes": [], "blobs": []}
            )
            for (task_id_key, idx), (task_id, channel, typed, task_path) in inner.items():
                thread_entry["writes"].append(
                    [
                        thread,
                        checkpoint_ns,
                        checkpoint_id,
                        task_id_key,
                        idx,
                        task_id,
                        channel,
                        _encode_typed(typed),
                        task_path,
                    ]
                )
        for (thread, checkpoint_ns, channel, version), typed in self.blobs.items():
            thread_entry = by_thread.setdefault(
                str(thread), {"storage": {}, "writes": [], "blobs": []}
            )
            thread_entry["blobs"].append(
                [thread, checkpoint_ns, channel, version, _encode_typed(typed)]
            )
        return by_thread

    def _persist(self) -> None:
        with self._sync_lock:
            snapshot = self._snapshot()
            for thread_id, data in snapshot.items():
                self._store.put(self._namespace, thread_id, data)

    def get_tuple(self, config: RunnableConfig) -> CheckpointTuple | None:
        with self._sync_lock:
            return super().get_tuple(config)

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Any,
        metadata: Any,
        new_versions: Any,
    ) -> RunnableConfig:
        with self._sync_lock:
            result = super().put(config, checkpoint, metadata, new_versions)
            self._persist()
            return result

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Any,
        task_id: str,
        task_path: str = "",
    ) -> None:
        with self._sync_lock:
            super().put_writes(config, writes, task_id, task_path)
            self._persist()

    def list(
        self,
        config: RunnableConfig | None,
        *,
        filter: dict[str, Any] | None = None,
        before: RunnableConfig | None = None,
        limit: int | None = None,
    ) -> Iterator[CheckpointTuple]:
        with self._sync_lock:
            items = list(super().list(config, filter=filter, before=before, limit=limit))
        yield from items
