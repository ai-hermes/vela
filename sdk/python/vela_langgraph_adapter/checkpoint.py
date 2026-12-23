"""LangGraph checkpointer backed by the SDK :class:`StateStore`.

``InMemorySaver`` owns the LangGraph checkpoint serialization logic; this
subclass persists one ``StateStore`` key per thread (O(thread state) per put,
not O(all threads' history)) and prunes each thread to the latest
``MAX_CHECKPOINTS_PER_THREAD`` checkpoints plus only the writes/blobs those
checkpoints reference. That keeps ``interrupt()`` checkpoints and pending graph
state bounded and able to survive process restarts without a separate database.
"""

from __future__ import annotations

import base64
import threading
from typing import Any, Iterator

from langgraph.checkpoint.base import CheckpointTuple
from langgraph.checkpoint.memory import InMemorySaver
from langchain_core.runnables import RunnableConfig

from vela_runtime_sdk.store import StateStore

_NAMESPACE = "langgraph_checkpoints"
MAX_CHECKPOINTS_PER_THREAD = 32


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
        for thread_id in list(self.storage.keys()):
            self._prune_thread_locked(thread_id)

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

    @staticmethod
    def _matches_thread(value: Any, target: str) -> bool:
        return str(value) == target

    def _snapshot_thread(self, thread_id: Any) -> dict[str, Any] | None:
        target = str(thread_id)
        data: dict[str, Any] = {"storage": {}, "writes": [], "blobs": []}
        for stored_thread, namespaces in self.storage.items():
            if not self._matches_thread(stored_thread, target):
                continue
            for checkpoint_ns, checkpoints in namespaces.items():
                if not checkpoints:
                    continue
                data["storage"][str(checkpoint_ns)] = {
                    str(checkpoint_id): [
                        _encode_typed(saved[0]),
                        _encode_typed(saved[1]),
                        saved[2],
                    ]
                    for checkpoint_id, saved in checkpoints.items()
                }
        for (thread, checkpoint_ns, checkpoint_id), inner in self.writes.items():
            if not self._matches_thread(thread, target):
                continue
            for (task_id_key, idx), (task_id, channel, typed, task_path) in inner.items():
                data["writes"].append(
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
            if not self._matches_thread(thread, target):
                continue
            data["blobs"].append(
                [thread, checkpoint_ns, channel, version, _encode_typed(typed)]
            )
        if not data["storage"] and not data["writes"] and not data["blobs"]:
            return None
        return data

    def _persist_thread(self, thread_id: Any) -> None:
        data = self._snapshot_thread(thread_id)
        key = str(thread_id)
        if data is None:
            self._store.delete(self._namespace, key)
        else:
            self._store.put(self._namespace, key, data)

    def _prune_thread_locked(self, thread_id: Any) -> None:
        target = str(thread_id)
        storage_keys = [
            key for key in list(self.storage.keys()) if self._matches_thread(key, target)
        ]
        kept_checkpoints: set[tuple[str, str]] = set()
        referenced_versions: dict[tuple[str, str], set[str]] = {}
        for storage_key in storage_keys:
            namespaces = self.storage.get(storage_key)
            if not namespaces:
                continue
            for checkpoint_ns, checkpoints in list(namespaces.items()):
                if len(checkpoints) > MAX_CHECKPOINTS_PER_THREAD:
                    keep_ids = set(
                        sorted(checkpoints.keys(), reverse=True)[:MAX_CHECKPOINTS_PER_THREAD]
                    )
                    for checkpoint_id in list(checkpoints.keys()):
                        if checkpoint_id not in keep_ids:
                            del checkpoints[checkpoint_id]
                for checkpoint_id, saved in checkpoints.items():
                    kept_checkpoints.add((str(checkpoint_ns), str(checkpoint_id)))
                    try:
                        checkpoint = self.serde.loads_typed(saved[0])
                    except Exception:
                        continue
                    versions = checkpoint.get("channel_versions") if isinstance(checkpoint, dict) else None
                    if isinstance(versions, dict):
                        for channel, version in versions.items():
                            referenced_versions.setdefault(
                                (str(checkpoint_ns), str(channel)), set()
                            ).add(str(version))
                if not checkpoints:
                    del namespaces[checkpoint_ns]
            if not namespaces:
                self.storage.pop(storage_key, None)
        for key in list(self.writes.keys()):
            if self._matches_thread(key[0], target) and (
                str(key[1]),
                str(key[2]),
            ) not in kept_checkpoints:
                del self.writes[key]
        for key in list(self.blobs.keys()):
            if not self._matches_thread(key[0], target):
                continue
            _, checkpoint_ns, channel, version = key
            if str(version) not in referenced_versions.get(
                (str(checkpoint_ns), str(channel)), set()
            ):
                del self.blobs[key]

    def delete_thread(self, thread_id: str) -> None:
        target = str(thread_id)
        with self._sync_lock:
            super().delete_thread(thread_id)
            for key in [
                key for key in list(self.storage.keys()) if self._matches_thread(key, target)
            ]:
                self.storage.pop(key, None)
            for key in [
                key for key in list(self.writes.keys()) if self._matches_thread(key[0], target)
            ]:
                del self.writes[key]
            for key in [
                key for key in list(self.blobs.keys()) if self._matches_thread(key[0], target)
            ]:
                del self.blobs[key]
            for key in [
                key for key in list(self.transcripts.keys()) if self._matches_thread(key[0], target)
            ]:
                del self.transcripts[key]
            for key in [
                key
                for key in list(self.transcript_entries.keys())
                if self._matches_thread(key[0], target)
            ]:
                del self.transcript_entries[key]
            self._persist_thread(thread_id)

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
            thread_id = config["configurable"]["thread_id"]
            self._prune_thread_locked(thread_id)
            self._persist_thread(thread_id)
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
            self._persist_thread(config["configurable"]["thread_id"])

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
