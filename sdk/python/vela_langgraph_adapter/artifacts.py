"""Submission-scoped artifact metadata and replay-safe publication."""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Mapping

from vela_runtime_sdk.artifacts import (
    ARTIFACT_DIGEST_PATTERN,
    ARTIFACT_ID_PATTERN,
    ArtifactStorageError,
    ArtifactStore,
    artifact_root,
    infer_media_type,
    validate_artifact_name,
    validate_media_type,
)
from vela_runtime_sdk.protocol import ARTIFACTS_MAX_ITEMS, json_dumps_compact
from vela_runtime_sdk.store import StateStore

from .config import LangGraphConfig
from .tools import (
    ToolExecutionResult,
    _open_parent_dir,
    _resolve_workspace_path,
)

ARTIFACTS_NAMESPACE = "artifacts"
_INVOCATION_KEY_MAX_CHARS = 4096


def _public_result(record: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "artifactId": record["artifactId"],
        "name": record["name"],
        "mediaType": record["mediaType"],
        "size": record["size"],
        "digest": record["digest"],
    }


class ArtifactPublisher:
    """Persist metadata in ``StateStore`` and bytes in the private artifact tree."""

    def __init__(self, config: LangGraphConfig, store: StateStore) -> None:
        self._config = config
        self._store = store
        self._store_path = ArtifactStore(
            artifact_root(config.workspace_root, config.artifact_dir),
            workspace_root=config.workspace_root,
        )
        self._lock = threading.RLock()

    def _records(self, submission_id: int) -> list[dict[str, Any]]:
        value = self._store.get(ARTIFACTS_NAMESPACE, str(submission_id))
        if value is None:
            return []
        if not isinstance(value, list):
            raise ArtifactStorageError("invalid_artifact_metadata: expected an array")
        if len(value) > ARTIFACTS_MAX_ITEMS:
            raise ArtifactStorageError("invalid_artifact_metadata: too many artifact records")
        records: list[dict[str, Any]] = []
        for item in value:
            if not isinstance(item, dict):
                raise ArtifactStorageError("invalid_artifact_metadata: expected objects")
            artifact_id = item.get("artifactId")
            invocation_key = item.get("invocationKey")
            file = item.get("file")
            size = item.get("size")
            digest = item.get("digest")
            created_at = item.get("createdAt")
            if (
                not isinstance(artifact_id, str)
                or ARTIFACT_ID_PATTERN.fullmatch(artifact_id) is None
                or not isinstance(invocation_key, str)
                or not invocation_key
                or len(invocation_key) > _INVOCATION_KEY_MAX_CHARS
                or not isinstance(file, str)
                or file != f"{submission_id}/{artifact_id}"
                or isinstance(size, bool)
                or not isinstance(size, int)
                or size < 0
                or not isinstance(digest, str)
                or ARTIFACT_DIGEST_PATTERN.fullmatch(digest) is None
                or isinstance(created_at, bool)
                or not isinstance(created_at, int)
                or created_at < 0
            ):
                raise ArtifactStorageError("invalid_artifact_metadata: invalid artifact record")
            validate_artifact_name(item.get("name"))
            validate_media_type(item.get("mediaType"))
            records.append(dict(item))
        return records

    def refs(self, submission_id: int) -> list[dict[str, Any]]:
        with self._lock:
            return [
                {
                    "uri": f"vela-runtime-artifact:{record['artifactId']}",
                    "name": record["name"],
                    "mediaType": record["mediaType"],
                    "size": record["size"],
                    "digest": record["digest"],
                }
                for record in self._records(submission_id)
            ]

    def candidate_submission_ids(self) -> list[int]:
        with self._lock:
            return self._store_path.submission_ids()

    def publish(
        self,
        submission_id: int,
        call_id: str,
        arguments: Mapping[str, Any],
    ) -> ToolExecutionResult:
        """Publish once per stable ``(submissionId, callId)`` tool invocation."""

        with self._lock:
            invocation_key = f"{submission_id}:{call_id}"
            records = self._records(submission_id)
            replay = next(
                (record for record in records if record["invocationKey"] == invocation_key),
                None,
            )
            if replay is not None:
                self._remove_temporary_files_quietly(submission_id)
                return ToolExecutionResult(json_dumps_compact(_public_result(replay)))

            allowed = {"path", "name", "mediaType"}
            unknown = [key for key in arguments if key not in allowed]
            if unknown:
                return ToolExecutionResult(
                    "",
                    True,
                    f"Validation failed: publish_artifact arguments contain unknown field {unknown[0]}",
                )
            raw_path = arguments.get("path")
            if not isinstance(raw_path, str) or raw_path == "":
                return ToolExecutionResult("", True, "invalid_path: path must be a non-empty string")
            if Path(raw_path).is_absolute():
                return ToolExecutionResult(
                    "",
                    True,
                    "invalid_path: path must be relative to the workspace root",
                )
            if "name" in arguments and not isinstance(arguments["name"], str):
                return ToolExecutionResult("", True, "invalid_name: name must be a string")
            if "mediaType" in arguments and not isinstance(arguments["mediaType"], str):
                return ToolExecutionResult("", True, "invalid_media_type: mediaType must be a string")
            if len(records) >= ARTIFACTS_MAX_ITEMS:
                return ToolExecutionResult(
                    "",
                    True,
                    "too_many_artifacts: a submission may publish at most 64 artifacts",
                )
            existing_bytes = sum(int(record["size"]) for record in records)
            if existing_bytes >= self._config.artifact_max_total_bytes:
                return ToolExecutionResult(
                    "",
                    True,
                    "artifact_total_too_large: the submission byte limit is full",
                )
            max_bytes = min(
                self._config.artifact_max_bytes,
                self._config.artifact_max_total_bytes - existing_bytes,
            )
            try:
                workspace = _resolve_workspace_path(self._config.workspace_root, raw_path)
                name = validate_artifact_name(
                    arguments["name"] if "name" in arguments else workspace.target.name
                )
                media_type = validate_media_type(
                    arguments["mediaType"] if "mediaType" in arguments else infer_media_type(name)
                )
            except (ArtifactStorageError, ValueError, OSError) as error:
                message = str(error)
                if "escapes the workspace" in message:
                    message = f"path_outside_workspace: {message}"
                return ToolExecutionResult("", True, message)

            artifact_id = "art_" + hashlib.sha256(invocation_key.encode("utf-8")).hexdigest()[:32]
            if any(record["artifactId"] == artifact_id for record in records):
                return ToolExecutionResult("", True, "artifact_id_conflict: artifact id collision")
            nofollow = getattr(os, "O_NOFOLLOW", 0)
            nonblocking = getattr(os, "O_NONBLOCK", 0)
            source_fd: int | None = None
            try:
                parent = _open_parent_dir(workspace, create_dirs=False)
                try:
                    source_fd = os.open(
                        parent.name,
                        os.O_RDONLY | nofollow | nonblocking,
                        dir_fd=parent.fd,
                    )
                finally:
                    os.close(parent.fd)
                published = self._store_path.publish(
                    source_fd,
                    submission_id=submission_id,
                    artifact_id=artifact_id,
                    max_bytes=max_bytes,
                )
            except ArtifactStorageError as error:
                if str(error).startswith("artifact_too_large:") and max_bytes < self._config.artifact_max_bytes:
                    return ToolExecutionResult(
                        "",
                        True,
                        f"artifact_total_too_large: artifact exceeds the remaining {max_bytes}-byte limit",
                    )
                return ToolExecutionResult("", True, str(error))
            except (OSError, ValueError) as error:
                return ToolExecutionResult("", True, f"artifact_publish_failed: {error}")
            finally:
                if source_fd is not None:
                    os.close(source_fd)

            record: dict[str, Any] = {
                "artifactId": artifact_id,
                "invocationKey": invocation_key,
                "name": name,
                "mediaType": media_type,
                "size": published.size,
                "digest": published.digest,
                "file": published.file,
                "createdAt": _now_milliseconds(),
            }

            def commit(previous: Any) -> list[dict[str, Any]]:
                if previous is None:
                    committed: list[dict[str, Any]] = []
                else:
                    if not isinstance(previous, list):
                        raise ArtifactStorageError("invalid_artifact_metadata: expected an array")
                    committed = [dict(item) for item in previous if isinstance(item, dict)]
                existing = next(
                    (
                        item
                        for item in committed
                        if item.get("invocationKey") == invocation_key
                    ),
                    None,
                )
                if existing is not None:
                    return committed
                committed.append(record)
                return committed

            try:
                committed_records = self._store.update(
                    ARTIFACTS_NAMESPACE,
                    str(submission_id),
                    commit,
                )
            except BaseException:
                self._store_path.remove(submission_id, artifact_id)
                raise
            committed = next(
                item
                for item in committed_records
                if item.get("invocationKey") == invocation_key
            )
            self._remove_temporary_files_quietly(submission_id)
            return ToolExecutionResult(json_dumps_compact(_public_result(committed)))

    def content(
        self,
        submission_id: int,
        artifact_id: str,
    ) -> tuple[dict[str, Any], Any] | None:
        with self._lock:
            if ARTIFACT_ID_PATTERN.fullmatch(artifact_id) is None:
                return None
            record = next(
                (
                    item
                    for item in self._records(submission_id)
                    if item["artifactId"] == artifact_id
                ),
                None,
            )
            if record is None:
                return None
            opened = self._store_path.open(str(record["file"]))
            if opened is None:
                return None
            if opened.size != record["size"]:
                opened.stream.close()
                raise ArtifactStorageError("artifact_unavailable: content size does not match metadata")
            return record, opened

    def cleanup(self, submission_id: int) -> None:
        """Remove only published local files; keep metadata for GET and replay."""

        with self._lock:
            for record in self._records(submission_id):
                self._store_path.remove(submission_id, record["artifactId"])

    def _remove_temporary_files_quietly(self, submission_id: int) -> None:
        try:
            self._store_path.remove_temporary_files(submission_id)
        except OSError:
            # Crash leftovers are unreferenced and cannot replace committed bytes.
            pass


def _now_milliseconds() -> int:
    return time.time_ns() // 1_000_000
