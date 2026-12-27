"""Private, measured storage for files published by runtime agents.

The store owns immutable bytes only. Adapter persistence owns the metadata needed
to expose and replay a publication. This keeps artifact records outside framework
checkpoints and allows a stable tool invocation identity to repair a crash after
the copy but before the metadata commit.
"""

from __future__ import annotations

import errno
import hashlib
import os
import re
import shutil
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO

DEFAULT_ARTIFACT_MAX_BYTES = 64 * 1024 * 1024
DEFAULT_ARTIFACT_MAX_TOTAL_BYTES = 256 * 1024 * 1024
COPY_CHUNK_BYTES = 64 * 1024

ARTIFACT_ID_PATTERN = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
ARTIFACT_FILE_PATTERN = re.compile(r"^[1-9]\d*/[A-Za-z0-9_-]{1,64}$")
ARTIFACT_DIGEST_PATTERN = re.compile(r"^sha256:[0-9a-f]{64}$")
_MEDIA_TYPE_PATTERN = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*/[A-Za-z0-9][A-Za-z0-9!#$&^_.+-]*$"
)


class ArtifactStorageError(ValueError):
    """A bounded publication or private-storage failure."""


@dataclass(frozen=True)
class ArtifactPublishResult:
    size: int
    digest: str
    file: str


@dataclass
class OpenedArtifact:
    stream: BinaryIO
    size: int


def byte_limit(name: str, raw: str | None, fallback: int) -> int:
    if raw is None or raw.strip() == "":
        return fallback
    try:
        value = int(raw, 10)
    except ValueError:
        raise ValueError(f"{name} must be a positive integer number of bytes") from None
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer number of bytes")
    return value


def artifact_root(
    workspace_root: Path,
    configured: str | os.PathLike[str] | None = None,
) -> Path:
    """Return a private root outside the conversation workspace.

    Path checks here are lexical so capabilities construction remains free of
    filesystem I/O. :meth:`ArtifactStore.publish` checks the resolved roots again.
    """

    workspace = Path(os.path.abspath(workspace_root.expanduser()))
    root = Path(
        os.path.abspath(
            Path(configured).expanduser()
            if configured is not None and str(configured).strip()
            else workspace.parent / ".vela-artifacts"
        )
    )
    if root == workspace or root.is_relative_to(workspace) or workspace.is_relative_to(root):
        raise ValueError(
            "VELA_ARTIFACT_DIR must be outside the workspace and must not contain it"
        )
    return root


def validate_artifact_name(value: object) -> str:
    if not isinstance(value, str) or value == "":
        raise ArtifactStorageError("invalid_name: artifact name must be a non-empty string")
    if len(value.encode("utf-8")) > 255 or "/" in value:
        raise ArtifactStorageError(
            "invalid_name: artifact name must be at most 255 UTF-8 bytes without '/'"
        )
    if any(ord(character) < 32 or ord(character) == 127 for character in value):
        raise ArtifactStorageError("invalid_name: artifact name contains control characters")
    return value


def validate_media_type(value: object) -> str:
    if not isinstance(value, str) or len(value) > 255:
        raise ArtifactStorageError("invalid_media_type: mediaType must be a string up to 255 chars")
    if _MEDIA_TYPE_PATTERN.fullmatch(value) is None:
        raise ArtifactStorageError("invalid_media_type: mediaType must be type/subtype tokens")
    return value


def infer_media_type(name: str) -> str:
    media_types = {
        "txt": "text/plain",
        "md": "text/markdown",
        "csv": "text/csv",
        "html": "text/html",
        "htm": "text/html",
        "xml": "application/xml",
        "json": "application/json",
        "pdf": "application/pdf",
        "png": "image/png",
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "gif": "image/gif",
        "webp": "image/webp",
        "svg": "image/svg+xml",
        "zip": "application/zip",
        "gz": "application/gzip",
        "tgz": "application/gzip",
        "tar": "application/x-tar",
        "mp3": "audio/mpeg",
        "wav": "audio/wav",
        "mp4": "video/mp4",
        "webm": "video/webm",
    }
    extension = name.rsplit(".", 1)[-1].lower() if "." in name else ""
    return media_types.get(extension, "application/octet-stream")


class ArtifactStore:
    """Copy workspace files into private submission directories and read them back."""

    def __init__(self, root: Path, *, workspace_root: Path) -> None:
        self.root = Path(os.path.abspath(root.expanduser()))
        self.workspace_root = Path(os.path.abspath(workspace_root.expanduser()))

    def _check_roots(self) -> None:
        root = self.root.resolve()
        workspace = self.workspace_root.resolve()
        if root == workspace or root.is_relative_to(workspace) or workspace.is_relative_to(root):
            raise ArtifactStorageError("invalid_artifact_root: private storage overlaps the workspace")

    def _submission_dir(self, submission_id: int) -> Path:
        if isinstance(submission_id, bool) or not isinstance(submission_id, int) or submission_id <= 0:
            raise ArtifactStorageError("invalid_submission: submission id must be a positive integer")
        return self.root / str(submission_id)

    def submission_ids(self) -> list[int]:
        """Existing positive-integer submission directories, in numeric order."""

        try:
            with os.scandir(self.root) as iterator:
                entries = list(iterator)
        except FileNotFoundError:
            return []
        ids: list[int] = []
        for entry in entries:
            if not entry.is_dir(follow_symlinks=False):
                continue
            if re.fullmatch(r"[1-9][0-9]*", entry.name) is None:
                continue
            ids.append(int(entry.name))
        return sorted(ids)

    def publish(
        self,
        source_fd: int,
        *,
        submission_id: int,
        artifact_id: str,
        max_bytes: int,
    ) -> ArtifactPublishResult:
        """Stream an already-confined source descriptor into a private immutable file."""

        if ARTIFACT_ID_PATTERN.fullmatch(artifact_id) is None:
            raise ArtifactStorageError("invalid_artifact_id: invalid artifact id")
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes <= 0:
            raise ArtifactStorageError("invalid_limit: artifact byte limit must be positive")
        self._check_roots()
        directory = self._submission_dir(submission_id)
        directory.mkdir(parents=True, mode=0o700, exist_ok=True)
        final_path = directory / artifact_id
        info = os.fstat(source_fd)
        if not stat.S_ISREG(info.st_mode):
            raise ArtifactStorageError("not_a_regular_file: artifact path must name a regular file")

        fd, temp_name = tempfile.mkstemp(
            prefix=f".tmp-{artifact_id}-",
            dir=str(directory),
        )
        renamed = False
        try:
            digest = hashlib.sha256()
            size = 0
            with os.fdopen(fd, "wb") as destination:
                while True:
                    chunk = os.read(source_fd, COPY_CHUNK_BYTES)
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > max_bytes:
                        raise ArtifactStorageError(
                            f"artifact_too_large: artifact exceeds the {max_bytes}-byte limit"
                        )
                    digest.update(chunk)
                    destination.write(chunk)
                destination.flush()
                os.fsync(destination.fileno())
            os.chmod(temp_name, 0o400)
            os.replace(temp_name, final_path)
            renamed = True
            try:
                directory_fd = os.open(str(directory), os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except OSError:
                # Directory fsync is a durability nicety where unsupported.
                pass
            return ArtifactPublishResult(
                size=size,
                digest=f"sha256:{digest.hexdigest()}",
                file=f"{submission_id}/{artifact_id}",
            )
        except BaseException:
            try:
                os.unlink(temp_name)
            except FileNotFoundError:
                pass
            if renamed:
                try:
                    final_path.unlink()
                except OSError:
                    pass
            raise

    def open(self, file: str) -> OpenedArtifact | None:
        """Open a private relative location without following a final symlink."""

        if ARTIFACT_FILE_PATTERN.fullmatch(file) is None:
            raise ArtifactStorageError("invalid_artifact_file: invalid private artifact location")
        self._check_roots()
        path = self.root / file
        resolved = path.resolve()
        if not resolved.is_relative_to(self.root.resolve()):
            raise ArtifactStorageError("invalid_artifact_file: path escapes private storage")
        nofollow = getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(str(resolved), os.O_RDONLY | nofollow)
        except FileNotFoundError:
            return None
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise ArtifactStorageError("invalid_artifact_file: not a regular file")
            return OpenedArtifact(stream=os.fdopen(fd, "rb"), size=info.st_size)
        except BaseException:
            os.close(fd)
            raise

    def remove(self, submission_id: int, artifact_id: str) -> None:
        if ARTIFACT_ID_PATTERN.fullmatch(artifact_id) is None:
            return
        directory = self._submission_dir(submission_id)
        try:
            (directory / artifact_id).unlink()
        except FileNotFoundError:
            pass
        # Remove only an empty directory. Unexpected/unpublished files keep it in place.
        try:
            directory.rmdir()
        except OSError as error:
            if error.errno not in (errno.ENOENT, errno.ENOTEMPTY, errno.EEXIST):
                raise

    def remove_temporary_files(self, submission_id: int) -> None:
        directory = self._submission_dir(submission_id)
        try:
            entries = list(os.scandir(directory))
        except FileNotFoundError:
            return
        for entry in entries:
            if entry.name.startswith(".tmp-") and entry.is_file(follow_symlinks=False):
                try:
                    entry.unlink()
                except FileNotFoundError:
                    pass

    def remove_submission(self, submission_id: int) -> None:
        """Idempotently remove private bytes before submission-record deletion."""

        shutil.rmtree(self._submission_dir(submission_id), ignore_errors=True)
