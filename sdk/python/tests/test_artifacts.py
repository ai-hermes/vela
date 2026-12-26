from __future__ import annotations

import hashlib
import os
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from vela_runtime_sdk.artifacts import (
    ArtifactStorageError,
    ArtifactStore,
    artifact_root,
)
from vela_runtime_sdk.protocol import SubmissionRecord


class ArtifactStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self._temp = tempfile.TemporaryDirectory()
        self.root = Path(self._temp.name)
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.store = ArtifactStore(self.root / "private", workspace_root=self.workspace)

    def tearDown(self) -> None:
        self._temp.cleanup()

    def test_measured_copy_is_immutable_private_and_restart_safe(self) -> None:
        source = self.workspace / "report.bin"
        payload = b"measured\x00bytes\n"
        source.write_bytes(payload)
        with source.open("rb") as handle:
            published = self.store.publish(
                handle.fileno(),
                submission_id=7,
                artifact_id="art_report",
                max_bytes=64,
            )
        self.assertEqual(published.size, len(payload))
        self.assertEqual(
            published.digest,
            "sha256:" + hashlib.sha256(payload).hexdigest(),
        )
        self.assertEqual(published.file, "7/art_report")
        source.write_bytes(b"changed")
        reopened = ArtifactStore(self.root / "private", workspace_root=self.workspace)
        opened = reopened.open(published.file)
        self.assertIsNotNone(opened)
        assert opened is not None
        with opened.stream:
            self.assertEqual(opened.stream.read(), payload)
        self.assertEqual(opened.size, len(payload))
        self.assertEqual(os.stat(self.store.root / published.file).st_mode & 0o222, 0)
        self.assertFalse((self.workspace / published.file).exists())

    def test_limits_regular_files_and_unknown_content(self) -> None:
        source = self.workspace / "large.bin"
        source.write_bytes(b"too large")
        with source.open("rb") as handle:
            with self.assertRaisesRegex(ArtifactStorageError, "artifact_too_large"):
                self.store.publish(
                    handle.fileno(),
                    submission_id=8,
                    artifact_id="art_large",
                    max_bytes=3,
                )
        directory_fd = os.open(self.workspace, os.O_RDONLY)
        try:
            with self.assertRaisesRegex(ArtifactStorageError, "not_a_regular_file"):
                self.store.publish(
                    directory_fd,
                    submission_id=8,
                    artifact_id="art_directory",
                    max_bytes=3,
                )
        finally:
            os.close(directory_fd)
        self.assertIsNone(self.store.open("8/art_large"))
        with self.assertRaisesRegex(ArtifactStorageError, "invalid_artifact_file"):
            self.store.open("../escape")

    def test_cleanup_is_submission_scoped_and_idempotent(self) -> None:
        for submission_id in (9, 10):
            source = self.workspace / f"{submission_id}.bin"
            source.write_bytes(b"kept")
            with source.open("rb") as handle:
                self.store.publish(
                    handle.fileno(),
                    submission_id=submission_id,
                    artifact_id=f"art_{submission_id}",
                    max_bytes=8,
                )
        self.store.remove_temporary_files(9)
        self.store.remove_submission(9)
        self.store.remove_submission(9)
        self.assertIsNone(self.store.open("9/art_9"))
        kept = self.store.open("10/art_10")
        self.assertIsNotNone(kept)
        assert kept is not None
        with kept.stream:
            self.assertEqual(kept.stream.read(), b"kept")

    def test_remove_prunes_only_empty_submission_directories(self) -> None:
        for submission_id in (11, 12):
            source = self.workspace / f"{submission_id}.bin"
            source.write_bytes(b"published")
            with source.open("rb") as handle:
                self.store.publish(
                    handle.fileno(),
                    submission_id=submission_id,
                    artifact_id=f"art_{submission_id}",
                    max_bytes=32,
                )
        (self.store.root / "12" / "unpublished").write_bytes(b"keep")
        self.assertEqual(self.store.submission_ids(), [11, 12])
        self.store.remove(11, "art_11")
        self.store.remove(11, "art_11")
        self.assertFalse((self.store.root / "11").exists())
        self.store.remove(12, "art_12")
        self.assertEqual((self.store.root / "12" / "unpublished").read_bytes(), b"keep")
        self.assertEqual(self.store.submission_ids(), [12])

    def test_private_root_must_not_overlap_workspace(self) -> None:
        self.assertEqual(
            artifact_root(self.workspace),
            self.root / ".vela-artifacts",
        )
        for configured in (self.workspace, self.workspace / "nested", self.root):
            with self.assertRaises(ValueError):
                artifact_root(self.workspace, configured)
        with self.assertRaisesRegex(ArtifactStorageError, "overlaps"):
            ArtifactStore(self.workspace / "private", workspace_root=self.workspace).open("1/a")

    def test_submission_record_serializes_only_explicit_artifacts(self) -> None:
        record = SubmissionRecord(
            submissionId=1,
            status="done",
            artifacts=[{"uri": "vela-runtime-artifact:art_1"}],
        )
        self.assertEqual(
            record.to_dict()["artifacts"],
            [{"uri": "vela-runtime-artifact:art_1"}],
        )
        self.assertNotIn("artifacts", SubmissionRecord(1, "done").to_dict())


if __name__ == "__main__":
    unittest.main()
