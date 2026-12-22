from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import tempfile
import threading
import unittest
from unittest import mock

from vela_runtime_sdk.store import (
    FileStateStore,
    MemoryStateStore,
    atomic_write_json,
    iter_store_entries,
)


class MemoryStoreTests(unittest.TestCase):
    def test_crud_and_value_isolation(self) -> None:
        store = MemoryStateStore()
        self.assertIsNone(store.get("submissions", "1"))
        value = {"nested": [1, 2]}
        store.put("submissions", "1", value)
        value["nested"].append(3)
        loaded = store.get("submissions", "1")
        self.assertEqual(loaded, {"nested": [1, 2]})
        loaded["nested"].append(4)
        self.assertEqual(store.get("submissions", "1"), {"nested": [1, 2]})
        self.assertEqual(store.list("submissions"), {"1": {"nested": [1, 2]}})
        self.assertTrue(store.delete("submissions", "1"))
        self.assertFalse(store.delete("submissions", "1"))
        self.assertEqual(store.list("submissions"), {})

    def test_namespace_and_key_validation(self) -> None:
        store = MemoryStateStore()
        for namespace in ("", "../escape", "a/b", ".hidden", "x" * 65):
            with self.assertRaises(ValueError, msg=namespace):
                store.put(namespace, "k", 1)
        with self.assertRaises(ValueError):
            store.put("ns", "", 1)
        with self.assertRaises(ValueError):
            store.put("ns", "x" * 1025, 1)

    def test_atomic_update_is_thread_safe(self) -> None:
        store = MemoryStateStore()

        def bump(_old: int | None) -> int:
            return (_old or 0) + 1

        threads = [
            threading.Thread(target=lambda: [store.update("meta", "counter", bump) for _ in range(100)])
            for _ in range(8)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(store.get("meta", "counter"), 800)

    def test_checkpoint_helpers(self) -> None:
        store = MemoryStateStore()
        self.assertIsNone(store.load_checkpoint(7))
        store.save_checkpoint(7, {"phase": "waiting", "pending": []})
        self.assertEqual(store.load_checkpoint(7), {"phase": "waiting", "pending": []})
        updated = store.update_checkpoint(7, lambda old: {**old, "phase": "ready_to_resume"})
        self.assertEqual(updated["phase"], "ready_to_resume")
        self.assertEqual(store.load_checkpoint(7)["phase"], "ready_to_resume")
        self.assertTrue(store.delete_checkpoint(7))
        self.assertIsNone(store.load_checkpoint(7))


class FileStoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name) / "state"
        self.store = FileStateStore(self.root)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_persistence_across_instances(self) -> None:
        self.store.put("submissions", "1", {"status": "done", "answer": "ok"})
        self.store.put("requests", "req/with:odd*chars", {"submissionId": 1})
        reopened = FileStateStore(self.root)
        self.assertEqual(reopened.get("submissions", "1"), {"status": "done", "answer": "ok"})
        self.assertEqual(reopened.get("requests", "req/with:odd*chars"), {"submissionId": 1})
        self.assertEqual(list(iter_store_entries(reopened, "requests")), [("req/with:odd*chars", {"submissionId": 1})])
        self.assertTrue(reopened.delete("submissions", "1"))
        self.assertIsNone(FileStateStore(self.root).get("submissions", "1"))

    def test_atomic_write_leaves_no_temp_files(self) -> None:
        self.store.put("submissions", "1", {"v": 1})
        files = list((self.root / "submissions").iterdir())
        self.assertEqual(len(files), 1)
        self.assertTrue(all(p.suffix == ".json" for p in files))
        self.assertFalse(any(p.name.startswith(".") or p.suffix == ".tmp" for p in files))

    def test_failed_replace_preserves_old_value_and_cleans_temp(self) -> None:
        self.store.put("submissions", "1", {"v": 1})
        with mock.patch("vela_runtime_sdk.store.os.replace", side_effect=OSError("boom")):
            with self.assertRaises(OSError):
                self.store.put("submissions", "1", {"v": 2})
        self.assertEqual(self.store.get("submissions", "1"), {"v": 1})
        directory = self.root / "submissions"
        self.assertFalse(any(p.name.endswith(".tmp") for p in directory.iterdir()))

    def test_corrupt_file_raises(self) -> None:
        self.store.put("submissions", "1", {"v": 1})
        path = next((self.root / "submissions").glob("*.json"))
        path.write_text("{", encoding="utf-8")
        with self.assertRaises(ValueError) as ctx:
            self.store.get("submissions", "1")
        self.assertIn("corrupt", str(ctx.exception))

    def test_path_traversal_is_contained(self) -> None:
        for namespace in ("../escape", "a/b", "..", "."):
            with self.assertRaises(ValueError):
                self.store.put(namespace, "k", 1)
        self.store.put("submissions", "../../escape", {"safe": True})
        self.assertEqual(self.store.get("submissions", "../../escape"), {"safe": True})
        escaped = Path(self._tmp.name) / "escape.json"
        self.assertFalse(escaped.exists())
        # Every file lives directly under the validated namespace directory.
        for path in self.root.rglob("*"):
            if path.is_file():
                self.assertEqual(path.parent.parent, self.root)

    def test_shared_root_lock_serializes_updates_across_instances(self) -> None:
        other = FileStateStore(self.root)
        self.store.put("meta", "counter", 0)

        def bump(_old: int | None) -> int:
            return (_old or 0) + 1

        threads = [
            threading.Thread(
                target=lambda: [store.update("meta", "counter", bump) for _ in range(40)]
            )
            for store in (self.store, other)
            for _ in range(4)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual(self.store.get("meta", "counter"), 320)

    def test_checkpoints_persist(self) -> None:
        self.store.save_checkpoint(
            42,
            {
                "version": 1,
                "phase": "waiting",
                "pending": [{"id": "pi_1", "kind": "tool_approval", "decision": None}],
                "receipts": {},
            },
        )
        reopened = FileStateStore(self.root)
        checkpoint = reopened.load_checkpoint(42)
        self.assertEqual(checkpoint["phase"], "waiting")
        updated = reopened.update_checkpoint(
            42,
            lambda old: {**old, "phase": "ready_to_resume"},
        )
        self.assertEqual(updated["phase"], "ready_to_resume")
        self.assertEqual(FileStateStore(self.root).load_checkpoint(42)["phase"], "ready_to_resume")

    def test_atomic_write_helper_rejects_nan_without_touching_target(self) -> None:
        target = self.root / "value.json"
        atomic_write_json(target, {"ok": 1})
        with self.assertRaises(ValueError):
            atomic_write_json(target, {"bad": float("nan")})
        self.assertEqual(target.read_text(encoding="utf-8").strip(), '{"ok":1}')
        self.assertEqual([p.name for p in target.parent.iterdir()], ["value.json"])


if __name__ == "__main__":
    unittest.main()
