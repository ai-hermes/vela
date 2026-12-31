import base64
import errno
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from vela_runtime_sdk import load_pricing_snapshot, lookup_price, validate_pricing_ref


_FIXTURE = Path(__file__).resolve().parents[3] / "tck/fixtures/run-budget-pricing/vectors.json"
_VECTORS = json.loads(_FIXTURE.read_text(encoding="utf-8"))
_EXAMPLE = next(vector for vector in _VECTORS["valid"] if vector["name"] == "documented example")
_REF = {"version": "p-1", "digest": _EXAMPLE["digest"]}


class PricingSnapshotTests(unittest.TestCase):
    def setUp(self):
        mount = tempfile.TemporaryDirectory()
        self.addCleanup(mount.cleanup)
        self.config_dir = Path(mount.name)

    def snapshot_path(self, ref):
        return self.config_dir / "pricing" / ref["version"] / ref["digest"].replace(":", "-") / "table.json"

    def write_snapshot(self, data, ref=None):
        if ref is None:
            ref = {"version": "p-2", "digest": f"sha256:{hashlib.sha256(data).hexdigest()}"}
        path = self.snapshot_path(ref)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return ref

    def test_accepts_shared_vectors(self):
        for vector in _VECTORS["valid"]:
            with self.subTest(vector=vector["name"]):
                data = vector["jcs"].encode("utf-8")
                ref = self.write_snapshot(data, {**_REF, "digest": vector["digest"]})
                self.assertEqual(load_pricing_snapshot(ref, self.config_dir), (json.loads(data), data))

    def test_rejects_shared_vectors_under_their_own_digest(self):
        for vector in _VECTORS["invalid"]:
            with self.subTest(vector=vector["name"]):
                data = (
                    base64.b64decode(vector["bytes"], validate=True)
                    if vector.get("encoding") == "base64"
                    else vector["bytes"].encode("utf-8")
                )
                ref = self.write_snapshot(data)
                result = load_pricing_snapshot(ref, self.config_dir)
                self.assertIsInstance(result, str)
                self.assertIn(vector["reason"].casefold(), result.casefold())

    def test_lookup_is_exact_and_preserves_the_snapshot(self):
        vector = next(vector for vector in _VECTORS["valid"] if vector["name"] == "Unicode and escaping")
        ref = self.write_snapshot(vector["jcs"].encode("utf-8"))
        table, _ = load_pricing_snapshot(ref, self.config_dir)
        explicit_zero = {
            "inputNanoUsdPerMillion": 42,
            "outputNanoUsdPerMillion": 9007199254740991,
            "cachedInputNanoUsdPerMillion": 0,
        }
        self.assertEqual(lookup_price(table, "😀", "é"), explicit_zero)
        self.assertIsNone(lookup_price(table, "😀", "e\u0301"))
        self.assertIsNone(lookup_price(table, "😀", "É"))
        self.assertIsNone(lookup_price(table, "constructor", "é"))
        self.assertEqual(
            lookup_price(table, "10", "__proto__"),
            {**explicit_zero, "cachedInputNanoUsdPerMillion": 42},
        )
        self.assertNotIn("cachedInputNanoUsdPerMillion", table["providers"]["10"]["__proto__"])

    def test_rejects_invalid_references_before_open(self):
        self.assertTrue(validate_pricing_ref(_REF))
        self.assertTrue(validate_pricing_ref({**_REF, "version": "a" * 64, "metadata": 1}))
        for ref in (
            None, [], {}, {"version": "p-1"}, {"digest": _REF["digest"]},
            {**_REF, "version": 1}, {**_REF, "version": "../p-1"},
            {**_REF, "version": "p-1\n"}, {**_REF, "version": "a" * 65},
            {**_REF, "digest": True}, {**_REF, "digest": "sha256:" + "A" * 64},
            {**_REF, "digest": _REF["digest"] + "\n"},
        ):
            with self.subTest(ref=ref), patch("vela_runtime_sdk.pricing.os.open") as open_file:
                self.assertFalse(validate_pricing_ref(ref))
                self.assertEqual(load_pricing_snapshot(ref), "invalid pricing reference")
                open_file.assert_not_called()

    def test_resolves_only_the_exact_version_and_digest(self):
        data = _EXAMPLE["jcs"].encode("utf-8")
        self.write_snapshot(data, _REF)
        wrong_digest = {**_REF, "digest": "sha256:" + "0" * 64}
        for ref in ({**_REF, "version": "p-9"}, wrong_digest):
            with self.subTest(ref=ref):
                self.assertIn(f"[Errno {errno.ENOENT}]", load_pricing_snapshot(ref, self.config_dir))
        self.write_snapshot(data, wrong_digest)
        self.assertEqual(load_pricing_snapshot(wrong_digest, self.config_dir), "pricing table digest mismatch")

    def test_config_directory_precedence(self):
        data = _EXAMPLE["jcs"].encode("utf-8")
        self.write_snapshot(data, _REF)
        expected = (json.loads(data), data)
        with patch.dict(os.environ, {"VELA_CONFIG_DIR": str(self.config_dir)}):
            self.assertEqual(load_pricing_snapshot(_REF), expected)
        with patch.dict(os.environ, {"VELA_CONFIG_DIR": "/nonexistent-vela-config"}):
            self.assertEqual(load_pricing_snapshot(_REF, self.config_dir), expected)
        with patch.dict(os.environ, {"VELA_CONFIG_DIR": ""}), patch(
            "vela_runtime_sdk.pricing._read_table_bytes", return_value=data,
        ) as read:
            self.assertEqual(load_pricing_snapshot(_REF), expected)
            read.assert_called_once_with(
                Path("/run/vela/config") / self.snapshot_path(_REF).relative_to(self.config_dir),
            )

    @unittest.skipUnless(hasattr(os, "mkfifo"), "POSIX file types required")
    def test_accepts_symlink_to_regular_snapshot(self):
        data = _EXAMPLE["jcs"].encode("utf-8")
        regular = self.snapshot_path(self.write_snapshot(data, _REF))
        ref = {**_REF, "version": "file-link"}
        link = self.snapshot_path(ref)
        link.parent.mkdir(parents=True)
        link.symlink_to(regular)
        self.assertEqual(load_pricing_snapshot(ref, self.config_dir), (json.loads(data), data))

    @unittest.skipUnless(hasattr(os, "mkfifo"), "POSIX file types required")
    def test_rejects_directory_and_fifo_directly_and_through_symlinks(self):
        for version, create in (("directory", Path.mkdir), ("fifo", os.mkfifo)):
            direct_ref = {**_REF, "version": version}
            target = self.snapshot_path(direct_ref)
            target.parent.mkdir(parents=True)
            create(target)

            link_ref = {**_REF, "version": f"{version}-link"}
            link = self.snapshot_path(link_ref)
            link.parent.mkdir(parents=True)
            link.symlink_to(target)
            for ref in (direct_ref, link_ref):
                with self.subTest(ref=ref):
                    self.assertEqual(
                        load_pricing_snapshot(ref, self.config_dir), "pricing table is not a regular file",
                    )


if __name__ == "__main__":
    unittest.main()
