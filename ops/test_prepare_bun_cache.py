"""Offline operator tests with synthetic packages and no runtime credentials."""
import base64
import hashlib
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path

from prepare_bun_cache import prepare, records


class BunCache(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cache = self.root / "cache"
        self.cache.mkdir()
        self.packages = {}
        (self.root / "package.json").write_text('{"dependencies":{"app":"1.0.0"}}')

    def package(self, name, *, member="package/index.js", link=False):
        path = self.root / f"{name}-1.0.0.tgz"
        with tarfile.open(path, "w:gz") as tar:
            package = json.dumps({"name": name, "version": "1.0.0"}).encode()
            for filename, data in [("package/package.json", package), (member, b"module.exports = 1")]:
                info = tarfile.TarInfo(filename)
                if filename == member and link:
                    info.type = tarfile.SYMTYPE
                    info.linkname = "../outside"
                    tar.addfile(info)
                else:
                    info.size = len(data)
                    tar.addfile(info, io.BytesIO(data))
        integrity = base64.b64encode(hashlib.sha512(path.read_bytes()).digest()).decode()
        meta = {"dependencies": {"dep": "1.0.0"}} if name == "app" else {}
        self.packages[name] = [name + "@1.0.0", "", meta, "sha512-" + integrity]
        lock = {"lockfileVersion": 1, "workspaces": {"": {"name": "example,}"}}, "packages": self.packages}
        (self.root / "bun.lock").write_text(json.dumps(lock)[:-1] + ",\n}")
        return path

    def test_multiple_packages_and_exact_input_pins(self):
        self.package("app")
        self.package("dep")
        pins = prepare(self.root, self.root, self.cache)
        for name in self.packages:
            self.assertEqual((self.cache / (name + "@1.0.0@@@1/index.js")).read_bytes(), b"module.exports = 1")
        for key, path in [("package_sha256", "package.json"), ("lock_sha256", "bun.lock")]:
            self.assertEqual(pins[key], hashlib.sha256((self.root / path).read_bytes()).hexdigest())

    def test_bad_integrity(self):
        self.package("dep").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "integrity"):
            prepare(self.root, self.root, self.cache)
        self.assertFalse(list(self.cache.iterdir()))

    def test_rejects_escape(self):
        self.package("dep", member="package/../../../outside")
        with self.assertRaisesRegex(ValueError, "path"):
            prepare(self.root, self.root, self.cache)
        self.assertFalse((self.root / "outside").exists())

    def test_rejects_link(self):
        self.package("second", link=True)
        with self.assertRaisesRegex(ValueError, "member"):
            prepare(self.root, self.root, self.cache)

    def test_unsupported_resolution_and_duplicate_keys(self):
        self.package("dep")
        data = (self.root / "bun.lock").read_bytes()
        for bad in (data.replace(b"dep@1.0.0", b"git+https://example.invalid/pkg"),
                    data.replace(b'"packages":', b'"packages": {}, "packages":')):
            with self.assertRaises(ValueError):
                list(records(bad))


if __name__ == "__main__":
    unittest.main()
