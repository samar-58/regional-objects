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

    def package(self, name, *, version="1.0.0", parent=None, deps=None, member="package/index.js", link=False):
        path = self.root / f"{name}-{version}.tgz"
        path.parent.mkdir(exist_ok=True)
        with tarfile.open(path, "w:gz") as tar:
            package = json.dumps({"name": name, "version": version}).encode()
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
        meta = {"dependencies": deps} if deps else {}
        key = f"{parent}/{name}" if parent else name
        self.packages[key] = [f"{name}@{version}", "", meta, "sha512-" + integrity]
        self.lock()
        return path

    def lock(self):
        lock = {"lockfileVersion": 1, "workspaces": {"": {"name": "example,}"}}, "packages": self.packages}
        data = (json.dumps(lock)[:-1] + ",\n}").encode()
        (self.root / "bun.lock").write_bytes(data)
        return data

    def test_multiple_packages_and_exact_input_pins(self):
        self.package("app", deps={"dep": "1.0.0"})
        self.package("dep")
        pins = prepare(self.root, self.root, self.cache)
        for name in self.packages:
            self.assertEqual((self.cache / (name + "@1.0.0@@@1/index.js")).read_bytes(), b"module.exports = 1")
        for key, path in [("package_sha256", "package.json"), ("lock_sha256", "bun.lock")]:
            self.assertEqual(pins[key], hashlib.sha256((self.root / path).read_bytes()).hexdigest())

    def test_scopes_and_nested_versions_are_distinct(self):
        self.package("@scope/dep")
        self.package("scope-dep")
        # Nested lock keys may precede their parent.
        self.package("@scope/dep", version="2.0.0", parent="@scope/app")
        self.package("@scope/app", deps={"@scope/dep": "^2.0.0"})
        prepare(self.root, self.root, self.cache)
        for name, version in (("@scope/dep", "1.0.0"), ("@scope/dep", "2.0.0"), ("scope-dep", "1.0.0")):
            info = self.cache / f"{name}@{version}@@@1/package.json"
            self.assertEqual(json.loads(info.read_bytes()), {"name": name, "version": version})

    def test_identical_resolutions_share_one_cache_entry(self):
        self.package("a", deps={"x": "1.0.0"})
        self.package("b", deps={"x": "1.0.0"})
        self.package("x", parent="a")
        self.packages["b/x"] = self.packages["a/x"]
        self.assertEqual(len(list(records(self.lock()))), 3)
        prepare(self.root, self.root, self.cache)
        self.assertEqual(len(list(self.cache.iterdir())), 3)

    def test_conflicting_resolutions_rejected_before_unpack(self):
        self.package("@s/dep")
        self.package("app", deps={"@s/dep": "1.0.0"})
        for field, value in [(2, {"dependencies": {"x": "1.0.0"}}), (3, "sha512-other")]:
            entry = self.packages["@s/dep"].copy()
            entry[field] = value
            self.packages["app/@s/dep"] = entry
            self.lock()
            with self.assertRaisesRegex(ValueError, "conflicting"):
                prepare(self.root, self.root, self.cache)
            self.assertFalse(list(self.cache.iterdir()))

    def test_rejects_aliases_bad_scopes_and_orphan_locations(self):
        self.package("@s/lib")
        entry = self.packages["@s/lib"]
        for key in ["@alias/lib", "alias", "foo/@s/lib", "/@s/lib", "../@s/lib", "@s//lib"]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.packages = {key: entry}
                list(records(self.lock()))
        for name in ["@../x", "@scope/..", "@scope/.", "@scope/x/y", "@foo", "@s/a\\b", "@a//b"]:
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.packages = {name: [name + "@1.0.0", *entry[1:]]}
                list(records(self.lock()))
        self.packages = {"parent/@s/lib": entry}
        self.package("parent")
        with self.assertRaisesRegex(ValueError, "undeclared"):
            list(records(self.lock()))

    def test_rejects_symlinked_scope(self):
        self.package("@scope/dep")
        (self.root / "@scope").rename(self.root / "outside")
        (self.root / "@scope").symlink_to(self.root / "outside", target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "archive directory"):
            prepare(self.root, self.root, self.cache)

    def test_nested_archive_identity_checked_even_with_matching_integrity(self):
        self.package("app", deps={"@scope/dep": "2.0.0"})
        original = self.package("@scope/dep", parent="app")
        original.rename(self.root / "@scope/dep-2.0.0.tgz")
        self.packages["app/@scope/dep"][0] = "@scope/dep@2.0.0"
        self.lock()
        with self.assertRaisesRegex(ValueError, "identity"):
            prepare(self.root, self.root, self.cache)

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
