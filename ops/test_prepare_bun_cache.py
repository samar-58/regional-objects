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
        self.root_deps = {}
        (self.root / "package.json").write_text('{"dependencies":{"app":"1.0.0"}}')

    def package(self, name, *, version="1.0.0", parent=None, deps=None, peers=None, root=False,
                member="package/index.js", link=False):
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
        meta = {}
        if deps:
            meta["dependencies"] = deps
        if peers is not None:
            meta["peerDependencies"] = peers
        key = f"{parent}/{name}" if parent else name
        self.packages[key] = [f"{name}@{version}", "", meta, "sha512-" + integrity]
        if root:
            self.root_deps[name] = version
        self.lock()
        return path

    def lock(self, *, workspace_extra=None, top_extra=None):
        workspace = {"name": "example,}"}
        if self.root_deps:
            workspace["dependencies"] = self.root_deps
        if workspace_extra:
            workspace.update(workspace_extra)
        lock = {"lockfileVersion": 1, "workspaces": {"": workspace}, "packages": self.packages}
        if top_extra:
            lock.update(top_extra)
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
                    data.replace(b"dep@1.0.0", b"dep@01.0.0"),
                    data.replace(b'"packages":', b'"packages": {}, "packages":')):
            with self.assertRaises(ValueError):
                list(records(bad))

    def test_accepts_satisfied_root_peer_dependencies_and_ranges(self):
        self.package("react", version="19.1.1", root=True)
        self.package("scheduler", version="0.26.0")
        self.package("react-dom", version="19.1.1", deps={"scheduler": "^0.26.0"},
                     peers={"react": "^19.1.1"}, root=True)
        self.package("@scope/core", version="2.3.4", root=True)
        self.package("zero-minor", version="0.26.5", root=True)
        self.package("zero-patch", version="0.0.3", root=True)
        self.package("plugin", version="1.0.0", peers={
            "react": "^18.0.0 || >=19.0.0 <20.0.0",
            "@scope/core": "~2.3.0",
            "zero-minor": "^0.26.0",
            "zero-patch": "^0.0.3",
        })
        self.package("exact-peer", version="1.0.0", peers={"react": "19.1.1", "zero-patch": "=0.0.3"})
        # Nested package with an unshadowed root peer, shared across two locations.
        self.package("a", deps={"x": "1.0.0"})
        self.package("b", deps={"x": "1.0.0"})
        self.package("x", parent="a", peers={"react": "^19.1.1"})
        self.packages["b/x"] = self.packages["a/x"]
        self.lock()
        pins = prepare(self.root, self.root, self.cache)
        self.assertEqual((self.cache / "react-dom@19.1.1@@@1/index.js").read_bytes(), b"module.exports = 1")
        self.assertEqual((self.cache / "@scope/core@2.3.4@@@1/index.js").read_bytes(), b"module.exports = 1")
        self.assertEqual(pins["lock_sha256"], hashlib.sha256((self.root / "bun.lock").read_bytes()).hexdigest())

    def test_rejects_unresolved_and_non_root_peer_dependencies(self):
        # Missing from both packages and root dependencies.
        self.package("react-dom", version="19.1.1", peers={"react": "^19.1.1"}, root=True)
        with self.assertRaisesRegex(ValueError, "unresolved peer"):
            prepare(self.root, self.root, self.cache)
        self.assertFalse(list(self.cache.iterdir()))

        # Locked at top level, but not declared in workspaces[""].dependencies (even if in devDependencies).
        self.package("react", version="19.1.1")
        with self.assertRaisesRegex(ValueError, "unresolved peer"):
            list(records(self.lock(workspace_extra={"devDependencies": {"react": "19.1.1"}})))

        # Declared in root dependencies, but only locked under a nested key.
        del self.packages["react"]
        self.root_deps["react"] = "19.1.1"
        self.package("other", deps={"react": "19.1.1"})
        self.package("react", version="19.1.1", parent="other")
        with self.assertRaisesRegex(ValueError, "unresolved peer"):
            list(records(self.lock()))

        # Self-peer is unsupported.
        self.packages = {}
        self.root_deps = {}
        self.package("selfie", version="1.0.0", peers={"selfie": "^1.0.0"}, root=True)
        with self.assertRaisesRegex(ValueError, "unsupported peer"):
            list(records(self.lock()))

    def test_rejects_unsatisfied_peer_version_constraints(self):
        cases = [
            ("19.1.0", "^19.1.1"),
            ("18.3.1", "^19.1.1"),
            ("20.0.0", "^19.1.1"),
            ("0.25.9", "^0.26.0"),
            ("0.27.0", "^0.26.0"),
            ("0.0.2", "^0.0.3"),
            ("0.0.4", "^0.0.3"),
            ("19.1.0", "~19.1.1"),
            ("19.2.0", "~19.1.1"),
            ("0.0.2", "~0.0.3"),
            ("0.1.0", "~0.0.3"),
            ("19.1.2", "19.1.1"),
            ("19.1.2", "=19.1.1"),
            ("18.9.9", ">=19.0.0 <20.0.0"),
            ("20.0.0", ">=19.0.0 <20.0.0"),
            ("19.0.0", ">19.0.0"),
            ("19.0.1", "<=19.0.0"),
            ("19.0.0", "^18.0.0 || ^19.1.1"),
        ]
        for locked_version, constraint in cases:
            with self.subTest(locked=locked_version, constraint=constraint):
                self.packages = {}
                self.root_deps = {}
                self.package("react", version=locked_version, root=True)
                self.package("react-dom", version="19.1.1", peers={"react": constraint}, root=True)
                with self.assertRaisesRegex(ValueError, "unsatisfied peer"):
                    prepare(self.root, self.root, self.cache)
                self.assertFalse(list(self.cache.iterdir()))

    def test_rejects_unsupported_peer_ranges_and_metadata_features(self):
        self.package("react", version="19.1.1", root=True)
        bad_ranges = [
            "", "   ", "*", "x", "19", "19.1", "19.x", "^19", "^19.1", "~19.1",
            "latest", "^19.1.1-rc.0", "19.1.1+build", "^01.0.0", "19.01.1",
            "18.0.0 - 19.1.1", "npm:preact@^10.0.0", "workspace:*", "file:../react",
            "link:../react", "git+https://example.invalid/react.git",
            "https://example.invalid/react.tgz", "^19.1.1 ||", "|| ^19.1.1",
            "^19.1.1 || *", "^19.1.1 || workspace:*", "^19.1.1\n^18.0.0",
            ">= 19.1.1", "^^19.1.1",
        ]
        for constraint in bad_ranges:
            with self.subTest(constraint=constraint):
                self.package("react-dom", version="19.1.1", peers={"react": constraint}, root=True)
                with self.assertRaises(ValueError):
                    list(records(self.lock()))

        for bad_peers in (None, [], "react", {"React": "^19.1.1"}, {"react": 19}):
            with self.subTest(bad_peers=bad_peers):
                self.package("react-dom", version="19.1.1", root=True)
                self.packages["react-dom"][2]["peerDependencies"] = bad_peers
                with self.assertRaises(ValueError):
                    list(records(self.lock()))

        for key, value in [
            ("optionalPeers", ["react"]),
            ("peerDependenciesMeta", {"react": {"optional": True}}),
            ("optionalDependencies", {"opt": "1.0.0"}),
            ("os", ["linux"]),
            ("cpu", ["arm64"]),
            ("bin", {"cli": "bin.js"}),
            ("bundled", True),
        ]:
            with self.subTest(meta_key=key):
                self.package("react-dom", version="19.1.1", peers={"react": "^19.1.1"}, root=True)
                self.packages["react-dom"][2][key] = value
                with self.assertRaises(ValueError):
                    list(records(self.lock()))

        self.package("react-dom", version="19.1.1", peers={"react": "^19.1.1"}, root=True)
        for top_key, value in [
            ("overrides", {"react": "19.1.1"}),
            ("patchedDependencies", {"react@19.1.1": "patches/react.patch"}),
            ("trustedDependencies", ["react"]),
        ]:
            with self.subTest(top_key=top_key):
                with self.assertRaises(ValueError):
                    list(records(self.lock(top_extra={top_key: value})))

    def test_rejects_shadowed_and_conflicting_peer_resolutions(self):
        # Nested peer-only child is still an undeclared nested dependency.
        self.package("react", version="19.1.1", root=True)
        self.package("react-dom", version="19.1.1", peers={"react": "^19.1.1"}, root=True)
        self.package("react", version="19.1.1", parent="react-dom")
        with self.assertRaisesRegex(ValueError, "undeclared"):
            list(records(self.lock()))

        # Direct nested shadow (even when also declared in dependencies) is rejected.
        self.packages["react-dom"][2]["dependencies"] = {"react": "18.0.0"}
        self.package("react", version="18.0.0", parent="react-dom")
        with self.assertRaisesRegex(ValueError, "shadowed peer"):
            list(records(self.lock()))

        # Ancestor shadow for a nested peer consumer is rejected.
        self.packages = {}
        self.root_deps = {}
        self.package("react", version="19.1.1", root=True)
        self.package("parent", deps={"child": "1.0.0", "react": "18.0.0"})
        self.package("react", version="18.0.0", parent="parent")
        self.package("child", parent="parent", peers={"react": "^19.1.1"})
        with self.assertRaisesRegex(ValueError, "shadowed peer"):
            list(records(self.lock()))

        # Conflicting peerDependencies for the same package@version fail before unpack.
        self.packages = {}
        self.root_deps = {}
        self.package("react", version="19.1.1", root=True)
        self.package("a", deps={"x": "1.0.0"})
        self.package("b", deps={"x": "1.0.0"})
        self.package("x", parent="a", peers={"react": "^19.1.1"})
        self.package("x", parent="b", peers={"react": "^19.0.0"})
        with self.assertRaisesRegex(ValueError, "conflicting"):
            prepare(self.root, self.root, self.cache)
        self.assertFalse(list(self.cache.iterdir()))


if __name__ == "__main__":
    unittest.main()
