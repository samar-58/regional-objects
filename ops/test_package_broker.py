"""Exercise the broker without a network connection, credentials or a live worker."""

import base64
import hashlib
import http.client
import io
import json
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import package_broker as packages


class PackageBroker(unittest.TestCase):
    def setUp(self):
        tmp = self.enterContext(tempfile.TemporaryDirectory())
        root = Path(tmp)
        self.project = root / "project"
        self.project.mkdir()
        self.manifest = self.project / "package.json"
        self.manifest.write_text('{"private":true,"scripts":{"postinstall":"false"}}')
        self.cache = root / "cache"
        self.cache.mkdir(mode=0o700)
        self.lock = self.project / "bun.lock"
        self.entries = {}
        self.connect = self.enterContext(patch.object(http.client, "HTTPSConnection"))
        self.connect.side_effect = AssertionError("unexpected network access")

    def archive(self, name="dep", version="1.0.0", *, parent=None, actual=None):
        stream = io.BytesIO()
        with tarfile.open(fileobj=stream, mode="w:gz") as archive:
            data = json.dumps({"name": actual or name, "version": version}).encode()
            item = tarfile.TarInfo("package/package.json")
            item.size = len(data)
            archive.addfile(item, io.BytesIO(data))
        raw = stream.getvalue()
        integrity = "sha512-" + base64.b64encode(hashlib.sha512(raw).digest()).decode()
        key = name
        if parent:
            key = f"{parent}/{name}"
            self.entries[parent][2]["dependencies"] = {name: version}
        self.entries[key] = [f"{name}@{version}", "", {}, integrity]
        self.write_lock()
        return raw

    def write_lock(self):
        lock = {"lockfileVersion": 1, "workspaces": {"": {}}, "packages": self.entries}
        self.lock.write_text(json.dumps(lock))
        self.pin = hashlib.sha256(self.lock.read_bytes()).hexdigest()

    def connection(self, body, status=200, headers=""):
        socket = Mock()
        socket.makefile.return_value = io.BytesIO(
            f"HTTP/1.1 {status} Result\r\n{headers}\r\n".encode() + body)
        response = http.client.HTTPResponse(socket)
        response.begin()
        self.addCleanup(response.close)
        conn = Mock()
        conn.getresponse.return_value = response
        return conn

    def fetch(self, **kwargs):
        return packages.broker(self.project, self.cache, fetch=self.pin, **kwargs)

    def test_cold_fetch_and_offline_reuse_scopes_nested_versions(self):
        self.connect.side_effect = conns = [
            self.connection(self.archive("@scope/dep")),
            self.connection(self.archive("app")),
            self.connection(self.archive("@scope/dep", "2.3.4", parent="app")),
        ]
        result = self.fetch()
        self.assertEqual(result["downloaded"], 3)
        paths = ["/@scope/dep/-/dep-1.0.0.tgz", "/app/-/app-1.0.0.tgz", "/@scope/dep/-/dep-2.3.4.tgz"]
        for request, conn, path in zip(self.connect.call_args_list, conns, paths, strict=True):
            self.assertEqual(request.args, ("registry.npmjs.org",))
            self.assertTrue(request.kwargs["context"].check_hostname)
            conn.request.assert_called_once_with("GET", path, headers={"Accept-Encoding": "identity"})
            conn.close.assert_called_once()
        self.assertEqual((self.cache / "@scope/dep-2.3.4.tgz").stat().st_mode & 0o777, 0o400)
        self.connect.reset_mock()
        self.connect.side_effect = AssertionError("unexpected network access")
        expected = {**result, "downloaded": 0}
        self.assertEqual(packages.broker(self.project, self.cache), expected)
        self.assertEqual(self.fetch(), expected)
        self.connect.assert_not_called()

    def test_offline_miss_and_unreviewed_lock_do_not_fetch(self):
        self.archive()
        with self.assertRaisesRegex(ValueError, "offline cache miss"):
            packages.broker(self.project, self.cache)
        self.lock.write_bytes(self.lock.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "reviewed SHA-256"):
            self.fetch()
        self.connect.assert_not_called()

    def test_reject_bad_graph_and_integrity_before_any_request(self):
        self.archive()
        self.archive("second")
        for registry, integrity in [("https://example.org", self.entries["second"][3]),
                                    ("", "sha1-x"), ("", "sha512-" + "x" * 86 + "==")]:
            self.entries["second"][1], self.entries["second"][3] = registry, integrity
            self.write_lock()
            with self.assertRaises(ValueError):
                self.fetch()
        for name in ("https://example.org", "@scope/../bad", "x%2f", "x?url=y", "a#b", "a\nb"):
            with self.assertRaises(ValueError):
                packages.download(name, "1.2.3", 1)
        with self.assertRaises(ValueError):
            packages.download("dep", "1.0.0/../x", 1)
        self.connect.assert_not_called()

    def test_reject_redirects_encoding_and_oversized_or_short_bodies(self):
        for body, status, headers in [
            (b"", 302, "Location: https://example.invalid/other\r\n"),
            (b"", 404, ""),
            (b"ok", 200, "Content-Encoding: gzip\r\n"),
            (b"over", 200, "Content-Length: 4\r\n"),
            (b"over", 200, ""),
            (b"over", 200, "Content-Length: bad\r\n"),
            (b"x", 200, "Content-Length: 2\r\n"),
            (b"4\r\nover\r\n0\r\n\r\n", 200, "Transfer-Encoding: chunked\r\n"),
        ]:
            with self.subTest(status=status, headers=headers):
                self.connect.reset_mock()
                conn = self.connection(body, status, headers)
                self.connect.side_effect = [conn]
                with self.assertRaises(ValueError):
                    packages.download("dep", "1.0.0", 3)
                self.connect.assert_called_once()
                conn.close.assert_called_once()

    def test_corrupt_cache_stops_even_when_another_package_is_missing(self):
        self.archive("missing")
        self.archive()
        dest = self.cache / "dep-1.0.0.tgz"
        dest.write_bytes(b"wrong")
        with self.assertRaisesRegex(ValueError, "integrity mismatch"):
            self.fetch()
        self.connect.assert_not_called()
        self.assertEqual(dest.read_bytes(), b"wrong")

    def test_no_publication_after_failed_integrity_or_identity(self):
        first = self.archive()
        second = self.archive("second", actual="wrong")
        for raw, reason in ((b"wrong", "integrity"), (second, "identity")):
            self.connect.side_effect = [self.connection(first), self.connection(raw)]
            with self.assertRaisesRegex(ValueError, reason):
                self.fetch()
            self.assertEqual(list(self.cache.iterdir()), [])

    def test_refuse_links_and_project_cache(self):
        self.archive("@scope/dep")
        with self.assertRaisesRegex(ValueError, "outside"):
            packages.broker(self.project, self.project / "archives", fetch=self.pin)
        link = self.cache / "@scope"
        link.symlink_to(self.project, target_is_directory=True)
        with self.assertRaisesRegex(ValueError, "regular archives"):
            self.fetch()
        link.unlink()
        (self.cache / "x.tgz").symlink_to(self.lock)
        with self.assertRaisesRegex(ValueError, "regular archives"):
            self.fetch()
        self.connect.assert_not_called()

    def test_both_download_and_persistent_cache_quotas(self):
        first = self.archive()
        second = self.archive("second")
        for attr, value in (("MAX_TOTAL", len(first) + 1), ("MAX_STORED", len(first) + 1),
                            ("MAX_ENTRIES", 1)):
            with self.subTest(attr=attr), patch.object(packages, attr, value):
                self.connect.side_effect = [self.connection(first), self.connection(second)]
                with self.assertRaises(ValueError):
                    self.fetch()
                self.assertEqual(list(self.cache.iterdir()), [])

    def test_imports_exact_snapshot_and_accepts_only_worker_digest(self):
        raw = self.archive()
        digest = "1" * 64
        original_manifest = hashlib.sha256(self.manifest.read_bytes()).hexdigest()

        def retrieve(*args):
            self.manifest.write_text("{}")
            return raw

        def run(argv):
            self.assertEqual(argv[:3], [Path("/bin/sh").resolve(), "import-layer", "acme"])
            self.assertTrue((argv[3] / "dep@1.0.0@@@1/package.json").is_file())
            return json.dumps({"digest": digest})

        args = {"tenant": "acme", "agent": "check", "worker": Path("/bin/sh")}
        with patch.object(packages, "download", side_effect=retrieve), \
                patch.object(packages.subprocess, "check_output", side_effect=run) as worker:
            [result] = self.fetch(**args)
            self.assertEqual(result, {"tenant": "acme", "agent": "check", "bun_cache": {
                "layer": digest, "package_sha256": original_manifest, "lock_sha256": self.pin}})
            self.assertFalse(worker.call_args.args[0][3].exists())
        with patch.object(packages.subprocess, "check_output", return_value=b'{"digest":"short"}'):
            with self.assertRaisesRegex(ValueError, "invalid layer digest"):
                self.fetch(**args)
        with self.assertRaisesRegex(ValueError, "trusted worker"):
            self.fetch(tenant="acme", agent="check", worker=self.manifest)
        with self.assertRaisesRegex(ValueError, "both"):
            self.fetch(tenant="acme")


if __name__ == "__main__":
    unittest.main()
