import io
import json
import tempfile
import unittest
from pathlib import Path

from regional_backup import BLOBS, FORMAT, MARKER, backup, restore, sha


class PrivateStore:
    def __init__(self, data=None):
        self.data = dict(data or {})
        self.race = False
        self.lists = 0
        self.stop = None

    def versions(self, prefix):
        if prefix == FORMAT:
            self.lists += 1
        for key in self.data:
            if key.startswith(prefix):
                version = "2" if self.race and prefix == FORMAT and self.lists > 1 else "1"
                yield key, version, True, False

    def open(self, key, version=None):
        return io.BytesIO(self.data[key])

    def create(self, key, stream):
        if key == self.stop:
            raise InterruptedError()
        if key in self.data:
            raise FileExistsError(key)
        self.data[key] = stream.read()


class Drill(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "backup"
        self.head = FORMAT + "/" + sha(b"account")[:3]
        self.blob = BLOBS + sha(b"snapshot")
        row = dict(epoch=2, writer=1, operation="put", revision=4,
                   digest=sha(b"snapshot"), due=42)
        self.src = PrivateStore({MARKER: FORMAT.encode(), self.blob: b"snapshot",
                                 self.head: json.dumps({"account": row}).encode()})

    def test_interruption_and_fresh_retry(self):
        backup(self.src, self.root)
        partial = PrivateStore()
        partial.stop = MARKER
        with self.assertRaises(InterruptedError):
            restore(partial, self.root)
        self.assertEqual(list(partial.data), [self.blob, self.head])
        with self.assertRaisesRegex(ValueError, "has history"):
            restore(partial, self.root)
        fresh = PrivateStore()
        restore(fresh, self.root)
        self.assertEqual(list(fresh.data), [self.blob, self.head, MARKER])
        self.assertEqual(fresh.data, self.src.data)

    def test_missing(self):
        del self.src.data[self.blob]
        with self.assertRaises(KeyError):
            backup(self.src, self.root)
        self.assertFalse((self.root / "manifest.json").exists())

    def test_corrupt(self):
        self.src.data[self.blob] = b"corrupt"
        with self.assertRaisesRegex(ValueError, "checksum"):
            backup(self.src, self.root)
        self.assertFalse((self.root / "manifest.json").exists())

    def test_corrupt_archive(self):
        backup(self.src, self.root)
        (self.root / self.blob).write_bytes(b"corrupt")
        dst = PrivateStore()
        with self.assertRaisesRegex(ValueError, "checksum"):
            restore(dst, self.root)
        self.assertFalse(dst.data)

    def test_racing_head(self):
        self.src.race = True
        with self.assertRaisesRegex(ValueError, "authority changed"):
            backup(self.src, self.root)
        self.assertFalse((self.root / "manifest.json").exists())
