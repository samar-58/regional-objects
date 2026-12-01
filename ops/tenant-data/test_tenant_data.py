from contextlib import closing
import hashlib
import io
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from zipfile import ZipFile

from tenant_data import BLOBS, FORMAT, HEADS, MARKER, SCHEMA, json_bytes, run, sha
from regional_backup import backup, restore


class LocalStore:
    def __init__(self, objects=None):
        self.objects = {} if objects is None else objects

    def versions(self, prefix):
        for name in self.objects:
            if name.startswith(prefix):
                yield name, "1", True, False

    def open(self, name, version=None):
        return io.BytesIO(self.objects[name])

    def create(self, name, stream):
        if name in self.objects:
            raise FileExistsError(name)
        self.objects[name] = stream.read()


def snapshot(key, receipt):
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE rt_meta (id, format, key, revision);
            CREATE TABLE rt_receipts (event_id, digest, revision, status, body);
        """)
        db.execute("INSERT INTO rt_meta VALUES (1, 1, ?, 1)", (key,))
        db.execute("INSERT INTO rt_receipts VALUES (?, ?, 1, 'applied', '{}')",
                   (receipt, sha(b"command")))
        db.commit()
        return db.serialize()


class TenantDrill(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.target = "agent/acme/alpha"
        self.other = "agent/acme-dev/alpha"
        self.case = "approval/Acme/acme"
        self.pending = "approval/acme/unpublished"
        self.kept_pending = "approval/acme-dev/unpublished"
        self.rows = [
            (key, 3, 1, snapshot(key, receipt), 123)
            for key, receipt in [(self.target, "exported-event"),
                                 (self.other, "prefix-private-event"),
                                 (self.case, "case-private-event")]
        ] + [(key, 2, 0, None, None) for key in (self.pending, self.kept_pending)]

    def sqlite_source(self, rows):
        path = self.root / "source.db"
        with closing(sqlite3.connect(path)) as db:
            db.executescript(SCHEMA)
            db.executemany("INSERT INTO heads VALUES (?, ?, ?, ?, ?)", rows)
            db.commit()
        return path

    def regional_source(self, rows):
        path = self.root / "regional"
        objects = {MARKER: FORMAT.encode()}
        shards = {}
        for key, epoch, rev, blob, due in rows:
            digest = sha(blob) if rev else ""
            if rev:
                objects[BLOBS + digest] = blob
            shard = FORMAT + "/" + sha(key.encode())[:3]
            shards.setdefault(shard, {})[key] = dict(
                epoch=epoch, revision=rev, writer=1 if rev else 0,
                operation="put" if rev else "", digest=digest, due=due,
            )
        objects.update({name: json_bytes(shard) for name, shard in shards.items()})
        backup(LocalStore(objects), path)
        return path

    def run_drill(self, source, target, backend, operation):
        run(source, target, backend, operation, "acme", (operation, "acme"), "acme")

    def check_export(self, source, backend):
        path = self.root / "export.zip"
        self.run_drill(source, path, backend, "export")
        with ZipFile(path) as archive:
            manifest = json.loads(archive.read("manifest.json"))
            member = "objects/" + self.target + ".sqlite"
            self.assertEqual(set(archive.namelist()), {"manifest.json", member})
            blob = archive.read(member)
            self.assertEqual(manifest["objects"], [
                dict(key=self.target, revision=1, path=member, sha256=sha(blob)),
            ])
            with closing(sqlite3.connect(":memory:")) as db:
                db.deserialize(blob)
                self.assertEqual(db.execute("SELECT event_id FROM rt_receipts").fetchall(),
                                 [("exported-event",)])
        self.assertNotIn(b"prefix-private-event", path.read_bytes())
        self.assertNotIn(b"case-private-event", path.read_bytes())

    def test_sqlite_roundtrip(self):
        source = self.sqlite_source(self.rows)
        before = hashlib.sha256(source.read_bytes()).digest()
        self.check_export(source, "sqlite")
        dest = self.root / "replacement.db"
        self.run_drill(source, dest, "sqlite", "offboard")
        with closing(sqlite3.connect(dest)) as db:
            self.assertEqual(db.execute(HEADS).fetchall(), sorted([self.rows[1], self.rows[2],
                                                                  self.rows[4]]))
        self.assertNotIn(b"exported-event", dest.read_bytes())
        self.assertEqual(hashlib.sha256(source.read_bytes()).digest(), before)

    def test_regional_roundtrip(self):
        source = self.regional_source(self.rows)
        before = {p.relative_to(source): p.read_bytes() for p in source.rglob("*") if p.is_file()}
        self.check_export(source, "regional")
        dest = self.root / "replacement.zip"
        self.run_drill(source, dest, "regional", "offboard")
        extracted = self.root / "extracted"
        with ZipFile(dest) as archive:
            archive.extractall(extracted)
        restored = LocalStore()
        restore(restored, extracted)
        retained = {}
        for name, data in restored.objects.items():
            if name.startswith(FORMAT + "/"):
                retained.update(json.loads(data))
        self.assertEqual(set(retained), {self.other, self.case, self.kept_pending})
        self.assertEqual(
            {name: data for name, data in restored.objects.items() if name.startswith(BLOBS)},
            {BLOBS + sha(row[3]): row[3] for row in self.rows[1:3]},
        )
        self.assertNotIn(b"exported-event", dest.read_bytes())
        self.assertEqual({p.relative_to(source): p.read_bytes()
                          for p in source.rglob("*") if p.is_file()}, before)

    def test_fail_closed(self):
        dest = self.root / "out"
        source = self.sqlite_source(self.rows)
        with self.assertRaisesRegex(ValueError, "consent"):
            run(source, dest, "sqlite", "export", "acme", ("export", "acme-dev"), None)
        with self.assertRaisesRegex(ValueError, "cutover"):
            run(source, dest, "sqlite", "offboard", "acme", ("offboard", "acme"), None)
        self.assertFalse(dest.exists())
        dest.symlink_to(self.root / "absent")
        with self.assertRaises(FileExistsError):
            self.run_drill(source, dest, "sqlite", "offboard")
        self.assertTrue(dest.is_symlink())
        dest.unlink()
        Path(str(source) + "-wal").touch()
        with self.assertRaisesRegex(ValueError, "sidecar"):
            self.run_drill(source, dest, "sqlite", "export")
        self.assertFalse(dest.exists())

    def test_invalid_and_misbound_keys(self):
        for backend, make in (("sqlite", self.sqlite_source), ("regional", self.regional_source)):
            for key in ("agent/acme%2Fdev/x", "agent/acme/x/y", "agent/acme/..",
                        "agent//x", "other/acme/x", "agent/acme-dev/wrong"):
                with self.subTest(backend=backend, key=key):
                    with TemporaryDirectory(dir=self.root) as case:
                        root, self.root = self.root, Path(case)
                        try:
                            source = make([(key, 1, 1, self.rows[0][3], None)])
                            dest = self.root / "out"
                            with self.assertRaisesRegex(ValueError, "noncanonical|mismatch"):
                                self.run_drill(source, dest, backend, "export")
                            self.assertFalse(dest.exists())
                        finally:
                            self.root = root

    def test_regional_corruption(self):
        source = self.regional_source(self.rows)
        (source / (BLOBS + sha(self.rows[1][3]))).write_bytes(b"broken")
        dest = self.root / "out"
        with self.assertRaisesRegex(ValueError, "checksum"):
            self.run_drill(source, dest, "regional", "offboard")
        self.assertFalse(dest.exists())


if __name__ == "__main__":
    unittest.main()
