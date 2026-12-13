"""Focused reachability and failure tests for the offline copy."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from workspace_restore import restore_pair
from workspace_snapshot import compact, export_pair, roots

A, B = "agent/t/a", "agent/t/b"


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE workspace_artifacts(scope, digest, body, PRIMARY KEY(scope,digest));
            CREATE TABLE workspace_links(scope, digest, owner, PRIMARY KEY(scope,digest));
            CREATE TABLE workspace_usage(scope, bytes, objects);
            CREATE TABLE workspace_uploads(scope, expires);
        """)

    def put(self, scope, kind, data):
        key = hashlib.sha256(f"regional-{kind}-v1\0".encode() + data).hexdigest()
        self.db.execute("INSERT INTO workspace_artifacts VALUES (?,?,?)", (scope, key, data))
        return key

    def test_link_is_only_reference_to_chunked_file(self):
        part = self.put(A, "file", b"kept")
        parts = self.put(A, "file", json.dumps([part]).encode())
        fork = self.put(A, "dir", json.dumps({"a": {"kind": "file", "id": "chunks:"+parts}}).encode())
        stale = self.put(A, "file", b"garbage")
        live = self.put(A, "dir", b"{}")
        for digest in [part, parts, fork, stale]:
            self.db.execute("INSERT INTO workspace_links VALUES (?,?,?)", (B, digest, A))
        self.assertEqual(compact(self.db, {A: (10, {live}), B: (10, {fork})}), 1)
        self.assertEqual(set(self.db.execute("SELECT digest FROM workspace_links")),
                         {(fork,), (parts,), (part,)})
        self.assertEqual(self.db.execute("SELECT objects FROM workspace_usage").fetchone(), (4,))

    def test_new_format_or_active_agent_fails_closed(self):
        self.db.execute("CREATE TABLE heads(key,rev,snapshot)")
        with sqlite3.connect(":memory:") as obj:
            obj.executescript("""
              CREATE TABLE rt_meta(id,format,key,revision);
              INSERT INTO rt_meta VALUES (1,1,'agent/t/a',2);
              CREATE TABLE regional_agent(id,version,body);
            """)
            state = {"runs": [], "workspace": {"digest": "a"}, "versions": {
                "origin": {"digest": "b"}, "recent": ["c"],
                "checkpoints": {"saved": {"digest": "d", "origin": {"digest": "e"}}}}}

            def inspect(version):
                obj.execute("DELETE FROM regional_agent")
                obj.execute("INSERT INTO regional_agent VALUES(1,?,?)", (version, json.dumps(state)))
                self.db.execute("DELETE FROM heads")
                self.db.execute("INSERT INTO heads VALUES(?,2,?)", (A, obj.serialize()))
                return roots(self.db)

            self.assertEqual(inspect(10)[A][1], set("abcde"))
            with self.assertRaises(ValueError):
                inspect(11)
            state["runs"].append({"status": "active"})
            with self.assertRaises(ValueError):
                inspect(10)
        obj.close()

    def backup(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        work = Path(temp.name)
        owner, artifacts = work / "owner", work / "artifacts"
        root = self.put(A, "dir", b"{}")
        self.db.commit()
        with closing(sqlite3.connect(artifacts)) as db:
            self.db.backup(db)
        with closing(sqlite3.connect(":memory:")) as obj, closing(sqlite3.connect(owner)) as db:
            obj.executescript("""
                CREATE TABLE rt_meta(id,format,key,revision);
                INSERT INTO rt_meta VALUES (1,1,'agent/t/a',1);
                CREATE TABLE regional_agent(id,version,body);
            """)
            state = {"runs": [], "workspace": {"digest": root}, "versions": {"recent": [], "checkpoints": {}}}
            obj.execute("INSERT INTO regional_agent VALUES(1,10,?)", (json.dumps(state),))
            db.execute("CREATE TABLE heads(key,epoch,rev,snapshot,due)")
            db.execute("INSERT INTO heads VALUES(?,1,1,?,NULL)", (A, obj.serialize()))
            db.commit()
        backup = work / "backup"
        export_pair(owner, artifacts, backup)
        return backup, work / "restored"

    def test_restore_copies_a_verified_pair_and_never_replaces_a_directory(self):
        backup, target = self.backup()
        before = {p.name: p.read_bytes() for p in backup.iterdir()}
        pin = hashlib.sha256(before["manifest.json"]).hexdigest()
        report = restore_pair(backup, target, pin)
        self.assertEqual(report["manifestSha256"], pin)
        self.assertEqual({p.name for p in target.iterdir()}, {"authority.sqlite", "artifacts.sqlite"})
        for path in target.iterdir():
            self.assertEqual(path.read_bytes(), before[path.name])
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertFalse(path.samefile(backup / path.name))
        with self.assertRaisesRegex(ValueError, "already exists"):
            restore_pair(backup, target)
        self.assertEqual(before, {p.name: p.read_bytes() for p in backup.iterdir()})

    def test_restore_rejects_wrong_pin_sidecars_and_damaged_files_before_publication(self):
        backup, target = self.backup()
        initial = set(target.parent.iterdir())
        with self.assertRaisesRegex(ValueError, "wrong backup manifest"):
            restore_pair(backup, target, "0" * 64)
        sidecar = backup / "authority.sqlite-wal"
        sidecar.touch()
        with self.assertRaisesRegex(ValueError, "sidecar"):
            restore_pair(backup, target)
        sidecar.unlink()
        for name in ["authority.sqlite", "artifacts.sqlite"]:
            path = backup / name
            data = path.read_bytes()
            path.unlink()
            with self.assertRaisesRegex(ValueError, "missing backup file"):
                restore_pair(backup, target)
            path.write_bytes(data[:-1])
            with self.assertRaisesRegex(ValueError, "checksum mismatch"):
                restore_pair(backup, target)
            path.write_bytes(data)
        self.assertEqual(set(target.parent.iterdir()), initial)

    def test_restore_rechecks_graph_even_when_both_file_hashes_match(self):
        backup, target = self.backup()
        artifacts = backup / "artifacts.sqlite"
        with closing(sqlite3.connect(artifacts)) as db, db:
            db.execute("DELETE FROM workspace_artifacts")
        path = backup / "manifest.json"
        manifest = json.loads(path.read_bytes())
        manifest["sha256"][artifacts.name] = hashlib.sha256(artifacts.read_bytes()).hexdigest()
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, "missing dir"):
            restore_pair(backup, target)
        self.assertFalse(target.exists())

    def test_corruption_fails_closed(self):
        key = self.put(A, "dir", b"{}")
        self.db.execute("UPDATE workspace_artifacts SET body=x'00'")
        with self.assertRaisesRegex(ValueError, "corrupt"):
            compact(self.db, {A: (10, {key})})


if __name__ == "__main__":
    unittest.main()
