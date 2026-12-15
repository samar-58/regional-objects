"""Reachability and failure tests for inventory, offline compaction and restore."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from workspace_inventory import inventory
from workspace_restore import restore_pair
from workspace_snapshot import compact, export_pair, mark, roots, scan_heads

A, B = "agent/t/a", "agent/t/b"


class SnapshotTest(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE workspace_artifacts(scope, digest, body, PRIMARY KEY(scope,digest));
            CREATE TABLE workspace_links(scope, digest, owner, PRIMARY KEY(scope,digest));
            CREATE TABLE workspace_usage(scope, bytes, objects);
            CREATE TABLE workspace_uploads(scope, id, spec, expires, PRIMARY KEY(scope,id));
            CREATE TABLE workspace_parts(scope, id, offset, data, PRIMARY KEY(scope,id,offset),
                FOREIGN KEY(scope,id) REFERENCES workspace_uploads(scope,id) ON DELETE CASCADE);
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
            self.assertEqual(inspect(11)[A][1], set("abcde"))
            with self.assertRaises(ValueError):
                inspect(12)
            state["runs"].append({"status": "active"})
            with self.assertRaises(ValueError):
                inspect(10)
        obj.close()

    def pair(self, heads):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        work = Path(temp.name)
        owner, artifacts = work / "owner", work / "artifacts"
        self.db.commit()
        with closing(sqlite3.connect(artifacts)) as db:
            self.db.backup(db)
        with closing(sqlite3.connect(owner)) as db:
            db.execute("CREATE TABLE heads(key,epoch,rev,snapshot,due)")
            for key, version, state in heads:
                with closing(sqlite3.connect(":memory:")) as obj:
                    obj.executescript("""
                        CREATE TABLE rt_meta(id,format,key,revision);
                        CREATE TABLE regional_agent(id,version,body);
                    """)
                    obj.execute("INSERT INTO rt_meta VALUES (1,1,?,1)", (key,))
                    obj.execute("INSERT INTO regional_agent VALUES(1,?,?)", (version, json.dumps(state)))
                    db.execute("INSERT INTO heads VALUES(?,1,1,?,NULL)", (key, obj.serialize()))
            db.commit()
        return owner, artifacts

    def backup(self):
        root = self.put(A, "dir", b"{}")
        state = {"runs": [], "workspace": {"digest": root}, "versions": {"recent": [], "checkpoints": {}}}
        owner, artifacts = self.pair([(A, 10, state)])
        work = owner.parent
        backup = work / "backup"
        export_pair(owner, artifacts, backup)
        return backup, work / "restored"

    def test_compaction_reports_file_sizes_and_only_reclaims_space_in_copy(self):
        root = self.put(A, "dir", b"{}")
        self.put(A, "file", b"x" * (256 << 10))
        state = {"runs": [], "workspace": {"digest": root}, "versions": {"recent": [], "checkpoints": {}}}
        authority, artifacts = self.pair([(A, 10, state)])
        original = artifacts.read_bytes()
        backup = authority.parent / "backup"
        report = export_pair(authority, artifacts, backup)
        self.assertEqual(report["removedArtifacts"], 1)
        self.assertEqual(report["capturedArtifactBytes"], len(original))
        self.assertLess(report["compactedArtifactBytes"], report["capturedArtifactBytes"])
        self.assertEqual(report["compactedArtifactBytes"], (backup / "artifacts.sqlite").stat().st_size)
        self.assertEqual(report["authorityBytes"], (backup / "authority.sqlite").stat().st_size)
        self.assertEqual(report, json.loads((backup / "manifest.json").read_bytes()))
        self.assertEqual(artifacts.read_bytes(), original)
        pin = hashlib.sha256((backup / "manifest.json").read_bytes()).hexdigest()
        destination = authority.parent / "new"
        restore_pair(backup, destination, pin)
        self.assertEqual(inventory(destination / "authority.sqlite", destination / "artifacts.sqlite")
                         ["unreferenced"]["artifacts"], 0)

    def test_inventory_matches_compaction_without_changing_sources(self):
        # Five distinct roots. The same physical blob is reached from every pin.
        blob = self.put(A, "file", b"shared")
        pins = [self.put(A, "dir", json.dumps({key: {"kind": "file", "id": blob}}).encode())
                for key in "abcde"]
        state = {"runs": [], "workspace": {"digest": pins[0]}, "versions": {
            "recent": [pins[1]], "origin": {"digest": pins[2]},
            "checkpoints": {"saved": {"digest": pins[3], "origin": {"digest": pins[4]}}}}}
        stale = self.put(A, "file", b"unused")
        self.put("layer/t", "file", b"unused")
        self.put(B, "file", b"old")
        old = self.put(B, "dir", b"{}")
        self.db.execute("INSERT INTO workspace_links VALUES (?,?,?)", (A, old, B))
        self.db.executemany("INSERT INTO workspace_uploads VALUES(?,?,'{}',unixepoch()+?)",
                            [(A, "empty", 3600), (A, "data", 3600), (A, "expired", -1)])
        self.db.executemany("INSERT INTO workspace_parts VALUES(?,?,?,?)",
                            [(A, "data", 0, b"abc"), (A, "data", 3, b"de"), (A, "expired", 0, b"x")])
        args = self.pair([(A, 10, state), (B, 9, {"runs": [], "workspace": {"digest": old}})])
        before = [p.read_bytes() for p in args]
        report = inventory(*args)
        self.assertEqual([p.read_bytes() for p in args], before)
        self.assertFalse(report["liveDeletionAllowed"])
        self.assertEqual(report["rootPins"], 6)
        self.assertEqual(report["retained"]["artifacts"], 9)
        self.assertEqual(report["unreferenced"], {"artifacts": 1, "bytes": 6, "links": 1})
        self.assertEqual(report["uploads"], {
            "pending": {"sessions": 2, "parts": 2, "bytes": 5},
            "expired": {"sessions": 1, "parts": 1, "bytes": 1}})
        backup = args[0].parent / "copy"
        self.assertEqual(export_pair(*args, backup)["removedArtifacts"], 1)
        copied = inventory(backup / "authority.sqlite", backup / "artifacts.sqlite")
        self.assertEqual(copied["retained"], report["retained"])
        self.assertEqual(copied["uploads"]["pending"], report["uploads"]["pending"])
        self.assertFalse(any(copied["uploads"]["expired"].values()))
        self.assertFalse(any(copied["unreferenced"].values()))
        with closing(sqlite3.connect(backup / "artifacts.sqlite")) as db:
            self.assertEqual(db.execute("SELECT scope FROM workspace_artifacts WHERE digest=?",
                                        (stale,)).fetchall(), [("layer/t",)])

    def test_active_run_can_be_counted_but_never_compacted(self):
        head = self.put(A, "dir", b"{}")
        self.put(A, "file", b"staged")
        state = {"runs": [{"status": "active"}], "workspace": {"digest": head},
                 "versions": {"recent": [], "checkpoints": {}}}
        args = self.pair([(A, 10, state)])
        report = inventory(*args)
        self.assertEqual(report["activeAgents"], 1)
        self.assertEqual(report["unreferenced"]["artifacts"], 1)
        self.assertFalse(report["liveDeletionAllowed"])
        target = args[0].parent / "backup"
        with self.assertRaisesRegex(ValueError, "active run"):
            export_pair(*args, target)
        self.assertFalse(target.exists())

    def test_unpublished_fork_can_become_the_only_reference(self):
        # The source has rolled past the selected root. The destination has
        # staged its link but has not yet published the fork.
        shared = self.put(A, "dir", b"{}")
        current = self.put(A, "dir", b'{"link":{"kind":"symlink","id":"x"}}')
        empty = self.put(B, "dir", b'{"link":{"kind":"symlink","id":"y"}}')
        self.db.execute("INSERT INTO workspace_links VALUES (?,?,?)", (B, shared, A))

        def state(digest):
            return {"runs": [], "workspace": {"digest": digest}, "versions": {"recent": [], "checkpoints": {}}}

        before = inventory(*self.pair([(A, 10, state(current)), (B, 10, state(empty))]))
        self.assertEqual(before["unreferenced"], {"artifacts": 1, "bytes": 2, "links": 1})
        self.assertFalse(before["liveDeletionAllowed"])
        fork = state(shared)
        fork["versions"]["recent"].append(empty)
        after = inventory(*self.pair([(A, 10, state(current)), (B, 10, fork)]))
        self.assertFalse(any(after["unreferenced"].values()))
        self.assertEqual(after["retained"]["links"], 1)

    def test_legacy_links_pin_a_later_legacy_scope_once(self):
        first = self.put(A, "dir", b"{}")
        second = self.put(B, "dir", b"{}")
        linked = self.put(B, "file", b"legacy")
        self.db.execute("INSERT INTO workspace_links VALUES (?,?,?)", (A, linked, B))
        args = self.pair([(key, 9, {"runs": [], "workspace": {"digest": root}})
                          for key, root in [(A, first), (B, second)]])
        self.assertEqual(inventory(*args)["retained"], {"artifacts": 3, "bytes": 10, "links": 1})
        self.assertEqual(export_pair(*args, args[0].parent / "copy")["removedArtifacts"], 0)

    def test_inventory_rejects_wal_authority_change_and_pins_artifact_view(self):
        backup, _ = self.backup()
        owner, data = backup / "authority.sqlite", backup / "artifacts.sqlite"
        with closing(sqlite3.connect(owner)) as writer:
            writer.execute("PRAGMA journal_mode=WAL")

            def change_head(reader):
                result = scan_heads(reader)
                writer.execute("UPDATE heads SET epoch=epoch+1")
                writer.commit()
                return result

            with patch("workspace_inventory.scan_heads", change_head), self.assertRaisesRegex(
                    ValueError, "authority changed"):
                inventory(owner, data)
        with closing(sqlite3.connect(data)) as writer:
            writer.execute("PRAGMA journal_mode=WAL")

            def stage(reader, agents):
                mark(reader, agents)
                self.assertTrue(reader.in_transaction)
                writer.execute("INSERT INTO workspace_artifacts VALUES(?, 'new', x'00')", (A,))
                writer.commit()

            with patch("workspace_inventory.mark", stage):
                self.assertEqual(inventory(owner, data)["unreferenced"]["artifacts"], 0)
            self.assertEqual(inventory(owner, data)["unreferenced"]["artifacts"], 1)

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
