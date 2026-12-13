"""Focused reachability and failure tests for the offline copy."""
import hashlib
import json
import sqlite3
import unittest

from workspace_snapshot import compact, roots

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

    def test_corruption_fails_closed(self):
        key = self.put(A, "dir", b"{}")
        self.db.execute("UPDATE workspace_artifacts SET body=x'00'")
        with self.assertRaisesRegex(ValueError, "corrupt"):
            compact(self.db, {A: (10, {key})})


if __name__ == "__main__":
    unittest.main()
