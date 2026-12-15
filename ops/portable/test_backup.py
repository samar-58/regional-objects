"""Run with python3 -B -m unittest discover -s ops/portable. No release tools required."""
from contextlib import closing
import json
from pathlib import Path
import shutil
import sqlite3
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
import backup
import test_workspace_snapshot as fixtures
from workspace_inventory import inventory


class Portable(unittest.TestCase):
    def setUp(self):
        # Reuse the same object images and schema as the snapshot/restore tests.
        fixture = fixtures.SnapshotTest()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        root = fixture.put(fixtures.A, "dir", b"{}")
        self.state = {"workspace": {"digest": root}, "runs": [],
                      "versions": {"recent": [], "checkpoints": {}}}
        fixture.put(fixtures.A, "file", b"not published")
        fixture.db.execute("INSERT INTO workspace_uploads VALUES(?, 'expired', '{}', 0)", (fixtures.A,))
        self.pair = fixture.pair([(fixtures.A, 10, self.state)])
        self.work = self.pair[0].parent
        self.repo = self.work / "archive"
        self.repo.mkdir(mode=0o700)
        self.destination = self.work / "restored"
        self.fixture = fixture

    def create(self):
        return backup.capture(*self.pair, self.repo, fenced=True, allow_same_device=True)

    def test_identical_replay_is_create_only_and_survives_transfer(self):
        original = [p.read_bytes() for p in self.pair]
        first = self.create()
        entries = {p: p.stat().st_ino for p in self.repo.iterdir()}
        self.assertTrue(first["created"] and first["restoreVerified"])
        self.assertTrue(all(p.stat().st_mode & 0o777 == 0o400 for p in entries))
        again = self.create()
        self.assertEqual(first["pin"], again["pin"])
        self.assertFalse(again["created"])
        self.assertEqual(again["newBlockBytes"], 0)
        self.assertEqual(again["pairBytes"], again["reusedBlockBytes"])
        self.assertEqual(entries, {p: p.stat().st_ino for p in self.repo.iterdir()})
        self.assertEqual(original, [p.read_bytes() for p in self.pair])
        transferred = self.work / "elsewhere"
        shutil.copytree(self.repo, transferred)
        restored = backup.restore(transferred, first["pin"], self.destination)
        self.assertEqual(restored, backup.verify(transferred, first["pin"]))
        self.assertEqual(restored["sha256"], first["sha256"])
        # Incremental mode explicitly preserves unreachable rows and staged uploads.
        restored_inventory = inventory(*(self.destination / name for name in backup.DATABASES))
        self.assertEqual(restored_inventory, inventory(*self.pair))
        self.assertEqual(restored_inventory["unreferenced"]["artifacts"], 1)
        self.assertEqual(restored_inventory["uploads"]["expired"]["sessions"], 1)

    def test_second_version_does_not_replace_the_first(self):
        first = self.create()
        with closing(sqlite3.connect(self.pair[0])) as db:
            db.execute("UPDATE heads SET epoch=2")
            db.commit()
        second = self.create()
        self.assertNotEqual(first["pin"], second["pin"])
        self.assertGreater(second["newBlockBytes"], 0)
        self.assertGreater(second["reusedBlockBytes"], 0)
        for report in (second, first):
            self.assertEqual(backup.verify(self.repo, report["pin"])["sha256"], report["sha256"])

    def test_fence_private_repository_and_distinct_device(self):
        with self.assertRaisesRegex(ValueError, "stop all writers"):
            backup.capture(*self.pair, self.repo, fenced=False, allow_same_device=True)
        with self.assertRaisesRegex(ValueError, "source device"):
            backup.capture(*self.pair, self.repo, fenced=True)
        self.repo.chmod(0o755)
        with self.assertRaisesRegex(ValueError, "private repository"):
            self.create()
        self.assertEqual(list(self.repo.iterdir()), [])

    def test_active_or_damaged_sources_never_publish(self):
        self.state["runs"] = [{"status": "active"}]
        self.pair = self.fixture.pair([(fixtures.A, 10, self.state)])
        with self.assertRaisesRegex(ValueError, "active run"):
            self.create()
        self.state["runs"] = []
        self.fixture.db.execute("UPDATE workspace_artifacts SET body=x'1234'")
        self.pair = self.fixture.pair([(fixtures.A, 10, self.state)])
        with self.assertRaisesRegex(ValueError, "corrupt dir"):
            self.create()
        self.assertEqual(list(self.repo.iterdir()), [])

    def test_restore_rehearsal_must_pass_before_publication(self):
        with patch.object(backup, "restore_pair", side_effect=ValueError("restore failed")):
            with self.assertRaisesRegex(ValueError, "restore failed"):
                self.create()
        self.assertFalse(list(self.repo.glob("*.json")))
        # An interrupted publication can leave unreferenced blocks. A retry
        # verifies them before use and never deletes objects it did not write.
        self.assertEqual(self.create()["newBlockBytes"], 0)

    def test_corruption_is_detected_on_capture_and_restore(self):
        first = self.create()
        index = self.repo / (first["pin"] + ".json")
        block = self.repo / json.loads(index.read_bytes())["blocks"]["artifacts.sqlite"][0]
        block.chmod(0o600)
        block.write_bytes(b"damaged")
        with self.assertRaisesRegex(ValueError, "damaged repository object"):
            self.create()
        self.assertEqual(block.read_bytes(), b"damaged")
        with self.assertRaisesRegex(ValueError, "damaged repository object"):
            backup.restore(self.repo, first["pin"], self.destination)
        block.unlink()
        block.symlink_to(self.pair[0])
        with self.assertRaisesRegex(ValueError, "regular repository file"):
            backup.verify(self.repo, first["pin"])
        self.assertFalse(self.destination.exists())

    def test_index_is_pinned_and_paths_are_never_trusted(self):
        first = self.create()
        target = self.repo / (first["pin"] + ".json")
        altered = json.loads(target.read_bytes())
        altered["blocks"]["artifacts.sqlite"][0] = "../artifacts"
        target.chmod(0o600)
        target.write_text(json.dumps(altered))
        with self.assertRaisesRegex(ValueError, "damaged repository object"):
            backup.restore(self.repo, first["pin"], self.destination)
        pin = backup.sha(target.read_bytes())
        target.rename(self.repo / (pin + ".json"))
        for value in ("../bad", pin):
            with self.assertRaisesRegex(ValueError, "invalid SHA-256"):
                backup.restore(self.repo, value, self.destination)
        self.assertFalse(self.destination.exists())

    def test_restore_never_overwrites_or_mutates_repository(self):
        first = self.create()
        self.destination.mkdir()
        with self.assertRaisesRegex(ValueError, "destination already exists"):
            backup.restore(self.repo, first["pin"], self.destination)
        with self.assertRaisesRegex(ValueError, "outside the backup repository"):
            backup.restore(self.repo, first["pin"], self.repo / "new")
        self.assertFalse(list(self.destination.iterdir()))


if __name__ == "__main__":
    unittest.main()
