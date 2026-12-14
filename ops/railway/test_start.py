"""Exercise upgrade backups with committed WAL data and an interrupted restart."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from stage import stage
from start import backup_legacy_pair, worker_plan


class RoutingTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.images = self.root / "ops/railway/images"
        self.owner = dict(tenant="owner", agent="checks")

    def test_only_explicit_targets_get_distinct_workers(self):
        pools, workers = worker_plan(1, [], self.root, self.images)
        self.assertEqual(pools, {"personal": "shell", "workspace_1": "shell"})
        self.assertEqual(list(workers), ["shell"])
        pools, workers = worker_plan(1, [self.owner], self.root, self.images)
        self.assertEqual(pools["checks"], "build")
        self.assertEqual(set(workers), {"shell", "build"})
        routes = json.loads((self.root / "routes.json").read_bytes())
        self.assertEqual({r["agent"]: r["pool"] for r in routes}, pools)
        for pool, worker in workers.items():
            self.assertEqual(worker["REGIONAL_WORKER_POOL"], pool)
            self.assertEqual(worker["REGIONAL_WORKER_ROUTES"], str(self.root / "routes.json"))
            self.assertNotIn("REGIONAL_TOKEN", worker)
            self.assertNotIn("REGIONAL_CREDENTIALS", worker)
            self.assertNotIn("REGIONAL_VERIFIERS", worker)

    def test_reject_overlaps_missing_images_and_unsupported_targets(self):
        for targets in [self.owner, [self.owner, self.owner], [None],
                        [dict(self.owner, agent="personal")], [dict(self.owner, agent="workspace_31")],
                        [dict(self.owner, agent="../other")], [dict(self.owner, tenant="other")],
                        [dict(self.owner, profile="unknown")], [dict(self.owner, profile="bun")],
                        [dict(self.owner, profile="chromium")], [dict(self.owner, directory="/tmp")]]:
            with self.subTest(targets=targets), self.assertRaises(SystemExit):
                worker_plan(0, targets, self.root, self.images)

    def test_package_only_pinned_images_and_route_all_profiles(self):
        def pin(data):
            return {"size": len(data), "sha256": hashlib.sha256(data).hexdigest()}

        for profile in ["bun", "chromium"]:
            path = self.root / "profiles" / profile
            path.mkdir(parents=True)
            (path / "toolchain.json").write_text(json.dumps(dict(
                debian=pin(b"disk"), runtime=pin(b"bun"), index_bytes=1, max_image_bytes=64)))
        for name, data in [("debian.erofs", b"disk"), ("bun", b"bun"),
                           ("chromium.img", b"browser"), (".env", b"private")]:
            (self.root / name).write_bytes(data)
        config = self.root / "browser.json"
        config.write_text(json.dumps({"execution_profile": dict(
            directory=str(self.root), name="chromium", runtime=pin(b"browser"))}))
        stage(self.root, {"REGIONAL_BUN_TOOLS": str(self.root), "REGIONAL_CHROMIUM_CONFIG": str(config)})
        self.assertEqual(sorted(p.name for p in self.images.rglob("*") if p.is_file()),
                         ["bun", "chromium.img", "debian.erofs", "debian.erofs", "pin.json"])
        targets = [dict(self.owner, profile="bun"), dict(self.owner, agent="screens", profile="chromium")]
        pools, workers = worker_plan(0, targets, self.root, self.images)
        self.assertEqual(pools, {"personal": "shell", "checks": "bun", "screens": "chromium"})
        for name in ("chromium", "bun"):
            guest = json.loads(Path(workers[name]["REGIONAL_GUEST_CONFIG"]).read_bytes())
            profile = guest["execution_profile"]
            self.assertEqual(profile["name"], name)
            self.assertEqual(profile["directory"], str(self.images / name))
            if name == "chromium":
                self.assertEqual(profile["runtime"], pin(b"browser"))

    def test_packaging_refuses_changed_inputs(self):
        for symlink in [False, True]:
            with self.subTest(symlink=symlink), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp)
                (path / "profiles/bun").mkdir(parents=True)
                (path / "profiles/bun/toolchain.json").write_text(json.dumps(
                    {"runtime": {"size": 3, "sha256": hashlib.sha256(b"bun").hexdigest()}}))
                if symlink:
                    (path / "untrusted").write_bytes(b"bun")
                    (path / "bun").symlink_to(path / "untrusted")
                else:
                    (path / "bun").write_bytes(b"bad")
                with self.assertRaises(ValueError):
                    stage(path, {"REGIONAL_BUN_TOOLS": tmp})


class BackupTest(unittest.TestCase):
    def test_backup_once(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pair = (root / "authority.sqlite", root / "artifacts.sqlite")
            with closing(sqlite3.connect(pair[0])) as owner, closing(sqlite3.connect(pair[1])) as files:
                for db in (owner, files):
                    db.executescript("PRAGMA journal_mode=WAL; CREATE TABLE v(n); INSERT INTO v VALUES(1);")
                backup_legacy_pair(*pair)
                owner.executescript("UPDATE v SET n=2;")
                backup_legacy_pair(*pair)
                for path in pair:
                    with closing(sqlite3.connect(root / "before-workspace-api" / path.name)) as copy:
                        self.assertEqual(copy.execute("SELECT n FROM v").fetchone(), (1,))

    def test_current_schema_does_not_need_a_copy(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            pair = (root / "authority.sqlite", root / "artifacts.sqlite")
            pair[0].touch()
            with closing(sqlite3.connect(pair[1])) as db:
                db.execute("CREATE TABLE workspace_uploads(id)")
            backup_legacy_pair(*pair)
            self.assertFalse((root / "before-workspace-api").exists())


if __name__ == "__main__":
    unittest.main()
