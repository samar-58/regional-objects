"""Exercise Railway routing, volume pressure reporting and upgrade backups."""
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from stage import stage
from start import VolumeMonitor, backup_legacy_pair, local_heartbeat, worker_plan


class RoutingTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.images = self.root / "ops/railway/images"
        self.owner = dict(tenant="owner", agent="checks")

    def bindings(self, worker):
        self.assertEqual(worker["REGIONAL_WORKERS"], "1")
        self.assertEqual(worker["REGIONAL_WORKER_ROUTES"], str(self.root / "routes.json"))
        self.assertNotIn("REGIONAL_GUEST_CONFIG", worker)
        self.assertNotIn("REGIONAL_WORKER_POOL", worker)
        self.assertNotIn("REGIONAL_TOKEN", worker)
        self.assertNotIn("REGIONAL_CREDENTIALS", worker)
        self.assertNotIn("REGIONAL_VERIFIERS", worker)
        labels = json.loads(Path(worker["REGIONAL_WORKER_POOLS"]).read_bytes())
        bindings = {item["pool"]: Path(item["guest_config"]) for item in labels}
        self.assertEqual(len(bindings), len(labels))
        return bindings

    def test_heartbeat_is_loopback_and_rotates_without_worker_access(self):
        worker, server = {}, {}
        local_heartbeat(worker, server, 9001)
        token = worker["REGIONAL_HEARTBEAT_TOKEN"]
        self.assertRegex(token, "^[a-f0-9]{64}$")
        self.assertEqual(server, {"REGIONAL_HEARTBEAT_TOKEN": token})
        self.assertEqual(worker["REGIONAL_HEARTBEAT_URL"], "http://127.0.0.1:9001")
        self.assertNotIn("REGIONAL_WORKER_TOKEN", worker)
        local_heartbeat(worker, server, 9001)
        self.assertNotEqual(token, server["REGIONAL_HEARTBEAT_TOKEN"])

    def test_all_routed_profiles_share_one_worker_slot(self):
        pools, worker = worker_plan(1, [], self.root, self.images)
        self.assertEqual(pools, {"personal": "shell", "workspace_1": "shell"})
        self.assertEqual(list(self.bindings(worker)), ["shell"])
        pools, worker = worker_plan(1, [self.owner], self.root, self.images)
        self.assertEqual(pools["checks"], "build")
        bindings = self.bindings(worker)
        self.assertEqual(set(bindings), {"shell", "build"})
        self.assertEqual(bindings["shell"], self.root / "guest-shell.json")
        routes = json.loads((self.root / "routes.json").read_bytes())
        self.assertEqual({r["agent"]: r["pool"] for r in routes}, pools)

    def test_only_opted_in_shells_use_the_single_preboot_slot(self):
        for option in ["", "-1", "0", "10001", " 5", "1.2"]:
            with self.subTest(option=option), self.assertRaises(SystemExit):
                worker_plan(1, [self.owner], self.root, self.images, option)
        for option in [None, "2000", "10000"]:
            _, worker = worker_plan(1, [self.owner], self.root, self.images, option)
            configs = self.bindings(worker)
            shell = json.loads(configs["shell"].read_bytes())
            self.assertEqual(shell.get("preboot_idle_ms"), int(option) if option else None)
            self.assertTrue(shell["wasm_baseline_only"])
            self.assertNotIn("preboot_idle_ms", json.loads(configs["build"].read_bytes()))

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
        pools, worker = worker_plan(0, targets, self.root, self.images)
        bindings = self.bindings(worker)
        self.assertEqual(set(bindings), {"shell", "bun", "chromium"})
        self.assertEqual(pools, {"personal": "shell", "checks": "bun", "screens": "chromium"})
        for name in ("chromium", "bun"):
            guest = json.loads(bindings[name].read_bytes())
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


class ContextTest(unittest.TestCase):
    def test_private_portable_context_uses_no_uploader_and_refuses_overwrites(self):
        repo = Path(__file__).resolve().parents[2]
        if not (repo / ".git").exists():
            self.skipTest("Packaging requires a Git checkout")
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            context = directory / "offline build"
            # Even a regression into the upload branch must stay offline.
            cli = directory / "bunx"
            cli.write_text('#!/bin/sh\ntouch "$MARKER"\nexit 1\n')
            cli.chmod(0o700)
            marker = directory / "attempted"
            env = dict(PATH=f"{tmp}:{os.environ['PATH']}", MARKER=str(marker))

            def prepare(*args, **extra):
                return subprocess.run(["bash", "ops/railway/deploy.sh", *args], env={**env, **extra},
                                      cwd=repo, capture_output=True, text=True)

            result = prepare("--prepare", context)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(context.stat().st_mode & 0o077, 0)
            self.assertEqual((context / "Dockerfile").read_bytes(),
                             (context / "ops/railway/Dockerfile").read_bytes())
            if "COPY LICENSE " in (context / "Dockerfile").read_text():
                for notice in ["LICENSE", "THIRD_PARTY.md"]:
                    committed = subprocess.check_output(["git", "show", f"HEAD:{notice}"], cwd=repo)
                    self.assertEqual((context / notice).read_bytes(), committed)
            for source in ["build.rs", "src/startup.rs", "src/web.js"]:
                self.assertTrue((context / "guests/embedded" / source).is_file())
            for script in ["workspace_snapshot", "workspace_inventory", "workspace_restore", "local_snapshot"]:
                self.assertTrue((context / f"ops/{script}.py").is_file())
            self.assertFalse((context / ".git").exists())
            self.assertFalse((context / "ops/railway/images").exists())
            (context / "private").touch()
            self.assertNotEqual(prepare("--prepare", context).returncode, 0)
            self.assertTrue((context / "private").is_file())
            self.assertEqual(prepare("--prepare").returncode, 2)
            self.assertEqual(prepare("--unknown", context).returncode, 2)
            missing = directory / "failed"
            self.assertNotEqual(prepare("--prepare", missing, REGIONAL_BUN_TOOLS=tmp).returncode, 0)
            self.assertFalse(missing.exists())
            self.assertFalse(marker.exists())


class VolumeTest(unittest.TestCase):
    @staticmethod
    def blocks(used):
        # Ten of 110 blocks are reserved for root.
        return SimpleNamespace(f_blocks=110, f_bfree=110-used, f_bavail=100-used, f_frsize=4096)

    def test_pressure_and_recovery_account_for_reserved_space(self):
        monitor = VolumeMonitor()
        with patch("start.os.statvfs") as sample, patch("builtins.print") as log:
            for i, used in enumerate([74, 75, 89, 90, 101, 85, 32]):
                sample.return_value = self.blocks(used)
                monitor.poll(i*30)
            messages = [json.loads(c.args[0]) for c in log.call_args_list]
        self.assertEqual([item["status"] for item in messages],
                         ["ok", "warning", "critical", "warning", "ok"])
        self.assertEqual(messages[2], dict(event="runtime_volume", level="error", status="critical",
                                           used_bytes=90*4096, available_bytes=10*4096, used_percent=90))

    def test_cheap_sampling_and_rate_limited_reminders(self):
        monitor = VolumeMonitor()
        with patch("start.os.statvfs", return_value=self.blocks(30)) as sample, \
                patch("builtins.print") as log:
            for tick in range(3600*4+1):
                monitor.poll(tick/4)
            self.assertEqual(sample.call_count, 121)
            self.assertEqual(log.call_count, 2)
            sample.return_value = self.blocks(85)
            for t in [3630, 3900, 3930]:
                monitor.poll(t)
            self.assertEqual(log.call_count, 4)

    def test_unavailable_metrics_do_not_leak_details_or_stop_supervision(self):
        zero = SimpleNamespace(f_blocks=0, f_bfree=0, f_bavail=0, f_frsize=4096)
        samples = [OSError("/sensitive/path"), zero, self.blocks(101)]
        with patch("start.os.statvfs", side_effect=samples), patch("builtins.print") as log:
            monitor = VolumeMonitor()
            for t in [0, 30, 60]:
                monitor.poll(t)
            unknown, full = [json.loads(c.args[0]) for c in log.call_args_list]
        self.assertEqual(unknown, dict(event="runtime_volume", level="warn", status="unknown"))
        self.assertEqual((full["status"], full["available_bytes"]), ("critical", 0))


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
