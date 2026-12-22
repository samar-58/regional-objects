"""Offline contract tests. No daemon, network, or cloud account required."""
from contextlib import closing, contextmanager, nullcontext
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import benchmark
import container_control as control
import meter
import repair


def trace(count=1):
    return repair.manifest(count, 42, 0, 0, 90_000)


class TraceTest(unittest.TestCase):
    def test_repeatable_trace(self):
        self.assertEqual(repair.canonical(trace(10)), repair.canonical(trace(10)))
        self.assertEqual(len({t["id"] for t in trace(10)["tasks"]}), 10)
        self.assertEqual([t["arrivalMs"] for t in repair.manifest(3, 1, 123, 0, 500)["tasks"]],
                         [0, 123, 246])
        for args in [(0, 1, 0, 0, 1), (1, -1, 0, 0, 1), (1, 1, -1, 0, 1), (1, 1, 0, 1, 1)]:
            with self.assertRaises(ValueError):
                repair.manifest(*args)

    def test_one_outcome_per_arrival(self):
        first, second = trace(2)["tasks"]
        for rows in [[first], [first, first], [second, first], [first, dict(id="extra")]]:
            with self.assertRaises(ValueError):
                benchmark.score(trace(2), rows, 1, {"valid": False}, None)

    def test_deadline_includes_queue_and_drain(self):
        task = trace()["tasks"][0]
        row = benchmark.dispatch(None, None, trace(), task, time.monotonic() - 91)
        self.assertEqual(row["status"], "skipped")
        fake = SimpleNamespace(session=lambda row: nullcontext())
        with patch.object(benchmark, "exercise"), patch.object(time, "monotonic", side_effect=[0, 0, 91, 91]):
            row = benchmark.dispatch(fake, None, trace(), task, 0)
        self.assertEqual(row["status"], "timeout")

    def test_rejection_preserves_status_without_response_body(self):
        def rejected(backend, folder, row, wait_ms, deadline):
            row["stage"] = "submitBuild"
            raise RuntimeError("POST /jobs returned HTTP 409, expected 200: private response")

        fake = SimpleNamespace(session=lambda row: nullcontext())
        with patch.object(benchmark, "exercise", rejected):
            row = benchmark.dispatch(fake, None, trace(), trace()["tasks"][0], time.monotonic())
        self.assertEqual(row["status"], "rejected")
        self.assertEqual(row["reason"], "HTTP 409")
        self.assertNotIn("private response", str(row))

    def test_failures_have_infinite_latency_and_no_free_capacity(self):
        data = trace(2)
        data["waitMs"] = 1000
        rows = [dict(t, status="verified", latencyMs=1500, bundleSha256="abc") for t in data["tasks"]]
        usage = dict(valid=True, cpuSeconds=11, memoryGiBSeconds=20)
        result = benchmark.score(data, rows, 1800, usage, 2)
        self.assertTrue(result["qualityPassed"])
        self.assertEqual(result["p95ExcludingWaitMs"], 500)
        self.assertEqual(result["normalizedHostOnly"]["usdPerVerified"], .5)
        self.assertEqual(result["verifiedPerServerHour"], 4)
        rows[1]["bundleSha256"] = "changed"
        self.assertFalse(benchmark.score(data, rows, 1800, usage, 2)["qualityPassed"])
        rows[1]["status"] = "invalid"
        result = benchmark.score(data, rows, 1800, usage, 2)
        self.assertIsNone(result["p95ExcludingWaitMs"])
        self.assertEqual(result["cpuSecondsPerVerified"], 11)
        self.assertEqual(result["normalizedHostOnly"]["usdPerVerified"], 1)
        rows[0]["status"] = "skipped"
        result = benchmark.score(data, rows, 1800, usage, 2)
        self.assertFalse(result["qualityPassed"])
        self.assertIsNone(result["normalizedHostOnly"]["usdPerVerified"])
        self.assertNotIn("normalizedHostOnly", benchmark.score(data, rows, 1, dict(valid=False), 2))

    def test_setup_failure_counts_all_tasks_and_redacts_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "run"
            args = SimpleNamespace(out=out, slice=None, service_cgroup=[], backend="container",
                                   host_usd_hour=None)
            with patch.object(benchmark, "control", side_effect=RuntimeError("private body")):
                report = benchmark.run(args, trace(3))
            self.assertEqual(report["summary"]["outcomes"], {"skipped": 3})
            self.assertEqual(report["manifestSha256"], repair.sha((out / "manifest.json").read_bytes()))
            self.assertEqual(len((out / "outcomes.jsonl").read_text().splitlines()), 3)
            self.assertFalse(any(b"private body" in p.read_bytes() for p in out.iterdir()))
            with self.assertRaises(FileExistsError):
                benchmark.run(args, trace(3))


class StubContainer:
    image = "sha256:" + "d" * 64
    name = None
    output = repair.EXPECTED
    diagnostic = "(fail) zero\n3 pass\n1 fail"

    def __init__(self, folder):
        self.folder = folder / "scratch"

    def start(self):
        self.name = "stub"

    def stop(self):
        self.name = None

    def run(self, command):
        if command == repair.TEST:
            return 1, self.diagnostic
        bundle = (self.folder / "main.ts").read_bytes()
        (self.folder / "dist").mkdir()
        (self.folder / "dist/app.js").write_bytes(bundle)
        (self.folder / "result.txt").write_bytes(self.output)
        return 0, f"4 pass\n0 fail\n{repair.sha(bundle)}  dist/app.js\n"


@contextmanager
def store(policy="warm"):
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp).resolve()
        yield control.Store(folder, StubContainer(folder), policy), folder


class ControlTest(unittest.TestCase):
    def run_one(self, backend, folder):
        return benchmark.dispatch(backend, folder, trace(), trace()["tasks"][0], time.monotonic())

    def test_replay_and_policy(self):
        for policy, launches in [("warm", 1), ("stop", 2)]:
            with store(policy) as (backend, folder):
                row = self.run_one(backend, folder)
                self.assertEqual(row["status"], "verified", row)
                self.assertEqual(row["launchesObserved"], launches)
                self.assertEqual(row["admittedJobs"], [job["id"] for job in row["jobs"]])
                self.assertEqual([job["source_current"] for job in row["jobs"]], [True, False])
                self.assertEqual(row["bundleSha256"], repair.sha(repair.PROJECT["main.ts"].encode()))
                with closing(sqlite3.connect(backend.db)) as db:
                    self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone()[0], 2)
                ticket = json.loads((folder / (row["id"] + "-build.json")).read_bytes())
                with self.assertRaisesRegex(repair.InvalidRepair, "conflict"):
                    backend.submit(dict(ticket, command=repair.TEST))
                with self.assertRaisesRegex(repair.InvalidRepair, "stale"):
                    backend.write(row["input"], "count.ts", "wrong", "stale")
                with self.assertRaisesRegex(repair.InvalidRepair, "root"):
                    backend.artifact(ticket["id"], "wrong", "result.txt")

    def test_reject_wrong_diagnostic_and_changed_bytes(self):
        with store() as (backend, folder):
            backend.container.diagnostic = "unexpected exit"
            row = self.run_one(backend, folder)
            self.assertEqual(row["status"], "invalid")
            self.assertEqual(len(row["jobs"]), 1)
        with store() as (backend, folder):
            backend.container.output = b"count 0\r\n"
            row = self.run_one(backend, folder)
            self.assertEqual(row["status"], "invalid")
            self.assertEqual(row["reason"], "wrong artifact bytes")

    def test_cancellation_fences_delayed_publication(self):
        release = threading.Event()
        with store() as (backend, folder), backend.session({}):
            backend.container.run = lambda command: (release.wait(5), "finished")
            backend.submit(dict(id="cancel", head=backend.snapshot()["digest"],
                                image=backend.image, command=repair.TEST))
            try:
                with self.assertRaises(TimeoutError):
                    backend.wait("cancel", time.monotonic() - 1)
            finally:
                release.set()
            with self.assertRaisesRegex(repair.InvalidRepair, "publication rejected"):
                backend.pending["cancel"].result(timeout=5)
            with closing(sqlite3.connect(backend.db)) as db:
                job = backend.inspect(db, "cancel")
                self.assertEqual(job["status"], "cancelled")
                self.assertIsNone(job["output"])

    @unittest.skipUnless(shutil.which("bun") and shutil.which("sha256sum"), "optional local fixture")
    def test_native_fixture_with_docker_cli_double(self):
        # Only these two reviewed commands ever run on the host, in a private directory.
        run = subprocess.run
        if run(["bun", "--version"], capture_output=True, text=True).stdout.strip() != repair.BUN:
            self.skipTest("requires pinned host Bun")
        for policy, launches in [("warm", 1), ("stop", 2)]:
            with tempfile.TemporaryDirectory() as tmp:
                folder = Path(tmp).resolve()
                scratch = folder / "scratch"
                calls = []

                def cli(cmd, **kwargs):
                    self.assertEqual(cmd[0], "docker")
                    calls.append(cmd[1])
                    if cmd[1] == "exec":
                        self.assertIn(cmd[-1], (repair.TEST, repair.BUILD))
                        return run(["/bin/sh", "-c", cmd[-1]], cwd=scratch,
                                   env={"PATH": os.environ["PATH"], "HOME": tmp}, **kwargs)
                    if cmd[1] == "run":
                        for arg in ["--network=none", "--read-only", "--cap-drop=ALL",
                                    "--pull=never", "--security-opt=no-new-privileges",
                                    f"type=bind,src={scratch},dst=/work"]:
                            self.assertIn(arg, cmd)
                    reply = {"{{.Id}}": StubContainer.image, "{{.Os}}/{{.Architecture}}": "linux/amd64",
                             "{{.State.Pid}}": "123"}.get(cmd[-2], "ok")
                    return subprocess.CompletedProcess(cmd, 0, stdout=reply)

                args = SimpleNamespace(policy=policy, image="local")
                with patch.object(subprocess, "run", cli), patch.object(control.platform, "machine",
                                                                        return_value="x86_64"):
                    with control.control(folder, args, meter.Meter(folder), {}) as backend:
                        row = self.run_one(backend, folder)
                self.assertEqual(row["status"], "verified", row)
                self.assertEqual(calls.count("exec"), 2)
                self.assertEqual(calls.count("run"), launches)
                self.assertEqual(calls.count("rm"), launches)


class MeterTest(unittest.TestCase):
    def test_integral_and_gap(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(meter, "CGROUP", Path(tmp).resolve()):
            group = meter.CGROUP / "robench1.slice"
            group.mkdir()
            usage = meter.Meter(group, group.name)
            with patch.object(time, "monotonic", side_effect=[1, 1.25]):
                for value in [1, 3]:
                    (group / "memory.current").write_text(str(value * 2**30))
                    usage.sample()
            self.assertEqual(usage.memory / 2**30, .5)
            self.assertEqual(usage.max_gap, .25)
            with self.assertRaisesRegex(ValueError, "overlapping"):
                meter.Meter(group, group.name, [group / "overlap"])

    def test_missing_counters_and_services(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(meter, "CGROUP", Path(tmp).resolve()):
            usage = meter.Meter(Path(tmp), "robench1.slice", backend="container")
            usage.start()
            report = usage.finish()
            self.assertFalse(report["valid"])
            self.assertIn("missing initial counter", report["errors"])
            self.assertIn("unobserved dockerd", report["errors"])

    def test_reconciliation_and_invalidation(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(meter, "CGROUP", Path(tmp).resolve()):
            group = meter.CGROUP / "robench1.slice"
            group.mkdir()
            for file, data in {"memory.peak": "1024", "memory.current": "128",
                               "memory.events": "oom_kill 0", "io.stat": "8:0 rbytes=6 wbytes=4"}.items():
                (group / file).write_text(data)
            for valid in (True, False):
                usage = meter.Meter(group, group.name)
                (group / "cpu.stat").write_text("usage_usec 100")
                with patch.object(usage, "member"), patch.object(meter, "host_cpu", side_effect=[(1, 1), (3, 1)]):
                    usage.start()
                    (group / "cpu.stat").write_text("usage_usec 1000100" if valid else "usage_usec 0")
                    if not valid:
                        usage.max_gap = 1
                    report = usage.finish()
                self.assertEqual(report["valid"], valid, report)
                if valid:
                    self.assertEqual(report["hostMinusGroupsSeconds"], 1)
                else:
                    self.assertIn("counter reset", report["errors"])
                    self.assertIn("sampling gap over 500 ms", report["errors"])


if __name__ == "__main__":
    unittest.main()
