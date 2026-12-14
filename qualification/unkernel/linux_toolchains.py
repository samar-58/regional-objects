"""Measure locked toolchain workloads in a fresh delegated Linux cgroup v2 scope."""
import argparse
import hashlib
import json
import os
import sys
import tempfile
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType

import durable_bun as bun
import durable_node as node
import durable_python as python
from durable_node import ROOT, Drill, replicas, require
from linux_isolation import delegate
from node_startup import summarize


@dataclass(frozen=True)
class Workload:
    fixture: ModuleType
    runtime: str
    test_result: dict
    build_output: str
    artifact_sha256: str


PROFILES = {
    "node": Workload(node, "node", {"tests": 6}, "", hashlib.sha256(node.EXPECTED).hexdigest()),
    "python": Workload(python, python.RUNTIME, {"expected": "3 tests []\n"}, "release 1.10\n",
                       "fa0a832b0c496e2844bc0049ce955be7512f4f3cd2c97c17199c95a3677ae39e"),
    "bun": Workload(bun, "bun", {"expected": bun.PASS}, "count 0\n",
                    "30a9c777a0618f0e21e45335e7f1aedf9d3641bbc16d266432db88609beaea22"),
}


def fields(path):
    pairs = (line.split(None, 1) for line in path.read_text().splitlines())
    return dict(pair for pair in pairs if len(pair) == 2)


def rss(status):
    return int(status["VmRSS:"].split()[0]) / 1024


class LinuxDrill(Drill):
    def sample_usage(self):
        worker = rss(fields(Path(f"/proc/{self.process.pid}/status")))
        usage = {"workerRssMiB": worker, "totalRssMiB": worker}
        try:
            for pid in (self.leaf / "cgroup.procs").read_text().split():
                status = fields(Path(f"/proc/{pid}/status"))
                if "VmRSS:" in status:
                    guest = rss(status)
                    usage.update(largestGuestRssMiB=guest, totalRssMiB=worker + guest)
                    if status["NoNewPrivs:"] == "1" and status["Seccomp:"] == "2":
                        usage["observedFilter"] = 1
        except (FileNotFoundError, ProcessLookupError):
            pass  # The guest can exit between reading cgroup.procs and /proc.
        return usage

    def run(self, *args, **kwargs):
        policy = self.config["linux_isolation"]
        root = Path(policy["cgroup_root"])
        self.leaf = root / "ro-guest-0"
        require(not any(root.glob("ro-guest-*")), "need a fresh memory.peak for each command")
        head = super().run(*args, **kwargs)
        row = self.report["calls"][-1]
        group = self.leaf
        for file, expected in {"memory.max": policy["memory_mib"] << 20, "memory.swap.max": 0,
                               "memory.oom.group": 1, "pids.max": policy["pids_max"],
                               "cpu.max": "100000 100000"}.items():
            require((group / file).read_text().strip() == str(expected), f"wrong {file}")
        require(fields(group / "cgroup.events")["populated"] == "0", "guest survived publication")
        cpu = fields(group / "cpu.stat")
        oom = int(fields(group / "memory.events.local")["oom_kill"])
        denied = int(fields(group / "pids.events")["max"])
        row["cgroup"] = {
            "memoryLimitMiB": policy["memory_mib"], "tasksLimit": policy["pids_max"],
            "peakBytes": int((group / "memory.peak").read_text()),
            "peakTasks": int((group / "pids.peak").read_text()),
            "cpuUs": int(cpu["usage_usec"]), "throttledUs": int(cpu["throttled_usec"]),
            "oomKills": oom, "taskDenials": denied, "idleGuests": 0,
            "idleWorkerRssMiB": round(rss(fields(Path(f"/proc/{self.process.pid}/status"))), 2),
        }
        if row["exit"] == 0:
            require(row["peak"].get("observedFilter") and not oom and not denied,
                    "missing live seccomp observation or unexpected limit event")
        else:
            require((oom > 0) == (row["run"] == "memory") and (denied > 0) == (row["run"] == "tasks"),
                    "failure did not match the kernel limit counters")
        # This dedicated scope runs one worker with one slot and no other jobs.
        # Removing an empty leaf resets high-water marks even on older kernels.
        group.rmdir()
        return head


def exercise(profile, args, root, work):
    workload = PROFILES[profile]
    fixture = workload.fixture
    options = argparse.Namespace(**vars(args), toolchain=args.tools / profile)
    fixture.verify(options.toolchain)
    drill = LinuxDrill(work, options, profile=profile, runtime=workload.runtime, manifest=fixture.MANIFEST)
    report = drill.report
    policy = {"cgroup_root": str(root), "memory_mib": args.memory_mib, "pids_max": 32, "cpu_percent": 100}
    report.update(profile=profile, cpuPercent=100, swapBytes=0, guestMemoryMiB=fixture.PIN["memory_mib"])
    with ExitStack() as stack:
        if args.backend == "log":
            drill.settings.update(replicas(stack, work, drill.binary.parent))
        drill.config["linux_isolation"] = policy
        drill.owner(stack, "cache")
        if profile == "node":
            drill.import_projects(*node.fixture(work, options.toolchain))
        else:
            fixture.projects(drill, options.toolchain)
        original = report["demo"]["workspace"]["digest"]
        for name, override in (("memory", {"memory_mib": 128}), ("tasks", {"pids_max": 1})):
            drill.config["linux_isolation"] = dict(policy, **override)
            with drill.worker():
                message = "guest cgroup " + ("memory" if name == "memory" else "task") + " limit exceeded"
                result = drill.run(name, "echo unpublished > private\n" + fixture.TEST, code=125, expected=message)
                require(result == original, "resource failure published a change")
            report[name + "Image"] = report.pop("image")
        drill.config["linux_isolation"] = policy
        for pair in range(args.count):
            with drill.worker():
                for phase in ("cold", "warm"):
                    head = drill.run(f"{phase}-{pair}", fixture.TEST, **workload.test_result)
                    row = report["calls"][-1]
                    require(head == original and row["coldWorker"] == (phase == "cold"),
                            "test modified files or ran on the wrong worker")
                    require((row["guest"]["indexedBytes"] > 0) == row["coldWorker"], "wrong image cache state")
                # Build in a peer so cold and warm tests always read the same root.
                head = drill.run(f"build-{pair}", fixture.BUILD, name="peer", expected=workload.build_output,
                                 changes=[] if pair else [(fixture.ARTIFACT, "added")])
                data = drill.read_file("peer", head, fixture.ARTIFACT)
                report["artifactSha256"] = hashlib.sha256(data).hexdigest()
                require(report["artifactSha256"] == workload.artifact_sha256, "build differs from the control")
        require(len({report[k] for k in ("image", "memoryImage", "tasksImage")}) == 3,
                "resource limits missing from execution identity")
    for phase in ("cold", "warm", "build"):
        rows = [row for row in report["calls"] if row["run"].startswith(phase + "-")]
        report[phase] = summarize([{**row, **row["guest"], **row["peak"]} for row in rows])
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("tools", type=Path, help="parent directory of the prepared node, python and bun profiles")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--memory-mib", type=int, default=256)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() == 0:
        parser.error("run as an unprivileged user under systemd-run --user --scope -p Delegate=yes")
    if args.count < 1 or args.memory_mib <= 128:
        parser.error("choose at least one pair and a normal budget above the 128 MiB failure probe")
    os.umask(0o077)
    root = delegate()
    results = {}
    for profile in PROFILES:
        with tempfile.TemporaryDirectory(prefix="ro-linux-" + profile + "-") as directory:
            results[profile] = exercise(profile, args, root, Path(directory).resolve())
    print(json.dumps(results, indent=2))
