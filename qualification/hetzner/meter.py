"""Read-only sampling for a fresh systemd slice plus any disjoint service groups."""
import os
from pathlib import Path
import threading
import time

CGROUP = Path("/sys/fs/cgroup")


def process_names(group):
    for pid in (group / "cgroup.procs").read_text().splitlines():
        try:
            yield Path(f"/proc/{pid}/comm").read_text().strip()
        except ProcessLookupError:
            continue
        except FileNotFoundError:
            continue


def fields(path):
    return {key: int(value) for key, value in (line.split() for line in path.read_text().splitlines())}


def counters(path):
    io = dict(rbytes=0, wbytes=0)
    for line in (path / "io.stat").read_text().splitlines():
        values = dict(part.split("=") for part in line.split()[1:])
        for key in io:
            io[key] += int(values[key])
    return dict(cpuUs=fields(path / "cpu.stat")["usage_usec"],
                peakBytes=int((path / "memory.peak").read_text()),
                oomKills=fields(path / "memory.events")["oom_kill"], **io)


def host_cpu():
    # guest and guest_nice are already included in user and nice.
    ticks = os.sysconf("SC_CLK_TCK")
    values = [int(x) / ticks for x in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
    return sum(values[i] for i in (0, 1, 2, 5, 6)), values[7]


def disk_bytes(folder):
    return sum(path.stat().st_blocks * 512 for path in folder.rglob("*") if path.is_file())


class Meter:
    def __init__(self, folder, slice_name=None, services=(), backend=None):
        self.folder, self.slice = folder, slice_name
        self.backend = backend
        self.scope = None
        self.paths = [CGROUP / slice_name, *services] if slice_name else []
        for path in self.paths:
            if not path.resolve().is_relative_to(CGROUP) or path.resolve() != path:
                raise ValueError("expected canonical cgroup v2 path")
            if sum(path.is_relative_to(other) for other in self.paths) != 1:
                raise ValueError("overlapping cgroups")
        self.errors = set()
        self.members = set()
        self.stop = threading.Event()
        self.previous = None
        self.memory = self.max_gap = self.samples = 0
        self.disabled = False

    def member(self, pid, role):
        if not self.slice:
            return
        try:
            group = Path(f"/proc/{pid}/cgroup").read_text().strip()
            if not group.startswith(f"0::/{self.slice}/"):
                self.errors.add(f"{role} outside slice")
            else:
                self.members.add(role)
                if role == "driver":
                    self.scope = CGROUP / group.removeprefix("0::/")
        except OSError:
            self.errors.add(f"missing {role} membership")

    def sample(self):
        if self.scope and self.backend == "unkernel" and "guest" not in self.members:
            if "regional-embedded-guest"[:15] in process_names(self.scope):
                self.members.add("guest")
        value = sum(int((path / "memory.current").read_text()) for path in self.paths)
        now = time.monotonic()
        if self.previous:
            stamp, last = self.previous
            elapsed = now - stamp
            self.memory += elapsed * (value + last) / 2
            self.max_gap = max(self.max_gap, elapsed)
        self.previous = now, value
        self.samples += 1

    def run(self):
        while not self.stop.wait(0.1):
            try:
                self.sample()
            except (OSError, ValueError):
                self.errors.add("missing memory sample")
                return

    def start(self):
        self.initial_disk = disk_bytes(self.folder)
        if not self.slice:
            self.errors.add("no dedicated Linux cgroup")
            self.disabled = True
            return
        self.member(os.getpid(), "driver")
        try:
            if self.backend == "container":
                for path in self.paths[1:]:
                    self.members.update({"dockerd", "containerd"}.intersection(process_names(path)))
            self.initial = [counters(p) for p in self.paths]
            self.host = host_cpu()
            self.sample()
        except (OSError, ValueError, KeyError):
            self.errors.add("missing initial counter")
            self.disabled = True
            return
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def finish(self):
        report = dict(workspaceGrowthBytes=disk_bytes(self.folder) - self.initial_disk)
        if not self.disabled:
            self.stop.set()
            self.thread.join()
            try:
                self.sample()
                final = [counters(p) for p in self.paths]
                cpu, steal = host_cpu()
                groups = []
                for path, before, after in zip(self.paths, self.initial, final):
                    delta = {key: after[key] - before[key] for key in before if key != "peakBytes"}
                    if min(delta.values()) < 0:
                        self.errors.add("counter reset")
                    if delta["oomKills"]:
                        self.errors.add("OOM kill")
                    groups.append(dict(group=path.name, lifetimePeakBytes=after["peakBytes"], **delta))
                usage = sum(g["cpuUs"] for g in groups) / 1e6
                host = cpu - self.host[0]
                if self.max_gap > 0.5:
                    self.errors.add("sampling gap over 500 ms")
                report.update(groups=groups, samples=self.samples, maxGapMs=round(1000 * self.max_gap, 2),
                              cpuSeconds=usage, memoryGiBSeconds=self.memory / 2**30,
                              hostBusySeconds=host, hostMinusGroupsSeconds=host - usage,
                              hostStealSeconds=steal - self.host[1])
            except (OSError, ValueError, KeyError):
                self.errors.add("missing final counter")
        required = {"container": {"dockerd", "containerd", "container"},
                    "unkernel": {"owner", "worker", "guest"},
                    "native": {"owner", "worker", "guest"}}.get(self.backend, set())
        if self.slice:
            self.errors.update(f"unobserved {role}" for role in required - self.members)
        report.update(members=sorted(self.members), errors=sorted(self.errors), valid=not self.errors)
        return report
