#!/usr/bin/env python3
"""Keep many agents alive that build, then wait as if for a model, and build again.

Compares this runtime with one warm Docker container per agent on the same
machine. Both run the same Bun test and bundle and check every result. CPU and
memory are for the whole host, minus what it used before the agents started.
Only this runtime also saves receipts and retries after a crash.

Run inside a delegated cgroup, for example with
    systemd-run --user --scope -p Delegate=yes python3 qualification/native/agents.py ...
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import random
import secrets
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "qualification/fleet"), str(ROOT / "qualification/hetzner")]
from repair import BUILD, FIXED, PROJECT  # noqa: E402
from run import child, loopback_port, request, require, send, summary, wait_for  # noqa: E402

FILES = {**PROJECT, "count.ts": FIXED}


def busy_seconds():
    ticks = [int(n) for n in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
    return sum(ticks[i] for i in (0, 1, 2, 5, 6)) / os.sysconf("SC_CLK_TCK")


def used_mib():
    info = dict(line.split(":") for line in Path("/proc/meminfo").read_text().splitlines())
    return (int(info["MemTotal"].split()[0]) - int(info["MemAvailable"].split()[0])) / 1024


class Host:
    """Average memory and total CPU while the agents work."""

    def __enter__(self):
        self.stop, self.samples = threading.Event(), []
        self.cpu, self.began = busy_seconds(), time.monotonic()
        self.thread = threading.Thread(target=self.watch)
        self.thread.start()
        return self

    def watch(self):
        while not self.stop.wait(0.25):
            self.samples.append(used_mib())

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self.cpu, self.seconds = busy_seconds() - self.cpu, time.monotonic() - self.began


def verified(text):
    require("4 pass" in text and "0 fail" in text and "dist/app.js" in text, f"wrong build: {text[:300]}")


def native(args, stack, work):
    group = Path("/sys/fs/cgroup" + Path("/proc/self/cgroup").read_text().strip().split("::")[1])
    (group / "supervisor").mkdir()
    (group / "guests").mkdir()
    (group / "supervisor/cgroup.procs").write_text(str(os.getpid()))
    for path in (group, group / "guests"):
        (path / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    tokens = [secrets.token_hex(32) for _ in range(args.agents)]
    tenants, internal = [f"t{i}" for i in range(args.agents)], secrets.token_hex(32)
    bins, port = args.bin_dir.resolve(strict=True), loopback_port()
    config = work / "guest.json"
    config.write_text(json.dumps({
        "native_linux": str(bins / "regional-native-guest"), "tenants": tenants,
        "toolchain": {"name": "bun", "root": str(args.bun_root.resolve(strict=True))},
        "linux_isolation": {"cgroup_root": str(group / "guests"), "memory_mib": 512,
                            "pids_max": 128, "cpu_percent": 400}}))
    log = stack.enter_context((work / "log").open("wb"))
    server = stack.enter_context(child([bins / "regional-server"], work, output=log, env={
        "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": str(work / "authority.sqlite"),
        "REGIONAL_WORKER_TOKEN": internal,
        "REGIONAL_LIMITS": json.dumps(dict(global_slots=128, tenant_slots=8, tenant_rps=2000, tenant_burst=4000)),
        "REGIONAL_CREDENTIALS": json.dumps([dict(tenant=t, token=k, external_tools=True)
                                            for t, k in zip(tenants, tokens)])}))
    wait_for("server", lambda: request(port, "/internal/v1/limits", internal), [("server", server)])
    stack.enter_context(child([bins / "regional-worker"], work, output=log, env={
        "REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}", "REGIONAL_WORKER_TOKEN": internal,
        "REGIONAL_MODEL": "external", "REGIONAL_GUEST_CONFIG": str(config),
        "REGIONAL_WORKERS": str(args.slots)}))
    path = "/v1/agent/worker"

    def run(i, name, tools):
        send(port, tokens[i], path, name, {"op": "run_tools", "run_id": name, "tools": tools})
        deadline = time.monotonic() + 120
        while (state := request(port, f"{path}/runs/{name}", tokens[i]))["status"] == "active":
            require(time.monotonic() < deadline, "a build timed out")
            time.sleep(0.05)
        require(state["status"] == "completed", f"run ended {state['status']}")
        return state["calls"][-1]["result"]["text"]

    def prepare(i):
        run(i, "files", [{"op": "write_file", "path": p, "content": c} for p, c in FILES.items()]
            + [{"op": "exec", "command": "echo ready"}])

    return prepare, lambda i, n: verified(run(i, f"build-{n}", [{"op": "exec", "command": BUILD}]))


def docker(args, stack, work):
    names = [f"ro-agents-{secrets.token_hex(6)}" for _ in range(args.agents)]

    def cleanup():
        subprocess.run(["docker", "rm", "-f", *names], capture_output=True)

    stack.callback(cleanup)

    def prepare(i):
        folder = work / str(i)
        folder.mkdir(mode=0o755)
        for path, content in FILES.items():
            (folder / path).write_text(content)
        subprocess.run(["docker", "run", "-d", "--name", names[i], "--pull=never", "--network=none",
                        "--user", f"{os.getuid()}:{os.getgid()}", "--read-only", "--cap-drop=ALL",
                        "--security-opt=no-new-privileges", "--pids-limit=128", "--memory=512m",
                        "--tmpfs", "/tmp:rw,nosuid,nodev,size=64m", "--env", "HOME=/tmp",
                        "--mount", f"type=bind,src={folder},dst=/work", "--workdir", "/work",
                        "--entrypoint", "/bin/sh", args.image, "-c", "exec sleep 3600"],
                       check=True, capture_output=True)

    def build(i, _):
        done = subprocess.run(["docker", "exec", names[i], "/bin/sh", "-c", BUILD],
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=120)
        require(done.returncode == 0, f"build failed: {done.stdout[:300]}")
        verified(done.stdout)

    return prepare, build


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("backend", choices=["native", "docker"])
    parser.add_argument("--agents", type=int, default=100)
    parser.add_argument("--think", type=float, default=10, help="average seconds between builds")
    parser.add_argument("--seconds", type=float, default=40)
    parser.add_argument("--slots", type=int, default=8, help="builds the native worker runs at once")
    parser.add_argument("--bun-root", type=Path)
    parser.add_argument("--image", default="oven/bun:1.3.1")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    args = parser.parse_args()
    os.umask(0o022)
    before = used_mib()
    with tempfile.TemporaryDirectory(prefix="ro-agents-") as directory, ExitStack() as stack:
        prepare, build = (native if args.backend == "native" else docker)(args, stack, Path(directory))
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(prepare, range(args.agents)))
        time.sleep(3)
        with Host() as idle:
            time.sleep(5)

        def live(i):
            pause, timings, end = random.Random(i), [], time.monotonic() + args.seconds
            time.sleep(pause.uniform(0, args.think))
            while time.monotonic() < end:
                began = time.monotonic()
                build(i, len(timings))
                timings.append((time.monotonic() - began) * 1000)
                time.sleep(pause.uniform(args.think * 0.5, args.think * 1.5))
            return timings

        with Host() as host, ThreadPoolExecutor(args.agents) as pool:
            timings = [t for each in pool.map(live, range(args.agents)) for t in each]
        average = sum(host.samples) / len(host.samples)
        print(json.dumps({
            "backend": args.backend, "agents": args.agents, "average_think_seconds": args.think,
            "builds": len(timings), "seconds": round(host.seconds, 1), "latency": summary(timings),
            "host_cpu_ms_per_build": round(host.cpu * 1000 / len(timings), 1),
            "host_cores_used": round(host.cpu / host.seconds, 2),
            "waiting_memory_mib": round(sum(idle.samples) / len(idle.samples) - before),
            "waiting_cores": round(idle.cpu / idle.seconds, 3),
            "working_memory_mib": round(average - before)}, indent=2))


if __name__ == "__main__":
    main()
