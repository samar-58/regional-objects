#!/usr/bin/env python3
"""Put many agents to sleep on one machine, then wake random ones.

Each agent writes its own file through the public API. Both processes are then
killed and restarted, so nothing about an agent survives in memory. The timed
wakes run a shell command in a fresh sandbox that reads the agent's file and
appends to it. A wake is timed from the request until the result is saved, as
seen by a client polling over loopback HTTP. Every reply is checked.

    cargo build --release --locked -p regional-server -p regional-worker
    python3 qualification/fleet/run.py --agents 10000
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import platform
import random
import secrets
from statistics import median
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ops/demo"))
from smoke import child, loopback_port, request, require, send, wait_for  # noqa: E402

TENANT = "fleet"


def path(i):
    return f"/v1/agent/agent-{i}"


def secret(i):
    return f"memory of agent {i}\n"


def processes():
    """Resident KiB by pid, with parents, for this machine."""
    rows = subprocess.check_output(["ps", "-axo", "pid=,ppid=,rss="], text=True).split("\n")
    return {int(p): (int(q), int(r)) for p, q, r in (row.split() for row in rows if row.strip())}


def cpu_ms(*pids):
    """CPU used by these processes and every child they have waited for. Linux only."""
    if platform.system() != "Linux":
        return None
    fields = [Path(f"/proc/{pid}/stat").read_text().rpartition(")")[2].split() for pid in pids]
    return sum(int(n) for f in fields for n in f[11:15]) * 1000 / os.sysconf("SC_CLK_TCK")


def wait_run(port, token, i, run, timeout, interval):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = request(port, f"{path(i)}/runs/{run}", token)
        if state["status"] != "active":
            require(state["status"] == "completed", f"agent {i} ended {state['status']}")
            return state
        time.sleep(interval)
    raise SystemExit(f"agent {i} timed out")


def summary(values):
    v = sorted(values)
    return {"samples": len(v), "median_ms": round(median(v), 1),
            "p95_ms": round(v[math.ceil(.95 * len(v)) - 1], 1), "max_ms": round(v[-1], 1)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--agents", type=int, default=10000)
    parser.add_argument("--wakes", type=int, default=100)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--native", type=Path, metavar="BUSYBOX",
                        help="use the native Linux guest from --bin-dir with this static BusyBox")
    args = parser.parse_args()
    require(0 < args.wakes <= args.agents, "wakes must be between 1 and the number of agents")
    bins = args.bin_dir.resolve(strict=True)
    if args.native:
        engine = {"native_linux": str(bins / "regional-native-guest"),
                  "busybox": str(args.native.resolve(strict=True))}
    else:
        engine = {"embedded_v8": str(args.guest.resolve(strict=True)), "wasm_baseline_only": True}
    token, internal = secrets.token_hex(32), secrets.token_hex(32)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-fleet-") as directory, ExitStack() as stack:
        work = Path(directory)
        db = work / "authority.sqlite"
        config = work / "guest.json"
        config.write_text(json.dumps({**engine, "tenants": [TENANT]}))
        log = stack.enter_context((work / "log").open("wb"))

        def start(processes_stack):
            port = loopback_port()
            server = processes_stack.enter_context(child([bins / "regional-server"], work, output=log, env={
                "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": str(db),
                "REGIONAL_WORKER_TOKEN": internal,
                "REGIONAL_LIMITS": json.dumps(dict(global_slots=64, tenant_slots=48,
                                                   tenant_rps=2000, tenant_burst=4000)),
                "REGIONAL_CREDENTIALS": json.dumps([dict(tenant=TENANT, token=token, external_tools=True)])}))
            wait_for("server", lambda: request(port, "/internal/v1/limits", internal), [("server", server)])
            worker = processes_stack.enter_context(child([bins / "regional-worker"], work, output=log, env={
                "REGIONAL_DB": str(db), "REGIONAL_MODEL": "external",
                "REGIONAL_GUEST_CONFIG": str(config)}))
            return port, server, worker

        with ExitStack() as first:
            port, _, _ = start(first)

            def create(i):
                send(port, token, path(i), "create", {"op": "run_tools", "run_id": "create", "tools": [
                    {"op": "write_file", "path": "memory.txt", "content": secret(i)}]})
                wait_run(port, token, i, "create", 600, 0.25)

            began = time.monotonic()
            with ThreadPoolExecutor(24) as pool:
                for n, _ in enumerate(pool.map(create, range(args.agents)), 1):
                    if n % 1000 == 0:
                        print(f"{n} agents created in {time.monotonic() - began:.0f}s", file=sys.stderr, flush=True)
            created = time.monotonic() - began
        # Leaving the block sent SIGKILL to both processes.
        size = sum(p.stat().st_size for p in work.glob("authority.sqlite*") if p.is_file())

        restarted = time.monotonic()
        port, server, worker = start(stack)
        ready = time.monotonic() - restarted
        time.sleep(5)
        table = processes()
        guests = [p for p, (parent, _) in table.items() if parent in (server.pid, worker.pid)]
        require(not guests, "a sandbox was running while every agent slept")
        idle = {"server_rss_mib": round(table[server.pid][1] / 1024, 1),
                "worker_rss_mib": round(table[worker.pid][1] / 1024, 1), "sandboxes": 0}

        timings = []
        cpu = cpu_ms(server.pid, worker.pid)
        for i in random.Random(args.seed).sample(range(args.agents), args.wakes):
            start_time = time.monotonic()
            send(port, token, path(i), "wake", {"op": "run_tools", "run_id": "wake", "tools": [
                {"op": "exec", "command": "cat memory.txt; echo awake >> memory.txt"}]})
            state = wait_run(port, token, i, "wake", 60, 0.005)
            timings.append((time.monotonic() - start_time) * 1000)
            require(state["calls"][0]["result"]["text"] == secret(i), f"agent {i} read the wrong memory")
            require(request(port, path(i), token)["files"] == {"memory.txt": secret(i) + "awake\n"},
                    f"agent {i} did not save its edit")
        spent = cpu_ms(server.pid, worker.pid)
        print(json.dumps({
            "agents": args.agents, "guest": "native" if args.native else "embedded", "host": f"{platform.system()} {platform.machine()}",
            "create_seconds": round(created, 1), "database_mib": round(size / 2**20, 1),
            "kib_per_agent": round(size / 1024 / args.agents, 1),
            "restart_ready_seconds": round(ready, 2), "idle": idle, "wake": summary(timings),
            "cpu_ms_per_wake": None if cpu is None else round((spent - cpu) / len(timings), 1),
            "wake_timings_ms": [round(t, 1) for t in timings]}, indent=2))


if __name__ == "__main__":
    main()
