#!/usr/bin/env python3
"""Check commands that outlast one lease in the native guest. Takes about 90 seconds.

Two deployments run side by side. In the first, the server is restarted under
long commands, one is cancelled, one runs out of time, and one tenant runs
several agents at once. In the second, the worker is killed after renewing its
lease, and a new one must take over about as soon as it would for a short one.

    cargo build --release --locked -p regional-server -p regional-worker -p regional-native-guest
    python3 qualification/native/long.py --native /bin/busybox
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "qualification/fleet"))
from run import child, loopback_port, request, require, send, wait_for  # noqa: E402

LEASE = 35


class Deployment:
    def __init__(self, args, work, seconds):
        work.mkdir()
        self.work, self.bins, self.port = work, args.bin_dir.resolve(strict=True), loopback_port()
        self.token, self.internal = secrets.token_hex(32), secrets.token_hex(32)
        self.config = work / "guest.json"
        self.config.write_text(json.dumps({
            "native_linux": str(self.bins / "regional-native-guest"), "tenants": ["t"],
            "busybox": str(args.native.resolve(strict=True)), "command_seconds": seconds}))
        self.log = (work / "log").open("wb")

    def server(self, stack):
        server = stack.enter_context(child([self.bins / "regional-server"], self.work, output=self.log, env={
            "REGIONAL_BIND": f"127.0.0.1:{self.port}", "REGIONAL_DB": str(self.work / "authority.sqlite"),
            "REGIONAL_WORKER_TOKEN": self.internal,
            "REGIONAL_LIMITS": json.dumps(dict(global_slots=64, tenant_slots=32, tenant_rps=2000,
                                               tenant_burst=4000)),
            "REGIONAL_CREDENTIALS": json.dumps([dict(tenant="t", token=self.token, external_tools=True)])}))
        wait_for("server", lambda: request(self.port, "/internal/v1/limits", self.internal), [("server", server)])
        return server

    def worker(self, stack):
        return stack.enter_context(child([self.bins / "regional-worker"], self.work, output=self.log, env={
            "REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{self.port}", "REGIONAL_WORKER_TOKEN": self.internal,
            "REGIONAL_MODEL": "external", "REGIONAL_GUEST_CONFIG": str(self.config),
            "REGIONAL_WORKERS": "8", "REGIONAL_TENANT_WORKERS": "8"}))

    def submit(self, agent, command):
        send(self.port, self.token, f"/v1/agent/{agent}", "go", {"op": "run_tools", "run_id": "go", "tools": [
            {"op": "exec", "command": command}]})
        return time.monotonic()

    def state(self, agent):
        return request(self.port, f"/v1/agent/{agent}/runs/go", self.token)

    def finish(self, agent, began, limit):
        while True:
            try:
                state = self.state(agent)
            except (OSError, RuntimeError):
                state = {"status": "active"}  # The server is restarting.
            if state["status"] != "active":
                return state, time.monotonic() - began
            require(time.monotonic() - began < limit, f"{agent} is still running after {limit}s")
            time.sleep(0.25)

    def attempt(self, agent):
        state = request(self.port, f"/v1/agent/{agent}", self.token)
        return (state["calls"][0].get("offline") or {}).get("attempt", 0)


def steady(args, work):
    d = Deployment(args, work, 60)
    with ExitStack() as workers, ExitStack() as final:
        with ExitStack() as first:
            d.server(first)
            d.worker(workers)
            parallel = [d.submit(f"p{i}", "sleep 5; echo ok") for i in range(3)]
            long = d.submit("long", "i=0; while [ $i -lt 50 ]; do sleep 1; i=$((i+1)); done; echo $i > out; cat out")
            late = d.submit("late", "sleep 600")
            stopped = d.submit("stopped", "sleep 600")
            took = max(d.finish(f"p{i}", began, 30)[1] for i, began in enumerate(parallel))
            require(took < 9, f"one tenant's agents took turns: {took:.1f}s")
            send(d.port, d.token, "/v1/agent/stopped", "stop", {"op": "cancel", "run_id": "go"})
            state, _ = d.finish("stopped", stopped, 30)
            require(state["status"] == "cancelled", "the run was not cancelled")
            time.sleep(max(0, long + 20 - time.monotonic()))
        d.server(final)  # Same database and port, after SIGKILL.
        state, elapsed = d.finish("long", long, 75)
        call = state["calls"][0]
        require(call["result"]["text"] == "50\n" and d.attempt("long") == 1,
                f"the long command did not finish on its first attempt: {call}")
        timed, expired = d.finish("late", late, 90)
        call = timed["calls"][0]
        require(call["result"]["exit_code"] == 125 and d.attempt("late") == 1 and 58 < expired < 75,
                f"wrong timeout after {expired:.0f}s: {call}")
    return {"parallel_seconds": round(took, 1), "long_seconds": round(elapsed, 1),
            "timeout_seconds": round(expired, 1)}


def crash(args, work):
    d = Deployment(args, work, 60)
    with ExitStack() as stack:
        d.server(stack)
        with ExitStack() as doomed:
            d.worker(doomed)
            began = d.submit("lost", "sleep 25; echo done > out; cat out")
            time.sleep(20)  # Past the first renewal.
            require(d.attempt("lost") == 1, "the first attempt never started")
        killed = time.monotonic()  # Leaving the block sent SIGKILL.
        d.worker(stack)
        while d.attempt("lost") < 2:
            require(time.monotonic() - killed < LEASE + 10, "no second attempt")
            time.sleep(0.1)
        noticed = time.monotonic() - killed
        state, elapsed = d.finish("lost", began, 120)
        call = state["calls"][0]
        require(call["result"]["text"] == "done\n" and d.attempt("lost") == 2, f"wrong result: {call}")
        files = request(d.port, "/v1/agent/lost", d.token)["files"]
        require(files == {"out": "done\n"}, f"wrong files: {files}")
    return {"noticed_after_seconds": round(noticed, 1), "total_seconds": round(elapsed, 1)}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--native", type=Path, required=True, metavar="BUSYBOX")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-long-") as directory, ThreadPoolExecutor(2) as pool:
        results = {drill.__name__: pool.submit(drill, args, Path(directory) / drill.__name__)
                   for drill in (steady, crash)}
        print(json.dumps({name: result.result() for name, result in results.items()}, indent=2))


if __name__ == "__main__":
    main()
