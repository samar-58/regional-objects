#!/usr/bin/env python3
"""How many saved commands per second can one machine sustain, and at what CPU cost?

Every tenant keeps one agent busy with a short command that reads and rewrites
its file. Each result is saved and checked before the next command starts. CPU
covers the server, the worker and every sandbox, read from /proc on Linux.

    cargo build --release --locked -p regional-server -p regional-worker -p regional-native-guest
    python3 qualification/fleet/throughput.py --native /bin/busybox
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import platform
import secrets
import tempfile
import time

from run import ROOT, child, cpu_ms, loopback_port, request, require, send, summary, wait_for


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--tenants", type=int, default=16)
    parser.add_argument("--seconds", type=float, default=20)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--native", type=Path, metavar="BUSYBOX")
    parser.add_argument("--remote", action="store_true",
                        help="save through the server so one process owns every database write")
    args = parser.parse_args()
    bins = args.bin_dir.resolve(strict=True)
    engine = ({"native_linux": str(bins / "regional-native-guest"), "busybox": str(args.native.resolve(strict=True))}
              if args.native else {"embedded_v8": str(args.guest.resolve(strict=True)), "wasm_baseline_only": True})
    tokens = {f"t{i}": secrets.token_hex(32) for i in range(args.tenants)}
    internal = secrets.token_hex(32)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-throughput-") as directory, ExitStack() as stack:
        work = Path(directory)
        config = work / "guest.json"
        config.write_text(json.dumps({**engine, "tenants": list(tokens)}))
        log = stack.enter_context((work / "log").open("wb"))
        db, port = str(work / "authority.sqlite"), loopback_port()
        server = stack.enter_context(child([bins / "regional-server"], work, output=log, env={
            "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": db, "REGIONAL_WORKER_TOKEN": internal,
            "REGIONAL_LIMITS": json.dumps(dict(global_slots=128, tenant_slots=8, tenant_rps=2000, tenant_burst=4000)),
            "REGIONAL_CREDENTIALS": json.dumps([dict(tenant=t, token=k, external_tools=True)
                                                for t, k in tokens.items()])}))
        wait_for("server", lambda: request(port, "/internal/v1/limits", internal), [("server", server)])
        worker = stack.enter_context(child([bins / "regional-worker"], work, output=log, env={
            **({"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}", "REGIONAL_WORKER_TOKEN": internal}
               if args.remote else {"REGIONAL_DB": db}),
            "REGIONAL_MODEL": "external", "REGIONAL_GUEST_CONFIG": str(config),
            "REGIONAL_WORKERS": str(min(64, args.tenants))}))

        def command(tenant, n):
            path, run = "/v1/agent/busy", f"run-{n}"
            began = time.monotonic()
            send(port, tokens[tenant], path, run, {"op": "run_tools", "run_id": run, "tools": [
                {"op": "exec", "command": f"cat count 2>/dev/null; echo {n} > count"}]})
            while True:
                state = request(port, f"{path}/runs/{run}", tokens[tenant])
                if state["status"] != "active":
                    break
                require(time.monotonic() - began < 60, "a command timed out")
                time.sleep(0.02)
            expected = f"{n - 1}\n" if n else ""
            require(state["status"] == "completed" and state["calls"][0]["result"]["text"] == expected,
                    f"{tenant} saw the wrong state at command {n}")
            return (time.monotonic() - began) * 1000

        def busy(tenant, end):
            timings = []
            while time.monotonic() < end:
                timings.append(command(tenant, len(timings) + 1))
            return timings

        with ThreadPoolExecutor(args.tenants) as pool:
            list(pool.map(lambda t: command(t, 0), tokens))
            cpu, began = cpu_ms(server.pid, worker.pid), time.monotonic()
            results = list(pool.map(lambda t: busy(t, began + args.seconds), tokens))
            elapsed = time.monotonic() - began
        spent = cpu_ms(server.pid, worker.pid)
        timings = [t for r in results for t in r]
        print(json.dumps({
            "guest": "native" if args.native else "embedded", "host": f"{platform.system()} {platform.machine()}",
            "cpus": os.cpu_count(), "writer": "server" if args.remote else "server and worker", "tenants": args.tenants, "seconds": round(elapsed, 1),
            "commands": len(timings), "commands_per_second": round(len(timings) / elapsed, 1),
            "latency": summary(timings),
            "cpu_ms_per_command": None if cpu is None else round((spent - cpu) / len(timings), 1)}, indent=2))


if __name__ == "__main__":
    main()
