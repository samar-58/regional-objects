"""Measure disposable guests under the real /work bridge on macOS."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
from statistics import median
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "ops/demo"))
from smoke import AGENT, child, loopback_port, request, require, send, wait_for

WORKLOADS = {
    "edit": ("sort input > result && cat result", "apple\npear\n"),
    "copy": ("cp binary copy && cmp binary copy && echo identical", "identical\n"),
    "copy8": ("cp large large-copy && cmp large large-copy && echo identical", "identical\n"),
    "loop": ("i=0; while [ $i -lt 12000 ]; do i=$((i+1)); done; echo $i", "12000\n"),
}


def worker_rss(pid):
    return int(subprocess.check_output(["/bin/ps", "-o", "rss=", "-p", str(pid)])) / 1024


def measure(work, binaries, guest, baseline, count):
    work.mkdir()
    source = work / "project"
    source.mkdir()
    (source / "input").write_text("pear\napple\n")
    (source / "binary").write_bytes(bytes(range(256)) * 4096)
    (source / "large").write_bytes(bytes(range(256)) * 32768)
    # time inherits the same stdin/stdout pipes as the real guest. Send only
    # its statistics to a file. One agent executes one command at a time.
    timing = work / "time.txt"
    wrapper = work / "measure"
    wrapper.write_text("#!/bin/sh\nexec " + shlex.join(
        ["/usr/bin/time", "-l", "-o", str(timing), str(guest)]) + ' "$@"\n')
    wrapper.chmod(0o700)
    config = work / "guest.json"
    config.write_text(json.dumps({"tenants": ["fixture"], "embedded_v8": str(wrapper),
                                  "workspace_db": str(work / "artifacts.sqlite"),
                                  "wasm_baseline_only": baseline}))
    port = loopback_port()
    token, internal = secrets.token_hex(32), secrets.token_hex(32)
    owner_env = {
        "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_WORKER_TOKEN": internal,
        "REGIONAL_DB": str(work / "authority.sqlite"),
        "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": token, "external_tools": True}]),
    }
    env = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}", "REGIONAL_WORKER_TOKEN": internal,
           "REGIONAL_GUEST_CONFIG": str(config), "REGIONAL_MODEL": "external", "REGIONAL_WORKERS": "1"}
    samples = {name: [] for name in WORKLOADS}
    with ExitStack() as stack:
        owner = stack.enter_context(child([binaries / "regional-server"], work, env=owner_env))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("owner", owner)])
        subprocess.run([binaries / "regional-worker", "import-workspace", "agent/fixture/demo", source],
                       check=True, cwd=work, env=env, stdout=subprocess.DEVNULL)
        worker = stack.enter_context(child([binaries / "regional-worker"], work, env=env))
        peak_worker = 0
        for index in range(count):
            for name, (command, expected) in WORKLOADS.items():
                run = f"{name}-{index}"
                timing.unlink(missing_ok=True)
                send(port, token, AGENT, run, {"op": "run_tools", "run_id": run,
                     "tools": [{"op": "exec", "command": command}]})
                deadline = time.monotonic() + 40
                while True:
                    require(time.monotonic() < deadline and worker.poll() is None, f"{run} stalled")
                    peak_worker = max(peak_worker, worker_rss(worker.pid))
                    state = request(port, AGENT, token)
                    if state["runs"][-1]["status"] != "active":
                        break
                    time.sleep(0.05)
                call = state["calls"][-1]
                require(call["run_id"] == run and call["offline"]["attempt"] == 1 and
                        call["result"] == {"ok": True, "text": expected, "exit_code": 0},
                        f"{run} failed: {call.get('result')}")
                stats = timing.read_text()
                rss = int(re.search(r"(\d+)\s+maximum resident set size", stats)[1])
                elapsed = float(re.search(r"([0-9.]+)\s+real", stats)[1])
                samples[name].append({"peakMiB": round(rss / 2**20, 2), "wallMs": round(elapsed * 1000)})
        idle = worker_rss(worker.pid)
    return {"workerSampledPeakMiB": round(peak_worker, 2), "workerAfterMiB": round(idle, 2),
            "workloads": {name: {"medianPeakMiB": median(s["peakMiB"] for s in rows),
                                 "maxPeakMiB": max(s["peakMiB"] for s in rows),
                                 "medianWallMs": median(s["wallMs"] for s in rows),
                                 "samples": rows} for name, rows in samples.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if sys.platform != "darwin" or not 1 <= args.count <= 8:
        parser.error("requires macOS and 1 to 8 samples per workload")
    os.umask(0o077)
    guest = args.guest.resolve(strict=True)
    with guest.open("rb") as stream:
        report = {"machine": os.uname().machine, "kernel": os.uname().release,
                  "guestSha256": hashlib.file_digest(stream, "sha256").hexdigest(),
                  "linuxMiB": 64, "arm64Jit": True, "samplesPerWorkload": args.count}
    with tempfile.TemporaryDirectory(prefix="ro-memory-") as directory:
        for profile in ("tiered", "baseline"):
            report[profile] = measure(Path(directory) / profile, args.bin_dir.resolve(), guest,
                                      profile == "baseline", args.count)
    print(json.dumps(report, indent=2))
