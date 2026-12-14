"""Measure a real macOS worker with concurrent, sandboxed tree guests."""
import argparse
from contextlib import ExitStack
import ctypes as c
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "ops/demo"))
from smoke import AGENT, child, loopback_port, request, require, send, wait_for


class Usage(c.Structure):
    # Darwin rusage_info_v0, from sys/resource.h.
    _fields_ = [("uuid", c.c_ubyte * 16)] + [(name, c.c_uint64) for name in (
        "user", "system", "idle_wakeups", "interrupt_wakeups", "pageins",
        "wired", "resident", "footprint", "start", "exit")]


def sample(lib, pid):
    children = (c.c_int * 16)()
    count = lib.proc_listchildpids(pid, children, c.sizeof(children))
    require(0 <= count < len(children), "cannot enumerate worker children")
    readings = []
    for process in [pid, *children[:count]]:
        usage = Usage()
        if lib.proc_pid_rusage(process, 0, c.byref(usage)):
            require(process != pid, "worker disappeared")
            continue  # Child exited between enumeration and sampling.
        readings.append(usage)
    return {
        "guests": len(readings) - 1,
        "workerRssMiB": readings[0].resident / 2**20,
        "largestGuestRssMiB": max((r.resident for r in readings[1:]), default=0) / 2**20,
        "totalRssMiB": sum(r.resident for r in readings) / 2**20,
        "totalFootprintMiB": sum(r.footprint for r in readings) / 2**20,
    }


def run(work, binaries, guest):
    lib = c.CDLL("/usr/lib/libproc.dylib")
    port = loopback_port()
    tokens = {f"tenant{i}": secrets.token_hex(32) for i in range(4)}
    internal = secrets.token_hex(32)
    config = work / "config.json"
    pause = work / "pause"
    settings = {"embedded_v8": str(guest), "tenants": list(tokens),
                "workspace_db": str(work / "artifacts.sqlite"), "wasm_baseline_only": True,
                "macos_isolation": {"rss_limit_mib": 128}}
    config.write_text(json.dumps(settings))
    owner_env = {"REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": str(work / "owner.sqlite"),
                 "REGIONAL_WORKER_TOKEN": internal, "REGIONAL_CREDENTIALS": json.dumps([
                     {"tenant": t, "token": token, "external_tools": True} for t, token in tokens.items()])}
    env = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}", "REGIONAL_WORKER_TOKEN": internal,
           "REGIONAL_GUEST_CONFIG": str(config), "REGIONAL_WORKERS": "4",
           "REGIONAL_PAUSE_FILE": str(pause), "REGIONAL_MODEL": "external"}
    binary = binaries / "regional-worker"
    project = work / "project"
    project.mkdir()
    (project / "binary").write_bytes(bytes(range(256)) * 4096)
    with guest.open("rb") as stream:
        report = {"guestSha256": hashlib.file_digest(stream, "sha256").hexdigest(),
                  "machine": os.uname().machine, "kernel": os.uname().release, "runs": []}
    with ExitStack() as stack:
        owner = stack.enter_context(child([binaries / "regional-server"], work, env=owner_env))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("owner", owner)])
        for tenant in tokens:
            (project / "identity").write_text(tenant)
            subprocess.run([binary, "import-workspace", f"agent/{tenant}/demo", project],
                           cwd=work, env=env, check=True, stdout=subprocess.DEVNULL)
        with child([binary], work, env=env) as worker:
            for width in [1, 2, 4]:
                pause.touch()
                active = list(tokens)[:width]
                run_id = f"width-{width}"
                for tenant in active:
                    send(port, tokens[tenant], AGENT, run_id, {"op": "run_tools", "run_id": run_id,
                         "tools": [{"op": "exec", "command":
                                    "cp binary copy && cmp binary copy && cp identity marker && cat marker"}]})
                peaks = {}
                start = time.monotonic()
                pause.unlink()
                next_poll = start + 0.25
                pending = set(active)
                while pending:
                    require(worker.poll() is None and time.monotonic() - start < 40, "density run stalled")
                    for key, value in sample(lib, worker.pid).items():
                        peaks[key] = max(peaks.get(key, 0), value)
                    time.sleep(0.025)
                    if time.monotonic() < next_poll:
                        continue
                    next_poll = time.monotonic() + 0.25
                    for tenant in list(pending):
                        state = request(port, AGENT, tokens[tenant])
                        if state["runs"][-1]["status"] == "active":
                            continue
                        call = state["calls"][-1]
                        require(call["run_id"] == run_id and call["offline"]["attempt"] == 1 and
                                call["result"] == {"ok": True, "exit_code": 0, "text": tenant},
                                f"unexpected tenant result {call.get('result')}")
                        pending.remove(tenant)
                require(peaks["guests"] == width, f"expected {width} simultaneous guests, saw {peaks}")
                after = sample(lib, worker.pid)
                require(after["guests"] == 0, "guest survived publication")
                report["runs"].append({**{k: round(v, 2) for k, v in peaks.items()},
                                       "idleFootprintMiB": round(after["totalFootprintMiB"], 2)})

        # Deliberately force an over-budget attempt and verify atomic rejection.
        settings["macos_isolation"]["rss_limit_mib"] = 16
        config.write_text(json.dumps(settings))
        token = tokens["tenant0"]
        previous = request(port, AGENT, token)["workspace"]
        send(port, token, AGENT, "limit", {"op": "run_tools", "run_id": "limit",
             "tools": [{"op": "exec", "command": "echo private > marker && sleep 1"}]})
        with child([binary], work, env=env) as worker:
            def complete():
                state = request(port, AGENT, token)
                return state if state["runs"][-1]["status"] != "active" else None

            state = wait_for("RSS rejection", complete, [("worker", worker), ("owner", owner)])
            result = state["calls"][-1]["result"]
            require(result["exit_code"] == 125 and result["text"] == "guest RSS limit exceeded" and
                    state["workspace"]["digest"] == previous["digest"], f"bad RSS rejection {result}")
            report["overBudgetExit"] = result["exit_code"]
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if sys.platform != "darwin":
        parser.error("requires macOS")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-density-") as directory:
        print(json.dumps(run(Path(directory), args.bin_dir.resolve(), args.guest.resolve(strict=True)), indent=2))
