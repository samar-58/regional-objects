"""Measure sequential external tool batches on existing local binaries. Write JSON to stdout."""
from contextlib import ExitStack
import hashlib
import json
import math
from pathlib import Path
import platform
import secrets
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ops/demo"))
from smoke import child, request, require, send, start_server

EXPECTED = "state=ready\n"


def main():
    node = shutil.which("node")
    require(node and (ROOT / "guest-shell/node_modules").is_dir(), "installed guest required")
    binaries = [ROOT / "target/debug" / name for name in ("regional-server", "regional-worker")]
    result = {
        "source": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "binary_sha256": {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in binaries},
        "host": platform.platform(), "arch": platform.machine(),
        "node": subprocess.check_output([node, "-v"], text=True).strip(), "cases": [],
    }
    with tempfile.TemporaryDirectory(prefix="regional-shell-mix-") as tmp, ExitStack() as stack:
        work = Path(tmp)
        lowest = shutil.disk_usage(work).free

        def guard():
            nonlocal lowest
            free = shutil.disk_usage(work).free
            lowest = min(lowest, free)
            require(free >= 21 * 1024**3, "disk reserve plus 1 GiB headroom reached")

        guard()
        token = secrets.token_hex(32)
        db = work / "authority.sqlite"
        config = work / "guest.json"
        config.write_text(json.dumps({"node": node, "package_dir": str(ROOT / "guest-shell"), "tenants": ["demo"]}))
        creds = json.dumps([{"tenant": "demo", "token": token, "external_tools": True}])
        port, server = start_server(stack, binaries[0], work, db, creds, token)
        worker = stack.enter_context(child([binaries[1]], work, env={
            "REGIONAL_DB": str(db), "REGIONAL_MODEL": "external", "REGIONAL_GUEST_CONFIG": str(config),
        }))
        for count in (0, 1, 10):
            samples = []
            host = shell = 0
            for index in range(20):
                guard()
                path = f"/v1/agent/mix-{count}-{index}"
                use_shell = (index + 1) * count // 20 > index * count // 20
                change = ({"op": "exec", "command": "sed -i 's/draft/ready/' status.txt"} if use_shell
                          else {"op": "edit_file", "path": "status.txt", "old_text": "draft", "new_text": "ready"})
                batch = [{"op": "write_file", "path": "status.txt", "content": "state=draft\n"},
                         change, {"op": "read_file", "path": "status.txt"}]
                start = time.monotonic()
                ack = send(port, token, path, "create", {"op": "run_tools", "run_id": "r", "tools": batch})
                require(ack["status"] == "applied", "admission failed")
                while True:
                    guard()
                    require(worker.poll() is None and server.poll() is None, "process exited")
                    state = request(port, path + "/runs/r", token)
                    calls = state["calls"]
                    require(all(c["status"] != "unknown" for c in calls), "unknown effect")
                    if state["status"] == "completed":
                        break
                    require(time.monotonic() - start < 45 and state["status"] == "active", "stalled run")
                    time.sleep(0.1)
                ms = round((time.monotonic() - start) * 1000, 2)
                require([c["kind"] for c in calls] == ["tool", "sandbox" if use_shell else "tool", "tool"],
                        "unexpected call sequence")
                require(all(c["status"] == "completed" for c in calls), "unfinished call")
                require(calls[0]["result"]["ok"] and calls[2]["result"] == {"ok": True, "content": EXPECTED},
                        "incorrect durable contents")
                if use_shell:
                    require(calls[1]["result"]["exit_code"] == 0, "shell failed")
                else:
                    require(calls[1]["result"]["ok"], "edit failed")
                host += sum(c["kind"] == "tool" for c in calls)
                shell += sum(c["kind"] == "sandbox" for c in calls)
                samples.append(ms)
            case = dict(shell_percent=count*5, completed=len(samples), host_calls=host, exec_calls=shell,
                        failures=0, unknowns=0, median_ms=statistics.median(samples),
                        p95_ms=sorted(samples)[math.ceil(.95*len(samples))-1], latency_ms=samples)
            result["cases"].append(case)
            print(f"Verified 20 runs at {count*5}% shell", file=sys.stderr, flush=True)
        result["minimum_sampled_free_bytes"] = lowest
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
