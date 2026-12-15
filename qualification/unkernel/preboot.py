"""Time fenced BusyBox edits with and without a single ready child on loopback."""
import argparse
from contextlib import ExitStack
import hashlib
import json
import math
import os
from pathlib import Path
import secrets
from statistics import median
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ops/demo"))
from smoke import AGENT, child, loopback_port, request, require, send, wait_for


def resident_mib(parent):
    """Resident memory of the worker's only child: the waiting spare."""
    pids = subprocess.run(["pgrep", "-P", str(parent)], capture_output=True,
                          text=True, check=False).stdout.split()
    require(len(pids) == 1, f"expected one waiting guest, found {pids}")
    kib = subprocess.run(["ps", "-o", "rss=", "-p", pids[0]], capture_output=True,
                         text=True, check=True).stdout
    return round(int(kib) / 1024, 1)


def run(work, binary, guest, transport, count):
    port = loopback_port()
    internal = secrets.token_hex(32)
    tokens = {name: secrets.token_hex(32) for name in ("north", "south")}
    db = str(work / "owner.sqlite")
    settings = {
        "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": db,
        "REGIONAL_CREDENTIALS": json.dumps([
            dict(tenant=t, token=token, external_tools=True) for t, token in tokens.items()]),
        "REGIONAL_WORKER_TOKEN": internal,
        "REGIONAL_LIMITS": json.dumps(dict(tenant_rps=500, tenant_burst=1000)),
    }
    config = work / "guest.json"
    policy = dict(embedded_v8=str(guest), tenants=list(tokens), wasm_baseline_only=True,
                  workspace_db=str(work / "artifacts.sqlite"))
    if sys.platform == "darwin":
        policy["macos_isolation"] = dict(rss_limit_mib=128)
    env = dict(REGIONAL_MODEL="external", REGIONAL_WORKERS="1", REGIONAL_GUEST_MEMORY_MIB="64",
               REGIONAL_GUEST_CONFIG=str(config), REGIONAL_WORKSPACE_METRICS="1")
    if transport == "remote":
        env.update(REGIONAL_RUNTIME_URL=f"http://127.0.0.1:{port}", REGIONAL_WORKER_TOKEN=internal)
    else:
        env["REGIONAL_DB"] = db
    runner = binary / "regional-worker"
    project = work / "project"
    project.mkdir()
    records = []
    idle = []
    boots = set()
    with ExitStack() as stack:
        owner = stack.enter_context(child([binary / "regional-server"], work, env=settings))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("owner", owner)])
        config.write_text(json.dumps(policy))
        for name in tokens:
            (project / "input").write_text(name)
            subprocess.run([runner, "import-workspace", f"agent/{name}/demo", project],
                           check=True, env=env, cwd=work, stdout=subprocess.DEVNULL)

        for enabled in [False, True]:
            label = "preboot" if enabled else "ordinary"
            config.write_text(json.dumps(dict(policy, preboot_idle_ms=4000) if enabled else policy))
            log = work / f"{label}.log"
            with log.open("wb") as out, child([runner], work, env=env, output=out) as worker:
                def check(condition, timeout=10):
                    end = time.monotonic() + timeout
                    while True:
                        require(worker.poll() is None and time.monotonic() < end,
                                f"stalled {label} worker: {log.read_text()}")
                        if condition():
                            return
                        time.sleep(0.01)

                for i in range(count + 1):
                    tenant = list(tokens)[i % 2]
                    token = tokens[tenant]
                    run_id = f"{label}-{i}"
                    previous = request(port, AGENT, token)["workspace"]
                    if enabled and i:
                        check(lambda: log.read_text().count("workspace preboot ready") >= i)
                        idle.append(resident_mib(worker.pid))
                    offset = log.stat().st_size
                    command = ("test ! -e /tmp/prior && touch /tmp/prior && cat input && "
                               f"echo ' {run_id}' > marker && cat marker && "
                               "cat /proc/sys/kernel/random/boot_id")
                    batch = dict(op="run_tools", run_id=run_id, tools=[dict(op="exec", command=command)])
                    start = time.monotonic()
                    receipt = send(port, token, AGENT, run_id, batch)
                    while True:
                        state = request(port, AGENT, token)
                        if state["runs"][-1]["status"] != "active":
                            break
                        require(worker.poll() is None and time.monotonic() - start < 30,
                                f"stalled {run_id}: {log.read_text()}")
                        time.sleep(.01)
                    elapsed = round(1000 * (time.monotonic() - start), 1)
                    call = state["calls"][-1]
                    require(call["run_id"] == run_id and call["status"] == "completed"
                            and call["offline"]["attempt"] == 1 and call["offline"]["base"] == previous
                            and call["result"]["exit_code"] == 0
                            and state["workspace"]["generation"] == previous["generation"] + 1,
                            f"unexpected result {call} {log.read_text()}")
                    marker, boot = call["result"]["text"].splitlines()
                    require(marker == f"{tenant} {run_id}" and len(boot) == 36 and boot not in boots,
                            "unexpected workspace or reused boot ID")
                    boots.add(boot)
                    require(send(port, token, AGENT, run_id, batch) == receipt, "replay changed admission")
                    events = log.read_bytes()[offset:].decode()
                    if enabled:
                        expect = "hit" if i else "miss"
                        require(f"workspace preboot {expect}" in events, f"expected {expect}: {events}")
                    if i:
                        records.append(dict(mode=label, ms=elapsed))
                if enabled:
                    check(lambda: log.read_text().count("workspace preboot ready") == count + 1)
                    # Cancel a real warm command, then confirm a replacement can
                    # only see the last committed workspace.
                    token = tokens["north"]
                    head = request(port, AGENT, token)["workspace"]
                    offset = log.stat().st_size
                    send(port, token, AGENT, "interrupt", dict(op="run_tools", run_id="interrupt", tools=[
                        dict(op="exec", command="echo private > hidden && sleep 10")]))
                    check(lambda: b"workspace preboot hit" in log.read_bytes()[offset:])
                    time.sleep(.15)
                    send(port, token, AGENT, "cancel", dict(op="cancel", run_id="interrupt"))
                    state = request(port, AGENT, token)
                    require(state["workspace"] == head and state["calls"][-1]["status"] == "cancelled",
                            "cancelled guest published a result")
                    send(port, token, AGENT, "confirm", dict(op="run_tools", run_id="confirm", tools=[
                        dict(op="exec", command="test ! -e hidden && cat input")]))
                    check(lambda: request(port, AGENT, token)["runs"][-1]["status"] != "active")
                    state = request(port, AGENT, token)
                    require(state["calls"][-1]["result"] == dict(ok=True, text="north", exit_code=0)
                            and state["workspace"]["digest"] == head["digest"],
                            "replacement guest observed uncommitted files")
                    check(lambda: log.read_text().count("workspace preboot ready") == count + 2)
                    check(lambda: "workspace preboot discarded" in log.read_text())
                    require(log.read_text().count("workspace preboot started") == count + 2,
                            "idle worker refilled an expired slot")
                worker.terminate()
                require(worker.wait(timeout=8) == 0, "worker did not drain")
    def stats(label):
        xs = sorted(r["ms"] for r in records if r["mode"] == label)
        return {"medianMs": round(median(xs), 1), "p95Ms": xs[math.ceil(len(xs)*.95)-1]}
    return {"ordinary": stats("ordinary"), "preboot": stats("preboot"),
            "spareRssMiB": {"median": round(median(idle), 1), "max": max(idle)},
            "freshBoots": len(boots), "timings": records}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--count", type=int, choices=range(1, 11), default=6)
    args = parser.parse_args()
    binary, guest = args.bin_dir.resolve(strict=True), args.guest.resolve(strict=True)
    revision = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT,
                              capture_output=True, text=True, check=True).stdout.strip()
    report = {"revision": revision, "host": os.uname().sysname, "arch": os.uname().machine,
              "samplesPerMode": args.count, "macosSandbox": sys.platform == "darwin"}
    for path in [binary / "regional-worker", binary / "regional-server", guest]:
        with path.open("rb") as stream:
            report[path.name] = hashlib.file_digest(stream, "sha256").hexdigest()
    for transport in ["local", "remote"]:
        with tempfile.TemporaryDirectory(prefix="ro-preboot-") as tmp:
            report[transport] = run(Path(tmp), binary, guest, transport, args.count)
    print(json.dumps(report, indent=2))
