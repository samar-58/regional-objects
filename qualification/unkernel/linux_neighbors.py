"""Run two Bun tenants on one worker under a bounded Linux systemd scope."""
import argparse
import json
import os
import secrets
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlencode

import durable_bun as bun
from durable_node import (
    ROOT,
    Drill,
    agent,
    batch,
    child,
    replicas,
    request,
    require,
    send,
)
from linux_isolation import delegate
from linux_toolchains import fields, rss

TENANTS = ("north", "south")
PARENT = {"memory.max": str(768 << 20), "memory.swap.max": "0", "pids.max": "128", "cpu.max": "200000 100000"}
LIMIT = 200


def setup(args, work, root, stack, tokens):
    bun.verify(args.toolchain)
    drill = Drill(work, args, profile="bun", runtime="bun", manifest=bun.MANIFEST)
    drill.settings["REGIONAL_CREDENTIALS"] = json.dumps([
        {"tenant": tenant, "token": token, "external_tools": True} for tenant, token in tokens.items()])
    drill.config.update(tenants=list(tokens), linux_isolation={
        "cgroup_root": str(root), "memory_mib": LIMIT, "pids_max": 32, "cpu_percent": 100})
    if args.backend == "log":
        drill.settings.update(replicas(stack, work, drill.binary.parent))
    drill.owner(stack, "cache")
    source, layer = bun.fixture(work, args.toolchain)
    imports = {}
    for tenant, token in tokens.items():
        drill.token = token
        shared = drill.upload("import-layer", tenant, layer)
        require(shared["digest"] == bun.PIN["fixture"]["node_modules_digest"], "dependency changed")
        drill.import_project("demo", source, "node_modules", shared["digest"], tenant=tenant)
        imports[tenant] = drill.report.pop("demo")
    require(imports["north"] == imports["south"], "different project imports")
    del drill.report["calls"]  # Concurrent calls are grouped by round and tenant.
    drill.report.update(imports=imports, parent=PARENT, guestMemoryLimitMiB=LIMIT, phases={})
    return drill


def observe(root, worker, peak):
    # Slot assignment is nondeterministic. Attribute outcomes through owner
    # receipts and record kernel counters for the pair, without guessing a PID.
    guests = []
    for group in root.glob("ro-guest-*"):
        try:
            for pid in (group / "cgroup.procs").read_text().split():
                status = fields(Path(f"/proc/{pid}/status"))
                if status.get("NoNewPrivs:") == "1" and status.get("Seccomp:") == "2" and "VmRSS:" in status:
                    guests.append(rss(status))
        except (FileNotFoundError, ProcessLookupError):
            pass
    if len(guests) == 2:
        peak["overlapSamples"] += 1
        total = rss(fields(Path(f"/proc/{worker.pid}/status"))) + sum(guests)
        peak["workerGuestsRssMiB"] = max(peak["workerGuestsRssMiB"], round(total, 2))
        peak["parentBytes"] = max(peak["parentBytes"], int((root / "memory.current").read_text()))


def phase(drill, root, worker, pause, tokens, label):
    start = time.monotonic()
    pressure = label == "pressure"
    pending = {}
    result = {"overlapSamples": 0, "workerGuestsRssMiB": 0, "parentBytes": 0, "slots": []}
    for tenant, token in tokens.items():
        run = f"{tenant}-{label}"
        marker = f"{tenant}-{label}"
        command = f"printf {marker} > marker || exit 2\n"
        if pressure and tenant == "north":
            command += "dd if=/dev/zero of=/tmp/ballast bs=1M count=56 status=none || exit 3\n"
        command += bun.TEST
        before = request(drill.port, agent("demo"), token)["workspace"]
        admission = send(drill.port, token, agent("demo"), run, batch(run, command))
        pending[tenant] = (run, command, admission, before)
    pause.unlink()
    while pending:
        require(worker.poll() is None and time.monotonic() - start < 40, f"stalled {label}")
        observe(root, worker, result)
        for tenant in list(pending):
            drill.token = tokens[tenant]
            state = drill.state("demo")
            if state["runs"][-1]["status"] == "active":
                continue
            elapsed_ms = round((time.monotonic() - start) * 1000)
            run, command, admission, before = pending.pop(tenant)
            call = state["calls"][-1]
            require(call["status"] == "completed" and call["run_id"] == run and call["offline"]["attempt"] == 1
                    and call["offline"]["base"] == before, f"unexpected call: {call}")
            image = call["offline"]["image_digest"]
            require(image == drill.report.setdefault("image", image), "worker image changed")
            require(send(drill.port, drill.token, agent("demo"), run, batch(run, command)) == admission,
                    "admission replay changed")
            hit = pressure and tenant == "north"
            outcome = call["result"]
            require(outcome["exit_code"] == (125 if hit else 0) and outcome["ok"] == (not hit)
                    and outcome["text"] == ("guest cgroup memory limit exceeded" if hit else bun.PASS),
                    f"unexpected {run} result: {outcome}")
            head = state["workspace"]
            require(head["generation"] == before["generation"] + 1, "expected a single publication")
            expected = [] if hit else [("marker", "added" if label == "control" else "modified")]
            delta = drill.diff("demo", before["digest"], head["digest"], expected)
            marker = f"{tenant}-{'control' if hit else label}"
            drill.check_file("demo", head["digest"], "marker", marker.encode())
            result[tenant] = {"root": head, "diff": delta, "exit": outcome["exit_code"],
                              "attempt": call["offline"]["attempt"], "marker": marker,
                              "wallMs": elapsed_ms}
        if pending:
            time.sleep(0.075)
    pause.touch()
    require(result["overlapSamples"], "no two sandboxed guests observed together")
    for tenant, token in tokens.items():
        other = result["south" if tenant == "north" else "north"]["root"]["digest"]
        url = agent("demo") + "/workspace/files?" + urlencode({"head": other, "path": "marker"})
        request(drill.port, url, token, expected=409)
    for group in sorted(root.glob("ro-guest-*")):
        require(fields(group / "cgroup.events")["populated"] == "0", "guest survived publication")
        for key, value in {"memory.max": str(LIMIT << 20), "memory.swap.max": "0", "pids.max": "32",
                           "cpu.max": "100000 100000"}.items():
            require((group / key).read_text().strip() == value, f"wrong guest {key}")
        require(fields(group / "pids.events")["max"] == "0", "guest task limit exceeded")
        result["slots"].append({"peakBytes": int((group / "memory.peak").read_text()),
                                "peakTasks": int((group / "pids.peak").read_text()),
                                "oomKills": int(fields(group / "memory.events.local")["oom_kill"])})
        group.rmdir()
    require(len(result["slots"]) == 2 and sum(s["oomKills"] > 0 for s in result["slots"]) == int(pressure),
            "unexpected guest limit events")
    drill.report["phases"][label] = result


def exercise(args, root, work):
    for key, value in PARENT.items():
        require((root / key).read_text().strip() == value, f"expected parent {key} of {value}")
    tokens = {name: secrets.token_hex(32) for name in TENANTS}
    with ExitStack() as stack:
        drill = setup(args, work, root, stack, tokens)
        pause = work / "pause"
        pause.touch()
        env = dict(drill.env(), REGIONAL_WORKERS="2", REGIONAL_PAUSE_FILE=str(pause))
        output = stack.enter_context((work / "worker.log").open("wb"))
        worker = stack.enter_context(child([drill.binary], work, env=env, output=output))
        for label in ("control", "pressure", "recovery"):
            phase(drill, root, worker, pause, tokens, label)
        require(worker.poll() is None, "worker exited")
    require(fields(root / "memory.events.local")["oom_kill"] == "0", "parent OOM kill")
    require(fields(root / "pids.events")["max"] == "0", "parent task limit exceeded")
    drill.report.update(parentPeakBytes=int((root / "memory.peak").read_text()),
                        parentPeakTasks=int((root / "pids.peak").read_text()), parentOomKills=0)
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path, help="prepared Bun toolchain")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() == 0:
        parser.error("run in a dedicated, delegated systemd user scope on Linux")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-linux-peers-") as tmp:
        print(json.dumps(exercise(args, delegate(), Path(tmp).resolve()), indent=2))
