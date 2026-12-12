"""Run in a fresh delegated systemd user scope. See embedded/README.md."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ops/demo"))
from guest_recovery import drill
from smoke import AGENT, child, loopback_port, request, require, send, wait_for


def delegate():
    membership = Path("/proc/self/cgroup").read_text().strip()
    require(membership.startswith("0::/") and membership.endswith(".scope"), "use a new delegated v2 scope")
    root = Path("/sys/fs/cgroup") / membership[4:]
    require((root / "cgroup.procs").read_text().split() == [str(os.getpid())],
            "the drill needs a dedicated scope")
    supervisor = root / "supervisor"
    supervisor.mkdir()
    (supervisor / "cgroup.procs").write_text("0")
    (root / "cgroup.subtree_control").write_text("+cpu +memory +pids")
    return root


def limits(work, binaries, engine):
    port = loopback_port()
    token, internal = secrets.token_hex(32), secrets.token_hex(32)
    config = work / "guest.json"
    settings = dict(engine, workspace_db=str(work / "artifacts.sqlite"), tenants=["fixture"])
    policy = settings["linux_isolation"]
    root = Path(policy["cgroup_root"])
    config.write_text(json.dumps(settings))
    owner_env = {"REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": str(work / "owner.sqlite"),
                 "REGIONAL_WORKER_TOKEN": internal, "REGIONAL_CREDENTIALS": json.dumps([
                     {"tenant": "fixture", "token": token, "external_tools": True}])}
    env = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}", "REGIONAL_WORKER_TOKEN": internal,
           "REGIONAL_GUEST_CONFIG": str(config), "REGIONAL_MODEL": "external"}
    worker_bin = binaries / "regional-worker"
    with ExitStack() as stack:
        owner = stack.enter_context(child([binaries / "regional-server"], work, env=owner_env))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("owner", owner)])
        subprocess.run([worker_bin, "import-workspace", "agent/fixture/demo"], cwd=work,
                       env=env, check=True, stdout=subprocess.DEVNULL)

        def complete():
            state = request(port, AGENT, token)
            return state if state["runs"][-1]["status"] != "active" else None

        for name, memory, tasks, error in [
            ("write", 128, 32, None),
            ("memory", 16, 32, "guest cgroup memory limit exceeded"),
            ("tasks", 128, 1, "guest cgroup task limit exceeded"),
            ("resume", 128, 32, None),
            ("worker-loss", 128, 32, None),
        ]:
            before = request(port, AGENT, token)["workspace"]
            policy.update(memory_mib=memory, pids_max=tasks)
            config.write_text(json.dumps(settings))
            command = "echo private > note"
            if name == "write":
                command = "echo durable > note && sleep 1 && cat note"
            elif name == "worker-loss":
                command = "echo private > note && sleep 15"
            elif name == "resume":
                command = "cat note"
            send(port, token, AGENT, name, {"op": "run_tools", "run_id": name,
                 "tools": [{"op": "exec", "command": command}]})
            with child([worker_bin], work, env=env) as worker:
                processes = [("owner", owner), ("worker", worker)]
                if name in ("write", "worker-loss"):
                    def restricted():
                        for group in root.glob("ro-guest-*"):
                            for pid in (group / "cgroup.procs").read_text().split():
                                status = Path(f"/proc/{pid}/status").read_text()
                                if "Seccomp:\t2" in status and "NoNewPrivs:\t1" in status:
                                    return group
                        return None

                    group = wait_for("live seccomp guest", restricted, processes)
                    for file, value in {"memory.max": str(128 << 20), "memory.swap.max": "0",
                                        "pids.max": "32", "cpu.max": "100000 100000"}.items():
                        require((group / file).read_text().strip() == value, f"unexpected {file}")
                    if name == "worker-loss":
                        # Kill only the worker. Killing its whole process group
                        # would mask a missing parent-death signal.
                        worker.kill()
                        worker.wait(timeout=2)
                        deadline = time.monotonic() + 2
                        while (group / "cgroup.procs").read_text().strip():
                            require(time.monotonic() < deadline, "orphaned guest")
                            time.sleep(0.02)
                        state = request(port, AGENT, token)
                        require(state["runs"][-1]["status"] == "active" and
                                state["workspace"] == before, "worker loss published state")
                        print("PASS worker loss: guest gone, workspace unchanged", flush=True)
                        continue
                state = wait_for(name, complete, processes)
                result = state["calls"][-1]["result"]
                require(state["calls"][-1]["offline"]["attempt"] == 1, "unexpected retry")
                if error:
                    require(result["exit_code"] == 125 and result["text"] == error and
                            state["workspace"]["digest"] == before["digest"], f"{name}: {result}")
                else:
                    require(result["ok"] and result["text"] == "durable\n", f"{name}: {result}")
                require(all(not (leaf / "cgroup.procs").read_text().strip()
                            for leaf in root.glob("ro-guest-*")), "guest remained after publication")
                print(f"PASS {name}: {result['exit_code']}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    parser.add_argument("--guest", type=Path, default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--recovery", choices=["sqlite", "log"])
    args = parser.parse_args()
    if sys.platform != "linux" or os.geteuid() == 0:
        parser.error("requires an unprivileged Linux user with a fresh delegated scope")
    os.umask(0o077)
    engine = {"embedded_v8": str(args.guest.resolve(strict=True)), "wasm_baseline_only": True,
              "linux_isolation": {"cgroup_root": str(delegate()), "memory_mib": 128,
                                  "pids_max": 32, "cpu_percent": 100}}
    with tempfile.TemporaryDirectory(prefix="ro-linux-") as directory:
        if args.recovery:
            engine["workspace_db"] = str(Path(directory) / "artifacts.sqlite")
            drill(Path(directory), args.bin_dir.resolve(), args.recovery, engine)
        else:
            limits(Path(directory), args.bin_dir.resolve(), engine)
