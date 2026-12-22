#!/usr/bin/env python3
"""Kill a worker and owner at three offline execution boundaries in a single run.

From the repository root, with Node 24.6+ and Python 3 on Unix, run

    npm ci --prefix guest-shell
    cargo build --locked -p regional-server -p regional-worker -p regional-replica --features regional-worker/scripted-model
    python3 ops/demo/guest_recovery.py
    python3 ops/demo/guest_recovery.py --backend log

Three tenants append to their own files. A loopback relay holds the claim
reply for one tenant, the private guest result for another, and the result
reply for the last. A fourth tenant runs a scripted model through a lost guest result
and a single model continuation. Recovery uses a fresh owner cache, no relay, and the real
expiry alarm. Allow about 40 seconds per backend. All storage is temporary.
"""

import argparse
import json
import os
import secrets
import shutil
import signal
import subprocess
import tempfile
import time
from contextlib import ExitStack
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread

from smoke import AGENT, ROOT, child, loopback_port, request, require, send, wait_for

CASES = ("claim", "append", "publish", "agent")
LINE = "once\n"
BATCH = {
    "op": "run_tools",
    "run_id": "line",
    "tools": [
        {"op": "write_file", "path": "note", "content": ""},
        {"op": "exec", "command": "echo once >> note"},
        {"op": "read_file", "path": "note"},
    ],
}


def admission(case):
    if case == "agent":
        return {"op": "start", "run_id": "line", "prompt": "demo:sandbox"}
    return BATCH


def replicas(stack, work, binaries):
    token = secrets.token_hex(32)
    urls = []
    for index in range(3):
        port = loopback_port()
        addr = f"127.0.0.1:{port}"
        env = {"REPLICA_TOKEN": token, "REPLICA_BIND": addr,
               "REPLICA_DB": str(work / f"replica-{index}.sqlite")}
        process = stack.enter_context(child([binaries / "regional-replica"], work, env=env))

        def ready(port=port):
            request(port, "/v1/due", expected=401)
            return True

        wait_for("replica readiness", ready, [("replica", process)])
        urls.append("http://" + addr)
    return {"REGIONAL_REPLICAS": ",".join(urls), "REGIONAL_REPLICA_TOKEN": token,
            "REGIONAL_EPOCHS": "sqlite"}


def relay(stack, owner, token, held, *, private_call=None, deny_call=None, timings=None, observe=None):
    """Hold exact HTTP messages until SIGKILL and optionally time owner requests."""
    release = Event()
    routes = {f"/internal/v1/objects/agent/{case}/demo/send": case for case in CASES}

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def forward(self):
            if self.headers.get("Authorization") != "Bearer " + token:
                self.send_error(401)
                return
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            case = routes.get(self.path)
            # Worker heartbeats share the channel but have no command envelope.
            command = json.loads(body)["command"] if body and self.path.endswith("/send") else {}
            op = command.get("op")
            targeted = command.get("call_id") == "line:2"
            if observe:
                observe(self.path, command)
            if deny_call and op == "cancel_pending" and command.get("call_id") == deny_call:
                held[deny_call] = (self.path, body, None)
                release.wait(32)
                return
            if private_call and command.get("call_id") == private_call and op == "tree_result":
                held[private_call] = (self.path, body, None)
                release.wait(32)
                return
            # A patch exists in private output only. Never forward it before the kill.
            if targeted and case in ("append", "agent") and op in ("workspace_result", "tree_result"):
                held[case] = (self.path, body, None)
                release.wait(32)
                return
            conn = HTTPConnection("127.0.0.1", owner, timeout=15)
            start = time.monotonic()
            try:
                conn.request(self.command, self.path, body, {
                    "Authorization": "Bearer " + token, "Content-Type": "application/json",
                })
                response = conn.getresponse()
                data = response.read()
            except (OSError, HTTPException):
                # The owner was killed mid-request. Drop the worker's connection too.
                self.close_connection = True
                return
            finally:
                conn.close()
            if timings is not None and op in ("offline_claim", "tree_result"):
                timings[(command["call_id"], op)] = (start, time.monotonic())
            # The owner has committed. The worker never sees this response.
            if targeted and response.status == 200 and (
                (case == "claim" and op == "offline_claim") or
                (case == "publish" and op in ("workspace_result", "tree_result"))
            ):
                held[case] = (self.path, body, json.loads(data))
                release.wait(32)
                return
            self.send_response(response.status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = forward

    server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    stack.callback(release.set)
    return server.server_port


def verify(state, case, tree):
    if case == "agent":
        calls = state["calls"]
        require([c["kind"] for c in calls] == ["model", "sandbox", "model"] and
                all(c["status"] == "completed" for c in calls), "unexpected model ledger")
        require(calls[1]["offline"]["attempt"] == 2 and
                calls[1]["result"]["text"].strip() == "hello", "model guest recovery failed")
        require([m["role"] for m in state["runs"][0]["transcript"]] ==
                ["user", "assistant", "tool", "assistant"], "duplicate model continuation")
        return
    if tree:
        require(not state["files"] and state["workspace"]["generation"] == 3,
                f"{case}: duplicate tree publication")
    else:
        require(state["files"] == {"note": LINE}, f"{case}: expected exactly one line")
    calls = state["calls"]
    require([c["kind"] for c in calls] == ["tool", "sandbox", "tool"] and
            all(c["status"] == "completed" for c in calls), f"{case}: unexpected ledger")
    expected = 1 if case == "publish" else 2
    require(calls[1]["offline"]["attempt"] == expected, f"{case}: unexpected attempt")
    require(calls[1]["result"]["exit_code"] == 0, f"{case}: append failed")
    require(calls[2]["result"] == {"ok": True, "content": LINE}, f"{case}: wrong read")
    transcript = state["runs"][0]["transcript"]
    require([m["call_id"] for m in transcript if m["role"] == "tool"] ==
            ["line:1", "line:2", "line:3"], f"{case}: missing or duplicate continuation")


def drill(work, binaries, backend, engine):
    tokens = {case: secrets.token_hex(32) for case in CASES}
    worker_token = secrets.token_hex(32)
    config = work / "guest.json"
    config.write_text(json.dumps({**engine, "tenants": CASES}))
    env = {
        "REGIONAL_BACKEND": backend,
        "REGIONAL_DB": str(work / "authority.sqlite"),
        "REGIONAL_CREDENTIALS": json.dumps([
            {"tenant": case, "token": token, "external_tools": True}
            for case, token in tokens.items()
        ]),
        "REGIONAL_WORKER_TOKEN": worker_token,
    }

    def start_owner(stack, generation):
        port = loopback_port()
        settings = dict(env, REGIONAL_BIND=f"127.0.0.1:{port}",
                        REGIONAL_CACHE_DIR=str(work / generation))
        owner = stack.enter_context(child([binaries / "regional-server"], work, env=settings))
        wait_for("owner readiness", lambda: request(port, "/internal/v1/limits", worker_token),
                 [("owner", owner)])
        return port, owner

    def worker_env(port):
        return {
            "REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}",
            "REGIONAL_WORKER_TOKEN": worker_token,
            "REGIONAL_GUEST_CONFIG": str(config),
            "REGIONAL_MODEL": "scripted",
        }

    def start_worker(stack, port):
        return stack.enter_context(child([binaries / "regional-worker"], work, env=worker_env(port)))

    tree = "workspace_db" in engine
    with ExitStack() as storage, ExitStack() as stack:
        if backend == "log":
            env.update(replicas(storage, work, binaries))
        port, owner = start_owner(stack, "original")
        if tree:
            for case in CASES:
                subprocess.run([binaries / "regional-worker", "import-workspace", f"agent/{case}/demo"],
                               cwd=work, env=worker_env(port), check=True, stdout=subprocess.DEVNULL)
        admitted = {case: send(port, token, AGENT, "submit", admission(case))
                    for case, token in tokens.items()}
        held = {}
        worker = start_worker(stack, relay(stack, port, worker_token, held))
        wait_for("four interrupted calls", lambda: len(held) == len(CASES),
                 [("worker", worker), ("owner", owner)])
        stack.close()  # SIGKILL the worker before releasing any held messages.
        require(worker.returncode == owner.returncode == -signal.SIGKILL, "expected SIGKILL")
        for case, (_, body, reply) in held.items():
            if case in ("append", "publish"):
                cmd = json.loads(body)["command"]
                if tree:
                    require(cmd["result"]["exit_code"] == 0 and cmd["digest"] != cmd["base"]["digest"],
                            f"{case}: missing private tree edit")
                else:
                    require(cmd["exit_code"] == 0 and cmd["changes"] == {"note": LINE},
                            f"{case}: missing private guest append")
            if reply is not None:
                field = "claimed" if case == "claim" else "accepted"
                require(reply["fresh"] and reply["receipt"]["reply"][field],
                        f"{case}: missing fresh publication")
        print("SIGKILL after claim, private append and publication. Awaiting recovery.", flush=True)
        port, owner = start_owner(stack, "replacement")
        for case, token in tokens.items():
            state = request(port, AGENT, token)
            published = case == "publish"
            if case == "agent":
                require([c["status"] for c in state["calls"]] == ["completed", "started"],
                        "model result did not survive the crash")
                continue
            if tree:
                pin = state["calls"][1]["offline"]["base"]
                expected = {"generation": 2, "digest": json.loads(held[case][1])["command"]["digest"]} if published else pin
                require(state["workspace"] == expected and not state["files"], f"{case}: wrong crash root")
            else:
                require(state["files"] == {"note": LINE if published else ""},
                        f"{case}: wrong files after crash")
            statuses = ["completed", "completed" if published else "started", "pending"]
            require([c["status"] for c in state["calls"]] == statuses,
                    f"{case}: wrong ledger after crash")

        worker = start_worker(stack, port)
        deadline = time.monotonic() + 65
        pending = set(CASES)
        while pending:
            require(time.monotonic() < deadline, f"recovery stalled for {sorted(pending)}")
            require(owner.poll() is None and worker.poll() is None, "replacement exited")
            for case in list(pending):
                token = tokens[case]
                state = request(port, AGENT, token)
                if state["runs"][0]["status"] == "active":
                    continue
                require(state["runs"][0]["status"] == "completed", f"{case}: failed run")
                verify(state, case, tree)
                require(send(port, token, AGENT, "submit", admission(case)) == admitted[case],
                        f"{case}: changed admission receipt")
                path, body, reply = held[case]
                replay = request(port, path, worker_token, body)
                if reply is None:
                    require(replay["fresh"] and not replay["receipt"]["reply"]["accepted"],
                            "late private patch accepted")
                else:
                    require(replay == {"fresh": False, "receipt": reply["receipt"]},
                            f"{case}: lost internal receipt")
                require(request(port, AGENT, token) == state, f"{case}: replay changed state")
                outcome = "one model continuation" if case == "agent" else "one append, one read"
                print(f"PASS {backend} {case} — {outcome}, stable replay", flush=True)
                pending.remove(case)
            if pending:
                time.sleep(0.5)


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--embedded-v8", type=Path, help="use the standalone Rust/V8 guest binary")
    parser.add_argument("--macos-isolation", action="store_true", help="sandbox the embedded runner with a 128 MiB RSS guard")
    parser.add_argument("--wasm-baseline-only", action="store_true", help="use the embedded low-memory profile")
    parser.add_argument("--tree", action="store_true", help="exercise durable mounts with --embedded-v8")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/debug")
    args = parser.parse_args()
    os.umask(0o077)
    if args.macos_isolation and (os.uname().sysname != "Darwin" or not args.embedded_v8):
        parser.error("--macos-isolation requires macOS and --embedded-v8")
    if (args.tree or args.wasm_baseline_only) and not args.embedded_v8:
        parser.error("--tree and --wasm-baseline-only require --embedded-v8")
    if args.embedded_v8:
        engine = {"embedded_v8": str(args.embedded_v8.resolve(strict=True)),
                  "wasm_baseline_only": args.wasm_baseline_only or args.macos_isolation}
        if args.macos_isolation:
            engine["macos_isolation"] = {"rss_limit_mib": 128}
    else:
        node = shutil.which("node")
        guest = ROOT / "guest-shell"
        if not node or not (guest / "node_modules/unkernel").is_dir():
            raise SystemExit("Install Node 24.6+ and run npm ci --prefix guest-shell")
        engine = {"node": node, "package_dir": str(guest)}
    with tempfile.TemporaryDirectory(prefix="ro-guest-recovery-") as directory:
        if args.tree:
            engine["workspace_db"] = str(Path(directory) / "artifacts.sqlite")
        drill(Path(directory), args.bin_dir.resolve(), args.backend, engine)
