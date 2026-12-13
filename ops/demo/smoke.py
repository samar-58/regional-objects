#!/usr/bin/env python3
"""Exercise the local daemon and scripted worker against fresh SQLite files."""

from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[2]
APPROVAL = "/v1/approval/demo"
AGENT = "/v1/agent/demo"
APPROVAL_RECEIPT = APPROVAL + "/receipts/approve"
AGENT_RECEIPT = AGENT + "/receipts/start"
FILE = "demo.txt"
CONTENTS = "hello"
SUMMARY = "Scripted reply"


class SmokeError(Exception):
    pass


def require(condition, message):
    if not condition:
        raise SmokeError(message)


@contextmanager
def child(args, workdir, *, env=None, output=None):
    process = subprocess.Popen(
        args, cwd=workdir, env=env, stdout=output, stderr=output,
        start_new_session=True,
    )
    try:
        yield process
    finally:
        if process.poll() is None:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        process.wait(timeout=5)


def run(args, workdir, label, timeout, *, env=None):
    with child(args, workdir, env=env) as process:
        try:
            status = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            raise SmokeError(f"{label} timed out after {timeout}s") from None
        require(status == 0, f"{label} exited with status {status}")


def loopback_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def request(port, path, token=None, body=None, expected=200):
    headers = {}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    if body is not None:
        headers["Content-Type"] = "application/json"
    connection = HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("GET" if body is None else "POST", path, body, headers)
        response = connection.getresponse()
        data = response.read()
        require(response.status == expected, f"{path} returned HTTP {response.status}, expected {expected}")
        return json.loads(data) if data and expected == 200 else None
    finally:
        connection.close()


def send(port, token, path, event_id, command):
    return request(port, path + "/events", token, json.dumps({
        "event_id": event_id, "command": command,
    }))


def wait_for(label, probe, processes):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        for name, process in processes:
            status = process.poll()
            require(status is None, f"{name} exited with status {status} while waiting for {label}")
        try:
            value = probe()
            if value:
                return value
        except (OSError, HTTPException):
            pass
        time.sleep(0.25)
    raise SmokeError(f"timed out waiting for {label}")


def start_server(stack, executable, workdir, db, credentials, token):
    port = loopback_port()
    server = stack.enter_context(child([executable], workdir, env={
        "REGIONAL_BIND": f"127.0.0.1:{port}",
        "REGIONAL_DB": str(db),
        "REGIONAL_CREDENTIALS": credentials,
    }, output=subprocess.DEVNULL))

    def ready():
        request(port, "/ready")
        # Confirm the process on this port accepts this run's random credential
        # before sending any mutations.
        probe = "/v1/agent/readiness-probe"
        request(port, probe, expected=401)
        request(port, probe, token, expected=404)
        return True

    wait_for("authenticated server readiness", ready, [("server", server)])
    return port, server


def completed_agent(port, token):
    state = request(port, AGENT, token)
    if not any(run["run_id"] == "demo" and run["status"] == "completed" for run in state["runs"]):
        return None
    require(state["files"].get(FILE) == CONTENTS, "expected the durable workspace file")
    require([call["kind"] for call in state["calls"]] == ["model", "tool", "tool", "model"],
            "expected two model calls and two file calls")
    require(all(call["status"] == "completed" for call in state["calls"]),
            "expected all agent calls to complete")
    transcript = state["runs"][0]["transcript"]
    require(any(entry.get("result") == {"ok": True, "content": CONTENTS} for entry in transcript),
            "expected the transcript to record the file read")
    require(transcript[-1].get("text") == SUMMARY, "expected the scripted final text")
    return state


def verify(port, tenant, other, approval, approved, started, agent):
    require(request(port, APPROVAL, tenant) == approval, "approval state changed")
    require(request(port, APPROVAL_RECEIPT, tenant) == approved, "approval receipt changed")
    require(request(port, AGENT, tenant) == agent, "agent state changed")
    require(request(port, AGENT_RECEIPT, tenant) == started, "agent start receipt changed")
    request(port, AGENT_RECEIPT, expected=401)
    request(port, APPROVAL_RECEIPT, other, expected=404)
    request(port, AGENT_RECEIPT, other, expected=404)
    request(port, APPROVAL, other, expected=404)
    request(port, AGENT, other, expected=404)


def smoke(workdir, server_exe, worker_exe):
    tenant, other = secrets.token_hex(32), secrets.token_hex(32)
    credentials = json.dumps([
        {"tenant": "demo", "token": tenant, "external_tools": True},
        {"tenant": "other", "token": other},
    ])
    db = workdir / "authority.db"
    backup = workdir / "backup.db"
    restore_dir = workdir / "restore"
    restore_dir.mkdir()
    restored = restore_dir / "authority.db"
    snapshotter = [sys.executable, ROOT / "ops/local_snapshot.py"]
    worker_env = {"REGIONAL_DB": str(db), "REGIONAL_MODEL": "scripted"}

    with ExitStack() as stack:
        port, server = start_server(stack, server_exe, workdir, db, credentials, tenant)
        send(port, tenant, APPROVAL, "request", {
            "type": "Request", "request_id": "demo",
            "expires_at": int(time.time()) + 120,
            "payload": {"summary": "Review the report"},
        })
        pending = request(port, APPROVAL, tenant)
        require(pending["status"] == "pending", "expected a pending approval")
        approved = send(port, tenant, APPROVAL, "approve", {
            "type": "Approve", "request_id": "demo", "by": "demo-reviewer",
        })
        approval = request(port, APPROVAL, tenant)
        require(approval["status"] == "approved" and approval["decided_by"] == "demo-reviewer",
                "expected the approval to record the decision")
        require(approved["status"] == "applied" and approved["reply"] == approval,
                "expected an applied approval receipt")
        started = send(port, tenant, AGENT, "start", {
            "op": "start", "run_id": "demo", "prompt": "demo:file",
        })
        require(started["status"] == "applied" and started["reply"] == {"run_id": "demo", "status": "active"},
                "expected an applied agent start receipt")
        worker = stack.enter_context(child([worker_exe], workdir, env=worker_env))
        agent = wait_for("scripted agent completion", lambda: completed_agent(port, tenant),
                         [("server", server), ("worker", worker)])
        verify(port, tenant, other, approval, approved, started, agent)
        print("PASS approval, scripted agent, and tenant isolation", flush=True)

        workspace = "/v1/agent/host-workspace"
        batch = {"op": "run_tools", "run_id": "edit", "tools": [
            {"op": "write_file", "path": "note.txt", "content": "before"},
            {"op": "list_files"},
            {"op": "edit_file", "path": "note.txt", "old_text": "before", "new_text": "after"},
            {"op": "read_file", "path": "note.txt"},
        ]}
        admitted = send(port, tenant, workspace, "edit-request", batch)
        status_path = workspace + "/runs/edit"

        def workspace_completed():
            run_state = request(port, status_path, tenant)
            if run_state["status"] != "completed":
                return None
            calls = run_state["calls"]
            require(len(calls) == 4 and all(c["kind"] == "tool" and c["status"] == "completed" for c in calls),
                    "expected four completed host tools")
            require(calls[1]["result"] == {"ok": True, "paths": ["note.txt"]},
                    "unexpected workspace listing")
            require(calls[3]["result"] == {"ok": True, "content": "after"},
                    "expected the edited workspace contents")
            return run_state

        completed = wait_for("native workspace edit", workspace_completed, [("server", server), ("worker", worker)])
        review_path = "/v1/agent/parked-review"
        send(port, tenant, review_path, "review-start", {
            "op": "start", "run_id": "review", "prompt": "demo:approval",
        })

        def awaiting_decision():
            state = request(port, review_path, tenant)
            return next((c for c in state["calls"]
                         if c["kind"] == "approval" and c["status"] == "awaiting"), None)

        parked = wait_for("agent approval request", awaiting_decision,
                          [("server", server), ("worker", worker)])
        run([*snapshotter, db, backup], workdir, "online backup", 30)
        for process in (worker, server):
            process.kill()
            require(process.wait(timeout=5) == -signal.SIGKILL, "expected SIGKILL")
        stack.close()

        port, server = start_server(stack, server_exe, workdir, db, credentials, tenant)
        restarted = stack.enter_context(child([worker_exe], workdir, env=worker_env))
        verify(port, tenant, other, approval, approved, started, agent)
        require(send(port, tenant, workspace, "edit-request", batch) == admitted,
                "lost original workspace receipt on restart")
        require(request(port, status_path, tenant) == completed, "workspace call results changed after replay")
        print("PASS four host-only workspace calls and original receipt after restart", flush=True)
        require(awaiting_decision() == parked, "approval changed during restart")
        request(port, review_path, other, expected=404)
        decision = {"op": "decide_approval", "call_id": parked["call_id"], "approved": True}
        receipt = send(port, tenant, review_path, "decision", decision)
        require(receipt == send(port, tenant, review_path, "decision", decision),
                "replayed decision returned a different receipt")
        def finished_review():
            state = request(port, review_path, tenant)
            if state["runs"][0]["status"] != "completed":
                return False
            require([c["kind"] for c in state["calls"]] == ["model", "approval", "model"],
                    "unexpected provider call after approval")
            return True
        wait_for("approved agent completion", finished_review,
                 [("server", server), ("worker", restarted)])
        print("PASS agent parked across restart and resumed once after approval", flush=True)
        require(restarted.poll() is None, "worker exited after restart")
        print("PASS receipts and state after SIGKILL and restart of both processes", flush=True)
        stack.close()

        run([*snapshotter, backup, restored], workdir, "restore", 30)
        port, _ = start_server(stack, server_exe, restore_dir, restored, credentials, tenant)
        verify(port, tenant, other, approval, approved, started, agent)
        require(awaiting_decision() == parked, "backup lost the parked approval")
        print("PASS receipts and state from the restored online backup", flush=True)


def main():
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="regional-smoke-") as directory:
        workdir = Path(directory)
        target = workdir / "target"
        env = {name: value for name, value in os.environ.items() if not name.startswith("REGIONAL_")}
        run(["cargo", "build", "--locked", "--target-dir", target,
             "-p", "regional-server", "-p", "regional-worker", "--features", "regional-worker/scripted-model"],
            ROOT, "server and worker build", 600, env=env)
        smoke(workdir, target / "debug/regional-server", target / "debug/regional-worker")


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    try:
        main()
    except (SmokeError, KeyboardInterrupt, OSError, HTTPException, ValueError, KeyError,
            subprocess.TimeoutExpired) as error:
        sys.exit(f"Smoke test failed: {error or type(error).__name__}")
