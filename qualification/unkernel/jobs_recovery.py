#!/usr/bin/env python3
"""Crash an isolated worker and owner with a private job result in flight."""
import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from urllib.parse import urlsplit

from durable_node import request
from jobs import (
    INPUT_V1, INPUT_V2, NESTED_BYTES, ROOT, SCRATCH, SOURCE, TENANT, JobsDrill,
    check_job, check_workspace, is_digest, make_fixture, record_job, replicas, require,
)

JOB = "recover"
OBJECT = f"/internal/v1/objects/agent/{TENANT}/{SCRATCH}"
ARTIFACT = "published.txt"
COMMAND = """set -eu
test "$PWD" = /work
test ! -e published.txt
test "$(cat input.txt)" = "regional-jobs-fixture-v1"
test "$(cat nested/info.txt)" = "original-nested-value"
cat input.txt >> published.txt
printf 'private edit\\n' > input.txt
printf 'recovered\\n'"""


class Processes(ExitStack):
    """Retain process handles from the existing owner and replica helpers."""

    def __init__(self):
        super().__init__()
        self.children = []

    def enter_context(self, manager):
        value = super().enter_context(manager)
        if isinstance(value, subprocess.Popen):
            self.children.append(value)
        return value


def degraded_log(storage, drill):
    settings = replicas(storage, drill.work, drill.binary.parent)
    require(len(storage.children) == 3, "expected three loopback replicas")
    failed = storage.children[-1]
    failed.kill()
    require(failed.wait(timeout=5) == -signal.SIGKILL, "third replica survived")
    # Keep its port reserved but unlistened throughout admission and recovery.
    port = urlsplit(settings["REGIONAL_REPLICAS"].split(",")[-1]).port
    offline = storage.enter_context(socket.socket())
    offline.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    offline.bind(("127.0.0.1", port))
    drill.settings.update(settings)
    drill.report["replicasOnline"] = 2
    drill.report["replicasConfigured"] = 3


class ResultGate:
    """Forward loopback worker RPCs, including heartbeats, except one publication."""

    def __init__(self, stack, drill):
        self.owner = drill.port
        self.closed = False
        self.release = Event()
        self.staged = Event()
        self.body = None
        gate = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def forward(self):
                auth = "Bearer " + drill.internal
                if self.headers.get("Authorization") != auth:
                    self.send_error(401)
                    return
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                if self.path == OBJECT + "/send" and json.loads(body)["command"]["op"] == "tree_result":
                    gate.body = body
                    gate.staged.set()
                    if not gate.release.wait(20) or gate.closed:
                        return  # never publish on timeout or teardown
                headers = {"Authorization": auth, "Content-Type": "application/json"}
                with closing(HTTPConnection("127.0.0.1", gate.owner, timeout=15)) as conn:
                    conn.request(self.command, self.path, body, headers)
                    response = conn.getresponse()
                    data = response.read()
                self.send_response(response.status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            do_GET = do_POST = forward

        server = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        self.port = server.server_port
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        stack.callback(thread.join)
        stack.callback(server.shutdown)
        stack.callback(self.close)

    def close(self):
        self.closed = True
        self.release.set()

    def pending(self, drill, worker, head, attempt):
        # The original 35-second lease must expire through the real alarm scan.
        deadline = time.monotonic() + 75
        while not self.staged.wait(0.25):
            require(worker.poll() is None and time.monotonic() < deadline,
                    f"attempt {attempt} stalled: {drill.log.read_text(errors='replace')}")
            check_job(drill.inspect_job(JOB), JOB, head, status=("queued", "running"))
        cmd = json.loads(self.body)["command"]
        job = check_job(drill.inspect_job(JOB), JOB, head, status="running", source_current=attempt == 1)
        require(cmd["call_id"] == JOB + ":1" and cmd["attempt"] == job["attempt"] == attempt
                and cmd["base"]["digest"] == head and cmd["digest"] != head
                and cmd["result"]["exit_code"] == 0 and cmd["result"]["text"] == "recovered\n"
                and job["output"] is None and job["result"] is None and is_digest(job["image_digest"]),
                f"unexpected private result on attempt {attempt}: {cmd}, {job}")
        drill.read_job_file(JOB, ARTIFACT, expected=409)
        print(f"attempt {attempt} staged, no public output", file=sys.stderr, flush=True)
        return cmd, job


def state(drill):
    return request(drill.port, OBJECT, drill.internal)


def exercise(args, work):
    drill = JobsDrill(work, args)
    with Processes() as storage:
        if args.backend == "log":
            degraded_log(storage, drill)
        with Processes() as original:
            drill.owner(original, "original")
            owner, = original.children
            source = make_fixture(work)
            drill.upload("import-workspace", f"agent/{TENANT}/{SOURCE}", source)
            drill.upload("import-workspace", f"agent/{TENANT}/{SCRATCH}")
            shutil.rmtree(source)
            project = check_workspace(drill.workspace(SOURCE), SOURCE, empty=False)
            head = project["workspace"]["digest"]
            payload = drill.job_payload(head, COMMAND)
            check_job(drill.submit_job(JOB, payload), JOB, head, status="queued", source_current=True)
            start = time.monotonic()
            first = ResultGate(original, drill)
            with drill.worker(port=first.port) as worker:
                cmd1, running = first.pending(drill, worker, head, 1)
                before = state(drill)
                require(before["workspace"] == cmd1["base"], "first attempt published privately staged bytes")
                expires = before["calls"][0]["offline"]["expires_at"]
        require(worker.returncode == owner.returncode == -signal.SIGKILL, "expected worker and owner loss")

        with ExitStack() as recovery:
            drill.owner(recovery, "replacement")
            require(state(drill) == before and drill.inspect_job(JOB) == running, "takeover changed job")
            require(drill.workspace(SOURCE) == project, "first attempt mutated source")
            # Move the source while the old lease is still outstanding.
            edited = drill.write_workspace_file(SOURCE, "input.txt", INPUT_V2, base=head,
                                                generation=project["workspace"]["generation"], op_id="new-input")
            updated = drill.workspace(SOURCE)
            require(edited["workspace"] == updated["workspace"] and updated["workspace"]["digest"] != head,
                    "source failed to advance")
            second = ResultGate(recovery, drill)
            with drill.worker(port=second.port) as replacement:
                cmd2, retry = second.pending(drill, replacement, head, 2)
                require(time.time() >= expires, "retry preceded first lease expiry")
                require(cmd2["base"] == cmd1["base"] and cmd2["digest"] == cmd1["digest"]
                        and running["image_digest"] == retry["image_digest"],
                        "retry changed its input root, image or staged bytes")
                active = state(drill)
                # Deliver the exact delayed request while the new attempt holds
                # the same base. Only the attempt fence can distinguish them.
                late = request(drill.port, OBJECT + "/send", drill.internal, first.body)
                require(late["fresh"] and late["receipt"]["reply"]["accepted"] is False
                        and late["receipt"]["reply"]["status"] == "started"
                        and state(drill) == active and drill.inspect_job(JOB) == retry,
                        "the stale attempt changed the active job")
                second.release.set()
                done, _ = drill.wait_terminal(JOB, head, replacement)
                elapsed = round((time.monotonic() - start) * 1000)
                check_job(done, JOB, head, status="succeeded", source_current=False)
                expected = {"digest": cmd2["digest"], "generation": cmd1["base"]["generation"] + 1}
                require(done["attempt"] == 2 and done["output"] == expected
                        and done["image_digest"] == running["image_digest"]
                        and done["result"] == {"ok": True, "exit_code": 0, "text": "recovered\n"},
                        f"unexpected recovered result: {done}")
                final = state(drill)
                require(len(final["calls"]) == len(final["runs"]) == 1
                        and final["calls"][0]["offline"]["output"] == final["workspace"] == expected,
                        "duplicate job or publication")

        with ExitStack() as audit:
            drill.owner(audit, "audit")
            for body, accepted in ((first.body, False), (second.body, True)):
                replay = request(drill.port, OBJECT + "/send", drill.internal, body)
                require(not replay["fresh"] and replay["receipt"]["reply"]["accepted"] is accepted,
                        "restart lost publication decisions")
            require(drill.submit_job(JOB, payload) == done and drill.inspect_job(JOB) == done
                    and state(drill) == final, "replay changed the completed job")
            artifact = drill.read_job_file(JOB, ARTIFACT, expected_root=expected["digest"])
            require(artifact == INPUT_V1
                    and drill.read_job_file(JOB, "input.txt", expected_root=expected["digest"]) == b"private edit\n"
                    and drill.read_job_file(JOB, "nested/info.txt", expected_root=expected["digest"]) == NESTED_BYTES,
                    "published artifact did not come from the original pin")
            current = updated["workspace"]["digest"]
            require(drill.workspace(SOURCE) == updated and drill.read_workspace_file(SOURCE, current, "input.txt") == INPUT_V2,
                    "retry overwrote a user edit")
            drill.read_workspace_file(SOURCE, current, ARTIFACT, expected=404)
            record_job(drill.report, done, elapsed, artifact_bytes=artifact)
            drill.report.update(leaseExpiry=expires,
                                sourceAfterEdit=current, originalFork=cmd1["base"],
                                stalePublicationRejected=True, publicationCount=1,
                                publicationReceiptsReplayed=True)
    return drill.report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--native", type=Path, metavar="BUSYBOX",
                        help="use the native Linux guest from --bin-dir with this static BusyBox")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-jobs-recovery-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    main()
