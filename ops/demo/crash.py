#!/usr/bin/env python3
"""Watch a command survive the death of its server and worker.

From the repository root, with Rust, Python 3 and Node 24.6 or later, run

    npm ci --ignore-scripts --prefix guest-shell
    python3 ops/demo/crash.py

An agent runs a command that appends one line to a file. The command finishes
in its sandbox and both processes are killed before the result is saved. New
processes retry the command, and the file ends up with exactly one line. Then
the result from the dead attempt is delivered late and refused.

A loopback relay holds the first result so the crash always lands at that
moment. The recovery waits for the real 35-second lease. All storage is temporary.
"""

import argparse
import json
import os
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from http.client import HTTPException
from pathlib import Path

from guest_recovery import relay
from smoke import AGENT, ROOT, SmokeError, child, loopback_port, request, require, send, wait_for

# The relay recognizes this tenant and call.
TENANT = "append"
RUN = "line"
CALL = "line:2"
COMMAND = "echo 'invoice 1042 processed' >> done.txt"
LINE = "invoice 1042 processed\n"
BATCH = {
    "op": "run_tools",
    "run_id": RUN,
    "tools": [
        {"op": "write_file", "path": "done.txt", "content": ""},
        {"op": "exec", "command": COMMAND},
        {"op": "read_file", "path": "done.txt"},
    ],
}
COLORS = {"red": 31, "green": 32, "yellow": 33, "cyan": 36, "dim": 2, "bold": 1}


def paint(text, *styles):
    if not sys.stdout.isatty() or "NO_COLOR" in os.environ:
        return text
    return "".join(f"\033[{COLORS[s]}m" for s in styles) + text + "\033[0m"


class Screen:
    """Print each step slowly enough to read in a recording."""

    def __init__(self, pause):
        self.pause = pause

    def step(self, title):
        time.sleep(self.pause)
        print("\n" + paint(title, "bold"), flush=True)

    def note(self, text, *styles):
        time.sleep(self.pause / 2)
        print("  " + paint(text, *styles), flush=True)


def binaries(directory):
    if directory is None:
        print("Building the server and worker. The first build can take a few minutes.", flush=True)
        subprocess.run(["cargo", "build", "--quiet", "--locked", "-p", "regional-server",
                        "-p", "regional-worker"], cwd=ROOT, check=True)
        target = os.environ.get("CARGO_TARGET_DIR", "target")
        directory = ROOT / target / "debug"
    return directory.resolve()


def wait_for_retry(port, token, owner, worker, live):
    """Wait for the lease, the second attempt and the final read."""
    start = time.monotonic()
    retried = False
    while time.monotonic() - start < 70:
        require(owner.poll() is None and worker.poll() is None, "a replacement process exited")
        state = request(port, AGENT, token)
        attempt = state["calls"][1]["offline"]["attempt"]
        elapsed = int(time.monotonic() - start)
        if live:
            print(f"\r  waiting for attempt 1's lease to expire  {elapsed:2d}s", end="", flush=True)
        if attempt == 2 and not retried:
            retried = True
            print(("\r\033[K" if live else "") +
                  f"  {elapsed}s later the lease expired. Attempt 2 started in a fresh sandbox.", flush=True)
            live = False
        if state["runs"][0]["status"] != "active":
            return state
        time.sleep(0.25)
    raise SmokeError("recovery stalled")


def demo(work, bins, engine, screen):
    token, worker_token = secrets.token_hex(32), secrets.token_hex(32)
    config = work / "guest.json"
    config.write_text(json.dumps({**engine, "tenants": [TENANT]}))

    def start_owner(stack, log):
        port = loopback_port()
        owner = stack.enter_context(child([bins / "regional-server"], work, output=log, env={
            "REGIONAL_BIND": f"127.0.0.1:{port}",
            "REGIONAL_DB": str(work / "authority.sqlite"),
            "REGIONAL_WORKER_TOKEN": worker_token,
            "REGIONAL_CREDENTIALS": json.dumps(
                [{"tenant": TENANT, "token": token, "external_tools": True}]),
        }))
        wait_for("server readiness", lambda: request(port, "/internal/v1/limits", worker_token),
                 [("server", owner)])
        return port, owner

    def start_worker(stack, log, port):
        return stack.enter_context(child([bins / "regional-worker"], work, output=log, env={
            "REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port}",
            "REGIONAL_WORKER_TOKEN": worker_token,
            "REGIONAL_GUEST_CONFIG": str(config),
            "REGIONAL_MODEL": "external",
        }))

    with (work / "processes.log").open("wb") as log, ExitStack() as stack:
        screen.step("1. An agent asks for one command")
        port, owner = start_owner(stack, log)
        receipt = send(port, token, AGENT, "submit", BATCH)
        screen.note("$ " + COMMAND, "cyan")
        held = {}
        worker = start_worker(stack, log, relay(stack, port, worker_token, held))
        wait_for("the first attempt", lambda: TENANT in held, [("worker", worker), ("server", owner)])
        path, late, _ = held[TENANT]
        attempt = json.loads(late)["command"]
        require(attempt["exit_code"] == 0 and attempt["changes"] == {"done.txt": LINE},
                "the first attempt did not finish its private edit")
        screen.note("The command ran in a throwaway Linux sandbox and exited 0.")
        screen.note("Its result has not reached the server yet.", "yellow")

        screen.step("2. Kill everything")
        pids = worker.pid, owner.pid
        stack.close()
        require(worker.returncode == owner.returncode == -signal.SIGKILL, "expected SIGKILL")
        screen.note(f"kill -9 {pids[0]}   worker dead", "red")
        screen.note(f"kill -9 {pids[1]}   server dead", "red")
        screen.note("Did the command run? From the outside you can't tell.")

        screen.step("3. Start new processes on the same database")
        port, owner = start_owner(stack, log)
        state = request(port, AGENT, token)
        require(state["files"] == {"done.txt": ""} and state["calls"][1]["status"] == "started",
                "the crash exposed an unsaved edit")
        screen.note("The run is still there. done.txt is empty, so no half-saved work leaked.")
        worker = start_worker(stack, log, port)
        state = wait_for_retry(port, token, owner, worker, sys.stdout.isatty())
        require(state["runs"][0]["status"] == "completed", "the run failed")

        screen.step("4. Read the file")
        require(state["files"] == {"done.txt": LINE} and state["calls"][1]["offline"]["attempt"] == 2,
                "expected two attempts and exactly one line")
        screen.note("$ cat done.txt", "cyan")
        screen.note(LINE.strip(), "green")
        screen.note("The command ran twice. One result was saved.", "bold")

        screen.step("5. Now try to break it")
        reply = request(port, path, worker_token, late)
        require(reply["fresh"] and not reply["receipt"]["reply"]["accepted"], "accepted a stale result")
        screen.note("Attempt 1's late result arrives         refused", "green")
        require(send(port, token, AGENT, "submit", BATCH) == receipt, "the receipt changed")
        screen.note("The client sends its request again      same receipt, nothing re-run", "green")
        require(request(port, AGENT, token)["files"] == {"done.txt": LINE}, "a replay changed the file")
        screen.note("done.txt                                still one line", "green")
        print(flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--bin-dir", type=Path, help="use existing binaries instead of building")
    parser.add_argument("--pause", type=float, default=1.2, help="seconds between steps (default 1.2)")
    parser.add_argument("--native", type=Path, metavar="BUSYBOX",
                        help="use the native Linux guest from --bin-dir with this static BusyBox")
    args = parser.parse_args()
    node, guest = shutil.which("node"), ROOT / "guest-shell"
    if args.native:
        if not args.bin_dir:
            parser.error("--native requires --bin-dir")
        engine = {"native_linux": str((args.bin_dir / "regional-native-guest").resolve(strict=True)),
                  "busybox": str(args.native.resolve(strict=True))}
    elif not node or not (guest / "node_modules/unkernel").is_dir():
        raise SystemExit("Install Node 24.6 or later, then run npm ci --ignore-scripts --prefix guest-shell")
    else:
        engine = {"node": node, "package_dir": str(guest)}
    os.umask(0o077)
    bins = binaries(args.bin_dir)
    with tempfile.TemporaryDirectory(prefix="ro-crash-") as directory:
        demo(Path(directory), bins, engine, Screen(max(0, args.pause)))


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    try:
        main()
    except (SmokeError, KeyboardInterrupt, OSError, HTTPException, ValueError, KeyError,
            subprocess.SubprocessError) as error:
        sys.exit(f"Crash demo failed: {error or type(error).__name__}")
