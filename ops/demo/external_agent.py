#!/usr/bin/env python3
"""Exercise the real SDK, HTTP service, worker and offline guest in a disposable deployment."""

import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import tempfile

from smoke import ROOT, child, request, start_server


def run(with_claude, embedded_v8=None):
    node = shutil.which("node")
    if not node:
        raise SystemExit("Install Node 24.6 or later.")
    bridge = ROOT / "integrations/mcp"
    guest = ROOT / "guest-shell"
    for directory in ((bridge,) if embedded_v8 else (bridge, guest)):
        if not (directory / "node_modules").is_dir():
            raise SystemExit(f"Run npm ci --prefix {directory}")
    subprocess.run(
        [
            "cargo",
            "build",
            "--locked",
            "-p",
            "regional-server",
            "-p",
            "regional-worker",
        ],
        cwd=ROOT,
        check=True,
    )
    metadata = subprocess.check_output(
        ["cargo", "metadata", "--no-deps", "--format-version=1"], cwd=ROOT
    )
    binaries = Path(json.loads(metadata)["target_directory"]) / "debug"
    with (
        tempfile.TemporaryDirectory(prefix="ro-external-") as tmp,
        ExitStack() as stack,
    ):
        work = Path(tmp)
        token = secrets.token_hex(32)
        db = work / "authority.sqlite"
        credential = json.dumps(
            [{"tenant": "demo", "token": token, "external_tools": True}]
        )
        port, _ = start_server(
            stack, binaries / "regional-server", work, db, credential, token
        )
        config = work / "guest.json"
        engine = ({"embedded_v8": str(embedded_v8.resolve(strict=True))} if embedded_v8
                  else {"node": node, "package_dir": str(guest)})
        config.write_text(json.dumps({**engine, "tenants": ["demo"]}))
        stack.enter_context(
            child(
                [binaries / "regional-worker"],
                work,
                env={
                    "REGIONAL_DB": str(db),
                    "REGIONAL_MODEL": "external",
                    "REGIONAL_GUEST_CONFIG": str(config),
                },
            )
        )
        access = {
            "REGIONAL_URL": f"http://127.0.0.1:{port}",
            "REGIONAL_OBJECT": "demo",
            "REGIONAL_TOKEN": token,
        }
        subprocess.run(
            [node, bridge / "smoke.mjs"], cwd=work, env=access, check=True, timeout=55
        )
        if with_claude:
            live(work, port, access, node, bridge)
        stack.close()
        # Replace the server with a fresh process and inspect the published result.
        port, _ = start_server(
            stack, binaries / "regional-server", work, db, credential, token
        )
        state = request(port, "/v1/agent/demo", token)
        assert state["files"]["sorted.txt"] == "apple\npear\n"
        cancelled = request(port, "/v1/agent/demo/runs/sdk-approval", token)
        assert cancelled["status"] == "cancelled" and cancelled["calls"][0]["status"] == "cancelled"
        receipt = request(port, "/v1/agent/demo/receipts/sdk-approval-cancel", token)
        assert receipt["reply"] == {"run_id": "sdk-approval", "status": "cancelled"}
        if with_claude:
            assert state["files"]["reverse.txt"] == "pear\napple\n"
        print(
            "PASS published workspace recovered after restarting the service",
            flush=True,
        )


def live(work, port, access, node, bridge):
    config = work / "mcp.json"
    # The tenant token is isolated to the bridge process via a temporary mode-0600 file.
    config.write_text(
        json.dumps(
            {
                "mcpServers": {
                    "regional": {
                        "command": node,
                        "args": [str(bridge / "server.mjs")],
                        "env": access,
                    }
                }
            }
        )
    )
    config.chmod(0o600)
    tools = "mcp__regional__regional_run,mcp__regional__regional_status"
    prompt = (
        "Use regional_run exactly once with run_id live-sort and two tools: "
        "exec command 'sort -r names.txt > reverse.txt', then read_file reverse.txt. "
        "Use regional_status until completed. Report the file contents."
    )
    subprocess.run(
        [
            "claude",
            "-p",
            "--model",
            "claude-opus-5-5",
            "--effort",
            "high",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--strict-mcp-config",
            "--mcp-config",
            str(config),
            "--setting-sources",
            "",
            "--tools",
            "",
            "--allowedTools",
            tools,
            "--max-budget-usd",
            "1.00",
            "--",
            prompt,
        ],
        cwd=work,
        check=True,
        timeout=150,
    )
    state = request(port, "/v1/agent/demo", access["REGIONAL_TOKEN"])
    calls = [c for c in state["calls"] if c["run_id"] == "live-sort"]
    assert (
        next(r["status"] for r in state["runs"] if r["run_id"] == "live-sort")
        == "completed"
    )
    assert any(c["kind"] == "sandbox" and c["result"]["exit_code"] == 0 for c in calls)
    assert any(
        c["kind"] == "tool" and c["result"].get("content") == "pear\napple\n"
        for c in calls
    )
    assert state["files"]["reverse.txt"] == "pear\napple\n"
    print(
        "PASS live Claude Code submitted the guest command and read its published output",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--claude",
        action="store_true",
        help="also use the signed-in Claude CLI and its model account",
    )
    os.umask(0o077)
    parser.add_argument("--embedded-v8", type=Path, help="use the standalone Rust/V8 guest binary")
    args = parser.parse_args()
    run(args.claude, args.embedded_v8)
