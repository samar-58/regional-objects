#!/usr/bin/env python3
"""Run the agent upgrade drill against disposable SQLite databases."""

import argparse
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
STRICT_SCHEMA = (
    "CREATE TABLE regional_agent("
    "id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL, body TEXT NOT NULL"
    ") STRICT"
)


def run(args, **kwargs):
    return subprocess.run(args, check=True, text=True, **kwargs)


def build(work, name, old_ref=None):
    crate = work / name
    src = crate / "src"
    src.mkdir(parents=True)
    shutil.copyfile(HERE / "handler.rs", src / "main.rs")
    dependency = ROOT / "crates/agent"
    if old_ref:
        dependency = work / "published-agent"
        for file in ("Cargo.toml", "src/lib.rs"):
            destination = dependency / file
            destination.parent.mkdir(parents=True, exist_ok=True)
            source = run(
                ["git", "show", f"{old_ref}:crates/agent/{file}"],
                cwd=ROOT,
                capture_output=True,
            ).stdout
            destination.write_text(source, encoding="utf-8")
    # The handler links SQLite alongside the agent, so it must use the same
    # rusqlite requirement as the agent revision it is built against.
    with open(dependency / "Cargo.toml", "rb") as manifest:
        rusqlite = tomllib.load(manifest)["dependencies"]["rusqlite"]
    (crate / "Cargo.toml").write_text(
        f'[package]\nname = "{name}"\nversion = "0.0.0"\nedition = "2021"\n'
        '[dependencies]\n'
        f'regional-agent = {{ path = {json.dumps(str(dependency))} }}\n'
        f'rusqlite = {{ version = {json.dumps(rusqlite["version"])}, '
        f'features = {json.dumps(rusqlite.get("features", []))} }}\n'
        'serde_json = "1"\n',
        encoding="utf-8",
    )
    # Seed the disposable crate with the versions cached by the locked workspace
    # build. Fresh offline resolution can reject a subsequently yanked release.
    shutil.copyfile(ROOT / "Cargo.lock", crate / "Cargo.lock")
    # Share dependency build artifacts while producing separate handler binaries.
    target = work / "target"
    run(["cargo", "build", "--offline", "--quiet", "--target-dir", target], cwd=crate)
    return target / "debug" / name


def command(op, **fields):
    return {"op": op, **fields}


def invoke(handler, db, *requests, read_only=False, expect_error=False):
    args = [handler, db]
    if read_only:
        args.append("--read-only")
    response = run(
        args,
        input="".join(json.dumps(request) + "\n" for request in requests),
        capture_output=True,
    ).stdout
    replies = [json.loads(line) for line in response.splitlines()]
    assert len(replies) == len(requests), replies
    assert all(("handler_error" in reply) == expect_error for reply in replies), replies
    return replies


def record(db):
    with sqlite3.connect(db) as conn:
        version, body = conn.execute(
            "SELECT version, body FROM regional_agent WHERE id=1"
        ).fetchone()
    return {"version": version, **json.loads(body)}


def cleanup_ready(db):
    with sqlite3.connect(db) as conn:
        return bool(conn.execute("SELECT count(*) FROM regional_agent_cleanup_ready").fetchone()[0])


def restore(checkpoint, destination):
    with sqlite3.connect(destination) as conn:
        conn.execute(STRICT_SCHEMA)
        body = {key: value for key, value in checkpoint.items() if key != "version"}
        conn.execute(
            "INSERT INTO regional_agent VALUES (1, ?, ?)",
            (checkpoint["version"], json.dumps(body)),
        )


def legacy_view(state):
    return {
        **state,
        "calls": [
            {key: value for key, value in call.items() if key in LEGACY_CALL_FIELDS}
            for call in state["calls"]
        ],
    }


LEGACY_CALL_FIELDS = {"call_id", "run_id", "kind", "status", "tool", "result", "resolution"}
START = command("start", run_id="drill", prompt="Run upgrade drill")
CLAIM_SANDBOX = command("claim", call_id="drill:2")
CLAIM_PENDING = command("claim", call_id="drill:3")
PLAN = command("sandbox_plan", call_id="drill:2", execution={"tenant": "local", "name": "drill"})
SUBMIT = command("sandbox_submit_attempt", call_id="drill:2", sandbox_id="sandbox-1")
HANDLE = command("sandbox_handle", call_id="drill:2", command_id="command-1")
UNKNOWN = command(
    "operator_mark_unknown", call_id="drill:2", actor="operator", reason="Provider reply lost"
)
RESOLVE = command(
    "resolve_sandbox", call_id="drill:2", actor="operator", reason="Receipt verified",
    exit_code=0, text="sandbox receipt",
)
CLEANED = command("sandbox_cleaned", call_id="drill:2")


def generate(old, db):
    replies = invoke(
        old, db, START, command("claim", call_id="drill:1"),
        command(
            "model_result", call_id="drill:1", text="Run then write",
            tools=[
                command("exec", command="fixture-job"),
                command("write_file", path="receipt.txt", content="recorded"),
            ],
        ),
        CLAIM_SANDBOX, None,
    )
    assert replies[-2] == {
        "claimed": True, "kind": "sandbox", "call_id": "drill:2", "run_id": "drill",
        "command": "fixture-job",
    }
    assert replies[-1] == record(db)
    return replies[-1]


def drill(work, current, old, checkpoint):
    db = work / "live.db"
    restore(checkpoint, db)
    before, = invoke(current, db, None)
    assert legacy_view(before) == checkpoint
    assert record(db) == checkpoint  # Inspect does not rewrite legacy storage.
    assert [call["status"] for call in before["calls"]] == ["completed", "started", "pending"]
    assert all(call["cleanup_pending"] is False for call in before["calls"])
    assert invoke(current, db, CLAIM_SANDBOX, CLAIM_PENDING) == [{"claimed": False}] * 2
    first_write = record(db)
    assert legacy_view(first_write) == {**checkpoint, "version": 2}
    assert invoke(current, db, None) == [before]
    print("PASS legacy inspect and first write preserve run, call order, transcript and model receipt")

    if old:
        assert_old_rejected(old, db)
        assert record(db) == first_write

    assert invoke(current, db, PLAN, SUBMIT, HANDLE) == [{"accepted": True}] * 3
    assert invoke(current, db, PLAN, SUBMIT, HANDLE) == [
        {"accepted": False, "replayed": True}
    ] * 3
    assert not cleanup_ready(db)  # The sandbox is still started.
    assert invoke(current, db, UNKNOWN, RESOLVE) == [
        {"accepted": True, "status": "unknown"},
        {"accepted": True, "status": "completed"},
    ]
    assert cleanup_ready(db)
    if old:
        assert_old_rejected(old, db)
        assert cleanup_ready(db)
        print("PASS published handler rejects v2 before rewriting sandbox identities, audit receipts or cleanup readiness")
    tool, followup = invoke(current, db, CLAIM_PENDING, command("claim", call_id="drill:4"))
    assert tool == {
        "claimed": True, "call_id": "drill:3", "run_id": "drill", "kind": "tool",
        "result": {"ok": True},
    }
    assert followup["claimed"] is True and followup["call_id"] == "drill:4"
    receipt = {"ok": True, "exit_code": 0, "text": "sandbox receipt"}
    assert followup["transcript"] == checkpoint["runs"][0]["transcript"] + [
        {"role": "tool", "call_id": "drill:2", "result": receipt},
        {"role": "tool", "call_id": "drill:3", "result": tool["result"]},
    ]
    finish = command("model_result", call_id="drill:4", text="Done", tools=[])
    finished, duplicate = invoke(current, db, finish, finish)
    assert finished["accepted"] is True and duplicate["accepted"] is False
    assert invoke(current, db, CLEANED, CLEANED) == [
        {"accepted": True}, {"accepted": False, "replayed": True},
    ]
    assert not cleanup_ready(db)
    drained = record(db)
    assert drained["runs"][0]["status"] == "completed"
    assert all(call["status"] == "completed" for call in drained["calls"])
    assert drained["files"] == {"receipt.txt": "recorded"}
    assert drained["calls"][0] == before["calls"][0]
    sandbox = drained["calls"][1]
    assert sandbox["result"] == receipt
    assert sandbox["resolution"] == {"actor": "operator", "reason": "Receipt verified"}
    assert sandbox["unknown_audit"] == {"actor": "operator", "reason": "Provider reply lost"}
    assert sandbox["execution"] == PLAN["execution"]
    assert sandbox["sandbox_id"] == SUBMIT["sandbox_id"]
    assert sandbox["command_id"] == HANDLE["command_id"]
    assert sandbox["cleanup_pending"] is False
    print("PASS current handler resolves original sandbox, resumes pending work and clears cleanup readiness")

    # Exercise the manual restore barrier: archive the drained database and give
    # the downgrade process a separately restored legacy snapshot.
    archive = work / "drained.db"
    db.rename(archive)
    restore(checkpoint, db)
    assert record(db) == checkpoint
    reader = old or current
    restored, = invoke(reader, db, None, read_only=True)
    assert legacy_view(restored) == checkpoint
    denied, = invoke(reader, db, CLAIM_SANDBOX, read_only=True, expect_error=True)
    assert "readonly database" in denied["handler_error"], denied
    assert record(db) == checkpoint
    assert record(archive) == drained
    print("PASS isolated legacy restore leaves the drained database and its audit receipts intact")


def assert_old_rejected(old, db):
    before = db.read_bytes()
    assert invoke(old, db, None, CLAIM_SANDBOX, expect_error=True) == [
        {"handler_error": "unsupported regional agent version"},
    ] * 2
    assert db.read_bytes() == before


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--old-ref", help="also compile and verify the historical handler at this git ref")
    parser.add_argument("--emit-fixture", action="store_true", help="print historical state as JSON")
    args = parser.parse_args()
    if args.emit_fixture and not args.old_ref:
        parser.error("--emit-fixture requires --old-ref")
    if not __debug__:
        parser.error("run with Python assertions enabled")
    with tempfile.TemporaryDirectory(prefix="agent-upgrade-") as temporary:
        work = Path(temporary)
        old = build(work, "published-handler", args.old_ref) if args.old_ref else None
        if args.emit_fixture:
            print(json.dumps(generate(old, work / "published.db"), indent=2))
            return
        checkpoint = json.loads((HERE / "legacy-state.json").read_text(encoding="utf-8"))
        if old:
            assert generate(old, work / "published.db") == checkpoint
            print("PASS golden checkpoint matches independently compiled published handler")
        drill(work, build(work, "current-handler"), old, checkpoint)


if __name__ == "__main__":
    main()
