#!/usr/bin/env python3
"""Observe unpublished data, interrupt a real worker and compare offline compaction."""
import argparse
from contextlib import closing, ExitStack
from http.client import HTTPConnection
import io
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.parse import urlencode

from guest_recovery import relay
from smoke import ROOT, child, request, require, send, wait_for
from workspace_recovery import CHUNK, VALUES, Service, agent, at, batch, command, prepare
from workspace_inventory import inventory
from workspace_restore import restore_pair
from workspace_snapshot import export_pair


def observe(service):
    result = inventory(service.authority, service.artifacts)
    require(result["liveDeletionAllowed"] is False, "inventory permitted a live delete")
    return result


def streaming(service):
    # The archive decoder stages at 4 MiB, before validating the gzip footer.
    # No active agent call spans this interval.
    base = service.cli("import-workspace", "agent/fixture/stream")["workspace"]
    service.api("stream", "/checkpoints", "POST", id="initial", name="empty", **at(base))
    commit = "a" * 40
    data = b"".join(bytes([n]) * CHUNK for n in range(16))
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz", format=tarfile.PAX_FORMAT,
                      pax_headers={"comment": commit}) as archive:
        entry = tarfile.TarInfo("repo/data")
        entry.size = len(data)
        archive.addfile(entry, io.BytesIO(data))
    body = buf.getvalue()
    query = urlencode(dict(id="import", repository="fixture/repo", branch="main", commit=commit, **at(base)))
    headers = {"Authorization": "Bearer " + service.token, "Content-Length": str(len(body))}
    with closing(HTTPConnection("127.0.0.1", service.port, timeout=15)) as conn:
        conn.request("POST", agent("stream") + "/workspace/imports?" + query, body[:-8], headers)
        with closing(sqlite3.connect(service.artifacts.as_uri() + "?mode=ro", uri=True)) as db:
            wait_for("first staging commit", lambda: db.execute(
                "SELECT objects FROM workspace_usage WHERE scope='agent/fixture/stream'").fetchone()[0] > 1, [])
        during = observe(service)
        require(during["activeAgents"] == 0 and during["unreferenced"]["artifacts"] == 17,
                f"expected 16 staged chunks and a manifest: {during}")
        require(service.api("stream")["workspace"] == base, "partial import published")
        conn.send(body[-8:])
        response = conn.getresponse()
        result = json.loads(response.read())
        require(response.status == 200 and result["import"]["bytes"] == len(data), f"import failed: {result}")
    after = observe(service)
    require(not any(after["unreferenced"].values()), "staged import did not become reachable")
    head = result["workspace"]["digest"]
    require(service.api("stream", "/files", path="data", head=head) == data, "import bytes changed")
    return {"beforeFooter": during, "published": after, "fullFileVerified": True}


def interrupt(service, report):
    project = service.api("project")
    base = project["workspace"]
    report["oldestRecent"] = project["versions"]["recent"][-1]
    held = {}
    with ExitStack() as stack:
        proxy = relay(stack, service.port, service.env["REGIONAL_WORKER_TOKEN"], held, private_call="retry:1")
        env = dict(service.env, REGIONAL_RUNTIME_URL=f"http://127.0.0.1:{proxy}")
        send(service.port, service.token, agent("project"), "retry", batch("retry", command("4")))
        worker = stack.enter_context(child([service.worker], service.work, env=env, output=subprocess.DEVNULL))
        wait_for("staged workspace edit", lambda: "retry:1" in held, [("worker", worker)])
        path, body, _ = held["retry:1"]
        proposal = json.loads(body)["command"]
        require(proposal["attempt"] == 1 and proposal["base"] == base and proposal["digest"] != base["digest"]
                and proposal["result"]["exit_code"] == 0, "expected a staged private write")
        report["beforePublication"] = staged = observe(service)
        require(staged["activeAgents"] == 1 and staged["unreferenced"]["artifacts"] == 4,
                f"expected four unpublished artifacts: {staged}")
        require(service.api("project")["workspace"] == base, "held edit visible")
    require(worker.returncode == -signal.SIGKILL, "worker survived")
    return path, body, proposal


def retry(service, report, path, body, proposal):
    require(service.api("project")["workspace"] == proposal["base"], "crash published a private edit")
    with child([service.worker], service.work, env=service.env, output=subprocess.DEVNULL) as worker:
        deadline = time.monotonic() + 65
        while True:
            state = request(service.port, agent("project"), service.token)
            if state["runs"][-1]["status"] != "active":
                break
            require(time.monotonic() < deadline and worker.poll() is None, "retry stalled")
            time.sleep(0.5)
    call = state["calls"][-1]
    head = state["workspace"]
    require(call["run_id"] == "retry" and call["offline"]["attempt"] == 2
            and call["result"]["exit_code"] == 0 and call["result"]["text"] == "4"
            and head == {"generation": proposal["base"]["generation"] + 1, "digest": proposal["digest"]},
            "retry did not publish the staged root exactly once")
    service.check("project", head, "4")
    late = request(service.port, path, service.env["REGIONAL_WORKER_TOKEN"], body)
    require(late["fresh"] and late["receipt"]["reply"]["accepted"] is False
            and request(service.port, agent("project"), service.token) == state, "late result changed state")
    report.update(afterRetry=observe(service), attempt=2, head=head, lateResultRejected=True,
                  image=call["offline"]["image_digest"])
    require(report["oldestRecent"] not in service.api("project")["versions"]["recent"],
            "oldest root still in history")
    for name in ("peer", "fork"):
        service.check(name, service.api(name)["workspace"], VALUES[name])
    require(service.api("peer", "/uploads", id="upload")["offsets"] == [0], "pending part missing")


def check_eviction(service, report):
    # Publishing into a full history retires one old root and its unique counter.
    # Compare the exact physical rows removed from a second quiescent copy.
    target = service.work / "compacted"
    snapshot = export_pair(service.authority, service.artifacts, target)
    scope = "agent/fixture/project"
    with closing(sqlite3.connect(service.artifacts.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("ATTACH DATABASE ? AS copy", ((target / "artifacts.sqlite").as_uri() + "?mode=ro",))
        removed = set(db.execute("""SELECT scope,digest FROM main.workspace_artifacts
                                    EXCEPT SELECT scope,digest FROM copy.workspace_artifacts"""))
        old = report["oldestRecent"]
        root, = db.execute("SELECT body FROM main.workspace_artifacts WHERE scope=? AND digest=?",
                           (scope, old)).fetchone()
        counter = json.loads(root)["counter"]["id"]
        require(removed == {(scope, old), (scope, counter)}, f"unexpected removals: {removed}")
    copied = inventory(target / "authority.sqlite", target / "artifacts.sqlite")
    require(snapshot["removedArtifacts"] == report["afterRetry"]["unreferenced"]["artifacts"] == 2
            and copied["retained"] == report["afterRetry"]["retained"]
            and copied["uploads"] == report["afterRetry"]["uploads"]
            and not any(copied["unreferenced"].values()), "wrong retained data after retry")
    report["removedAfterRetry"] = {"root": old, "counter": counter}


def drill(args, work):
    args.backup = work / "backup"
    source = prepare(args, work)
    before = json.loads(subprocess.check_output(
        [sys.executable, "-B", ROOT / "ops/workspace_inventory.py",
         work / "authority.sqlite", work / "artifacts.sqlite"]))
    pair = work / "restored"
    restore_pair(args.backup, pair, source["manifestSha256"])
    service = Service(args, work, pair)
    after = observe(service)
    require(before["unreferenced"]["artifacts"] == source["backup"]["removedArtifacts"] > 0
            and not any(after["unreferenced"].values()) and before["retained"] == after["retained"]
            and before["uploads"] == after["uploads"] and after["uploads"]["pending"]["bytes"] == CHUNK,
            "inventory disagrees with compacted backup")
    report = dict(host=source["host"], binaries=source["binaries"], beforeCompaction=before,
                  removedArtifacts=source["backup"]["removedArtifacts"], restored=after)
    with ExitStack() as stack:
        service.start(stack)
        report["import"] = streaming(service)
        held = interrupt(service, report)
    report["afterCrash"] = observe(service)
    require(report["afterCrash"] == report["beforePublication"], "inventory changed across crash")
    target = work / "blocked"
    try:
        export_pair(service.authority, service.artifacts, target)
    except ValueError as err:
        require("active run" in str(err) and not target.exists(), "unexpected snapshot error")
        report["activeBackupRejected"] = True
    else:
        raise RuntimeError("active backup was published")
    with ExitStack() as stack:
        service.start(stack)
        retry(service, report, *held)
    check_eviction(service, report)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--embedded-v8", type=Path,
                        default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-gc-") as tmp:
        print(json.dumps(drill(parser.parse_args(), Path(tmp).resolve()), indent=2))
