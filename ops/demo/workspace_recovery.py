#!/usr/bin/env python3
"""Move a synthetic workspace backup between two offline worker installations."""

import argparse
from contextlib import closing, ExitStack
import hashlib
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import platform
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode

from smoke import ROOT, child, loopback_port, request, require, send, wait_for

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from workspace_restore import restore_pair
from workspace_snapshot import export_pair

CHUNK = 256 * 1024
OFFSET = 16 * CHUNK + 4096
FILE = "vendor/large.bin"
VALUES = {"project": "2", "peer": "Q", "fork": "1"}
UPLOAD = b"u" * CHUNK + b"tail"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def identity(value):
    return sha(json.dumps(value, sort_keys=True, separators=(",", ":")).encode())


def fixture(value):
    data = bytearray(b"".join(bytes([65 + n]) * CHUNK for n in range(32)))
    data[OFFSET] = ord(value)
    return data


def agent(name):
    return "/v1/agent/" + name


def at(head):
    return {"base": head["digest"], "generation": head["generation"]}


def command(value=None):
    read = f"dd if={FILE} bs=1 skip={OFFSET} count=1 2>/dev/null"
    if value is None:
        return read
    return f"printf {value} | dd of={FILE} bs=1 seek={OFFSET} conv=notrunc 2>/dev/null && {read}"


def batch(label, cmd):
    return {"op": "run_tools", "run_id": label, "tools": [{"op": "exec", "command": cmd}]}


class Service:
    def __init__(self, args, work, pair):
        self.work = work
        self.artifacts = pair / "artifacts.sqlite"
        self.authority = pair / "authority.sqlite"
        self.server = args.bin_dir.resolve() / "regional-server"
        self.worker = args.bin_dir.resolve() / "regional-worker"
        self.guest = args.embedded_v8.resolve(strict=True)
        self.report = {
            "host": {"system": platform.system(), "kernel": platform.release(),
                     "machine": platform.machine(), "python": platform.python_version(),
                     "sqlite": sqlite3.sqlite_version},
            "binaries": {binary.name: file_sha(binary) for binary in (self.server, self.worker, self.guest)},
            "calls": [],
        }

    def start(self, stack):
        self.port = loopback_port()
        self.token = secrets.token_hex(32)
        private = secrets.token_hex(32)
        url = f"127.0.0.1:{self.port}"
        settings = {"REGIONAL_BIND": url, "REGIONAL_DB": str(self.authority),
                    "REGIONAL_WORKSPACE_DB": str(self.artifacts), "REGIONAL_WORKER_TOKEN": private,
                    "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": self.token,
                                                        "external_tools": True}])}
        owner = stack.enter_context(child([self.server], self.work, env=settings))
        wait_for("owner", lambda: request(self.port, "/internal/v1/limits", private), [("owner", owner)])
        config = self.work / "guest.json"
        config.write_text(json.dumps({"embedded_v8": str(self.guest), "workspace_db": str(self.artifacts),
                                      "tenants": ["fixture"], "wasm_baseline_only": True}))
        self.env = {"REGIONAL_RUNTIME_URL": "http://" + url, "REGIONAL_WORKER_TOKEN": private,
                    "REGIONAL_GUEST_CONFIG": str(config), "REGIONAL_MODEL": "external",
                    "REGIONAL_WORKERS": "1", "REGIONAL_WORKSPACE_METRICS": "1"}

    def cli(self, *args):
        return json.loads(subprocess.check_output([self.worker, *args], env=self.env, cwd=self.work, timeout=45))

    def api(self, project, suffix="", method="GET", body=None, expected=200, **params):
        url = agent(project) + "/workspace" + suffix + "?" + urlencode(params)
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=10)) as conn:
            conn.request(method, url, body, {"Authorization": "Bearer " + self.token})
            res = conn.getresponse()
            data = res.read()
            require(res.status == expected, f"{method} {url}: HTTP {res.status} {data[:160]!r}")
            if expected != 200:
                return
            if suffix == "/files" and method == "GET":
                require(res.getheader("x-workspace-root") == params["head"], "wrong file head")
                return data
            return json.loads(data)

    def check(self, name, head, value):
        data = self.api(name, "/files", path=FILE, head=head["digest"])
        require(data == fixture(value), f"wrong recovered bytes for {name}")
        return sha(data)

    def states(self):
        return {name: identity(request(self.port, agent(name), self.token)) for name in VALUES}

    def run(self, name, label, value, *, edit=False):
        # A new worker for every command leaves no resident inode or shared
        # artifact cache from the last command, even within one host.
        before = self.api(name)["workspace"]
        cmd = command(value if edit else None)
        started = time.monotonic()
        receipt = send(self.port, self.token, agent(name), label, batch(label, cmd))
        log = self.work / (label + ".log")
        with log.open("wb") as stream, child([self.worker], self.work, env=self.env, output=stream) as worker:
            def complete():
                state = request(self.port, agent(name), self.token)
                return state if state["runs"][-1]["status"] != "active" else None

            state = wait_for(label, complete, [("worker", worker)])
        elapsed = round((time.monotonic() - started) * 1000)
        call = state["calls"][-1]
        require(call["run_id"] == label and call["status"] == "completed" and call["offline"]["attempt"] == 1
                and call["offline"]["base"] == before and call["result"]["exit_code"] == 0
                and call["result"]["text"] == value, f"{label} failed: {call}")
        head = state["workspace"]
        require(head["generation"] == before["generation"] + 1
                and (head["digest"] != before["digest"]) == edit, "wrong publication")
        metrics = [json.loads(line.removeprefix("workspace staging ")) for line in log.read_text().splitlines()
                   if line.startswith("workspace staging ")]
        require(len(metrics) == 1, f"expected one staging record for {label}")
        stats = metrics[0]
        require(stats["cache_hits"] == 0 and stats["blobs_read"] == 1 and stats["bytes_read"] == CHUNK
                and CHUNK < stats["bytes_fetched"] < CHUNK + 4096 and stats["bytes_rechecked"] == 0,
                f"unexpected cold read: {stats}")
        if edit:
            require(stats["new_objects"] == 4 and CHUNK < stats["bytes_staged"] < CHUNK + 4096
                    and stats["bytes_stored"] == stats["bytes_staged"], f"layer copied: {stats}")
        else:
            require(stats["bytes_staged"] == 0, "read unexpectedly staged data")
        self.report["calls"].append({"name": name, "run": label, "root": head, "attempt": 1,
                                     "wallMs": elapsed, "staging": stats, "image": call["offline"]["image_digest"],
                                     "receiptSha256": identity(receipt), "fileSha256": self.check(name, head, value)})
        return head


def prepare(args, work):
    service = Service(args, work, work)
    report = service.report
    service.artifacts.touch()
    with ExitStack() as stack:
        service.start(stack)
        layer = work / "layer"
        layer.mkdir()
        (layer / "large.bin").write_bytes(fixture("Q"))
        shared = service.cli("import-layer", "fixture", layer)
        report.update(layer=shared["digest"], fileBytes=32 * CHUNK, offset=OFFSET)
        heads = {}
        for name in ("project", "peer"):
            project = work / name
            project.mkdir()
            (project / "label").write_text(name)
            imported = service.cli("import-workspace", "agent/fixture/" + name, project,
                                   "--layer", "vendor", shared["digest"])
            require(imported["artifacts"]["new_objects"] == 2, "copied shared layer on import")
            heads[name] = imported["workspace"]
        empty = service.cli("import-workspace", "agent/fixture/fork")["workspace"]
        initial = heads["project"]
        saved = service.api("project", "/checkpoints", "POST", id="save", name="initial", **at(initial))
        require(saved["workspace"] == initial, "checkpoint changed generation")
        first = service.run("project", "first", "1", edit=True)
        fork = service.api("fork", "/fork", "POST", id="branch", source="project",
                           head=first["digest"], **at(empty))["workspace"]
        require(fork["digest"] == first["digest"], "fork changed bytes")
        heads["fork"] = fork
        current = service.run("project", "second", "2", edit=True)
        # Evict both previous roots from the project's 64-entry history.
        # Only the named checkpoint and the fork can keep them reachable.
        for n in range(67):
            time.sleep(0.05)  # Default tenant budget is 20 requests per second.
            current = service.api("project", "/files", "PUT", str(n).encode(), id=f"tick-{n}",
                                  path="counter", **at(current))["workspace"]
        heads["project"] = current
        history = service.api("project")["versions"]
        require(len(history["recent"]) == 64 and initial["digest"] not in history["recent"]
                and first["digest"] not in history["recent"], "history still pins test roots")
        service.api("project", "/files", path=FILE, head=first["digest"], expected=409)
        report["files"] = {name: service.check(name, heads[name], value) for name, value in VALUES.items()}
        report["checkpointFileSha256"] = service.check("project", initial, "Q")

        # Leave a real upload unfinished. Resume against this exact peer
        # generation before the replacement worker runs a read-only command.
        service.api("peer", "/uploads", "POST", id="upload", path="pending", size=len(UPLOAD),
                    sha256=sha(UPLOAD), **at(heads["peer"]))
        service.api("peer", "/uploads", "PATCH", UPLOAD[:CHUNK], id="upload", offset=0)
        report.update(heads=heads, checkpoint=initial, states=service.states(),
                      forkReceipt=identity(service.api("fork", "/receipts", id="branch")))

    report["backup"] = export_pair(service.authority, service.artifacts, args.backup)
    require(report["backup"]["agents"] == 3 and report["backup"]["removedArtifacts"] > 0,
            "expected three agents and expired history")
    report["manifestSha256"] = file_sha(args.backup / "manifest.json")
    with closing(sqlite3.connect((args.backup / "artifacts.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        parts = dict(db.execute("SELECT scope,count(*) FROM workspace_artifacts WHERE length(body)=? GROUP BY scope",
                                (CHUNK,)))
        require(parts == {"layer/fixture": 32, "agent/fixture/project": 2}, f"wrong physical chunks: {parts}")
        report["storedChunks"] = parts
    return report


def verify(args, work):
    source = json.loads(args.source_report.read_text())
    pair = work / "restored"
    restored = restore_pair(args.backup, pair, source["manifestSha256"])
    require(restored["sha256"] == source["backup"]["sha256"], "wrong source pair")
    service = Service(args, work, pair)
    report = service.report
    report["restore"] = restored
    heads = source["heads"]
    initial = source["checkpoint"]
    with ExitStack() as stack:
        service.start(stack)
        require(service.states() == source["states"], "agent state changed during transfer")
        for name in VALUES:
            require(service.api(name)["workspace"] == heads[name], f"wrong {name} head")
        report["files"] = {name: service.check(name, heads[name], value) for name, value in VALUES.items()}
        require(report["files"] == source["files"], "file hashes changed in transit")
        require(identity(service.api("fork", "/receipts", id="branch")) == source["forkReceipt"],
                "fork receipt changed")
        replay = send(service.port, service.token, agent("project"), "first", batch("first", command("1")))
        require(identity(replay) == source["calls"][0]["receiptSha256"]
                and service.states() == source["states"], "admission replay changed state")
        report["originalStatesAndReceiptsMatched"] = True
        report["checkpointFileSha256"] = service.check("project", initial, "Q")
        require(report["checkpointFileSha256"] == source["checkpointFileSha256"], "wrong checkpoint bytes")
        # The project's old digest is now accessible only through the fork.
        service.api("project", "/files", path=FILE, head=heads["fork"]["digest"], expected=409)

        offsets = service.api("peer", "/uploads", id="upload")["offsets"]
        require(offsets == [0], "staged upload lost")
        service.api("peer", "/uploads", "PATCH", UPLOAD[CHUNK:], id="upload", offset=CHUNK)
        uploaded = service.api("peer", "/uploads/commit", "POST", id="upload")["workspace"]
        require(uploaded["generation"] == heads["peer"]["generation"] + 1
                and service.api("peer", "/files", path="pending", head=uploaded["digest"]) == UPLOAD,
                "could not resume matching upload")
        report["resumedUpload"] = {"offsets": offsets, "sha256": sha(UPLOAD), "root": uploaded}

        project = service.run("project", "edited", "2")
        peer = service.run("peer", "untouched", "Q")
        fork = service.run("fork", "forked", "1")
        require(project["digest"] == heads["project"]["digest"] and fork["digest"] == heads["fork"]["digest"]
                and peer["digest"] == uploaded["digest"], "recovered content changed")
        fork_edit = service.run("fork", "independent", "3", edit=True)
        service.check("project", project, "2")
        service.check("peer", peer, "Q")

        service.api("project", "/restore", "POST", id="stale", name="initial",
                    expected=409, **at(heads["project"]))
        require(service.api("project")["workspace"] == project, "accepted stale restore")
        checkpoint = service.api("project", "/restore", "POST", id="restore", name="initial",
                                 **at(project))["workspace"]
        require(checkpoint == {"digest": initial["digest"], "generation": project["generation"] + 1},
                "wrong restored checkpoint")
        current = service.run("project", "checkpoint", "Q")
        service.check("fork", fork_edit, "3")
        service.check("peer", peer, "Q")
        report.update(staleRestoreRejected=True, checkpoint=checkpoint,
                      heads={"project": current, "peer": peer, "fork": fork_edit})

    # Reopen the restored databases again with new credentials and empty caches.
    with ExitStack() as stack:
        service.start(stack)
        for name, value in {"project": "Q", "peer": "Q", "fork": "3"}.items():
            head = service.api(name)["workspace"]
            require(head == report["heads"][name], f"lost {name} after restart")
            service.check(name, head, value)
        require(service.api("peer", "/files", path="pending", head=peer["digest"]) == UPLOAD,
                "resumed upload missing after restart")
        report["restartVerified"] = True
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["prepare", "verify"])
    parser.add_argument("backup", type=Path)
    parser.add_argument("--source-report", type=Path, help="trusted JSON from prepare, required for verify")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--embedded-v8", type=Path,
                        default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if (args.phase == "verify") != bool(args.source_report):
        parser.error("supply --source-report only for verify")
    args.backup = args.backup.absolute()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-recovery-") as tmp:
        run = prepare if args.phase == "prepare" else verify
        print(json.dumps(run(args, Path(tmp).resolve()), indent=2))
