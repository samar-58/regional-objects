#!/usr/bin/env python3
"""Interrupt a loopback Git import, retry, and recover a verified backup."""
import hashlib
from http.client import HTTPConnection
import io
import sys
from contextlib import closing
import json
from pathlib import Path
import secrets
import sqlite3
import subprocess
import tarfile
import tempfile
import time

from smoke import AGENT, ROOT, child, loopback_port, request, require, wait_for

BIN = ROOT / "target/release"
SHA = "a" * 40
WS = AGENT + "/workspace"
CHUNK = 256 * 1024


def fixture(path):
    # Make every piece distinct so this also exercises a GiB of physical storage.
    with tarfile.open(path, "w:gz", format=tarfile.PAX_FORMAT, compresslevel=1,
                      pax_headers={"comment": SHA}) as archive:
        for i in range(128):
            data = b"".join(f"{i:03d}-{part:02d}".encode().ljust(CHUNK, b"x") for part in range(32))
            entry = tarfile.TarInfo(f"repo/data/{i}")
            entry.size = len(data)
            archive.addfile(entry, io.BytesIO(data))


def exercise(work):
    artifacts = work / "artifacts.sqlite"
    config = work / "config.json"
    guest = ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest"
    config.write_text(json.dumps({"tenants": ["fixture"], "workspace_db": str(artifacts),
                                  "embedded_v8": str(guest)}))
    authority = str(work / "owner.sqlite")
    subprocess.check_output([BIN / "regional-worker", "import-workspace", "agent/fixture/demo"],
                            env=dict(REGIONAL_DB=authority, REGIONAL_MODEL="external",
                                     REGIONAL_GUEST_CONFIG=str(config)), cwd=work)
    archive = work / "data.tar.gz"
    fixture(archive)
    token = secrets.token_hex(32)
    headers = {"Authorization": "Bearer " + token}
    for phase in ["interrupt", "retry", "recover"]:
        if phase == "recover":
            # Leave a real staged, unpublished file behind. Verify compaction
            # releases it in the copy and preserves the original database.
            orphan = hashlib.sha256(b"regional-file-v1\0orphan").hexdigest()
            with closing(sqlite3.connect(artifacts)) as db:
                db.execute("INSERT INTO workspace_artifacts VALUES (?,?,?)",
                           ("agent/fixture/demo", orphan, b"orphan"))
                db.commit()
            backup = work / "compact"
            manifest = json.loads(subprocess.check_output(
                [sys.executable, ROOT / "ops/workspace_snapshot.py", authority, artifacts, backup]))
            require(manifest["removedArtifacts"] == 1, "expected one unpublished file")
            with closing(sqlite3.connect(artifacts)) as db:
                require(db.execute("SELECT 1 FROM workspace_artifacts WHERE digest=?", (orphan,)).fetchone(),
                        "source was changed")
            pin = hashlib.sha256((backup / "manifest.json").read_bytes()).hexdigest()
            destination = work / "restored"
            restored = json.loads(subprocess.check_output(
                [sys.executable, ROOT / "ops/workspace_restore.py", backup, destination, "--manifest-sha256", pin]))
            require(restored["manifestSha256"] == pin and restored["sha256"] == manifest["sha256"],
                    "recovered a different backup")
            authority = str(destination / "authority.sqlite")
            artifacts = destination / "artifacts.sqlite"
        port = loopback_port()
        env = dict(REGIONAL_DB=authority, REGIONAL_BIND=f"127.0.0.1:{port}",
                   REGIONAL_WORKSPACE_DB=str(artifacts),
                   REGIONAL_CREDENTIALS=json.dumps([dict(token=token, tenant="fixture", external_tools=True)]))
        with child([BIN / "regional-server"], work, env=env) as owner:
            state = wait_for("owner", lambda: request(port, WS, token), [("owner", owner)])
            head = state["workspace"]
            if phase == "interrupt":
                base = head
            conn = HTTPConnection("127.0.0.1", port, timeout=185)
            try:
                if phase == "recover":
                    require(head == published, "wrong recovered head")
                    conn.request("GET", WS + "/files?path=data/127&head=" + head["digest"],
                                 headers=dict(headers, Range=f"bytes={31 * CHUNK}-{31 * CHUNK + 5}"))
                    response = conn.getresponse()
                    require(response.status == 206 and response.read() == b"127-31", "wrong range")
                    return {"importedBytes": report["bytes"], "compressedBytes": archive.stat().st_size,
                            "importSeconds": round(elapsed, 2), "generation": head["generation"],
                            "recovered": True}
                require(head == base, "partial import became visible")
                url = (WS + "/imports?id=import&repository=demo/repo&branch=main&commit=" + SHA +
                       "&base=" + base["digest"] + "&generation=" + str(base["generation"]))
                start = time.monotonic()
                with archive.open("rb") as body:
                    if phase == "interrupt":
                        conn.request("POST", url, body.read(256 * 1024),
                                     dict(headers, **{"Content-Length": str(archive.stat().st_size)}))
                        # Kill after a staging commit while the request still lacks its footer.
                        with closing(sqlite3.connect(artifacts)) as db:
                            while db.execute("SELECT max(bytes) FROM workspace_usage").fetchone()[0] < CHUNK:
                                require(time.monotonic() - start < 10, "staging did not start")
                                time.sleep(.05)
                        owner.kill()
                        owner.wait()
                        continue
                    conn.request("POST", url, body, headers, encode_chunked=True)
                    response = conn.getresponse()
                    result = json.loads(response.read())
                    require(response.status == 200, str(result))
                    elapsed = time.monotonic() - start
                    published = result["workspace"]
                    report = result["import"]
                    require(report["bytes"] == 1 << 30 and published["generation"] == 1,
                            "wrong size or generation")
            finally:
                conn.close()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as folder:
        print(json.dumps(exercise(Path(folder)), indent=2))
