#!/usr/bin/env python3
"""Cold replacement with separate S3 authority and artifact prefixes on loopback Moto."""
from contextlib import ExitStack
import hashlib
from http.client import HTTPConnection
import json
import logging
import os
from pathlib import Path
import secrets
import subprocess
import tempfile
from urllib.parse import urlencode

import boto3
from moto.server import ThreadedMotoServer
from smoke import AGENT, ROOT, child, loopback_port, request, require, send, wait_for

BIN = ROOT / "target/release"
GUEST = ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest"
BUCKET = "workspace-fixture"
PREFIX = "artifacts/workspace-v1/"
WS = AGENT + "/workspace"


def exercise(tmp, stack):
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    moto = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    moto.start()
    stack.callback(moto.stop)
    host, port = moto.get_host_and_port()
    url = f"http://{host}:{port}"
    s3 = boto3.client("s3", endpoint_url=url, region_name="us-east-1",
                      aws_access_key_id="fixture", aws_secret_access_key="fixture")
    s3.create_bucket(Bucket=BUCKET)
    settings = dict(AWS_ENDPOINT=url, AWS_ALLOW_HTTP="true", AWS_REGION="us-east-1",
                    AWS_ACCESS_KEY_ID="fixture", AWS_SECRET_ACCESS_KEY="fixture",
                    AWS_EC2_METADATA_DISABLED="true", REGIONAL_WORKSPACE_BACKEND="s3",
                    REGIONAL_WORKSPACE_S3_BUCKET=BUCKET, REGIONAL_WORKSPACE_S3_PREFIX="artifacts")
    token, private = secrets.token_hex(32), secrets.token_hex(32)
    payload = secrets.token_bytes(262144) + b"tail"
    report = {}

    def api(method, suffix="", body=b"", expected=200, headers=None, agent=WS, **params):
        conn = HTTPConnection("127.0.0.1", port, timeout=30)
        try:
            path = agent + suffix + "?" + urlencode(params)
            conn.request(method, path, body, {"Authorization": "Bearer " + token, **(headers or {})})
            res = conn.getresponse()
            data = res.read()
            require(res.status == expected, f"{method} {path}: {res.status} {data[:200]!r}")
            return data if suffix == "/files" and method == "GET" else json.loads(data)
        finally:
            conn.close()

    def at(root):
        return dict(base=root["digest"], generation=root["generation"])

    for phase in ["first", "second", "third", "corrupt"]:
        # Each process gets a fresh private directory. Nothing else survives replacement.
        with ExitStack() as processes:
            port = loopback_port()
            owner_dir, worker_dir = tmp / (phase+"-owner"), tmp / (phase+"-worker")
            owner_dir.mkdir()
            worker_dir.mkdir()
            owner_env = dict(settings, REGIONAL_BACKEND="s3", REGIONAL_S3_BUCKET=BUCKET,
                             REGIONAL_S3_PREFIX="authority", REGIONAL_BIND=f"127.0.0.1:{port}",
                             REGIONAL_WORKER_TOKEN=private,
                             REGIONAL_CREDENTIALS=json.dumps([dict(tenant="fixture", token=token, external_tools=True)]))
            owner = processes.enter_context(child([BIN / "regional-server"], owner_dir, env=owner_env))
            wait_for("owner", lambda: request(port, "/internal/v1/limits", private), [("owner", owner)])
            cfg = worker_dir / "guest.json"
            cfg.write_text(json.dumps(dict(embedded_v8=str(GUEST), tenants=["fixture"])))
            env = dict(settings, REGIONAL_RUNTIME_URL=f"http://127.0.0.1:{port}",
                       REGIONAL_WORKER_TOKEN=private, REGIONAL_GUEST_CONFIG=str(cfg),
                       REGIONAL_MODEL="external", REGIONAL_WORKERS="1")

            def cli(*args):
                return json.loads(subprocess.check_output([BIN / "regional-worker", *args],
                                                          cwd=worker_dir, env=env, timeout=45))

            if phase == "first":
                src = worker_dir / "src"
                src.mkdir()
                (src / "message").write_text("from-layer")
                # A separate tree starts on the old local storage backend.
                local_db = worker_dir / "legacy.sqlite"
                local_cfg = worker_dir / "legacy.json"
                local_cfg.write_text(json.dumps(dict(embedded_v8=str(GUEST), tenants=["fixture"],
                                                     workspace_db=str(local_db))))
                local_env = {k: v for k, v in env.items() if k not in settings}
                local_env["REGIONAL_GUEST_CONFIG"] = str(local_cfg)
                legacy = json.loads(subprocess.check_output(
                    [BIN / "regional-worker", "import-workspace", "agent/fixture/legacy", src],
                    cwd=worker_dir, env=local_env, timeout=45))["workspace"]
                migration = cli("migrate-workspace-artifacts", "fixture", local_db)
                require(migration["artifacts"]["new_objects"] == 2, "missing migrated data")
                require(cli("migrate-workspace-artifacts", "fixture", local_db)["artifacts"]["new_objects"] == 0,
                        "migration replay rewrote data")
                local_db.unlink()
                layer = cli("import-layer", "fixture", src)
                (src / "message").write_text("from-tree")
                first = cli("import-workspace", "agent/fixture/demo", src, "--layer", "vendor",
                            layer["digest"])["workspace"]
                peer = cli("import-workspace", "agent/fixture/peer")["workspace"]
                api("POST", "/uploads", id="u", path="big", size=len(payload),
                    sha256=hashlib.sha256(payload).hexdigest(), **at(first))
                api("PATCH", "/uploads", payload[:262144], id="u")
                require(api("GET")["workspace"] == first, "uncommitted data visible")
                continue
            if phase == "second":
                migrated = "/v1/agent/legacy/workspace"
                require(api("GET", agent=migrated)["workspace"] == legacy, "migration changed root")
                require(api("GET", "/files", agent=migrated, path="message") == b"from-layer",
                        "cold migration lost contents")
                # Real commit-pinned source archive replaces only the migrated tree.
                sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
                body = subprocess.check_output(["git", "archive", "--prefix=src/", "--format=tar.gz", sha],
                                               cwd=ROOT)
                imported = api("POST", "/imports", body, agent=migrated, repository="fixture/source",
                               branch="main", commit=sha, id="import", **at(legacy))
                report["archiveFiles"] = imported["import"]["files"]
                require(api("GET", "/uploads", id="u")["offsets"] == [0], "upload not recovered")
                api("PATCH", "/uploads", payload[262144:], id="u", offset=262144)
                uploaded = api("POST", "/uploads/commit", id="u")["workspace"]
                require(api("GET", "/files", path="big", head=uploaded["digest"], expected=206,
                            headers={"Range": "bytes=262143-"}) == payload[262143:], "bad range")
                command = "cat message vendor/message > combined && wc -c < big"
            elif phase == "third":
                cargo = subprocess.check_output(["git", "show", sha+":Cargo.toml"], cwd=ROOT)
                require(api("GET", "/files", agent=migrated, path="Cargo.toml",
                            head=imported["workspace"]["digest"]) == cargo, "cold archive mismatch")
                require(api("GET")["workspace"] == previous, "lost committed tree")
                api("POST", "/fork", id="fork", source="demo", head=previous["digest"],
                    agent="/v1/agent/peer/workspace", **at(peer))
                command = "cat combined && echo updated > combined"
            else:
                require(api("GET", "/files", path="combined", agent="/v1/agent/peer/workspace")
                        == b"from-treefrom-layer", "fork followed source write")
                require(api("GET", "/files", path="combined") == b"updated\n", "lost edit")
                # Tamper only with the file byte range, preserving its directory.
                packs = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX+"packs/fixture/")["Contents"]
                for item in packs:
                    key = item["Key"]
                    data = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
                    if b"updated\n" in data:
                        s3.put_object(Bucket=BUCKET, Key=key, Body=data.replace(b"updated\n", b"damaged\n"))
                        break
                else:
                    raise RuntimeError("missing edit pack")
                command = "echo unsafe > private; cat combined; true"
            send(port, token, AGENT, phase, dict(op="run_tools", run_id=phase, tools=[dict(op="exec", command=command)]))
            worker = processes.enter_context(child([BIN / "regional-worker"], worker_dir, env=env))

            def complete():
                state = request(port, AGENT, token)
                return state if state["runs"][-1]["status"] == "completed" else None

            state = wait_for("guest command", complete, [("owner", owner), ("worker", worker)])
            result = state["calls"][-1]["result"]
            if phase == "corrupt":
                require(result["exit_code"] == 125 and state["workspace"]["digest"] == previous["digest"],
                        f"corrupt data was published: {result}")
                api("GET", "/files", path="private", expected=404)
            else:
                text = str(len(payload)) if phase == "second" else "from-treefrom-layer"
                require(result["ok"] and result["text"].strip() == text, f"bad guest output: {result}")
            previous = state["workspace"]
            report[phase] = dict(generation=previous["generation"], exit=result["exit_code"])
    return report


if __name__ == "__main__":
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="workspace-s3-") as folder, ExitStack() as stack:
        print(json.dumps(exercise(Path(folder), stack), indent=2))
