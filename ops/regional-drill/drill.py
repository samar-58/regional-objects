"""Local process-loss drill. Run with run.sh."""

from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path
from http.client import HTTPConnection
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

import boto3
from botocore.exceptions import EndpointConnectionError

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "ops/demo"))
from smoke import child, loopback_port, request, require, send, wait_for

APP = "/v1/approval/probe"
AGENT = "/v1/agent/probe"


def drill(tmp, stack, binaries):
    start = time.monotonic()
    endpoint = f"http://127.0.0.1:{loopback_port()}"
    host, port = endpoint.removeprefix("http://").split(":")
    log = stack.enter_context((tmp / "moto.log").open("w"))
    moto = stack.enter_context(
        child(
            [Path(sys.executable).with_name("moto_server"), "-H", host, "-p", port],
            tmp,
            env={"PATH": os.defpath, "HOME": str(tmp)},
            output=log,
        )
    )
    bucket = "drill-" + secrets.token_hex(6)
    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        aws_access_key_id="local",
        aws_secret_access_key="local",
    )

    def create():
        try:
            s3.create_bucket(Bucket=bucket)
            return True
        except EndpointConnectionError:
            return False

    wait_for("Moto", create, [("moto", moto)])
    tenant, other = secrets.token_hex(24), secrets.token_hex(24)
    pause = tmp / "paused"
    pause.touch()
    env = dict(
        HOME=str(tmp),
        AWS_REGION="us-east-1",
        AWS_ENDPOINT=endpoint,
        AWS_ACCESS_KEY_ID="local",
        AWS_SECRET_ACCESS_KEY="local",
        AWS_ALLOW_HTTP="true",
        AWS_EC2_METADATA_DISABLED="true",
        REGIONAL_BACKEND="s3",
        REGIONAL_S3_BUCKET=bucket,
        REGIONAL_S3_PREFIX="region",
        REGIONAL_MODEL="scripted",
        REGIONAL_WORKERS="1",
        REGIONAL_PAUSE_FILE=str(pause),
        REGIONAL_CREDENTIALS=json.dumps(
            [{"tenant": "first", "token": tenant}, {"tenant": "other", "token": other}]
        ),
    )
    caches = []

    def launch(role, instance):
        cache = tmp / instance
        cache.mkdir()
        caches.append(cache)
        bind = loopback_port()
        proc = stack.enter_context(
            child(
                [binaries / ("regional-" + role)],
                tmp,
                env={
                    **env,
                    "REGIONAL_CACHE_DIR": str(cache),
                    "REGIONAL_BIND": f"127.0.0.1:{bind}",
                },
            )
        )
        if role == "server":

            def ready():
                connection = HTTPConnection("127.0.0.1", bind, timeout=2)
                try:
                    connection.request("GET", "/ready")
                    status = connection.getresponse().status
                    require(status in (200, 503), f"unexpected readiness HTTP {status}")
                    return status == 200
                finally:
                    connection.close()

            wait_for("server readiness", ready, [(instance, proc)])
        return proc, bind

    def kill(proc):
        proc.kill()
        require(proc.wait(timeout=5) == -9, "expected SIGKILL")

    owner, owner_port = launch("server", "owner")
    peer, peer_port = launch("server", "peer")
    worker, _ = launch("worker", "paused-worker")

    # Confirm all three processes completed independent CAS probes before fault injection.
    def probes():
        return (tmp / "moto.log").read_text().count(
            "DELETE /" + bucket + "/region/cas-probes-v1/"
        ) >= 3

    wait_for(
        "startup CAS probes",
        probes,
        [("owner", owner), ("peer", peer), ("worker", worker)],
    )
    expiry = int(time.time()) + 9
    cmd = {
        "type": "Request",
        "request_id": "probe",
        "expires_at": expiry,
        "payload": {"text": "test"},
    }
    ack = send(owner_port, tenant, APP, "submit", cmd)
    ack_time = time.monotonic()
    kill(owner)
    kill_ms = round(1000 * (time.monotonic() - ack_time), 1)
    require(ack["status"] == "applied", "submission failed")
    require(
        request(peer_port, APP + "/receipts/submit", tenant) == ack,
        "lost acknowledged receipt",
    )
    recovery_ms = round(1000 * (time.monotonic() - ack_time), 1)
    require(
        send(peer_port, tenant, APP, "submit", cmd) == ack, "peer retry changed receipt"
    )
    require(request(peer_port, APP, tenant)["status"] == "pending", "expected pending")
    request(peer_port, APP + "/receipts/submit", other, expected=404)
    agent_ack = send(
        peer_port,
        tenant,
        AGENT,
        "start",
        {"op": "start", "run_id": "probe", "prompt": "hello"},
    )
    require(agent_ack["status"] == "applied", "agent admission failed")
    kill(worker)
    kill(peer)
    for cache in caches:
        shutil.rmtree(cache)
    require(time.time() < expiry, "approval expired before outage")
    time.sleep(max(0, expiry + 1 - time.time()))
    cold_server, cold_port = launch("server", "cold-server")
    # Leave the cold scheduler alone for multiple ticks before observing the object.
    time.sleep(3)
    require(
        request(cold_port, APP, tenant)["status"] == "expired",
        "cold alarm not delivered",
    )
    require(
        send(cold_port, tenant, APP, "submit", cmd) == ack, "cold retry changed receipt"
    )
    pause.unlink()
    new_worker, _ = launch("worker", "cold-worker")

    def completed():
        state = request(cold_port, AGENT, tenant)
        return state if state["runs"][0]["status"] == "completed" else None

    state = wait_for(
        "cold worker discovery",
        completed,
        [("worker", new_worker), ("server", cold_server)],
    )
    require(
        len(state["calls"]) == 1
        and state["calls"][0]["status"] == "completed"
        and state["calls"][0]["kind"] == "model",
        "unexpected scripted calls",
    )
    require(
        state["runs"][0]["transcript"][-1]["text"] == "Scripted reply",
        "wrong model output",
    )
    for path, event, receipt in ((APP, "submit", ack), (AGENT, "start", agent_ack)):
        require(
            request(cold_port, path + "/receipts/" + event, tenant) == receipt,
            "cold receipt changed",
        )
        request(cold_port, path, other, expected=404)
        request(cold_port, path + "/receipts/" + event, other, expected=404)
        request(cold_port, path + "/events", other, expected=404)
        request(cold_port, path, expected=401)
    rows = request(cold_port, APP + "/events", tenant)["events"]
    require(
        rows == [{"revision": 1, "event_id": "submit"}, {"revision": 2}],
        f"unexpected history {rows}",
    )
    require(new_worker.poll() is None, "worker died")
    print(
        json.dumps(
            {
                "moto": version("moto"),
                "backend": "s3",
                "endpoint": endpoint,
                "bucket": bucket,
                "prefix": "region",
                "server_instances": 3,
                "worker_instances": 2,
                "caches_destroyed": 3,
                "approval_history": rows,
                "agent_model_calls": 1,
                "ack_to_owner_reaped_ms": kill_ms,
                "ack_to_receipt_read_ms": recovery_ms,
                "elapsed_seconds": round(time.monotonic() - start, 2),
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        drill(Path(directory), stack, Path(sys.argv[1]).resolve())
