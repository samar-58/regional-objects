"""Crash the worker after the external provider accepts an approved action."""
from contextlib import ExitStack
from http.client import HTTPConnection
from http.server import HTTPServer
import importlib.util
import json
from pathlib import Path
import secrets
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic
from urllib.parse import urlencode

import boto3
from moto.server import ThreadedMotoServer

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "ops/demo"))
import smoke

spec = importlib.util.spec_from_file_location("sandbox_fixture", ROOT / "ops/sandbox-drill/drill.py")
sandbox = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sandbox)


class Provider(sandbox.Fixture):
    def handle_request(self):
        f = self.server
        if self.path == "/model":
            smoke.require(self.command == "POST", "model method")
            smoke.require(self.headers.get("Authorization") == "Bearer " + f.model_token, "model credential")
            json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            replies = [
                [{"op": "write_file", "path": "demo.txt", "content": "hello"},
                 {"op": "request_approval", "prompt": "Approve external job?"}],
                [{"op": "exec", "command": "echo hello"}],
                [],
            ]
            tools = replies[f.model_calls]
            f.model_calls += 1
            content = json.dumps({"text": "fixture reply", "tools": tools})
            return self.respond(200, {"choices": [{"message": {"content": content}}]})
        super().handle_request()
        if self.command == "POST" and self.path.endswith("/exec"):
            # The parent fixture has counted the action and returned no HTTP response.
            f.accepted.set()
            smoke.require(f.release.wait(30), "worker kill barrier timed out")


def elapsed_ms(start):
    return round(1000 * (monotonic() - start), 1)


def discover(port, ops, foreign):
    route = "/operator/v1/interrupted-calls"
    other = smoke.request(port, route, foreign)
    smoke.require(other["tenant"] == "other" and not other["items"], "foreign tenant saw an interrupted call")
    items = []
    after = ""
    pages = 0
    while True:
        page = smoke.request(port, route + "?" + urlencode({"limit": 1, "after": after}), ops)
        smoke.require(page["tenant"] == "demo" and page["discovery_mode"] == "fixed_grants", "wrong scope")
        pages += 1
        items.extend(page["items"])
        if not page["has_more"]:
            break
        smoke.require(page["next_after"] > after, "cursor did not advance")
        after = page["next_after"]
    smoke.require(pages == 2 and len(items) == 1, "expected one interrupted call across two grant pages")
    item = items[0]
    smoke.require(item["kind"] == "sandbox" and item["status"] == "started", "wrong interrupted call")
    path = "/operator/v1/agent/" + item["agent"] + "/evidence?" + urlencode({"call_id": item["call_id"]})
    smoke.request(port, path, foreign, expected=404)
    evidence = smoke.request(port, path, ops)["call"]
    smoke.require(evidence["last_confirmed_stage"] == "sandbox_submit_attempted"
                  and evidence["sandbox_id"] and not evidence["command_id"]
                  and evidence["allowed_actions"] == ["mark_unknown"], "unexpected recovery evidence")
    return item["call_id"]


def drill(tmp, stack):
    moto = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    moto.start()
    stack.callback(moto.stop)
    host, port = moto.get_host_and_port()
    s3_url = f"http://{host}:{port}"
    s3 = boto3.client("s3", endpoint_url=s3_url, region_name="us-east-1",
                      aws_access_key_id="fixture", aws_secret_access_key="fixture")
    s3.create_bucket(Bucket="regional-recovery")
    f = HTTPServer(("127.0.0.1", 0), Provider)
    stack.callback(f.server_close)
    f.socket = sandbox.certs(tmp).wrap_socket(f.socket, server_side=True)
    f.token, f.model_token = secrets.token_hex(32), secrets.token_hex(32)
    f.visible, f.deleted, f.absent, f.cancelled = True, False, False, False
    f.sandbox, f.failure = {}, None
    f.submissions = f.uploads = f.lookups = f.model_calls = 0
    f.accepted, f.release = Event(), Event()
    thread = Thread(target=f.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(f.shutdown)
    stack.callback(f.release.set)
    url = f"https://127.0.0.1:{f.server_port}"
    config = tmp / "sandbox.json"
    config.write_text(json.dumps({"demo": dict(api=url, toolbox=url + "/toolbox", snapshot="fixture",
                                               target="local", token_env="SANDBOX_FIXTURE_TOKEN")}))
    tenant, ops, foreign = (secrets.token_hex(32) for _ in range(3))
    creds = [{"tenant": "demo", "token": tenant}, {"tenant": "demo", "token": ops, "operator": True, "actor": "oncall"},
             {"tenant": "other", "token": foreign, "operator": True, "actor": "other-oncall"}]
    env = dict(REGIONAL_BACKEND="s3", REGIONAL_S3_BUCKET="regional-recovery", REGIONAL_S3_PREFIX="region",
               AWS_ENDPOINT=s3_url, AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID="fixture", AWS_SECRET_ACCESS_KEY="fixture",
               AWS_ALLOW_HTTP="true", AWS_EC2_METADATA_DISABLED="true", REGIONAL_CREDENTIALS=json.dumps(creds),
               REGIONAL_OBJECT_GRANTS=json.dumps([{"tenant": t, "objects": [{"kind": "agent", "name": n} for n in ("empty", "review")]}
                                                 for t in ("demo", "other")]),
               REGIONAL_MODEL="http", REGIONAL_MODEL_TENANT="demo", REGIONAL_MODEL_ENDPOINT=url + "/model",
               REGIONAL_MODEL_NAME="fixture", REGIONAL_MODEL_TOKEN=f.model_token, SSL_CERT_FILE=str(tmp/"ca.pem"),
               REGIONAL_DAYTONA_CONFIG=str(config), SANDBOX_FIXTURE_TOKEN=f.token, REGIONAL_WORKERS="1")
    def launch(role, instance):
        bind = smoke.loopback_port()
        work = tmp / instance
        work.mkdir()
        proc = stack.enter_context(smoke.child([ROOT/"target/debug"/("regional-" + role)], work, env={
            **env, "REGIONAL_BIND": f"127.0.0.1:{bind}", "REGIONAL_CACHE_DIR": str(work/"cache")}))
        if role == "server":
            def ready():
                conn = HTTPConnection("127.0.0.1", bind, timeout=2)
                try:
                    conn.request("GET", "/ready")
                    return conn.getresponse().status == 200
                finally:
                    conn.close()
            smoke.wait_for("server readiness", ready, [(role, proc)])
        return proc, bind

    def kill(proc):
        proc.kill()
        smoke.require(proc.wait(timeout=5) == -9, "worker survived SIGKILL")

    server, port = launch("server", "server1")
    worker, _ = launch("worker", "worker1")
    obj = "/v1/agent/review"
    start = smoke.send(port, tenant, obj, "start1", dict(op="start", run_id="run", prompt="Run approved job"))
    def approval():
        state = smoke.request(port, obj, tenant)
        return next((c["call_id"] for c in state["calls"] if c["status"] == "awaiting"), None)
    approval_id = smoke.wait_for("parked approval", approval, [("worker", worker)])
    kill(worker)
    worker, _ = launch("worker", "worker2")
    smoke.require(approval() == approval_id and f.submissions == 0, "parked agent changed on restart")
    smoke.send(port, tenant, obj, "decision", dict(op="decide_approval", call_id=approval_id, approved=True))
    smoke.require(f.accepted.wait(25), "provider never accepted the command")
    kill(worker)
    f.release.set()
    kill(server)
    cold = monotonic()
    server, port = launch("server", "server2")
    smoke.require(smoke.request(port, obj + "/receipts/start1", tenant) == start, "lost start receipt")
    readable = elapsed_ms(cold)
    worker, _ = launch("worker", "worker3")
    call_id = discover(port, ops, foreign)
    diagnosed = elapsed_ms(cold)
    operator_path = "/operator" + obj + "/mark-unknown"
    evidence = {"event_id": "operator-recovery", "call_id": call_id,
                "reason": "Dispatcher was killed after acceptance; reconcile against the provider session."}
    receipt = smoke.request(port, operator_path, ops, json.dumps(evidence))
    smoke.require(receipt["reply"]["accepted"], "operator transition rejected")

    def finished():
        state = smoke.request(port, obj, tenant)
        call = next(c for c in state["calls"] if c["call_id"] == call_id)
        return call if (state["runs"][0]["status"] == "completed" and not call["cleanup_pending"]) else None

    call = smoke.wait_for("verified provider outcome and cleanup", finished, [("worker", worker)])
    smoke.require(call["status"] == "completed" and call["result"]["exit_code"] == 7
                  and call["result"]["text"] == "fixture result" and call["command_id"] == "cmd1",
                  "recovered result does not match the actual provider record")
    smoke.require(call["resolution"]["actor"] == "regional-worker" and call["unknown_audit"]["actor"] == "oncall",
                  "operator or worker audit record missing")
    smoke.require(f.absent and f.deleted and f.submissions == 1 and f.model_calls == 3 and not f.failure,
                  "duplicate submission, missing cleanup, or unexpected provider traffic")
    return {"backend": "Moto loopback", "cold_server_to_original_receipt_ms": readable,
            "cold_server_to_operator_diagnosis_ms": diagnosed,
            "cold_server_to_reconciled_and_cleaned_ms": elapsed_ms(cold),
            "model_calls": f.model_calls, "provider_submissions": f.submissions, "verified_exit_code": 7}


if __name__ == "__main__":
    import logging
    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    subprocess.run(["cargo", "build", "--locked", "--offline", "-p", "regional-server", "-p", "regional-worker",
                    "--features", "regional-worker/s3,regional-worker/http-model"], cwd=ROOT, check=True)
    with TemporaryDirectory(prefix="agent-recovery-") as directory, ExitStack() as stack:
        print(json.dumps(drill(Path(directory), stack), indent=2))
