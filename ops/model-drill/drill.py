"""Drive the real worker's HTTP ChatModel against a loopback TLS completions fixture."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import secrets
import sqlite3
import ssl
import subprocess
import sys
import tempfile
from threading import Thread
import time

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "ops/demo"))
import smoke

PATH = "/v1/chat/completions"
MODEL = "drill-model"
NOTE = "notes/current.txt"
INDEX = "index.txt"


def certs(d):
    def openssl(*args):
        subprocess.run(["openssl", *args], cwd=d, check=True, capture_output=True)

    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=drill CA",
            "-addext", "basicConstraints=critical,CA:TRUE", "-keyout", "ca.key", "-out", "ca.pem")
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=loopback", "-keyout", "key", "-out", "csr")
    (d / "ext").write_text("subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\nbasicConstraints=CA:FALSE\n")
    openssl("x509", "-req", "-in", "csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
            "-days", "1", "-extfile", "ext", "-out", "cert")
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(d / "cert", d / "key")
    return ctx


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, code, value, headers=()):
        body = value if isinstance(value, bytes) else json.dumps(value).encode()
        self.send_response(code)
        for header in headers:
            self.send_header(*header)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def completion(self, text, tools):
        content = json.dumps({"text": text, "tools": tools})
        self.respond(200, {"choices": [{"message": {"role": "assistant", "content": content}}]})

    def do_POST(self):
        f = self.server
        try:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            f.requests.append(dict(auth=self.headers.get("Authorization"), host=self.headers.get("Host"),
                                   path=self.path, body=body))
            check = smoke.require
            check(self.path == PATH and self.headers.get("Host") == f.origin, "pinned endpoint")
            check(self.headers.get("Authorization") == "Bearer " + f.token, "bearer credential")
            check(set(body) == {"model", "max_tokens", "response_format", "messages"} and
                  body["model"] == MODEL and body["max_tokens"] == 1024 and
                  body["response_format"] == {"type": "json_object"}, "request shape")
            system, user = body["messages"]
            check(system["role"] == "system" and user["role"] == "user", "message roles")
            advertised = system["content"]
            signatures = ("list_files()", "read_file(path)", "write_file(path,content)",
                          "edit_file(path,old_text,new_text)", "delete_file(path)", "request_approval(prompt)")
            check(all(t in advertised for t in signatures) and "exec(" not in advertised
                  and "github_" not in advertised, "advertised tools")
            transcript = json.loads(user["content"])
            prompt = transcript[0]["text"]
            scenario = prompt.split()[0]
            f.seen.setdefault(scenario, []).append(transcript)
        except Exception as exc:
            f.failure = f"{type(exc).__name__}: {exc}"
            return self.respond(400, {})
        if scenario == "drill:files" and len(transcript) == 1:
            return self.completion("Updating the note", [
                {"op": "write_file", "path": NOTE, "content": "Draft: " + f.canary},
                {"op": "write_file", "path": INDEX, "content": NOTE},
                {"op": "list_files"},
                {"op": "edit_file", "path": NOTE, "old_text": "Draft: ", "new_text": ""},
                {"op": "read_file", "path": NOTE}])
        if scenario == "drill:files":
            return self.completion("Note verified", [])
        if scenario == "drill:reject":
            return self.respond(500, {"error": "fixture"})
        if scenario == "drill:malformed":
            return self.respond(200, {"choices": [{"message": {"content": "not json"}}]})
        if scenario == "drill:redirect":
            return self.respond(307, b"", [("Location", f"https://{f.decoy}{PATH}")])
        f.failure = "unexpected scenario"
        self.respond(400, {})


class Decoy(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def handle_one_request(self):
        self.server.hits += 1
        self.close_connection = True


def serve(stack, handler, ctx):
    server = HTTPServer(("127.0.0.1", 0), handler)
    stack.callback(server.server_close)
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    stack.callback(thread.join)
    stack.callback(server.shutdown)
    return server


def drill(d, target):
    with ExitStack() as stack:
        ctx = certs(d)
        fixture, decoy = serve(stack, Fixture, ctx), serve(stack, Decoy, ctx)
        decoy.hits = 0
        fixture.origin = f"127.0.0.1:{fixture.server_port}"
        fixture.decoy = f"127.0.0.1:{decoy.server_port}"
        fixture.token, fixture.canary = "sk-drill-" + secrets.token_hex(24), "canary-" + secrets.token_hex(16)
        fixture.requests, fixture.seen, fixture.failure = [], {}, None
        tenant, other = secrets.token_hex(32), secrets.token_hex(32)
        creds = json.dumps([dict(tenant="demo", token=tenant), dict(tenant="other", token=other)])
        db = d / "authority.sqlite"
        logs = d / "logs"
        logs.mkdir()
        port = smoke.loopback_port()
        server_log = stack.enter_context(open(logs / "server.log", "wb"))
        server = stack.enter_context(smoke.child([target / "regional-server"], d, output=server_log, env={
            "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": str(db), "REGIONAL_CREDENTIALS": creds}))
        smoke.wait_for("server readiness", lambda: smoke.request(port, "/ready") or True, [("server", server)])
        base = dict(REGIONAL_DB=str(db), REGIONAL_MODEL="http", SSL_CERT_FILE=str(d / "ca.pem"))
        # First worker: legacy single-provider env bound to the demo tenant only.
        legacy = dict(base, REGIONAL_MODEL_NAME=MODEL, REGIONAL_MODEL_ENDPOINT=f"https://{fixture.origin}{PATH}",
                      REGIONAL_MODEL_TOKEN=fixture.token, REGIONAL_MODEL_TENANT="demo")
        # Restarted worker: per-tenant capability file; the secret stays in the environment.
        config = d / "models.json"
        config.write_text(json.dumps({"demo": dict(endpoint=f"https://{fixture.origin}{PATH}",
                                                   token_env="DRILL_MODEL_TOKEN", model=MODEL,
                                                   max_requests=16, max_tokens=1024)}))
        per_tenant = dict(base, REGIONAL_MODEL_CONFIG=str(config), DRILL_MODEL_TOKEN=fixture.token)
        routes = d / "routes.json"
        routes.write_text(json.dumps([dict(tenant=name, pool="models", profile="host")
                                      for name in ("demo", "other")]))
        assigned = dict(REGIONAL_WORKER_ROUTES=str(routes), REGIONAL_WORKER_POOL="models")
        workers = []

        def worker(env):
            out = stack.enter_context(open(logs / f"worker{len(workers)}.log", "wb"))
            workers.append(stack.enter_context(smoke.child([target / "regional-worker"], d, env=env, output=out)))

        def state(name, token=tenant):
            smoke.require(not fixture.failure, f"fixture assertion failed: {fixture.failure}")
            return smoke.request(port, f"/v1/agent/{name}", token)

        def due(key):
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True) as c:
                return c.execute("SELECT due FROM heads WHERE key=?", (key,)).fetchone()

        def submit_other(name):
            smoke.send(port, other, f"/v1/agent/{name}", "start",
                       dict(op="start", run_id=name, prompt=f"drill:{name} {fixture.canary}"))

        def verify_denied(name):
            wait(f"{name} cancelled", lambda: state(name, other)["runs"][0]["status"] == "cancelled")
            calls = state(name, other)["calls"]
            smoke.require([(c["kind"], c["status"]) for c in calls] == [("model", "cancelled")] and
                          calls[0].get("unknown_audit") is None, f"{name} cancelled before claim")
            smoke.require(f"drill:{name}" not in fixture.seen, f"{name} reached the provider")
            row = due(f"agent/other/{name}")
            smoke.require(row is not None and row[0] is None, f"{name} left an open wake")

        def wait(label, probe):
            smoke.wait_for(label, probe, [("server", server), ("worker", workers[-1])])

        submit_other("unconfigured-legacy")
        pending = state("unconfigured-legacy", other)
        worker(legacy)
        scenarios = ["files", "reject", "malformed", "redirect"]
        for name in scenarios:
            smoke.send(port, tenant, f"/v1/agent/{name}", "start",
                       dict(op="start", run_id=name, prompt=f"drill:{name} {fixture.canary}"))

        wait("model -> file tools -> final model", lambda: state("files")["runs"][0]["status"] == "completed")
        files = state("files")
        smoke.require(files["files"] == {INDEX: NOTE, NOTE: fixture.canary}, "durable file effect")
        smoke.require([c["kind"] for c in files["calls"]] == ["model"] + ["tool"] * 5 + ["model"] and
                      all(c["status"] == "completed" for c in files["calls"]), "call sequence")
        final = files["runs"][0]["transcript"]
        smoke.require(final[-1]["text"] == "Note verified", "final completion recorded")
        first, second = fixture.seen["drill:files"]
        smoke.require(len(first) == 1 and second == final[:-1], "second request carried the committed transcript")
        results = [e["result"] for e in second if "result" in e]
        smoke.require(results[2] == {"ok": True, "paths": [INDEX, NOTE]}, "sorted full paths in transcript")
        smoke.require(results[3]["ok"] and results[4] == {"ok": True, "content": fixture.canary},
                      "edit and subsequent read in transcript")

        def unknown(name):
            calls = state(name)["calls"]
            return calls if [(c["kind"], c["status"]) for c in calls] == [("model", "unknown")] else None
        for name in scenarios[1:]:
            wait(f"{name} becomes unknown", lambda: unknown(name))
        # The unrouted worker saw other work through to completion but cannot
        # interpret a missing local grant as a tenant-wide revocation.
        wake = due("agent/other/unconfigured-legacy")
        smoke.require(pending["calls"][0]["status"] == "pending" and state("unconfigured-legacy", other) == pending
                      and wake is not None and wake[0] is not None, "unrouted worker consumed the other tenant")
        workers[-1].terminate()
        smoke.require(workers[-1].wait(timeout=15) == 0, "unrouted worker failed to drain")
        worker(dict(legacy, **assigned))
        verify_denied("unconfigured-legacy")

        # A fresh worker must not re-dispatch any unknown call.
        workers[-1].terminate()
        smoke.require(workers[-1].wait(timeout=15) == 0, "worker failed to drain")
        worker(dict(per_tenant, **assigned))
        time.sleep(3)
        smoke.require(workers[-1].poll() is None, "restarted worker exited")
        for name in scenarios[1:]:
            [call] = unknown(name)
            smoke.require(len(fixture.seen[f"drill:{name}"]) == 1, f"{name} replayed")
            smoke.require(call["unknown_audit"] == {"actor": "driver", "reason": "model request failed"},
                          f"{name} unknown audit")
        submit_other("unconfigured-config")
        verify_denied("unconfigured-config")
        smoke.send(port, tenant, "/v1/agent/after-restart", "start",
                   dict(op="start", run_id="after", prompt=f"drill:files {fixture.canary}"))
        wait("configured tenant completes under REGIONAL_MODEL_CONFIG",
             lambda: state("after-restart")["runs"][0]["status"] == "completed")
        for name in scenarios + ["after-restart"]:
            smoke.require(fixture.token not in json.dumps(state(name)), f"credential stored in {name} state")
        smoke.require(len(fixture.requests) == 7, "unexpected provider request count")
        smoke.require(not any("drill:unconfigured" in json.dumps(r["body"]) for r in fixture.requests),
                      "unconfigured tenant reached the provider")
        smoke.require(decoy.hits == 0, "credential followed redirect off the pinned origin")
        smoke.require(not fixture.failure, f"fixture assertion failed: {fixture.failure}")
        workers[-1].terminate()
        workers[-1].wait(timeout=15)
        server.terminate()
        server.wait(timeout=15)
        for log in sorted(logs.iterdir()):
            data = log.read_bytes()
            smoke.require(fixture.token.encode() not in data and fixture.canary.encode() not in data,
                          f"credential or transcript leaked into {log.name}")
        print("PASS: real worker ChatModel over TLS; bearer only to pinned origin (307 not followed, decoy 0 hits); "
              "workspace tools and approval advertised; model -> write/list/edit/read -> final model committed; "
              "500, malformed and redirect completions durable unknown with one request each and no replay "
              "after worker restart; driver-audited reasons; token absent from ledger, token and transcript absent "
              "from server/worker logs. An unrouted worker left the other tenant pending. Assigned workers using "
              "either model configuration cancelled before claim with no provider request and no open wake.")


if __name__ == "__main__":
    target = (ROOT / os.environ.get("CARGO_TARGET_DIR", "target/model-drill")).resolve()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("REGIONAL_", "SSL_CERT"))}
    subprocess.run(["cargo", "build", "--locked", "--offline", "--target-dir", target, "-p", "regional-server",
                    "-p", "regional-worker", "--features", "regional-worker/http-model"],
                   cwd=ROOT, env=env, check=True)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="model-drill-") as directory:
        drill(Path(directory), target / "debug")
