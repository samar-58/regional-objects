"""Run the worker's lost-reply recovery against a loopback TLS provider."""
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import re
import secrets
import ssl
import subprocess
import sys
import tempfile
from threading import Thread
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "ops/demo"))
import smoke


class Fixture(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def respond(self, code, value=None):
        body = value if isinstance(value, bytes) else json.dumps(value).encode()
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_request(self):
        f = self.server
        check = smoke.require
        check(self.headers.get("Authorization") == "Bearer " + f.token, "provider authorization")
        url = urlsplit(self.path)
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        path = url.path
        method = self.command
        session = "/toolbox/id/process/session"
        name = f.sandbox.get("name", "")
        root = "/tmp/" + name
        query = parse_qs(url.query)
        if (method, path) == ("POST", "/sandbox"):
            data = json.loads(body)
            check(not f.sandbox and re.fullmatch(r"ro-[0-9a-f]{32}", data["name"]), "allocation identity")
            check(data["labels"] == {"ro-tenant": "demo", "ro-execution": data["name"]}, "tenant binding")
            f.sandbox = dict(data, id="id", state="started")
        elif method == "GET" and path == "/sandbox/" + name:
            if f.deleted:
                f.absent = True
                return self.respond(404)
            return self.respond(200, f.sandbox)
        elif (method, path) == ("POST", session):
            check(json.loads(body) == {"sessionId": name}, "session identity")
        elif (method, path) == ("POST", "/toolbox/id/files/folder"):
            check(query == {"path": [root], "mode": ["0700"]}, "private workspace")
            return self.respond(201)
        elif (method, path) == ("POST", "/toolbox/id/files/upload-v2"):
            check(query == {"path": [root + "/demo.txt"]} and b'\r\n\r\nhello\r\n--' in body,
                  "logical file content and destination")
            f.uploads += 1
        elif (method, path) == ("POST", session + "/" + name + "/exec"):
            f.submissions += 1
            check(f.submissions == f.uploads == 1, "duplicate submission or incorrect staging")
            check(json.loads(body) == {"runAsync": True, "command": f"cd {root} && (\necho hello\n)"},
                  "submitted command and working directory")
            self.close_connection = True
            return  # accepted, no HTTP status or response bytes
        elif (method, path) == ("GET", session + "/" + name):
            check(f.submissions == 1, "session lookup before acceptance")
            f.lookups += 1
            commands = [{"id": "cmd1", "exitCode": 7}] if f.visible else []
            return self.respond(200, {"sessionId": name, "commands": commands})
        elif (method, path) == ("GET", session + "/" + name + "/command/cmd1/logs"):
            return self.respond(200, b"fixture result")
        elif (method, path) == ("DELETE", "/sandbox/id"):
            check((f.visible or f.cancelled) and not f.deleted, "premature or duplicate deletion")
            f.deleted = True
        else:
            raise ValueError("unexpected provider route")
        self.respond(200, {})

    def dispatch(self):
        try:
            self.handle_request()
        except Exception as exc:
            self.server.failure = type(exc).__name__
            self.respond(400)

    do_GET = do_POST = do_DELETE = dispatch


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


def drill(d, target, cancel=False):
    with ExitStack() as stack:
        fixture = HTTPServer(("127.0.0.1", 0), Fixture)
        stack.callback(fixture.server_close)
        fixture.socket = certs(d).wrap_socket(fixture.socket, server_side=True)
        fixture.sandbox = {}
        fixture.cancelled = False
        fixture.token = secrets.token_hex(32)
        fixture.visible = fixture.absent = fixture.deleted = False
        fixture.submissions = fixture.uploads = fixture.lookups = 0
        fixture.failure = None
        thread = Thread(target=fixture.serve_forever, daemon=True)
        thread.start()
        stack.callback(thread.join)
        stack.callback(fixture.shutdown)
        url = f"https://127.0.0.1:{fixture.server_port}"
        config = d / "config.json"
        config.write_text(json.dumps({"demo": dict(api=url, toolbox=url+"/toolbox", snapshot="fixture",
                                                   target="local", token_env="DRILL_TOKEN")}))
        tenant, other = secrets.token_hex(32), secrets.token_hex(32)
        creds = json.dumps([dict(tenant="demo", token=tenant), dict(tenant="other", token=other)])
        db = d / "authority.sqlite"
        port, server = smoke.start_server(stack, target/"regional-server", d, db, creds, tenant)
        env = dict(REGIONAL_DB=str(db), REGIONAL_MODEL="scripted", REGIONAL_DAYTONA_CONFIG=str(config),
                   SSL_CERT_FILE=str(d/"ca.pem"), DRILL_TOKEN=fixture.token)
        def worker():
            return stack.enter_context(smoke.child([target/"sandbox-drill-worker"], d, env=env,
                                                   output=subprocess.DEVNULL))
        w = worker()
        def start(token, run, prompt):
            smoke.send(port, token, smoke.AGENT, run, dict(op="start", run_id=run, prompt=prompt))
        def state(token=tenant):
            smoke.require(not fixture.failure, "provider fixture assertion failed")
            return smoke.request(port, smoke.AGENT, token)
        def wait(label, probe):
            smoke.wait_for(label, probe, [("server", server), ("worker", w)])
        start(other, "denied", "demo:sandbox")
        wait("capability denial", lambda: "disabled" in json.dumps(state(other)["runs"][0]["transcript"]))
        smoke.require(not fixture.sandbox, "unauthorized allocation")
        start(tenant, "seed", "demo:file")
        wait("workspace seed", lambda: state()["runs"][0]["status"] == "completed")
        start(tenant, "exec", "demo:sandbox")
        def call():
            return next((c for c in state()["calls"] if c["kind"] == "sandbox"), {})
        wait("durable ambiguous outcome", lambda: fixture.lookups and call().get("status") == "unknown")
        w.terminate()
        smoke.require(w.wait(timeout=15) == 0, "worker failed to drain")
        if cancel:
            smoke.send(port, tenant, smoke.AGENT, "cancel-exec", dict(op="cancel", run_id="exec"))
            fixture.cancelled = True
            lookups = fixture.lookups
            w = worker()
            wait("cancelled sandbox deletion", lambda: fixture.absent and not call()["cleanup_pending"])
            run = next(r for r in state()["runs"] if r["run_id"] == "exec")
            smoke.require(run["status"] == "cancelled" and call()["status"] == "unknown"
                          and fixture.deleted and fixture.submissions == 1 and fixture.lookups == lookups,
                          "cancelled execution was reconciled or dispatched again")
            print("PASS cancelled sandbox deleted while its command outcome remained unknown.")
            return
        fixture.visible = True
        w = worker()
        wait("audited recovery and cleanup", lambda: call().get("status") == "completed" and not call()["cleanup_pending"])
        c = call()
        smoke.require(c["command_id"] == "cmd1" and c["result"]["exit_code"] == 7 and
                      c["result"]["text"] == "fixture result" and c["resolution"]["actor"] == "regional-worker",
                      "ledger recovery mismatch")
        smoke.require(fixture.deleted and fixture.absent and fixture.submissions == 1 and fixture.lookups >= 2,
                      "provider cleanup or submission count mismatch")
        print("PASS: tenant denial; authorized workspace staged; one submission; lost reply; durable unknown; "
              "restarted worker recovered cmd1, exit 7 and logs; provider deletion and absence confirmed.")


if __name__ == "__main__":
    target = ROOT / "target"
    for manifest, binary in [(ROOT/"crates/server/Cargo.toml", "regional-server"),
                             (Path(__file__).with_name("Cargo.toml"), "sandbox-drill-worker")]:
        subprocess.run(["cargo", "build", "--locked", "--offline", "--manifest-path", manifest,
                        "--target-dir", target, "--bin", binary], check=True)
    for cancel in (False, True):
        with tempfile.TemporaryDirectory() as directory:
            drill(Path(directory), target/"debug", cancel)
