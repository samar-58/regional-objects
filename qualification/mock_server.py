"""Loopback fixture for exercising the qualification client without regional-server."""

from contextlib import closing
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re
import sqlite3
import threading
import time

DATABASE = os.environ.get("REGIONAL_DB")
PATH = re.compile(r"/v1/(?:approval|agent)/([A-Za-z0-9_-]{1,64})/(events|receipts/([A-Za-z0-9_-]{1,64}))")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def setup(self):
        self.request.settimeout(5)
        super().setup()

    def reply(self, status, value=None):
        data = b"" if value is None else json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/ready":
            self.reply(200)
        else:
            self.handle_api()

    def do_POST(self):
        self.handle_api()

    def handle_api(self):
        supplied = self.headers.get("Authorization", "").encode()
        tenant = next((name for name, token in self.server.tokens.items()
                       if hmac.compare_digest(token, supplied)), None)
        if tenant is None:
            self.reply(401)
            return
        match = PATH.fullmatch(self.path)
        if not match:
            self.reply(404)
            return
        slots = self.server.slots[tenant]
        if not slots.acquire(blocking=False):
            self.reply(429)
            return
        try:
            # Keep requests active briefly so a local burst can exercise 429 handling.
            time.sleep(0.01)
            self.handle_receipt(tenant, match)
        finally:
            slots.release()

    def handle_receipt(self, tenant, match):
        name, action, event = match.groups()
        with closing(sqlite3.connect(DATABASE)) as db:
            if action == "events" and self.command == "POST":
                try:
                    size = int(self.headers.get("Content-Length", "0"))
                    if not 0 < size <= 32 * 1024:
                        self.reply(413)
                        return
                    body = json.loads(self.rfile.read(size))
                    event, command = body["event_id"], body["command"]
                    if not isinstance(event, str) or not isinstance(command, dict):
                        raise ValueError
                except (ValueError, TypeError, KeyError):
                    self.reply(400)
                    return
                with db:
                    db.execute("BEGIN IMMEDIATE")
                    current = db.execute(
                        "SELECT request, expires FROM pending WHERE tenant = ? AND name = ?",
                        (tenant, name),
                    ).fetchone()
                    pending = current if current and current[1] > int(time.time()) else None
                    if command.get("type") == "Request":
                        if pending:
                            self.reply(422)
                            return
                        db.execute("INSERT OR REPLACE INTO pending VALUES (?, ?, ?, ?)",
                                   (tenant, name, command["request_id"], command["expires_at"]))
                    elif command.get("type") == "Approve":
                        if not pending or pending[0] != command["request_id"]:
                            self.reply(422)
                            return
                        db.execute("DELETE FROM pending WHERE tenant = ? AND name = ?", (tenant, name))
                    db.execute("INSERT OR IGNORE INTO receipts VALUES (?, ?, ?)", (tenant, name, event))
            elif event is None or self.command != "GET":
                self.reply(405)
                return
            receipt = db.execute(
                "SELECT event, rowid FROM receipts WHERE tenant = ? AND name = ? AND event = ?",
                (tenant, name, event),
            ).fetchone()
        if receipt is None:
            self.reply(404)
        else:
            self.reply(200, {"format": 1, "status": "applied", "event_id": receipt[0],
                             "revision": receipt[1], "reply": {}})


def main():
    with closing(sqlite3.connect(DATABASE)) as db:
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS receipts (tenant TEXT, name TEXT, "
                       "event TEXT, PRIMARY KEY(tenant, name, event))")
            db.execute("CREATE TABLE IF NOT EXISTS pending (tenant TEXT, name TEXT, "
                       "request TEXT, expires INTEGER, PRIMARY KEY(tenant, name))")
    host, port = os.environ["REGIONAL_BIND"].split(":")
    with ThreadingHTTPServer((host, int(port)), Handler) as server:
        server.tokens = {
            item["tenant"]: ("Bearer " + item["token"]).encode()
            for item in json.loads(os.environ["REGIONAL_CREDENTIALS"])
        }
        server.slots = {name: threading.BoundedSemaphore(2) for name in server.tokens}
        server.serve_forever()


if __name__ == "__main__":
    main()
