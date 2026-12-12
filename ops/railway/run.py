"""Submit one offline command to the personal Railway service and wait for its receipt."""
import argparse
from http.client import HTTPSConnection
import json
import os
import re
import secrets
import ssl
import sys
import time


def request(path, payload=None, *, expected=200, authenticated=True):
    domain = os.environ["RAILWAY_PUBLIC_DOMAIN"]
    if not re.fullmatch(r"[a-z0-9-]+\.up\.railway\.app", domain):
        raise SystemExit("Expected a Railway-generated service domain")
    headers = {"Content-Type": "application/json"}
    if authenticated:
        headers["Authorization"] = "Bearer " + os.environ["REGIONAL_TOKEN"]
    context = ssl.create_default_context()
    # Some macOS Python installations ship without their own CA bundle.
    if sys.platform == "darwin" and not context.cert_store_stats()["x509_ca"]:
        context.load_verify_locations("/etc/ssl/cert.pem")
    conn = HTTPSConnection(domain, timeout=30, context=context)
    try:
        conn.request("POST" if payload else "GET", path,
                     json.dumps(payload) if payload else None, headers)
        response = conn.getresponse()
        data = response.read()
        if response.status != expected:
            raise SystemExit(f"{path} returned HTTP {response.status}, expected {expected}")
        return json.loads(data) if data and response.status == 200 else None
    finally:
        conn.close()


def run(command):
    path = "/v1/agent/personal"
    run_id = "test-" + secrets.token_hex(10)
    request(path + "/events", {"event_id": run_id, "command": {
        "op": "run_tools", "run_id": run_id, "tools": [{"op": "exec", "command": command}]}})
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        run = request(path + "/runs/" + run_id)
        if run["status"] == "completed":
            return run["calls"][0]["result"]
        if run["status"] != "active":
            raise SystemExit(f"{run_id} ended with status {run['status']}")
        time.sleep(0.5)
    raise SystemExit(f"Timed out waiting for {run_id}. Check the run before resubmitting.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command")
    result = run(parser.parse_args().command)
    sys.stdout.write(result["text"])
    sys.exit(result["exit_code"])
