"""Exercise a dedicated, empty single-host pilot over loopback. See docs/hetzner-pilot.md."""
import argparse
from contextlib import closing
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import time
from urllib.parse import urlencode
from uuid import UUID

SOURCE = "/v1/agent/workspace_1"
CHECKS = "/v1/agent/hz_checks/workspace"
COMMAND = ("test ! -e /tmp/prior && touch /tmp/prior && cat /proc/sys/kernel/random/boot_id "
           "&& cat status.txt > result.txt && grep -qx ready result.txt")
REPAIR = {"op": "edit_file", "path": "status.txt", "old_text": "draft", "new_text": "ready"}


def require(ok, message):
    if not ok:
        raise SystemExit(message)


def request(path, body=None, *, invalid=False, raw=False, status=200):
    token = "wrong-token" if invalid else os.environ["REGIONAL_TOKEN"]
    with closing(HTTPConnection("127.0.0.1", args.port, timeout=10)) as conn:
        conn.request("GET" if body is None else "POST", path,
                     None if body is None else json.dumps(body),
                     {"Authorization": "Bearer " + token, "Content-Type": "application/json"})
        response = conn.getresponse()
        data = response.read()
        require(response.status == status, f"{path} returned {response.status}, expected {status}")
        return data if raw or status != 200 else json.loads(data)


def wait(path):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        report = request(path)
        if report["status"] == "completed":
            return report
        require(report["status"] in ("pending", "started", "active"), f"Unexpected status for {path}")
        time.sleep(0.1)
    raise SystemExit(f"Timeout. Inspect {path} before retrying.")


def event(name, tool):
    return request(SOURCE + "/events", {"event_id": name, "command": {
        "op": "run_tools", "run_id": name, "tools": [tool]}})


def native(name, tool):
    receipt = event(name, tool)
    calls = wait(SOURCE + "/runs/" + name)["calls"]
    require(len(calls) == 1 and calls[0]["kind"] == "tool" and calls[0]["result"]["ok"],
            f"Native operation failed for {name}")
    return receipt


def source():
    return request(SOURCE + "/workspace")["workspace"]


def verify(name, code, expected):
    before = source()
    scratch = request(CHECKS)["workspace"]
    query = urlencode(dict(id=name, source="workspace_1", head=before["digest"],
                           base=scratch["digest"], generation=scratch["generation"]))
    start = time.monotonic()
    reply = request(CHECKS + "/verify?" + query, {"install": "none", "command": COMMAND})
    require(reply["accepted"], f"Verification rejected for {name}")
    report = wait(CHECKS + "/verify?id=" + name)
    elapsed = round((time.monotonic() - start) * 1000)
    require(report["verification"] == dict(run_id=name, source="workspace_1", head=before["digest"])
            and report["source_current"] and report["ok"] is (code == 0)
            and report["result"]["exit_code"] == code, f"Incorrect report for {name}")
    require(source() == before, "Verification changed source")
    output = report["output"]["digest"]
    boot = UUID(report["result"]["text"].strip())
    require(request(CHECKS + "/files?path=result.txt&head=" + output, raw=True) == expected,
            "Incorrect pinned output")
    print(f"{name} exit={code} elapsed_ms={elapsed} boot={boot} output={output}")
    return report


def run():
    request(SOURCE + "/workspace", invalid=True, status=401)
    if args.phase == "exercise":
        require(request(SOURCE + "/workspace")["empty"] and request(CHECKS)["empty"],
                "Use a new pilot volume. Refusing to replace existing data.")
        with args.record.open("x") as record:
            native("hz-seed", {"op": "write_file", "path": "status.txt", "content": "draft\n"})
            broken = verify("hz-broken", 1, b"draft\n")
            receipt = native("hz-repair", REPAIR)
            require(not request(CHECKS + "/verify?id=hz-broken")["source_current"],
                    "Old report remained current")
            report = verify("hz-fixed", 0, b"ready\n")
            require(broken["result"]["text"].strip() != report["result"]["text"].strip(),
                    "Guest boot ID was reused")
            json.dump(dict(receipt=receipt, source=source(), report=report), record, indent=2)
    else:
        saved = json.loads(args.record.read_bytes())
        require(source() == saved["source"], "Source changed across restart")
        require(request(SOURCE + "/receipts/hz-repair") == saved["receipt"], "Repair receipt changed")
        require(request(CHECKS + "/verify?id=hz-fixed") == saved["report"], "Check report changed")
        head = saved["report"]["output"]["digest"]
        require(request(CHECKS + "/files?path=result.txt&head=" + head, raw=True) == b"ready\n",
                "Missing pinned output after restart")
        require(event("hz-repair", REPAIR) == saved["receipt"] and source() == saved["source"],
                "Replay changed the receipt or workspace")
    require(request(SOURCE + "/workspace/files?path=status.txt", raw=True) == b"ready\n",
            "Incorrect final source")
    request(SOURCE + "/workspace/files?path=result.txt", status=404)
    print("PASS", args.phase)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["exercise", "resume"])
    parser.add_argument("record", type=Path)
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    run()
