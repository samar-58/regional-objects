"""Reproduce the shared-queue cancellation baseline with real worker requests.

This is a characterization of inconsistent grants before worker selection.
A reproduced cancellation is a risk for mixed fleets, not a routing guarantee.
"""

import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from http.client import HTTPConnection
from pathlib import Path
from typing import NamedTuple

from guest_recovery import relay, replicas
from smoke import ROOT, child, loopback_port, request, require, send, wait_for


class Case(NamedTuple):
    # How far the authorized worker gets before delivery of a cancellation
    # issued while call 1 was pending. The two controls omit that request.
    calls: int
    claims: int
    publications: int
    cancel: bool = True


CASES = {
    "ungranted": Case(1, 0, 0),
    "authorized": Case(1, 1, 1, cancel=False),
    "cancel-first": Case(1, 1, 0),
    "result-first": Case(1, 1, 1),
    "between-calls": Case(2, 1, 1),
    "second-started": Case(2, 2, 1),
    "two-results": Case(2, 2, 2, cancel=False),
}


def drill(work, backend, binaries, guest):
    token, internal = secrets.token_hex(32), secrets.token_hex(32)
    port = loopback_port()
    artifacts = work / "artifacts.sqlite"
    artifacts.touch()
    env = {
        "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_BACKEND": backend, "REGIONAL_DB": str(work / "owner.sqlite"),
        "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": token, "external_tools": True}]),
        "REGIONAL_WORKER_TOKEN": internal, "REGIONAL_WORKSPACE_DB": str(artifacts),
    }
    worker = binaries / "regional-worker"

    def settings(worker_port, grant):
        config = work / f"{grant}.json"
        policy = {"embedded_v8": str(guest), "tenants": [grant], "workspace_db": str(artifacts),
                  "wasm_baseline_only": True}
        if sys.platform == "darwin":
            policy["macos_isolation"] = {"rss_limit_mib": 256}
        config.write_text(json.dumps(policy))
        return {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{worker_port}", "REGIONAL_WORKER_TOKEN": internal,
                "REGIONAL_GUEST_CONFIG": str(config), "REGIONAL_MODEL": "external", "REGIONAL_WORKERS": "1"}

    def capture(obj, call=None):
        # Stop each sender before forwarding its exact request. This makes both
        # delivery orders reproducible without relying on relative worker speed.
        held = {}
        key = call or "job"
        hold = {"private_call": call} if call else {"cancel_run": key}
        with ExitStack() as stack:
            proxy = relay(stack, port, internal, held, **hold)
            config = settings(proxy, "fixture" if call else "other")
            process = stack.enter_context(child([worker], work, env=config, output=subprocess.DEVNULL))
            wait_for("publication" if call else "cancellation", lambda: key in held, [("worker", process)])
        path, body, _ = held[key]
        require(path == f"/internal/v1/objects/{obj}/send", "captured a different object's request")
        return path, body

    def forward(message):
        path, body = message
        reply = request(port, path, internal, body)
        require(reply["fresh"], "unexpected internal replay")
        require(request(port, path, internal, body) == dict(reply, fresh=False), "worker receipt changed")
        return reply["receipt"]["reply"]

    def ready(obj):
        return obj in request(port, f"/internal/v1/ready-agents?now={int(time.time())}", internal)

    def private_edit(obj, api, index, base):
        result = capture(obj, f"job:{index + 1}")
        started = request(port, api, token)
        call = started["calls"][index]
        edit = json.loads(result[1])["command"]
        require(call["status"] == "started" and call["offline"]["attempt"] == 1
                and call["offline"]["base"] == base and started["workspace"] == base
                and edit["digest"] != base["digest"] and edit["result"]["exit_code"] == 0,
                "expected a successful private edit on the claimed root")
        return result, {"digest": edit["digest"], "generation": base["generation"] + 1}

    def exercise(name, case):
        obj = f"agent/fixture/{name}"
        api = "/v1/agent/" + name
        args = [worker, "import-workspace", obj]
        initial = subprocess.check_output(args, env=settings(port, "fixture"), cwd=work, timeout=30)
        base = json.loads(initial)["workspace"]
        require(base["generation"] == 0, "expected an empty import")
        tools = [{"op": "exec", "command": "echo first > marker"}]
        if case.calls == 2:
            tools.append({"op": "exec", "command": "echo second >> marker"})
        command = {"op": "run_tools", "run_id": "job", "tools": tools}
        sent = send(port, token, api, "submit", command)
        pending = request(port, api, token)
        require(ready(obj) and pending["runs"][0]["status"] == "active" and pending["workspace"] == base
                and len(pending["calls"]) == case.calls
                and all(c["status"] == "pending" and not c.get("offline") for c in pending["calls"]),
                "expected a ready, unclaimed job")
        if case.cancel:
            cancel = capture(obj)
            require(request(port, api, token) == pending, "held cancellation reached owner")

        late_result = None
        for index in range(case.claims):
            result, edited = private_edit(obj, api, index, base)
            if index < case.publications:
                require(forward(result)["accepted"], f"{name} rejected result {index + 1}")
                base = edited
            else:
                late_result = result

        if case.cancel:
            forward(cancel)
        if late_result:
            require(not forward(late_result)["accepted"], f"{name} published a cancelled edit")

        state = request(port, api, token)
        require(state["workspace"] == base, "unexpected publication")
        require(send(port, token, api, "submit", command) == sent and request(port, api, token) == state,
                "client replay changed receipt or state")
        if base["generation"]:
            with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
                conn.request("GET", api + "/workspace/files?path=marker&head=" + base["digest"],
                             headers={"Authorization": "Bearer " + token})
                result = conn.getresponse()
                data = b"first\nsecond\n" if case.publications == 2 else b"first\n"
                require(result.status == 200 and result.getheader("x-workspace-root") == base["digest"]
                        and result.read() == data, "incorrect committed marker")
        observed = {"run": state["runs"][0]["status"], "calls": [c["status"] for c in state["calls"]],
                    "claimed": [bool(c.get("offline")) for c in state["calls"]], "generation": base["generation"],
                    "ready": ready(obj)}
        expected = {
            "run": "completed" if case.publications == case.calls else "cancelled",
            "calls": ["completed"] * case.publications + ["cancelled"] * (case.calls - case.publications),
            "claimed": [index < case.claims for index in range(case.calls)],
            "generation": case.publications,
            "ready": False,
        }
        require(observed == expected, f"{name} baseline changed, expected {expected}, observed {observed}")
        return observed

    with ExitStack() as storage:
        if backend == "log":
            env.update(replicas(storage, work, binaries))
        owner = storage.enter_context(child([binaries / "regional-server"], work, env=env))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("server", owner)])
        results = {}
        for name, case in CASES.items():
            results[name] = exercise(name, case)
            print(backend, name, results[name], file=sys.stderr, flush=True)
        return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-selection-") as tmp:
        print(json.dumps(drill(Path(tmp).resolve(), args.backend, args.bin_dir.resolve(),
                               args.guest.resolve(strict=True)), indent=2))
