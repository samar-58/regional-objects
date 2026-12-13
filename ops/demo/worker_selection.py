"""Exercise worker placement, delayed denials, pinned retries and queue fairness."""

import argparse
import hashlib
import json
import os
import platform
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
    # How far the authorized worker gets before delivery of a policy denial
    # issued while call 1 was pending. Controls can omit the denial.
    calls: int
    claims: int
    publications: int
    cancel: bool = True


CASES = {
    "ungranted": Case(1, 0, 0, cancel=False),
    "revoked": Case(1, 0, 0),
    "authorized": Case(1, 1, 1, cancel=False),
    "cancel-first": Case(1, 1, 0),
    "result-first": Case(1, 1, 1),
    "between-calls": Case(2, 1, 1),
    "second-started": Case(2, 2, 1),
    "two-results": Case(2, 2, 2, cancel=False),
    "client-cancel": Case(2, 1, 0, cancel=False),
    "wrong-image": Case(1, 1, 0),
    "retry-revoked": Case(2, 1, 0, cancel=False),
}


def drill(work, backend, binaries, guest, toolchains=None):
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
    routes = work / "routes.json"
    routes.write_text(json.dumps([
        {"tenant": "fixture", "pool": "primary", "profile": "busybox"},
        {"tenant": "other", "pool": "secondary", "profile": "busybox"},
    ]))

    def settings(worker_port, grant, pool="primary", *, wrong_image=False, storage=True, profile=None):
        config = work / f"{pool}-{grant}.json"
        policy = {"embedded_v8": str(guest), "tenants": [grant], "workspace_db": str(artifacts),
                  "wasm_baseline_only": not wrong_image}
        if not storage:
            del policy["workspace_db"]
        if profile:
            policy[profile + "_toolchain"] = str(toolchains / profile)
        if sys.platform == "darwin":
            policy["macos_isolation"] = {"rss_limit_mib": 768 if profile else 256}
        config.write_text(json.dumps(policy))
        cfg = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{worker_port}", "REGIONAL_WORKER_TOKEN": internal,
               "REGIONAL_GUEST_CONFIG": str(config), "REGIONAL_MODEL": "external", "REGIONAL_WORKERS": "1"}
        if pool:
            cfg.update(REGIONAL_WORKER_ROUTES=str(routes), REGIONAL_WORKER_POOL=pool)
        return cfg

    def skips(obj, grant, pool, **options):
        # Observe complete discovery passes, so a worker that never started
        # cannot count as evidence of a skipped claim.
        seen = []
        with ExitStack() as stack:
            proxy = relay(stack, port, internal, {}, observe=lambda path, cmd: seen.append((path, cmd)))
            cfg = settings(proxy, grant, pool, **options)
            process = stack.enter_context(child([worker], work, env=cfg, output=subprocess.DEVNULL))
            wait_for("three discovery passes", lambda: sum(path.startswith("/internal/v1/ready-agents?")
                     for path, _ in seen) >= 3, [("worker", process)])
        inspected = any(path == f"/internal/v1/objects/{obj}" for path, _ in seen)
        require(inspected == (pool != "secondary") and not any(cmd for _, cmd in seen),
                "worker inspected an excluded object or sent a mutation")

    def capture(obj, call=None):
        # Stop each sender before forwarding its exact request. This makes both
        # delivery orders reproducible without relying on relative worker speed.
        held = {}
        key = call or "job:1"
        hold = {"private_call": call} if call else {"deny_call": key}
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

    def check_marker(api, head, data):
        with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
            conn.request("GET", api + "/workspace/files?path=marker&head=" + head["digest"],
                         headers={"Authorization": "Bearer " + token})
            result = conn.getresponse()
            require(result.status == 200 and result.getheader("x-workspace-root") == head["digest"]
                    and result.read() == data, "incorrect committed marker")

    def private_edit(obj, api, index, base, attempt=1):
        result = capture(obj, f"job:{index + 1}")
        started = request(port, api, token)
        call = started["calls"][index]
        edit = json.loads(result[1])["command"]
        require(call["status"] == "started" and call["offline"]["attempt"] == attempt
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
        if name == "ungranted":
            skips(obj, "other", None)
            skips(obj, "fixture", "secondary")
            require(request(port, api, token) == pending and ready(obj), "unassigned worker consumed work")
        if case.cancel:
            cancel = capture(obj)
            require(json.loads(cancel[1])["command"]["previous_attempt"] == 0, "wrong denial attempt")
            require(request(port, api, token) == pending, "held cancellation reached owner")

        late_result = None
        for index in range(case.claims):
            result, edited = private_edit(obj, api, index, base)
            if index < case.publications:
                require(forward(result)["accepted"], f"{name} rejected result {index + 1}")
                base = edited
            else:
                late_result = result

        if name in ("wrong-image", "retry-revoked"):
            original = request(port, api, token)["calls"][0]["offline"]
            deadline = time.monotonic() + 50
            while not ready(obj):
                require(time.monotonic() < deadline, "retry alarm did not fire")
                time.sleep(0.25)
            retry = request(port, api, token)
            require(retry["calls"][0]["status"] == "pending" and retry["calls"][0]["offline"] == original,
                    "lost original pin on expiry")
            if name == "wrong-image":
                skips(obj, "fixture", "primary", wrong_image=True)
                skips(obj, "other", "primary", wrong_image=True)
                skips(obj, "fixture", "primary", storage=False)
                skips(obj, "other", None)
            require(request(port, api, token) == retry and ready(obj), "incompatible worker consumed retry")
            retry_denial = capture(obj)
            require(json.loads(retry_denial[1])["command"]["previous_attempt"] == 1, "missing retry fence")
            if name == "retry-revoked":
                require(forward(retry_denial)["accepted"], "matching worker could not revoke retry")
        if case.cancel:
            require(forward(cancel)["accepted"] == (name == "revoked"), "denial crossed a claim boundary")
        if name == "client-cancel":
            send(port, token, api, "cancel", {"op": "cancel", "run_id": "job"})
        if late_result:
            accepted = forward(late_result)["accepted"]
            require(accepted == (name not in ("wrong-image", "client-cancel", "retry-revoked")),
                    f"{name} wrong late result")
            if accepted:
                base = edited
        cancelled = name in ("revoked", "client-cancel", "retry-revoked")
        if not cancelled:
            for index in range(base["generation"], case.calls):
                result, base = private_edit(obj, api, index, base, attempt=2 if name == "wrong-image" else 1)
                if name == "wrong-image":
                    require(not forward(retry_denial)["accepted"], "delayed denial cancelled replacement")
                require(forward(result)["accepted"], "compatible worker could not finish the run")

        state = request(port, api, token)
        if name == "wrong-image":
            pin = state["calls"][0]["offline"]
            require(pin["image_digest"] == original["image_digest"] and pin["base"] == original["base"]
                    and base == edited, "replacement used a different input, execution image or output")
        require(state["workspace"] == base, "unexpected publication")
        require(send(port, token, api, "submit", command) == sent and request(port, api, token) == state,
                "client replay changed receipt or state")
        if base["generation"]:
            check_marker(api, base, b"first\nsecond\n" if case.calls == 2 else b"first\n")
        observed = {"run": state["runs"][0]["status"], "calls": [c["status"] for c in state["calls"]],
                    "claimed": [bool(c.get("offline")) for c in state["calls"]], "generation": base["generation"],
                    "ready": ready(obj)}
        expected = {
            "run": "cancelled" if cancelled else "completed",
            "calls": ["cancelled" if cancelled else "completed"] * case.calls,
            "claimed": [not cancelled or index < case.claims for index in range(case.calls)],
            "generation": 0 if cancelled else case.calls,
            "ready": False,
        }
        if name == "retry-revoked":
            expected["calls"][0] = "completed"
            expected["exit"] = 125
            observed["exit"] = state["calls"][0]["result"]["exit_code"]
        require(observed == expected, f"{name} expected {expected}, observed {observed}")
        if name == "wrong-image":
            observed.update(attempt=pin["attempt"], image=pin["image_digest"], sameInputAndOutput=True)
        return observed

    def mixed_profiles(stack):
        # Both pools have the same tenant grant. Only routing can distinguish
        # the default Python project from the Bun override.
        routes.write_text(json.dumps([
            {"tenant": "fixture", "pool": "data", "profile": "python"},
            {"tenant": "fixture", "agent": "web", "pool": "frontend", "profile": "bun"},
        ]))
        projects = {"analysis": ("data", "python", "python3"), "web": ("frontend", "bun", "bun")}
        seen = {name: [] for name in projects}
        workers = []

        def launch(name):
            pool, profile, _ = projects[name]
            proxy = relay(stack, port, internal, {}, observe=lambda path, cmd: seen[name].append(path))
            cfg = settings(proxy, "fixture", pool, profile=profile)
            workers.append((name, stack.enter_context(child([worker], work, env=cfg))))

        def submit(name):
            pool, profile, executable = projects[name]
            cfg = settings(port, "fixture", pool, profile=profile)
            subprocess.check_output([worker, "import-workspace", "agent/fixture/" + name],
                                    env=cfg, cwd=work, timeout=30)
            send(port, token, "/v1/agent/" + name, "submit",
                 {"op": "run_tools", "run_id": "identify",
                  "tools": [{"op": "exec", "command": executable + " --version > marker"}]})

        submit("web")
        pending = request(port, "/v1/agent/web", token)
        launch("analysis")
        wait_for("Python worker discovery", lambda: sum(path.startswith("/internal/v1/ready-agents?")
                 for path in seen["analysis"]) >= 3, workers)
        require(ready("agent/fixture/web") and request(port, "/v1/agent/web", token) == pending,
                "tenant default consumed the absent pool's work")
        submit("analysis")
        launch("web")
        result = {}
        for name, (pool, profile, _) in projects.items():
            api = "/v1/agent/" + name
            wait_for("profile result", lambda: request(port, api, token)["runs"][0]["status"] != "active", workers)
            state = request(port, api, token)
            call = state["calls"][0]
            require(call["status"] == "completed" and call["result"]["exit_code"] == 0
                    and call["offline"]["attempt"] == 1 and state["workspace"]["generation"] == 1,
                    f"incorrect {profile} execution: {call}")
            manifest = ROOT / "qualification/unkernel/embedded/src" / f"{profile}-toolchain.json"
            version = json.loads(manifest.read_bytes())["runtime"]["version"]
            marker = ("Python " if profile == "python" else "") + version
            check_marker(api, state["workspace"], (marker + "\n").encode())
            result[name] = {"pool": pool, "profile": profile, "marker": marker,
                            "image": call["offline"]["image_digest"]}
        for name, paths in seen.items():
            objects = {path.split("/")[6] for path in paths if path.startswith("/internal/v1/objects/agent/")}
            require(objects == {name}, f"worker crossed route: {objects}")
        require(result["web"]["image"] != result["analysis"]["image"], "identical toolchain fingerprints")
        return result

    with ExitStack() as storage:
        if backend == "log":
            env.update(replicas(storage, work, binaries))
        owner = storage.enter_context(child([binaries / "regional-server"], work, env=env))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("server", owner)])
        results = {}
        for name, case in CASES.items():
            results[name] = exercise(name, case)
            print(backend, name, results[name], file=sys.stderr, flush=True)
        if toolchains:
            results["mixedProfiles"] = mixed_profiles(storage)
        return results


def arrivals(work, backend, binaries, *, tenants):
    """Insert one new name ahead of zzz on every real discovery pass."""
    names = [f"m{i:02}" for i in range(10)]

    def target(name):
        return (name, "job") if tenants else ("fixture", name)

    tokens = {target(name)[0]: secrets.token_hex(32) for name in [*names, "zzz"]}
    internal = secrets.token_hex(32)
    port = loopback_port()
    env = {"REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_BACKEND": backend,
           "REGIONAL_DB": str(work / "queue.sqlite"), "REGIONAL_WORKER_TOKEN": internal,
           "REGIONAL_CREDENTIALS": json.dumps([{"tenant": tenant, "token": token, "external_tools": True}
                                               for tenant, token in tokens.items()])}

    def submit(name):
        tenant, obj = target(name)
        send(port, tokens[tenant], "/v1/agent/" + obj, "admit",
             {"op": "run_tools", "run_id": "write",
              "tools": [{"op": "write_file", "path": "out", "content": name}]})

    order = []
    pending = iter(names)

    def observe(path, command):
        if path.startswith("/internal/v1/ready-agents?"):
            if name := next(pending, None):
                submit(name)
        if command.get("op") == "claim":
            order.append(path.split("/")[-3 if tenants else -2])

    work.mkdir()
    with ExitStack() as stack:
        if backend == "log":
            env.update(replicas(stack, work, binaries))
        owner = stack.enter_context(child([binaries / "regional-server"], work, env=env))
        wait_for("owner", lambda: request(port, "/internal/v1/limits", internal), [("server", owner)])
        submit("zzz")
        proxy = relay(stack, port, internal, {}, observe=observe)
        cfg = {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{proxy}", "REGIONAL_WORKER_TOKEN": internal,
               "REGIONAL_MODEL": "external", "REGIONAL_WORKERS": "1"}
        worker = stack.enter_context(child([binaries / "regional-worker"], work, env=cfg))
        wait_for("all claims", lambda: len(order) >= len(names) + 1, [("server", owner), ("worker", worker)])
        require(order == [names[0], "zzz", *names[1:]], f"unfair or duplicate admission: {order}")
        for name in order:
            tenant, obj = target(name)
            wait_for("committed file", lambda: request(port, "/v1/agent/" + obj, tokens[tenant])["files"]
                     == {"out": name}, [("worker", worker), ("server", owner)])
        return order


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "qualification/unkernel/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--toolchains", type=Path, help="also exercise prepared python/ and bun/ profiles")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-selection-") as tmp:
        work = Path(tmp).resolve()
        binaries = args.bin_dir.resolve()
        guest = args.guest.resolve(strict=True)
        tools = args.toolchains.resolve(strict=True) if args.toolchains else None
        results = drill(work, args.backend, binaries, guest, tools)
        results["tenantOrder"] = arrivals(work / "tenants", args.backend, binaries, tenants=True)
        results["objectOrder"] = arrivals(work / "objects", args.backend, binaries, tenants=False)
        results["environment"] = {
            "backend": args.backend, "os": platform.platform(), "machine": platform.machine(),
            "source": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "branch": subprocess.check_output(["git", "branch", "--show-current"], cwd=ROOT, text=True).strip(),
            "workerSha256": hashlib.sha256((binaries / "regional-worker").read_bytes()).hexdigest(),
            "guestSha256": hashlib.sha256(guest.read_bytes()).hexdigest(),
        }
        print(json.dumps(results, indent=2))
