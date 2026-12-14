"""Verify a pinned project through the public API with a real offline Bun worker."""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlencode

from bun_cache import CACHE_ROOT
from bun_toolchain import FIXTURE, MANIFEST, digest, verify
from durable_bun import ARTIFACT, BUILD
from durable_node import ROOT, Drill, replicas, request, require, send, wait_for

SOURCE = "/v1/agent/project/workspace"
CHECK = "/v1/agent/checks/workspace/verify"
COMMAND = "test ! -e lifecycle-ran && test ! -e dist/app.js && bun test && " + BUILD


def exercise(args, work):
    verify(args.toolchain)
    d = Drill(work, args, profile="bun", runtime="bun", manifest=MANIFEST)
    source = work / "project"
    source.mkdir()
    for name in ("bun.lock", "package.json", "label.js", "label.test.js", "main.js"):
        shutil.copyfile(FIXTURE / name, source / name)
        (source / name).chmod(0o644)
    package = source / "package.json"
    package.write_text(json.dumps(dict(json.loads(package.read_bytes()), scripts={"postinstall": "touch lifecycle-ran"})))
    cache = {"layer": CACHE_ROOT, "package_sha256": digest(package), "lock_sha256": digest(source / "bun.lock")}
    config = work / "prepare.json"
    config.write_text(json.dumps(d.config))
    env = {"REGIONAL_GUEST_CONFIG": str(config)}
    prepared = subprocess.check_output([
        sys.executable, "-B", ROOT / "ops/prepare_bun_cache.py", source, args.toolchain.resolve(),
        "--tenant", "fixture", "--agent", "checks", "--worker", d.binary,
    ], env=env, cwd=work, text=True)
    require(json.loads(prepared) == [{"tenant": "fixture", "agent": "checks", "bun_cache": cache}],
            "unexpected cache pins")
    d.settings["REGIONAL_VERIFIERS"] = prepared
    d.report.update(cache=cache, serverSha256=digest(d.binary.with_name("regional-server")))
    results = d.report["calls"]

    def update(path, data):
        old = d.state("project")["workspace"]
        query = urlencode({"path": path, "base": old["digest"], "generation": old["generation"],
                           "id": f"edit-{old['generation']}"})
        with closing(HTTPConnection("127.0.0.1", d.port, timeout=10)) as conn:
            conn.request("PUT", SOURCE + "/files?" + query, data, {"Authorization": "Bearer " + d.token})
            response = conn.getresponse()
            require(response.status == 200, f"source edit failed {response.status}")
            return json.loads(response.read())["workspace"]

    def report(name):
        return request(d.port, CHECK + "?id=" + name, d.token)

    def submit(name, expected=200):
        head = d.state("project")["workspace"]["digest"]
        before = d.state("checks")["workspace"]
        query = urlencode({"id": name, "source": "project", "head": head, "base": before["digest"],
                           "generation": before["generation"]})
        body = json.dumps({"install": "bun-frozen", "command": COMMAND})
        reply = request(d.port, CHECK + "?" + query, d.token, body, expected)
        if expected != 200:
            require(d.state("checks")["workspace"] == before, "unsupported check changed workspace")
            return
        require(reply["verification"] == {"run_id": name, "source": "project", "head": head}
                and reply["workspace"]["generation"] == before["generation"] + 1, "wrong admission")
        request(d.port, CHECK + "?" + query, d.token, body, 409)
        require(report(name)["status"] == "pending" and not report(name)["ok"], "queued check passed")

    def finish(name, code, current=True):
        original = d.state("project")
        start = time.monotonic()
        peak = {}
        with d.worker() as worker:
            def done():
                for key, value in d.sample_usage().items():
                    peak[key] = round(max(peak.get(key, 0), value), 2)
                r = report(name)
                return r if r["status"] == "completed" else None
            r = wait_for("verification result", done, [("worker", worker)])
            elapsed = round((time.monotonic() - start) * 1000)
            claim, claimed = d.timings[name + ":1", "offline_claim"]
            publish, published = wait_for("publication", lambda: d.timings.get((name + ":1", "tree_result")),
                                          [("worker", worker)])
            idle = d.sample_usage()
            require(not idle.get("guests"), "guest still running after publication")
        require(r["source_current"] is current and r["ok"] is (code == 0 and current)
                and r["result"]["exit_code"] == code, f"unexpected {name} report {r}")
        require(d.state("project") == original, "check touched source")
        call = d.state("checks")["calls"][-1]
        require(call["offline"]["attempt"] == 1, "unexpected retry")
        output = r["output"]["digest"]
        text = r["result"]["text"]
        row = {"id": name, "head": r["verification"]["head"], "current": current,
               "ok": r["ok"], "exit": code, "output": output, "attempt": call["offline"]["attempt"],
               "image": call["offline"]["image_digest"], "elapsedMs": elapsed}
        row.update(peak=peak, idle={k: round(v, 2) for k, v in idle.items()},
                   startToClaimMs=round((claim - start) * 1000), claimMs=round((claimed - claim) * 1000),
                   executionMs=round((publish - claimed) * 1000), publishMs=round((published - publish) * 1000))
        for kind in ("guest", "staging"):
            prefix = "workspace " + kind + " "
            metrics = [json.loads(line[len(prefix):]) for line in d.log.read_text().splitlines()
                       if line.startswith(prefix)]
            require(len(metrics) == 1, f"unexpected {kind} count")
            row[kind] = metrics[0]
        if code == 0:
            require("4 pass" in text and "count 0" in text, f"missing test or build output {text}")
            bundle = d.read_file("checks", output, ARTIFACT)
            row["bundleSha256"] = hashlib.sha256(bundle).hexdigest()
            require(row["bundleSha256"] == "30a9c777a0618f0e21e45335e7f1aedf9d3641bbc16d266432db88609beaea22",
                    "bundle differs from prepared control")
        else:
            require("1 fail" in text and "zero" in text, f"unexpected test failure {text}")
            request(d.port, f"/v1/agent/checks/workspace/files?path={ARTIFACT}&head={output}", d.token, expected=404)
        results.append(row)
        return r

    with ExitStack() as storage:
        if args.backend == "log":
            d.settings.update(replicas(storage, work, d.binary.parent))
        with ExitStack() as first:
            d.owner(first, "first")
            d.import_project("project", source)
            d.upload("import-workspace", "agent/fixture/checks")
            submit("clean")
            first_report = finish("clean", 0)
            submit("stale")
            original = (source / "label.js").read_bytes()
            update("label.js", original.replace(b">= 0", b"> 0"))
            require(not report("clean")["ok"] and report("clean")["output"] is None, "stale success leaked")
            finish("stale", 0, current=False)
            submit("broken")
            finish("broken", 1)
            update("label.js", original)
            submit("repair")
        with ExitStack() as restarted:
            d.owner(restarted, "restarted")
            repaired = finish("repair", 0)
            require(repaired["output"]["digest"] == first_report["output"]["digest"], "repair changed build")
            submit("cancel")
            send(d.port, d.token, "/v1/agent/checks", "stop", {"op": "cancel", "run_id": "cancel"})
            cancelled = report("cancel")
            require(cancelled["status"] == "cancelled" and not cancelled["ok"]
                    and cancelled["output"] is None, "bad cancellation")
            update("node_modules/old.js", b"untrusted")
            submit("shadow", 422)
            # The install policy also rejects a different lock with clean paths.
            old = d.state("project")["workspace"]
            request(d.port, SOURCE + "/restore?" + urlencode({
                "base": old["digest"], "generation": old["generation"], "name": "initial", "id": "restore"
            }), d.token, b"")
            update("bun.lock", (source / "bun.lock").read_bytes() + b"\n")
            submit("drift", 422)
            require(not report("repair")["source_current"], "old build certified a changed lockfile")
            d.report.update(cancelled=True, changedLockRejected=True, existingModulesRejected=True,
                            sourceUnchangedByChecks=True)
    return d.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-verification-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
