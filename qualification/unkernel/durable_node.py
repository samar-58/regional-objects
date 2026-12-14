"""Qualify an offline Node project against a real owner, worker and artifact store."""
import argparse
import ctypes
import json
import math
import os
import platform
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing, contextmanager
from http.client import HTTPConnection
from pathlib import Path
from statistics import median
from urllib.parse import urlencode

from node_toolchain import HERE, MANIFEST, PIN, digest, verify
from project import PROJECT, extract

ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "ops/demo"))
from guest_recovery import relay, replicas
from isolated_density import sample
from smoke import child, loopback_port, request, require, send, wait_for

PROTOCOL = "src/protocol.mjs"
PACKAGE = "node_modules/unkernel/package.json"
TEST = "node --test --test-reporter=tap test/protocol.test.mjs"
BUILD = "./build.mjs"
ARTIFACT = "dist/version.txt"
EXPECTED = f"unkernel {PIN['sdk']}\n".encode()
PROBE = """set -e
test "$PWD" = /work
test "$(id -u)" = 1000
test ! -e /sys/class/net/eth0
test ! -e /tmp/previous
touch /tmp/previous
test -x /opt/tool/bin/node
if touch /opt/tool/bin/new 2>/dev/null; then exit 20; fi
if (echo bad >> /opt/tool/bin/node) 2>/dev/null; then exit 21; fi
node -e 'const assert = require("node:assert/strict");
assert.equal(typeof require("unkernel").createKernel, "function");
const fs = require("node:fs");
const fd = fs.openSync("/opt/tool/bin/node", "r");
const size = fs.fstatSync(fd).size;
console.log(size);
for (const offset of [131067, size - 7, size, 0]) {
  const bytes = Buffer.alloc(16);
  const count = fs.readSync(fd, bytes, 0, bytes.length, offset);
  console.log(bytes.subarray(0, count).toString("hex"));
}
fs.closeSync(fd);
console.log([process.platform,process.arch,process.version,process.versions.modules,
  require("unkernel/package.json").version].join(" "))'"""


def probe_output(tools):
    size = PIN["node"]["size"]
    lines = [str(size)]
    with (tools / "node").open("rb") as image:
        for offset in (131067, size - 7, size, 0):
            image.seek(offset)
            lines.append(image.read(16).hex())
    lines.append(f"{PIN['platform']} {PIN['arch']} {PIN['node']['version']} {PIN['node']['modules']} {PIN['sdk']}")
    return "\n".join(lines) + "\n"


def fixture(work, tools):
    # Only the preparation command can fetch inputs. This drill can run with
    # the download cache absent. Import the same four files as project.mjs.
    verify(tools)
    source = work / "source"
    for name in ["package.json", "package-lock.json", PROTOCOL, "test/protocol.test.mjs"]:
        path = source / name
        path.parent.mkdir(exist_ok=True, parents=True)
        shutil.copyfile(PROJECT / name, path)
        path.chmod(0o644)
    layer = work / "layer"
    layer.mkdir()
    extract(tools / "unkernel.tgz", layer / "unkernel")
    skipped = []
    for path in sorted(layer.rglob("*")):
        require(not path.is_symlink(), "unexpected dependency symlink")
        if path.is_file() and path.stat().st_size > 8 << 20:
            require(digest(path) == PIN["kernel_sha256"], "unexpected oversized dependency")
            skipped.append(path.relative_to(layer).as_posix())
            path.unlink()
        else:
            path.chmod(0o755 if path.is_dir() or path.stat().st_mode & 0o111 else 0o644)
    require(skipped == PIN["fixture"]["skipped"], "unexpected skipped files")
    return source, layer


def agent(name):
    return f"/v1/agent/{name}"


def batch(run, command):
    return {"op": "run_tools", "run_id": run, "tools": [{"op": "exec", "command": command}]}


class Drill:
    def __init__(self, work, args, *, profile="node", runtime="node", manifest=MANIFEST):
        self.work = work
        self.binary = args.bin_dir.resolve() / "regional-worker"
        self.db = work / "artifacts.sqlite"
        self.db.touch()
        self.token, self.internal = secrets.token_hex(32), secrets.token_hex(32)
        self.settings = {
            "REGIONAL_BACKEND": args.backend, "REGIONAL_DB": str(work / "authority.sqlite"),
            "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": self.token, "external_tools": True}]),
            "REGIONAL_WORKER_TOKEN": self.internal, "REGIONAL_WORKSPACE_DB": str(self.db),
        }
        self.tools = work / "runtime"
        self.tools.mkdir()
        for name in [runtime, "debian.erofs"]:
            shutil.copyfile(args.toolchain / name, self.tools / name)
        self.config = {"embedded_v8": str(args.guest.resolve(strict=True)), "tenants": ["fixture"],
                       "workspace_db": str(self.db), profile + "_toolchain": str(self.tools)}
        self.lib = None
        if sys.platform == "darwin":
            self.lib = ctypes.CDLL("/usr/lib/libproc.dylib")
            self.config["macos_isolation"] = {"rss_limit_mib": 768}
        self.report = {"backend": args.backend, "calls": [], "manifestSha256": digest(manifest),
                       "guestSha256": digest(args.guest), "workerSha256": digest(self.binary),
                       "source": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
                       "branch": subprocess.check_output(["git", "branch", "--show-current"], cwd=ROOT, text=True).strip(),
                       "macosIsolation": self.config.get("macos_isolation"), "callsPerGuest": 1,
                       "machine": platform.machine(), "os": platform.platform(), "compiler": "tiered",
                       "arm64Jit": True, "skipped": json.loads(manifest.read_bytes()).get("fixture", {}).get("skipped", [])}

    def owner(self, stack, phase):
        self.port = loopback_port()
        env = dict(self.settings, REGIONAL_BIND=f"127.0.0.1:{self.port}",
                   REGIONAL_CACHE_DIR=str(self.work / phase))
        owner = stack.enter_context(child([self.binary.with_name("regional-server")], self.work, env=env))
        wait_for("owner", lambda: request(self.port, "/internal/v1/limits", self.internal), [("owner", owner)])

    def env(self, port=None, **options):
        config = self.work / "config.json"
        config.write_text(json.dumps(dict(self.config, **options)))
        return {"REGIONAL_RUNTIME_URL": f"http://127.0.0.1:{port or self.port}",
                "REGIONAL_WORKER_TOKEN": self.internal, "REGIONAL_GUEST_CONFIG": str(config),
                "REGIONAL_MODEL": "external", "REGIONAL_WORKERS": "1"}

    @contextmanager
    def worker(self, port=None, **options):
        self.log = self.work / "worker.log"
        with ExitStack() as stack:
            self.timings = {}
            if port is None:
                port = relay(stack, self.port, self.internal, {}, timings=self.timings)
                env = dict(self.env(port, **options), REGIONAL_WORKSPACE_METRICS="1")
            else:
                # Exercise the normal uninstrumented protocol at the crash boundary.
                env = self.env(port, **options)
            output = stack.enter_context(self.log.open("wb"))
            self.process = stack.enter_context(child([self.binary], self.work, output=output, env=env))
            self.cold = True
            yield self.process

    def state(self, name):
        return request(self.port, agent(name), self.token)

    def sample_usage(self):
        return sample(self.lib, self.process.pid) if self.lib else {}

    def upload(self, *args):
        return json.loads(subprocess.check_output([self.binary, *args], env=self.env(), cwd=self.work))

    def import_project(self, name, project, layer_name=None, digest=None, *, tenant="fixture"):
        require((layer_name is None) == (digest is None), "expected both layer name and digest")
        flags = [] if layer_name is None else ["--layer", layer_name, digest]
        imported = self.upload("import-workspace", f"agent/{tenant}/{name}", project, *flags)
        # Enable version history so each subsequent diff can pin both roots.
        head = imported["workspace"]
        url = agent(name) + "/workspace/checkpoints?" + urlencode({
            "id": "initial", "name": "initial", "base": head["digest"], "generation": head["generation"]})
        require(request(self.port, url, self.token, b"")["workspace"] == head, "checkpoint changed root")
        self.report[name] = imported

    def import_projects(self, source, layer, *, recovery=False):
        shared = self.upload("import-layer", "fixture", layer)
        require(shared["digest"] == PIN["fixture"]["node_modules_digest"], f"dependency layer changed: {shared}")
        self.report["layer"] = shared
        peer = self.work / "peer"
        peer.mkdir()
        shutil.copy(HERE / "fixtures/build.mjs", peer)
        projects = [("demo", source), ("peer", peer)]
        if recovery:
            projects.append(("rollback", peer))
        for name, project in projects:
            self.import_project(name, project, "node_modules", shared["digest"])
        shutil.rmtree(source)
        shutil.rmtree(peer)
        shutil.rmtree(layer)

    def read_file(self, name, head, path):
        url = agent(name) + "/workspace/files?" + urlencode({"head": head, "path": path})
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=5)) as conn:
            conn.request("GET", url, headers={"Authorization": "Bearer " + self.token})
            response = conn.getresponse()
            require(response.status == 200 and response.getheader("x-workspace-root") == head,
                    f"incorrect published root for {name}/{path}")
            return response.read()

    def check_file(self, name, head, path, expected):
        require(self.read_file(name, head, path) == expected, f"incorrect published bytes for {name}/{path}")

    def diff(self, name, before, after, changes):
        url = agent(name) + "/workspace/diff?" + urlencode({"base": before, "head": after})
        result = request(self.port, url, self.token)
        require(result["next"] is None and result["base"] == before and result["head"] == after
                and [(f["path"], f["status"]) for f in result["changes"]] == changes,
                f"unexpected diff: {result}")
        require((before != after) == bool(changes), "unexpected digest change")
        return result["changes"]

    def run(self, run, command, *, name="demo", code=0, changes=(), expected="", tests=None):
        previous = self.state(name)["workspace"]
        offset = self.log.stat().st_size
        start = time.monotonic()
        receipt = send(self.port, self.token, agent(name), run, batch(run, command))
        admitted = time.monotonic()
        peaks = {}
        while True:
            require(self.process.poll() is None and time.monotonic() - start < 40,
                    f"stalled {run}: {self.log.read_text()}")
            for key, value in self.sample_usage().items():
                peaks[key] = round(max(peaks.get(key, 0), value), 2)
            state = self.state(name)
            call = state["calls"][-1]
            if state["runs"][-1]["status"] != "active":
                break
            time.sleep(0.075)
        end = time.monotonic()
        require(call["run_id"] == run and call["status"] == "completed" and not state["files"]
                and call["offline"]["attempt"] == 1 and call["offline"]["base"] == previous,
                f"unexpected call: {call}")
        require(send(self.port, self.token, agent(name), run, batch(run, command)) == receipt,
                "admission replay changed")
        result = call["result"]
        text = result["text"]
        require(result["exit_code"] == code and result["ok"] == (code == 0),
                f"{run}: {result} {self.log.read_text()}")
        if tests is not None:
            lines = text.splitlines()
            failures = [line for line in lines if line.startswith("not ok ")]
            require("# tests 6" in lines and f"# pass {tests}" in lines and f"# fail {6-tests}" in lines
                    and failures == (["not ok 4 - file limits and traversal fail closed"] if tests == 5 else []),
                    f"wrong TAP result: {text}")
        else:
            require(text == expected, f"{run}: {text!r}")
        head = state["workspace"]
        require(head["generation"] == previous["generation"] + 1, "expected one publication")
        delta = self.diff(name, previous["digest"], head["digest"], list(changes))
        row = {"run": run, "project": name, "coldWorker": self.cold, "exit": code, "attempt": 1,
               "root": head, "diff": delta, "wallMs": round((end - start) * 1000),
               "admissionMs": round((admitted - start) * 1000), "peak": peaks}
        claim, claimed = self.timings[call["call_id"], "offline_claim"]
        publish, published = wait_for("publication receipt", lambda: self.timings.get((call["call_id"], "tree_result")),
                                      [("worker", self.process)])
        row.update(queueMs=round((claim - admitted) * 1000), claimMs=round((claimed - claim) * 1000),
                   executionMs=round((publish - claimed) * 1000), publishMs=round((published - publish) * 1000))
        if tests is not None:
            row["passed"] = tests
        for line in self.log.read_bytes()[offset:].decode().splitlines():
            for kind in ("staging", "guest"):
                prefix = f"workspace {kind} "
                if line.startswith(prefix):
                    require(kind not in row, "duplicate metrics")
                    row[kind] = json.loads(line.removeprefix(prefix))
        if code != 125:
            require("staging" in row and "guest" in row, "missing metrics")
        self.report["calls"].append(row)
        self.cold = False
        image = self.report.setdefault("image", call["offline"]["image_digest"])
        require(image == call["offline"]["image_digest"], "execution identity changed")
        print(f"{run} exit {code} in {row['wallMs']} ms", file=sys.stderr, flush=True)
        return head["digest"]


def interrupted(drill, name, run, command, *, cancel=False, **options):
    before = drill.state(name)["workspace"]
    call = run + ":1"
    held = {}
    with ExitStack() as stack:
        proxy = relay(stack, drill.port, drill.internal, held, private_call=call)
        send(drill.port, drill.token, agent(name), run, batch(run, command))
        with drill.worker(proxy, **options) as worker:
            wait_for("staged private edit", lambda: call in held, [("worker", worker)])
            path, body, _ = held[call]
            cmd = json.loads(body)["command"]
            require(cmd["base"] == before and cmd["digest"] != before["digest"]
                    and cmd["attempt"] == 1 and cmd["result"]["exit_code"] == 0, f"missing edit: {cmd}")
            if cancel:
                send(drill.port, drill.token, agent(name), "stop", {"op": "cancel", "run_id": run})
        require(worker.returncode == -signal.SIGKILL, "worker survived interruption")
    state = drill.state(name)
    require(state["workspace"] == before and state["calls"][-1]["status"] == ("cancelled" if cancel else "started"),
            "private edit visible after interruption")
    return path, body


def stale(drill, name, message):
    path, body = message
    before = drill.state(name)
    response = request(drill.port, path, drill.internal, body)
    require(response["fresh"] and response["receipt"]["reply"]["accepted"] is False
            and drill.state(name) == before, "late publication changed state")


def damaged_inputs(drill, runtime, version_command, expected):
    # Cancel after a real private stage. Corrupt only that unreachable blob,
    # then retry the same write as a new call to exercise verified deduplication.
    staged = "printf unpublished > hidden"
    cancelled = interrupted(drill, "demo", "cancel", staged, cancel=True)
    stale(drill, "demo", cancelled)
    with closing(sqlite3.connect(drill.db)) as db, db:
        changed = db.execute("UPDATE workspace_artifacts SET body=? WHERE scope=? AND body=?",
                             (b"bad", "agent/fixture/demo", b"unpublished")).rowcount
        require(changed == 1, "missing private artifact")
    with drill.worker():
        drill.run("corrupt", staged, code=125, expected="workspace staging failed")
        # Change one byte after worker startup. Even an equal-size replacement
        # must be rejected before the shell sees the command.
        for filename in (runtime, "debian.erofs"):
            with (drill.tools / filename).open("r+b", buffering=0) as image:
                first = image.read(1)
                image.seek(0)
                image.write(bytes([first[0] ^ 1]))
                drill.run("tampered-" + filename.split(".")[0], "echo unexpected > bad", code=125,
                          expected="guest rejected workspace or command")
                image.seek(0)
                image.write(first)
        drill.run("restored", version_command, expected=expected)


def recover(drill, stack, package_path, package, pending, mismatches):
    old = {name: drill.state(name) for name in ("demo", *mismatches)}
    image = drill.report["image"]
    images = {name: state["calls"][-1]["offline"]["image_digest"] for name, state in old.items()}
    require(images["demo"] == image and len(set(images.values())) == len(old), "missing profile change")
    stack.close()
    with ExitStack() as recovery:
        drill.owner(recovery, "recovery")
        for name, state in old.items():
            require(drill.state(name) == state, "private edit became visible on takeover")
        with drill.worker() as replacement:
            deadline = time.monotonic() + 65
            for name in old:
                while (state := drill.state(name))["calls"][-1]["status"] == "started" or (
                        name == "demo" and state["runs"][-1]["status"] == "active"):
                    require(time.monotonic() < deadline and replacement.poll() is None, "recovery stalled")
                    time.sleep(0.25)
                call = state["calls"][-1]
                head = state["workspace"]
                before = old[name]["workspace"]
                if name == "demo":
                    require(call["offline"]["attempt"] == 2 and call["result"]["exit_code"] == 0
                            and head["generation"] == before["generation"] + 1, "expected exactly one retry")
                    drill.diff(name, before["digest"], head["digest"], [("marker", "added")])
                    drill.check_file(name, head["digest"], "marker", b"once\n")
                    stale(drill, name, pending)
                else:
                    # Wait through multiple discovery passes with only an
                    # incompatible worker. The original retry stays ready.
                    time.sleep(1.5)
                    require(replacement.poll() is None and drill.state(name) == state
                            and state["runs"][-1]["status"] == "active" and call["status"] == "pending"
                            and call["offline"] == old[name]["calls"][-1]["offline"] and head == before,
                            "changed image consumed retry")
                    drill.check_file(name, head["digest"], package_path, package)
                    stale(drill, name, mismatches[name])
                    send(drill.port, drill.token, agent(name), "stop-waiting",
                         {"op": "cancel", "run_id": call["run_id"]})
                    require(drill.state(name)["runs"][-1]["status"] == "cancelled", "client cancel failed")
            drill.report["recovery"] = {
                "retryAttempts": 2, "publishedAppends": 1, "lateResultsRejected": 2 + len(mismatches),
                "busyboxImage": images["peer"], "sharedDependencyUnchanged": True,
            }
            if drill.lib:
                idle = sample(drill.lib, replacement.pid)
                require(idle["guests"] == 0, "idle guest remained")
                drill.report["idle"] = {k: round(v, 2) for k, v in idle.items()}


def failures(drill, stack, package):
    damaged_inputs(drill, "node", "node --version", PIN["node"]["version"] + "\n")
    # Start the three runs under distinct fingerprints. Only the first can
    # resume on the replacement worker. Let the real 35 s alarms expire.
    append = """node -e 'require("node:fs").appendFileSync("marker","once\\n")'"""
    pending = interrupted(drill, "demo", "retry", append)
    mismatches = {
        "peer": interrupted(drill, "peer", "mismatch",
                            "test ! -e /opt/tool/bin/node && echo private > marker", node_toolchain=None),
        "rollback": interrupted(drill, "rollback", "eager",
                                "node --version > marker", eager_node_images=True),
    }
    eager = drill.state("rollback")["calls"][-1]["offline"]["image_digest"]
    recover(drill, stack, PACKAGE, package, pending, mismatches)
    drill.report["recovery"].update(eagerImage=eager, eagerToBlocksRetry="pending", busyboxToNodeRetry="pending")


def exercise(args, work):
    source, layer = fixture(work, args.toolchain)
    original = (source / PROTOCOL).read_bytes()
    broken = original.replace(b"maxFiles: 64,", b"maxFiles: 63,")
    require(broken != original, "fixture no longer exercises the boundary")
    package = (layer / "unkernel/package.json").read_bytes()
    drill = Drill(work, args)
    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))
        with ExitStack() as first:
            drill.owner(first, "first")
            drill.import_projects(source, layer, recovery=True)
            with drill.worker():
                initial = drill.run("before", TEST, tests=6)
                drill.run("lookup", PROBE, expected=probe_output(args.toolchain))
                head = drill.run("edit", "sed -i 's/maxFiles: 64,/maxFiles: 63,/' " + PROTOCOL,
                                 changes=[(PROTOCOL, "modified")])
                drill.check_file("demo", head, PROTOCOL, broken)
                drill.run("broken", "test ! -e /tmp/previous && " + TEST, code=1, tests=5)
                head = drill.run("repair", "sed -i 's/maxFiles: 63,/maxFiles: 64,/' " + PROTOCOL,
                                 changes=[(PROTOCOL, "modified")])
                drill.check_file("demo", head, PROTOCOL, original)
                require(head == initial, "repair failed to restore original root")
                drill.run("fixed", TEST, tests=6)
                drill.run("warm", TEST, tests=6)
                build = drill.run("build", BUILD, name="peer", changes=[(ARTIFACT, "added")])
                drill.check_file("peer", build, ARTIFACT, EXPECTED)
                saved = {name: drill.state(name) for name in ("demo", "peer")}
        # The replacement worker has a different installation path and no
        # original source, prepared dependency directory or warm worker cache.
        drill.tools = drill.tools.rename(work / "replacement")
        drill.config["node_toolchain"] = str(drill.tools)
        with ExitStack() as cold:
            drill.owner(cold, "cold")
            for name, state in saved.items():
                require(drill.state(name) == state, "restart changed published state")
            with drill.worker():
                require(drill.run("restart", TEST, tests=6) == initial, "cold rerun changed root")
                drill.check_file("peer", build, ARTIFACT, EXPECTED)
                require(drill.run("rebuild", BUILD, name="peer") == build, "rebuild changed bytes")
                head = drill.run("private", "printf private > " + PACKAGE, changes=[(PACKAGE, "modified")])
                drill.check_file("demo", head, PACKAGE, b"private")
                drill.check_file("peer", build, PACKAGE, package)
                drill.run("peer", BUILD, name="peer")
            failures(drill, cold, package)
    for cold in [True, False]:
        times = [r["wallMs"] for r in drill.report["calls"] if r["coldWorker"] == cold and r.get("passed") == 6]
        drill.report["coldWorker" if cold else "warmWorker"] = {
            "successfulTestRuns": len(times), "medianMs": median(times),
            "p95Ms": sorted(times)[math.ceil(len(times) * .95) - 1]}
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-durable-node-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
