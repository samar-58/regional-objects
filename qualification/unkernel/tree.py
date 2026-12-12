"""Cold project recovery through real offline claims. Fixed trusted fixture only."""
import argparse
import base64
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

from project import HERE, NODE, PROJECT, SDK, extract, prepare

sys.path.insert(0, str(HERE.parents[1] / "ops/demo"))
from guest_recovery import replicas
from smoke import AGENT, ROOT, SmokeError, child, loopback_port, request, require, send, wait_for

SOURCE = "src/protocol.mjs"
FILES = ("package.json", "package-lock.json", SOURCE, "test/protocol.test.mjs")
TEST = "node --test --test-reporter=tap test/protocol.test.mjs"
STAGES = [
    ("break", 6, TEST + " && sed -i 's/maxFiles: 64,/maxFiles: 63,/' src/protocol.mjs"),
    ("repair", 5, TEST + "; status=$?; sed -i 's/maxFiles: 63,/maxFiles: 64,/' src/protocol.mjs && exit $status"),
    ("verify", 6, TEST),
]


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


class Tree:
    """A single trusted writer with one private, temporary tenant directory."""
    def __init__(self, directory):
        self.directory = directory
        self.written = self.read = self.created = 0

    def get(self, key):
        require(len(key) == 64 and all(c in "0123456789abcdef" for c in key), "invalid digest")
        data = (self.directory / key).read_bytes()
        require(digest(data) == key, "corrupt artifact")
        self.read += len(data)
        return data

    def put(self, data):
        key = digest(data)
        path = self.directory / key
        if path.exists():
            require(self.get(key) == data, "artifact mismatch")
        else:
            with path.open("xb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            self.written += len(data)
            self.created += 1
        return key

    def store(self, files):
        folders = {}
        for path, data in files.items():
            folder, _, name = path.rpartition("/")
            folders.setdefault(folder, {})[name] = ["file", self.put(data)]
        root = folders.pop("")
        for name, entries in folders.items():
            root[name] = ["directory", self.put(encode(entries))]
        return self.put(encode(root))

    def load(self, key):
        files = {}
        for name, (kind, ref) in json.loads(self.get(key)).items():
            if kind == "directory":
                for leaf, (entry, child_key) in json.loads(self.get(ref)).items():
                    require(entry == "file", "unexpected subtree")
                    files[name + "/" + leaf] = self.get(child_key)
            else:
                require(kind == "file", "unexpected entry")
                files[name] = self.get(ref)
        require(set(files) == set(FILES), "unexpected project manifest")
        return files


@contextmanager
def owner(work, binary, tenant, worker, backend):
    port = loopback_port()
    with child([binary], work, env={
        **backend, "REGIONAL_CACHE_DIR": str(work / secrets.token_hex(8)),
        "REGIONAL_BIND": f"127.0.0.1:{port}", "REGIONAL_DB": str(work / "state.sqlite"),
        "REGIONAL_CREDENTIALS": json.dumps([{"tenant": "fixture", "token": tenant, "external_tools": True}]),
        "REGIONAL_WORKER_TOKEN": worker,
    }) as process:
        wait_for("owner", lambda: request(port, "/internal/v1/limits", worker), [("owner", process)])

        def publish(event_id, command):
            response = request(port, "/internal/v1/objects/agent/fixture/demo/send", worker,
                               json.dumps({"event_id": event_id, "command": command}))
            require(response["fresh"], "unexpected receipt replay")
            return response["receipt"]["reply"]

        yield port, publish


def guest(root, distro, files, command):
    inputs = [HERE / "tree.mjs", root, distro]
    result = subprocess.run([
        shutil.which("node"), "--experimental-wasm-jspi", "--disable-warning=ExperimentalWarning",
        "--permission", "--max-old-space-size=192",
        *(f"--allow-fs-read={path}" for path in inputs),
        HERE / "tree.mjs", root, distro,
    ], env={}, input=encode({"command": command, "files": {
        name: base64.b64encode(data).decode() for name, data in files.items()
    }}), stdout=subprocess.PIPE, check=True, timeout=30)
    return json.loads(result.stdout)


def drill(work, cache, binary, backend):
    root = work / "immutable"
    root.mkdir()
    extract(cache / "node.tar.xz", root / "tools", f"{NODE}/bin/node")
    extract(cache / "candidate.tgz", root / "candidate")
    (root / "dependencies").mkdir()
    extract(cache / "unkernel.tgz", root / "dependencies/unkernel")
    version, distro_hash = SDK["candidate"]
    distro = cache / (version.split("-")[-1] + ".erofs")
    image = digest(encode([version, distro_hash, NODE, "64MiB-no-jit",
                          digest((HERE / "tree.mjs").read_bytes()),
                          digest((PROJECT / "package-lock.json").read_bytes())]))
    tenant, worker = secrets.token_hex(32), secrets.token_hex(32)
    directory = work / "fixture"
    directory.mkdir()
    store = Tree(directory)
    initial = store.store({name: (PROJECT / name).read_bytes() for name in FILES})
    report = {"backend": backend["REGIONAL_BACKEND"], "sdk": version, "initialRoot": initial, "initialBytes": store.written, "stages": []}
    with owner(work, binary, tenant, worker, backend) as (port, publish):
        tools = [{"op": "write_file", "path": "tree", "content": "0:" + initial}]
        tools.extend({"op": "exec", "command": cmd} for _, _, cmd in STAGES)
        send(port, tenant, AGENT, "start", {"op": "run_tools", "run_id": "project", "tools": tools})
        require(publish("import", {"op": "claim", "call_id": "project:1"})["claimed"], "import failed")

    for generation, (label, expected, command) in enumerate(STAGES):
        with owner(work, binary, tenant, worker, backend) as (port, publish):
            state = request(port, AGENT, tenant)
            previous = state["files"]["tree"]
            number, key = previous.split(":")
            require(int(number) == generation, "wrong project generation")
            store = Tree(directory)
            files = store.load(key)
            read_bytes = store.read
            call = f"project:{generation + 2}"
            claim = publish(label, {"op": "offline_claim", "call_id": call, "previous_attempt": 0,
                                    "image_digest": image, "now": int(time.time())})
            pin = claim["offline"]
            framed = b"".join(len(s).to_bytes(8, "big") + s for s in (b"tree", previous.encode()))
            require(claim["claimed"] and claim["command"] == command and pin["image_digest"] == image
                    and pin["base_digest"] == digest(framed), "claim mismatch")
            result = guest(root, distro, files, command)
            require(result["passed"] == expected and result["exitCode"] == int(expected == 5), "wrong tests")
            expected_paths = set() if label == "verify" else {SOURCE}
            require(set(result["changes"]) == expected_paths, "unexpected edit")
            for name, text in result["changes"].items():
                files[name] = base64.b64decode(text, validate=True)
            next_root = store.store(files)
            require((next_root != initial) == (label == "break"), "unexpected root")
            require(store.created == (3 if label == "break" else 0), "unexpected blob writes")
            changes = {"tree": f"{generation + 1}:{next_root}"} if expected_paths else {}
            completion = {"op": "workspace_result", "call_id": call, "attempt": pin["attempt"],
                          "base_digest": pin["base_digest"], "changes": changes,
                          "text": f"{expected}/6 tests passed", "exit_code": result["exitCode"]}
            require(publish(label + "-result", completion)["accepted"], "result rejected")
            report["stages"].append({"stage": label, "passed": result["passed"], "root": next_root,
                "projectBytesRead": read_bytes, "dedupCheckBytesRead": store.read - read_bytes,
                "dependencyBytesRead": result["dependencyBytesRead"],
                "newArtifacts": store.created, "artifactBytesWritten": store.written,
                "resultCommandBytes": len(encode(completion))})

    with owner(work, binary, tenant, worker, backend) as (port, _):
        state = request(port, AGENT, tenant)
        require(state["files"] == {"tree": "2:" + initial} and state["runs"][0]["status"] == "completed",
                "final cold restore failed")
    # Verify that substituted bytes are rejected before another mount.
    (directory / initial).write_bytes(b"corrupt")
    try:
        Tree(directory).load(initial)
    except SmokeError as error:
        require(str(error) == "corrupt artifact", "unexpected validation error")
    else:
        raise AssertionError("corrupt root was accepted")
    report["corruptionRejected"] = True
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "ro-unkernel-tools")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--server", type=Path, default=ROOT / "target/debug/regional-server")
    args = parser.parse_args()
    cache = args.cache.resolve()
    prepare(cache, ["candidate"], args.offline)
    with tempfile.TemporaryDirectory(prefix="ro-project-") as tmp, ExitStack() as storage:
        work = Path(tmp).resolve()
        binary = args.server.resolve()
        settings = {"REGIONAL_BACKEND": args.backend}
        if args.backend == "log":
            settings.update(replicas(storage, work, binary.parent))
        print(json.dumps(drill(work, cache, binary, settings), indent=2))
