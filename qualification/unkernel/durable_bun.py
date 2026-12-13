"""Test an offline Bun bundle, repair, cold rebuild and interrupted publication."""
import argparse
import hashlib
import json
import os
import shutil
import tempfile
from contextlib import ExitStack
from pathlib import Path

from bun_toolchain import FIXTURE, HERE, MANIFEST, PACKAGE, PIN, verify
from durable_node import (
    ROOT,
    Drill,
    damaged_inputs,
    interrupted,
    recover,
    replicas,
    require,
)
from node_startup import summarize_project_tests
from project import extract

# Strip elapsed times but check every test name, outcome, total and exit code.
TEST = r"""bun test >/tmp/result 2>&1
code=$?
sed -nE 's/^(\((pass|fail)\) [a-z]+).*/\1/p; /^ [0-9]+ (pass|fail)$/p' /tmp/result
exit "$code" """
PASS = "(pass) zero\n(pass) positive\n(pass) negative\n(pass) text\n 4 pass\n 0 fail\n"
FAIL = PASS.replace("(pass) zero", "(fail) zero").replace("4 pass", "3 pass").replace("0 fail", "1 fail")
BUILD = "bun build main.js --target=bun --outfile=dist/app.js >/tmp/build 2>&1 && bun dist/app.js"
ARTIFACT = "dist/app.js"
DEPENDENCY = "node_modules/is-number/index.js"
PROBE = """set -e
test "$(id -u)" = 1000
test ! -e /sys/class/net/eth0
test ! -e /tmp/previous
touch /tmp/previous
if (printf bad >> /opt/tool/bin/bun) 2>/dev/null; then exit 1; fi
bun -e 'console.log(process.platform, process.arch, Bun.version, require("is-number/package.json").version)'"""


def fixture(work, tools):
    layer = work / "dependencies"
    layer.mkdir()
    extract(tools / PACKAGE, layer / "is-number")
    for path in layer.rglob("*"):
        require(not path.is_symlink(), "unexpected dependency link")
        path.chmod(0o755 if path.is_dir() else 0o644)
    source = work / "source"
    source.mkdir()
    for name in ("package.json", "bun.lock", "label.js", "label.test.js", "main.js"):
        shutil.copyfile(FIXTURE / name, source / name)
        (source / name).chmod(0o644)
    return source, layer


def projects(drill, tools):
    source, layer = fixture(drill.work, tools)
    dependency = (layer / "is-number/index.js").read_bytes()
    shared = drill.upload("import-layer", "fixture", layer)
    require(shared["digest"] == PIN["fixture"]["node_modules_digest"], "dependency root changed")
    drill.report["layer"] = shared
    for name in ("demo", "peer"):
        drill.import_project(name, source, "node_modules", shared["digest"])
    shutil.rmtree(source)
    shutil.rmtree(layer)
    return dependency


def exercise(args, work):
    verify(args.toolchain)
    drill = Drill(work, args, profile="bun", runtime="bun", manifest=MANIFEST)
    original = (FIXTURE / "label.js").read_bytes()
    broken = original.replace(b">= 0", b"> 0")
    require(original != broken, "missing zero boundary")
    version = PIN["runtime"]["version"]
    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))
        with ExitStack() as first:
            drill.owner(first, "first")
            dependency = projects(drill, args.toolchain)
            with drill.worker():
                initial = drill.run("before", TEST, expected=PASS)
                drill.run("probe", PROBE, expected=f"linux arm64 {version} 7.0.0\n")
                edit = drill.run("edit", "sed -i 's/>= 0/> 0/' label.js", changes=[("label.js", "modified")])
                drill.check_file("demo", edit, "label.js", broken)
                drill.run("broken", "test ! -e /tmp/previous || exit 2\n" + TEST, expected=FAIL, code=1)
                fixed = drill.run("repair", "sed -i 's/> 0/>= 0/' label.js", changes=[("label.js", "modified")])
                require(fixed == initial, "repair changed the original root")
                drill.check_file("demo", fixed, "label.js", original)
                for label in ("fixed", "warm"):
                    drill.run(label, TEST, expected=PASS)
                build = drill.run("build", BUILD, changes=[(ARTIFACT, "added")], expected="count 0\n")
                data = drill.read_file("demo", build, ARTIFACT)
                drill.report["bundleSha256"] = hashlib.sha256(data).hexdigest()
                saved = {name: drill.state(name) for name in ("demo", "peer")}
        drill.tools = drill.tools.rename(work / "replacement")
        drill.config["bun_toolchain"] = str(drill.tools)
        with ExitStack() as cold:
            drill.owner(cold, "cold")
            for name, state in saved.items():
                require(drill.state(name) == state, "restart changed state")
            with drill.worker():
                require(drill.run("restart", TEST, expected=PASS) == build, "cold tests changed root")
                drill.check_file("demo", build, ARTIFACT, data)
                require(drill.run("rebuild", BUILD, expected="count 0\n") == build, "bundle changed")
                drill.check_file("demo", build, ARTIFACT, data)
                # Break the original module. The bundle must still execute without it.
                head = drill.run("private", "printf broken > " + DEPENDENCY + " && bun dist/app.js",
                                 changes=[(DEPENDENCY, "modified")], expected="count 0\n")
                drill.check_file("demo", head, DEPENDENCY, b"broken")
                peer = drill.run("peer", BUILD, name="peer", changes=[(ARTIFACT, "added")], expected="count 0\n")
                require(peer == build, "peer build changed")
                drill.check_file("peer", peer, DEPENDENCY, dependency)
            damaged_inputs(drill, "bun", "bun --version", version + "\n")
            append = r"""bun -e 'require("node:fs").appendFileSync("marker","once\n")'"""
            pending = interrupted(drill, "demo", "retry", append)
            mismatch = interrupted(drill, "peer", "mismatch",
                                   "test ! -e /opt/tool/bin/bun && echo private > marker", bun_toolchain=None)
            recover(drill, cold, DEPENDENCY, dependency, pending, {"peer": mismatch})
            drill.report["recovery"]["busyboxToBunRetry"] = "cancelled"
    summarize_project_tests(drill.report, PIN, passed=4)
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=HERE / "embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-durable-bun-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
