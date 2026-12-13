"""Run the locked Python fixture against a real worker, then recover interrupted calls."""
import argparse
from contextlib import ExitStack
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import tempfile
from zipfile import ZipFile

from durable_node import Drill, ROOT, damaged_inputs, interrupted, recover, replicas, require
from node_startup import summarize
from python_toolchain import FIXTURE, HERE, MANIFEST, PIN, RUNTIME, WHEEL, verify

PACKAGE = "vendor/" + WHEEL
TEST = "python3 -B check_catalog.py"
BUILD = "python3 -B catalog.py && python3 -B dist/catalog.pyz"
ARTIFACT = "dist/catalog.pyz"
PROBE = """set -e
test "$PWD" = /work
test "$(id -u)" = 1000
test ! -e /sys/class/net/eth0
test ! -e /tmp/previous
touch /tmp/previous
if touch /opt/tool/bin/new 2>/dev/null; then exit 20; fi
if (echo bad >> /opt/tool/lib/python3.13/os.py) 2>/dev/null; then exit 21; fi
ln -s catalog.py link.py
cmp catalog.py link.py
rm link.py
python3 -B -c 'import sys, sqlite3, ssl, os
assert sys.prefix == "/opt/tool" and sys.executable == "/opt/tool/bin/python3"
assert sqlite3.connect(":memory:").execute("select 42").fetchone() == (42,)
assert ssl.OPENSSL_VERSION.startswith("OpenSSL ")
print(sys.platform, os.uname().machine, sys.version.split()[0], sys.implementation.cache_tag)'"""


def projects(drill, tools):
    layer = drill.work / "layer"
    layer.mkdir()
    shutil.copyfile(tools / WHEEL, layer / WHEEL)
    (layer / WHEEL).chmod(0o644)
    shared = drill.upload("import-layer", "fixture", layer)
    require(shared["digest"] == PIN["fixture"]["vendor_digest"], "wheel layer changed")
    drill.report["layer"] = shared
    source = drill.work / "source"
    source.mkdir()
    for name in ("catalog.py", "check_catalog.py", "requirements.lock"):
        shutil.copyfile(FIXTURE / name, source / name)
        (source / name).chmod(0o644)
    for name in ("demo", "peer"):
        drill.import_project(name, source, "vendor", shared["digest"])
    shutil.rmtree(source)
    shutil.rmtree(layer)


def exercise(args, work):
    verify(args.toolchain)
    drill = Drill(work, args, profile="python", runtime=RUNTIME, manifest=MANIFEST)
    original = (FIXTURE / "catalog.py").read_bytes()
    broken = original.replace(b"if not v.is_prerelease", b"if True")
    require(broken != original, "fixture no longer exercises the prerelease filter")
    wheel = (args.toolchain / WHEEL).read_bytes()
    version = PIN["runtime"]["version"]
    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))
        with ExitStack() as first:
            drill.owner(first, "first")
            projects(drill, args.toolchain)
            with drill.worker():
                initial = drill.run("before", TEST, expected="3 tests []\n")
                drill.run("probe", PROBE, expected=f"linux aarch64 {version} cpython-313\n")
                head = drill.run("edit", "sed -i 's/if not v.is_prerelease/if True/' catalog.py",
                                 changes=[("catalog.py", "modified")])
                drill.check_file("demo", head, "catalog.py", broken)
                drill.run("broken", "test ! -e /tmp/previous && " + TEST, code=1,
                          expected="3 tests ['test_prerelease']\n")
                head = drill.run("repair", "sed -i 's/if True/if not v.is_prerelease/' catalog.py",
                                 changes=[("catalog.py", "modified")])
                require(head == initial, "repair changed the root")
                drill.check_file("demo", head, "catalog.py", original)
                for label in ("fixed", "warm"):
                    drill.run(label, TEST, expected="3 tests []\n")
                build = drill.run("build", BUILD, changes=[(ARTIFACT, "added")], expected="release 1.10\n")
                data = drill.read_file("demo", build, ARTIFACT)
                with ZipFile(io.BytesIO(data)) as archive:
                    require(archive.namelist() == ["__main__.py"] and
                            archive.read("__main__.py") == b"print('release 1.10')\n", "wrong archive")
                drill.report["archiveSha256"] = hashlib.sha256(data).hexdigest()
                saved = {name: drill.state(name) for name in ("demo", "peer")}

        drill.tools = drill.tools.rename(work / "replacement")
        drill.config["python_toolchain"] = str(drill.tools)
        with ExitStack() as cold:
            drill.owner(cold, "cold")
            for name, state in saved.items():
                require(drill.state(name) == state, "restart changed published state")
            with drill.worker():
                require(drill.run("restart", TEST, expected="3 tests []\n") == build, "cold rerun changed root")
                drill.check_file("demo", build, ARTIFACT, data)
                require(drill.run("rebuild", BUILD, expected="release 1.10\n") == build, "archive changed")
                drill.check_file("demo", build, ARTIFACT, data)
                head = drill.run("private", "printf broken > " + PACKAGE, changes=[(PACKAGE, "modified")])
                drill.check_file("demo", head, PACKAGE, b"broken")
                drill.run("wrong-wheel", "python3 -B catalog.py", code=1, expected="wheel does not match lock\n")
                peer = drill.run("peer", BUILD, name="peer", changes=[(ARTIFACT, "added")], expected="release 1.10\n")
                require(peer == build, "peer build changed")
                drill.check_file("peer", peer, PACKAGE, wheel)
            damaged_inputs(drill, RUNTIME, "python3 --version", f"Python {version}\n")
            append = """python3 -B -c 'with open("marker", "a") as file: print("once", file=file)'"""
            pending = interrupted(drill, "demo", "retry", append)
            mismatch = interrupted(drill, "peer", "mismatch",
                                   "test ! -e /opt/tool/bin/python3 && echo private > marker", python_toolchain=None)
            recover(drill, cold, PACKAGE, wheel, pending, {"peer": mismatch})
            drill.report["recovery"]["busyboxToPythonRetry"] = "cancelled"

    for cold in (True, False):
        tests = [row for row in drill.report["calls"] if row["coldWorker"] == cold
                 and row["run"] in ("before", "fixed", "warm", "restart")]
        require(len(tests) == 2, "missing successful test samples")
        for row in tests:
            row["passed"] = 3
            size = PIN["runtime"]["size"] + PIN["debian"]["size"]
            require(row["guest"]["indexedBytes"] == (size if cold else 0)
                    and 0 < row["guest"]["imageBytes"] < size, "unexpected image reads")
        drill.report["coldWorker" if cold else "warmWorker"] = summarize(
            [{**row, **row["guest"], **row["peak"]} for row in tests])
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=HERE / "embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-durable-python-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
