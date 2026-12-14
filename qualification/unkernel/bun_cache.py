"""Compare a prepared Bun dependency with frozen installs from a tenant cache."""
import argparse
import hashlib
import json
import os
import sqlite3
import subprocess
import tempfile
from contextlib import ExitStack, closing
from pathlib import Path

from bun_toolchain import MANIFEST, PACKAGE, PIN, digest, verify
from durable_bun import ARTIFACT, BUILD, PASS, TEST, fixture
from durable_node import ROOT, Drill, replicas, require, sample
from node_startup import summarize

CACHE = ".bun-cache"
# Bun 1.3.1's unpacked npm cache layout for this one pinned lockfile.
CACHE_ROOT = "259fe0c9a9b1e786d816787f4c0e830c5d4ec969c90c22b5d361de6686802d98"
MEMBERS = ("LICENSE", "README.md", "index.js", "package.json")
ADDED = [("node_modules/is-number/" + name, "added") for name in MEMBERS]
INSTALL = ("bun install --frozen-lockfile --ignore-scripts --backend=copyfile "
           "--cache-dir /work/.bun-cache --registry=http://127.0.0.1:1 --silent")


def install_command(source, entry, files):
    # A frozen lock alone cannot authenticate the contents of an unpacked cache.
    # Only emit paths from the pinned fixture. Check even a no-op reinstall.
    checks = [f"{digest(source / name)}  {name}" for name in ("bun.lock", "package.json")]
    checks.extend(f"{hashlib.sha256(data).hexdigest()}  {entry}/{name}" for name, data in files.items())
    expected = "\n".join(checks)
    return f"""set -e
test "$(ls /sys/class/net)" = lo
reject() {{ echo 'invalid offline inputs'; exit 42; }}
test "$(find {CACHE} | wc -l)" -eq {len(files) + 2} || reject
test -z "$(find {CACHE} -type l)" || reject
sha256sum -c --status 2>/dev/null <<'HASHES' || reject
{expected}
HASHES
{INSTALL}
test ! -e lifecycle-ran"""


def tenant_check(drill, source, layer, shared):
    # Grant the CLI access to the target tenant in both cases. Only the
    # presence of the same cache in that tenant's namespace should differ.
    env = drill.env(tenants=["other"])
    command = [drill.binary, "import-workspace", "agent/other/demo", source, "--layer", CACHE, shared]
    denied = subprocess.run(command, cwd=drill.work, env=env, capture_output=True, text=True, check=False)
    require(denied.returncode == 1 and denied.stderr.strip() == "EIO" and not denied.stdout,
            "other tenant could resolve the cache or import failed for a different reason")
    own = json.loads(subprocess.check_output([drill.binary, "import-layer", "other", layer],
                                             cwd=drill.work, env=env))
    require(own["digest"] == shared, "tenant control used different package bytes")
    allowed = json.loads(subprocess.check_output(command, cwd=drill.work, env=env))
    require(allowed["workspace"] == drill.report["cached"]["workspace"], "tenant control import changed")
    drill.report["otherTenant"] = {"beforeImport": "EIO", "afterImport": allowed["workspace"],
                                   "standaloneLayer": own}


def prepare(drill, tools, projects):
    source, layer = fixture(drill.work, tools)
    prepared = drill.upload("import-layer", "fixture", layer)
    require(prepared["digest"] == PIN["fixture"]["node_modules_digest"], "wrong prepared dependency")
    drill.import_project("prepared", source, "node_modules", prepared["digest"])
    package = source / "package.json"
    manifest = json.loads(package.read_bytes())
    version = manifest["dependencies"]["is-number"]
    spec = f"is-number@{version}"
    # verify() has already checked the exact lockfile and archive hashes.
    locked = json.dumps([spec, "", {}, PIN["fixture"]["integrity"]])
    require(locked in (source / "bun.lock").read_text(), "dependency differs from lockfile")
    directory = (layer / "is-number").rename(layer / (spec + "@@@1"))
    entry = f"{CACHE}/{directory.name}"
    files = {name: (directory / name).read_bytes() for name in MEMBERS}
    cached = drill.upload("import-layer", "fixture", layer)
    require(cached["digest"] == CACHE_ROOT, "unexpected cache contents or modes")
    drill.report.update(preparedLayer=prepared, cacheLayer=cached, cacheEntry=entry,
                        archiveBytes=(tools / PACKAGE).stat().st_size,
                        unpackedBytes=sum(map(len, files.values())), install=INSTALL)
    for name in (*projects, "damaged", "drift"):
        drill.import_project(name, source, CACHE, CACHE_ROOT)
        require(drill.report[name]["workspace"] == drill.report["cached"]["workspace"],
                "different initial package cache or source")
    tenant_check(drill, source, layer, CACHE_ROOT)
    empty = drill.work / "empty"
    empty.mkdir()
    missing = drill.upload("import-layer", "fixture", empty)
    drill.import_project("empty", source, CACHE, missing["digest"])
    command = install_command(source, entry, files)
    manifest["scripts"] = {phase: "touch lifecycle-ran" for phase in ("preinstall", "install", "postinstall")}
    package.write_text(json.dumps(manifest))
    drill.import_project("scripts", source, CACHE, CACHE_ROOT)
    return command, install_command(source, entry, files), files


def check_package(drill, name, head, files):
    for member, data in files.items():
        drill.check_file(name, head, "node_modules/is-number/" + member, data)


def installs(drill, command, files, projects):
    image_size = PIN["runtime"]["size"] + PIN["debian"]["size"]
    for pair, name in enumerate(projects):
        with drill.worker():
            for phase in ("first", "second"):
                first = phase == "first"
                head = drill.run(f"{phase}-{pair}", command, name=name, changes=ADDED if first else [])
                row = drill.report["calls"][-1]
                if first and pair == 0:
                    drill.report["installedRoot"] = head
                require(head == drill.report["installedRoot"], "different install root")
                require(row["coldWorker"] == first and row["guest"]["indexedBytes"] == (image_size if first else 0),
                        "wrong worker or image cache state")
                require((row["staging"]["bytes_stored"] > 0) == first, "unexpected install writes")
                check_package(drill, name, head, files)
                if drill.lib:
                    idle = sample(drill.lib, drill.process.pid)
                    require(row["peak"]["guests"] == 1 and idle["guests"] == 0, "unexpected guest lifetime")
                    row["idleRssMiB"] = round(idle["workerRssMiB"], 2)
    for phase in ("first", "second"):
        rows = [r for r in drill.report["calls"] if r["run"].startswith(phase + "-")]
        require(len(rows) == len(projects), "missing install samples")
        drill.report[phase + "Install"] = summarize([{**r, **r["guest"], **r["peak"]} for r in rows])


def test_and_build(drill, name, files, restart=False):
    label = "restart-" + name if restart else name
    with drill.worker():
        head = drill.run("test-" + label, TEST, name=name, expected=PASS)
        check_package(drill, name, head, files)
        build = drill.run("build-" + label, BUILD, name=name, expected="count 0\n",
                          changes=[] if restart else [(ARTIFACT, "added")])
        return drill.read_file(name, build, ARTIFACT)


def negative_cases(drill, command, scripts, files):
    entry = drill.report["cacheEntry"]
    path = entry + "/index.js"
    original = files["index.js"]
    damaged = b"X" + original[1:]
    require(damaged != original, "missing cache mutation")
    # Use an uninstalled project. Once Bun copies the package, a verified
    # agent-scoped blob with the same digest can satisfy the cache read.
    with closing(sqlite3.connect(drill.db)) as db:
        def replace(old, new):
            with db:
                changed = db.execute("UPDATE workspace_artifacts SET body=? WHERE scope=? AND body=?",
                                     (new, "layer/fixture", old)).rowcount
                require(changed == 1, "expected one shared package blob")
        replace(original, damaged)
        try:
            with drill.worker():
                drill.run("corrupt-blob", "echo private > hidden\n" + command, name="damaged",
                          code=125, expected="guest output failed")
        finally:
            replace(damaged, original)
    with drill.worker():
        drill.run("empty-cache", command, name="empty", code=42, expected="invalid offline inputs\n")
        drill.run("change-lock", "sed -i 's/7[.]0[.]0/7.0.1/g' bun.lock", name="drift",
                  changes=[("bun.lock", "modified")])
        drill.run("changed-lock", command, name="drift", code=42, expected="invalid offline inputs\n")
        edit = f"printf X | dd of={path} conv=notrunc status=none"
        head = drill.run("change-cache", edit, name="damaged", changes=[(path, "modified")])
        drill.check_file("damaged", head, path, damaged)
        drill.run("changed-entry", command, name="damaged", code=42, expected="invalid offline inputs\n")
        head = drill.run("ignore-scripts", scripts, name="scripts", changes=ADDED)
        check_package(drill, "scripts", head, files)


def exercise(args, work):
    verify(args.toolchain)
    drill = Drill(work, args, profile="bun", runtime="bun", manifest=MANIFEST)
    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))
        with ExitStack() as first:
            drill.owner(first, "first")
            # Restoring a checkpoint would leave previously installed private
            # blobs in the same agent's store. Use a new agent for each pair.
            projects = ["cached", *(f"cached-{n}" for n in range(1, args.count))]
            command, scripts, files = prepare(drill, args.toolchain, projects)
            installs(drill, command, files, projects)
            bundle = test_and_build(drill, "prepared", files)
            require(bundle and test_and_build(drill, "cached", files) == bundle, "cache changed bundle")
            drill.report["bundleSha256"] = hashlib.sha256(bundle).hexdigest()
            negative_cases(drill, command, scripts, files)
            saved = {name: drill.state(name) for name in ("prepared", "cached")}
        with ExitStack() as restarted:
            drill.owner(restarted, "restarted")
            for name, state in saved.items():
                require(drill.state(name) == state, "owner restart changed state")
                require(test_and_build(drill, name, files, restart=True) == bundle, "restart changed bundle")
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("choose at least one install pair")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-bun-cache-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
