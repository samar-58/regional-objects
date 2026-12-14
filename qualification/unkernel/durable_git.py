"""Exercise local Git metadata across disposable Python guests and owner restart."""
import argparse
from contextlib import ExitStack
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
from urllib.parse import urlencode

from durable_node import Drill, ROOT, agent, replicas, request, require, sample
from durable_python import ARTIFACT, BUILD, TEST
from project import fetch
from python_toolchain import FIXTURE, MANIFEST, RUNTIME, WHEEL, verify

DEB = "git_2.47.3-0+deb13u1_arm64.deb"
PACKAGE_SHA = "8c6b1e96b226211260d7814472215a8a1ed38ee37400c421d454391c1807cb5a"
GIT_SHA = "a0e562e4bd3c4c79379e91d8c07a10104b2cefe8fac966dc6bd4874a57a807f3"
ORIGIN = "a" * 40  # Synthetic archive origin, independent of the local Git history.
TRACKED = ["catalog.py", "check_catalog.py", "requirements.lock"]
SHELL = f"""set -e
echo '{GIT_SHA}  vendor/git' | sha256sum -c --quiet
export PATH=/work/vendor:$PATH GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_OPTIONAL_LOCKS=0
export GIT_AUTHOR_NAME=Demo GIT_COMMITTER_NAME=Demo
export GIT_AUTHOR_EMAIL=demo@example.invalid GIT_COMMITTER_EMAIL=demo@example.invalid
export GIT_AUTHOR_DATE='2001-01-01T00:00:00Z' GIT_COMMITTER_DATE='2001-01-01T00:00:00Z'
"""
STATUS = "git status --short --untracked-files=no"


def git_binary(cache, offline):
    cache.mkdir(parents=True, exist_ok=True)
    path = cache / DEB
    fetch(path, "https://deb.debian.org/debian/pool/main/g/git/" + DEB, PACKAGE_SHA, offline)
    raw = subprocess.check_output(["ar", "p", path, "data.tar.xz"])
    with tarfile.open(fileobj=io.BytesIO(raw), mode="r:xz") as archive:
        binary = archive.extractfile("./usr/bin/git").read()
    require(hashlib.sha256(binary).hexdigest() == GIT_SHA, "wrong Git executable")
    return binary


def git_id(kind, data):
    # Model Git's local object format independently. SHA-256 pins the downloads.
    return hashlib.sha1(f"{kind} {len(data)}\0".encode() + data).hexdigest()


def object_path(oid):
    return f".git/objects/{oid[:2]}/{oid[2:]}"


def history(files):
    blobs = {name: git_id("blob", files[name]) for name in TRACKED}
    tree = git_id("tree", b"".join(b"100644 " + name.encode() + b"\0" + bytes.fromhex(oid)
                                    for name, oid in blobs.items()))
    identity = "Demo <demo@example.invalid> 978307200 +0000"
    commit = git_id("commit", f"tree {tree}\nauthor {identity}\ncommitter {identity}\n\ninitial\n".encode())
    paths = [".git/" + name for name in ("HEAD", "COMMIT_EDITMSG", "config", "index", "logs/HEAD",
                                         "logs/refs/heads/main", "refs/heads/main")]
    paths.extend(object_path(oid) for oid in [tree, commit, *blobs.values()])
    return commit, [(path, "added") for path in sorted(paths)]


def import_project(drill, files):
    empty = drill.upload("import-workspace", "agent/fixture/demo")["workspace"]
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz", format=tarfile.PAX_FORMAT,
                      pax_headers={"comment": ORIGIN}) as archive:
        for name, data in files.items():
            item = tarfile.TarInfo("project/" + name)
            item.size = len(data)
            item.mode = 0o755 if name == "vendor/git" else 0o644
            archive.addfile(item, io.BytesIO(data))
    query = urlencode(dict(id="archive", base=empty["digest"], generation=empty["generation"],
                           repository="fixture/demo", branch="main", commit=ORIGIN))
    reply = request(drill.port, agent("demo") + "/workspace/imports?" + query, drill.token, buf.getvalue())
    require(reply["import"]["files"] == len(files) and reply["import"]["skipped_count"] == 0,
            f"incomplete archive: {reply}")
    root = reply["workspace"]["digest"]
    drill.diff("demo", empty["digest"], root, [(name, "added") for name in sorted(files)])
    drill.report.update(archive=reply["import"], archiveRoot=root, archiveCommit=ORIGIN)


def exercise(args, work):
    verify(args.toolchain)
    files = {name: (FIXTURE / name).read_bytes() for name in TRACKED}
    files["vendor/" + WHEEL] = (args.toolchain / WHEEL).read_bytes()
    files["vendor/git"] = git_binary(args.cache, args.offline)
    commit, initial_diff = history(files)
    original = files["catalog.py"]
    # Reopened inodes have synthetic timestamps. Exercise an equal-size edit
    # so a broken index stat check cannot pass by looking at file length.
    predicate = "v.is_prerelease"
    replacement = "False".ljust(len(predicate))
    broken = original.replace(predicate.encode(), replacement.encode())
    require(broken != original and len(original) == len(broken), "fixture changed")
    blob = git_id("blob", broken)
    drill = Drill(work, args, profile="python", runtime=RUNTIME, manifest=MANIFEST)
    drill.report.update(gitSha256=GIT_SHA, packageSha256=PACKAGE_SHA, localCommit=commit, stagedBlob=blob)
    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))
        with ExitStack() as first:
            drill.owner(first, "first")
            import_project(drill, files)
            with drill.worker():
                head = drill.run("init", SHELL + """test ! -e .git
git --version
git init --template= -q -b main
git add catalog.py check_catalog.py requirements.lock
git commit -q -m initial
git rev-parse HEAD
git remote""", changes=initial_diff, expected=f"git version 2.47.3\n{commit}\n")
                drill.check_file("demo", head, ".git/refs/heads/main", (commit + "\n").encode())
                drill.run("before", TEST, expected="3 tests []\n")
                changed = drill.run("edit", f"sed -i 's/v\\.is_prerelease/{replacement}/' catalog.py",
                                    changes=[("catalog.py", "modified")])
                drill.check_file("demo", changed, "catalog.py", broken)
                drill.run("status", SHELL + STATUS, expected=" M catalog.py\n")
                drill.run("broken", TEST, code=1, expected="3 tests ['test_prerelease']\n")
                staged = drill.run("stage", SHELL + "git add catalog.py && git rev-parse :catalog.py",
                                   changes=[(".git/index", "modified"), (object_path(blob), "added")],
                                   expected=blob + "\n")
                index = drill.read_file("demo", staged, ".git/index")
                saved = drill.state("demo")
        with ExitStack() as cold:
            drill.owner(cold, "cold")
            require(drill.state("demo") == saved, "restart changed the agent")
            drill.check_file("demo", staged, ".git/index", index)
            drill.check_file("demo", staged, "catalog.py", broken)
            with drill.worker():
                drill.run("restart", SHELL + "git fsck --no-dangling\ngit rev-parse HEAD :catalog.py\n" + STATUS,
                          expected=f"{commit}\n{blob}\nM  catalog.py\n")
                fixed = drill.run("restore", SHELL + "git restore --staged --worktree catalog.py\n" + STATUS,
                                  changes=[(".git/index", "modified"), ("catalog.py", "modified")])
                drill.check_file("demo", fixed, "catalog.py", original)
                drill.run("fixed", TEST, expected="3 tests []\n")
                built = drill.run("build", BUILD, changes=[(ARTIFACT, "added")], expected="release 1.10\n")
                data = drill.read_file("demo", built, ARTIFACT)
                require(hashlib.sha256(data).hexdigest() ==
                        "fa0a832b0c496e2844bc0049ce955be7512f4f3cd2c97c17199c95a3677ae39e",
                        "archive differs from the locked Python build")
                # A plain "git diff" can refresh .git/index even with no content diff.
                drill.run("clean", SHELL + "git -c diff.autoRefreshIndex=false diff --exit-code HEAD\n"
                          "git rev-parse HEAD", expected=commit + "\n")
                if drill.lib:
                    idle = sample(drill.lib, drill.process.pid)
                    require(idle["guests"] == 0, "idle child remained")
                    drill.report["idle"] = {k: round(v, 2) for k, v in idle.items()}
            origin = request(drill.port, agent("demo") + "/workspace", drill.token)["versions"]["origin"]
            require(origin["commit"] == ORIGIN and origin["digest"] == drill.report["archiveRoot"]
                    and commit != ORIGIN, "local Git replaced the source origin")
            drill.report.update(indexSha256=hashlib.sha256(index).hexdigest(), origin=origin,
                                buildSha256=hashlib.sha256(data).hexdigest())
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "ro-unkernel-tools")
    parser.add_argument("--offline", action="store_true", help="require the cached Git package")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-durable-git-") as tmp:
        print(json.dumps(exercise(args, Path(tmp).resolve()), indent=2))
