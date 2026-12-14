"""Exercise a packed offline Git repository across the workspace file limit and restart."""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from contextlib import ExitStack
from pathlib import Path

from durable_git import (
    GIT_SHA,
    PACKAGE_SHA,
    SHELL,
    STATUS,
    git_binary,
    git_id,
    object_path,
)
from durable_node import ROOT, Drill, replicas, require, sample
from python_toolchain import MANIFEST, RUNTIME, digest, verify

FILE_LIMIT = 8 << 20
TARGET = "src/0999.txt"
INDEX = ".git/index"
LIST = "git ls-files --stage -z > /tmp/files\nsha256sum /tmp/files | cut -d' ' -f1"
PAYLOAD = "git cat-file blob HEAD:large-0.bin > /tmp/blob\nsha256sum /tmp/blob | cut -d' ' -f1"


def repository(drill, binary):
    # Produce a local, synthetic SHA-1 repository. Keep host configuration,
    # hooks, reflogs and index out of the mounted project.
    work = drill.work
    seed = work / "seed"
    seed.mkdir()
    git = shutil.which("git")
    require(git, "host Git required to prepare packs")
    env = {"PATH": os.defpath, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
           "HOME": str(work), "LC_ALL": "C"}
    for role in ("AUTHOR", "COMMITTER"):
        env.update({f"GIT_{role}_NAME": "Demo", f"GIT_{role}_EMAIL": "demo@example.invalid",
                    f"GIT_{role}_DATE": "2001-01-01T00:00:00Z"})

    def host(*args, data=None):
        return subprocess.check_output([git, *args], cwd=seed, env=env, input=data)

    host("init", "-q", "-b", "main", "--object-format=sha1", "--template=")
    (seed / "src").mkdir()
    for i in range(1024):
        (seed / f"src/{i:04}.txt").write_text(f"original {i:04}\n")
    for i, size in enumerate((3968, 3968, 1024)):
        path = seed / f"large-{i}.bin"
        path.write_bytes(hashlib.shake_256(path.name.encode()).digest(size << 10))
    host("add", "--", "src", "large-0.bin", "large-1.bin", "large-2.bin")
    tree = host("write-tree").decode().strip()
    commit = host("commit-tree", tree, "-m", "packed fixture").decode().strip()
    listing = host("ls-files", "--stage", "-z")
    require(listing.count(b"\0") == 1027, "incomplete seed index")
    project = work / "project"
    shutil.copytree(seed, project, ignore=shutil.ignore_patterns(".git"))
    (project / "vendor").mkdir()
    (project / "vendor/git").write_bytes(binary)
    (project / "vendor/git").chmod(0o755)
    metadata = project / ".git"
    (metadata / "refs/heads").mkdir(parents=True)
    (metadata / "HEAD").write_text("ref: refs/heads/main\n")
    (metadata / "refs/heads/main").write_text(commit + "\n")
    pack_dir = metadata / "objects/pack"

    def pack(*options, revision=commit):
        pack_dir.mkdir(parents=True)
        host("pack-objects", "--revs", "--window=0", "--threads=1", "--compression=0", *options,
             str(pack_dir / "pack"), data=(revision + "\n").encode())
        return sorted(pack_dir.glob("*.pack"))

    def reject(label, packs):
        require(len(packs) == 1, "expected a single pack for the rejection probe")
        size = packs[0].stat().st_size
        require(size > FILE_LIMIT, "expected an oversized pack")
        failed = subprocess.run([drill.binary, "import-workspace", "agent/fixture/demo", project],
                                check=False, cwd=work, env=drill.env(), text=True, capture_output=True)
        require(failed.returncode == 1 and failed.stderr.strip() == "EFBIG" and not failed.stdout,
                f"oversized pack was not rejected: {failed.stderr}")
        drill.report[label] = {"bytes": size, "error": "EFBIG"}
        pack_dir.rename(work / label)

    # A size hint cannot divide an individual Git object between packs. Probe
    # one blob exactly at the workspace limit separately from the main commit.
    boundary = hashlib.shake_256(b"file limit").digest(FILE_LIMIT)
    oid = host("hash-object", "-w", "--stdin", data=boundary).decode().strip()
    reject("singleBlobPack", pack("--max-pack-size=8m", revision=oid))
    reject("oversizedPack", pack())
    packs = pack("--max-pack-size=8m")
    require(len(packs) > 1 and all(p.stat().st_size <= FILE_LIMIT for p in packs), "failed to split pack")
    drill.import_project("demo", project)
    require(drill.report["demo"]["workspace"]["generation"] == 0, "failed import advanced the generation")
    drill.report.update(hostGit=host("--version").decode().strip(), gitSha256=GIT_SHA, packageSha256=PACKAGE_SHA,
                        commit=commit, tree=tree, tracked=1027, listingSha256=hashlib.sha256(listing).hexdigest(),
                        payloadSha256=digest(seed / "large-0.bin"), fileLimit=FILE_LIMIT,
                        packs={p.name: {"size": p.stat().st_size, "sha256": digest(p)}
                               for p in sorted(pack_dir.iterdir())})
    return (seed / TARGET).read_bytes()


def exercise(args, work):
    verify(args.toolchain)
    binary = git_binary(args.cache, args.offline)
    drill = Drill(work, args, profile="python", runtime=RUNTIME, manifest=MANIFEST)
    report = drill.report
    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))
        with ExitStack() as first:
            drill.owner(first, "first")
            original = repository(drill, binary)
            changed = original.replace(b"original", b"modified")
            require(changed != original and len(changed) == len(original), "expected equal-size edit")
            blob = git_id("blob", changed)
            with drill.worker():
                drill.run("index", SHELL + "git --version\ngit read-tree HEAD\n" + LIST,
                          changes=[(INDEX, "added")], expected="git version 2.47.3\n" + report["listingSha256"] + "\n")
                drill.run("packed", SHELL + "git fsck --full --no-dangling\n" + PAYLOAD,
                          expected=report["payloadSha256"] + "\n")
                drill.run("clean", SHELL + STATUS)
                edit = drill.run("edit", f"sed -i s/original/modified/ {TARGET}", changes=[(TARGET, "modified")])
                drill.check_file("demo", edit, TARGET, changed)
                drill.run("dirty", SHELL + STATUS, expected=f" M {TARGET}\n")
                staged = drill.run("stage", SHELL + f"git add -- {TARGET}\ngit rev-parse :{TARGET}",
                                   changes=[(INDEX, "modified"), (object_path(blob), "added")], expected=blob + "\n")
                index = drill.read_file("demo", staged, INDEX)
                saved = drill.state("demo")
        with ExitStack() as cold:
            drill.owner(cold, "cold")
            require(drill.state("demo") == saved, "owner restart changed state")
            drill.check_file("demo", staged, INDEX, index)
            drill.check_file("demo", staged, TARGET, changed)
            for name, expected in report["packs"].items():
                data = drill.read_file("demo", staged, ".git/objects/pack/" + name)
                require(hashlib.sha256(data).hexdigest() == expected["sha256"], "pack or index changed")
            with drill.worker():
                drill.run("restart", SHELL + f"git rev-parse HEAD :{TARGET}\n" + STATUS,
                          expected=f"{report['commit']}\n{blob}\nM  {TARGET}\n")
                drill.run("recheck", SHELL + "git fsck --full --no-dangling\n" + PAYLOAD,
                          expected=report["payloadSha256"] + "\n")
                fixed = drill.run("restore", SHELL + f"git restore --staged --worktree -- {TARGET}\n" + LIST,
                                  changes=[(INDEX, "modified"), (TARGET, "modified")],
                                  expected=report["listingSha256"] + "\n")
                drill.check_file("demo", fixed, TARGET, original)
                drill.run("restored", SHELL + STATUS)
                if drill.lib:
                    idle = sample(drill.lib, drill.process.pid)
                    require(idle["guests"] == 0, "guest survived command")
                    report["idle"] = {k: round(v, 2) for k, v in idle.items()}
                report.update(stagedBlob=blob, stagedIndexSha256=hashlib.sha256(index).hexdigest(),
                              stagedIndexBytes=len(index))
    return report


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
    with tempfile.TemporaryDirectory(prefix="ro-git-packs-") as tmp:
        print(json.dumps(exercise(args, Path(tmp).resolve()), indent=2))
