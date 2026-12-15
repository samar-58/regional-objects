#!/usr/bin/env python3
"""Recover two independent cold workspaces from a synthetic archive on loopback."""

import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory

from backup import capture, restore

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "ops/demo"))
from workspace_recovery import Service, at, fixture, identity, require


def exercise(args, tmp):
    repo, source = tmp / "storage", tmp / "source"
    for folder in (repo, source):
        folder.mkdir(mode=0o700)
    origin = Service(args, source, source)
    origin.artifacts.touch()
    with ExitStack() as stack:
        origin.start(stack)
        layer = source / "layer"
        layer.mkdir()
        (layer / "large.bin").write_bytes(fixture("Q"))
        shared = origin.cli("import-layer", "fixture", layer)
        project = source / "project"
        project.mkdir()
        (project / "label").write_text("initial")
        original = origin.cli("import-workspace", "agent/fixture/project", project,
                              "--layer", "vendor", shared["digest"])["workspace"]
        origin.api("project", "/checkpoints", "POST", id="save", name="initial", **at(original))
        receipt = identity(origin.api("project", "/receipts", id="save"))
    first = capture(origin.authority, origin.artifacts, repo, fenced=True, allow_same_device=True)
    with ExitStack() as stack:
        origin.start(stack)
        edited = origin.run("project", "edit", "2", edit=True)
    second = capture(origin.authority, origin.artifacts, repo, fenced=True, allow_same_device=True)
    require(first["pin"] != second["pin"] and second["reusedBlockBytes"] > 0, "expected incremental reuse")

    # Remove only our fixture and its warm caches. Copy the archive to a fresh
    # location to prove it needs neither an absolute source path nor a parent set.
    transferred = tmp / "transferred"
    shutil.copytree(repo, transferred)
    shutil.rmtree(source)
    shutil.rmtree(repo)
    for name, info, head, value in (("first", first, original, "Q"), ("second", second, edited, "2")):
        local = tmp / name
        local.mkdir()
        pair = local / "pair"
        restored = restore(transferred, info["pin"], pair)
        require(restored["sha256"] == info["sha256"], "mismatched recovered pair")
        replacement = Service(args, local, pair)
        with ExitStack() as stack:
            replacement.start(stack)
            require(replacement.api("project")["workspace"] == head, "wrong recovered head")
            require(identity(replacement.api("project", "/receipts", id="save")) == receipt, "lost receipt")
            replacement.check("project", original, "Q")
            replacement.run("project", "cold", value)
    return {"restored": 2, "coldGuestReads": 2, "checkpointAndReceiptMatched": True,
            "secondPairBytes": second["pairBytes"], "secondNewBlockBytes": second["newBlockBytes"],
            "secondReusedBlockBytes": second["reusedBlockBytes"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--embedded-v8", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="ro-portable-") as work:
        print(json.dumps(exercise(args, Path(work).resolve()), indent=2))
