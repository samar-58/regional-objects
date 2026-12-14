"""Build the pinned React fixture in a real offline guest with scoped and nested dependencies."""
import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlencode

from bun_toolchain import MANIFEST, verify
from durable_node import ROOT, Drill, replicas, request, require, wait_for

CHECK = "/v1/agent/checks/workspace/verify"
FIXTURE = Path(__file__).parent / "fixtures/react"
COMMAND = ('test "$(ls /sys/class/net)" = lo && test ! -e lifecycle-ran && test ! -e dist/app.js && '
           "bun test && bun build app.jsx --target=browser --outfile=dist/app.js")
EXPECTED_SHA256 = "e9aa7660aca915fc81646c314b47b1bda34680afe83b2e611f46179cd5230fa4"


def exercise(args, work):
    verify(args.toolchain)
    d = Drill(work, args, profile="bun", runtime="bun", manifest=MANIFEST)
    source = work / "project"
    source.mkdir()
    for name in ("bun.lock", "package.json", "app.jsx", "app.test.jsx"):
        shutil.copyfile(FIXTURE / name, source / name)
        (source / name).chmod(0o644)
    package = source / "package.json"
    # Assert that Bun skips lifecycle scripts in the disposable copy.
    manifest = json.loads(package.read_bytes())
    manifest["scripts"] = {"postinstall": "touch lifecycle-ran"}
    package.write_text(json.dumps(manifest))
    config = work / "prepare.json"
    config.write_text(json.dumps(d.config))
    env = {"REGIONAL_GUEST_CONFIG": str(config)}
    prepared = subprocess.check_output([
        sys.executable, "-B", ROOT / "ops/prepare_bun_cache.py", source, args.archives.resolve(),
        "--tenant", "fixture", "--agent", "checks", "--worker", d.binary,
    ], env=env, cwd=work, text=True)
    d.settings["REGIONAL_VERIFIERS"] = prepared
    with ExitStack() as stack:
        if args.backend == "log":
            d.settings.update(replicas(stack, work, d.binary.parent))
        d.owner(stack, "first")
        d.import_project("project", source)
        d.upload("import-workspace", "agent/fixture/checks")
        original = d.state("project")["workspace"]
        before = d.state("checks")["workspace"]
        query = urlencode({"id": "react", "source": "project", "head": original["digest"],
                           "base": before["digest"], "generation": before["generation"]})
        body = json.dumps({"install": "bun-frozen", "command": COMMAND})
        reply = request(d.port, CHECK + "?" + query, d.token, body)
        require(reply["accepted"], "check rejected")
        start = time.monotonic()
        with d.worker() as worker:
            def done():
                report = request(d.port, CHECK + "?id=react", d.token)
                return report if report["status"] == "completed" else None
            report = wait_for("verification result", done, [("worker", worker)])
        require(report["ok"] and report["source_current"] and "2 pass" in report["result"]["text"],
                f"offline JSX build failed: {report}")
        require(d.state("project")["workspace"] == original, "check changed source")
        output = d.read_file("checks", report["output"]["digest"], "dist/app.js")
        digest = hashlib.sha256(output).hexdigest()
        require(digest == EXPECTED_SHA256, f"unexpected React bundle: {digest}")
        return dict(backend=args.backend, cache=json.loads(prepared)[0]["bun_cache"],
                    outputSha256=digest, bundleBytes=len(output), testsPassed=2, sourceUnchanged=True,
                    elapsedMs=round((time.monotonic() - start) * 1000))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("archives", type=Path)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-react-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
