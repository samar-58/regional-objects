"""Test and build the pinned React DOM fixture offline, then optionally render it in pinned Chromium."""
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
from durable_node import ROOT, Drill, agent, replicas, request, require, wait_for
from png_probe import histogram, rgb

FIXTURE = Path(__file__).parent / "fixtures/react"
FILES = ("bun.lock", "package.json", "app.jsx", "app.test.jsx", "main.jsx", "index.html")
COMMAND = ('test "$(ls /sys/class/net)" = lo && test ! -e lifecycle-ran && test ! -e dist && '
           "bun test && bun build main.jsx --target=browser --format=iife --production --outfile=dist/app.js && "
           "cp index.html dist/index.html")
TESTS = 4
EXPECTED_SHA256 = "6fbf31cd205a1346b869591b526db9acb10104687d76e179b49d383010c50fd0"
TITLE = "Release checklist - 3 of 6 done"
WIDTHS = [375, 768, 1280]
HEIGHT = 800
# The static page has an empty root on the body colour. Only a React commit adds the header colour.
BODY, HEADER = rgb("#f4f1ea"), rgb("#23395b")


def rendered(png, width):
    """Return pixel evidence that the capture is a nonblank React render, or raise."""
    w, h, colours = histogram(png)
    total = w * h
    evidence = dict(width=w, height=h, colours=len(colours),
                    body=round(colours[BODY] / total, 4), header=round(colours[HEADER] / total, 4),
                    dominant=round(colours.most_common(1)[0][1] / total, 4))
    require((w, h) == (width, HEIGHT), f"unexpected screenshot size: {evidence}")
    # Header and cards must cover real area. Antialiased text produces many intermediate colours.
    require(evidence["header"] >= 0.05 and evidence["body"] >= 0.05 and evidence["dominant"] <= 0.9
            and evidence["colours"] >= 32, f"blank or incomplete React render: {evidence}")
    return evidence


def check(d, dest, source, run, body, **worker):
    url = agent(dest) + "/workspace/verify?"
    head = d.state(source)["workspace"]["digest"]
    base = d.state(dest)["workspace"]
    query = urlencode(dict(id=run, source=source, head=head, base=base["digest"], generation=base["generation"]))
    queued = request(d.port, url + query, d.token, json.dumps(body))
    require(queued["accepted"], f"{run} rejected: {queued}")
    start = time.monotonic()
    with d.worker(**worker) as process:
        def done():
            report = request(d.port, url + "id=" + run, d.token)
            return report if report["status"] == "completed" else None
        report = wait_for(run, done, [("worker", process)])
    return head, queued, report, round((time.monotonic() - start) * 1000)


def browser(d, build, original, deployment):
    # The build and the renderer must never share a toolchain.
    del d.config["bun_toolchain"]
    options = dict(execution_profile=deployment)
    if "macos_isolation" in d.config:
        # Chromium needs the same RSS allowance as the generic browser drill.
        options["macos_isolation"] = dict(d.config["macos_isolation"], rss_limit_mib=1100)
    head, queued, result, elapsed = check(
        d, "browser", "checks", "react-view",
        {"preview": {"build_id": "react", "directory": "dist", "path": "/"}}, **options)
    require(queued["workspace"]["digest"] != head, "browser received the full build tree")
    require(result["verification"]["head"] == build["output"]["digest"]
            and result["verification"]["evidence"]["head"] == original["digest"], "wrong build or project revision")
    pages = result.get("preview", {}).get("pages", [])
    require([p["width"] for p in pages] == WIDTHS, f"incomplete capture: {result}")
    for page in pages:
        require(page["title"] == TITLE and not page["overflow"] and not page["clipped"] and not page["errors"],
                f"React page failed at {page['width']}px: {page}")
    require(result["ok"], f"preview failed: {result}")
    captures = []
    for page in pages:
        png = d.read_file("browser", result["output"]["digest"], page["image"])
        require(hashlib.sha256(png).hexdigest() == page["sha256"], "wrong image")
        captures.append(dict(sha256=page["sha256"], bytes=len(png), **rendered(png, page["width"])))
    require(len({c["sha256"] for c in captures}) == len(WIDTHS), "widths produced identical captures")
    require(d.state("project")["workspace"] == original, "preview changed source")
    return dict(image=deployment["runtime"], title=TITLE, pages=captures, elapsedMs=elapsed)


def exercise(args, work):
    verify(args.toolchain)
    deployment = None
    if args.browser:
        deployment = json.loads(args.browser.read_bytes())["execution_profile"]
        require(deployment["name"] == "chromium", "expected Chromium execution_profile")
    d = Drill(work, args, profile="bun", runtime="bun", manifest=MANIFEST)
    source = work / "project"
    source.mkdir()
    for name in FILES:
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
    verifiers = json.loads(prepared)
    if deployment:
        # Use a private directory holding the pinned image. Link instead of copying when possible.
        tools = work / "chromium"
        tools.mkdir()
        for name in ("chromium.img", "debian.erofs"):
            try:
                os.link(Path(deployment["directory"]) / name, tools / name)
            except OSError:
                shutil.copyfile(Path(deployment["directory"]) / name, tools / name)
        deployment["directory"] = str(tools)
        verifiers.append({"tenant": "fixture", "agent": "browser", "profile": "chromium"})
    d.settings["REGIONAL_VERIFIERS"] = json.dumps(verifiers)
    with ExitStack() as stack:
        if args.backend == "log":
            d.settings.update(replicas(stack, work, d.binary.parent))
        d.owner(stack, "first")
        d.import_project("project", source)
        d.upload("import-workspace", "agent/fixture/checks")
        if deployment:
            d.upload("import-workspace", "agent/fixture/browser")
        original = d.state("project")["workspace"]
        _, _, report, elapsed = check(d, "checks", "project", "react",
                                      {"install": "bun-frozen", "command": COMMAND})
        text = report.get("result", {}).get("text", "")
        require(report["ok"] and report["source_current"] and f"{TESTS} pass" in text and " 0 fail" in text,
                f"offline React DOM build failed: {report}")
        require(d.state("project")["workspace"] == original, "check changed source")
        output = d.read_file("checks", report["output"]["digest"], "dist/app.js")
        digest = hashlib.sha256(output).hexdigest()
        require(digest == EXPECTED_SHA256, f"unexpected React bundle: {digest}")
        page = d.read_file("checks", report["output"]["digest"], "dist/index.html")
        require(page == (FIXTURE / "index.html").read_bytes(), "unexpected index.html")
        result = dict(backend=args.backend, cache=verifiers[0]["bun_cache"], outputSha256=digest,
                      bundleBytes=len(output), testsPassed=TESTS, sourceUnchanged=True, elapsedMs=elapsed)
        if deployment:
            result["browser"] = browser(d, report, original, deployment)
        return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("archives", type=Path)
    parser.add_argument("--browser", type=Path, help="opt in: JSON emitted by ops/prepare_chromium_profile.py")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-react-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))
