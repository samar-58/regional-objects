"""Exercise pinned browser checks using a reviewed Chromium profile and disposable authorities."""
import argparse
import hashlib
import json
import os
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlencode

from durable_node import ROOT, Drill, agent, replicas, request, require, wait_for


def exercise(args, work):
    deployment = json.loads(args.config.read_bytes())["execution_profile"]
    require(deployment["name"] == "chromium", "expected Chromium execution_profile")
    args.toolchain = Path(deployment["directory"])
    drill = Drill(work, args, profile="chromium", runtime="chromium.img",
                  manifest=ROOT / "profiles/chromium/toolchain.json")
    del drill.config["chromium_toolchain"]
    deployment["directory"] = str(drill.tools)
    if "macos_isolation" in drill.config:
        drill.config["macos_isolation"]["rss_limit_mib"] = 1100
    drill.settings["REGIONAL_VERIFIERS"] = json.dumps([
        {"tenant": "fixture", "agent": "build"},
        {"tenant": "fixture", "agent": "browser", "profile": "chromium"},
    ])
    source = work / "project"
    source.mkdir()
    (source / "index.html").write_text(
        '<!doctype html><title>Profile check</title><h1 style="width:400px;background:#fed">Hello world</h1>'
        '<style>@media(max-width:400px){.broken{width:10px;white-space:nowrap;overflow:hidden}}</style>'
        '<p class="broken">Clipped sample</p>'
        '<script>'
        'if(localStorage.getItem("previous")) console.error("shared browsing state");'
        'localStorage.setItem("previous",String(innerWidth));'
        'if(innerWidth===375 && document.querySelector(".broken")){'
        'console.error("mobile issue");'
        'const pixel=new Image();pixel.src="https://external.invalid/pixel.png";document.body.append(pixel);'
        '}'
        '</script>')
    (source / "private.txt").write_text("must remain outside the static output")

    def check(dest, src, run, body, **config):
        url = agent(dest) + "/workspace/verify?"
        head = drill.state(src)["workspace"]["digest"]
        base = drill.state(dest)["workspace"]
        query = urlencode(dict(id=run, source=src, head=head, base=base["digest"],
                               generation=base["generation"]))
        queued = request(drill.port, url + query, drill.token, json.dumps(body))
        require(queued["accepted"], "admission failed")
        if dest == "browser":
            require(queued["workspace"]["digest"] != head, "browser received full build tree")
        report_url = url + "id=" + run

        def finished():
            report = request(drill.port, report_url, drill.token)
            return report if report["status"] == "completed" else None

        start = time.monotonic()
        with drill.worker(port=drill.port, **config) as worker:
            result = wait_for(run, finished, [("worker", worker)])
        drill.report["calls"].append({"id": run, "elapsed_ms": round((time.monotonic() - start) * 1000),
                                      "report": result})
        return report_url, result

    with ExitStack() as stack:
        if args.backend == "log":
            drill.settings.update(replicas(stack, work, drill.binary.parent))
        drill.owner(stack, "owner")
        drill.import_project("demo", source)
        for name in ("build", "browser"):
            drill.upload("import-workspace", "agent/fixture/" + name)
        original = drill.state("demo")
        for run, command in (("broken", "cp index.html dist/index.html"),
                             ("fixed", """sed 's/width:400px;background/width:200px;background/;s/class="broken"/class="fixed"/' index.html > dist/index.html""")):
            _, build = check("build", "demo", run, {"install": "none", "command": "mkdir dist && " + command})
            require(build["ok"], f"build failed: {build}")
            url, result = check("browser", "build", "view-" + run,
                                {"preview": {"build_id": run, "directory": "dist", "path": "/"}},
                                execution_profile=deployment)
            require(drill.state("demo") == original, "check modified project")
            require(result["verification"]["head"] == build["output"]["digest"]
                    and result["verification"]["evidence"]["head"] == original["workspace"]["digest"],
                    "wrong build or project revision")
            pages = result.get("preview", {}).get("pages", [])
            require([p["width"] for p in pages] == [375, 768, 1280], f"incomplete capture: {result}")
            require([p["width"] for p in pages if p["overflow"]] == ([375] if run == "broken" else [])
                    and result["ok"] == (run == "fixed"), f"wrong layout result: {result}")
            require(all("shared browsing state" not in page["errors"] for page in pages),
                    "a previous viewport left storage behind")
            if run == "broken":
                require("Blocked offline request https://external.invalid" in pages[0]["errors"],
                        f"offline routing diagnostic missing: {pages[0]}")
                require("Clipped sample" in pages[0]["clipped"] and "mobile issue" in pages[0]["errors"],
                        f"mobile diagnostics missing: {pages[0]}")
                first_url, first = url, result
            else:
                require(first["preview"]["pages"][0]["sha256"] != pages[0]["sha256"],
                        "repair did not change the mobile capture")
        require(request(drill.port, first_url, drill.token) == first, "earlier evidence changed")
        for report in (first, result):
            for page in report["preview"]["pages"]:
                png = drill.read_file("browser", report["output"]["digest"], page["image"])
                require(hashlib.sha256(png).hexdigest() == page["sha256"], "wrong image")
        drill.report["image"] = deployment["runtime"]
        return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path, help="JSON emitted by ops/prepare_chromium_profile.py")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-browser-") as directory:
        print(json.dumps(exercise(parser.parse_args(), Path(directory).resolve()), indent=2))
