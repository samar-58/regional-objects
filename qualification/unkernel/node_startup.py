"""Compare eager and verified block reads with fresh and warm offline workers."""
import argparse
import json
import math
import os
import tempfile
from contextlib import ExitStack
from pathlib import Path
from statistics import median

from durable_node import (
    HERE,
    PIN,
    PROTOCOL,
    ROOT,
    TEST,
    Drill,
    fixture,
    require,
    sample,
)


def summarize(rows):
    fields = ["profileMs", "toWorkspaceUs", "admissionMs", "queueMs", "claimMs", "prepareUs",
              "spawnUs", "startupMs", "compileMs", "bootMs", "firstWorkspaceMs", "commandMs",
              "workspaceRpcUs", "imageRpcUs", "executionMs", "publishMs", "wallMs", "imageBytes",
              "indexedBytes", "largestGuestRssMiB", "totalRssMiB", "totalFootprintMiB",
              "idleRssMiB", "idleFootprintMiB"]
    stats = {}
    for key in fields:
        if key in rows[0]:
            values = sorted(r[key] for r in rows)
            stats[key] = {"median": round(median(values), 3), "p95": values[math.ceil(len(rows) * .95) - 1]}
    return stats


def summarize_project_tests(report, pin, passed):
    """Check the cold and warm image reads for the Python and Bun drills."""
    size = pin["runtime"]["size"] + pin["debian"]["size"]
    for cold in (True, False):
        tests = [row for row in report["calls"] if row["coldWorker"] == cold
                 and row["run"] in ("before", "fixed", "warm", "restart")]
        require(len(tests) == 2, "missing successful test samples")
        for row in tests:
            require(row["exit"] == 0 and row["guest"]["indexedBytes"] == (size if cold else 0)
                    and 0 < row["guest"]["imageBytes"] < size, "unexpected test result or image reads")
            row["passed"] = passed
        report["coldWorker" if cold else "warmWorker"] = summarize(
            [{**row, **row["guest"], **row["peak"]} for row in tests])


def measure(drill, mode, phase, pair, root, original):
    run = f"{pair}-{mode}-{phase}"
    require(drill.run(run, TEST, tests=6) == root, "test command changed the workspace")
    call = drill.report["calls"][-1]
    row = {k: v for k, v in call.items() if k.endswith("Ms")}
    row.update(call["guest"])
    row.update(call["staging"])
    row.update(call["peak"])
    row.update(pair=pair, mode=mode, phase=phase, passed=call["passed"], attempt=call["attempt"])
    row["profileMs"] = round(row["prepareUs"] / 1000 + row["startupMs"], 3)
    require(row["toWorkspaceUs"] and row["workspaceRequests"] and row["toolBytesRead"]
            and row["bytes_stored"] == 0, "missing reads or unexpected writes")
    full = PIN["node"]["size"] + PIN["debian"]["size"]
    require(row["indexedBytes"] == (full if mode == "blocks" and phase == "cold" else 0),
            "unexpected image index build")
    if mode == "eager":
        require(row["imageBytes"] == full and row["imageRpcUs"] == 0, "missing eager reads")
    else:
        require(0 < row["imageBytes"] < full, "missing or excessive block reads")
    if drill.lib:
        idle = sample(drill.lib, drill.process.pid)
        require(row["guests"] == 1 and idle["guests"] == 0, "unexpected guest lifetime")
        row.update(idleGuests=idle["guests"], idleRssMiB=round(idle["workerRssMiB"], 2),
                   idleFootprintMiB=round(idle["totalFootprintMiB"], 2))
    drill.check_file("demo", root, PROTOCOL, original)
    return row


def compare(args, work):
    modes = ("eager", "blocks")
    drills = {}
    rows = []
    with ExitStack() as stack:
        for mode in modes:
            directory = work / mode
            directory.mkdir()
            source, layer = fixture(directory, args.toolchain)
            original = (source / PROTOCOL).read_bytes()
            drill = Drill(directory, args)
            drill.config["eager_node_images"] = mode == "eager"
            drill.owner(stack, "cache")
            drill.import_projects(source, layer)
            drills[mode] = drill

        control = drills["eager"].report
        require(control["demo"] == drills["blocks"].report["demo"], "different fixture roots")
        root = control["demo"]["workspace"]["digest"]
        for pair in range(1, args.count + 1):
            for mode in modes if pair % 2 else reversed(modes):
                drill = drills[mode]
                with drill.worker():
                    for phase in ("cold", "warm"):
                        rows.append(measure(drill, mode, phase, pair, root, original))

    images = {mode: drill.report["image"] for mode, drill in drills.items()}
    require(len(set(images.values())) == 2, "loading modes shared a retry fingerprint")
    report = {k: v for k, v in control.items() if k not in ("image", "calls", "peer")}
    report.update(pairs=args.count, command=TEST, images=images, summaries={}, samples=rows)
    for mode in modes:
        report["summaries"][mode] = {
            phase: summarize([r for r in rows if r["mode"] == mode and r["phase"] == phase])
            for phase in ("cold", "warm")}
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--count", type=int, default=6, help="number of paired worker starts")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=HERE / "embedded/target/release/regional-embedded-guest")
    parser.set_defaults(backend="sqlite")
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-node-compare-") as directory:
        print(json.dumps(compare(args, Path(directory).resolve()), indent=2))
