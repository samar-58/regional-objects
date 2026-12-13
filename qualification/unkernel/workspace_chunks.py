"""Measure a one-byte in-place edit through a mounted guest with cold and warm workers."""
import argparse
import hashlib
import json
import math
import os
import tempfile
from contextlib import ExitStack
from pathlib import Path
from statistics import median
from urllib.parse import urlencode

from durable_node import (
    HERE,
    ROOT,
    Drill,
    agent,
    fixture,
    replicas,
    request,
    require,
    sample,
)

CHUNK = 256 * 1024
OFFSET = 16 * CHUNK + 4096
FILE = "large.bin"


def run(args, work):
    source, layer = fixture(work, args.toolchain)
    original = b"".join(bytes([i]) * CHUNK for i in range(32))
    (source / FILE).write_bytes(original)
    drill = Drill(work, args)
    drill.report.update(chunkSize=CHUNK, fileBytes=len(original), offset=OFFSET,
                        fileSha256=hashlib.sha256(original).hexdigest())
    with ExitStack() as stack:
        if args.backend == "log":
            drill.settings.update(replicas(stack, work, drill.binary.parent))
        drill.owner(stack, "cache")
        drill.import_projects(source, layer)
        base = drill.report["demo"]["workspace"]["digest"]
        for pair in range(args.count):
            with drill.worker():
                for label in ("cold", "warm"):
                    # Restore the original root between calls. Each edit produces a
                    # distinct new chunk even when the input is already cached.
                    value = chr(65 + len(drill.report["calls"]))
                    name = f"{label}-{pair}"
                    cmd = (f"printf {value} | dd of={FILE} bs=1 seek={OFFSET} conv=notrunc status=none"
                           f" && dd if={FILE} bs=1 skip={OFFSET} count=1 status=none")
                    digest = drill.run(name, cmd, expected=value, changes=[(FILE, "modified")])
                    call = drill.report["calls"][-1]
                    require(call["coldWorker"] == (label == "cold"), "wrong worker state")
                    if drill.lib:
                        idle = sample(drill.lib, drill.process.pid)
                        require(call["peak"]["guests"] == 1 and idle["guests"] == 0, "unexpected guest count")
                        call["idle"] = {k: round(v, 2) for k, v in idle.items()}
                    expected = original[:OFFSET] + value.encode() + original[OFFSET + 1:]
                    drill.check_file("demo", digest, FILE, expected)
                    call["fileSha256"] = hashlib.sha256(expected).hexdigest()
                    url = agent("demo") + "/workspace/restore?" + urlencode({
                        "id": "restore-" + name, "name": "initial", "base": digest,
                        "generation": call["root"]["generation"]})
                    head = request(drill.port, url, drill.token, b"")["workspace"]
                    require(head == {"digest": base, "generation": call["root"]["generation"] + 1},
                            "checkpoint restore failed")
                    drill.check_file("demo", base, FILE, original)
    for label in ("cold", "warm"):
        rows = [r for r in drill.report["calls"] if r["coldWorker"] == (label == "cold")]
        fields = ["queueMs", "executionMs", "publishMs", "wallMs"]
        samples = [{**{k: r[k] for k in fields}, **r["staging"], **r["peak"]} for r in rows]
        summary = {}
        for key in samples[0]:
            values = sorted(row[key] for row in samples)
            summary[key] = {"median": median(values), "p95": values[math.ceil(len(values) * .95) - 1]}
        drill.report[label] = summary
    return drill.report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=HERE / "embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if not 1 <= args.count <= 13:
        parser.error("choose 1 through 13 pairs for unique A-Z replacements")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-workspace-chunks-") as directory:
        print(json.dumps(run(args, Path(directory).resolve()), indent=2))
