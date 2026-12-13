"""Measure a one-byte in-place edit through a mounted guest with cold and warm workers."""
import argparse
import hashlib
import json
import math
import os
import sqlite3
import tempfile
from contextlib import ExitStack, closing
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


def check_edit(call):
    stats = call["staging"]
    require(stats["blobs_read"] == 1 and stats["bytes_read"] == CHUNK,
            f"expected one resident chunk: {stats}")
    require(stats["new_objects"] == 3 and CHUNK < stats["bytes_stored"] < CHUNK + 4096
            and stats["bytes_staged"] == stats["bytes_stored"] and stats["bytes_rechecked"] == 0,
            f"expected just the new chunk and two manifests: {stats}")
    require(stats["bytes_fetched"] == (stats["bytes_staged"] if call["coldWorker"] else 0),
            f"unexpected fetch volume: {stats}")


def check_corruption(drill, base, original):
    # One damaged chunk in this disposable database. The private write
    # precedes the read and the shell deliberately suppresses its error.
    start = OFFSET // CHUNK * CHUNK
    part = original[start:start + CHUNK]
    damaged = bytes([part[0] ^ 128]) + part[1:]
    with closing(sqlite3.connect(drill.db)) as db:
        def replace(before, after):
            with db:
                changed = db.execute("UPDATE workspace_artifacts SET body=? WHERE scope=? AND body=?",
                                     (after, "agent/fixture/demo", before)).rowcount
                require(changed == 1, "expected a unique fixture chunk")

        replace(part, damaged)
        try:
            with drill.worker():
                command = (f"printf private > hidden && "
                           f"(dd if={FILE} bs=1 skip={OFFSET} count=1 status=none 2>/dev/null || true)")
                head = drill.run("corrupt", command, code=125, expected="guest output failed")
                require(head == base, "masked read failure published private files")
                drill.report["corruptRead"] = drill.report["calls"].pop()
        finally:
            replace(damaged, part)
    drill.check_file("demo", base, FILE, original)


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
                    check_edit(call)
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
        check_corruption(drill, base, original)
    if args.baseline:
        before = json.loads(args.baseline.read_text())
        require(before["demo"]["workspace"] == drill.report["demo"]["workspace"]
                and before["fileSha256"] == drill.report["fileSha256"]
                and len(before["calls"]) == len(drill.report["calls"]), "baseline fixture or count differs")
        for old, new in zip(before["calls"], drill.report["calls"]):
            require(all(old[key] == new[key] for key in ("run", "root", "diff", "fileSha256")),
                    f"result differs from baseline for {new['run']}")
        drill.report["matchedBaseline"] = before["source"]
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
    parser.add_argument("--baseline", type=Path, help="compare roots, file hashes and diffs with this report")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=HERE / "embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    if not 1 <= args.count <= 13:
        parser.error("choose 1 through 13 pairs for unique A-Z replacements")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-workspace-chunks-") as directory:
        print(json.dumps(run(args, Path(directory).resolve()), indent=2))
