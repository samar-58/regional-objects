"""Evaluate tenant-free preparation strategies in disposable SDK processes on synthetic data."""
import argparse
import json
import math
import os
import platform
import secrets
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from statistics import median

from durable_node import HERE, MANIFEST, PIN, ROOT, digest, extract, fixture, require

IDLE_MS = 1000
IDLE_MIB = 384
MODES = ("cold", "module", "restore", "ready")


def elapsed(start):
    return round((time.monotonic() - start) * 1000, 1)


def attempt(argv, root, files, mode, action="test"):
    marker = secrets.token_hex(16)
    payload = json.dumps({"files": files, "marker": marker, "action": action}).encode()
    start = time.monotonic()
    with subprocess.Popen([*argv, mode, str(PIN["memory_mib"]), str(IDLE_MS)], cwd=root, env={},
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as child:
        def receive():
            require(select.select([child.stdout], [], [], 30)[0], "child stalled")
            line = child.stdout.readline()
            require(line, f"{mode} stopped before replying")
            return json.loads(line)

        try:
            row = {"mode": mode, "prepareMs": 0, "idleRssMiB": 0}
            if mode in ("module", "ready"):
                rss = receive()["idleRssMiB"]
                require(rss <= IDLE_MIB, "idle slot exceeded RSS allowance")
                row.update(prepareMs=elapsed(start), idleRssMiB=round(rss, 2))
                start = time.monotonic()
                if action == "expire":
                    require(child.wait(timeout=5) == 75, "unused child failed to expire")
                    row["untilExitMs"] = elapsed(start)
                    return row
            require(child.stdin.write(payload) == len(payload), "incomplete fixture")
            child.stdin.close()
            require(receive() == {"written": marker}, "wrong private output")
            row["toEditMs"] = elapsed(start)
            if action == "kill":
                child.kill()
                require(child.wait(timeout=5) == -signal.SIGKILL, "guest survived")
                return row
            result = receive()
            require(child.wait(timeout=5) == 0 and not child.stdout.read(), "guest failed or reused")
            row["throughExitMs"] = elapsed(start)
            if action == "cancel":
                require(result == {"cancelled": True}, "cancellation failed")
            else:
                require(result["passed"] == 6, "unexpected TAP result")
                row.update(result, decodeMs=round(result["decodeMs"], 1),
                           peakRssMiB=round(result["peakRssMiB"], 2))
            return row
        finally:
            if child.poll() is None:
                child.kill()


def compare(args, root):
    # Only the small project arrives over stdin. The child can read the verified
    # SDK and tools. It has no permission to write host files or open a network.
    source, _ = fixture(root.parent, args.toolchain)
    files = {p.relative_to(source).as_posix(): p.read_text() for p in source.rglob("*") if p.is_file()}
    extract(args.toolchain / "unkernel.tgz", root / "sdk")
    for name, pin in [("unkernel.wasm", "kernel_sha256"), ("_chunks/core.mjs", "core_sha256")]:
        require(digest(root / "sdk/dist" / name) == PIN[pin], "SDK mismatch")
    (root / "tools/bin").mkdir(parents=True)
    shutil.copyfile(args.toolchain / "node", root / "tools/bin/node")
    (root / "tools/bin/node").chmod(0o555)
    shutil.copyfile(args.toolchain / "debian.erofs", root / "debian.erofs")
    shutil.copyfile(HERE / "node_lifecycle.mjs", root / "probe.mjs")
    node = shutil.which("node")
    require(node, "Node required")
    argv = [node, "--experimental-wasm-jspi", "--disable-warning=ExperimentalWarning",
            "--permission", f"--allow-fs-read={root}", "--max-old-space-size=192",
            "--max-semi-space-size=16", "probe.mjs"]
    start = time.monotonic()
    with (root / "template").open("wb") as output:
        subprocess.run([*argv, "template", str(PIN["memory_mib"])], env={}, cwd=root,
                       stdout=output, timeout=30, check=True)
    template_ms = elapsed(start)
    report = {
        "source": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "branch": subprocess.check_output(["git", "branch", "--show-current"], cwd=ROOT, text=True).strip(),
        "templateMs": template_ms, "templateBytes": (root / "template").stat().st_size,
        "os": platform.platform(), "hostNode": subprocess.check_output([node, "-v"], text=True).strip(),
        "manifestSha256": digest(MANIFEST), "guestMiB": PIN["memory_mib"], "rounds": args.count,
        "idleSlots": 1, "idleLimitMs": IDLE_MS, "idleAdmissionMiB": IDLE_MIB,
    }
    for action in ("cancel", "kill", "expire"):
        report[action] = attempt(argv, root, files, "ready", action)
    # The first cold start is the fallback after the unused slot expires.
    rows = []
    for index in range(args.count):
        offset = index % len(MODES)
        for mode in MODES[offset:] + MODES[:offset]:
            row = attempt(argv, root, files, mode)
            print(f"{mode} {row['throughExitMs']} ms", file=sys.stderr)
            rows.append(row)

    summaries = {}
    for mode in MODES:
        group = [r for r in rows if r["mode"] == mode]
        stats = {"distinctBootIds": len({r.pop("boot") for r in group}),
                 "distinctRandomUuids": len({r.pop("uuid") for r in group})}
        for key in ("prepareMs", "idleRssMiB", "toEditMs", "decodeMs", "throughExitMs", "peakRssMiB"):
            values = sorted(r[key] for r in group)
            stats[key] = {"median": round(median(values), 2), "p95": values[math.ceil(len(values) * .95) - 1]}
        summaries[mode] = stats
    report.update(summaries=summaries, samples=rows)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("toolchain", type=Path)
    parser.add_argument("--count", type=int, default=4)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-node-lifecycle-") as directory:
        root = Path(directory).resolve() / "probe"
        root.mkdir()
        print(json.dumps(compare(args, root), indent=2))
