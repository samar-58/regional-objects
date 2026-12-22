"""Build per REPORT.md, then run with python3 run.py (macOS).

Optional full-payload mode (see payload-report.md):
    python3 run.py --release --payload 4096 --lanes 4 --wall 1800 \
        --log qualification/density/payload-progress.jsonl
"""
from pathlib import Path
import argparse
import json
import math
import os
import resource
import select
import shutil
import sqlite3
import subprocess
import tempfile
import time

GIB = 1 << 30
DUE = 4_102_444_800
ROOT = Path(__file__).resolve().parents[2]
start = time.monotonic()

ap = argparse.ArgumentParser()
ap.add_argument("--payload", type=int, help="serialized payload bytes per request")
ap.add_argument("--lanes", type=int, default=1, help="parallel send lanes (payload mode)")
ap.add_argument("--target", type=int, default=100000)
ap.add_argument("--release", action="store_true", help="use target/release binary")
ap.add_argument("--wall", type=float, default=1200, help="wall-clock budget, seconds")
ap.add_argument("--log", type=Path, help="append JSON progress lines here (fsynced)")
opts = ap.parse_args()
if opts.target < 1 or not (1 <= opts.lanes <= 64):
    ap.error("target must be positive and lanes must be between 1 and 64")
if opts.payload is None and opts.lanes != 1:
    ap.error("parallel seeding requires --payload")
if opts.payload is not None and not (64 <= opts.payload <= 60 * 1024):
    ap.error("use a serialized payload of 64 to 61440 bytes")
if not math.isfinite(opts.wall) or opts.wall <= 0:
    ap.error("wall budget must be finite and positive")
BIN = ROOT / ("target/release" if opts.release else "target/debug") / "density-drill"
WALL = opts.wall
logf = open(opts.log, "a") if opts.log else None


def say(*parts, **record):
    print(*parts, flush=True)
    if logf:
        record.setdefault("event", parts[0] if parts else "")
        record["t"] = round(time.monotonic() - start, 3)
        record["wall_clock"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
        logf.write(json.dumps(record) + "\n")
        logf.flush()
        os.fsync(logf.fileno())


def footprint(root):
    size = cached = 0
    for path in root.rglob("*"):
        try:
            stat = path.stat()
        except FileNotFoundError:
            continue  # Runtime evicts files and unlinks journals between samples.
        size += max(stat.st_size, stat.st_blocks * 512)
        cached += path.suffix == ".sqlite"
    return size, cached


def rss_kib(pid):
    try:
        return int(subprocess.check_output(["ps", "-o", "rss=", "-p", str(pid)], text=True))
    except (subprocess.CalledProcessError, ValueError):
        return 0


def authority_count(db):
    """Count published density heads straight from the authority file."""
    conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
    try:
        return conn.execute(
            "SELECT count(*), sum(rev = 1), sum(due = ?), sum(snapshot IS NOT NULL),"
            " sum(length(snapshot)) FROM heads WHERE key LIKE 'approval/density/%'",
            (DUE,)).fetchone()
    finally:
        conn.close()


say("start", mode="payload" if opts.payload else "default", payload=opts.payload,
    lanes=opts.lanes, target=opts.target, binary=str(BIN.relative_to(ROOT)), wall=WALL)
with tempfile.TemporaryDirectory(prefix="regional-density-") as tmp:
    root = Path(tmp)
    db = root / "authority"
    peak = {"rss_kib": 0, "bytes": 0}

    def guard(pid=None):
        used, cached = footprint(root)
        free = shutil.disk_usage(root).free
        peak["bytes"] = max(peak["bytes"], used)
        if pid:
            peak["rss_kib"] = max(peak["rss_kib"], rss_kib(pid))
        if used >= 9 * GIB or free <= 20 * GIB or time.monotonic() - start >= WALL:
            say("guard tripped", used=used, free=free)
            raise RuntimeError("density resource guard reached")
        return used, cached, free

    guard()
    argv = [BIN, "seed", db]
    if opts.payload:
        argv += [str(opts.payload), str(opts.lanes)]
    proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            text=True, bufsize=1)
    count, goal = 0, min(128, opts.target)
    stop = "target"
    try:
        while count < goal:
            end = min(count + 512, goal)
            used, _, free = guard(proc.pid)
            # Allow transient growth per turn (1 MiB, plus the payload) before a batch.
            if min(9 * GIB - used, free - 20 * GIB) <= (end - count) * ((1 << 20) + (opts.payload or 0)):
                stop = "space"
                break
            proc.stdin.write(f"{end}\n")
            proc.stdin.flush()
            while not select.select([proc.stdout], [], [], 1)[0]:
                guard(proc.pid)
            assert int(proc.stdout.readline()) == end
            count = end
            used, cached, free = guard(proc.pid)
            elapsed = time.monotonic() - start
            if count == 128:
                # Includes the pilot's local cache and WAL: conservative upper estimate.
                projected = used * opts.target / count
                seconds = elapsed * opts.target / count
                say("pilot projected bytes/seconds", int(projected), round(seconds),
                    projected_bytes=int(projected), projected_seconds=round(seconds))
                # Cache is bounded; use authority growth plus space for a full cache and WAL.
                authority = sum(p.stat().st_size for p in root.glob("authority*") if p.is_file())
                per_head = max(authority / count, 4096 + (opts.payload or 0))
                space_budget = min(9 * GIB, free - 20 * GIB) - 256 * 2**20
                goal = min(opts.target, int(space_budget / per_head))
                if goal < opts.target:
                    stop = "space"
                say("goal", goal, goal=goal, per_head=round(per_head))
            if count == 128 or count % 10240 == 128 or count == goal or (logf and count % 2048 == 128):
                rss = rss_kib(proc.pid)
                say("count seconds bytes cached rss_KiB", count, round(elapsed, 2), used, cached, rss,
                    event="progress", count=count, seconds=round(elapsed, 2), bytes=used,
                    cached=cached, rss_kib=rss, free=free)
            if elapsed + 2 * elapsed / count * 512 >= WALL - 20:
                stop = "wall"
                break
        proc.stdin.close()
        assert proc.wait(timeout=30) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    if count == 0:
        raise SystemExit("No objects seeded within the resource budget")
    seed_seconds = time.monotonic() - start
    child_peak = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss  # bytes on macOS
    used, cached = footprint(root)
    authority = {p.name: p.stat().st_size for p in root.glob("authority*") if p.is_file()}
    say("closed", count, (used, cached), "authority_bytes", db.stat().st_size,
        count=count, stop=stop, seed_seconds=round(seed_seconds, 2), bytes=used, cached=cached,
        authority=authority, peak_bytes=peak["bytes"], peak_rss_kib_sampled=peak["rss_kib"],
        seed_maxrss_bytes=child_peak)
    guard()
    before = time.monotonic()
    argv = [BIN, "recover", db, str(count)]
    if opts.payload:
        argv += [str(opts.payload), str(opts.lanes)]
    out = subprocess.run(argv, check=True, capture_output=True, text=True,
                         timeout=min(60, WALL - (before - start)))
    recover_seconds = time.monotonic() - before
    say("fresh process passed; recovery seconds", round(recover_seconds, 3),
        event="recovered", recover_seconds=round(recover_seconds, 3),
        checked=out.stdout.strip(), recover_maxrss_bytes=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss)
    heads, rev1, due, snaps, snap_bytes = authority_count(db)
    say("authority heads rev1 due snapshots snapshot_bytes", heads, rev1, due, snaps, snap_bytes,
        event="authority", heads=heads, rev1=rev1, due=due, snapshots=snaps, snapshot_bytes=snap_bytes)
    assert heads == rev1 == due == snaps == count, "authority count mismatch"
    used, cached = footprint(root)
    say("done", event="done", count=count, total_seconds=round(time.monotonic() - start, 2),
        bytes=used, peak_bytes=peak["bytes"])
    if count != opts.target:
        raise SystemExit(f"Partial density run: recovered {count} of {opts.target} requested objects")
