"""Build per REPORT.md, then run with python3 run.py (macOS)."""
from pathlib import Path
import select
import shutil
import subprocess
import tempfile
import time

GIB = 1 << 30
BIN = Path(__file__).resolve().parents[2] / "target/debug/density-drill"
start = time.monotonic()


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


with tempfile.TemporaryDirectory(prefix="regional-density-") as tmp:
    root = Path(tmp)
    db = root / "authority"
    def guard():
        used, cached = footprint(root)
        free = shutil.disk_usage(root).free
        if used >= 9 * GIB or free <= 20 * GIB or time.monotonic() - start >= 1200:
            raise RuntimeError("density resource guard reached")
        return used, cached, free

    guard()
    proc = subprocess.Popen([BIN, "seed", db], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            text=True, bufsize=1)
    count, goal = 0, 128
    try:
        while count < goal:
            end = min(count + 512, goal)
            used, _, free = guard()
            # Allow 1 MiB transient growth per turn before dispatching a batch.
            if min(9 * GIB - used, free - 20 * GIB) <= (end - count) * (1 << 20):
                break
            proc.stdin.write(f"{end}\n")
            proc.stdin.flush()
            while not select.select([proc.stdout], [], [], 1)[0]:
                guard()
            assert int(proc.stdout.readline()) == end
            count = end
            used, cached, free = guard()
            elapsed = time.monotonic() - start
            if count == 128:
                # Includes the pilot's local cache and WAL: conservative upper estimate.
                projected = used * 100000 / count
                seconds = elapsed * 100000 / count
                print("pilot projected bytes/seconds", int(projected), round(seconds), flush=True)
                # Cache is bounded; use authority growth plus space for a full cache and WAL.
                per_head = max(db.stat().st_size / count, 4096)
                space_budget = min(9 * GIB, free - 20 * GIB) - 256 * 2**20
                goal = min(100000, int(space_budget / per_head))
            if count == 128 or count % 10240 == 128 or count == goal:
                rss = subprocess.check_output(["ps", "-o", "rss=", "-p", str(proc.pid)], text=True).strip()
                print("count seconds bytes cached rss_KiB", count, round(elapsed, 2), used, cached, rss, flush=True)
            if elapsed + 2 * elapsed / count * 512 >= 1180:
                break
        proc.stdin.close()
        assert proc.wait(timeout=5) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    print("closed", count, footprint(root), "authority_bytes", db.stat().st_size, flush=True)
    guard()
    before = time.monotonic()
    subprocess.run([BIN, "recover", db, str(count)], check=True, timeout=min(30, 1200-(before-start)))
    print("fresh process passed; recovery seconds", round(time.monotonic()-before, 3), flush=True)
