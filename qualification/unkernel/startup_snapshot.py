"""Compare two embedded release builds on macOS or Linux using /usr/bin/time.

From the repository root, build with --no-default-features and copy that
executable to a temporary file. Rebuild with default features, then run
python3 -B qualification/unkernel/startup_snapshot.py /path/to/source-build
Both builds need the same Cargo toolchain, SDK and profile. Keep their build
sources available for the control. Use GNU time on Linux.
"""
import argparse
import hashlib
import json
import math
import os
import re
import subprocess
import time
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
GUEST = ROOT / "guests/embedded/target/release/regional-embedded-guest"
REQUEST = b'{"command":"sort input > output && cat output","files":{"input":"b\\na\\n"}}'
EXPECTED = {"text": "a\nb\n", "exit_code": 0, "files": {"input": "b\na\n", "output": "a\nb\n"}}


def sample(binary, reject, baseline):
    mac = os.uname().sysname == "Darwin"
    timer = ["-l"] if mac else ["-f", "%M maximum resident set size"]
    command = ["/usr/bin/time", *timer, binary, "--macos-sandbox" if mac else "--linux-sandbox"]
    if baseline:
        command.append("--wasm-baseline-only")
    start = time.monotonic()
    proc = subprocess.run(command, cwd="/", env={}, input=b"{}" if reject else REQUEST,
                          capture_output=True, timeout=35, check=False)
    wall = (time.monotonic() - start) * 1000
    if reject:
        # Reaches request validation after loading JS. No Wasm kernel starts.
        errors = [line for line in proc.stderr.splitlines() if line.startswith(b"{")]
        if (proc.returncode != 2 or proc.stdout or len(errors) != 1
                or json.loads(errors[0]).get("error") != "invalid_request"):
            raise ValueError(f"unexpected rejection from {binary}: {proc.stderr!r}")
    elif proc.returncode or json.loads(proc.stdout) != EXPECTED:
        raise ValueError(f"unexpected edit from {binary}: {proc.stderr!r}")
    measurement = re.search(rb"(\d+)\s+maximum resident set size", proc.stderr)
    if not measurement:
        raise ValueError("cannot read peak RSS from /usr/bin/time")
    rss = int(measurement[1])
    return {"wallMs": round(wall, 2), "rssMiB": round(rss / (2**20 if mac else 1024), 2)}


def run(source, snapshot, count):
    binaries = {"source": source, "snapshot": snapshot}
    digests = {}
    for key, path in binaries.items():
        with path.open("rb") as stream:
            digests[key] = hashlib.file_digest(stream, "sha256").hexdigest()
    if len(set(digests.values())) != 2:
        raise ValueError("supply distinct source and snapshot builds")
    report = {"system": os.uname().sysname, "machine": os.uname().machine,
              "guestMiB": 64, "jit": True, "sandbox": True,
              "sha256": digests, "samplesPerMode": count, "workloads": []}
    for baseline in (False, True):
        for reject in (True, False):
            samples = {key: [] for key in binaries}
            for index in range(-1, count):
                for key in list(binaries)[::1 if index % 2 == 0 else -1]:
                    result = sample(binaries[key], reject, baseline)
                    if index >= 0:  # Discard one warm-up pair. Every process is new.
                        samples[key].append(result)
            summary = {}
            for key, rows in samples.items():
                summary[key] = {}
                for field in rows[0]:
                    values = sorted(row[field] for row in rows)
                    summary[key][field] = {"median": median(values),
                                           "p95": values[math.ceil(count * 0.95) - 1]}
            report["workloads"].append({"wasm": "baseline" if baseline else "tiered",
                                        "command": "reject" if reject else "edit",
                                        "summary": summary, "samples": samples})
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("--snapshot", type=Path, default=GUEST)
    parser.add_argument("--count", type=int, default=11)
    args = parser.parse_args()
    if os.uname().sysname not in ("Darwin", "Linux") or args.count < 1:
        parser.error("use macOS or Linux and a positive sample count")
    print(json.dumps(run(args.source.resolve(strict=True), args.snapshot.resolve(strict=True),
                         args.count), indent=2))
