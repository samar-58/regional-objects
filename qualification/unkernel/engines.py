"""Measure fresh-process shell requests on macOS with Node and the Rust/V8 release binary."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
from statistics import median
import subprocess
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
SHELL = ROOT / "guest-shell"
WORKLOADS = {
    "edit": ("sort input > output && cat output", "a\nb\n"),
    "loop": ("i=0; while [ $i -lt 12000 ]; do i=$((i+1)); done; echo $i", "12000\n"),
}


def sample(argv, name):
    command, text = WORKLOADS[name]
    files = {"input": "b\na\n"}
    data = json.dumps({"command": command, "files": files}).encode()
    start = time.monotonic()
    result = subprocess.run(["/usr/bin/time", "-l", *argv], input=data, capture_output=True,
                            timeout=35, cwd="/", env={}, check=True)
    elapsed = round((time.monotonic() - start) * 1000, 1)
    if name == "edit":
        files["output"] = text
    if json.loads(result.stdout) != {"text": text, "exit_code": 0, "files": files}:
        raise ValueError("unexpected guest output")
    rss = int(re.search(rb"(\d+)\s+maximum resident set size", result.stderr)[1])
    return {"wallMs": elapsed, "peakRssMiB": round(rss / 2**20, 1)}


def run(binary, count):
    if os.uname().sysname != "Darwin":
        raise SystemExit("This measurement uses macOS /usr/bin/time -l.")
    node = shutil.which("node")
    commands = {
        "node": [node, "--experimental-wasm-jspi", "--disable-warning=ExperimentalWarning",
                 "--permission", "--max-old-space-size=128", "--max-semi-space-size=16",
                 f"--allow-fs-read={SHELL}", str(SHELL / "src/main.mjs")],
        "embedded": [str(binary)],
    }
    with binary.open("rb") as stream:
        fingerprint = hashlib.file_digest(stream, "sha256").hexdigest()
    report = {
        "machine": os.uname().machine,
        "node": subprocess.check_output([node, "--version"], text=True).strip(),
        "embeddedSha256": fingerprint,
        "sdk": json.loads((SHELL / "node_modules/unkernel/package.json").read_text())["version"],
        "guestMiB": 64, "samplesPerMode": count, "workloads": [],
    }
    for name in WORKLOADS:
        for jit in (True, False):
            samples = {key: [] for key in commands}
            for index in range(count):
                for key in list(commands)[::1 if index % 2 == 0 else -1]:
                    argv = commands[key] + ([] if jit else ["--no-jit"])
                    samples[key].append(sample(argv, name))
            medians = {key: {k: median(row[k] for row in rows) for k in rows[0]}
                       for key, rows in samples.items()}
            report["workloads"].append({"command": name, "jit": jit, "median": medians, "samples": samples})
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--count", type=int, default=5)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("--count must be positive")
    print(json.dumps(run(args.binary.resolve(strict=True), args.count), indent=2))
