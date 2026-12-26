#!/usr/bin/env python3
"""Run the same awkward commands in the embedded and native guests and compare what was saved.

Each command is a job on the same pinned project. Both guests must report the
same exit code and text, and the saved revision must have the same digest, which
covers every path, mode, link and byte.

    cargo build --release --locked -p regional-server -p regional-worker -p regional-native-guest
    python3 qualification/native/parity.py --native /bin/busybox
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "qualification/unkernel"))
from durable_node import require  # noqa: E402
from jobs import SCRATCH, SOURCE, TENANT, TERMINAL_STATUSES, JobsDrill  # noqa: E402

COMMANDS = {
    "no change": "cat a.txt >/dev/null; ls -R >/dev/null",
    "append": "echo more >> a.txt",
    "same bytes": "cp a.txt t && mv t a.txt",
    "truncate": ": > a.txt",
    "overwrite a middle range": "printf XY | dd of=big.bin bs=1 seek=200000 conv=notrunc 2>/dev/null",
    "grow a large file": "cat big.bin big.bin > bigger.bin",
    "sparse file": "dd if=/dev/zero of=sparse bs=1 count=1 seek=300000 2>/dev/null",
    "delete a file": "rm a.txt",
    "delete a directory": "rm -r deep",
    "delete everything": "rm -rf ./* && ls -A",
    "replace a directory in place": "rm -r deep && mkdir deep && echo n > deep/new",
    "same name after replacing": "rm -r deep && mkdir -p deep/one && echo z > deep/one/f1",
    "directory to file": "rm -r deep && echo file > deep",
    "file to directory": "rm a.txt && mkdir a.txt && echo x > a.txt/in",
    "file to link": "rm a.txt && ln -s big.bin a.txt",
    "link to file": "rm link && echo real > link",
    "write through a link": "echo via >> link",
    "retarget a link": "ln -sfn deep/one/f1 link",
    "dangling link": "ln -s nowhere dangling",
    "rename a file over another": "mv a.txt big.bin",
    "rename a directory": "mv deep moved",
    "swap two directories": "mv deep t && mv other deep && mv t other",
    "rename then recreate": "mv deep/one deep/kept && mkdir deep/one && echo r > deep/one/r",
    "executable bit": "chmod +x a.txt && chmod -x run.sh",
    "odd modes": "chmod 600 a.txt && mkdir -m 700 private && echo p > private/p && chmod 750 other",
    "read-only file": "echo ro > ro && chmod 444 ro",
    "read-only directory": "mkdir locked && echo l > locked/l && chmod 555 locked",
    "empty directory": "mkdir -p empty/nested",
    "empty file": "touch zero",
    "unusual names": "echo s > 'a b' && echo u > 'é' && echo d > '-dash' && echo q > \"it's\"",
    "deep path": "mkdir -p p/q/r/s/t/u/v && echo d > p/q/r/s/t/u/v/w",
    "many files": "mkdir many && i=0; while [ $i -lt 400 ]; do echo $i > many/$i; i=$((i+1)); done",
    "temporary files leave nothing": "mkdir t && echo x > t/x && rm -r t",
    "open file deleted": "exec 3> gone; echo x >&3; rm gone; echo y >&3",
    "failing command keeps its edits": "echo kept > kept; exit 9",
    "killed command": "echo before > before; kill -9 $$",
    "scratch is not saved": "echo t > /tmp/t && cat /tmp/t",
    "output on both streams": "echo out; echo err >&2; ls missing",
}

# The embedded guest's filesystem has no hard links. Both names are saved as files.
NATIVE_ONLY = {"hard link": ("ln a.txt twin && echo both >> twin && cat a.txt", "alpha\nboth\n")}


def outcomes(args, work, native):
    work.mkdir()
    drill = JobsDrill(work, SimpleNamespace(backend="sqlite", guest=args.guest, bin_dir=args.bin_dir,
                                            native=args.native if native else None))
    drill.settings["REGIONAL_LIMITS"] = json.dumps(dict(tenant_rps=500, tenant_burst=1000))
    source = work / "project"
    for name, data in {"a.txt": b"alpha\n", "big.bin": bytes(i * 7 % 251 for i in range(400_000)),
                       "deep/one/f1": b"1\n", "deep/one/f2": b"2\n", "deep/two/f3": b"3\n",
                       "other/o": b"o\n", "run.sh": b"#!/bin/sh\necho run\n"}.items():
        path = source / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        path.chmod(0o755 if name.endswith(".sh") else 0o644)
    for path in [source, *source.rglob("*")]:
        if path.is_dir():
            path.chmod(0o755)
    (source / "link").symlink_to("a.txt")
    with ExitStack() as stack:
        drill.owner(stack, "parity")
        drill.upload("import-workspace", f"agent/{TENANT}/{SOURCE}", source)
        drill.upload("import-workspace", f"agent/{TENANT}/{SCRATCH}")
        head = drill.workspace(SOURCE)["workspace"]["digest"]
        results = {"input": head}
        commands = {**COMMANDS, **({n: c for n, (c, _) in NATIVE_ONLY.items()} if native else {})}
        with drill.worker(port=drill.port) as worker:
            for i, (name, command) in enumerate(commands.items()):
                job = f"case-{i}"
                drill.submit_job(job, drill.job_payload(head, command))
                while (done := drill.inspect_job(job))["status"] not in TERMINAL_STATUSES:
                    require(worker.poll() is None, "the worker exited")
                    time.sleep(0.02)
                results[name] = [done["result"]["exit_code"], done["result"]["text"],
                                 (done["output"] or {}).get("digest")]
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--native", type=Path, required=True, metavar="BUSYBOX")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-parity-") as directory:
        work = Path(directory).resolve()
        embedded, native = (outcomes(args, work / name, name == "native") for name in ("embedded", "native"))
    different = {name: dict(embedded=embedded[name], native=native[name])
                 for name in embedded if embedded[name] != native[name]}
    for name, (_, text) in NATIVE_ONLY.items():
        if native[name][:2] != [0, text]:
            different[name] = dict(expected=text, native=native[name])
    print(json.dumps({"commands": len(COMMANDS), "different": different}, indent=2, ensure_ascii=False))
    require(not different, f"{len(different)} commands differ")


if __name__ == "__main__":
    main()
