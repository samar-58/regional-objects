#!/usr/bin/env python3
"""Time jobs on a large pinned project in the embedded and native guests.

Reports the first job, which opens the project, then jobs on the same revision,
and jobs that each follow a one-file edit. Every result is checked.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
from statistics import median
import sys
import tempfile
import time
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "qualification/unkernel"))
from durable_node import require  # noqa: E402
from jobs import SCRATCH, SOURCE, TENANT, TERMINAL_STATUSES, JobsDrill  # noqa: E402

COMMAND = "cat src/d7/f3 && echo built > out"


def measure(args, work, native):
    work.mkdir()
    drill = JobsDrill(work, SimpleNamespace(backend="sqlite", guest=args.guest, bin_dir=args.bin_dir,
                                            native=args.native if native else None))
    drill.settings["REGIONAL_LIMITS"] = json.dumps(dict(tenant_rps=500, tenant_burst=1000))
    source = work / "project"
    for i in range(args.files):
        path = source / f"src/d{i // 50}/f{i % 50}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(f"file {i}\n" * 200)
    (source / "src/d7/f3").write_text("version 0\n")
    with ExitStack() as stack:
        drill.owner(stack, "scale")
        drill.upload("import-workspace", f"agent/{TENANT}/{SOURCE}", source)
        drill.upload("import-workspace", f"agent/{TENANT}/{SCRATCH}")
        with drill.worker(port=drill.port) as worker:
            serial = 0

            def job(expected):
                nonlocal serial
                serial += 1
                root = drill.workspace(SOURCE)["workspace"]
                began = time.monotonic()
                drill.submit_job(f"j{serial}", drill.job_payload(root["digest"], COMMAND))
                while (done := drill.inspect_job(f"j{serial}"))["status"] not in TERMINAL_STATUSES:
                    require(worker.poll() is None, "the worker exited")
                    time.sleep(0.01)
                require(done["result"]["text"] == expected, f"wrong result: {done['result']}")
                return (time.monotonic() - began) * 1000

            first = job("version 0\n")
            same = [job("version 0\n") for _ in range(args.jobs)]
            edited = []
            for i in range(1, args.jobs + 1):
                root = drill.workspace(SOURCE)["workspace"]
                drill.write_workspace_file(SOURCE, "src/d7/f3", f"version {i}\n".encode(), base=root["digest"],
                                           generation=root["generation"], op_id=f"edit-{i}")
                edited.append(job(f"version {i}\n"))
    return {"first_ms": round(first), "same_revision_ms": round(median(same)), "after_edit_ms": round(median(edited))}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--files", type=int, default=5000)
    parser.add_argument("--jobs", type=int, default=10)
    parser.add_argument("--native", type=Path, required=True, metavar="BUSYBOX")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    args = parser.parse_args()
    require(args.files >= 400, "use at least 400 files")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-scale-") as directory:
        work = Path(directory).resolve()
        print(json.dumps({"files": args.files, "embedded": measure(args, work / "embedded", False),
                          "native": measure(args, work / "native", True)}, indent=2))


if __name__ == "__main__":
    main()
