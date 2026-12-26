#!/usr/bin/env python3
"""Replay one fixed repair trace through one local execution slot."""
import argparse
from collections import Counter
import math
import os
from pathlib import Path
import platform
import re
import subprocess
import tempfile
import time

from container_control import control
from embedded import embedded
from meter import Meter
from repair import InvalidRepair, canonical, exercise, manifest, sha

ROOT = Path(__file__).resolve().parents[2]


def reason(error):
    # Exceptions from HTTP and subprocess helpers can include credentials or file contents.
    status = re.search(r"returned HTTP (\d{3}), expected", str(error))
    if status:
        return "HTTP " + status[1]
    return str(error) if isinstance(error, InvalidRepair) else type(error).__name__


def dispatch(backend, folder, trace, task, epoch):
    arrival = epoch + task["arrivalMs"] / 1000
    deadline = arrival + trace["deadlineMs"] / 1000
    if arrival > time.monotonic():
        time.sleep(max(0, arrival - time.monotonic()))
    start = time.monotonic()
    row = dict(task, queueMs=round(1000 * (start - arrival), 3), stagesMs={}, jobs=[])
    if start >= deadline:
        row.update(status="skipped", reason="deadline in queue")
        return row
    try:
        with backend.session(row):
            exercise(backend, folder, row, trace["waitMs"], deadline)
        if time.monotonic() > deadline:
            raise TimeoutError
        row["status"] = "verified"
    except (TimeoutError, subprocess.TimeoutExpired):
        row.update(status="timeout", reason="deadline or command timeout")
    except Exception as exc:
        failure = reason(exc)
        status = "invalid" if isinstance(exc, InvalidRepair) else "error"
        if failure.startswith("HTTP ") and row.get("stage") in ("submitBuild", "submitBroken"):
            status = "rejected"
        row.update(status=status, reason=failure)
    row["latencyMs"] = round(1000 * (time.monotonic() - arrival), 3)
    return row


def score(trace, rows, seconds, resources, rate, block_error=None):
    ids = [t["id"] for t in trace["tasks"]]
    if len(set(ids)) != len(ids) or [row["id"] for row in rows] != ids:
        raise ValueError("expected exactly one ordered outcome per offered task")
    counts = Counter(row["status"] for row in rows)
    n = counts["verified"]
    times = sorted(round(row["latencyMs"] - trace["waitMs"], 3)
                   for row in rows if row["status"] == "verified")
    rank = math.ceil(0.95 * len(ids))
    p95 = times[rank - 1] if n >= rank else None
    bundles = {row["bundleSha256"] for row in rows if row["status"] == "verified"}
    quality = (not block_error and not counts["invalid"] and len(bundles) == 1
               and n / len(ids) >= .99 and p95 is not None and p95 <= 30_000)
    result = dict(offered=len(ids), started=len(ids) - counts["skipped"], outcomes=dict(counts),
                  verified=n, verifiedPerServerHour=n * 3600 / seconds, observationSeconds=seconds,
                  admittedJobs=sum(len(r.get("admittedJobs", [])) for r in rows),
                  terminalJobsObserved=sum(len(r.get("jobs", [])) for r in rows),
                  launchesObserved=sum(r.get("launchesObserved", 0) for r in rows),
                  p95ExcludingWaitMs=p95, qualityPassed=quality, distinctBundles=len(bundles))
    if resources["valid"]:
        if n:
            result.update(cpuSecondsPerVerified=resources["cpuSeconds"] / n,
                          memoryGiBSecondsPerVerified=resources["memoryGiBSeconds"] / n)
        if rate is not None:
            spend = seconds / 3600 * rate
            result["normalizedHostOnly"] = dict(usdPerHour=rate, usd=spend,
                                                usdPerVerified=spend / n if n else None,
                                                verifiedPerUsd=n / spend)
    return result


def host_info():
    info = dict(os=platform.system(), kernel=platform.release(), architecture=platform.machine(),
                logicalCPUs=os.cpu_count(), python=platform.python_version())
    if info["os"] == "Linux":
        cpu = Path("/proc/cpuinfo").read_text().splitlines()
        info["model"] = next((s.partition(":")[2].strip() for s in cpu if s.startswith("model name")), None)
        info["memoryBytes"] = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE")
    return info


def run(args, trace):
    payload = canonical(trace) + b"\n"
    args.out.mkdir(mode=0o700)
    (args.out / "manifest.json").write_bytes(payload)
    def git(*flags):
        return subprocess.check_output(["git", *flags], cwd=ROOT, text=True).strip()

    metadata = dict(backend=args.backend, gitHead=git("rev-parse", "HEAD"),
                    dirtyCheckout=bool(git("status", "--porcelain")), host=host_info())
    adapter = control if args.backend == "container" else embedded
    rows = []
    error = None
    with (args.out / "outcomes.jsonl").open("xb") as stream:
        def save(row):
            stream.write(canonical(row) + b"\n")
            stream.flush()
            rows.append(row)

        with tempfile.TemporaryDirectory(prefix="ro-repair-") as tmp:
            work = Path(tmp).resolve()
            meter = Meter(work, args.slice, args.service_cgroup, args.backend)
            meter.start()
            start = time.monotonic()
            epoch = drain = None
            try:
                with adapter(work, args, meter, metadata) as backend:
                    epoch = time.monotonic()
                    for task in trace["tasks"]:
                        save(dispatch(backend, work, trace, task, epoch))
                    drain = time.monotonic()
            except Exception as exc:
                error = reason(exc)
                for task in trace["tasks"][len(rows):]:
                    save(dict(task, status="skipped", reason="block failed"))
            end = time.monotonic()
            resources = meter.finish()
    summary = score(trace, rows, end - start, resources, args.host_usd_hour, error)
    report = dict(version=1, manifestSha256=sha(payload), metadata=metadata,
                  startupSeconds=epoch - start if epoch else None,
                  drainSeconds=end - drain if drain else None, blockError=error,
                  resources=resources, summary=summary)
    (args.out / "report.json").write_bytes(canonical(report) + b"\n")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["unkernel", "native", "container"])
    parser.add_argument("--out", type=Path, required=True, help="new private directory")
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--interval-ms", type=int, default=0, help="zero offers the whole batch at once")
    parser.add_argument("--wait-ms", type=int, default=0)
    parser.add_argument("--deadline-ms", type=int, default=90_000)
    parser.add_argument("--slice", help="fresh top-level systemd slice containing the driver")
    parser.add_argument("--service-cgroup", action="append", default=[], type=Path,
                        help="additional disjoint service cgroup under /sys/fs/cgroup")
    parser.add_argument("--host-usd-hour", type=float, help="optional normalized host rate")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path,
                        default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--bun-tools", type=Path, help="verified offline Bun directory for unkernel")
    parser.add_argument("--bun-root", type=Path, help="exported Linux root with Bun for native")
    parser.add_argument("--guest-cgroup", type=Path, help="delegated cgroup for native guests")
    parser.add_argument("--busybox", type=Path, default=Path("/bin/busybox"))
    parser.add_argument("--image", default="oven/bun:1.3.1", help="local Docker image")
    parser.add_argument("--policy", choices=["warm", "stop"], default="warm")
    args = parser.parse_args()
    if args.out.exists() or not args.out.parent.is_dir():
        parser.error("use a new output directory under an existing parent")
    if args.backend == "unkernel" and not args.bun_tools:
        parser.error("unkernel requires --bun-tools")
    if args.backend == "native" and not (args.bun_root and args.guest_cgroup):
        parser.error("native requires --bun-root and --guest-cgroup")
    if args.slice and not re.fullmatch(r"robench[a-z0-9]+\.slice", args.slice):
        parser.error("expected a fresh slice such as robench123.slice")
    if not args.slice and (args.service_cgroup or args.host_usd_hour is not None):
        parser.error("resource and rate options require --slice")
    if args.host_usd_hour is not None and not (0 < args.host_usd_hour < math.inf):
        parser.error("expected a positive finite rate")
    try:
        trace = manifest(args.count, args.seed, args.interval_ms, args.wait_ms, args.deadline_ms)
        report = run(args, trace)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    result = report["summary"]
    print(f'{result["verified"]}/{result["offered"]} verified. Report saved in {args.out}')
    if report["blockError"]:
        print("Block failed.", report["blockError"])
    if not report["resources"]["valid"]:
        print("Diagnostic only.", ", ".join(report["resources"]["errors"]))
    return int(not result["qualityPassed"] or result["verified"] != result["offered"]
               or bool(args.slice and not report["resources"]["valid"]))


if __name__ == "__main__":
    raise SystemExit(main())
