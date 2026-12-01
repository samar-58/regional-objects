"""Run the pilot and full local SQLite fixture from a pinned release binary."""

import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import signal
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
GIB = 1024 ** 3
FLAGS = ["--rate", "0.2", "--peer-rate", "0.1", "--concurrency", "3",
         "--hot-keys", "128", "--cold-keys", "512", "--hot-percent", "10"]


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def write_json(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2) + "\n")
    temporary.replace(path)


def sysctl(name):
    return subprocess.check_output(["sysctl", "-n", name], text=True).strip()


def run_phase(name, phase_flags, binary, harness, fixture, out):
    command = [sys.executable, str(harness), "--server-bin", str(binary),
               *phase_flags, *FLAGS]
    env = {"PATH": os.defpath, "TMPDIR": str(fixture)}
    report = {"command": command, "start_utc": now()}
    start = last_wall = time.time()
    start_clock = last_clock = time.monotonic()
    max_fixture = max_gap = 0
    min_free = shutil.disk_usage(fixture).free
    guard_error = None
    report["status"] = "running"
    write_json(out / f"{name}-timing.json", report)
    with (out / f"{name}.json").open("w") as stream:
        process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=stream,
                                   stderr=subprocess.DEVNULL, start_new_session=True)
        try:
            while True:
                wall = time.time()
                clock = time.monotonic()
                if wall - last_wall > 65:
                    with (out / f"{name}-gaps.jsonl").open("a") as gaps:
                        gaps.write(json.dumps({"observed_utc": now(),
                                               "wall_gap_seconds": wall - last_wall,
                                               "monotonic_gap_seconds": clock - last_clock}) + "\n")
                max_gap = max(max_gap, wall - last_wall)
                last_wall, last_clock = wall, clock
                free = shutil.disk_usage(fixture).free
                size = 0
                for path in fixture.rglob("*"):
                    try:
                        size += path.stat().st_size if path.is_file() else 0
                    except FileNotFoundError:
                        # The harness removes its own temporary directory on exit.
                        continue
                max_fixture = max(max_fixture, size)
                min_free = min(min_free, free)
                report.update(updated_utc=now(), wall_seconds=wall - start,
                              monotonic_seconds=clock - start_clock,
                              peak_sampled_fixture_bytes=max_fixture,
                              minimum_sampled_free_bytes=min_free,
                              max_wall_gap_seconds=max_gap)
                write_json(out / f"{name}-timing.json", report)
                if free < 20 * GIB or size >= 2 * GIB:
                    guard_error = "disk_reserve" if free < 20 * GIB else "fixture_cap"
                    signal_group(process, signal.SIGINT)
                    break
                try:
                    process.wait(timeout=1 if name == "pilot" else 30)
                    break
                except subprocess.TimeoutExpired:
                    continue
        finally:
            if process.poll() is None:
                signal_group(process, signal.SIGINT)
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    signal_group(process, signal.SIGKILL)
                    process.wait()
    report.update(end_utc=now(), wall_seconds=time.time() - start,
                  monotonic_seconds=time.monotonic() - start_clock,
                  exit_code=process.returncode, guard_error=guard_error,
                  status="finished")
    write_json(out / f"{name}-timing.json", report)
    return process.returncode == 0 and guard_error is None


def signal_group(process, signum):
    try:
        os.killpg(process.pid, signum)
    except ProcessLookupError:
        pass


def summary(phase, out):
    timing = json.loads((out / f"{phase}-timing.json").read_text())
    try:
        report = json.loads((out / f"{phase}.json").read_text())
    except json.JSONDecodeError:
        report = {"passed": False, "failure": "missing_harness_report"}
    result = {**timing, "harness_passed": report["passed"]}
    if "failure" in report:
        result["harness_failure"] = report["failure"]
    if "soak" in report:
        soak = report["soak"]
        result["soak_monotonic_seconds"] = soak["elapsed_seconds"]
        result["tenants"] = {}
        for tenant, rate in (("a", 0.2), ("b", 0.1)):
            stats = soak["tenants"][tenant]
            admitted = stats["outcomes"].get("200", 0)
            result["tenants"][tenant] = {
                "scheduled": math.ceil(rate * report["settings"]["duration"]),
                "admitted": admitted,
                "admitted_per_wall_second": admitted / timing["wall_seconds"],
                "client_skipped": stats["outcomes"].get("client_skipped", 0),
                "p99_ms_upper_bound": stats["successful_round_trip_ms_upper_bounds"]["p99"],
                "max_seconds_without_success": stats["max_seconds_without_success"],
            }
    for key in ("before_restart", "after_restart", "restart_seconds"):
        if key in report:
            result[key] = report[key]
    if phase == "full":
        result["os_sleep"] = sleep_events(timing)
    write_json(out / f"{phase}-summary.json", result)


def sleep_events(timing):
    start = datetime.datetime.fromisoformat(timing["start_utc"])
    end = datetime.datetime.fromisoformat(timing["end_utc"])
    try:
        output = subprocess.check_output(["/usr/bin/pmset", "-g", "log"], text=True,
                                         timeout=30, stderr=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return {"status": "log_unavailable"}
    events = []
    for line in output.splitlines():
        if "Entering Sleep state" in line:
            event = "sleep"
        elif "Wake from" in line:
            event = "dark_wake" if "DarkWake from" in line else "wake"
        else:
            continue
        try:
            timestamp = datetime.datetime.strptime(line[:25], "%Y-%m-%d %H:%M:%S %z")
        except ValueError:
            continue
        if start <= timestamp <= end:
            events.append({"utc": timestamp.astimezone(datetime.timezone.utc).isoformat(),
                           "event": event})
    return {"status": "log_read", "events": events}


def main():
    os.umask(0o077)
    source_binary = Path(sys.argv[1]).resolve()
    with tempfile.TemporaryDirectory(prefix="regional-endurance-", dir="/private/tmp") as temp:
        private = Path(temp)
        fixture = private / "fixture"
        fixture.mkdir()
        binary = private / "regional-server"
        harness = private / "run.py"
        shutil.copy2(source_binary, binary)
        shutil.copy2(ROOT / "qualification/run.py", harness)
        write_json(HERE / "environment.json", {
            "binary_sha256": hashlib.file_digest(binary.open("rb"), "sha256").hexdigest(),
            "harness_sha256": hashlib.file_digest(harness.open("rb"), "sha256").hexdigest(),
            "hardware_model": sysctl("hw.model"),
            "cpu": sysctl("machdep.cpu.brand_string"),
            "logical_cpus": os.cpu_count(),
            "memory_bytes": int(sysctl("hw.memsize")),
            "macos": platform.mac_ver()[0],
            "architecture": platform.machine(),
            "backend": "SQLite",
            "disk_reserve_bytes": 20 * GIB,
            "fixture_cap_bytes": 2 * GIB,
        })
        pilot_passed = run_phase("pilot", ["--duration", "5"], binary, harness, fixture, HERE)
        summary("pilot", HERE)
        if not pilot_passed:
            return 1
        full_passed = run_phase("full", ["--full"], binary, harness, fixture, HERE)
        summary("full", HERE)
        return 0 if full_passed else 1


if __name__ == "__main__":
    sys.exit(main())
