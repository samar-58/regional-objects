#!/usr/bin/env python3
"""Measure v2 owner and replica resource growth on a disposable loopback cluster."""

import argparse
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import resource
import shutil
import signal
import sqlite3
import statistics
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from run import Client, Failure, Service, Stats, encode

MIB = 1024**2
# Reserve 512 MB for changes between polls, including concurrent builds.
SPACE_STOP = 12_512_000_000
CACHE_SLOTS = 1024
RETAIN_WINDOW = 1024
RECEIPTS_RETAINED = 4096


def parameters():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server-bin", default="target/release/regional-server")
    p.add_argument("--replica-bin", default="target/release/regional-replica")
    p.add_argument("--duration", type=int, default=330)
    p.add_argument("--sample-every", type=int, default=10)
    p.add_argument("--restart-every", type=int, default=80)
    p.add_argument("--rate", type=int, default=80, help="scheduled HTTP calls per second")
    p.add_argument("--long-keys", type=int, default=2)
    p.add_argument("--hot-keys", type=int, default=4)
    p.add_argument("--cold-keys", type=int, default=1056)
    a = p.parse_args()
    if not (1 <= a.rate <= 2000 and 1 <= a.long_keys <= 8 and 1 <= a.hot_keys
            and a.cold_keys > CACHE_SLOTS and 0 < a.sample_every < a.restart_every
            and a.restart_every * 3 < a.duration):
        p.error("use 1–2000 rps, 1–8 long keys, positive hot keys, >1024 cold keys, "
                "and intervals allowing at least three restarts")
    return a


class Cluster(Service):
    def ready(self, client):
        # The parent helper polls at 100 ms, which quantizes short recovery times.
        until = time.monotonic() + 30
        while self.process.poll() is None and time.monotonic() < until:
            if client.request("GET", "/ready")[0] == "200":
                return
            time.sleep(.002)
        raise Failure("server_not_ready")


class Workload:
    def __init__(self, args, client, token):
        self.groups = {group: [f"{group}-{i}" for i in range(size)] for group, size in
                       (("long", args.long_keys), ("hot", args.hot_keys), ("cold", args.cold_keys))}
        self.client = client
        self.token = token
        self.expires = int(time.time()) + args.duration + 86400
        self.turns = Counter()
        self.accesses = Counter()
        self.latest = {}
        self.archived = {key: deque(maxlen=3) for key in self.groups["long"]}
        self.sequence = 0

    def write(self, key):
        turn = self.turns[key]
        event = f"e-{turn}"
        request_id = str(turn // 2)
        command = ({"type": "Approve", "request_id": request_id} if turn % 2 else
                   {"type": "Request", "request_id": request_id, "expires_at": self.expires})
        path = f"/v1/approval/{key}"
        status, digest, ms = self.client.request("POST", path + "/events", self.token,
                                                 encode({"event_id": event, "command": command}), event)
        if digest:
            self.turns[key] += 1
            receipt = (f"{path}/receipts/{event}", digest)
            self.latest[key] = receipt
            if key in self.archived and turn % 256 == 0:
                self.archived[key].append(receipt)
        return status, ms

    def read(self, receipt):
        path, expected = receipt
        status, digest, ms = self.client.request("GET", path, self.token)
        return ("receipt_mismatch" if status == "200" and digest != expected else status), ms

    def next(self):
        # Each 20-call block contains 12 long, 1 hot and 7 cold calls.
        slot = self.sequence % 20
        group = "hot" if slot == 19 else "cold" if slot % 3 == 0 else "long"
        keys = self.groups[group]
        key = keys[self.accesses[group] % len(keys)]
        self.sequence += 1
        self.accesses[group] += 1
        if group == "cold" and key in self.latest:
            return self.read(self.latest[key])
        return self.write(key)

    def historical_receipts(self):
        saved = set()
        for key in self.groups["long"] + self.groups["hot"]:
            if key in self.latest:
                saved.add(self.latest[key])
            saved.update(self.archived.get(key, ()))
        cold = self.groups["cold"]
        for key in (cold[0], cold[len(cold) // 2], cold[-1]):
            if key in self.latest:
                saved.add(self.latest[key])
        return sorted(saved)


def base_positions(directory, keys):
    result = []
    for i in range(3):
        path = directory / f"replica-{i}.sqlite"
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            row = {}
            for key in keys:
                full = "approval/a/" + key
                base = db.execute("SELECT seq FROM bases WHERE key=?", (full,)).fetchone()
                base_seq = base[0] if base else 0
                tail, = db.execute(
                    "SELECT count(*) FROM entries WHERE key=? AND seq > ?",
                    (full, base_seq),
                ).fetchone()
                row[key] = {"base_seq": base_seq, "tail_entries": tail}
            result.append(row)
    return result


def recover(cluster, workload, started, directory):
    keys = workload.groups["long"]
    saved = workload.historical_receipts()
    prior = {k: workload.turns[k] for k in keys}
    cluster.stop_server()  # SIGKILL + wait. Replicas and the cache root stay in place.
    positions = base_positions(directory, keys)
    with ThreadPoolExecutor(max_workers=len(keys)) as pool:
        launch = time.monotonic()
        cluster.start(workload.client)
        ready = time.monotonic()

        def probe(key):
            status, _ = workload.write(key)
            return key, {"status": status, "launch_to_commit_ms": (
                round((time.monotonic() - launch) * 1000, 3) if status == "200" else None)}

        probes = dict(pool.map(probe, keys))
    checks = Counter(workload.read(r)[0] for r in saved)
    return {"elapsed_s": round(launch - started, 3), "prior_commits": prior,
            "ready_ms": round((ready - launch) * 1000, 3), "keys": probes,
            "replica_positions_before_launch": positions, "receipt_checks": dict(checks),
            "receipts_sampled": len(saved)}


def disk_free(directory):
    return min(shutil.disk_usage(p).free for p in ("/", directory))


def space_check(directory):
    free = disk_free(directory)
    if free <= SPACE_STOP:
        raise Failure("free_space_guard")
    return free


def footprint(cluster, directory):
    procs = [cluster.process, *cluster.replicas]
    if any(p.poll() is not None for p in procs):
        raise Failure("service_exited")
    pids = ",".join(str(p.pid) for p in procs)
    ps = subprocess.check_output(["ps", "-o", "pid=,rss=", "-p", pids], text=True)
    rss = dict(tuple(map(int, line.split())) for line in ps.splitlines())
    if any(proc.pid not in rss for proc in procs):
        raise Failure("process_missing_during_rss_sample")
    row = {"server_rss_mib": rss[procs[0].pid] / 1024}
    size = Counter()
    for parent, _, files in os.walk(directory):
        for name in files:
            try:
                length = os.stat(os.path.join(parent, name)).st_size
            except FileNotFoundError:
                continue
            size["all"] += length
            if Path(parent) == directory:
                size[name] += length
            elif (directory / "cache") in (Path(parent), *Path(parent).parents):
                size["cache"] += length
    for i, proc in enumerate(procs[1:]):
        name = f"replica-{i}.sqlite"
        row[f"replica_{i}_rss_mib"] = rss[proc.pid] / 1024
        row[f"replica_{i}_wal_mib"] = size[name + "-wal"] / MIB
        row[f"replica_{i}_db_mib"] = sum(size[name + ext] for ext in ("", "-wal", "-shm", "-journal")) / MIB
    row["cache_mib"] = size["cache"] / MIB
    row["run_directory_mib"] = size["all"] / MIB
    return {k: round(v, 3) for k, v in row.items()}


def trend(points):
    if not points:
        return None
    xs, ys = zip(*points)
    mean_x, mean_y = statistics.mean(xs), statistics.mean(ys)
    denom = sum((x - mean_x)**2 for x in xs)
    slope = (3600 * sum((x - mean_x) * (y - mean_y) for x, y in points) / denom
             if denom else None)
    quartile = max(1, math.ceil(len(ys) / 4))
    return {"n": len(ys), "span_hours": round((xs[-1] - xs[0]) / 3600, 6),
            "first_quartile_mean": round(statistics.mean(ys[:quartile]), 4),
            "last_quartile_mean": round(statistics.mean(ys[-quartile:]), 4),
            "max": max(ys), "slope_per_hour": round(slope, 4) if slope is not None else None}


def growing(t, noise, hourly):
    if not t or t["slope_per_hour"] is None:
        return True
    return (t["last_quartile_mean"] - t["first_quartile_mean"] > noise or
            (t["slope_per_hour"] - hourly) * t["span_hours"] > noise)


def summarize(report, a):
    samples = report["samples"]
    steady = [s for s in samples if s["elapsed_s"] >= a.duration / 4]
    metrics = (list(samples[0]["metrics"]) if samples else [])
    trends = {k: trend([(s["elapsed_s"], s["metrics"][k]) for s in steady
                        if s["metrics"][k] is not None]) for k in metrics}
    failures = []
    resources = [k for k in metrics if k.endswith(("_rss_mib", "_db_mib"))]
    for k in resources:
        is_db = k.endswith("_db_mib")
        if growing(trends[k], 32 if is_db else 64, 2 if is_db else 4):
            failures.append(k + "_growth")
        if is_db and max(s["metrics"][k] for s in samples) > 512 + a.cold_keys * .25:
            failures.append(k + "_size_limit")

    recovery = report["recoveries"]
    trends["ready_ms"] = trend([(r["elapsed_s"], r["ready_ms"]) for r in recovery])
    keys = [f"long-{i}" for i in range(a.long_keys)]
    for key in keys:
        compacted = [r for r in recovery if sum(p[key]["base_seq"] > 0 for p in
                                                r["replica_positions_before_launch"]) >= 2]
        k = key + "_launch_to_commit_ms"
        trends[k] = trend([(r["elapsed_s"], r["keys"][key]["launch_to_commit_ms"])
                           for r in compacted if r["keys"][key]["status"] == "200"])
        if len(compacted) < 3 or growing(trends[k], 75, 5):
            failures.append(k + "_coverage_or_growth")
        advancing = sum(len({r["replica_positions_before_launch"][i][key]["base_seq"]
                             for r in compacted}) >= 2 for i in range(3))
        if advancing < 2:
            failures.append(key + "_base_did_not_advance_on_quorum")
        counts = [0] + [r["prior_commits"][key] for r in recovery]
        if max((b - a for a, b in zip(counts, counts[1:])), default=0) <= RETAIN_WINDOW:
            failures.append(key + "_leader_retain_window_not_exercised")
        if any(r["keys"][key]["status"] != "200" for r in recovery):
            failures.append(key + "_probe_failed")
    if any(not r["receipts_sampled"] or r["receipt_checks"].get("200") != r["receipts_sampled"]
           for r in recovery):
        failures.append("historical_receipts")
    accepted = sum(s["metrics"]["accepted"] for s in samples)
    failed = sum(s["metrics"]["failed"] for s in samples)
    if failed or accepted < .8 * a.rate * a.duration:
        failures.append("failed_requests_or_low_load")
    if report.get("max_cold_accesses_one_process", 0) <= a.cold_keys:
        failures.append("cold_set_not_revisited_in_one_process")
    if len(steady) < 4:
        failures.append("too_few_samples")
    # Restarts can conceal an owner leak. Evaluate each long-lived server separately.
    generations = {}
    for g in sorted({s["generation"] for s in samples}):
        rows = [s for s in samples if s["generation"] == g and s["age_s"] >= a.restart_every / 4]
        t = trend([(s["elapsed_s"], s["metrics"]["server_rss_mib"]) for s in rows])
        generations[str(g)] = t
        if t and t["span_hours"] >= 1 and growing(t, 64, 4):
            failures.append(f"server_generation_{g}_rss_growth")
    long_run = a.duration >= 4 * 3600
    if long_run:
        if sum(bool(t and t["span_hours"] >= 1) for t in generations.values()) < 2:
            failures.append("too_few_long_lived_owners")
        if any(any(n < RECEIPTS_RETAINED for n in r["prior_commits"].values())
               for r in recovery if r["elapsed_s"] >= a.duration / 4):
            failures.append("receipt_window_not_saturated")
    return {"scope": "M4 soak" if long_run else "short validation",
            "verdict": "FAIL" if failures or report.get("error") else "PASS",
            "failed_checks": failures, "accepted": accepted, "failed": failed,
            "skipped": sum(s["metrics"]["skipped"] for s in samples),
            "series": trends, "server_rss_by_generation": generations,
            "peak_run_directory_mib": max((s["metrics"]["run_directory_mib"] for s in samples), default=0)}


def measure(a, cluster, directory, report):
    client = Client(cluster.url, 5)
    workload = Workload(a, client, cluster.tokens["a"])
    cluster.start_replicas(a.replica_bin)
    cluster.start(client)
    stats = Stats()
    skipped = slot = cold_at_launch = generation = 0
    started = previous = launch = time.monotonic()
    end = started + a.duration
    sample_due = started + a.sample_every
    restart_due = started + a.restart_every
    guard_due = started
    while True:
        now = time.monotonic()
        if now >= guard_due:
            report["min_free_bytes"] = min(report["min_free_bytes"], space_check(directory))
            guard_due = now + 1
        if now >= min(sample_due, end):
            wall = now - previous
            m = footprint(cluster, directory)
            interval = stats.report(wall)
            accepted = stats.outcomes["200"]
            m.update(accepted=accepted, failed=sum(stats.outcomes.values()) - accepted, skipped=skipped,
                     accepted_rps=interval["accepted_rps"])
            m.update({k + "_ms": v for k, v in interval["successful_round_trip_ms_upper_bounds"].items()})
            report["samples"].append({"elapsed_s": round(now - started, 3),
                                      "interval_s": round(wall, 3), "generation": generation,
                                      "age_s": round(now - launch, 3), "metrics": m,
                                      "outcomes": dict(stats.outcomes)})
            report["max_cold_accesses_one_process"] = max(report["max_cold_accesses_one_process"],
                                                           workload.accesses["cold"] - cold_at_launch)
            previous = now
            sample_due = started + (int((now - started) / a.sample_every) + 1) * a.sample_every
            stats, skipped = Stats(), 0
            if now >= end:
                break
        if now >= restart_due:
            report["max_cold_accesses_one_process"] = max(report["max_cold_accesses_one_process"],
                                                           workload.accesses["cold"] - cold_at_launch)
            r = recover(cluster, workload, started, directory)
            report["recoveries"].append(r)
            launch = started + r["elapsed_s"]
            generation += 1
            cold_at_launch = workload.accesses["cold"]
            restart_due += a.restart_every
            continue
        now = time.monotonic()
        if now >= end:
            continue
        due = int((now - started) * a.rate)
        if due >= slot:
            skipped += due - slot
            slot = due + 1
            status, ms = workload.next()
            stats.record(status, ms, time.monotonic() - previous)
        else:
            time.sleep(max(0, min(started + slot / a.rate, sample_due, restart_due, guard_due, end) - now))
    # Scheduled arrivals missed at the very end of the last call.
    last_skipped = max(0, a.duration * a.rate - slot)
    report["samples"][-1]["metrics"]["skipped"] += last_skipped
    report["accesses_by_group"] = dict(workload.accesses)
    report["final_long_commits"] = {k: workload.turns[k] for k in workload.groups["long"]}


def cpu(who):
    r = resource.getrusage(who)
    return r.ru_utime + r.ru_stime


def digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    a = parameters()
    report = {"schema_version": 1, "settings": vars(a).copy(), "samples": [], "recoveries": [],
              "max_cold_accesses_one_process": 0, "platform": platform.platform(),
              "logical_cpus": os.cpu_count(), "started_utc": time.strftime("%FT%TZ", time.gmtime())}
    start = time.monotonic()
    initial_cpu = cpu(resource.RUSAGE_SELF)
    initial_children = cpu(resource.RUSAGE_CHILDREN)
    try:
        with tempfile.TemporaryDirectory(prefix="regional-m4-") as temp:
            directory = Path(temp)
            report["min_free_bytes"] = space_check(directory)
            report["executable_sha256"] = {k: digest(getattr(a, k)) for k in ("server_bin", "replica_bin")}
            report["checkout_head_at_start"] = subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True).strip()
            # Service owns replica startup, tokens, loopback binds, environment and cleanup.
            options = argparse.Namespace(**vars(a), restart_hook=None, url=None,
                                         backend="log", commit_metrics=False, mock=False)
            cluster = Cluster(options, temp)
            cluster.env["REGIONAL_LIMITS"] = json.dumps(
                {"tenant_rps": 2000, "tenant_burst": 4000, "tenant_slots": 12, "global_slots": 16})
            try:
                measure(a, cluster, directory, report)
                if any(digest(getattr(a, k)) != h for k, h in report["executable_sha256"].items()):
                    raise Failure("binary_changed_during_run")
            finally:
                cluster.stop()
    except (OSError, Failure, sqlite3.Error, subprocess.SubprocessError, KeyboardInterrupt) as exc:
        report["error"] = str(exc) if isinstance(exc, Failure) else type(exc).__name__
    elapsed = time.monotonic() - start
    report["wall_s"] = round(elapsed, 3)
    report["client_cpu_s"] = round(cpu(resource.RUSAGE_SELF) - initial_cpu, 3)
    report["children_cpu_s"] = round(cpu(resource.RUSAGE_CHILDREN) - initial_children, 3)
    report["average_cpu_cores"] = round((report["client_cpu_s"] + report["children_cpu_s"]) /
                                        elapsed, 3)
    report["summary"] = summarize(report, a)
    print(json.dumps(report, indent=2, allow_nan=False))
    return int(report["summary"]["verdict"] != "PASS")


if __name__ == "__main__":
    def stop(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    sys.exit(main())
