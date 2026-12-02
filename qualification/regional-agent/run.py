#!/usr/bin/env python3
"""Run the representative regional agent benchmark matrix and aggregate it.

Builds the isolated benchmark crate in its own target directory, runs
agents x history x placement cells with repeated trials, pools raw samples
and writes results/matrix.json plus results/tables.md. Raw per-trial output
goes to a scratch directory outside the repository.
"""

import argparse
import hashlib
import json
import math
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from datetime import datetime, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
BIN = os.path.join(HERE, "target", "release", "regional-agent-bench")
DISK_FLOOR_GIB = 20  # shared with the endurance soak guard
DISK_MARGIN_GIB = 2
MEASURED = ("park", "replace_approve_interrupt", "recovery")
READS = {"inspect", "recovery_inspect", "verify"}
STARTUP_CLASSES = {"probe", "format", "legacy"}


def free_gib():
    return shutil.disk_usage(REPO).free / 2**30


def guard():
    free = free_gib()
    if free < DISK_FLOOR_GIB + DISK_MARGIN_GIB:
        sys.exit(f"abort: {free:.1f} GiB free, floor {DISK_FLOOR_GIB}+{DISK_MARGIN_GIB} GiB")
    return free


def sh(*cmd, cwd=REPO):
    try:
        return subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, check=True).stdout.strip()
    except Exception as e:  # noqa: BLE001
        return f"unavailable: {e}"


def environment():
    with open(BIN, "rb") as f:
        digest = hashlib.sha256(f.read()).hexdigest()
    soak = sh("pgrep", "-fl", "regional-endurance|endurance/run_local.py")
    return {
        "started_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source_head": sh("git", "rev-parse", "HEAD"),
        "source_status": sh("git", "status", "--porcelain", "--", "crates", "Cargo.toml", "Cargo.lock",
                            "qualification/regional-agent"),
        "binary_sha256": digest,
        "rustc": sh("rustc", "-V"),
        "os": f"{platform.system()} {platform.release()} ({sh('sw_vers', '-productVersion')})",
        "cpu": sh("sysctl", "-n", "machdep.cpu.brand_string"),
        "logical_cpus": os.cpu_count(),
        "memory_bytes": int(sh("sysctl", "-n", "hw.memsize") or 0),
        "free_disk_gib_at_start": round(free_gib(), 1),
        "concurrent_processes": soak.splitlines() if soak and not soak.startswith("unavailable") else [],
        "nice": 10,
    }


def pct(samples, p):
    v = sorted(samples)
    rank = max(1, math.ceil(p / 100 * len(v)))
    return v[min(rank, len(v)) - 1]


def summary(us):
    if not us:
        return {"n": 0}
    ms = [x / 1000 for x in us]
    return {
        "n": len(ms),
        "p50_ms": round(pct(ms, 50), 3),
        "p90_ms": round(pct(ms, 90), 3),
        "p99_ms": round(pct(ms, 99), 3),
        "max_ms": round(max(ms), 3),
        "mean_ms": round(sum(ms) / len(ms), 3),
        "p99_is_max": len(ms) < 100,
    }


def run_trial(args, cell, idle, scratch, index):
    cmd = ["nice", "-n", "10", BIN, "--agents", str(cell["agents"]), "--history", str(cell["history"]),
           "--placement", cell["placement"], "--idle-secs", str(idle),
           "--store-delay-ms", str(args.store_delay_ms), "--store-ms-per-mib", str(args.store_ms_per_mib),
           "--store-threads", str(args.store_threads), "--store-permits", str(args.store_permits),
           "--model-delay-ms", str(args.model_delay_ms), "--sandbox-delay-ms", str(args.sandbox_delay_ms)]
    out = subprocess.run(cmd, capture_output=True, text=True)
    path = os.path.join(scratch, f"{cell['name']}-t{index}.json")
    with open(path, "w") as f:
        f.write(out.stdout or "{}")
    if out.returncode != 0:
        return {"ok": False, "failures": [out.stderr.strip()[-2000:]]}
    return json.loads(out.stdout)


def aggregate(cell, trials, wall):
    ok = [t for t in trials if t.get("ok")]
    agg = {"cell": cell, "trials": len(trials), "trials_ok": len(ok), "wall_s": round(wall, 1),
           "failures": [f for t in trials for f in t.get("failures", [])][:10]}
    full = [t for t in trials if "raw_us" in t]
    if not full:
        return agg
    n_agents = cell["agents"]

    # Turn latency, pooled across trials.
    raw = defaultdict(list)
    for t in full:
        for k, v in t["raw_us"]["turns"].items():
            raw[k].extend(v)
    measured_by_kind, history_by_kind = defaultdict(list), defaultdict(list)
    for k, v in raw.items():
        phase, kind = k.split("/", 1)
        if phase in MEASURED:
            measured_by_kind[kind].extend(v)
        elif phase == "history":
            history_by_kind[kind].extend(v)
    commits = [x for k, v in measured_by_kind.items() if k not in READS for x in v]
    hist_commits = [x for k, v in history_by_kind.items() if k not in READS for x in v]
    agg["turn_latency"] = {
        "measured_commits_all": summary(commits),
        "measured_by_type": {k: summary(v) for k, v in sorted(measured_by_kind.items())},
        "history_commits_all": summary(hist_commits),
        "history_by_type": {k: summary(v) for k, v in sorted(history_by_kind.items())},
    }
    non_fresh = defaultdict(int)
    for t in full:
        for k, v in t["non_fresh_outcomes"].items():
            non_fresh[k] += v
    agg["non_fresh_outcomes"] = dict(non_fresh)

    # Committed turns and closed-loop throughput.
    measured_turns = sum(t["committed_turns"]["measured_total"] for t in full)
    history_turns = sum(t["committed_turns"]["by_phase"]["history"] for t in full)
    phase_wall = defaultdict(float)
    for t in full:
        for p in t["phases"]:
            phase_wall[p["phase"]] += p["wall_s"]
    agg["load"] = {
        "model": f"closed loop, {n_agents} concurrent agents, each issuing its next transition on completion",
        "measured_turns": measured_turns,
        "history_turns": history_turns,
        "history_turns_per_s": round(history_turns / phase_wall["history"], 1) if phase_wall["history"] else None,
        "measured_turns_per_s": round(measured_turns / sum(phase_wall[p] for p in MEASURED), 1),
    }

    # Provider-boundary requests per phase, summed over trials.
    phases = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))
    for t in full:
        for p in t["phases"]:
            for vc, c in p["by_verb_class"].items():
                for f in ("requests", "bytes", "conflicts", "listed"):
                    phases[p["phase"]][vc][f] += c[f]
    agg["store_by_phase"] = {p: {vc: dict(c) for vc, c in sorted(v.items())} for p, v in phases.items()}

    def per_turn(phase_names, turns):
        tot = defaultdict(lambda: defaultdict(int))
        for p in phase_names:
            for vc, c in phases.get(p, {}).items():
                if vc.split(" ")[1] in STARTUP_CLASSES:
                    continue
                for f, x in c.items():
                    tot[vc][f] += x
        if not turns:
            return {}
        req = sum(c["requests"] for c in tot.values())
        put_b = sum(c["bytes"] for vc, c in tot.items() if vc.startswith("PUT"))
        get_b = sum(c["bytes"] for vc, c in tot.items() if vc.startswith("GET"))
        return {
            "committed_turns": turns,
            "requests_per_turn": round(req / turns, 2),
            "requests_per_turn_by_verb_class": {vc: round(c["requests"] / turns, 3) for vc, c in sorted(tot.items())},
            "put_bytes_per_turn": round(put_b / turns),
            "get_bytes_per_turn": round(get_b / turns),
            "snapshot_get_bytes_per_turn": round(tot.get("GET snapshot", {}).get("bytes", 0) / turns),
            "shard_cas_conflicts": tot.get("PUT shard", {}).get("conflicts", 0),
            "shard_cas_conflicts_per_turn": round(tot.get("PUT shard", {}).get("conflicts", 0) / turns, 4),
        }

    agg["per_committed_turn"] = {"measured": per_turn(MEASURED, measured_turns),
                                 "history": per_turn(("history",), history_turns)}

    # Authority calls by turn type: count, snapshot bytes, time share.
    auth = defaultdict(lambda: defaultdict(int))
    auth_us = defaultdict(list)
    for t in full:
        for k, a in t["authority"].items():
            for f in ("calls", "snapshot_bytes", "rejected", "busy", "unavailable", "invalid", "unchanged"):
                auth[k][f] += a[f]
        for k, v in t["raw_us"]["authority"].items():
            auth_us[k].extend(v)
    agg["authority"] = {k: {**dict(v), "latency": summary(auth_us[k])} for k, v in sorted(auth.items())}
    share = {}
    for kind, v in measured_by_kind.items():
        a_us = sum(sum(auth_us[k]) for k in auth_us if k.split("/")[0] == kind)
        # Authority time attributed to this tag across all phases; turn time across all phases.
        t_us = sum(x for k, xs in raw.items() if k.split("/", 1)[1] == kind for x in xs)
        if t_us:
            share[kind] = round(a_us / t_us, 3)
    agg["authority_time_share"] = share

    # Idle discovery from the trial that ran the parked-only window.
    idle = [t for t in full if t["cell"]["idle_secs"] > 0]
    if idle:
        t = idle[0]
        p = next(p for p in t["phases"] if p["phase"] == "idle_parked")
        minutes = p["wall_s"] / 60
        agg["idle_parked"] = {
            "window_s": p["wall_s"],
            "requests_per_minute": round(p["requests"] / minutes, 1),
            "by_verb_class_per_minute": {vc: round(c["requests"] / minutes, 1)
                                         for vc, c in p["by_verb_class"].items()},
            "get_bytes_per_minute": round(p["get_bytes"] / minutes),
            "objects_listed_per_minute": round(sum(c["listed"] for c in p["by_verb_class"].values()) / minutes, 1),
            "scheduler": t["schedulers"].get("idle_parked"),
        }
        agg["active_scheduler"] = {k: t["schedulers"].get(k) for k in ("worker_a_active", "worker_b", "worker_c")}

    # Recovery timelines (per agent, ms from replacement start).
    rec = defaultdict(list)
    for t in full:
        for k, v in t["raw_us"]["recovery"].items():
            rec[k].extend(v)
    agg["recovery"] = {
        **{f"{k}_ms": summary(v) for k, v in rec.items()},
        "replacement_start_ms": summary([int(t["recovery"]["worker_c_start_ms"] * 1000) for t in full]),
        "all_agents_ms": summary([int(t["recovery"]["all_agents_ms"] * 1000) for t in full]),
        "crashed_after_accept": sum(t["recovery"]["crashed_after_accept"] for t in full),
    }

    v = defaultdict(int)
    for t in full:
        for k, x in t["verification"].items():
            if isinstance(x, int):
                v[k] += x
    v["expected_agents"] = n_agents * len(full)
    agg["verification"] = dict(v)

    def mean(xs):
        return round(sum(xs) / len(xs)) if xs else None

    agg["retained"] = {
        "after_history_bytes_mean": mean([t["retained"]["after_history"]["total_bytes"] for t in full]),
        "end_bytes_mean": mean([t["retained"]["end"]["total_bytes"] for t in full]),
        "final_head_bytes_mean": mean([t["retained"]["final_head_bytes"]["mean"] for t in full]),
        "snapshot_objects_end_mean": mean([t["retained"]["end"]["by_class"].get("snapshot", {}).get("objects", 0)
                                           for t in full]),
    }
    total_turns = measured_turns + history_turns
    agg["retained"]["bytes_per_committed_turn"] = round(
        sum(t["retained"]["end"]["total_bytes"] for t in full) / total_turns) if total_turns else None
    agg["retained"]["measured_increment_per_turn"] = round(
        sum(t["retained"]["end"]["total_bytes"] - t["retained"]["after_history"]["total_bytes"] for t in full)
        / measured_turns) if measured_turns else None
    return agg


def fmt(s, key="p99_ms"):
    if not s or not s.get("n"):
        return "–"
    return f"{s[key]:.2f}"


def kib(b):
    return "–" if b is None else f"{b / 1024:.1f}"


def tables(result):
    L = []
    cells = result["cells"]
    L.append("| Cell | Trials ok | Measured turns | Commit p50 / p99 ms (n) | History commit p99 ms (n) | Turns/s measured |")
    L.append("| --- | --- | --- | --- | --- | --- |")
    for c in cells:
        tl = c.get("turn_latency", {})
        m, h = tl.get("measured_commits_all", {}), tl.get("history_commits_all", {})
        L.append(f"| {c['cell']['name']} | {c['trials_ok']}/{c['trials']} | {c.get('load', {}).get('measured_turns')} | "
                 f"{fmt(m, 'p50_ms')} / {fmt(m)} ({m.get('n', 0)}) | {fmt(h)} ({h.get('n', 0)}) | "
                 f"{c.get('load', {}).get('measured_turns_per_s')} |")
    L.append("")
    kinds = ["start", "claim_model", "model_result", "claim_tool", "decide_approval", "claim_sandbox",
             "sandbox_plan", "sandbox_submit_attempt", "operator_mark_unknown", "sandbox_handle",
             "resolve_sandbox", "sandbox_cleaned", "inspect"]
    L.append("p99 commit latency (ms) by measured turn type; each type has n = agents × trials samples.")
    L.append("")
    L.append("| Cell | n | " + " | ".join(kinds) + " |")
    L.append("| --- | --- | " + " | ".join("---" for _ in kinds) + " |")
    for c in cells:
        by = c.get("turn_latency", {}).get("measured_by_type", {})
        n = by.get("decide_approval", {}).get("n", 0)
        L.append(f"| {c['cell']['name']} | {n} | " + " | ".join(fmt(by.get(k)) for k in kinds) + " |")
    L.append("")
    L.append("| Cell | Final head KiB | PUT KiB/turn | GET KiB/turn | of which snapshot GET | Requests/turn | Shard CAS conflicts/turn (measured) | History conflicts/turn | Retained KiB/turn |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for c in cells:
        m = c.get("per_committed_turn", {}).get("measured", {})
        h = c.get("per_committed_turn", {}).get("history", {})
        r = c.get("retained", {})
        L.append(f"| {c['cell']['name']} | {kib(r.get('final_head_bytes_mean'))} | {kib(m.get('put_bytes_per_turn'))} | "
                 f"{kib(m.get('get_bytes_per_turn'))} | {kib(m.get('snapshot_get_bytes_per_turn'))} | "
                 f"{m.get('requests_per_turn')} | {m.get('shard_cas_conflicts_per_turn')} | "
                 f"{h.get('shard_cas_conflicts_per_turn', '–')} | {kib(r.get('bytes_per_committed_turn'))} |")
    L.append("")
    L.append("| Cell | Idle requests/min | LIST/min | GET shard/min | Objects listed/min | Discovery scan p99 ms |")
    L.append("| --- | --- | --- | --- | --- | --- |")
    for c in cells:
        i = c.get("idle_parked")
        if not i:
            continue
        b = i["by_verb_class_per_minute"]
        L.append(f"| {c['cell']['name']} | {i['requests_per_minute']} | {b.get('LIST shard', 0)} | {b.get('GET shard', 0)} | "
                 f"{i['objects_listed_per_minute']} | {fmt((i.get('scheduler') or {}).get('discovery_scans'))} |")
    L.append("")
    L.append("Cold recovery, ms from replacement-worker start, per agent (p50 / p99 / max).")
    L.append("")
    L.append("| Cell | n | Readable | Diagnosed | Reconciled | Run completed | All agents p99 | Unresolved | Duplicate submissions | Receipts match |")
    L.append("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for c in cells:
        r, v = c.get("recovery", {}), c.get("verification", {})

        def tri(s):
            return "–" if not s or not s.get("n") else f"{s['p50_ms']:.1f} / {s['p99_ms']:.1f} / {s['max_ms']:.1f}"
        L.append(f"| {c['cell']['name']} | {r.get('readable_ms', {}).get('n', 0)} | {tri(r.get('readable_ms'))} | "
                 f"{tri(r.get('diagnosed_ms'))} | {tri(r.get('reconciled_ms'))} | {tri(r.get('completed_ms'))} | "
                 f"{fmt(r.get('all_agents_ms'))} | {v.get('unresolved_outcomes')} | {v.get('duplicate_submissions')} | "
                 f"{v.get('receipts_and_approval_match')}/{v.get('expected_agents')} |")
    return "\n".join(L) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--agents", default="1,8,32")
    ap.add_argument("--history", default="0,8,24")
    ap.add_argument("--placements", default="disjoint,shared")
    ap.add_argument("--target-samples", type=int, default=100,
                    help="trials per cell = ceil(target / agents), so each turn type gets this many samples")
    ap.add_argument("--max-trials", type=int, default=100)
    ap.add_argument("--idle-secs", type=int, default=60)
    ap.add_argument("--store-delay-ms", type=int, default=0)
    ap.add_argument("--store-ms-per-mib", type=int, default=0)
    ap.add_argument("--store-threads", type=int, default=2, help="RegionalStoreBackend I/O threads (worker uses 2)")
    ap.add_argument("--store-permits", type=int, default=16, help="RegionalStoreBackend in-flight limit (worker uses 16)")
    ap.add_argument("--model-delay-ms", type=int, default=10)
    ap.add_argument("--sandbox-delay-ms", type=int, default=10)
    ap.add_argument("--label", default="matrix")
    ap.add_argument("--no-build", action="store_true")
    args = ap.parse_args()

    guard()
    if not args.no_build:
        subprocess.run(["nice", "-n", "10", "cargo", "build", "--release", "--offline", "--locked"],
                       cwd=HERE, check=True)
    env = environment()
    scratch = tempfile.mkdtemp(prefix="regional-agent-bench-raw-")
    print(f"raw trial output: {scratch}", flush=True)
    cells = []
    for agents in map(int, args.agents.split(",")):
        for history in map(int, args.history.split(",")):
            for placement in args.placements.split(","):
                if agents == 1 and placement == "shared" and "disjoint" in args.placements:
                    continue  # one agent occupies one shard either way
                name = f"a{agents}-h{history}-{placement}"
                cell = {"name": name, "agents": agents, "history": history, "placement": placement}
                n = min(args.max_trials, max(1, math.ceil(args.target_samples / agents)))
                t0 = time.monotonic()
                trials = []
                for i in range(n):
                    guard()
                    trials.append(run_trial(args, cell, args.idle_secs if i == 0 else 0, scratch, i))
                agg = aggregate(cell, trials, time.monotonic() - t0)
                cells.append(agg)
                m = agg.get("turn_latency", {}).get("measured_commits_all", {})
                print(f"{name}: {agg['trials_ok']}/{n} ok, measured p99 {m.get('p99_ms')} ms (n={m.get('n')}), "
                      f"{agg['wall_s']} s, free {free_gib():.1f} GiB", flush=True)
    env["finished_utc"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    env["free_disk_gib_at_end"] = round(free_gib(), 1)
    env["raw_trial_dir"] = scratch
    result = {"environment": env,
              "parameters": {k: v for k, v in vars(args).items() if k != "no_build"},
              "cells": cells}
    os.makedirs(os.path.join(HERE, "results"), exist_ok=True)
    with open(os.path.join(HERE, "results", f"{args.label}.json"), "w") as f:
        json.dump(result, f, indent=1, sort_keys=True)
    with open(os.path.join(HERE, "results", f"{args.label}-tables.md"), "w") as f:
        f.write(tables(result))
    print(f"wrote results/{args.label}.json and results/{args.label}-tables.md")
    if any(c["trials_ok"] != c["trials"] for c in cells):
        sys.exit(1)


if __name__ == "__main__":
    main()
