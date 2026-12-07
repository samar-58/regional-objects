#!/usr/bin/env python3
"""Bounded, two-tenant qualification client for the regional HTTP API."""

import argparse
import bisect
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
import hashlib
import http.client
import ipaddress
import json
import math
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit

MAX_BODY = 64 * 1024
BUCKETS_MS = tuple(0.05 * 1.10**i for i in range(150))
TENANTS = ("a", "b")
FULL_SECONDS = 24 * 3600


class Failure(Exception):
    """An allowlisted setup or lifecycle failure."""


def encode(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def fingerprint(raw, event):
    try:
        value = json.loads(raw)
        if (isinstance(value, dict) and value.get("format") == 1 and
                value.get("status") == "applied" and value.get("event_id") == event and
                type(value.get("revision")) is int and value["revision"] > 0 and "reply" in value):
            return hashlib.sha256(encode(value)).digest()
    except (ValueError, UnicodeError, RecursionError):
        pass
    return None


class Client:
    def __init__(self, url, timeout):
        try:
            origin = urlsplit(url)
            self.host, self.port = origin.hostname, origin.port
            loopback = self.host == "localhost"
            if self.host and not loopback:
                try:
                    loopback = ipaddress.ip_address(self.host).is_loopback
                except ValueError:
                    pass
            if (not self.host or origin.username is not None or origin.password is not None
                    or origin.path not in ("", "/") or origin.query or origin.fragment
                    or origin.scheme not in ("http", "https")
                    or (origin.scheme == "http" and not loopback)):
                raise ValueError
        except ValueError:
            raise Failure("invalid_origin") from None
        self.connection = (http.client.HTTPSConnection if origin.scheme == "https"
                           else http.client.HTTPConnection)
        self.timeout = timeout

    def request(self, method, path, token=None, body=None, event=None):
        headers = {}
        if token is not None:
            headers["Authorization"] = "Bearer " + token
        if body is not None:
            headers["Content-Type"] = "application/json"
        started = time.monotonic()
        conn = self.connection(self.host, self.port, timeout=self.timeout)
        try:
            conn.request(method, path, body=body, headers=headers)
            with conn.getresponse() as response:
                if response.status != 200 or path == "/ready":
                    return str(response.status), None, (time.monotonic() - started) * 1000
                # Limit accepted response size and check elapsed time between reads.
                deadline = started + self.timeout
                chunks = bytearray()
                while len(chunks) <= MAX_BODY:
                    if time.monotonic() >= deadline:
                        raise TimeoutError
                    chunk = response.read1(min(8192, MAX_BODY + 1 - len(chunks)))
                    if not chunk:
                        break
                    chunks.extend(chunk)
                elapsed_ms = (time.monotonic() - started) * 1000
                if len(chunks) > MAX_BODY:
                    return "oversized_response", None, elapsed_ms
                if response.length not in (None, 0):
                    return "incomplete_response", None, elapsed_ms
                digest = fingerprint(chunks, event or path.rsplit("/", 1)[-1])
                return ("200" if digest else "invalid_receipt"), digest, elapsed_ms
        except TimeoutError:
            return "timeout", None, (time.monotonic() - started) * 1000
        except (OSError, http.client.HTTPException, ValueError):
            return "transport_error", None, (time.monotonic() - started) * 1000
        finally:
            conn.close()


class Stats:
    def __init__(self):
        self.outcomes = Counter()
        self.followups = Counter()
        self.buckets = [0] * (len(BUCKETS_MS) + 1)
        self.last_progress = 0
        self.max_gap = 0
        self.max_latency_ms = 0
        self.in_flight_peak = 0

    def record(self, outcome, latency, finished):
        self.outcomes[outcome] += 1
        if outcome == "200":
            self.buckets[bisect.bisect_left(BUCKETS_MS, latency)] += 1
            self.max_latency_ms = max(self.max_latency_ms, latency)
            self.max_gap = max(self.max_gap, finished - self.last_progress)
            self.last_progress = max(self.last_progress, finished)

    def report(self, elapsed):
        accepted = self.outcomes["200"]
        percentiles = {}
        for p in (50, 95, 99):
            rank = math.ceil(accepted * p / 100)
            seen = 0
            bound = None
            if rank:
                for i, count in enumerate(self.buckets):
                    seen += count
                    if seen >= rank:
                        bound = BUCKETS_MS[i] if i < len(BUCKETS_MS) else self.max_latency_ms
                        break
            percentiles[f"p{p}"] = round(bound, 3) if bound is not None else None
        return {
            "outcomes": dict(self.outcomes),
            "approval_followups": dict(self.followups),
            "accepted_rps": round(accepted / elapsed, 3),
            "successful_round_trip_ms_upper_bounds": percentiles,
            "successful_round_trip_ms_max": round(self.max_latency_ms, 3) if accepted else None,
            "max_seconds_without_success": round(max(self.max_gap, elapsed - self.last_progress), 3),
            "peak_outstanding_requests": self.in_flight_peak,
        }


class Workload:
    def __init__(self, args, client, tokens, command):
        self.args = args
        self.client = client
        self.tokens = tokens
        self.command = command
        self.prefix = secrets.token_hex(8)
        self.killed_at = None
        self.kill_report = None
        self.sequence = dict.fromkeys(TENANTS, 0)
        self.samples = {tenant: deque(maxlen=args.samples) for tenant in TENANTS}

    def send(self, tenant, index, phase, barrier=None):
        # Choose hot keys deterministically. Both tenants use the same name range.
        event = f"{self.prefix}-{phase}-{tenant}-{index}"
        key_choice = hashlib.blake2s(str(index).encode(), digest_size=8).digest()
        skew = int.from_bytes(key_choice[:4], "big") / 2**32
        key_index = int.from_bytes(key_choice[4:], "big")
        hot = phase == "burst" or skew < self.args.hot_percent / 100
        if hot or not self.args.cold_keys:
            key = key_index % self.args.hot_keys
        else:
            key = self.args.hot_keys + key_index % self.args.cold_keys
        name = f"{self.prefix}-{key}"
        path = f"/v1/{self.args.kind}/{name}"
        command = self.command
        if command is None:
            command = {"type": "Request", "request_id": event,
                       "expires_at": int(time.time()) + 5, "payload": "x" * 1024}
        if barrier is not None:
            barrier.wait(timeout=10)
        sent = time.monotonic()
        status, digest, latency = self.post(path, tenant, event, command)
        finished = time.monotonic()
        followup = None
        if digest and self.command is None:
            # Close the pending request so the hot key can accept another one.
            approve = {"type": "Approve", "request_id": event}
            followup, _, _ = self.post(path, tenant, event + "-close", approve)
        return status, digest, latency, finished, f"{path}/receipts/{event}", followup, sent

    def post(self, path, tenant, event, command):
        body = encode({"event_id": event, "command": command})
        return self.client.request("POST", path + "/events", self.tokens[tenant], body, event)

    def phase(self, phase, kill_replica=None):
        counts = {tenant: Stats() for tenant in TENANTS}
        started = time.monotonic()
        with ThreadPoolExecutor(max_workers=self.args.concurrency + 1) as pool:
            if phase == "burst":
                barrier = threading.Barrier(self.args.concurrency + 1)
                futures = {}
                for tenant, size in (("a", self.args.concurrency), ("b", 1)):
                    counts[tenant].in_flight_peak = size
                    futures[tenant] = [pool.submit(self.send, tenant, i, phase, barrier)
                                       for i in range(size)]
                for tenant in TENANTS:
                    self.collect(tenant, counts[tenant], futures[tenant], started)
            else:
                self.soak(pool, counts, started, kill_replica)
        elapsed = max(0.000001, time.monotonic() - started)
        return {
            "elapsed_seconds": round(elapsed, 3),
            "tenants": {tenant: counts[tenant].report(elapsed) for tenant in TENANTS},
        }

    def collect(self, tenant, stats, futures, started):
        for status, digest, latency, finished, path, followup, sent in sorted(
                (future.result() for future in futures), key=lambda item: item[3]):
            stats.record(status, latency, finished - started)
            if self.killed_at is not None and sent >= self.killed_at and digest:
                self.kill_report["accepted_after_kill"][tenant] += 1
            if followup is not None:
                stats.followups[followup] += 1
            if digest:
                self.samples[tenant].append((path, digest))

    def soak(self, pool, counts, started, kill_replica):
        rates = {"a": self.args.rate, "b": self.args.peer_rate}
        capacity = {"a": self.args.concurrency, "b": 1}
        pending = {tenant: [] for tenant in TENANTS}
        deadline = started + self.args.duration
        while True:
            now = time.monotonic()
            if (kill_replica and self.kill_report is None and
                    now - started >= self.args.kill_replica_at):
                kill_replica()
                now = time.monotonic()
                self.killed_at = now
                self.kill_report = {"elapsed_seconds": round(now - started, 3),
                                    "accepted_after_kill": dict.fromkeys(TENANTS, 0)}
            for tenant in TENANTS:
                done = [future for future in pending[tenant] if future.done()]
                self.collect(tenant, counts[tenant], done, started)
                pending[tenant] = [future for future in pending[tenant] if future not in done]
            if now >= deadline:
                break
            next_ticks = []
            for tenant in TENANTS:
                rate = rates[tenant]
                due = math.floor((now - started) * rate) + 1
                missed = due - self.sequence[tenant]
                if missed > 0:
                    self.sequence[tenant] = due
                    available = len(pending[tenant]) < capacity[tenant]
                    if available:
                        pending[tenant].append(pool.submit(self.send, tenant, due - 1, "soak"))
                        counts[tenant].in_flight_peak = max(
                            counts[tenant].in_flight_peak, len(pending[tenant]))
                    if missed > int(available):
                        counts[tenant].outcomes["client_skipped"] += missed - int(available)
                next_ticks.append(started + self.sequence[tenant] / rate)
            if kill_replica and self.kill_report is None:
                next_ticks.append(started + self.args.kill_replica_at)
            pause = min(min(next_ticks), deadline) - time.monotonic()
            if pause > 0:
                time.sleep(pause)
        for tenant in TENANTS:
            scheduled = math.ceil(self.args.duration * rates[tenant])
            omitted = scheduled - self.sequence[tenant]
            if omitted > 0:
                counts[tenant].outcomes["client_skipped"] += omitted
            self.collect(tenant, counts[tenant], pending[tenant], started)

    def receipts(self, phase):
        results = {}
        for tenant, peer in (("a", "b"), ("b", "a")):
            own = Counter()
            samples = self.samples[tenant]
            for path, expected in samples:
                status, actual = self.read(path, self.tokens[tenant])
                own["match" if actual == expected else
                    "mismatch" if status == "200" else status] += 1
            cross = "untested"
            if phase == "before_restart" and samples:
                path, _ = samples[0]
                status, _ = self.read(path, self.tokens[peer])
                cross = "isolated" if status == "404" else status
            results[tenant] = {"own": dict(own), "cross_tenant": cross, "sampled": len(samples)}
        return results

    def read(self, path, token):
        for attempt in range(4):
            status, digest, _ = self.client.request("GET", path, token)
            if status != "429":
                return status, digest
            if attempt < 3:
                time.sleep(0.10 * 2**attempt)
        return status, digest


class Service:
    def __init__(self, args, directory):
        self.restart_hook = args.restart_hook
        self.process = None
        self.replicas = []
        self.directory = Path(directory)
        if args.url:
            self.url = args.url
            self.tokens = {tenant: os.environ.get(f"REGIONAL_QUAL_TOKEN_{tenant.upper()}", "")
                           for tenant in TENANTS}
            if (len(set(self.tokens.values())) != 2 or
                    any(not 32 <= len(token) <= 256 or
                        any(not 33 <= ord(char) <= 126 for char in token)
                        for token in self.tokens.values())):
                raise Failure("invalid_tenant_credentials")
            self.env = None
            return

        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        self.url = f"http://127.0.0.1:{port}"
        self.tokens = {tenant: secrets.token_hex(32) for tenant in TENANTS}
        credentials = [{"tenant": tenant, "token": token} for tenant, token in self.tokens.items()]
        if args.commit_metrics:
            self.operator_token = secrets.token_hex(32)
            credentials.append({"tenant": "a", "token": self.operator_token, "operator": True,
                                "actor": "qualification"})
        self.env = dict(os.environ, REGIONAL_BACKEND=args.backend, REGIONAL_BIND=f"127.0.0.1:{port}",
                        REGIONAL_DB=str(Path(directory) / "qualification.sqlite"),
                        REGIONAL_CREDENTIALS=json.dumps(credentials))
        if args.mock:
            self.command = [sys.executable, str(Path(__file__).with_name("mock_server.py"))]
        else:
            self.command = [str(Path(args.server_bin).resolve())]

    def start_replicas(self, replica_bin):
        token = secrets.token_hex(32)
        urls = []
        for index in range(3):
            while True:
                with socket.socket() as listener:
                    listener.bind(("127.0.0.1", 0))
                    addr = f"127.0.0.1:{listener.getsockname()[1]}"
                url = "http://" + addr
                if url != self.url and url not in urls:
                    break
            env = dict(os.environ, REPLICA_TOKEN=token, REPLICA_BIND=addr,
                       REPLICA_DB=str(self.directory / f"replica-{index}.sqlite"))
            try:
                process = subprocess.Popen([str(Path(replica_bin).resolve())], env=env,
                                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                           stderr=subprocess.DEVNULL)
            except OSError:
                raise Failure("replica_launch_failed") from None
            self.replicas.append(process)
            client = Client(url, 1)
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    raise Failure("replica_exited")
                if client.request("GET", "/v1/due")[0] == "401":
                    break
                time.sleep(0.05)
            else:
                raise Failure("replica_not_ready")
            urls.append(url)
        self.env.update(REGIONAL_REPLICAS=",".join(urls), REGIONAL_REPLICA_TOKEN=token,
                        REGIONAL_EPOCHS="sqlite", REGIONAL_CACHE_DIR=str(self.directory / "cache"))

    def kill_replica(self):
        process = self.replicas[-1]
        if process.poll() is not None:
            raise Failure("replica_exited_before_kill")
        process.kill()
        if process.wait(timeout=10) != -signal.SIGKILL:
            raise Failure("replica_kill_failed")

    def commit_metrics(self, client):
        conn = client.connection(client.host, client.port, timeout=client.timeout)
        try:
            conn.request("GET", "/operator/metrics",
                         headers={"Authorization": "Bearer " + self.operator_token})
            with conn.getresponse() as response:
                raw = response.read(MAX_BODY + 1)
                if response.status != 200 or len(raw) > MAX_BODY:
                    raise Failure("commit_metrics_failed")
                lines = [line for line in raw.decode("ascii").splitlines()
                         if line.startswith("regional_commit_stage_nanoseconds_")]
                if not lines:
                    raise Failure("commit_metrics_missing")
                return lines
        finally:
            conn.close()

    def start(self, client):
        if self.env is not None:
            try:
                self.process = subprocess.Popen(
                    self.command, env=self.env, stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except OSError:
                raise Failure("server_launch_failed") from None
        self.ready(client)

    def ready(self, client):
        started = time.monotonic()
        while time.monotonic() - started < 30:
            if self.process is not None and self.process.poll() is not None:
                raise Failure("server_exited")
            status, _, _ = client.request("GET", "/ready")
            if status == "200":
                return round(time.monotonic() - started, 3)
            time.sleep(0.10)
        raise Failure("server_not_ready")

    def restart(self, client):
        started = time.monotonic()
        if self.env is not None:
            self.stop_server()
            self.start(client)
        else:
            env = dict(os.environ)
            for key in ("REGIONAL_CREDENTIALS", "REGIONAL_QUAL_TOKEN_A", "REGIONAL_QUAL_TOKEN_B"):
                env.pop(key, None)
            try:
                subprocess.run([str(Path(self.restart_hook).resolve())], env=env,
                               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                               stderr=subprocess.DEVNULL, timeout=120, check=True)
            except (OSError, subprocess.SubprocessError):
                raise Failure("restart_hook_failed") from None
            self.ready(client)
        return round(time.monotonic() - started, 3)

    def stop_server(self):
        if self.process is not None:
            self.process.kill()
            self.process.wait(timeout=10)
            self.process = None

    def stop(self):
        try:
            self.stop_server()
        finally:
            for process in self.replicas:
                process.kill()
            for process in self.replicas:
                process.wait()


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # Argument errors can echo supplied values. The result uses only fixed codes.
        raise Failure("invalid_arguments")


def settings():
    parser = Parser(description=__doc__)
    origin = parser.add_mutually_exclusive_group(required=True)
    origin.add_argument("--mock", action="store_true", help="launch a local SQLite HTTP mock")
    origin.add_argument("--server-bin", help="launch a local regional-server executable")
    origin.add_argument("--url", help="use an existing HTTP origin with a restart hook")
    parser.add_argument("--restart-hook", help="executable which completes the external restart")
    parser.add_argument("--backend", choices=("sqlite", "log"), default="sqlite")
    parser.add_argument("--replica-bin", help="regional-replica executable for a managed log backend")
    parser.add_argument("--kill-replica-at", type=float, help="kill one replica this many seconds into soak")
    parser.add_argument("--commit-metrics", action="store_true", help="capture managed server stage histograms")
    duration = parser.add_mutually_exclusive_group()
    duration.add_argument("--duration", type=float, help="short soak duration in seconds (default 3)")
    duration.add_argument("--full", action="store_true", help="explicitly run a 24-hour soak")
    parser.add_argument("--rate", type=float, default=8, help="tenant A requests/second")
    parser.add_argument("--peer-rate", type=float, default=4, help="tenant B requests/second")
    parser.add_argument("--max-peer-gap", type=float,
                        help="maximum seconds without a tenant B success during soak")
    parser.add_argument("--concurrency", type=int, default=4, help="maximum tenant A requests outstanding")
    parser.add_argument("--hot-percent", type=float, default=80)
    parser.add_argument("--hot-keys", type=int, default=1)
    parser.add_argument("--cold-keys", type=int, default=15)
    parser.add_argument("--samples", type=int, default=8, help="maximum post-restart comparisons per tenant")
    parser.add_argument("--timeout", type=float, default=5, help="socket timeout in seconds")
    parser.add_argument("--kind", choices=("approval", "agent"), default="approval")
    parser.add_argument("--command-file", help="optional JSON object used for every event")
    args = parser.parse_args()
    if args.full:
        args.duration = FULL_SECONDS
    elif args.duration is None:
        args.duration = 3

    if args.max_peer_gap is None and 0.1 <= args.peer_rate <= 10000:
        args.max_peer_gap = max(5, 3 / args.peer_rate)

    if ((args.backend == "log") != bool(args.replica_bin) or
            ((args.replica_bin or args.commit_metrics) and not args.server_bin) or
            (args.kill_replica_at is not None and
             (not args.replica_bin or not 0 < args.kill_replica_at < args.duration)) or
            bool(args.url) != bool(args.restart_hook) or (args.full and args.mock) or
            not (0.1 <= args.duration <= FULL_SECONDS) or
            (args.duration == FULL_SECONDS and not args.full) or
            not (0.1 <= args.rate <= 10000 and 0.1 <= args.peer_rate <= 10000) or
            not (0.1 <= args.max_peer_gap <= FULL_SECONDS) or
            not (1 <= args.concurrency <= 128 and 1 <= args.samples <= 64) or
            not (0 <= args.hot_percent <= 100 and 1 <= args.hot_keys <= 1000000 and
                 0 <= args.cold_keys <= 1000000 and 0.1 <= args.timeout <= 30)):
        raise Failure("invalid_settings")
    return args


def load_command(args):
    if args.command_file:
        try:
            with open(args.command_file, "rb") as stream:
                raw = stream.read(30 * 1024 + 1)
            if len(raw) > 30 * 1024:
                raise ValueError
            command = json.loads(raw)
            if not isinstance(command, dict) or not command or len(encode(command)) > 30 * 1024:
                raise ValueError
            return command
        except (OSError, ValueError, UnicodeError, RecursionError):
            raise Failure("invalid_command_file") from None
    if args.kind != "approval":
        raise Failure("command_file_required")
    return None


def phase_passed(phase, approval_cycle):
    allowed = {"200", "429", "client_skipped"}
    if approval_cycle:
        allowed.add("422")
    for tenant in TENANTS:
        stats = phase["tenants"][tenant]
        outcomes = stats["outcomes"]
        if not outcomes.get("200") or set(outcomes) - allowed:
            return False
        if set(stats["approval_followups"]) - {"200", "422", "429"}:
            return False
    return True


def qualification_passed(report):
    approval_cycle = report["settings"]["approval_cycle"]
    if not all(phase_passed(report[phase], approval_cycle) for phase in ("burst", "soak")):
        return False
    if (report["soak"]["tenants"]["b"]["max_seconds_without_success"]
            > report["settings"]["max_peer_gap"]):
        return False
    if "replica_kill" in report and not all(report["replica_kill"]["accepted_after_kill"].values()):
        return False
    if report["unauthenticated_receipt"] != "401":
        return False
    for tenant in TENANTS:
        before = report["before_restart"][tenant]
        after = report["after_restart"][tenant]
        if (before["cross_tenant"] != "isolated" or not before["sampled"] or
                before["own"].get("match") != before["sampled"] or
                after["own"].get("match") != before["sampled"]):
            return False
    return True


def main():
    report = {"schema_version": 1, "passed": False}
    try:
        args = settings()
        report["target"] = "mock" if args.mock else "http"
        report["settings"] = {key: getattr(args, key) for key in (
            "duration", "full", "rate", "peer_rate", "max_peer_gap", "concurrency",
            "hot_percent", "hot_keys", "cold_keys", "samples", "timeout", "kind")}
        command = load_command(args)
        report["settings"]["approval_cycle"] = command is None
        with tempfile.TemporaryDirectory(prefix="regional-qualification-") as directory:
            service = Service(args, directory)
            client = Client(service.url, args.timeout)
            try:
                if args.replica_bin:
                    report["settings"]["backend"] = "log"
                    service.start_replicas(args.replica_bin)
                service.start(client)
                workload = Workload(args, client, service.tokens, command)
                report["burst"] = workload.phase("burst")
                if args.full and not phase_passed(report["burst"], command is None):
                    raise Failure("burst_preflight_failed")
                kill = service.kill_replica if args.kill_replica_at is not None else None
                report["soak"] = workload.phase("soak", kill)
                if kill:
                    report["settings"]["kill_replica_at"] = args.kill_replica_at
                    report["replica_kill"] = workload.kill_report
                if args.commit_metrics:
                    report["commit_stage_metrics"] = service.commit_metrics(client)
                report["unauthenticated_receipt"] = "untested"
                if workload.samples["a"]:
                    path, _ = workload.samples["a"][0]
                    report["unauthenticated_receipt"], _ = workload.read(path, None)
                report["before_restart"] = workload.receipts("before_restart")
                report["restart_seconds"] = service.restart(client)
                report["restart_method"] = "external_hook" if args.url else "kill_and_relaunch"
                report["after_restart"] = workload.receipts("after_restart")
            finally:
                service.stop()
        report["passed"] = qualification_passed(report)
    except Failure as failure:
        report["failure"] = failure.args[0]
    except KeyboardInterrupt:
        report["failure"] = "interrupted"
    except Exception:
        # Raw exceptions, child output and server responses can contain secrets.
        report["failure"] = "internal_error"
    print(json.dumps(report, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    def terminate(_signum, _frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, terminate)
    raise SystemExit(main())
