#!/usr/bin/env python3
"""Qualify the generic HTTP jobs API against a disposable owner and BusyBox worker."""
import argparse
import hashlib
import json
import os
import platform
import secrets
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, closing
from http.client import HTTPConnection
from pathlib import Path
from urllib.parse import urlencode

from durable_node import ROOT, Drill, digest, replicas, require, wait_for

TENANT = "fixture"
SOURCE = "project"
QUEUE = "compute"
SCRATCH = "job." + QUEUE
PROFILE = "busybox"
QUEUE_TIMEOUT_SECONDS = 60

HEALTH_STATUSES = frozenset({"available", "busy", "unavailable", "unknown"})
JOB_STATUSES = frozenset({"queued", "running", "succeeded", "failed", "cancelled", "expired"})
TERMINAL_STATUSES = frozenset({"succeeded", "failed", "cancelled", "expired"})

INPUT_V1 = b"regional-jobs-fixture-v1\n"
INPUT_V2 = b"regional-jobs-fixture-v2\n"
NESTED_BYTES = b"original-nested-value\n"

BUILD1_ARTIFACT = b"job=build-1\nsrc=regional-jobs-fixture-v1\n"
BUILD2_ARTIFACT = b"job=build-2\nsrc=regional-jobs-fixture-v1\n"
BUILD3_ARTIFACT = b"job=build-3\nsrc=regional-jobs-fixture-v2\n"
PARTIAL_ARTIFACT = b"partial-before-failure\n"

BUILD1_COMMAND = """set -eu
test "$PWD" = /work
test "$(id -u)" = 1000
test "$(ls /sys/class/net)" = lo
test ! -w /etc/passwd
test "$(cat input.txt)" = "regional-jobs-fixture-v1"
test "$(cat nested/info.txt)" = "original-nested-value"
mkdir -p out
printf 'job=build-1\\nsrc=%s\\n' "$(cat input.txt)" > out/artifact.txt
printf 'mutated-by-build-1\\n' > input.txt
printf 'scratch-only\\n' > scratch.txt
printf 'build-1 ok\\n'"""

FAIL_COMMAND = """set -u
mkdir -p out
printf 'partial-before-failure\\n' > out/partial.txt
printf 'mutated-by-failed-job\\n' > input.txt
printf 'failing on purpose\\n'
exit 7"""

BUILD2_COMMAND = """set -eu
test ! -e scratch.txt
test ! -e out/artifact.txt
test ! -e out/partial.txt
test "$(cat input.txt)" = "regional-jobs-fixture-v1"
mkdir -p out
printf 'job=build-2\\nsrc=%s\\n' "$(cat input.txt)" > out/artifact.txt
printf 'build-2 ok\\n'"""

BUILD3_COMMAND = """set -eu
test ! -e scratch.txt
test ! -e out/artifact.txt
test "$(cat input.txt)" = "regional-jobs-fixture-v2"
mkdir -p out
printf 'job=build-3\\nsrc=%s\\n' "$(cat input.txt)" > out/artifact.txt
printf 'build-3 ok\\n'"""


def is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def is_digest(value):
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def check_root(root, label):
    require(
        isinstance(root, dict)
        and is_digest(root.get("digest"))
        and is_int(root.get("generation"))
        and root["generation"] >= 0,
        f"invalid {label} root: {root}",
    )
    return root


def check_workspace(state, label, *, empty=None):
    require(
        isinstance(state, dict)
        and "workspace" in state
        and "versions" in state
        and isinstance(state.get("empty"), bool),
        f"invalid {label} workspace state: {state}",
    )
    check_root(state["workspace"], label)
    if empty is not None:
        require(state["empty"] is empty, f"expected {label} empty={empty}, got {state}")
    return state


def check_queue(info):
    require(isinstance(info, dict), f"invalid queue payload: {info}")
    require(
        info.get("profile") == PROFILE
        and info.get("network") == "none"
        and info.get("writable") == "fork"
        and info.get("queue_timeout_seconds") == QUEUE_TIMEOUT_SECONDS
        and all(
            is_int(info.get(field)) and info[field] > 0
            for field in ("timeout_seconds", "memory_mib", "command_bytes", "log_bytes")
        ),
        f"unexpected queue description: {info}",
    )
    health = info.get("health")
    health_keys = ("status", "worker_available", "slots", "running", "queued", "image_digest")
    require(
        isinstance(health, dict) and all(key in health for key in health_keys),
        f"incomplete queue health: {info}",
    )
    require(
        health["status"] in HEALTH_STATUSES
        and (health["worker_available"] is None or isinstance(health["worker_available"], bool))
        and all(
            health[key] is None or (is_int(health[key]) and health[key] >= 0)
            for key in ("slots", "running", "queued")
        )
        and (health["image_digest"] is None or isinstance(health["image_digest"], str)),
        f"invalid queue health values: {health}",
    )
    return info


def check_job(job, job_id, head, *, status=None, source_current=None):
    required = (
        "id",
        "queue",
        "workspace",
        "head",
        "profile",
        "status",
        "source_current",
        "output",
        "result",
        "image_digest",
        "attempt",
    )
    require(
        isinstance(job, dict) and all(key in job for key in required),
        f"incomplete job payload for {job_id}: {job}",
    )
    require(
        job["id"] == job_id
        and job["queue"] == QUEUE
        and job["workspace"] == SOURCE
        and job["head"] == head
        and job["profile"] == PROFILE
        and job["status"] in JOB_STATUSES
        and isinstance(job["source_current"], bool)
        and (job["image_digest"] is None or isinstance(job["image_digest"], str))
        and is_int(job["attempt"])
        and job["attempt"] >= 0,
        f"invalid job metadata for {job_id}: {job}",
    )
    if job["output"] is not None:
        check_root(job["output"], f"job {job_id} output")
    if job["result"] is not None:
        res = job["result"]
        require(
            isinstance(res, dict)
            and isinstance(res.get("text"), str)
            and is_int(res.get("exit_code"))
            and isinstance(res.get("ok"), bool),
            f"invalid job result for {job_id}: {res}",
        )
    if status is not None:
        allowed = (status,) if isinstance(status, str) else tuple(status)
        require(job["status"] in allowed, f"expected {job_id} status in {allowed}, got {job}")
    if source_current is not None:
        require(
            job["source_current"] is source_current,
            f"expected {job_id} source_current={source_current}, got {job}",
        )
    return job


def git_info(args):
    try:
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def make_fixture(work):
    source = work / "source"
    (source / "nested").mkdir(parents=True)
    (source / "input.txt").write_bytes(INPUT_V1)
    (source / "nested/info.txt").write_bytes(NESTED_BYTES)
    for path in (source / "input.txt", source / "nested/info.txt"):
        path.chmod(0o644)
    return source


class JobsDrill(Drill):
    """Reuse Drill lifecycle helpers with a BusyBox-only worker config and /v1/jobs routes."""

    def __init__(self, work, args):
        bin_dir = args.bin_dir.resolve()
        native = getattr(args, "native", None)
        guest = None if native else args.guest.resolve(strict=True)
        server = bin_dir / "regional-server"
        worker = bin_dir / "regional-worker"
        require(server.is_file(), f"missing regional-server binary: {server}")
        require(worker.is_file(), f"missing regional-worker binary: {worker}")
        if args.backend == "log":
            replica = bin_dir / "regional-replica"
            require(replica.is_file(), f"missing regional-replica binary: {replica}")

        self.work = work
        self.binary = worker
        self.db = work / "artifacts.sqlite"
        self.db.touch()
        self.token = secrets.token_hex(32)
        self.internal = secrets.token_hex(32)
        self.settings = {
            "REGIONAL_BACKEND": args.backend,
            "REGIONAL_DB": str(work / "authority.sqlite"),
            "REGIONAL_CREDENTIALS": json.dumps([
                {"tenant": TENANT, "token": self.token, "external_tools": True},
            ]),
            "REGIONAL_WORKER_TOKEN": self.internal,
            "REGIONAL_WORKSPACE_DB": str(self.db),
            "REGIONAL_JOB_QUEUES": json.dumps([
                {
                    "tenant": TENANT,
                    "name": QUEUE,
                    "profile": PROFILE,
                    "queue_timeout_seconds": QUEUE_TIMEOUT_SECONDS,
                },
            ]),
        }
        # BusyBox only: no toolchain or extra engine flags.
        self.config = {
            "embedded_v8": str(guest),
            "tenants": [TENANT],
            "workspace_db": str(self.db),
        }
        if native:
            guest = bin_dir / "regional-native-guest"
            self.config = {
                "native_linux": str(guest),
                "busybox": str(native.resolve(strict=True)),
                "tenants": [TENANT],
                "workspace_db": str(self.db),
            }
        self.lib = None
        self.report = {
            "backend": args.backend,
            "queue": QUEUE,
            "profile": PROFILE,
            "queueTimeoutSeconds": QUEUE_TIMEOUT_SECONDS,
            "workerConfigKeys": sorted(self.config),
            "guestSha256": digest(guest),
            "serverSha256": digest(server),
            "workerSha256": digest(worker),
            "source": git_info(["rev-parse", "HEAD"]),
            "branch": git_info(["branch", "--show-current"]),
            "machine": platform.machine(),
            "os": platform.platform(),
            "jobs": [],
        }

    def http(self, method, path, *, body=None, content_type=None, expected=200, auth=True):
        headers = {}
        if auth:
            headers["Authorization"] = "Bearer " + self.token
        if body is not None:
            if isinstance(body, str):
                body = body.encode()
            headers["Content-Type"] = content_type or "application/json"
        with closing(HTTPConnection("127.0.0.1", self.port, timeout=15)) as conn:
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            data = response.read()
            if response.status != expected:
                preview = data[:512].decode("utf-8", errors="replace")
                require(
                    False,
                    f"{method} {path} returned HTTP {response.status}, expected {expected}: {preview}",
                )
            return data, response

    def json_call(self, method, path, *, payload=None, expected=200, auth=True):
        body = None if payload is None else json.dumps(payload)
        data, _ = self.http(method, path, body=body, expected=expected, auth=auth)
        return json.loads(data) if data and expected == 200 else None

    def workspace(self, name):
        return self.json_call("GET", f"/v1/workspaces/{name}")

    def read_workspace_file(self, name, head, path, *, expected=200):
        query = urlencode({"head": head, "path": path})
        data, response = self.http("GET", f"/v1/workspaces/{name}/files?{query}", expected=expected)
        if expected == 200:
            got_root = response.getheader("x-workspace-root")
            require(
                got_root == head,
                f"workspace {name}/{path} returned x-workspace-root={got_root!r}, expected {head!r}",
            )
        return data

    def write_workspace_file(self, name, path, data, *, base, generation, op_id):
        query = urlencode({"id": op_id, "base": base, "generation": generation, "path": path})
        raw, _ = self.http(
            "PUT",
            f"/v1/workspaces/{name}/files?{query}",
            body=data,
            content_type="application/octet-stream",
            expected=200,
        )
        reply = json.loads(raw)
        require(reply.get("accepted") is True, f"workspace edit not accepted: {reply}")
        check_root(reply.get("workspace"), f"{name} edit")
        return reply

    def queue_info(self):
        return check_queue(self.json_call("GET", f"/v1/jobs/{QUEUE}"))

    def job_payload(self, head, command, *, profile=PROFILE, network="none", writable="fork"):
        return {
            "workspace": SOURCE,
            "head": head,
            "profile": profile,
            "command": command,
            "network": network,
            "writable": writable,
        }

    def submit_job(self, job_id, payload, *, expected=200):
        return self.json_call("POST", f"/v1/jobs/{QUEUE}/{job_id}", payload=payload, expected=expected)

    def inspect_job(self, job_id):
        return self.json_call("GET", f"/v1/jobs/{QUEUE}/{job_id}")

    def cancel_job(self, job_id):
        return self.json_call("DELETE", f"/v1/jobs/{QUEUE}/{job_id}")

    def read_job_file(self, job_id, path, *, expected_root=None, expected=200):
        query = urlencode({"path": path})
        data, response = self.http("GET", f"/v1/jobs/{QUEUE}/{job_id}/files?{query}", expected=expected)
        if expected == 200 and expected_root is not None:
            got_root = response.getheader("x-workspace-root")
            require(
                got_root == expected_root,
                f"job {job_id}/{path} returned x-workspace-root={got_root!r}, expected {expected_root!r}",
            )
        return data

    def wait_terminal(self, job_id, head, worker):
        start = time.monotonic()

        def done():
            job = check_job(self.inspect_job(job_id), job_id, head)
            return job if job["status"] in TERMINAL_STATUSES else None

        try:
            job = wait_for(f"job {job_id}", done, [("worker", worker)])
        except Exception as err:
            log = self.log.read_text(errors="replace") if self.log.exists() else ""
            raise type(err)(f"{err}\nworker log:\n{log}") from None
        elapsed_ms = round((time.monotonic() - start) * 1000)
        return job, elapsed_ms


def record_job(report, job, elapsed_ms, *, artifact_bytes=None):
    row = {
        "id": job["id"],
        "status": job["status"],
        "head": job["head"],
        "source_current": job["source_current"],
        "attempt": job["attempt"],
        "output": job["output"],
        "exit_code": None if job["result"] is None else job["result"]["exit_code"],
        "image_digest": job["image_digest"],
        "elapsedMs": elapsed_ms,
    }
    if artifact_bytes is not None:
        row["artifactSha256"] = hashlib.sha256(artifact_bytes).hexdigest()
        row["artifactBytes"] = len(artifact_bytes)
    report["jobs"].append(row)
    print(f"{job['id']} -> {job['status']} in {elapsed_ms} ms", file=sys.stderr, flush=True)


def local_bun(drill, tools):
    """Exercise direct SQLite dispatch with a narrowly scoped loopback reporter."""
    from bun_toolchain import verify
    from durable_node import child

    verify(tools)
    work = drill.work
    local = {"REGIONAL_DB": drill.settings["REGIONAL_DB"], "REGIONAL_WORKERS": "1",
             "REGIONAL_MODEL": "external", "REGIONAL_GUEST_MEMORY_MIB": "192",
             "REGIONAL_HEARTBEAT_TOKEN": drill.settings["REGIONAL_HEARTBEAT_TOKEN"],
             "REGIONAL_HEARTBEAT_URL": f"http://127.0.0.1:{drill.port}"}

    def config(name, data):
        path = work / name
        path.write_text(json.dumps(data))
        return str(path)

    bun = dict(drill.config, execution_profile={"name": "bun", "directory": str(tools)})
    if sys.platform == "darwin":
        bun["macos_isolation"] = {"rss_limit_mib": 768}
    local["REGIONAL_WORKER_ROUTES"] = config("routes.json", [
        dict(tenant=TENANT, pool="default", profile=PROFILE),
        dict(tenant=TENANT, agent="job.js", pool="lang", profile="bun"),
    ])
    local["REGIONAL_WORKER_POOLS"] = config("pools.json", [
        dict(pool="default", guest_config=config("shell.json", drill.config)),
        dict(pool="lang", guest_config=config("bun.json", bun)),
    ])
    url = "/v1/jobs/js"
    source = drill.workspace(SOURCE)
    with child([drill.binary], work, env=local) as worker:
        def available():
            info = drill.json_call("GET", url)
            return info if info["health"]["worker_available"] else None

        info = wait_for("local Bun heartbeat", available, [("worker", worker)])
        pin = info["health"]["image_digest"]
        require(info["memory_mib"] == 192 and is_digest(pin) and pin != drill.report["image"],
                "wrong profile or image advertised for exact route")
        payload = drill.job_payload(source["workspace"]["digest"],
                                    """test "$(ls /sys/class/net)" = lo && test "$(id -u)" = 1000 &&
test -z "$REGIONAL_HEARTBEAT_TOKEN" && bun -e 'await Bun.write("version", Bun.version)'""",
                                    profile="bun")
        payload["image_digest"] = pin
        drill.json_call("POST", url + "/runtime", payload=payload)

        def complete():
            job = drill.json_call("GET", url + "/runtime")
            return job if job["status"] in TERMINAL_STATUSES else None

        done = wait_for("local Bun job", complete, [("worker", worker)])
        require(done["status"] == "succeeded" and done["image_digest"] == pin and done["attempt"] == 1,
                f"local Bun job failed: {done}")
        data, response = drill.http("GET", url + "/runtime/files?path=version")
        require(data == b"1.3.1" and response.getheader("x-workspace-root") == done["output"]["digest"],
                "incorrect Bun version or output root")
        require(drill.workspace(SOURCE) == source, "language profile modified the source")
        drill.report["localBun"] = {"version": data.decode(), "image": pin, "attempt": done["attempt"]}


def exercise(args, work):
    source = make_fixture(work)
    drill = JobsDrill(work, args)
    if args.bun_tools:
        drill.settings["REGIONAL_HEARTBEAT_TOKEN"] = secrets.token_hex(32)
        queues = json.loads(drill.settings["REGIONAL_JOB_QUEUES"])
        queues.append(dict(name="js", tenant=TENANT, profile="bun"))
        drill.settings["REGIONAL_JOB_QUEUES"] = json.dumps(queues)

    with ExitStack() as storage:
        if args.backend == "log":
            drill.settings.update(replicas(storage, work, drill.binary.parent))

        with ExitStack() as first:
            drill.owner(first, "first")

            # Operator pre-provisions source and scratch using legacy internal keys.
            project_import = drill.upload("import-workspace", f"agent/{TENANT}/{SOURCE}", source)
            compute_import = drill.upload("import-workspace", f"agent/{TENANT}/{SCRATCH}")
            if args.bun_tools:
                drill.upload("import-workspace", f"agent/{TENANT}/job.js")
            shutil.rmtree(source)
            drill.report["projectImport"] = project_import
            drill.report["computeImport"] = compute_import

            # Bearer auth is required for both workspaces and job queues.
            drill.json_call("GET", f"/v1/workspaces/{SOURCE}", expected=401, auth=False)
            drill.json_call("GET", f"/v1/jobs/{QUEUE}", expected=401, auth=False)

            # Inspect pre-provisioned workspaces and queue before starting any worker.
            initial_project = check_workspace(drill.workspace(SOURCE), SOURCE, empty=False)
            # Scratch is deliberately inaccessible to clients, including through
            # older object APIs. Only this job’s output can be read.
            for url in (f"/v1/workspaces/{SCRATCH}", f"/v1/agent/{SCRATCH}", f"/v1/agent/{SCRATCH}/workspace"):
                drill.json_call("GET", url, expected=403)
            require(
                initial_project["workspace"] == project_import["workspace"],
                f"imported project root mismatch: {initial_project} vs {project_import}",
            )
            head_v1 = initial_project["workspace"]["digest"]
            require(
                drill.read_workspace_file(SOURCE, head_v1, "input.txt") == INPUT_V1,
                "initial project input.txt mismatch",
            )
            drill.report["queueBeforeWorker"] = drill.queue_info()

            # Incorrect profile and network policies must fail with HTTP 422 without mutating state.
            bad_profile = drill.job_payload(head_v1, "echo nope", profile="node")
            drill.submit_job("reject-profile", bad_profile, expected=422)
            bad_network = drill.job_payload(head_v1, "echo nope", network="host")
            drill.submit_job("reject-network", bad_network, expected=422)
            for rejected in ("reject-profile", "reject-network"):
                drill.json_call("GET", f"/v1/jobs/{QUEUE}/{rejected}", expected=404)
            require(drill.workspace(SOURCE) == initial_project, "422 rejection mutated source workspace")

            # Submit, retry idempotently, reject conflicting reuse (409), and cancel before any worker starts.
            cancel_body = drill.job_payload(head_v1, "echo should-not-run > out.txt")
            queued = check_job(
                drill.submit_job("cancel-before-worker", cancel_body),
                "cancel-before-worker",
                head_v1,
                status="queued",
                source_current=True,
            )
            require(
                queued["output"] is None and queued["result"] is None and queued["attempt"] == 0,
                f"unexpected queued job state: {queued}",
            )
            retry_queued = check_job(
                drill.submit_job("cancel-before-worker", cancel_body),
                "cancel-before-worker",
                head_v1,
                status="queued",
                source_current=True,
            )
            require(retry_queued == queued, f"idempotent queued retry diverged: {retry_queued} vs {queued}")
            require(drill.inspect_job("cancel-before-worker") == queued, "GET disagreed with POST for queued job")

            conflict_body = drill.job_payload(head_v1, "echo conflicting-command")
            drill.submit_job("cancel-before-worker", conflict_body, expected=409)
            require(drill.inspect_job("cancel-before-worker") == queued, "409 conflict altered queued job")

            cancelled = check_job(
                drill.cancel_job("cancel-before-worker"),
                "cancel-before-worker",
                head_v1,
                status="cancelled",
                source_current=True,
            )
            require(
                cancelled["output"] is None and cancelled["result"] is None and cancelled["attempt"] == 0,
                f"unexpected cancelled job state: {cancelled}",
            )
            require(drill.inspect_job("cancel-before-worker") == cancelled, "GET disagreed with DELETE")
            require(drill.cancel_job("cancel-before-worker") == cancelled, "repeat DELETE was not idempotent")
            require(
                drill.submit_job("cancel-before-worker", cancel_body) == cancelled,
                "idempotent POST after cancel diverged",
            )
            drill.submit_job("cancel-before-worker", conflict_body, expected=409)
            record_job(drill.report, cancelled, 0)

            # Start HTTP-connected BusyBox worker (direct owner port, no toolchain).
            with drill.worker(port=drill.port) as worker:
                # Job 1: exec writes into /work and mutates input.txt; source must remain untouched.
                build1_body = drill.job_payload(head_v1, BUILD1_COMMAND)
                submitted1 = check_job(
                    drill.submit_job("build-1", build1_body),
                    "build-1",
                    head_v1,
                    status=("queued", "running", "succeeded"),
                    source_current=True,
                )
                build1, build1_ms = drill.wait_terminal("build-1", head_v1, worker)
                check_job(build1, "build-1", head_v1, status="succeeded", source_current=True)
                require(
                    build1["output"] is not None
                    and build1["attempt"] == 1
                    and build1["result"] == {"ok": True, "exit_code": 0, "text": "build-1 ok\n"}
                    and isinstance(build1["image_digest"], str)
                    and bool(build1["image_digest"]),
                    f"unexpected build-1 completion: {build1}",
                )
                require(
                    submitted1["id"] == build1["id"] and submitted1["head"] == build1["head"],
                    "build-1 identity changed after submission",
                )
                image_digest = build1["image_digest"]
                drill.report["image"] = image_digest

                # Idempotent retry and conflicting reuse after terminal completion.
                require(drill.submit_job("build-1", build1_body) == build1, "post-completion retry diverged")
                drill.submit_job("build-1", drill.job_payload(head_v1, "echo other"), expected=409)

                # Verify pinned job artifacts and confirm source workspace was not modified by exec writes.
                art1 = drill.read_job_file("build-1", "out/artifact.txt", expected_root=build1["output"]["digest"])
                require(art1 == BUILD1_ARTIFACT, f"unexpected build-1 artifact: {art1!r}")
                mutated1 = drill.read_job_file("build-1", "input.txt", expected_root=build1["output"]["digest"])
                require(mutated1 == b"mutated-by-build-1\n", f"expected fork write in build-1: {mutated1!r}")
                drill.read_job_file("build-1", "missing.txt", expected=404)

                require(drill.workspace(SOURCE) == initial_project, "build-1 exec writes mutated source workspace")
                require(
                    drill.read_workspace_file(SOURCE, head_v1, "input.txt") == INPUT_V1,
                    "source input.txt changed after build-1",
                )
                drill.read_workspace_file(SOURCE, head_v1, "scratch.txt", expected=404)
                drill.read_workspace_file(SOURCE, head_v1, "out/artifact.txt", expected=404)
                require(
                    drill.inspect_job("cancel-before-worker") == cancelled,
                    "worker executed previously cancelled job",
                )
                record_job(drill.report, build1, build1_ms, artifact_bytes=art1)

                # Job 2: nonzero exit is a terminal failure on attempt 1 and leaves source untouched.
                fail_body = drill.job_payload(head_v1, FAIL_COMMAND)
                check_job(
                    drill.submit_job("fail-nonzero", fail_body),
                    "fail-nonzero",
                    head_v1,
                    status=("queued", "running", "failed"),
                    source_current=True,
                )
                failed, fail_ms = drill.wait_terminal("fail-nonzero", head_v1, worker)
                check_job(failed, "fail-nonzero", head_v1, status="failed", source_current=True)
                require(
                    failed["attempt"] == 1
                    and failed["image_digest"] == image_digest
                    and failed["result"] == {"ok": False, "exit_code": 7, "text": "failing on purpose\n"},
                    f"unexpected nonzero exit result: {failed}",
                )
                if failed["output"] is not None:
                    partial = drill.read_job_file(
                        "fail-nonzero", "out/partial.txt", expected_root=failed["output"]["digest"]
                    )
                    require(partial == PARTIAL_ARTIFACT, f"unexpected diagnostic file: {partial!r}")
                require(drill.workspace(SOURCE) == initial_project, "failed job mutated source workspace")
                require(
                    drill.read_workspace_file(SOURCE, head_v1, "input.txt") == INPUT_V1,
                    "source input.txt changed after failed job",
                )
                record_job(drill.report, failed, fail_ms)

                # Job 3: reuse the compute slot with a clean fork and distinct artifact bytes.
                build2_body = drill.job_payload(head_v1, BUILD2_COMMAND)
                check_job(
                    drill.submit_job("build-2", build2_body),
                    "build-2",
                    head_v1,
                    status=("queued", "running", "succeeded"),
                    source_current=True,
                )
                build2, build2_ms = drill.wait_terminal("build-2", head_v1, worker)
                check_job(build2, "build-2", head_v1, status="succeeded", source_current=True)
                require(
                    build2["output"] is not None
                    and build2["output"]["digest"] != build1["output"]["digest"]
                    and build2["output"]["generation"] > build1["output"]["generation"]
                    and build2["attempt"] == 1
                    and build2["image_digest"] == image_digest
                    and build2["result"] == {"ok": True, "exit_code": 0, "text": "build-2 ok\n"},
                    f"unexpected build-2 completion: {build2}",
                )
                art2 = drill.read_job_file("build-2", "out/artifact.txt", expected_root=build2["output"]["digest"])
                require(art2 == BUILD2_ARTIFACT, f"unexpected build-2 artifact: {art2!r}")

                # Earlier build-1 job and its pinned artifact must survive slot reuse intact.
                require(drill.inspect_job("build-1") == build1, "slot reuse altered build-1 record")
                art1_reused = drill.read_job_file(
                    "build-1", "out/artifact.txt", expected_root=build1["output"]["digest"]
                )
                require(art1_reused == BUILD1_ARTIFACT, "slot reuse corrupted build-1 pinned artifact")
                require(drill.workspace(SOURCE) == initial_project, "build-2 mutated source workspace")

                wait_for("worker heartbeat", lambda: drill.queue_info()["health"]["worker_available"], [("worker", worker)])
                drill.report["queueWithWorker"] = drill.queue_info()
                require(drill.report["queueWithWorker"]["health"]["image_digest"] == image_digest,
                        "heartbeat did not match actual guest image")
                record_job(drill.report, build2, build2_ms, artifact_bytes=art2)

        # Both writers are stopped. Exercise the real v11 backup reader and
        # point the replacement owner and worker at the recovered files only.
        if args.backend == "sqlite":
            sys.path.insert(0, str(ROOT / "ops"))
            from portable.backup import capture, restore

            repo, recovered = work / "backup", work / "recovered"
            repo.mkdir(mode=0o700)
            saved = capture(Path(drill.settings["REGIONAL_DB"]), drill.db, repo,
                            fenced=True, allow_same_device=True)
            restored = restore(repo, saved["pin"], recovered)
            require(saved["sha256"] == restored["sha256"], "restored jobs database pair changed")
            drill.settings["REGIONAL_DB"] = str(recovered / "authority.sqlite")
            drill.db = recovered / "artifacts.sqlite"
            drill.config["workspace_db"] = drill.settings["REGIONAL_WORKSPACE_DB"] = str(drill.db)
            drill.report["verifiedPairRestore"] = True

        # The replacement owner always uses a new local cache directory.
        with ExitStack() as restarted:
            drill.owner(restarted, "restarted")
            drill.report["queueAfterRestart"] = drill.queue_info()

            require(drill.workspace(SOURCE) == initial_project, "owner restart changed source workspace")
            require(drill.inspect_job("cancel-before-worker") == cancelled, "restart changed cancelled job")
            require(drill.inspect_job("build-1") == build1, "restart changed build-1 record")
            require(drill.inspect_job("fail-nonzero") == failed, "restart changed fail-nonzero record")
            require(drill.inspect_job("build-2") == build2, "restart changed build-2 record")

            # Both pinned artifacts and idempotency/conflict semantics must survive owner restart.
            require(
                drill.read_job_file("build-1", "out/artifact.txt", expected_root=build1["output"]["digest"])
                == BUILD1_ARTIFACT,
                "restart broke build-1 pinned artifact",
            )
            require(
                drill.read_job_file("build-2", "out/artifact.txt", expected_root=build2["output"]["digest"])
                == BUILD2_ARTIFACT,
                "restart broke build-2 pinned artifact",
            )
            require(drill.submit_job("build-1", build1_body) == build1, "post-restart retry diverged")
            drill.submit_job("build-1", drill.job_payload(head_v1, "echo post-restart-conflict"), expected=409)

            # Edit source workspace and confirm earlier jobs become stale (source_current=false)
            # while remaining pinned to their original output roots.
            edited = drill.write_workspace_file(
                SOURCE,
                "input.txt",
                INPUT_V2,
                base=head_v1,
                generation=initial_project["workspace"]["generation"],
                op_id="edit-source-v2",
            )
            head_v2 = edited["workspace"]["digest"]
            require(
                head_v2 != head_v1 and edited["workspace"]["generation"] == initial_project["workspace"]["generation"] + 1,
                f"source edit did not advance root: {edited}",
            )
            updated_project = check_workspace(drill.workspace(SOURCE), SOURCE, empty=False)
            require(updated_project["workspace"] == edited["workspace"], "GET workspace missed edit")
            require(
                drill.read_workspace_file(SOURCE, head_v2, "input.txt") == INPUT_V2,
                "edited input.txt bytes mismatch",
            )

            stale1 = check_job(drill.inspect_job("build-1"), "build-1", head_v1, status="succeeded", source_current=False)
            stale2 = check_job(drill.inspect_job("build-2"), "build-2", head_v1, status="succeeded", source_current=False)
            require(stale1["output"] == build1["output"] and stale2["output"] == build2["output"],
                    "source edit dropped pinned job output roots")
            require(
                drill.read_job_file("build-1", "out/artifact.txt", expected_root=build1["output"]["digest"])
                == BUILD1_ARTIFACT,
                "source edit broke build-1 pinned artifact",
            )

            # Run a fresh job against head_v2 after restart to confirm resumed execution on the new head.
            with drill.worker(port=drill.port) as worker:
                build3_body = drill.job_payload(head_v2, BUILD3_COMMAND)
                check_job(
                    drill.submit_job("build-3", build3_body),
                    "build-3",
                    head_v2,
                    status=("queued", "running", "succeeded"),
                    source_current=True,
                )
                build3, build3_ms = drill.wait_terminal("build-3", head_v2, worker)
                check_job(build3, "build-3", head_v2, status="succeeded", source_current=True)
                require(
                    build3["output"] is not None
                    and build3["attempt"] == 1
                    and build3["image_digest"] == image_digest
                    and build3["result"] == {"ok": True, "exit_code": 0, "text": "build-3 ok\n"},
                    f"unexpected build-3 completion: {build3}",
                )
                art3 = drill.read_job_file("build-3", "out/artifact.txt", expected_root=build3["output"]["digest"])
                require(art3 == BUILD3_ARTIFACT, f"unexpected build-3 artifact: {art3!r}")
                require(
                    drill.read_job_file("build-1", "out/artifact.txt", expected_root=build1["output"]["digest"])
                    == BUILD1_ARTIFACT,
                    "post-restart slot reuse broke build-1 pinned artifact",
                )
                require(drill.workspace(SOURCE) == updated_project, "build-3 mutated edited source workspace")
                record_job(drill.report, build3, build3_ms, artifact_bytes=art3)
                if args.sdk:
                    # Mutates only this disposable fixture, after the source invariants.
                    subprocess.run(
                        ["node", ROOT / "sdk/typescript/examples/smoke.ts"],
                        env={"PATH": os.environ["PATH"], "RO_TOKEN": drill.token,
                             "RO_URL": f"http://127.0.0.1:{drill.port}",
                             "RO_QUEUE": QUEUE, "RO_WORKSPACE": SOURCE},
                        timeout=90, stdout=sys.stderr, check=True,
                    )
                    drill.report["sdk"] = "passed"

            if args.bun_tools:
                local_bun(drill, args.bun_tools.resolve(strict=True))

    drill.report["checks"] = {
        "unauthenticatedRejected401": True,
        "incorrectProfileRejected422": True,
        "incorrectNetworkRejected422": True,
        "cancelledBeforeWorker": True,
        "idempotentRetry": True,
        "conflictingReuse409": True,
        "sourceUnchangedAfterExecWrites": True,
        "nonzeroExitTerminalFailure": True,
        "artifactPinnedAfterSlotReuse": True,
        "artifactPinnedAfterRestart": True,
        "staleAfterSourceEdit": True,
    }
    return drill.report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bun-tools", type=Path, help="also test local SQLite worker routing to pinned Bun")
    parser.add_argument("--sdk", action="store_true", help="also run the TypeScript SDK with Node 24")
    parser.add_argument("--backend", choices=["sqlite", "log"], default="sqlite")
    parser.add_argument("--bin-dir", type=Path, default=ROOT / "target/release")
    parser.add_argument("--guest", type=Path, default=ROOT / "guests/embedded/target/release/regional-embedded-guest")
    parser.add_argument("--native", type=Path, metavar="BUSYBOX",
                        help="use the native Linux guest from --bin-dir with this static BusyBox")
    args = parser.parse_args()
    if args.bun_tools and args.backend != "sqlite":
        parser.error("--bun-tools exercises a local worker and requires --backend sqlite")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ro-jobs-") as directory:
        print(json.dumps(exercise(args, Path(directory).resolve()), indent=2))


if __name__ == "__main__":
    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    main()
