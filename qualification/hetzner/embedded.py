"""A single SQLite owner and one local worker serving the pinned Bun profile."""
from contextlib import contextmanager
import json
from pathlib import Path
import secrets
import sys
import time
from types import SimpleNamespace

from repair import BUN, check

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "unkernel"))
from bun_toolchain import PIN, verify
from durable_node import child, digest, wait_for
from jobs import JobsDrill, QUEUE, SOURCE, SCRATCH, TENANT, TERMINAL_STATUSES, is_digest
from jobs_recovery import Processes


@contextmanager
def embedded(work, args, meter, metadata):
    native = args.backend == "native"
    if not native:
        verify(args.bun_tools)
        check(PIN["runtime"]["version"] == BUN, "unexpected Bun profile")
    drill = JobsDrill(work, SimpleNamespace(backend="sqlite", guest=args.guest, bin_dir=args.bin_dir,
                                            native=args.busybox if native else None))
    metadata.update({k: drill.report[k] for k in ("serverSha256", "workerSha256", "guestSha256")})
    if native:
        metadata.update(bunSha256=digest(args.bun_root / "usr/local/bin/bun"))
    else:
        metadata.update(bunSha256=PIN["runtime"]["sha256"], debianSha256=PIN["debian"]["sha256"])
    heartbeat = secrets.token_hex(32)
    drill.settings.update(
        REGIONAL_JOB_QUEUES=json.dumps([dict(name=QUEUE, tenant=TENANT, profile="bun")]),
        REGIONAL_HEARTBEAT_TOKEN=heartbeat,
        REGIONAL_LIMITS=json.dumps(dict(tenant_rps=500, tenant_burst=1000)))
    if native:
        del drill.config["busybox"]
        drill.config["toolchain"] = dict(name="bun", root=str(args.bun_root.resolve()))
        drill.config["linux_isolation"] = dict(cgroup_root=str(args.guest_cgroup), memory_mib=512,
                                               pids_max=128, cpu_percent=400)
    else:
        drill.config["execution_profile"] = dict(name="bun", directory=str(args.bun_tools.resolve()))
    if sys.platform == "darwin":
        drill.config["macos_isolation"] = dict(rss_limit_mib=768)
    with Processes() as stack:
        # Drill.owner creates a fresh loopback server and checks its internal API.
        drill.owner(stack, "bench")
        meter.member(stack.children[0].pid, "owner")
        for name in (SOURCE, SCRATCH):
            drill.upload("import-workspace", f"agent/{TENANT}/{name}")
        log = work / "worker.log"
        env = dict(REGIONAL_DB=drill.settings["REGIONAL_DB"], REGIONAL_MODEL="external",
                   REGIONAL_WORKERS="1", REGIONAL_GUEST_MEMORY_MIB="512" if native else "192",
                   REGIONAL_GUEST_CONFIG=str(work / "config.json"), REGIONAL_WORKSPACE_METRICS="1",
                   REGIONAL_HEARTBEAT_TOKEN=heartbeat,
                   REGIONAL_HEARTBEAT_URL=f"http://127.0.0.1:{drill.port}")
        out = stack.enter_context(log.open("wb"))
        worker = stack.enter_context(child([drill.binary], work, env=env, output=out))
        meter.member(worker.pid, "worker")

        def available():
            info = drill.json_call("GET", f"/v1/jobs/{QUEUE}")
            return info if info["health"]["worker_available"] else None

        info = wait_for("Bun heartbeat", available, [("worker", worker)])
        pin = info["health"]["image_digest"]
        check(info["profile"] == "bun" and info["network"] == "none"
              and info["writable"] == "fork" and is_digest(pin), "wrong worker configuration")
        metadata["image"] = pin
        yield Embedded(drill, pin, log, worker)
        if native and b"workspace guest " in log.read_bytes():
            # A native guest can finish between two samples. The worker reports
            # each launch, and the policy above placed it below this slice.
            meter.members.add("guest")


class Embedded:
    def __init__(self, drill, pin, log, worker):
        self.drill, self.image, self.log, self.worker = drill, pin, log, worker

    @contextmanager
    def session(self, row):
        offset = self.log.stat().st_size
        try:
            yield
        finally:
            with self.log.open("rb") as stream:
                stream.seek(offset)
                for line in stream:
                    for kind in ("guest", "staging"):
                        prefix = f"workspace {kind} ".encode()
                        if line.startswith(prefix):
                            metrics = json.loads(line[len(prefix):])
                            row.setdefault(kind, []).append(
                                {k: v for k, v in metrics.items() if type(v) is int})
            row["launchesObserved"] = len(row.get("guest", []))

    def snapshot(self):
        return self.drill.workspace(SOURCE)["workspace"]

    def write(self, root, name, value, key):
        reply = self.drill.write_workspace_file(SOURCE, name, value.encode(), base=root["digest"],
                                                generation=root["generation"], op_id=key)
        return reply["workspace"]

    def read(self, root, name):
        return self.drill.read_workspace_file(SOURCE, root["digest"], name).decode()

    def submit(self, ticket):
        payload = self.drill.job_payload(ticket["head"], ticket["command"], profile="bun")
        payload["image_digest"] = ticket["image"]
        job = self.drill.submit_job(ticket["id"], payload)
        check(job["id"] == ticket["id"] and job["head"] == ticket["head"]
              and job["workspace"] == SOURCE and job["profile"] == "bun", "wrong admission")
        return job

    def wait(self, job_id, deadline):
        while time.monotonic() < deadline:
            check(self.worker.poll() is None, "worker exited")
            job = self.drill.inspect_job(job_id)
            if job["status"] in TERMINAL_STATUSES:
                return job
            time.sleep(0.05)
        self.drill.cancel_job(job_id)
        raise TimeoutError

    def artifact(self, job_id, root, name):
        return self.drill.read_job_file(job_id, name, expected_root=root)
