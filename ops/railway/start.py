"""One trusted test tenant. Keep both databases on one persistent volume."""
from contextlib import closing
import json
import os
from pathlib import Path
import re
import secrets
import signal
import sqlite3
import subprocess
import tempfile
import time

BIN = Path("/usr/local/bin")
SERVER = BIN / "regional-server"
WORKER = BIN / "regional-worker"
GUEST = BIN / "regional-embedded-guest"
VOLUME = Path("/data")
DATA = VOLUME / "regional"
AUTHORITY = DATA / "authority.sqlite"
ARTIFACTS = DATA / "artifacts.sqlite"
AGENT = "personal"
TENANT = "owner"
IMAGES = Path(__file__).resolve().parent / "images"


def worker_plan(count, targets, directory, images, preboot=None):
    """Give each scratch agent exactly one route, never the project shell route."""
    if preboot is not None and not re.fullmatch(r"[1-9][0-9]{0,3}|10000", preboot):
        raise SystemExit("REGIONAL_SHELL_PREBOOT_MS must be 1..10000 or unset")
    if not 0 <= count <= 32:
        raise SystemExit("REGIONAL_WORKSPACE_COUNT must be between 0 and 32")
    if not isinstance(targets, list):
        raise SystemExit("REGIONAL_VERIFIERS must be a JSON array")
    pools = {AGENT: "shell", **{f"workspace_{i}": "shell" for i in range(1, count + 1)}}
    for target in targets:
        if (not isinstance(target, dict) or target.get("tenant") != TENANT
                or set(target) - {"tenant", "agent", "profile", "bun_cache"}):
            raise SystemExit("Invalid personal verifier target")
        name = target.get("agent")
        if (not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", name)
                or name.startswith("workspace_") or name in pools):
            raise SystemExit("Verifiers require unique non-project agent names")
        profile = target.get("profile", "bun" if "bun_cache" in target else None)
        if profile not in (None, "bun", "chromium") or ("bun_cache" in target and profile != "bun"):
            raise SystemExit("Unsupported verifier profile or cache binding")
        pools[name] = profile or "build"

    profiles = {"shell": "busybox", "build": "busybox", "bun": "bun", "chromium": "chromium"}
    routes = directory / "routes.json"
    routes.write_text(json.dumps([
        dict(tenant=TENANT, agent=name, pool=pool, profile=profiles[pool])
        for name, pool in pools.items()
    ]))
    bindings = []
    for pool in dict.fromkeys(pools.values()):
        guest = dict(embedded_v8=str(GUEST), workspace_db=str(ARTIFACTS), tenants=[TENANT])
        if profiles[pool] == "busybox":
            guest["wasm_baseline_only"] = True
            if pool == "shell" and preboot is not None:
                guest["preboot_idle_ms"] = int(preboot)
        else:
            tools = images / pool
            binary = "chromium.img" if pool == "chromium" else "bun"
            if not (tools / binary).is_file() or not (tools / "debian.erofs").is_file():
                raise SystemExit(f"Missing packaged {pool} images")
            profile = dict(name=pool, directory=str(tools))
            if pool == "chromium":
                profile["runtime"] = json.loads((tools / "pin.json").read_bytes())
            guest["execution_profile"] = profile
        config = directory / f"guest-{pool}.json"
        config.write_text(json.dumps(guest))
        bindings.append(dict(pool=pool, guest_config=str(config)))
    # Reserve one slot across the whole service. Distinct pool processes with
    # one slot each could launch a Bun guest and a shell at the same time.
    configs = directory / "pools.json"
    configs.write_text(json.dumps(bindings))
    worker = dict(REGIONAL_DB=str(AUTHORITY), REGIONAL_MODEL="external",
                  REGIONAL_WORKERS="1", REGIONAL_WORKER_POOLS=str(configs),
                  REGIONAL_WORKER_ROUTES=str(routes))
    return pools, worker


class VolumeMonitor:
    """Observe the mount without opening the databases or walking project files."""

    def __init__(self):
        self.next_sample = self.next_log = 0
        self.previous = None

    def poll(self, now):
        if now < self.next_sample:
            return
        self.next_sample = now + 30
        status, metrics = "unknown", {}
        try:
            fs = os.statvfs(DATA)
            # Exclude blocks reserved for root. The runtime writes as uid 10001.
            used = (fs.f_blocks - fs.f_bfree) * fs.f_frsize
            available = max(0, fs.f_bavail) * fs.f_frsize
            if used >= 0 and used + available > 0:
                percent = 100 * used // (used + available)
                status = "critical" if percent >= 90 else "warning" if percent >= 75 else "ok"
                metrics = dict(used_bytes=used, available_bytes=available, used_percent=percent)
        except OSError:
            # Keep the supervisor alive and omit details about the filesystem.
            pass
        if status != self.previous or now >= self.next_log:
            level = {"ok": "info", "critical": "error"}.get(status, "warn")
            print(json.dumps(dict(event="runtime_volume", level=level, status=status, **metrics)),
                  flush=True)
            self.previous = status
            self.next_log = now + (3600 if status == "ok" else 300)


def backup_legacy_pair(authority, artifacts):
    """Run under the exclusive volume mount before starting either writer."""
    dest = authority.parent / "before-workspace-api"
    if not authority.exists():
        return
    with closing(sqlite3.connect(artifacts.as_uri() + "?mode=ro", uri=True)) as db:
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='workspace_uploads'").fetchone():
            return
    if dest.exists():
        if not all((dest / src.name).is_file() for src in (authority, artifacts)):
            raise SystemExit("Incomplete pre-upgrade backup")
        return
    with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
        for src in (authority, artifacts):
            with closing(sqlite3.connect(src.as_uri() + "?mode=ro", uri=True)) as live, \
                    closing(sqlite3.connect(Path(tmp) / src.name)) as copy:
                live.backup(copy)
                copy.execute("PRAGMA journal_mode=DELETE")
                if copy.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise SystemExit("Pre-upgrade database backup failed integrity check")
        Path(tmp).rename(dest)
    print("Verified pre-upgrade authority and artifact backups", flush=True)


def local_heartbeat(worker, server, port):
    # Only these two children receive this per-boot credential. No worker API
    # token is needed for a worker accessing the local authority directly.
    worker["REGIONAL_HEARTBEAT_TOKEN"] = server["REGIONAL_HEARTBEAT_TOKEN"] = secrets.token_hex(32)
    worker["REGIONAL_HEARTBEAT_URL"] = f"http://127.0.0.1:{port}"


def prepare(monitor):
    os.umask(0o077)
    port = int(os.environ.get("PORT", "8080"))
    if not 1 <= port <= 65535:
        raise SystemExit("Invalid PORT")
    token = os.environ.pop("REGIONAL_TOKEN", "")
    if not re.fullmatch("[a-f0-9]{64}", token):
        raise SystemExit("REGIONAL_TOKEN must be 32 random bytes encoded in lowercase hex")
    if not any(line.split()[4] == str(VOLUME) for line in Path("/proc/self/mountinfo").read_text().splitlines()):
        raise SystemExit("Refusing to store data without a volume at /data")
    DATA.mkdir(exist_ok=True)
    if DATA.is_symlink():
        raise SystemExit("Refusing symlinked data directory")
    if os.geteuid() == 0:
        os.chown(DATA, 10001, 10001)
        os.setgroups([])
        os.setgid(10001)
        os.setuid(10001)
    os.chdir(DATA)
    monitor.poll(time.monotonic())
    if AUTHORITY.exists() != ARTIFACTS.exists():
        raise SystemExit("Database pair incomplete. Restore both files from the same backup.")
    # Fail before serving if the host cannot run our mandatory seccomp build.
    probe = subprocess.run([GUEST, "--wasm-baseline-only"], env={},
                           input=b'{"command":"echo ready","files":{}}',
                           stdout=subprocess.PIPE, timeout=30, check=True)
    result = json.loads(probe.stdout)
    if result["exit_code"] or result["text"] != "ready\n":
        raise SystemExit("Embedded guest failed its startup test")
    backup_legacy_pair(AUTHORITY, ARTIFACTS)
    count = int(os.environ.get("REGIONAL_WORKSPACE_COUNT", "0"))
    targets = json.loads(os.environ.get("REGIONAL_VERIFIERS", "[]"))
    pools, worker = worker_plan(count, targets, DATA, IMAGES, os.environ.get("REGIONAL_SHELL_PREBOOT_MS"))
    setup_env = dict(REGIONAL_DB=str(AUTHORITY), REGIONAL_GUEST_CONFIG=str(DATA / "guest-shell.json"))
    for name in pools:
        setup = subprocess.run([WORKER, "import-workspace", f"agent/{TENANT}/{name}"],
                               env=setup_env, capture_output=True, text=True, timeout=30)
        if setup.returncode and setup.stderr.strip() != "agent already has a tree":
            raise SystemExit(f"Workspace setup failed for {name}: {setup.stderr.strip()}")
    grants = [dict(kind="agent", name=name) for name in pools]
    server = dict(REGIONAL_DB=str(AUTHORITY), REGIONAL_WORKSPACE_DB=str(ARTIFACTS), REGIONAL_BIND=f"0.0.0.0:{port}",
                  REGIONAL_VERIFIERS=json.dumps(targets),
                  REGIONAL_CREDENTIALS=json.dumps([dict(tenant=TENANT, token=token, external_tools=True)]),
                  REGIONAL_OBJECT_GRANTS=json.dumps([dict(tenant=TENANT, objects=grants)]))
    local_heartbeat(worker, server, port)
    return worker, server


def main():
    monitor = VolumeMonitor()
    worker, server = prepare(monitor)
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    children = []
    try:
        children.append(subprocess.Popen([WORKER], env=worker))
        children.append(subprocess.Popen([SERVER], env=server))
        print("Guest startup test passed. One shared worker slot across all pools.")
        while not stopping:
            for child in children:
                if child.poll() is not None:
                    raise SystemExit(f"{child.args[0].name} exited unexpectedly ({child.returncode})")
            monitor.poll(time.monotonic())
            time.sleep(0.25)
    finally:
        for child in reversed(children):
            child.terminate()
        for child in children:
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    main()
