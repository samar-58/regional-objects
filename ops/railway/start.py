"""One trusted test tenant. Keep both databases on one persistent volume."""
from contextlib import closing
import json
import os
from pathlib import Path
import re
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


def prepare():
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
    config = DATA / "guest.json"
    config.write_text(json.dumps(dict(embedded_v8=str(GUEST), workspace_db=str(ARTIFACTS),
                                      tenants=[TENANT], wasm_baseline_only=True)))
    worker = dict(REGIONAL_DB=str(AUTHORITY), REGIONAL_MODEL="external",
                  REGIONAL_WORKERS="1", REGIONAL_GUEST_CONFIG=str(config))
    count = int(os.environ.get("REGIONAL_WORKSPACE_COUNT", "0"))
    if not 0 <= count <= 32:
        raise SystemExit("REGIONAL_WORKSPACE_COUNT must be between 0 and 32")
    names = [AGENT] + [f"workspace_{i}" for i in range(1, count + 1)]
    for name in names:
        setup = subprocess.run([WORKER, "import-workspace", f"agent/{TENANT}/{name}"],
                               env=worker, capture_output=True, text=True, timeout=30)
        if setup.returncode and setup.stderr.strip() != "agent already has a tree":
            raise SystemExit(f"Workspace setup failed for {name}: {setup.stderr.strip()}")
    grants = [dict(kind="agent", name=name) for name in names]
    server = dict(REGIONAL_DB=str(AUTHORITY), REGIONAL_WORKSPACE_DB=str(ARTIFACTS), REGIONAL_BIND=f"0.0.0.0:{port}",
                  REGIONAL_CREDENTIALS=json.dumps([dict(tenant=TENANT, token=token, external_tools=True)]),
                  REGIONAL_OBJECT_GRANTS=json.dumps([dict(tenant=TENANT, objects=grants)]))
    return worker, server


def main():
    worker, server = prepare()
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
        print("Guest startup test passed. Serving personal workspace.")
        while not stopping:
            for child in children:
                if child.poll() is not None:
                    raise SystemExit(f"{child.args[0].name} exited unexpectedly ({child.returncode})")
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
