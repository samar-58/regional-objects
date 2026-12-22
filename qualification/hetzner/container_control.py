"""Single-user Docker control for the fixed, offline benchmark project only."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from contextlib import closing, contextmanager
import json
import os
import platform
import secrets
import shutil
import sqlite3
import subprocess
import time

from repair import BUILD, TEST, canonical, check, sha


def docker(*args, timeout=30):
    return subprocess.run(["docker", *args], capture_output=True, timeout=timeout,
                          check=True, text=True).stdout.strip()


class Container:
    """One sandbox per repair, reusable across the two related commands."""

    def __init__(self, work, image, meter):
        self.folder = work / "scratch"
        self.image, self.meter = image, meter
        self.name = None

    def start(self):
        if self.name:
            return
        name = "ro-repair-" + secrets.token_hex(12)
        uid = os.getuid() or 1000
        gid = os.getgid() or 1000
        if not os.getuid():
            os.chown(self.folder, uid, gid)
        parent = ["--cgroup-parent", self.meter.slice] if self.meter.slice else []
        docker("run", "-d", "--name", name, "--pull=never", "--network=none",
               "--user", f"{uid}:{gid}", "--read-only", "--cap-drop=ALL",
               "--security-opt=no-new-privileges", "--pids-limit=64",
               "--tmpfs", "/tmp:rw,nosuid,nodev,size=64m", "--env", "HOME=/tmp",
               "--mount", f"type=bind,src={self.folder},dst=/work", "--workdir", "/work",
               *parent, "--entrypoint", "/bin/sh", self.image, "-c", "exec sleep 3600")
        self.name = name
        pid = int(docker("inspect", "--format", "{{.State.Pid}}", name))
        self.meter.member(pid, "container")

    def run(self, command):
        proc = subprocess.run(["docker", "exec", self.name, "/bin/sh", "-c", command],
                              timeout=20, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        return proc.returncode, proc.stdout.decode("utf-8", errors="replace")[:4096]

    def stop(self):
        if self.name:
            docker("rm", "-f", self.name)
            self.name = None


@contextmanager
def control(work, args, meter, metadata):
    image = docker("image", "inspect", "--format", "{{.Id}}", args.image)
    check(image.startswith("sha256:"), "missing local Docker image")
    target = docker("image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", image)
    check(target == {"x86_64": "linux/amd64", "aarch64": "linux/arm64",
                     "arm64": "linux/arm64"}.get(platform.machine()), "non-native Docker image")
    metadata.update(image=image, platform=target, policy=args.policy,
                    docker=docker("version", "--format", "{{.Server.Version}}"))
    yield Store(work, Container(work, image, meter), args.policy)


class Store:
    """Store immutable job inputs, outputs and the source separately from the scratch mount."""

    def __init__(self, work, container, policy):
        self.db = work / "control.sqlite"
        self.container, self.image, self.policy = container, container.image, policy
        with closing(sqlite3.connect(self.db)) as db, db:
            db.executescript("""
                CREATE TABLE source (generation INTEGER, digest TEXT, files BLOB);
                CREATE TABLE jobs (id TEXT PRIMARY KEY, request BLOB, inputs BLOB,
                                   state TEXT, result BLOB, artifacts BLOB);
            """)
            db.execute("INSERT INTO source VALUES (0, ?, ?)", (sha(b"{}"), b"{}"))

    @contextmanager
    def session(self, row):
        self.row = row
        self.row["launchesObserved"] = 0
        self.container.folder.mkdir()
        self.pending = {}
        try:
            with ThreadPoolExecutor(max_workers=1) as self.pool:
                yield
        finally:
            self.container.stop()
            shutil.rmtree(self.container.folder)

    def snapshot(self):
        with closing(sqlite3.connect(self.db)) as db:
            generation, digest = db.execute("SELECT generation,digest FROM source").fetchone()
            return dict(digest=digest, generation=generation)

    @staticmethod
    def files(db, root):
        row = db.execute("SELECT files FROM source WHERE digest=? AND generation=?",
                         (root["digest"], root["generation"])).fetchone()
        check(row is not None, "stale workspace")
        return json.loads(row[0])

    def read(self, root, name):
        with closing(sqlite3.connect(self.db)) as db:
            return self.files(db, root)[name]

    def write(self, root, name, value, key):
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            data = canonical({**self.files(db, root), name: value})
            db.execute("UPDATE source SET generation=generation+1, digest=?, files=?", (sha(data), data))
        return self.snapshot()

    def submit(self, ticket):
        check(ticket["command"] in (TEST, BUILD) and ticket["image"] == self.image, "invalid workload")
        key, request = ticket["id"], canonical(ticket)
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            old = db.execute("SELECT request FROM jobs WHERE id=?", (key,)).fetchone()
            if old:
                check(old[0] == request, "job ID conflict")
                return self.inspect(db, key)
            inserted = db.execute("""
                INSERT INTO jobs SELECT ?, ?, files, 'running', NULL, NULL FROM source WHERE digest=?
            """, (key, request, ticket["head"]))
            check(inserted.rowcount == 1, "source changed before admission")
        self.pending[key] = self.pool.submit(self.execute, key)

    def execute(self, key):
        started = time.monotonic()
        with closing(sqlite3.connect(self.db)) as db:
            request, files = db.execute("SELECT request,inputs FROM jobs WHERE id=?", (key,)).fetchone()
        command = json.loads(request)["command"]
        folder = self.container.folder
        for name, value in json.loads(files).items():
            (folder / name).write_text(value)
            (folder / name).chmod(0o644)
        if not self.container.name:
            self.container.start()
            self.row["launchesObserved"] += 1
        ready = time.monotonic()
        code, text = self.container.run(command)
        ran = time.monotonic()
        if self.policy == "stop" or command == BUILD:
            self.container.stop()
        artifacts = {}
        if code == 0 and command == BUILD:
            for name in ("result.txt", "dist/app.js"):
                path = folder / name
                check(path.resolve() == path and path.is_file() and path.stat().st_size <= 8 << 20,
                      "invalid artifact")
                artifacts[name] = path.read_bytes().decode()
        result = dict(exit_code=code, text=text, ok=code == 0)
        with closing(sqlite3.connect(self.db)) as db, db:
            changed = db.execute("""UPDATE jobs SET state=?, result=?, artifacts=?
                WHERE id=? AND state='running' AND request=?""",
                ("failed" if code else "succeeded", canonical(result), canonical(artifacts), key, request))
            check(changed.rowcount == 1, "publication rejected")
        self.row.setdefault("container", []).append(dict(
            stageAndBootMs=round((ready - started) * 1000, 3), commandMs=round((ran - ready) * 1000, 3),
            cleanupAndPublishMs=round((time.monotonic() - ran) * 1000, 3)))

    def inspect(self, db, key):
        request, state, result, artifacts = db.execute(
            "SELECT request,state,result,artifacts FROM jobs WHERE id=?", (key,)).fetchone()
        ticket = json.loads(request)
        current = db.execute("SELECT digest FROM source").fetchone()[0]
        return dict(id=key, head=ticket["head"], image_digest=self.image, attempt=1,
                    source_current=ticket["head"] == current, status=state,
                    result=json.loads(result) if result else None,
                    output=dict(digest=sha(artifacts)) if artifacts else None)

    def wait(self, key, deadline):
        try:
            self.pending[key].result(timeout=max(0, deadline - time.monotonic()))
        except FutureTimeout:
            with closing(sqlite3.connect(self.db)) as db, db:
                db.execute("UPDATE jobs SET state='cancelled' WHERE id=? AND state='running'", (key,))
            raise
        with closing(sqlite3.connect(self.db)) as db:
            return self.inspect(db, key)

    def artifact(self, key, root, name):
        with closing(sqlite3.connect(self.db)) as db:
            data = db.execute("SELECT artifacts FROM jobs WHERE id=? AND state='succeeded'", (key,)).fetchone()
            check(data and sha(data[0]) == root, "artifact root mismatch")
            return json.loads(data[0])[name].encode()
