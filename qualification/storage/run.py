"""Run the local storage baseline with Homebrew PostgreSQL 16 and Python SQLite."""
import argparse
import ctypes as c
import json
import math
import os
from pathlib import Path
import platform
import random
import re
import signal
import sqlite3
import subprocess
import tempfile
import time
from contextlib import closing

PG = Path(os.environ.get("PG16", "/opt/homebrew/opt/postgresql@16"))
OBJECTS, WARMUP, SAMPLES = 64, 1024, 4096
SCHEMA = (
    "CREATE TABLE profile (object_id BIGINT NOT NULL PRIMARY KEY, policy_id BIGINT NOT NULL)",
    "CREATE TABLE policy (id BIGINT NOT NULL PRIMARY KEY, step BIGINT NOT NULL)",
    """CREATE TABLE receipt (object_id BIGINT NOT NULL, event_id BIGINT NOT NULL,
       value BIGINT NOT NULL, PRIMARY KEY (object_id, event_id))""",
)
STATEMENTS = {
    "begin": ("BEGIN", 0),
    "commit": ("COMMIT", 0),
    "replay": ("SELECT value FROM receipt WHERE object_id = ? AND event_id = ?", 2),
    "profile": ("SELECT policy_id FROM profile WHERE object_id = ?", 1),
    "policy": ("SELECT step FROM policy WHERE id = ?", 1),
    "latest": ("SELECT value FROM receipt WHERE object_id = ? ORDER BY event_id DESC LIMIT 1", 1),
    "insert": ("INSERT INTO receipt VALUES (?, ?, ?)", 3),
}


class Postgres:
    def __init__(self, socket, port):
        self.lib = c.CDLL(str(PG / "lib/libpq.dylib"))
        self.bind("PQconnectdb", c.c_void_p, c.c_char_p)
        self.bind("PQstatus", c.c_int, c.c_void_p)
        self.bind("PQerrorMessage", c.c_char_p, c.c_void_p)
        self.bind("PQfinish", None, c.c_void_p)
        self.bind("PQexec", c.c_void_p, c.c_void_p, c.c_char_p)
        self.bind("PQprepare", c.c_void_p, c.c_void_p, c.c_char_p, c.c_char_p, c.c_int, c.c_void_p)
        self.bind("PQexecPrepared", c.c_void_p, c.c_void_p, c.c_char_p, c.c_int,
                  c.POINTER(c.c_char_p), c.c_void_p, c.c_void_p, c.c_int)
        self.bind("PQresultStatus", c.c_int, c.c_void_p)
        self.bind("PQntuples", c.c_int, c.c_void_p)
        self.bind("PQgetvalue", c.c_char_p, c.c_void_p, c.c_int, c.c_int)
        self.bind("PQclear", None, c.c_void_p)
        self.conn = self.lib.PQconnectdb(
            f"host={socket} port={port} user=storage_bench dbname=postgres connect_timeout=5".encode()
        )
        if self.lib.PQstatus(self.conn) != 0:
            error = self.lib.PQerrorMessage(self.conn).decode()
            self.close()
            raise RuntimeError(error)

    def bind(self, name, result, *args):
        function = getattr(self.lib, name)
        function.restype, function.argtypes = result, args

    def close(self):
        self.lib.PQfinish(self.conn)

    def result(self, result):
        try:
            status = self.lib.PQresultStatus(result)
            if status not in (1, 2):
                raise RuntimeError(self.lib.PQerrorMessage(self.conn).decode())
            if status == 2 and self.lib.PQntuples(result):
                return self.lib.PQgetvalue(result, 0, 0).decode()
        finally:
            self.lib.PQclear(result)

    def sql(self, query):
        return self.result(self.lib.PQexec(self.conn, query.encode()))

    def prepare(self):
        for name, (query, count) in STATEMENTS.items():
            slots = iter(range(1, count + 1))
            query = re.sub(r"\?", lambda _: f"${next(slots)}", query)
            self.result(self.lib.PQprepare(self.conn, name.encode(), query.encode(), count, None))

    def statement(self, name, *params):
        values = (c.c_char_p * len(params))(*(str(value).encode() for value in params))
        value = self.result(self.lib.PQexecPrepared(
            self.conn, name.encode(), len(params), values, None, None, 0
        ))
        return int(value) if value is not None else None


def fixture(sql):
    sql("BEGIN")
    for ddl in SCHEMA:
        sql(ddl)
    for i in range(4):
        sql(f"INSERT INTO policy VALUES ({i}, {i + 1})")
    for i in range(OBJECTS):
        sql(f"INSERT INTO profile VALUES ({i}, {i % 4})")
        sql(f"INSERT INTO receipt VALUES ({i}, 0, 0)")
    sql("COMMIT")


def command(statement, object_id, event_id):
    statement("begin")
    value = statement("replay", object_id, event_id)
    if value is None:
        policy_id = statement("profile", object_id)
        step = statement("policy", policy_id)
        value = statement("latest", object_id) + step
        statement("insert", object_id, event_id, value)
    statement("commit")
    return value


def measure(statement):
    values = [0] * OBJECTS
    samples = []
    end = WARMUP + SAMPLES
    for event_id in range(1, end + 1):
        object_id = (event_id - 1) % OBJECTS
        values[object_id] += object_id % 4 + 1
        if event_id == WARMUP + 1:
            wall_start = time.perf_counter_ns()
        start = time.perf_counter_ns()
        value = command(statement, object_id, event_id)
        if event_id > WARMUP:
            samples.append(time.perf_counter_ns() - start)
        assert value == values[object_id]
    elapsed = time.perf_counter_ns() - wall_start
    assert command(statement, OBJECTS - 1, end) == values[-1]
    assert statement("latest", OBJECTS - 1) == values[-1]
    samples.sort()
    return {
        "samples": len(samples),
        **{f"p{p}_ms": samples[math.ceil(p / 100 * len(samples)) - 1] / 1e6
           for p in (50, 95, 99)},
        "commands_per_second": round(len(samples) * 1e9 / elapsed, 1),
    }


def pg_run(root):
    data = root / "pg"
    socket = root / "socket"
    socket.mkdir(mode=0o700)
    port = random.SystemRandom().randrange(49152, 65536)
    def run(program, *args, timeout=25):
        subprocess.run([PG / "bin" / program, *args], check=True, timeout=timeout,
                       stdout=subprocess.DEVNULL)

    run("initdb", "-D", data, "-U", "storage_bench", "-A", "trust", "--no-locale")
    opts = (f"-k {socket} -p {port} -c listen_addresses='' -c unix_socket_permissions=0700 "
            "-c shared_buffers=8MB -c max_connections=5 -c min_wal_size=32MB "
            "-c max_wal_size=64MB -c fsync=on -c synchronous_commit=on "
            "-c wal_sync_method=fsync_writethrough -c statement_timeout=5000")
    try:
        run("pg_ctl", "-D", data, "-l", root / "pg.log", "-o", opts, "-w", "-t", "10", "start")
        with closing(Postgres(socket, port)) as pg:
            actual = {key: pg.sql(f"SHOW {key}") for key in
                      ("server_version", "fsync", "synchronous_commit", "wal_sync_method")}
            assert actual["server_version"].startswith("16.")
            assert (actual["fsync"], actual["synchronous_commit"], actual["wal_sync_method"]) == (
                "on", "on", "fsync_writethrough")
            fixture(pg.sql)
            pg.prepare()
            return {**actual, **measure(pg.statement)}
    finally:
        if (data / "postmaster.pid").exists():
            run("pg_ctl", "-D", data, "-m", "fast", "-w", "-t", "10", "stop")


def sqlite_run(path):
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA fullfsync=ON")
        assert db.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert db.execute("PRAGMA fullfsync").fetchone()[0] == 1

        def statement(name, *params):
            row = db.execute(STATEMENTS[name][0], params).fetchone()
            return row[0] if row else None

        fixture(db.execute)
        return {"version": sqlite3.sqlite_version, **measure(statement)}


def timeout(_signum, _frame):
    raise TimeoutError("Storage qualification exceeded its time budget")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime", type=Path, help="optional prebuilt storage_baseline example")
    args = parser.parse_args()
    if args.runtime:
        args.runtime = args.runtime.resolve(strict=True)
    if platform.system() != "Darwin":
        parser.error("this fixture uses macOS-specific full flush settings")
    # libpq and PostgreSQL child tools must inherit no connection or server settings.
    for key in list(os.environ):
        if key.startswith("PG"):
            del os.environ[key]
    signal.signal(signal.SIGALRM, timeout)
    signal.signal(signal.SIGTERM, timeout)
    signal.alarm(145)
    # Short socket path on macOS. All database contents are private and disposable.
    with tempfile.TemporaryDirectory(prefix="ro-storage-", dir="/tmp") as temp:
        root = Path(temp)
        results = {"host": platform.platform(), "postgres": pg_run(root),
                   "sqlite": sqlite_run(root / "sqlite.db")}
        if args.runtime:
            runtime = subprocess.run([args.runtime, root / "authority.db"], check=True,
                                     capture_output=True, text=True, timeout=45)
            results["runtime_sqlite"] = json.loads(runtime.stdout)
        results["final_fixture_bytes"] = sum(
            p.stat().st_size for p in root.rglob("*") if p.is_file()
        )
    print(json.dumps(results, indent=2))
