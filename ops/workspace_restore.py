#!/usr/bin/env python3
"""Restore a trusted, quiescent SQLite workspace backup into a new directory."""

import argparse
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile

from workspace_snapshot import check, mark, publish_directory, roots

DATABASES = ("authority.sqlite", "artifacts.sqlite")


def restore_pair(backup, destination, manifest_sha256=None):
    """Verify the transferred bytes and their references before publication."""
    check(not os.path.lexists(destination), "destination already exists")
    manifest = backup / "manifest.json"
    check(manifest.is_file() and not manifest.is_symlink(), "missing backup manifest")
    raw = manifest.read_bytes()
    digest = hashlib.sha256(raw).hexdigest()
    if manifest_sha256 is not None:
        check(digest == manifest_sha256, "wrong backup manifest")
    report = json.loads(raw)
    hashes = report.get("sha256") if isinstance(report, dict) else None
    check(isinstance(hashes, dict) and set(hashes) == set(DATABASES), "invalid backup manifest")

    with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
        work = Path(staging)
        for name in DATABASES:
            source = backup / name
            check(source.is_file() and not source.is_symlink(), f"missing backup file {name}")
            check(not any(os.path.lexists(backup / (name + ext)) for ext in ("-wal", "-shm", "-journal")),
                  f"unexpected SQLite sidecar for {name}")
            # Verify the private copy that will actually be opened. Never open
            # the backup itself with SQLite, which could create sidecar files.
            with source.open("rb") as src, (work / name).open("x+b") as dst:
                os.fchmod(dst.fileno(), 0o600)
                shutil.copyfileobj(src, dst)
                dst.flush()
                os.fsync(dst.fileno())
                dst.seek(0)
                check(hashlib.file_digest(dst, "sha256").hexdigest() == hashes[name],
                      f"checksum mismatch for {name}")

        def open_copy(name):
            return closing(sqlite3.connect((work / name).resolve().as_uri() + "?mode=ro", uri=True))

        with open_copy("authority.sqlite") as owner, open_copy("artifacts.sqlite") as db:
            for conn, name in [(owner, "authority.sqlite"), (db, "artifacts.sqlite")]:
                conn.execute("PRAGMA trusted_schema=OFF")
                check(conn.execute("PRAGMA integrity_check").fetchall() == [("ok",)], f"invalid {name}")
                check(not conn.execute("PRAGMA foreign_key_check").fetchone(), f"broken reference in {name}")
            agents = roots(owner)
            check(len(agents) == report.get("agents"), "wrong number of tree agents")
            mark(db, agents)
        publish_directory(work, destination)
    return {"manifestSha256": digest, "agents": len(agents), "sha256": hashes}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backup", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--manifest-sha256", help="expected manifest digest obtained before transfer")
    args = parser.parse_args()
    try:
        print(json.dumps(restore_pair(args.backup, args.destination, args.manifest_sha256), indent=2))
    except (OSError, ValueError, sqlite3.Error) as err:
        parser.exit(1, f"{err}\n")
