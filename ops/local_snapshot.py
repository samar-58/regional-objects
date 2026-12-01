#!/usr/bin/env python3
"""Back up or restore a local publication authority into a new SQLite file."""

import argparse
from contextlib import closing
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory


def snapshot(source: Path, destination: Path) -> None:
    """Include committed WAL pages and atomically publish a checked private copy."""
    if destination.exists() or any(
        Path(str(destination) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")
    ):
        raise FileExistsError(f"Destination already has database files: {destination}")
    with TemporaryDirectory(dir=destination.parent) as staging:
        copy = Path(staging) / "snapshot.db"
        with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as src:
            with closing(sqlite3.connect(copy)) as db:
                src.backup(db)
                db.execute("PRAGMA journal_mode=DELETE")
                if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise ValueError("Snapshot failed SQLite integrity check")
                db.execute("SELECT key, epoch, rev, snapshot, due FROM heads LIMIT 0")
                if db.execute(
                    "SELECT 1 FROM heads WHERE rev > 0 AND snapshot IS NULL LIMIT 1"
                ).fetchone():
                    raise ValueError("Committed revision is missing its snapshot")
        copy.chmod(0o600)
        with copy.open("rb") as file:
            os.fsync(file.fileno())
        os.link(copy, destination)
        directory = os.open(destination.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    try:
        snapshot(args.source, args.destination)
    except (sqlite3.Error, OSError, ValueError) as err:
        parser.exit(1, f"{err}\n")
