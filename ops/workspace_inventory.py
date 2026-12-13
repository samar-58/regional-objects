#!/usr/bin/env python3
"""Count retained and unreferenced SQLite workspace data without deleting anything."""
import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3

from workspace_snapshot import check, mark, scan_heads


def read_only(path):
    db = sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True)
    db.execute("PRAGMA trusted_schema=OFF")
    return closing(db)


def inventory(authority, artifacts):
    """A point-in-time observation. Even an idle head may have unpublished writes."""
    with read_only(artifacts) as db:
        with read_only(authority) as owner:
            # Pin the artifact view before releasing the authority view. WAL writers
            # can commit through a reader, so reject a change during acquisition.
            version = owner.execute("PRAGMA data_version").fetchone()
            owner.execute("BEGIN")
            agents, active = scan_heads(owner)
            db.execute("BEGIN")
            db.execute("SELECT 1 FROM workspace_artifacts LIMIT 1").fetchone()
            cutoff = db.execute("SELECT unixepoch()").fetchone()[0]
            owner.rollback()
            check(version == owner.execute("PRAGMA data_version").fetchone(),
                  "authority changed during capture, retry the inventory")

        check(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged artifact database")
        check(not db.execute("PRAGMA foreign_key_check").fetchone(), "invalid upload metadata")
        mark(db, agents)
        counts = {"retained": {"artifacts": 0, "bytes": 0, "links": 0},
                  "unreferenced": {"artifacts": 0, "bytes": 0, "links": 0}}
        for group, n, size in db.execute("""
                SELECT CASE WHEN l.digest IS NULL THEN 'unreferenced' ELSE 'retained' END,
                       count(*), sum(length(a.body))
                FROM workspace_artifacts a LEFT JOIN live l USING(scope,digest) GROUP BY 1"""):
            counts[group].update(artifacts=n, bytes=size)
        for group, n in db.execute("""
                SELECT CASE WHEN l.digest IS NULL THEN 'unreferenced' ELSE 'retained' END, count(*)
                FROM workspace_links a LEFT JOIN links l USING(scope,digest) GROUP BY 1"""):
            counts[group]["links"] = n

        # Upload parts are separate from immutable artifacts. Include sessions
        # that have no parts yet and count each session exactly once.
        uploads = {name: {"sessions": 0, "parts": 0, "bytes": 0} for name in ("pending", "expired")}
        for group, sessions, parts, size in db.execute("""
                SELECT CASE WHEN expires<=? THEN 'expired' ELSE 'pending' END,
                       count(*), sum(parts), sum(bytes)
                FROM (SELECT u.expires, count(p.offset) AS parts, coalesce(sum(length(p.data)),0) AS bytes
                      FROM workspace_uploads u LEFT JOIN workspace_parts p USING(scope,id)
                      GROUP BY u.scope,u.id) GROUP BY 1""", (cutoff,)):
            uploads[group].update(sessions=sessions, parts=parts, bytes=size)

        return {"liveDeletionAllowed": False, "treeAgents": len(agents), "activeAgents": len(active),
                "rootPins": sum(len(pins) for _, pins in agents.values()), **counts, "uploads": uploads}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("authority", type=Path)
    parser.add_argument("artifacts", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(inventory(args.authority, args.artifacts), indent=2))
    except (OSError, ValueError, sqlite3.Error) as err:
        parser.exit(1, f"{err}\n")
