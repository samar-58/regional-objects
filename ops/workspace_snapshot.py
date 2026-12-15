#!/usr/bin/env python3
"""Copy a quiescent SQLite owner and compact its paired artifact database offline."""
import argparse
from contextlib import closing, ExitStack
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile

from local_snapshot import snapshot


def check(condition, message):
    if not condition:
        raise ValueError(message)


def scan_heads(owner):
    """Read retained roots and record active agents without assuming a writer fence."""
    result = {}
    active = set()
    for key, rev, image in owner.execute(
            "SELECT key,rev,snapshot FROM heads WHERE key GLOB 'agent/*' AND rev>0"):
        with closing(sqlite3.connect(":memory:")) as obj:
            obj.deserialize(image)
            obj.execute("PRAGMA trusted_schema=OFF")
            meta = obj.execute("SELECT format,key,revision FROM rt_meta WHERE id=1").fetchone()
            check(meta == (1, key, rev), f"wrong snapshot metadata for {key}")
            row = obj.execute("SELECT version,body FROM regional_agent WHERE id=1").fetchone()
            check(row and 1 <= row[0] <= 11, f"unsupported object version for {key}")
            version, raw = row
            state = json.loads(raw)
            if any(r["status"] == "active" for r in state["runs"]):
                active.add(key)
            if version < 9:
                check(not state.get("workspace"), "invalid inline workspace")
                continue
            pins = {state["workspace"]["digest"]}
            if version >= 10:
                history = state["versions"]
                pins.update(history["recent"])
                for record in [history, *history["checkpoints"].values()]:
                    if record is not history:
                        pins.add(record["digest"])
                    if record.get("origin"):
                        pins.add(record["origin"]["digest"])
            result[key] = (version, pins)
    check(result, "no tree-backed agents")
    return result, active


def roots(owner):
    """Snapshots and restores require all agents to be idle."""
    result, active = scan_heads(owner)
    if active:
        raise ValueError(f"active run for {min(active)}")
    return result


def mark(db, agents):
    # Resolve the exact physical location in the same order as Store::get.
    # A fork can be the only remaining reference into another object's history.
    # executescript would commit the inventory's pinned SQLite read transaction.
    for table in ("live", "links"):
        db.execute(f"""CREATE TEMP TABLE {table}(
            scope TEXT, digest TEXT, PRIMARY KEY(scope,digest)) WITHOUT ROWID""")
    for (scope,) in db.execute("""SELECT scope FROM workspace_artifacts
                                  UNION SELECT scope FROM workspace_links
                                  UNION SELECT scope FROM workspace_uploads"""):
        check(scope.startswith("layer/") or scope in agents, f"unmatched artifact scope {scope}")
        if scope.startswith("layer/") or agents[scope][0] == 9:
            for target, source in [("live", "workspace_artifacts"), ("links", "workspace_links")]:
                db.execute(f"INSERT OR IGNORE INTO {target} SELECT scope,digest FROM {source} WHERE scope=?", (scope,))
            db.execute("""INSERT OR IGNORE INTO live SELECT owner,digest
                          FROM workspace_links WHERE scope=?""", (scope,))
    for scope, (_, pins) in agents.items():
        _, tenant, _ = scope.split("/")
        layer = "layer/" + tenant
        todo = [("dir", pin) for pin in pins]
        seen = set()
        while todo:
            kind, key = todo.pop()
            if (kind, key) in seen:
                continue
            seen.add((kind, key))
            digest = key.removeprefix("chunks:")
            row = db.execute("""SELECT scope,body,0 FROM workspace_artifacts WHERE scope=?1 AND digest=?2
                UNION ALL SELECT owner,body,1 FROM workspace_links l JOIN workspace_artifacts a
                ON a.scope=l.owner AND a.digest=l.digest WHERE l.scope=?1 AND l.digest=?2
                UNION ALL SELECT scope,body,0 FROM workspace_artifacts WHERE scope=?3 AND digest=?2
                LIMIT 1""", (scope, digest, layer)).fetchone()
            check(row, f"missing {kind} in {scope}")
            owner, body, linked = row
            check(owner == layer or owner.startswith(f"agent/{tenant}/"), "cross-tenant link")
            h = hashlib.sha256(f"regional-{kind}-v1\0".encode())
            h.update(body)
            check(h.hexdigest() == digest, f"corrupt {kind} in {scope}")
            db.execute("INSERT OR IGNORE INTO live VALUES (?,?)", (owner, digest))
            if linked:
                db.execute("INSERT OR IGNORE INTO links VALUES (?,?)", (scope, digest))
            if kind == "dir":
                check(key == digest, "invalid directory reference")
                for entry in json.loads(body).values():
                    check(entry["kind"] in ("file", "dir", "symlink"), "unknown entry kind")
                    if entry["kind"] != "symlink":
                        todo.append((entry["kind"], entry["id"]))
            elif key != digest:
                todo.extend(("file", part) for part in json.loads(body))


def check_artifact_copy(db, agents):
    db.execute("PRAGMA foreign_keys=ON")
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA journal_mode=DELETE")
    check(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "damaged artifact database")
    check(not db.execute("PRAGMA foreign_key_check").fetchone(), "invalid upload metadata")
    mark(db, agents)


def compact(db, agents):
    check_artifact_copy(db, agents)
    db.execute("DELETE FROM workspace_uploads WHERE expires<=unixepoch()")
    db.execute("DELETE FROM workspace_links WHERE (scope,digest) NOT IN (SELECT * FROM links)")
    removed = db.execute("DELETE FROM workspace_artifacts WHERE (scope,digest) NOT IN (SELECT * FROM live)").rowcount
    db.execute("DELETE FROM workspace_usage")
    db.execute("""INSERT INTO workspace_usage SELECT scope,sum(length(body)),count(*)
                  FROM workspace_artifacts GROUP BY scope""")
    db.commit()
    db.execute("VACUUM")
    check(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)], "bad compacted database")
    db.executescript("DROP TABLE live; DROP TABLE links;")
    mark(db, agents)
    return removed


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_directory(work, destination):
    """Make the two closed, synced databases visible together."""
    sync_directory(work)
    check(not os.path.lexists(destination), "destination already exists")
    work.rename(destination)
    sync_directory(destination.parent)


def export_pair(authority, artifacts, destination, *, compact_copy=True):
    # Only the copies undergo compaction. Hold both writer locks during capture.
    # Publish a new private directory after all reachability checks succeed.
    check(not destination.exists(), "destination already exists")
    with tempfile.TemporaryDirectory(dir=destination.parent) as staging:
        work = Path(staging)
        head = work / "authority.sqlite"
        data = work / "artifacts.sqlite"
        with ExitStack() as locks:
            for src in [authority, artifacts]:
                db = locks.enter_context(closing(sqlite3.connect(src.resolve().as_uri()+"?mode=rw", uri=True)))
                db.execute("BEGIN IMMEDIATE")
            snapshot(authority, head)
            with closing(sqlite3.connect(artifacts.resolve().as_uri()+"?mode=ro", uri=True)) as src, \
                    closing(sqlite3.connect(data)) as dst:
                src.backup(dst)
        with closing(sqlite3.connect(head)) as db:
            agents = roots(db)
        # Measure closed copies so committed WAL pages count and live writes
        # cannot distort the before/after comparison.
        captured = data.stat().st_size
        with closing(sqlite3.connect(data)) as db:
            if compact_copy:
                removed = compact(db, agents)
            else:
                # Keep page positions for incremental transfer. A VACUUM can
                # rewrite every subsequent block after one changed file.
                check_artifact_copy(db, agents)
                removed = 0
        data.chmod(0o600)
        manifest = {"agents": len(agents), "removedArtifacts": removed, "sha256": {},
                    "authorityBytes": head.stat().st_size, "capturedArtifactBytes": captured,
                    "compactedArtifactBytes": data.stat().st_size}
        for path in [head, data]:
            with path.open("rb") as file:
                os.fsync(file.fileno())
                manifest["sha256"][path.name] = hashlib.file_digest(file, "sha256").hexdigest()
        with (work / "manifest.json").open("x") as file:
            json.dump(manifest, file, indent=2)
            file.flush()
            os.fsync(file.fileno())
        publish_directory(work, destination)
        return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("authority", "artifacts", "destination"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    print(json.dumps(export_pair(args.authority, args.artifacts, args.destination), indent=2))
