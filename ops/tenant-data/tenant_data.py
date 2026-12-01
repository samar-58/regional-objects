"""Filter an immutable beta authority backup locally."""
import argparse
from contextlib import closing
import hashlib
from itertools import zip_longest
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "regional-backup"))
from regional_backup import (  # noqa: E402
    BLOBS, FORMAT, MARKER, META, SNAP, references, require, sha, small,
    transfer, unique,
)

SEGMENT = re.compile(r"[A-Za-z0-9_-]{1,64}")
SIDECARS = ("-wal", "-shm", "-journal")
SCHEMA = """
CREATE TABLE heads (
    key TEXT PRIMARY KEY NOT NULL,
    epoch INTEGER NOT NULL,
    rev INTEGER NOT NULL,
    snapshot BLOB,
    due INTEGER
) STRICT;
CREATE INDEX heads_due ON heads(due) WHERE due IS NOT NULL;
"""
HEADS = "SELECT key, epoch, rev, snapshot, due FROM heads ORDER BY key"


def tenant_of(key):
    parts = key.split("/")
    require(len(parts) == 3 and parts[0] in {"agent", "approval"}
            and all(SEGMENT.fullmatch(p) for p in parts[1:]),
            "noncanonical beta authority key")
    return parts[1]


def regular_file(path):
    require(stat.S_ISREG(path.lstat().st_mode), "expected a regular backup file")
    return path


def sqlite_files_clear(path):
    for suffix in SIDECARS:
        require(not os.path.lexists(str(path) + suffix), "SQLite sidecar exists")


def open_backup(path):
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)


def check_db(db):
    db.execute("PRAGMA trusted_schema=OFF")
    require(db.execute("PRAGMA integrity_check").fetchall() == [("ok",)],
            "SQLite integrity check failed")


def check_snapshot(data, key, revision):
    require(len(data) <= SNAP and data.startswith(b"SQLite format 3\x00"),
            "invalid beta snapshot")
    with closing(sqlite3.connect(":memory:")) as db:
        db.deserialize(data)
        db.execute("PRAGMA query_only=ON")
        check_db(db)
        for table in ("rt_meta", "rt_receipts"):
            require(db.execute(
                "SELECT type FROM pragma_table_list WHERE schema='main' AND name=?",
                (table,),
            ).fetchall() == [("table",)], "missing beta snapshot table")
        require(db.execute("SELECT id, format, key, revision FROM rt_meta").fetchall()
                == [(1, 1, key, revision)], "snapshot key or revision mismatch")
        db.execute("SELECT event_id, digest, revision, status, body FROM rt_receipts LIMIT 0")


def selected(rows, tenant):
    return (row for row in rows if tenant_of(row[0]) == tenant and row[2] > 0)


def json_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class Package:
    def __init__(self, path):
        self.path = path
        self.members = {}

    def write(self, archive, name, data):
        require(name not in self.members, "duplicate ZIP member")
        self.members[name] = (len(data), sha(data))
        archive.writestr(name, data)

    def verify(self):
        with ZipFile(self.path) as archive:
            require(sorted(archive.namelist()) == sorted(self.members), "unexpected ZIP members")
            for name, (size, digest) in self.members.items():
                with archive.open(name) as stream:
                    require(archive.getinfo(name).file_size == size
                            and transfer(stream, size) == digest, "ZIP member checksum mismatch")


def export(path, tenant, rows):
    package = Package(path)
    objects = []
    with ZipFile(path, "w") as archive:
        for key, _, revision, snapshot, _ in selected(rows, tenant):
            digest = sha(snapshot)
            member = f"objects/{key}.sqlite"
            package.write(archive, member, snapshot)
            objects.append(dict(key=key, revision=revision, path=member, sha256=digest))
        package.write(archive, "manifest.json",
                      json_bytes(dict(format="beta-tenant-export-v1", tenant=tenant,
                                      objects=objects)))
    package.verify()


def fingerprint(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").digest()


def filter_sqlite(source, artifact, tenant, operation):
    regular_file(source)
    sqlite_files_clear(source)
    original = fingerprint(source)
    with closing(open_backup(source)) as db:
        check_db(db)
        require(db.execute("SELECT type, name, tbl_name FROM sqlite_schema ORDER BY name")
                .fetchall() == [("table", "heads", "heads"), ("index", "heads_due", "heads"),
                                ("index", "sqlite_autoindex_heads_1", "heads")],
                "unsupported authority schema")
        require(db.execute("SELECT type, strict FROM pragma_table_list "
                           "WHERE schema='main' AND name='heads'").fetchall() == [("table", 1)],
                "invalid authority table")
        require([column[1] for column in db.execute("PRAGMA table_xinfo(heads)")]
                == ["key", "epoch", "rev", "snapshot", "due"],
                "unsupported authority columns")
        for key, epoch, rev, snapshot, due in db.execute(HEADS):
            tenant_of(key)
            require(type(epoch) is int and epoch > 0 and type(rev) is int and rev >= 0
                    and (due is None or type(due) is int), "invalid SQLite head")
            if rev:
                require(isinstance(snapshot, bytes), "missing committed snapshot")
                check_snapshot(snapshot, key, rev)
            else:
                require(snapshot is None and due is None, "invalid uncommitted head")

        if operation == "export":
            export(artifact, tenant, db.execute(HEADS))
        else:
            def retained():
                return (row for row in db.execute(HEADS) if tenant_of(row[0]) != tenant)

            with closing(sqlite3.connect(artifact)) as out:
                out.executescript(SCHEMA)
                out.executemany("INSERT INTO heads VALUES (?, ?, ?, ?, ?)", retained())
                out.commit()
            with closing(open_backup(artifact)) as out:
                check_db(out)
                require(all(expected == actual for expected, actual in
                            zip_longest(retained(), out.execute(HEADS))),
                        "restored SQLite rows differ from retained source rows")
    sqlite_files_clear(source)
    require(fingerprint(source) == original, "SQLite source changed during drill")


def regional_rows(root):
    for directory in (root, root / FORMAT, root / BLOBS):
        require(stat.S_ISDIR(directory.lstat().st_mode), "expected a real archive directory")
    manifest_path = regular_file(root / "manifest.json")
    manifest = json.loads(small(manifest_path, 1024 * 1024), object_pairs_hook=unique)
    require(isinstance(manifest, dict) and MARKER in manifest, "invalid regional manifest")
    shards = {}
    expected_blobs = set()
    for name, digest in manifest.items():
        require(name == MARKER or re.fullmatch(FORMAT + r"/[0-9a-f]{3}", name),
                "invalid regional manifest key")
        data = small(regular_file(root / name), META)
        require(sha(data) == digest, "metadata checksum mismatch")
        if name == MARKER:
            require(data == FORMAT.encode(), "invalid regional format")
        else:
            expected_blobs.update(references(name, data))
            shards[name] = json.loads(data, object_pairs_hook=unique)

    require({p.name for p in root.iterdir()} ==
            {"manifest.json", MARKER, FORMAT, BLOBS.rstrip("/")}, "unexpected archive entries")
    require({p.name for p in (root / FORMAT).iterdir()} ==
            {Path(name).name for name in shards}, "unexpected archive shards")
    require({p.name for p in (root / BLOBS).iterdir()} == expected_blobs,
            "unexpected archive snapshots")
    for rows in shards.values():
        for key, row in rows.items():
            tenant_of(key)
            if row["revision"]:
                regional_snapshot(root, key, row)
    return shards


def regional_snapshot(root, key, row):
    data = small(regular_file(root / (BLOBS + row["digest"])), SNAP)
    require(sha(data) == row["digest"], "regional snapshot checksum mismatch")
    check_snapshot(data, key, row["revision"])
    return data


def filter_regional(source, artifact, tenant, operation):
    shards = regional_rows(source)
    if operation == "export":
        rows = ((key, row["epoch"], row["revision"], regional_snapshot(source, key, row), None)
                for shard in shards.values() for key, row in shard.items()
                if tenant_of(key) == tenant and row["revision"])
        export(artifact, tenant, rows)
        require(regional_rows(source) == shards, "regional source changed during drill")
        return

    package = Package(artifact)
    with ZipFile(artifact, "w") as archive:
        for member in (FORMAT + "/", BLOBS):
            package.write(archive, member, b"")
        package.write(archive, MARKER, FORMAT.encode())
        metadata = {MARKER: package.members[MARKER][1]}
        for name, shard in sorted(shards.items()):
            retained = {key: row for key, row in shard.items() if tenant_of(key) != tenant}
            if not retained:
                continue
            data = json_bytes(retained)
            refs = references(name, data)
            package.write(archive, name, data)
            metadata[name] = package.members[name][1]
            for key, row in retained.items():
                member = BLOBS + row["digest"]
                if row["digest"] in refs and member not in package.members:
                    package.write(archive, member, regional_snapshot(source, key, row))
        package.write(archive, "manifest.json", json_bytes(metadata))
    package.verify()
    require(regional_rows(source) == shards, "regional source changed during drill")


def run(source, destination, backend, operation, tenant, consent, cutover):
    require(SEGMENT.fullmatch(tenant), "invalid beta tenant segment")
    require((operation, tenant) == tuple(consent), "consent must match operation and tenant")
    if operation == "offboard":
        require(cutover == tenant, "offboard requires tenant-scoped cutover attestation")
    if backend == "regional":
        require(not destination.resolve().is_relative_to(source.resolve()),
                "destination must be outside the regional source")
    if os.path.lexists(destination):
        raise FileExistsError("destination already exists")
    if backend == "sqlite" and operation == "offboard":
        sqlite_files_clear(destination)
    with TemporaryDirectory(dir=destination.parent) as staging:
        artifact = Path(staging) / "artifact"
        if backend == "sqlite":
            filter_sqlite(source, artifact, tenant, operation)
        else:
            filter_regional(source, artifact, tenant, operation)
        artifact.chmod(0o600)
        with artifact.open("rb") as stream:
            os.fsync(stream.fileno())
        if backend == "sqlite" and operation == "offboard":
            sqlite_files_clear(destination)
        os.link(artifact, destination)
        directory = os.open(destination.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("export", "offboard"))
    parser.add_argument("backend", choices=("sqlite", "regional"))
    parser.add_argument("tenant")
    parser.add_argument("source", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--consent", required=True, nargs=2, metavar=("OPERATION", "TENANT"))
    parser.add_argument("--cutover-ready", metavar="TENANT",
                        help="attest credentials removed, old workers quiesced/fenced, "
                             "and outstanding provider effects reconciled")
    args = parser.parse_args()
    try:
        run(args.source, args.destination, args.backend, args.operation,
            args.tenant, args.consent, args.cutover_ready)
    except (ValueError, OSError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
