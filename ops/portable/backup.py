#!/usr/bin/env python3
"""Incremental archives of fenced local workspace pairs on a private POSIX mount."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
from tempfile import NamedTemporaryFile, TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from workspace_restore import DATABASES, restore_pair
from workspace_snapshot import check, export_pair, sync_directory

FORMAT = "regional-workspace-backup-v1"
BLOCK = 1 << 20
MAX_INDEX = 8 << 20


def sha(data):
    return hashlib.sha256(data).hexdigest()


def digest(value):
    check(isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value), "invalid SHA-256 pin")
    return value


def repository(path):
    mode = path.lstat().st_mode
    check(stat.S_ISDIR(mode) and not mode & 0o077, "use a private repository directory (0700)")
    return path.resolve(strict=True)


def read(path, expected, limit):
    # Never interpret repository contents as paths. Check identity before decoding.
    check(stat.S_ISREG(path.lstat().st_mode), "expected a regular repository file")
    with path.open("rb") as src:
        raw = src.read(limit + 1)
    check(len(raw) <= limit and sha(raw) == expected, f"damaged repository object {expected}")
    return raw


def put(path, data):
    """Atomic create-only publication, including when another writer wins the race."""
    if not os.path.lexists(path):
        with NamedTemporaryFile(dir=path.parent, prefix=".part-") as tmp:
            tmp.write(data)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o400)
            os.fsync(tmp.fileno())
            try:
                os.link(tmp.name, path)
            except FileExistsError:
                pass
            else:
                sync_directory(path.parent)
                return True
    # Shared blocks must not be overwritten, even to 'repair' existing damage.
    check(read(path, sha(data), len(data)) == data, "repository object mismatch")
    return False


def recover(repo, raw, destination):
    """Reconstruct a private pair and let the standard restore verify and publish it."""
    index = json.loads(raw)
    check(isinstance(index, dict) and index.get("format") == FORMAT
          and isinstance(index.get("manifest"), str) and isinstance(index.get("blocks"), dict)
          and set(index["blocks"]) == set(DATABASES), "invalid backup index")
    manifest = index["manifest"].encode()
    with TemporaryDirectory(prefix="ro-pair-") as scratch:
        pair = Path(scratch)
        (pair / "manifest.json").write_bytes(manifest)
        for name in DATABASES:
            parts = index["blocks"][name]
            check(isinstance(parts, list) and parts, "invalid block list")
            with (pair / name).open("xb") as dst:
                for i, part in enumerate(parts):
                    data = read(repo / digest(part), part, BLOCK)
                    check(data and (len(data) == BLOCK or i == len(parts) - 1), "invalid block size")
                    dst.write(data)
        return restore_pair(pair, destination, sha(manifest))


def restore(repo, pin, destination):
    repo = repository(repo)
    check(not destination.resolve().is_relative_to(repo), "restore outside the backup repository")
    check(not os.path.lexists(destination), "destination already exists")
    raw = read(repo / (digest(pin) + ".json"), pin, MAX_INDEX)
    return {"pin": pin, **recover(repo, raw, destination)}


def verify(repo, pin):
    with TemporaryDirectory(prefix="ro-verify-") as scratch:
        return restore(repo, pin, Path(scratch) / "restored")


def capture(authority, artifacts, repo, *, fenced, allow_same_device=False):
    check(fenced, "stop all writers, workers and imports before passing --fenced")
    repo = repository(repo)
    for source in (authority, artifacts):
        check(stat.S_ISREG(source.lstat().st_mode), "expected a regular source database")
        check(not source.resolve().is_relative_to(repo), "repository contains the live databases")
        check(allow_same_device or source.stat().st_dev != repo.stat().st_dev,
              "repository shares a source device, mount separate storage or use --allow-same-device for a drill")
    check(not authority.samefile(artifacts), "two distinct source databases are required")
    # Keep all artifact rows and their page positions under the paired writer locks.
    # Release the copies before reading blocks back to bound temporary disk use.
    with TemporaryDirectory(prefix="ro-capture-") as scratch:
        pair = Path(scratch) / "snapshot"
        info = export_pair(authority, artifacts, pair, compact_copy=False)
        blocks = {name: [] for name in DATABASES}
        total = added = 0
        for name in DATABASES:
            with (pair / name).open("rb") as src:
                while data := src.read(BLOCK):
                    key = sha(data)
                    blocks[name].append(key)
                    total += len(data)
                    if put(repo / key, data):
                        added += len(data)
        index = {"format": FORMAT, "manifest": (pair / "manifest.json").read_text(), "blocks": blocks}
        raw = json.dumps(index, sort_keys=True, separators=(",", ":")).encode()
        check(len(raw) <= MAX_INDEX, "backup index exceeds 8 MiB")

    # Never publish an index until a restore from repository bytes has succeeded.
    # The pin is derived from the source-side index, never the transferred file.
    pin = sha(raw)
    with TemporaryDirectory(prefix="ro-rehearsal-") as scratch:
        restored = recover(repo, raw, Path(scratch) / "restored")
        check(restored["sha256"] == info["sha256"], "restored database checksums differ")
    target = repo / (pin + ".json")
    created = put(target, raw)
    read(target, pin, MAX_INDEX)
    return {"pin": pin, "created": created, "pairBytes": total, "newBlockBytes": added,
            "reusedBlockBytes": total - added, "restoreVerified": True, **restored}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    create = commands.add_parser("capture", help="capture a stopped SQLite workspace installation")
    for arg in ("authority", "artifacts", "repo"):
        create.add_argument(arg, type=Path)
    create.add_argument("--fenced", required=True, action="store_true",
                        help="confirm all writers, imports and dispatchers are stopped")
    create.add_argument("--allow-same-device", action="store_true", help="for local drills only")
    for name in ("verify", "restore"):
        sub = commands.add_parser(name)
        sub.add_argument("repo", type=Path)
        sub.add_argument("--pin", required=True, help="independently recorded SHA-256 of the index")
        if name == "restore":
            sub.add_argument("destination", type=Path, help="new directory under a private parent")
    args = vars(parser.parse_args())
    action = args.pop("action")
    try:
        report = {"capture": capture, "verify": verify, "restore": restore}[action](**args)
        print(json.dumps(report, sort_keys=True))
    except (OSError, ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{error}\n")


if __name__ == "__main__":
    main()
