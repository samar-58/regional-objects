"""Offline recovery for a versioned S3 regional-store v2 authority."""
import argparse
import hashlib
import json
import re
from contextlib import closing
from pathlib import Path

FORMAT = "heads-v2-sha256-high12-json128"
MARKER = "authority-format"
BLOBS = "snapshots-v1/"
META = 512 * 1024
SNAP = 16 * 1024 * 1024
CHUNK = 64 * 1024
HEX = re.compile("[0-9a-f]{64}")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON key")
    return result


def references(key, data):
    rows = json.loads(data.decode(), object_pairs_hook=unique)
    require(isinstance(rows, dict) and len(rows) <= 128, "invalid shard")
    refs = set()
    for name, row in rows.items():
        raw = name.encode()
        require(0 < len(raw) <= 256 and key == FORMAT + "/" + sha(raw)[:3],
                "invalid shard assignment")
        fields = {"revision", "epoch", "writer", "digest", "operation"}
        require(isinstance(row, dict) and fields <= row.keys() <= fields | {"due"},
                "invalid head fields")
        for field in ("epoch", "revision", "writer", "due"):
            v = row.get(field)
            if field != "due" or v is not None:
                require(type(v) is int and -(2**63) <= v < 2**63, "invalid integer")
        epoch, rev, writer = (row[f] for f in ("epoch", "revision", "writer"))
        digest, op = row["digest"], row["operation"]
        require(epoch > 0 and rev >= 0, "invalid epoch or revision")
        if rev:
            require(1 <= writer <= epoch and isinstance(op, str)
                    and 0 < len(op.encode()) <= 128 and isinstance(digest, str)
                    and HEX.fullmatch(digest), "invalid committed head")
            refs.add(digest)
        else:
            require((digest, op, writer, row.get("due")) == ("", "", 0, None),
                    "invalid uncommitted head")
    return refs


class S3:
    def __init__(self, bucket, prefix):
        import boto3
        require(all(p not in ("", ".", "..") for p in prefix.split("/")), "invalid prefix")
        self.client = boto3.client("s3")
        self.bucket = bucket
        self.base = prefix + "/"
        status = self.client.get_bucket_versioning(Bucket=bucket).get("Status")
        require(status == "Enabled", "bucket versioning must be enabled")

    def versions(self, prefix):
        pages = self.client.get_paginator("list_object_versions").paginate(
            Bucket=self.bucket, Prefix=self.base + prefix)
        for page in pages:
            for group in ("Versions", "DeleteMarkers"):
                for obj in page.get(group, []):
                    yield (obj["Key"][len(self.base):], obj["VersionId"],
                           obj["IsLatest"], group == "DeleteMarkers")

    def open(self, key, version=None):
        opts = {"VersionId": version} if version is not None else {}
        return self.client.get_object(Bucket=self.bucket, Key=self.base + key, **opts)["Body"]

    def create(self, key, stream):
        self.client.put_object(Bucket=self.bucket, Key=self.base + key,
                               Body=stream, IfNoneMatch="*")


def listing(store):
    found = {}
    for prefix in (MARKER, FORMAT, "heads-v1"):
        for key, version, latest, deleted in store.versions(prefix):
            if not latest or deleted:
                continue
            if key != prefix and not key.startswith(prefix + "/"):
                continue
            require(key == MARKER or re.fullmatch(FORMAT + "/[0-9a-f]{3}", key),
                    "unsupported authority key: " + key)
            require(key not in found, "inconsistent version listing")
            found[key] = version
    require(MARKER in found, "missing format marker")
    return found


def transfer(stream, limit, dest=None):
    h = hashlib.sha256()
    size = 0
    while block := stream.read(CHUNK):
        size += len(block)
        require(size <= limit, "oversized object")
        h.update(block)
        if dest is not None:
            dest.write(block)
    return h.hexdigest()


def small(path, limit):
    with path.open("rb") as f:
        data = f.read(limit + 1)
    require(len(data) <= limit, "oversized metadata")
    return data


def backup(store, root, inventory=False):
    root.mkdir(mode=0o700)
    (root / FORMAT).mkdir()
    (root / BLOBS).mkdir()
    before = listing(store)
    hashes = {}
    refs = set()
    for key, version in sorted(before.items()):
        path = root / key
        limit = 128 if key == MARKER else META
        with closing(store.open(key, version)) as src, path.open("xb") as dst:
            hashes[key] = transfer(src, limit, dst)
        data = small(path, limit)
        if key == MARKER:
            require(data == FORMAT.encode(), "unsupported format")
        else:
            refs.update(references(key, data))
    for digest in sorted(refs):
        key = BLOBS + digest
        with closing(store.open(key)) as src, (root / key).open("xb") as dst:
            require(transfer(src, SNAP, dst) == digest, "snapshot checksum mismatch")
    if inventory:
        for key, _, latest, deleted in store.versions(BLOBS):
            digest = key[len(BLOBS):]
            if latest and not deleted and HEX.fullmatch(digest) and digest not in refs:
                print(key)
    require(before == listing(store), "authority changed during backup")
    temp = root / "manifest.tmp"
    temp.write_text(json.dumps(hashes, sort_keys=True))
    temp.rename(root / "manifest.json")


def restore(store, root):
    hashes = json.loads(small(root / "manifest.json", 1024 * 1024), object_pairs_hook=unique)
    require(isinstance(hashes, dict) and MARKER in hashes, "invalid manifest")
    refs = set()
    for key, expected in hashes.items():
        require(key == MARKER or re.fullmatch(FORMAT + "/[0-9a-f]{3}", key),
                "invalid manifest key")
        data = small(root / key, META)
        require(sha(data) == expected, "metadata checksum mismatch")
        if key == MARKER:
            require(data == FORMAT.encode(), "unsupported format")
        else:
            refs.update(references(key, data))
    for digest in refs:
        with (root / (BLOBS + digest)).open("rb") as f:
            require(transfer(f, SNAP) == digest, "snapshot checksum mismatch")
    require(next(iter(store.versions("")), None) is None, "destination prefix has history")
    for key in [BLOBS + h for h in sorted(refs)] + sorted(set(hashes) - {MARKER}) + [MARKER]:
        with (root / key).open("rb") as f:
            store.create(key, f)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    subs = parser.add_subparsers(dest="command", required=True)
    for name in ("backup", "restore"):
        p = subs.add_parser(name)
        p.add_argument("bucket")
        p.add_argument("prefix")
        p.add_argument("directory", type=Path)
        p.add_argument("--fenced", required=True, action="store_true",
                       help="confirm the isolation described in README.md")
        if name == "backup":
            p.add_argument("--inventory", action="store_true")
    args = parser.parse_args()
    store = S3(args.bucket, args.prefix)
    if args.command == "backup":
        backup(store, args.directory, args.inventory)
    else:
        restore(store, args.directory)


if __name__ == "__main__":
    main()
