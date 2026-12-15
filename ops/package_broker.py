"""Prepare reviewed public npm packages for offline Bun guests on a trusted Unix host."""

import argparse
import base64
import contextlib
import fcntl
import hashlib
import http.client
import json
import os
import re
import ssl
import stat
import subprocess
import sys
import tarfile
import tempfile
import zlib
from pathlib import Path

from prepare_bun_cache import MAX_FILE, MAX_TOTAL, SPEC, prepare, records, unique

REGISTRY = "registry.npmjs.org"
MAX_STORED = 512 << 20
MAX_ENTRIES = 4096
WORKER = Path(__file__).resolve().parents[1] / "target/release/regional-worker"


def request_path(name, version):
    # Only use canonical lock identities, never registry strings, aliases,
    # installation locations, resolved URLs, npmrc settings or HTTP proxies.
    spec = SPEC.fullmatch(f"{name}@{version}")
    if not spec or spec.groups() != (name, version):
        raise ValueError("invalid npm name or version")
    return f"/{name}/-/{name.split('/')[-1]}-{version}.tgz"


def download(name, version, limit):
    path = request_path(name, version)
    context = ssl.create_default_context()
    if sys.platform == "darwin" and not context.cert_store_stats()["x509_ca"]:
        context.load_verify_locations("/etc/ssl/cert.pem")
    # A direct TLS connection never follows redirects or forwards credentials.
    with contextlib.closing(http.client.HTTPSConnection(REGISTRY, timeout=15, context=context)) as conn:
        conn.request("GET", path, headers={"Accept-Encoding": "identity"})
        with conn.getresponse() as response:
            if response.status != 200:
                raise ValueError(f"registry returned HTTP {response.status} for {name}@{version}")
            if response.getheader("Content-Encoding", "identity").lower() != "identity":
                raise ValueError("unexpected registry content encoding")
            length = response.getheader("Content-Length")
            if length is not None and (not length.isdecimal() or int(length) > limit):
                raise ValueError("invalid or excessive archive length")
            data = response.read(limit + 1)
            if len(data) > limit or (length is not None and len(data) != int(length)):
                raise ValueError("oversized or truncated archive")
            return data


def bounded_read(path, limit=MAX_FILE):
    # Reject links and special files without blocking on FIFOs. Take one
    # bounded snapshot even if the original file is edited during preparation.
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > limit:
            raise ValueError(f"expected bounded regular file: {path.name}")
        data = stream.read(limit + 1)
        if len(data) != info.st_size:
            raise ValueError(f"file changed size during read: {path.name}")
        return data


def inventory(root):
    remaining, entries = MAX_STORED, MAX_ENTRIES
    folders = [root]
    while folders:
        folder = folders.pop()
        with os.scandir(folder) as files:
            for entry in files:
                entries -= 1
                info = entry.stat(follow_symlinks=False)
                if stat.S_ISREG(info.st_mode):
                    remaining -= info.st_size
                elif (folder == root and entry.name.startswith("@") and stat.S_ISDIR(info.st_mode)
                      and not info.st_mode & 0o022):
                    folders.append(Path(entry.path))
                else:
                    raise ValueError("expected regular archives and unlinked scope directories")
                if remaining < 0 or entries < 0:
                    raise ValueError("archive cache exceeds its quota")
    return remaining, entries


def verify(raw, integrity, name, version):
    if "sha512-" + base64.b64encode(hashlib.sha512(raw).digest()).decode() != integrity:
        raise ValueError(f"integrity mismatch for {name}@{version}")


def stage(project, cache, tmp, fetch):
    inputs = tmp / "inputs"
    inputs.mkdir()
    manifest = bounded_read(project / "package.json")
    lock = bounded_read(project / "bun.lock")
    if fetch is not None and hashlib.sha256(lock).hexdigest() != fetch:
        raise ValueError("bun.lock does not match the reviewed SHA-256")
    if not isinstance(json.loads(manifest, object_pairs_hook=unique), dict):
        raise ValueError("expected a package.json object")
    (inputs / "package.json").write_bytes(manifest)
    (inputs / "bun.lock").write_bytes(lock)

    # Validate the entire graph, every pin and every cache hit before any
    # network request. A corrupt hit cannot turn into a silent re-download.
    missing = []
    archives = tmp / "archives"
    archives.mkdir()
    budget = MAX_TOTAL
    for name, version, integrity in records(lock):
        # 64 digest bytes have 85 full base64 digits and two bits in the last digit.
        if not re.fullmatch(r"sha512-[A-Za-z0-9+/]{85}[AQgw]==", integrity):
            raise ValueError(f"expected canonical SHA-512 for {name}@{version}")
        relative = Path(f"{name}-{version}.tgz")
        dest = archives / relative
        dest.parent.mkdir(exist_ok=True)
        try:
            raw = bounded_read(cache / relative, min(MAX_FILE, budget))
        except FileNotFoundError:
            missing.append((relative, name, version, integrity))
            continue
        verify(raw, integrity, name, version)
        dest.write_bytes(raw)
        budget -= len(raw)

    if missing and fetch is None:
        raise ValueError(f"offline cache miss: {missing[0][0]}")
    return inputs, archives, missing, budget


def broker(project, cache, *, fetch=None, tenant=None, agent=None, worker=WORKER):
    if cache.resolve().is_relative_to(project.resolve()) or project.resolve().is_relative_to(cache.resolve()):
        raise ValueError("archive cache and project must be outside each other")
    if tenant is not None or agent is not None:
        if not all(value and re.fullmatch(r"[A-Za-z0-9_-]{1,64}", value) for value in (tenant, agent)):
            raise ValueError("provide both a valid tenant and a dedicated verifier agent")
        worker = worker.resolve(strict=True)
        if worker.is_relative_to(project.resolve()) or worker.is_relative_to(cache.resolve()):
            raise ValueError("use a trusted worker outside the project and archive cache")
    if fetch is not None:
        cache.mkdir(mode=0o700, exist_ok=True)
    # Take stock and reserve space under one exclusive lock. An operator
    # owns the directory. Other broker processes fail fast while it is busy.
    with contextlib.ExitStack() as stack:
        fd = os.open(cache, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        if os.fstat(fd).st_mode & 0o022:
            raise ValueError("archive cache must not be writable by group or others")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        space, entries = inventory(cache)
        temp = stack.enter_context(tempfile.TemporaryDirectory(
            prefix="ro-npm-", dir=cache if fetch is not None else None))
        tmp = Path(temp)
        inputs, archives, missing, budget = stage(project, cache, tmp, fetch)
        scopes = {p.parent for p, *_ in missing if not (cache / p.parent).exists()}
        if len(missing) + len(scopes) > entries:
            raise ValueError("archive cache entry quota exhausted")
        for relative, name, version, integrity in missing:
            limit = min(MAX_FILE, budget, space)
            if limit <= 0:
                raise ValueError("archive byte budget exhausted")
            raw = download(name, version, limit)
            verify(raw, integrity, name, version)
            (archives / relative).write_bytes(raw)
            budget -= len(raw)
            space -= len(raw)

        # The original importer independently checks integrity, package
        # identity, member safety and expanded size before any publication.
        layer = tmp / "layer"
        layer.mkdir()
        pins = prepare(inputs, archives, layer)
        for scope in scopes:
            (cache / scope).mkdir(mode=0o700)
        for relative, *_ in missing:
            (archives / relative).chmod(0o400)
            os.link(archives / relative, cache / relative)
        if tenant is None:
            return dict(**pins, downloaded=len(missing), archive_bytes=MAX_TOTAL - budget)
        imported = json.loads(subprocess.check_output([worker, "import-layer", tenant, layer]))
        digest = imported.get("digest") if isinstance(imported, dict) else None
        if not isinstance(digest, str) or not re.fullmatch("[0-9a-f]{64}", digest):
            raise ValueError("worker returned an invalid layer digest")
        return [dict(tenant=tenant, agent=agent, bun_cache=dict(**pins, layer=digest))]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=Path, help="directory containing package.json and bun.lock")
    parser.add_argument("archives", type=Path, help="dedicated operator archive cache outside the project")
    parser.add_argument("--fetch", metavar="REVIEWED_LOCK_SHA256",
                        help="allow missing public npm tarballs only for this reviewed bun.lock")
    parser.add_argument("--tenant", help="import the verified layer into this tenant's artifact store")
    parser.add_argument("--agent", help="dedicated verifier for the printed binding")
    parser.add_argument("--worker", type=Path, default=WORKER)
    args = parser.parse_args()
    try:
        result = broker(args.project, args.archives, fetch=args.fetch, tenant=args.tenant,
                        agent=args.agent, worker=args.worker)
    except (OSError, ValueError, EOFError, http.client.HTTPException, tarfile.TarError, zlib.error,
            subprocess.CalledProcessError) as error:
        parser.exit(1, f"package preparation failed: {error}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
