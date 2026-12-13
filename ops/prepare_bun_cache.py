"""Import reviewed npm archives into a tenant's Bun 1.3.1 verification cache.

Run on a trusted preparation machine. This tool never fetches packages, starts
Bun or executes project code. Only the worker's import-layer command is invoked.
"""
import argparse
import base64
import gzip
import hashlib
import io
import json
import re
import subprocess
import tarfile
import tempfile
from pathlib import Path

# Only ordinary npm resolutions. No aliases, git, links or platform packages.
SPEC = re.compile(r"([a-z0-9][a-z0-9_.-]*)@(\d+\.\d+\.\d+)")
MAX_FILE = 8 << 20
MAX_TOTAL = 64 << 20


def read(path):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_FILE:
        raise ValueError(f"expected regular file up to 8 MiB: {path.name}")
    return path.read_bytes()


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate package or manifest field")
    return result


def records(raw):
    # Bun writes trailing commas. Preserve every character inside quoted strings.
    text = re.sub(r'"(?:[^"\\]|\\.)*"|,(?=\s*[}\]])', lambda m: "" if m[0] == "," else m[0],
                  raw.decode("utf-8"))
    lock = json.loads(text, object_pairs_hook=unique)
    if lock.get("lockfileVersion") != 1 or list(lock.get("workspaces", {})) != [""]:
        raise ValueError("expected a single-project Bun v1 text lockfile")
    packages = lock.get("packages")
    if not isinstance(packages, dict) or not 1 <= len(packages) <= 256:
        raise ValueError("expected 1 to 256 locked npm packages")
    for key, entry in packages.items():
        if not isinstance(entry, list) or len(entry) != 4 or not isinstance(entry[0], str):
            raise ValueError("unsupported lock entry")
        spec, registry, meta, integrity = entry
        matched = SPEC.fullmatch(spec)
        if (not matched or key != matched[1] or registry != "" or not isinstance(meta, dict)
                or set(meta) - {"dependencies"} or not isinstance(integrity, str)):
            raise ValueError(f"unsupported npm dependency: {key}")
        yield matched[1], matched[2], integrity


def unpack(raw, destination, budget):
    # Bound decompression including headers. Only create ordinary files in a
    # fresh private directory. Never ask tar to create paths, links or devices.
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as compressed:
        data = compressed.read(budget + 1)
    if len(data) > budget:
        raise ValueError("cache exceeds 64 MiB expanded archive budget")
    destination.mkdir()
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        for item in archive:
            parts = item.name.split("/")
            if parts[0] != "package" or any(p in ("", ".", "..") or "\\" in p for p in parts):
                raise ValueError("invalid npm package path")
            if item.isdir():
                continue
            if (not item.isfile() or item.issparse() or not 0 <= item.size <= MAX_FILE
                    or item.name.endswith(".node")):
                raise ValueError("unsupported package member")
            path = destination.joinpath(*parts[1:])
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open("xb") as output:
                output.write(archive.extractfile(item).read())
    return len(data)


def prepare(project, archives, directory):
    manifest = read(project / "package.json")
    lock = read(project / "bun.lock")
    budget = MAX_TOTAL
    for name, version, integrity in records(lock):
        raw = read(archives / f"{name}-{version}.tgz")
        actual = "sha512-" + base64.b64encode(hashlib.sha512(raw).digest()).decode()
        if actual != integrity:
            raise ValueError(f"integrity mismatch for {name}@{version}")
        destination = directory / f"{name}@{version}@@@1"
        budget -= unpack(raw, destination, budget)
        info = json.loads(read(destination / "package.json"), object_pairs_hook=unique)
        if info.get("name") != name or info.get("version") != version:
            raise ValueError(f"unexpected package identity for {name}@{version}")
    for path in directory.rglob("*"):
        path.chmod(0o755 if path.is_dir() else 0o644)
    return {"package_sha256": hashlib.sha256(manifest).hexdigest(),
            "lock_sha256": hashlib.sha256(lock).hexdigest()}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=Path)
    parser.add_argument("archives", type=Path)
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--agent", required=True)
    parser.add_argument("--worker", type=Path, default=Path(__file__).resolve().parents[1] / "target/release/regional-worker")
    args = parser.parse_args()
    if not all(re.fullmatch("[A-Za-z0-9_-]{1,64}", s) for s in (args.tenant, args.agent)):
        parser.error("invalid tenant or verifier agent")
    with tempfile.TemporaryDirectory(prefix="regional-cache-") as tmp:
        cache = prepare(args.project, args.archives, Path(tmp))
        imported = subprocess.check_output([args.worker.resolve(strict=True), "import-layer", args.tenant, tmp])
        cache["layer"] = json.loads(imported)["digest"]
        print(json.dumps([{"tenant": args.tenant, "agent": args.agent, "bun_cache": cache}]))
