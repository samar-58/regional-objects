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
PART = r"[a-z0-9][a-z0-9_.-]*"
NAME = re.compile(rf"(?:@{PART}/)?{PART}")
VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
SPEC = re.compile(rf"({NAME.pattern})@({VERSION})")
COMPARATOR = re.compile(rf"(\^|~|>=|<=|>|<|=)?({VERSION})")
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


def dep_map(value, label):
    if not isinstance(value, dict) or any(
            not NAME.fullmatch(k) or len(k) > 214 or not isinstance(v, str) or not v
            for k, v in value.items()):
        raise ValueError(f"invalid {label}")
    return value


def parse_version(text):
    return tuple(int(part) for part in text.split("."))


def parse_peer_range(text):
    if not isinstance(text, str) or not text.strip():
        raise ValueError(f"unsupported peer version range: {text!r}")
    branches = []
    for branch in text.split("||"):
        tokens = [token for token in branch.split(" ") if token]
        if not tokens:
            raise ValueError(f"unsupported peer version range: {text!r}")
        comparators = []
        for token in tokens:
            matched = COMPARATOR.fullmatch(token)
            if not matched:
                raise ValueError(f"unsupported peer version range: {text!r}")
            comparators.append((matched[1] or "=", parse_version(matched[2])))
        branches.append(comparators)
    return branches


def satisfies(version, branches):
    def match(op, target):
        major, minor, patch = target
        if op == "=":
            return version == target
        if op == ">":
            return version > target
        if op == ">=":
            return version >= target
        if op == "<":
            return version < target
        if op == "<=":
            return version <= target
        if op == "~":
            return target <= version < (major, minor + 1, 0)
        if op == "^":
            if major > 0:
                upper = (major + 1, 0, 0)
            elif minor > 0:
                upper = (0, minor + 1, 0)
            else:
                upper = (0, 0, patch + 1)
            return target <= version < upper
        raise ValueError(f"unsupported peer comparator: {op}")

    return any(all(match(op, target) for op, target in branch) for branch in branches)


def records(raw):
    # Bun writes trailing commas. Preserve every character inside quoted strings.
    text = re.sub(r'"(?:[^"\\]|\\.)*"|,(?=\s*[}\]])', lambda m: "" if m[0] == "," else m[0],
                  raw.decode("utf-8"))
    lock = json.loads(text, object_pairs_hook=unique)
    if (not isinstance(lock, dict) or set(lock) - {"lockfileVersion", "workspaces", "packages"}
            or lock.get("lockfileVersion") != 1
            or not isinstance(lock.get("workspaces"), dict) or list(lock["workspaces"]) != [""]
            or not isinstance(lock["workspaces"][""], dict)):
        raise ValueError("expected a single-project Bun v1 text lockfile")
    root_deps = dep_map(lock["workspaces"][""].get("dependencies", {}), "root workspace dependencies")
    packages = lock.get("packages")
    if not isinstance(packages, dict) or not 1 <= len(packages) <= 256:
        raise ValueError("expected 1 to 256 locked npm packages")
    # Bun's keys are installation locations. A nested package can have several
    # locations but only one cache directory per exact package and version.
    versions = {}
    nested = []
    parents = {}
    root_versions = {}
    peer_checks = []
    for key, entry in packages.items():
        if not isinstance(entry, list) or len(entry) != 4 or not isinstance(entry[0], str):
            raise ValueError("unsupported lock entry")
        spec, registry, meta, integrity = entry
        matched = SPEC.fullmatch(spec)
        # npm names have a 214-byte limit. A cache entry must also fit in
        # the workspace's 255-byte component budget after Bun's suffix.
        if (not matched or len(matched[1]) > 214 or len(spec + "@@@1") > 255
                or registry != "" or not isinstance(meta, dict)
                or set(meta) - {"dependencies", "peerDependencies"} or not isinstance(integrity, str)):
            raise ValueError(f"unsupported npm dependency: {key}")
        name, version = matched.groups()
        deps = dep_map(meta.get("dependencies", {}), f"npm dependencies for {key}")
        peers = dep_map(meta.get("peerDependencies", {}), f"npm peerDependencies for {key}")
        if key != name:
            # Strip one whole name, including its scope. Never use a lock
            # location as a path on the preparation host.
            parent, slash, tail = key.rpartition("/" + name)
            if not slash or tail or parent not in packages:
                raise ValueError(f"unsupported npm dependency: {key}")
            nested.append((parent, name))
            parents[key] = parent
        else:
            root_versions[name] = (parse_version(version), version)
        if versions.setdefault((name, version), (deps, peers, integrity)) != (deps, peers, integrity):
            raise ValueError(f"conflicting npm resolutions for {spec}")
        if peers:
            peer_checks.append((key, name, peers))
    for parent, name in nested:
        if name not in packages[parent][2].get("dependencies", {}):
            raise ValueError(f"undeclared nested dependency: {parent}/{name}")
    for key, name, peers in peer_checks:
        for peer, constraint in peers.items():
            if peer == name:
                raise ValueError(f"unsupported peer dependency: {key} -> {peer}")
            parsed = parse_peer_range(constraint)
            if peer not in root_deps or peer not in root_versions:
                raise ValueError(f"unresolved peer dependency: {key} -> {peer}")
            prefix = key
            while prefix is not None:
                if f"{prefix}/{peer}" in packages:
                    raise ValueError(f"shadowed peer dependency: {key} -> {peer}")
                prefix = parents.get(prefix)
            peer_ver, peer_ver_str = root_versions[peer]
            if not satisfies(peer_ver, parsed):
                raise ValueError(
                    f"unsatisfied peer dependency: {key} requires {peer} {constraint}, got {peer_ver_str}"
                )
    for (name, version), (_, _, integrity) in versions.items():
        yield name, version, integrity


def unpack(raw, destination, budget):
    # Bound decompression including headers. Only create ordinary files in a
    # fresh private directory. Never ask tar to create paths, links or devices.
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as compressed:
        data = compressed.read(budget + 1)
    if len(data) > budget:
        raise ValueError("cache exceeds 64 MiB expanded archive budget")
    destination.mkdir(parents=True)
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
    if directory.is_symlink() or any(directory.iterdir()):
        raise ValueError("expected an empty cache directory")
    manifest = read(project / "package.json")
    lock = read(project / "bun.lock")
    budget = MAX_TOTAL
    for name, version, integrity in records(lock):
        # @scope/pkg uses @scope/pkg-version.tgz, distinct from scope-pkg.
        archive = archives / f"{name}-{version}.tgz"
        if archive.parent.is_symlink():
            raise ValueError("expected a regular archive directory")
        raw = read(archive)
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
