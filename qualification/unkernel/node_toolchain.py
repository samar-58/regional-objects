"""Prepare the fixed Linux image and verified npm archive, separately from execution."""
import argparse
import base64
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

import project

HERE = Path(__file__).resolve().parent
MANIFEST = HERE.parents[1] / "profiles/node/toolchain.json"
PIN = json.loads(MANIFEST.read_bytes())


def digest(path, algorithm="sha256"):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, algorithm).hexdigest()


def verify(directory):
    for file, pin in (("node", PIN["node"]), ("debian.erofs", PIN["debian"])):
        if digest(directory / file) != pin["sha256"]:
            raise ValueError(f"invalid {file}")
    lock = project.PROJECT / "package-lock.json"
    if digest(lock) != PIN["fixture"]["lockfile_sha256"]:
        raise ValueError("fixture lockfile changed")
    dependency = json.loads(lock.read_bytes())["packages"]["node_modules/unkernel"]
    if dependency["version"] != PIN["sdk"] or dependency["integrity"] != PIN["fixture"]["integrity"]:
        raise ValueError("unexpected SDK pin")
    expected = base64.b64decode(dependency["integrity"].removeprefix("sha512-"), validate=True)
    if digest(directory / "unkernel.tgz", "sha512") != expected.hex():
        raise ValueError("invalid dependency archive")


def prepare(destination, cache, offline):
    if destination.exists():
        raise ValueError("choose a new output directory")
    project.prepare(cache, ["pin"], offline)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        root = Path(tmp)
        project.extract(cache / "node.tar.xz", root, f"{project.NODE}/bin/node")
        (root / "bin/node").rename(root / "node")
        (root / "bin").rmdir()
        shutil.copyfile(cache / (PIN["sdk"].split("-")[-1] + ".erofs"), root / "debian.erofs")
        shutil.copyfile(cache / "unkernel.tgz", root / "unkernel.tgz")
        verify(root)
        for file in root.iterdir():
            file.chmod(0o400)
        root.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "ro-unkernel-tools")
    parser.add_argument("--offline", action="store_true", help="only use verified cached downloads")
    args = parser.parse_args()
    prepare(args.destination.resolve(), args.cache.resolve(), args.offline)
    print(json.dumps(PIN, indent=2))
