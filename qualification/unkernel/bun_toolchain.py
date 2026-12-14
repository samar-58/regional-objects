"""Prepare pinned Linux Bun and the fixture dependency outside the guest."""
import argparse
import base64
import json
from pathlib import Path
import shutil
import tarfile
import tempfile

from node_toolchain import HERE, digest
from project import fetch

MANIFEST = HERE.parents[1] / "profiles/bun/toolchain.json"
PIN = json.loads(MANIFEST.read_bytes())
FIXTURE = HERE / "fixtures/bun"
PACKAGE = "is-number-7.0.0.tgz"
BINARY = f"bun-linux-aarch64-{PIN['runtime']['version']}.tgz"


def integrity(pin):
    return base64.b64decode(pin["integrity"].removeprefix("sha512-"), validate=True).hex()


def verify(directory):
    for name, pin in [("bun", PIN["runtime"]), ("debian.erofs", PIN["debian"])]:
        path = directory / name
        if path.stat().st_size != pin["size"] or digest(path) != pin["sha256"]:
            raise ValueError(f"invalid {name}")
    lock = FIXTURE / "bun.lock"
    fixture = PIN["fixture"]
    if digest(lock) != fixture["lockfile_sha256"] or fixture["integrity"] not in lock.read_text():
        raise ValueError("unexpected Bun lockfile")
    if digest(directory / PACKAGE, "sha512") != integrity(fixture):
        raise ValueError("invalid dependency archive")


def prepare(destination, cache, offline):
    if destination.exists():
        raise ValueError("choose a new output directory")
    cache.mkdir(parents=True, exist_ok=True)
    fetch(cache / BINARY, f"https://registry.npmjs.org/@oven/bun-linux-aarch64/-/{BINARY}",
          integrity(PIN["runtime"]), offline)
    fetch(cache / PACKAGE, f"https://registry.npmjs.org/is-number/-/{PACKAGE}",
          integrity(PIN["fixture"]), offline)
    distro = cache / (PIN["sdk"].split("-")[-1] + ".erofs")
    fetch(distro, f"https://github.com/pithings/unkernel/releases/download/v{PIN['sdk']}/debian.erofs",
          PIN["debian"]["sha256"], offline)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        root = Path(tmp)
        with tarfile.open(cache / BINARY, "r:gz") as archive, (root / "bun").open("xb") as out:
            item = archive.getmember("package/bin/bun")
            if not item.isfile() or item.size != PIN["runtime"]["size"]:
                raise ValueError("unexpected Bun package layout")
            shutil.copyfileobj(archive.extractfile(item), out)
        shutil.copyfile(distro, root / "debian.erofs")
        shutil.copyfile(cache / PACKAGE, root / PACKAGE)
        verify(root)
        for file in root.iterdir():
            file.chmod(0o400)
        root.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "ro-unkernel-tools")
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    prepare(args.destination.resolve(), args.cache.resolve(), args.offline)
    print(json.dumps(PIN, indent=2))
