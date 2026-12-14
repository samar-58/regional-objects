"""Prepare a pinned, read-only CPython image and a separate offline wheel."""
import argparse
import io
import json
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

from node_toolchain import HERE, digest
from project import fetch

MANIFEST = HERE.parents[1] / "profiles/python/toolchain.json"
PIN = json.loads(MANIFEST.read_bytes())
FIXTURE = HERE / "fixtures/python"
WHEEL = "packaging-25.0-py3-none-any.whl"
RUNTIME = "python.img"
HEADER = 64 * 1024


def pack(packages, destination):
    # Only regular files from the pinned packages enter the image. Never
    # install a .deb on the host, run its scripts or extract links.
    files = {}
    skipped = []
    for package in packages:
        data = subprocess.check_output(["ar", "p", package, "data.tar.xz"])
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:xz") as archive:
            for item in archive:
                if item.name == "./usr/bin/python3.13":
                    path = "bin/python3"
                elif item.name.startswith("./usr/lib/python3.13/"):
                    path = item.name.removeprefix("./usr/")
                else:
                    continue
                if item.isdir():
                    continue
                if item.issym():
                    skipped.append(path)
                    continue
                if not item.isfile() or path in files or ".." in path.split("/"):
                    raise ValueError(f"unexpected package member {item.name}")
                files[path] = archive.extractfile(item).read()
    if sorted(skipped) != PIN["fixture"]["skipped"] or "bin/python3" not in files:
        raise ValueError("unexpected CPython layout")
    # The entire index and payload share a pinned digest and block reader.
    entries = sorted(files.items())
    index = json.dumps([(path, len(data)) for path, data in entries], separators=(",", ":")).encode()
    if len(index) > HEADER:
        raise ValueError("image index too large")
    with destination.open("xb") as out:
        out.write(index.ljust(HEADER, b" "))
        for _, data in entries:
            out.write(data)


def verify(directory):
    for file, pin in [(RUNTIME, PIN["runtime"]), ("debian.erofs", PIN["debian"])]:
        path = directory / file
        if path.stat().st_size != pin["size"] or digest(path) != pin["sha256"]:
            raise ValueError(f"invalid {file}")
    if digest(FIXTURE / "requirements.lock") != PIN["fixture"]["lockfile_sha256"]:
        raise ValueError("fixture lockfile changed")
    if digest(directory / WHEEL) != PIN["fixture"]["wheel_sha256"]:
        raise ValueError("invalid wheel")


def prepare(destination, cache, offline):
    if destination.exists():
        raise ValueError("choose a new output directory")
    cache.mkdir(parents=True, exist_ok=True)
    packages = []
    for name, sha in PIN["packages"].items():
        fetch(cache / name, f"https://deb.debian.org/debian/pool/main/p/python3.13/{name}", sha, offline)
        packages.append(cache / name)
    distro = cache / (PIN["sdk"].split("-")[-1] + ".erofs")
    fetch(distro, f"https://github.com/pithings/unkernel/releases/download/v{PIN['sdk']}/debian.erofs",
          PIN["debian"]["sha256"], offline)
    fetch(cache / WHEEL, "https://files.pythonhosted.org/packages/20/12/"
          "38679034af332785aac8774540895e234f4d07f7545804097de4b666afd8/" + WHEEL,
          PIN["fixture"]["wheel_sha256"], offline)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        root = Path(tmp)
        pack(packages, root / RUNTIME)
        shutil.copyfile(distro, root / "debian.erofs")
        shutil.copyfile(cache / WHEEL, root / WHEEL)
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
