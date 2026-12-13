"""Pack a reviewed offline Linux arm64 tool directory and the first-party preview harness."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile

ROOT = Path(__file__).resolve().parents[1]
HARNESS = ROOT / "profiles/chromium"
PROFILE = json.loads((ROOT / "qualification/unkernel/embedded/src/chromium-toolchain.json").read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"size": path.stat().st_size, "sha256": hashlib.file_digest(stream, "sha256").hexdigest()}


def contents(source):
    files = {name: HARNESS / name for name in ("bin/preview", "preview.mjs")}
    if not source.is_dir() or source.is_symlink():
        raise ValueError("use a regular tool directory")
    for path in source.rglob("*"):
        name = path.relative_to(source).as_posix()
        if path.is_symlink() or name in files:
            raise ValueError(f"unexpected link or reserved path: {name}")
        if path.is_dir():
            continue
        if not path.is_file() or name.split("/")[0] not in {"bin", "lib", "node_modules", "share"}:
            raise ValueError(f"unexpected tool file: {name}")
        files[name] = path
    for name in PROFILE["entrypoints"]:
        if name not in files or not files[name].stat().st_size:
            raise ValueError(f"missing browser profile input: {name}")
    return sorted(files.items())


def prepare(source, directory):
    disk = directory / "debian.erofs"
    if disk.is_symlink() or not disk.is_file() or pin(disk) != PROFILE["debian"]:
        raise ValueError("missing or mismatched pinned debian.erofs")
    entries = contents(source)
    index = [(name, path.stat().st_size) for name, path in entries]
    header = json.dumps(index, separators=(",", ":")).encode()
    size = PROFILE["index_bytes"] + sum(length for _, length in index)
    if len(header) > PROFILE["index_bytes"] or size > PROFILE["max_image_bytes"]:
        raise ValueError("browser image exceeds profile limits")
    # Install only a complete image, without replacing an existing deployment.
    with tempfile.NamedTemporaryFile(dir=directory) as output:
        output.write(header.ljust(PROFILE["index_bytes"], b" "))
        for (_, path), (_, length) in zip(entries, index):
            start = output.tell()
            with path.open("rb") as stream:
                shutil.copyfileobj(stream, output)
            if output.tell() - start != length:
                raise ValueError("tool input changed during preparation")
        output.flush()
        image = Path(output.name)
        runtime = pin(image)
        image.chmod(0o400)
        os.link(image, directory / "chromium.img")
    return {"execution_profile": {
        "name": "chromium", "directory": str(directory.resolve()), "runtime": runtime,
    }}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="reviewed tool directory")
    parser.add_argument("directory", type=Path, help="output directory containing the pinned debian.erofs")
    args = parser.parse_args()
    print(json.dumps(prepare(args.source, args.directory), indent=2))
