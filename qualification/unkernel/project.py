"""Prepare verified Linux inputs, then run the fixed offline project drill."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time


HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1] / "guest-shell"
NODE = "node-v25.9.0-linux-arm64"
SDK = {
    "pin": (
        "0.3.0-261130-3ef745b",
        "3287d779063081d036e1e616ef0b41c601736ad46ad778ad048644a26eaa7450",
    ),
    "candidate": (
        "0.3.0-261211-8c60aa6",
        "15c80aff5089bf6cbcd82964bcecafa1bea5086aa526170bcbd4974b947cdf78",
    ),
}


def fetch(path, url, digest, offline):
    def verified(file):
        if not file.is_file():
            return False
        with file.open("rb") as source:
            algorithm = "sha512" if len(digest) == 128 else "sha256"
            return hashlib.file_digest(source, algorithm).hexdigest() == digest

    if verified(path):
        return
    if offline:
        raise RuntimeError(f"Missing or invalid cached input: {path.name}")
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        partial = Path(tmp.name)
    try:
        subprocess.run(
            ["curl", "-fsSL", "--retry", "2", "--max-time", "180", "-o", partial, url],
            check=True,
        )
        if not verified(partial):
            raise RuntimeError(f"Hash mismatch: {path.name}")
        partial.replace(path)
    finally:
        partial.unlink(missing_ok=True)


def prepare(cache, selected, offline):
    cache.mkdir(parents=True, exist_ok=True)
    fetch(
        cache / "node.tar.xz",
        f"https://nodejs.org/dist/v25.9.0/{NODE}.tar.xz",
        "bf007bf0dcc2fddd90888fde374a1ad33c1ab2ca2ad324c645dd7aed0f9f1460",
        offline,
    )
    locked = json.loads((PROJECT / "package-lock.json").read_text())["packages"]["node_modules/unkernel"]
    if locked["version"] != SDK["pin"][0]:
        raise RuntimeError("Update the workload pin and matching distro before running")
    fetch(
        cache / "unkernel.tgz",
        f"https://registry.npmjs.org/unkernel/-/unkernel-{locked['version']}.tgz",
        base64.b64decode(locked["integrity"].removeprefix("sha512-")).hex(),
        offline,
    )
    if "candidate" in selected:
        fetch(
            cache / "candidate.tgz",
            f"https://registry.npmjs.org/unkernel/-/unkernel-{SDK['candidate'][0]}.tgz",
            base64.b64decode("jT9F0JIsmmdXmi2217tgIWDaE5HtquEUkrlj8mhFLBdKhTqlXebkZUqVgoavG6YUThvKMOQB9dnZreEOrpn+8g==").hex(),
            offline,
        )
    for name in selected:
        version, digest = SDK[name]
        fetch(
            cache / (version.split("-")[-1] + ".erofs"),
            f"https://github.com/pithings/unkernel/releases/download/v{version}/debian.erofs",
            digest,
            offline,
        )


def extract(archive, destination, *members):
    destination.mkdir(exist_ok=True)
    subprocess.run(
        ["tar", "-xf", archive, "-C", destination, "--strip-components", "1", *members],
        check=True,
    )


def native(node):
    results = []
    for _ in range(3):
        start = time.monotonic()
        result = subprocess.run(
            [node, "--test", "--test-reporter=tap", "test/protocol.test.mjs"],
            cwd=PROJECT, env={}, capture_output=True, text=True, check=True, timeout=30,
        )
        results.append(round((time.monotonic() - start) * 1000, 1))
        if "# pass 6\n" not in result.stdout:
            raise RuntimeError(result.stdout)
    return results


def run(cache, selected, args):
    node = shutil.which("node")
    if not node:
        raise RuntimeError("Install Node.js first")
    report = {
        "hostNode": subprocess.check_output([node, "-v"], text=True).strip(),
        "hostPlatform": os.uname().sysname,
        "nativeTestMs": native(node),
        "guests": {},
    }
    with tempfile.TemporaryDirectory(prefix="ro-tools-") as tmp:
        root = Path(tmp).resolve()
        extract(cache / "node.tar.xz", root / "tools", f"{NODE}/bin/node", f"{NODE}/lib/node_modules/npm")
        extract(cache / "unkernel.tgz", root / "pin")
        if "candidate" in selected:
            extract(cache / "candidate.tgz", root / "candidate")
        for name in selected:
            version = SDK[name][0]
            distro = cache / (version.split("-")[-1] + ".erofs")
            inputs = [
                HERE, PROJECT / "src", PROJECT / "test", PROJECT / "package.json",
                PROJECT / "package-lock.json", root, distro, cache / "unkernel.tgz",
            ]
            result = subprocess.run(
                [
                    node, "--experimental-wasm-jspi", "--disable-warning=ExperimentalWarning",
                    "--permission", "--max-old-space-size=192", "--max-semi-space-size=16",
                    *(f"--allow-fs-read={path}" for path in inputs),
                    HERE / "project.mjs", root, distro, name, str(args.memory), args.tools,
                    "prepared" if args.prepared else "install",
                    *(["--no-jit"] if args.no_jit else []),
                    *(["--single"] if args.single else []),
                ],
                env={}, stdout=subprocess.PIPE, text=True, check=True, timeout=180,
            )
            report["guests"][version] = json.loads(result.stdout)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) / "ro-unkernel-tools")
    parser.add_argument("--offline", action="store_true", help="require previously downloaded inputs")
    parser.add_argument("--sdk", choices=["both", *SDK], default="both")
    parser.add_argument("--tools", choices=["eager", "lazy"], default="lazy")
    parser.add_argument("--prepared", action="store_true", help="mount verified dependencies from the first boot")
    parser.add_argument("--no-jit", action="store_true", help="interpret arm64 guest programs")
    parser.add_argument("--single", action="store_true", help="measure one cold guest through its first edit")
    parser.add_argument("--memory", type=int, choices=[64, 96, 128, 192, 256, 384, 512], default=192)
    args = parser.parse_args()
    selected = list(SDK) if args.sdk == "both" else [args.sdk]
    cache = args.cache.resolve()
    prepare(cache, selected, args.offline)
    report = run(cache, selected, args)
    print(json.dumps(report, indent=2))
