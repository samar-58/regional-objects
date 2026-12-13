"""Build an executable archive containing the latest stable release."""
import hashlib
from pathlib import Path
import sys
from zipfile import ZipFile, ZipInfo

wheel = Path("vendor/packaging-25.0-py3-none-any.whl")
sha = hashlib.sha256(wheel.read_bytes()).hexdigest()
if Path("requirements.lock").read_text().strip() != f"packaging==25.0 --hash=sha256:{sha}":
    raise SystemExit("wheel does not match lock")
sys.path.insert(0, str(wheel))
from packaging.version import Version


def latest(versions):
    releases = [Version(item) for item in versions]
    return str(max(v for v in releases if not v.is_prerelease))


if __name__ == "__main__":
    version = latest(["1.9", "1.10", "2.0rc1"])
    Path("dist").mkdir(exist_ok=True)
    with ZipFile("dist/catalog.pyz", "w") as archive:
        # An explicit timestamp keeps repeated builds byte-identical.
        archive.writestr(ZipInfo("__main__.py"), f"print('release {version}')\n")
