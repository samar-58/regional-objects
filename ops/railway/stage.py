"""Add only verified offline image bytes to a temporary deployment context."""
import hashlib
import json
import os
from pathlib import Path
import shutil


def copy_image(source, dest, pin):
    if (source.is_symlink() or not source.is_file()
            or source.stat().st_size != pin["size"]):
        raise ValueError(f"Missing or invalid {source.name}")
    with source.open("rb") as src, dest.open("xb") as out:
        shutil.copyfileobj(src, out)
    with dest.open("rb") as image:
        if hashlib.file_digest(image, "sha256").hexdigest() != pin["sha256"]:
            raise ValueError(f"Image checksum mismatch for {source.name}")
    dest.chmod(0o444)


def stage(root, env):
    for name, key in [("bun", "REGIONAL_BUN_TOOLS"), ("chromium", "REGIONAL_CHROMIUM_CONFIG")]:
        if not env.get(key):
            continue
        source = Path(env[key])
        profile = json.loads((root / "profiles" / name / "toolchain.json").read_bytes())
        dest = root / "ops/railway/images" / name
        dest.mkdir(parents=True)
        dest.parent.chmod(0o755)
        dest.chmod(0o755)
        if name == "chromium":
            config = json.loads(source.read_bytes())["execution_profile"]
            if config["name"] != name:
                raise ValueError("Expected a Chromium profile")
            source = Path(config["directory"])
            pin = config["runtime"]
            if not profile["index_bytes"] < pin["size"] <= profile["max_image_bytes"]:
                raise ValueError("Invalid Chromium image size")
            copy_image(source / "chromium.img", dest / "chromium.img", pin)
            (dest / "pin.json").write_text(json.dumps({k: pin[k] for k in ("size", "sha256")}))
            (dest / "pin.json").chmod(0o444)
        else:
            copy_image(source / "bun", dest / "bun", profile["runtime"])
        copy_image(source / "debian.erofs", dest / "debian.erofs", profile["debian"])


if __name__ == "__main__":
    stage(Path(__file__).resolve().parents[2], os.environ)
