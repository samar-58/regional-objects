"""Synthetic packaging checks. Browser execution requires an isolated guest."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from prepare_chromium_profile import HARNESS, PROFILE, pin, prepare


class ChromiumProfile(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name)
        self.tools = self.output / "tools"
        for name in ("bin/node", "bin/chromium"):
            path = self.tools / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(name.encode())
        self.disk = self.output / "debian.erofs"
        self.disk.write_bytes(b"disk")
        self.enterContext(patch.dict(PROFILE, debian=pin(self.disk)))

    def test_image_binds_first_party_harness_and_cannot_overwrite(self):
        config = prepare(self.tools, self.output)["execution_profile"]
        image = self.output / "chromium.img"
        self.assertEqual(config["runtime"], pin(image))
        with image.open("rb") as stream:
            index = json.loads(stream.read(PROFILE["index_bytes"]))
            for name, size in index:
                root = HARNESS if name in ("bin/preview", "preview.mjs") else self.tools
                self.assertEqual(stream.read(size), (root / name).read_bytes())
            self.assertFalse(stream.read())
        with self.assertRaises(FileExistsError):
            prepare(self.tools, self.output)
        self.assertEqual(pin(image), config["runtime"])

    def test_rejects_stale_node_dependencies(self):
        dependency = self.tools / "node_modules/playwright-core/package.json"
        dependency.parent.mkdir(parents=True)
        dependency.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "unexpected tool file"):
            prepare(self.tools, self.output)
        self.assertFalse((self.output / "chromium.img").exists())

    def test_rejects_replacement_harness_links_missing_inputs_and_corrupt_disk(self):
        for name in ("bin/preview", "preview.mjs"):
            path = self.tools / name
            path.touch()
            with self.assertRaisesRegex(ValueError, "reserved"):
                prepare(self.tools, self.output)
            path.unlink()
        (self.tools / "lib").symlink_to(self.tools / "bin")
        with self.assertRaisesRegex(ValueError, "link"):
            prepare(self.tools, self.output)
        (self.tools / "lib").unlink()
        (self.tools / "bin/chromium").unlink()
        with self.assertRaisesRegex(ValueError, "missing browser"):
            prepare(self.tools, self.output)
        self.disk.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "debian.erofs"):
            prepare(self.tools, self.output)
        self.assertFalse((self.output / "chromium.img").exists())


if __name__ == "__main__":
    unittest.main()
