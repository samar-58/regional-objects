"""Lightweight checks for the React fixture lock and screenshot probe. No worker, guest or network."""
import json
import re
import struct
import sys
import unittest
import zlib
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "ops"))
import prepare_bun_cache  # noqa: E402
import png_probe  # noqa: E402
import react_verification  # noqa: E402


def lock():
    text = (react_verification.FIXTURE / "bun.lock").read_text()
    return json.loads(re.sub(r",(?=\s*[}\]])", "", text))


def png(rows, channels=3, filters=(0,)):
    """Encode rows of RGB(A) pixels, cycling through the given filter types."""
    height, width = len(rows), len(rows[0]) // channels
    raw, previous = bytearray(), bytes(len(rows[0]))
    for y, row in enumerate(rows):
        kind = filters[y % len(filters)]
        out = bytearray()
        for i, value in enumerate(row):
            left = row[i - channels] if i >= channels else 0
            up = previous[i]
            upper_left = previous[i - channels] if i >= channels else 0
            predictor = [0, left, up, (left + up) >> 1, png_probe._paeth(left, up, upper_left)][kind]
            out.append((value - predictor) & 255)
        raw += bytes([kind]) + out
        previous = row

    def chunk(kind, body):
        return struct.pack(">I", len(body)) + kind + body + struct.pack(">I", zlib.crc32(kind + body))
    header = struct.pack(">IIBBBBB", width, height, 8, {3: 2, 4: 6}[channels], 0, 0, 0)
    return png_probe.SIGNATURE + chunk(b"IHDR", header) + chunk(b"IDAT", zlib.compress(bytes(raw))) + chunk(b"IEND", b"")


class Fixture(unittest.TestCase):
    def test_importer_accepts_lock_with_both_resolve_uri_versions(self):
        records = sorted(f"{n}@{v}" for n, v, _ in prepare_bun_cache.records(
            (react_verification.FIXTURE / "bun.lock").read_bytes()))
        self.assertEqual(records, sorted([
            "@jridgewell/resolve-uri@3.0.0", "@jridgewell/resolve-uri@3.1.3",
            "@jridgewell/sourcemap-codec@1.6.0", "@jridgewell/trace-mapping@0.3.31",
            "react@19.1.1", "react-dom@19.1.1", "scheduler@0.26.0"]))

    def test_manifest_matches_lock_and_peer_is_a_root_dependency(self):
        manifest = json.loads((react_verification.FIXTURE / "package.json").read_bytes())
        locked = lock()
        root = locked["workspaces"][""]["dependencies"]
        self.assertEqual(manifest["dependencies"], root)
        self.assertNotIn("scripts", manifest)
        # The lock keeps Bun's react-dom peer metadata, satisfied by root react.
        self.assertEqual(
            locked["packages"]["react-dom"][2],
            {"dependencies": {"scheduler": "^0.26.0"}, "peerDependencies": {"react": "^19.1.1"}},
        )
        self.assertEqual(root["react"], root["react-dom"])

    def test_fixture_files_exist_and_page_has_no_static_title_or_remote_assets(self):
        for name in react_verification.FILES:
            self.assertTrue((react_verification.FIXTURE / name).is_file(), name)
        page = (react_verification.FIXTURE / "index.html").read_text()
        self.assertNotIn("<title", page)
        self.assertNotRegex(page, r"(?i)(https?:)?//")
        for colour in ("#f4f1ea", "#23395b"):
            self.assertIn(colour, page)


class Probe(unittest.TestCase):
    def test_decodes_every_filter_type_rgb_and_rgba(self):
        for channels in (3, 4):
            rows = [bytes((x * 7 + y * 13 + c * 31) & 255 for x in range(9) for c in range(channels))
                    for y in range(10)]
            width, height, got_channels, decoded = png_probe.decode(png(rows, channels, filters=(0, 1, 2, 3, 4)))
            self.assertEqual((width, height, got_channels, decoded), (9, 10, channels, rows))

    def test_rejects_blank_and_accepts_rendered_capture(self):
        width = 375
        body, header = react_verification.BODY, react_verification.HEADER
        blank = [body * width] * react_verification.HEIGHT
        with self.assertRaisesRegex(Exception, "blank or incomplete"):
            react_verification.rendered(png(blank), width)
        # A header band, then body rows with a strip of varied "text" colours.
        text = lambda y: b"".join(bytes([(x + y) % 200, 60, 120]) for x in range(40))
        rows = [header * width] * 120 + [text(y) + body * (width - 40)
                                         for y in range(react_verification.HEIGHT - 120)]
        evidence = react_verification.rendered(png(rows), width)
        self.assertGreaterEqual(evidence["header"], 0.05)
        self.assertGreaterEqual(evidence["colours"], 32)


if __name__ == "__main__":
    unittest.main()
