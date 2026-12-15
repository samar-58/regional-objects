"""Decode 8-bit non-interlaced RGB(A) PNG screenshots with the standard library only."""
import struct
import zlib
from collections import Counter

SIGNATURE = b"\x89PNG\r\n\x1a\n"
MAX_PIXELS = 4096 * 4096


def _paeth(a, b, c):
    p = a + b - c
    pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
    return a if pa <= pb and pa <= pc else b if pb <= pc else c


def decode(raw):
    """Return (width, height, channels, rows) where rows are unfiltered bytes."""
    if not raw.startswith(SIGNATURE):
        raise ValueError("not a PNG")
    offset, header, data = len(SIGNATURE), None, []
    while offset < len(raw):
        length, kind = struct.unpack(">I4s", raw[offset:offset + 8])
        body = raw[offset + 8:offset + 8 + length]
        if len(body) != length or zlib.crc32(kind + body) != struct.unpack(">I", raw[offset + 8 + length:offset + 12 + length])[0]:
            raise ValueError("damaged PNG chunk")
        offset += 12 + length
        if kind == b"IHDR":
            header = struct.unpack(">IIBBBBB", body)
        elif kind == b"IDAT":
            data.append(body)
        elif kind == b"IEND":
            break
    if header is None:
        raise ValueError("missing PNG header")
    width, height, depth, color, _, _, interlace = header
    channels = {2: 3, 6: 4}.get(color)
    if depth != 8 or channels is None or interlace or not 0 < width * height <= MAX_PIXELS:
        raise ValueError(f"unsupported PNG layout: {header}")
    stride = width * channels
    stream = zlib.decompressobj()
    pixels = stream.decompress(b"".join(data), height * (stride + 1) + 1)
    if len(pixels) != height * (stride + 1) or stream.unconsumed_tail:
        raise ValueError("unexpected PNG image size")
    rows, previous = [], bytes(stride)
    for y in range(height):
        start = y * (stride + 1)
        kind, line = pixels[start], bytearray(pixels[start + 1:start + 1 + stride])
        if kind == 1:
            for i in range(channels, stride):
                line[i] = (line[i] + line[i - channels]) & 255
        elif kind == 2:
            line = bytearray((x + p) & 255 for x, p in zip(line, previous))
        elif kind == 3:
            for i in range(stride):
                left = line[i - channels] if i >= channels else 0
                line[i] = (line[i] + ((left + previous[i]) >> 1)) & 255
        elif kind == 4:
            for i in range(stride):
                left = line[i - channels] if i >= channels else 0
                upper_left = previous[i - channels] if i >= channels else 0
                line[i] = (line[i] + _paeth(left, previous[i], upper_left)) & 255
        elif kind:
            raise ValueError("invalid PNG filter")
        previous = bytes(line)
        rows.append(previous)
    return width, height, channels, rows


def histogram(raw):
    """Count RGB colours, ignoring alpha, and return (width, height, Counter)."""
    width, height, channels, rows = decode(raw)
    colours = Counter()
    for row in rows:
        colours.update(row[i:i + 3] for i in range(0, len(row), channels))
    return width, height, colours


def rgb(value):
    return bytes.fromhex(value.removeprefix("#"))
