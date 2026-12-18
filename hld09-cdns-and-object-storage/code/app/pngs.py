"""HLD09's test photos: valid PNG files, made here from a seed (no downloads), the same bytes every time.

Each one is a head-and-shoulders shape on a coloured background, with grain (random low bits in every pixel, so
the file doesn't shrink to nothing when compressed, like a real photo). Sides from 256 to 448 pixels: about 100 to
300 KB a file, about 200 KB on average.
"""
import random
import struct
import zlib

LOW = bytes(b & 0x07 for b in range(256))   # keep the low 3 bits: the grain
HIGH = bytes(b & 0xF8 for b in range(256))  # keep the high 5 bits: the picture


def png(side: int, rows: list[bytes]) -> bytes:
    """A truecolour PNG (8 bits a channel, RGB), every row unfiltered."""
    def chunk(kind: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))
    raw = b"".join(b"\x00" + r for r in rows)
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", side, side, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress(raw, 6)) + chunk(b"IEND", b""))


def look(user_id: int, version: int = 1) -> tuple[random.Random, int, list[int], list[int]]:
    """The photo's seed, its side in pixels, its background and foreground colours (RGB)."""
    rng = random.Random(user_id * 1000 + version)
    side = rng.randrange(256, 449, 8)
    bg = [rng.randrange(60, 200) for _ in range(3)]
    return rng, side, bg, [(c + 128) % 256 for c in bg]


def photo(user_id: int, version: int = 1) -> bytes:
    """User `user_id`'s profile photo (a new `version` is a different picture)."""
    rng, side, bg, fg = look(user_id, version)
    head_cx, head_cy, head_r = side / 2, side * 0.40, side * 0.17
    body_cy, body_rx, body_ry = side * 1.02, side * 0.36, side * 0.42
    rows = []
    for y in range(side):
        shade = bytes(max(0, min(255, c - 40 + 80 * y // side)) for c in bg)   # a soft top-to-bottom gradient
        line = bytearray(shade * side)
        for cx, cy, rx, ry in ((head_cx, head_cy, head_r, head_r), (head_cx, body_cy, body_rx, body_ry)):
            dy = (y - cy) / ry
            if dy * dy < 1:
                half = rx * (1 - dy * dy) ** 0.5
                x0, x1 = max(0, int(cx - half)), min(side, int(cx + half))
                line[3 * x0:3 * x1] = bytes(fg) * (x1 - x0)
        picture = bytes(line).translate(HIGH)
        grain = rng.randbytes(3 * side).translate(LOW)
        rows.append((int.from_bytes(picture) | int.from_bytes(grain)).to_bytes(3 * side))
    return png(side, rows)


if __name__ == "__main__":
    import sys
    sizes = [len(photo(i)) for i in range(1, int(sys.argv[1] if len(sys.argv) > 1 else 20) + 1)]
    print(min(sizes), sum(sizes) // len(sizes), max(sizes))
