#!/usr/bin/env python3
"""Rebuild every favicon raster from the master SVG (requires rsvg-convert).

Usage: python3 scripts/generate-favicons.py
"""
import shutil
import struct
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MASTER = ROOT / "docs" / "public" / "favicon.svg"
TARGETS = [
    ROOT / "docs" / "public",
    ROOT / "map" / "frontend" / "public",
    ROOT / "management-ui" / "frontend" / "public",
]
PNGS = {"favicon-16.png": 16, "favicon-32.png": 32, "apple-touch-icon.png": 180, "favicon-512.png": 512}
ICO_SIZES = (16, 32, 48)


def render(size: int, out: Path) -> bytes:
    subprocess.run(
        ["rsvg-convert", "-w", str(size), "-h", str(size), "-o", str(out), str(MASTER)],
        check=True,
    )
    return out.read_bytes()


def build_ico(images: list[tuple[int, bytes]]) -> bytes:
    header = struct.pack("<HHH", 0, 1, len(images))
    offset = 6 + 16 * len(images)
    entries, data = b"", b""
    for size, png in images:
        entries += struct.pack("<BBBBHHII", size, size, 0, 0, 1, 32, len(png), offset + len(data))
        data += png
    return header + entries + data


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        tmp_dir = Path(tmp)
        outputs = {name: render(size, tmp_dir / name) for name, size in PNGS.items()}
        ico = build_ico([(s, render(s, tmp_dir / f"ico-{s}.png")) for s in ICO_SIZES])
    for target in TARGETS:
        target.mkdir(parents=True, exist_ok=True)
        if target != MASTER.parent:
            shutil.copyfile(MASTER, target / "favicon.svg")
        for name, data in outputs.items():
            (target / name).write_bytes(data)
        (target / "favicon.ico").write_bytes(ico)


if __name__ == "__main__":
    main()
