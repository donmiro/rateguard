"""Builds the rateguard logo files in this directory.

    pip install fonttools uharfbuzz
    python3 build.py /path/to/inter/extras/otf

The wordmark is set in Inter (SIL Open Font License 1.1) and written as
outlines, so the SVGs look the same without the font. PNGs need
`rsvg-convert` (librsvg) on the PATH.
"""

import subprocess
import sys
from pathlib import Path

import uharfbuzz as hb
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.ttLib import TTFont

OUT = Path(__file__).parent

INK = "#1F2328"
INK_ON_DARK = "#E6EDF3"
TILE = "#1F2328"
LIMIT = "#F25C05"
DARK_BG = "#0D1117"
MUTED_ON_DARK = "#9198A1"

SHIELD = "M32 5 L54 12.5 V29 C54 43.5 45 53.5 32 59 C19 53.5 10 43.5 10 29 V12.5 Z"


def mark(ink):
    """The shield, four nodes' demand, and the one limit they share."""
    bars = "".join(
        f'<rect x="{x}" y="{top}" width="5" height="{43 - top}" rx="1" fill="{ink}"/>'
        for x, top in [(18.25, 27.5), (25.75, 34), (33.25, 27.5), (40.75, 37.5)]
    )
    return (
        f'<path d="{SHIELD}" fill="none" stroke="{ink}" stroke-width="4" stroke-linejoin="round"/>'
        f"{bars}"
        f'<line x1="16.5" y1="24" x2="47.5" y2="24" stroke="{LIMIT}" stroke-width="3.5" stroke-linecap="round"/>'
    )


def small_mark(ink):
    """The mark for 16 to 32 pixels: three bars, heavier lines."""
    bars = "".join(
        f'<rect x="{x}" y="{top}" width="7" height="{42 - top}" rx="1.25" fill="{ink}"/>'
        for x, top in [(18, 28.5), (28.5, 35), (39, 28.5)]
    )
    return (
        f'<path d="{SHIELD}" fill="none" stroke="{ink}" stroke-width="6" stroke-linejoin="round"/>'
        f"{bars}"
        f'<line x1="17" y1="23" x2="47" y2="23" stroke="{LIMIT}" stroke-width="5" stroke-linecap="round"/>'
    )


def icon():
    """The small mark on a dark tile: legible on any background."""
    return (
        f'<rect width="64" height="64" rx="14" fill="{TILE}"/>'
        f'<g transform="translate(6.4 6.4) scale(0.8)">{small_mark(INK_ON_DARK)}</g>'
    )


class Font:
    def __init__(self, path):
        self.tt = TTFont(path)
        self.glyphs = self.tt.getGlyphSet()
        self.upem = self.tt["head"].unitsPerEm
        self.hb = hb.Font(hb.Face(Path(path).read_bytes()))

    def text(self, s, x, baseline, size, fill):
        """`s` as outlines, its baseline at `baseline`; and its advance."""
        buf = hb.Buffer()
        buf.add_str(s)
        buf.guess_segment_properties()
        hb.shape(self.hb, buf)
        scale = size / self.upem
        names = self.tt.getGlyphOrder()
        paths, pen_x = [], 0
        for info, pos in zip(buf.glyph_infos, buf.glyph_positions):
            pen = SVGPathPen(self.glyphs)
            self.glyphs[names[info.codepoint]].draw(pen)
            gx = x + (pen_x + pos.x_offset) * scale
            gy = baseline - pos.y_offset * scale
            if d := pen.getCommands():
                paths.append(f'<path transform="translate({gx:.2f} {gy:.2f}) scale({scale:.5f} {-scale:.5f})" d="{d}"/>')
            pen_x += pos.x_advance
        return f'<g fill="{fill}">{"".join(paths)}</g>', pen_x * scale


def svg(width, height, body):
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width:g}" height="{height:g}" '
        f'viewBox="0 0 {width:g} {height:g}">{body}</svg>\n'
    )


def lockup(bold, ink):
    word, advance = bold.text("rateguard", 78, 45, 38, ink)
    return 78 + advance + 2, f"{mark(ink)}{word}"


def social(bold, medium):
    width, body = lockup(bold, INK_ON_DARK)
    scale = 2.2
    left = (1280 - width * scale) / 2
    tagline = "Distributed rate limiting for Rust. No Redis, no central service."
    _, advance = medium.text(tagline, 0, 0, 30, MUTED_ON_DARK)
    line, _ = medium.text(tagline, (1280 - advance) / 2, 440, 30, MUTED_ON_DARK)
    return svg(
        1280,
        640,
        f'<rect width="1280" height="640" fill="{DARK_BG}"/>'
        f'<g transform="translate({left:.1f} 210) scale({scale})">{body}</g>{line}',
    )


def main(font_dir):
    font_dir = Path(font_dir)
    bold = Font(font_dir / "Inter-Bold.otf")
    medium = Font(font_dir / "Inter-Medium.otf")

    files = {
        "mark.svg": svg(64, 64, mark(INK)),
        "mark-dark.svg": svg(64, 64, mark(INK_ON_DARK)),
        "icon.svg": svg(64, 64, icon()),
        "social-preview.svg": social(bold, medium),
    }
    for name, ink in [("logo.svg", INK), ("logo-dark.svg", INK_ON_DARK)]:
        width, body = lockup(bold, ink)
        files[name] = svg(width, 64, body)
    for name, text in files.items():
        (OUT / name).write_text(text)

    for size in (512, 256, 64, 32):
        render("icon.svg", f"icon-{size}.png", size)
    render("social-preview.svg", "social-preview.png", 1280)
    (OUT / "social-preview.svg").unlink()


def render(source, target, width):
    subprocess.run(["rsvg-convert", "-w", str(width), "-o", OUT / target, OUT / source], check=True)


if __name__ == "__main__":
    main(sys.argv[1])
