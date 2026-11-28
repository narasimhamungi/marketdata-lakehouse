"""Layout helpers for the one-page overview (A4, millimetre coordinates from the top-left)."""

from __future__ import annotations

import textwrap
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

INK, INK2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"
GOOD, WARN, BAD = "#0aac23", "#fbb315", "#dc3c3d"
W, H, M = 210, 297, 14

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 7.5, "text.color": INK,
                     "axes.edgecolor": AXIS, "axes.labelcolor": INK2, "xtick.color": INK2,
                     "ytick.color": INK, "axes.linewidth": 0.6, "axes.titlesize": 8, "text.parse_math": False})


class Page:
    def __init__(self, title: str, subtitle: str, title_size: float = 15):
        self.fig = plt.figure(figsize=(W / 25.4, H / 25.4))
        self.fig.text(M / W, 1 - 13 / H, title, fontsize=title_size, weight="bold", va="top")
        lines = textwrap.wrap(subtitle, 118)
        self.fig.text(M / W, 1 - 21 / H, "\n".join(lines), fontsize=8, color=INK2, va="top", linespacing=1.35)
        self.y0 = 21 + 4.2 * len(lines) + 2.5  # first free y below the subtitle

    def _ax(self, x, y, w, h):
        return self.fig.add_axes([x / W, 1 - (y + h) / H, w / W, h / H])

    def flow(self, steps: list[str], y: float, h: float = 17, size: float = 6.8) -> float:
        ax = self._ax(M, y, W - 2 * M, h)
        ax.set_xlim(0, len(steps))
        ax.set_ylim(0, 1)
        ax.axis("off")
        for i, s in enumerate(steps):
            ax.add_patch(FancyBboxPatch((i + 0.06, 0.06), 0.80, 0.88, boxstyle="round,pad=0,rounding_size=0.06",
                                        fc="#eef5fd", ec="#b6d5f8", lw=0.6))
            ax.text(i + 0.46, 0.5, s, ha="center", va="center", fontsize=size, linespacing=1.25)
            if i < len(steps) - 1:
                ax.add_patch(FancyArrowPatch((i + 0.88, 0.5), (i + 1.04, 0.5), arrowstyle="-|>",
                                             mutation_scale=7, color=INK2, lw=0.7))
        return y + h

    def tiles(self, items: list[tuple[str, str]], y: float, h: float = 19) -> float:
        n = len(items)
        tw = (W - 2 * M - 4 * (n - 1)) / n
        for i, (v, lab) in enumerate(items):
            t = self._ax(M + i * (tw + 4), y, tw, h)
            t.axis("off")
            t.add_patch(FancyBboxPatch((0, 0), 1, 1, boxstyle="round,pad=0,rounding_size=0.05", fc="#f9f9f9",
                                       ec=GRID, lw=0.6, transform=t.transAxes))
            t.text(0.07, 0.70, v, fontsize=13 if len(v) < 14 else 11, weight="bold", va="center",
                   transform=t.transAxes)
            t.text(0.07, 0.30, lab, fontsize=6.5, color=INK2, va="center", transform=t.transAxes, linespacing=1.3)
        return y + h

    def heading(self, text: str, x: float, y: float, size: float = 8.5) -> None:
        self.fig.text(x / W, 1 - y / H, text, fontsize=size, weight="bold", va="top")

    def chart(self, x: float, y: float, w: float, h: float, title: str | None = None, grid: str = "y"):
        """Axes for a chart; the title sits 6 mm above the plot area."""
        if title:
            self.heading(title, x - (0 if x == M else 0), y - 6, size=8)
        ax = self._ax(x, y, w, h)
        for s in ("top", "right"):
            ax.spines[s].set_visible(False)
        if grid:
            getattr(ax, f"{grid}axis").grid(True, color=GRID, lw=0.6)
            ax.set_axisbelow(True)
        ax.tick_params(labelsize=6.5, length=2)
        return ax

    def table(self, x: float, y: float, cols: list[tuple[str, float, str]], rows: list[list[str]],
              row_h: float = 5.2, size: float = 6.5) -> float:
        """cols: (header, x offset mm, 'l' or 'r'). Returns the y below the table."""
        w = W - M - x
        ax = self._ax(x, y, w, row_h * (len(rows) + 1) + 1)
        ax.set_xlim(0, w)
        ax.set_ylim(row_h * (len(rows) + 1) + 1, 0)
        ax.axis("off")
        for head, cx, al in cols:
            ax.text(cx, row_h / 2, head, fontsize=size, color=INK2, va="center", ha="right" if al == "r" else "left")
        ax.plot([0, w], [row_h, row_h], color=GRID, lw=0.6)
        for i, r in enumerate(rows):
            for (_, cx, al), cell in zip(cols, r):
                ax.text(cx, row_h * (i + 1.5), cell, fontsize=size, va="center", ha="right" if al == "r" else "left")
        return y + row_h * (len(rows) + 1) + 1

    def bullets(self, paras: list[str], y: float, width: int = 128, size: float = 7.5, bullet: bool = True,
                x: float = M) -> float:
        lh = size * 0.3528 * 1.38
        for p in paras:
            for i, line in enumerate(textwrap.wrap(p, width)):
                self.fig.text(x / W, 1 - y / H, (("•  " if i == 0 else "    ") if bullet else "") + line,
                              fontsize=size, va="top", color=INK)
                y += lh
            y += 1.1
        return y

    def footer(self, text: str, y: float) -> float:
        self.fig.add_artist(plt.Line2D([M / W, 1 - M / W], [1 - (y + 1.5) / H] * 2, color=GRID, lw=0.6))
        return self.bullets([text], y + 4, width=150, size=6.2, bullet=False)

    def save(self, docs: Path) -> None:
        docs.mkdir(exist_ok=True)
        self.fig.savefig(docs / "overview.pdf", metadata={"CreationDate": None})
        self.fig.savefig(docs / "overview.png", dpi=150)
        plt.close(self.fig)
        print(f"wrote {docs / 'overview.pdf'} and overview.png")


def label_bars(ax, bars, fmt="{:,.0f}", horizontal=False, size=6.3, pad=0.01):
    for b in bars:
        v = b.get_width() if horizontal else b.get_height()
        if horizontal:
            ax.text(b.get_width() + pad * ax.get_xlim()[1], b.get_y() + b.get_height() / 2, fmt.format(v),
                    va="center", fontsize=size)
        else:
            ax.text(b.get_x() + b.get_width() / 2, b.get_height() + pad * ax.get_ylim()[1], fmt.format(v),
                    ha="center", va="bottom", fontsize=size)
