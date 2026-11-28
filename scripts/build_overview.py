"""Build the one-page overview (docs/overview.pdf, docs/overview.png) from the dated run
reports in outputs/. Every number is parsed from those reports.
"""

from __future__ import annotations

import re
from pathlib import Path

from _page import BAD, BLUE, GOOD, INK2, M, ORANGE, W, Page

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"
REPO_URL = "github.com/narasimhamungi/marketdata-lakehouse"


def recon(path: Path) -> dict:
    t = path.read_text(encoding="utf-8", errors="replace")
    n = lambda pat: int(re.search(pat, t).group(1))  # noqa: E731
    rows = re.findall(r"^\s{2}([A-Z.]+)\s+(\d+)\s+(\d+)\s+([\d.]+)%", t, re.M)
    return {"date": re.search(r"ingest_date=(\S+)", t).group(1), "compared": n(r"Compared: (\d+)"),
            "flagged": n(r"Flagged .*?: (\d+)"), "only_y": n(r"only in yfinance.*?: (\d+)"),
            "only_t": n(r"only in Tiingo.*?: (\d+)"),
            "tickers": re.search(r"Affected tickers: (\d+) of (\d+)", t).groups(),
            "rows": [(a, int(b), int(c), float(d)) for a, b, c, d in rows]}


def quality(path: Path) -> list[tuple[str, int, int]]:
    out, cur = [], None
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        m = re.match(r"^(PASS|FAIL)\s+(\S+)", line)
        if m:
            cur = [m.group(2), 0, 0]
            out.append(cur)
        elif cur and "[  ok ]" in line:
            cur[1] += 1
        elif cur and re.search(r"\[\s*\*\*\s*FAIL", line):
            cur[2] += 1
    return [tuple(x) for x in out]


def main() -> None:
    reps = sorted(OUT.glob("reconciliation_report_*.txt"))
    r1, r2 = recon(reps[0]), recon(reps[-1])
    q_path = sorted(OUT.glob("bronze_quality_report_*.txt"))[-1]
    q = quality(q_path)
    ok, bad = sum(x[1] for x in q), sum(x[2] for x in q)
    top2 = sum(x[1] for x in sorted(r2["rows"], key=lambda x: -x[1])[:2])

    p = Page("Multi-source equities data lakehouse",
             "A vendor-style equities data platform on free sources: daily prices and index membership land in a "
             "bronze/silver/gold store, every source is checked by a quality suite, and two independent price vendors are "
             "reconciled against each other before the Postgres gold layer is built. Orchestrated in Airflow, tested in CI.")
    y = p.flow(["5 sources: S&P 500\nmembers, yfinance,\nTiingo, FRED, OpenFIGI", "Bronze: dated\nParquet partitions",
                "Quality suite\n(Great Expectations)", "Silver: typed,\ndeduplicated,\nadjusted prices",
                "Cross-vendor\nreconciliation\n(0.5% band)", "Gold: Postgres\nstar schema;\nAirflow DAG"], p.y0, size=6.4)
    y = p.tiles([(f"{r2['compared']:,}", f"ticker-days compared across\nvendors ({r2['date']} run)"),
                 (f"{r2['flagged'] / r2['compared']:.2%}", f"flagged beyond 0.5%, in {r2['tickers'][0]} of\n"
                  f"{r2['tickers'][1]} tickers"),
                 (f"{top2:,} of {r2['flagged']:,}", "flags sit in two tickers,\neach before a corporate action"),
                 (f"{ok} of {ok + bad}", f"bronze quality checks passed\n({q_path.stem[-10:]} run)")], y + 5)

    a1 = p.chart(M + 22, y + 13, 64, 36, f"Flagged days by ticker, {r2['date']} run", grid="x")
    rows = sorted(r2["rows"], key=lambda x: x[1])
    a1.barh(range(len(rows)), [x[1] for x in rows], color=ORANGE, height=0.5)
    for i, x in enumerate(rows):
        a1.text(x[1] + 15, i, f"{x[1]:,} of {x[2]:,} days ({x[3]:.1f}%)", va="center", fontsize=6.1)
    a1.set_yticks(range(len(rows)), [x[0] for x in rows], fontsize=6.6)
    a1.set_xlim(0, max(x[1] for x in rows) * 1.9)
    a1.tick_params(axis="y", length=0)
    a1.spines["left"].set_visible(False)

    a2 = p.chart(128, y + 13, W - M - 128, 36, "Quality checks by source", grid="x")
    for i, (src, k, f) in enumerate(q[::-1]):
        a2.barh(i, k, color=GOOD, height=0.55)
        if f:
            a2.barh(i, f, left=k, color=BAD, height=0.55)
        a2.text(k + f + 0.3, i, f"{k}" + (f" ok, {f} failed" if f else " ok"), va="center", fontsize=6.0)
    a2.set_yticks(range(len(q)), [s for s, _, _ in q[::-1]], fontsize=6.0)
    a2.set_xlim(0, max(k + f for _, k, f in q) * 1.6)
    a2.tick_params(axis="y", length=0)
    a2.spines["left"].set_visible(False)

    y2 = y + 13 + 36 + 14
    a3 = p.chart(M + 22, y2, 64, 30, "Reconciliation runs: ticker-days (thousands)", grid="x")
    labels = [f"{r1['date']}\n{r1['tickers'][1]} tickers", f"{r2['date']}\n{r2['tickers'][1]} tickers"]
    for i, r in enumerate((r2, r1)):
        a3.barh(i, r["compared"] / 1e3, color=BLUE, height=0.5)
        a3.text(r["compared"] / 1e3 + 4, i, f"{r['compared']:,} compared, {r['flagged']:,} flagged", va="center", fontsize=6.0)
    a3.set_yticks([0, 1], labels[::-1], fontsize=6.0)
    a3.set_xlim(0, r1["compared"] / 1e3 * 2.1)
    a3.tick_params(axis="y", length=0)
    a3.spines["left"].set_visible(False)

    a4 = p.chart(128, y2, W - M - 128, 30, "Coverage gaps kept apart from discrepancies", grid="x")
    vals = [("compared", r2["compared"]), ("yfinance only", r2["only_y"]), ("Tiingo only", r2["only_t"])]
    for i, (lab, v) in enumerate(vals[::-1]):
        a4.barh(i, v / 1e3, color=BLUE if lab == "compared" else INK2, height=0.5)
        a4.text(v / 1e3 + 8, i, f"{v:,}", va="center", fontsize=6.0)
    a4.set_yticks(range(3), [x[0] for x in vals[::-1]], fontsize=6.2)
    a4.set_xlim(0, max(v for _, v in vals) / 1e3 * 1.35)
    a4.tick_params(axis="y", length=0)
    a4.spines["left"].set_visible(False)
    a4.set_xlabel(f"ticker-days, thousands ({r2['date']} run)", fontsize=6.0)
    y3 = y2 + 30 + 11

    p.heading("What the runs show", M, y3, size=9.5)
    end = p.bullets([
        f"The headline flag rate hides where the problem is: {r2['flagged']:,} of {r2['compared']:,} ticker-days "
        f"({r2['flagged'] / r2['compared']:.2%}) differ by more than 0.5%, and {top2:,} of them are in two tickers.",
        "Both flagged windows end just before a large corporate action: AT&T's 2022 dividend cut and WarnerMedia spin-off, "
        "and IFF's 2021 merger with DuPont's Nutrition & Biosciences business. That pattern points to the two vendors "
        "recalculating adjustment factors differently, not to a bad price (notes in the run report).",
        f"The {q_path.stem[-10:]} quality run passed {ok} of {ok + bad} checks; the failure"
        f"{'s are' if bad > 1 else ' is'} listed by source above and explained in the README.",
        "Coverage gaps, a ticker-day in only one source, are counted separately from discrepancies, so the flag rate is "
        "measured only on what was actually compared.",
    ], y3 + 6.5, width=130, size=7.2)
    p.footer(f"Data: free public sources (Wikipedia S&P 500 table, yfinance, Tiingo, FRED, OpenFIGI). Run reports are dated in "
             f"outputs/. Built by scripts/build_overview.py from those reports. {REPO_URL}", end)
    p.save(ROOT / "docs")


if __name__ == "__main__":
    main()
