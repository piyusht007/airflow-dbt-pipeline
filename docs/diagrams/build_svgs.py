"""Build the README diagrams as hand-laid-out SVG (light + dark variants).

Run from the repo root:  python docs/diagrams/build_svgs.py

The SCD2 example (customer C00038 and its tickets) is real output of
`python -m pipeline.backfill --start 2026-01-01 --end 2026-01-14` on the seeded synthetic data.
"""

from __future__ import annotations

from pathlib import Path
from xml.sax.saxutils import escape

OUT = Path(__file__).parent

SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', 'Noto Sans', Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, 'SF Mono', Menlo, Consolas, 'Liberation Mono', monospace"

THEMES = {
    "light": {
        "bg": "#ffffff",
        "border": "#d0d7de",
        "fg": "#1f2328",
        "muted": "#59636e",
        "arrow": "#59636e",
        "source": ("#fff8c5", "#9a6700"),
        "raw": ("#f0f3f6", "#424a53"),
        "airflow": ("#ddf4ff", "#0969da"),
        "warehouse": ("#fffbe6", "#7d4e00"),
        "staging": ("#dafbe1", "#1a7f37"),
        "intermediate": ("#fff8c5", "#9a6700"),
        "snapshot": ("#fbefff", "#8250df"),
        "mart": ("#ffebe9", "#cf222e"),
        "seed": ("#f0f3f6", "#59636e"),
        "ci": ("#f6f8fa", "#424a53"),
        "gold": ("#fff1c2", "#9a6700"),
        "silver": ("#eaeef2", "#424a53"),
        "chips": {
            "airflow": ("#ddf4ff", "#0969da"),
            "dbt": ("#ffebe0", "#c4401a"),
            "duckdb": ("#fff8c5", "#7d4e00"),
            "python": ("#e7f0fd", "#0550ae"),
            "parquet": ("#f0f3f6", "#24292f"),
            "gha": ("#f0f3f6", "#24292f"),
            "scd2": ("#fbefff", "#8250df"),
        },
    },
    "dark": {
        "bg": "#0d1117",
        "border": "#30363d",
        "fg": "#e6edf3",
        "muted": "#9198a1",
        "arrow": "#9198a1",
        "source": ("#2a2310", "#e3b341"),
        "raw": ("#161b22", "#c9d1d9"),
        "airflow": ("#0c2140", "#58a6ff"),
        "warehouse": ("#1c1a10", "#d29922"),
        "staging": ("#0f2419", "#3fb950"),
        "intermediate": ("#2a2310", "#e3b341"),
        "snapshot": ("#2b1a4a", "#d2a8ff"),
        "mart": ("#3a1418", "#ff7b72"),
        "seed": ("#21262d", "#9198a1"),
        "ci": ("#161b22", "#c9d1d9"),
        "gold": ("#3b2f00", "#e3b341"),
        "silver": ("#21262d", "#c9d1d9"),
        "chips": {
            "airflow": ("#0c2d6b", "#79c0ff"),
            "dbt": ("#3d1a0a", "#ff8f66"),
            "duckdb": ("#3b2f00", "#e3b341"),
            "python": ("#0c2140", "#58a6ff"),
            "parquet": ("#21262d", "#e6edf3"),
            "gha": ("#21262d", "#e6edf3"),
            "scd2": ("#2b1a4a", "#d2a8ff"),
        },
    },
}

# Tool chips: key -> (label, palette).
CHIPS = {
    "airflow": ("Apache Airflow 2.x", "airflow"),
    "dbt": ("dbt Core", "dbt"),
    "duckdb": ("DuckDB", "duckdb"),
    "dbtduckdb": ("dbt-duckdb", "duckdb"),
    "python": ("Python", "python"),
    "pandas": ("pandas", "python"),
    "parquet": ("Parquet", "parquet"),
    "gha": ("GitHub Actions", "gha"),
    "pytest": ("pytest", "python"),
    "ruff": ("ruff", "python"),
    "scd2": ("SCD Type 2", "scd2"),
    "snapshot": ("dbt snapshot", "dbt"),
}


def _w(s: str, mono: bool = False, size: float = 13) -> float:
    """Generous text-width estimate, used only for layout."""
    per = size * (0.62 if mono else 0.55)
    return sum(per * (1.5 if ord(ch) > 0x2000 else 1.0) for ch in s)


class Svg:
    def __init__(self, w: int, h: int, t: dict, title: str, desc: str):
        self.w, self.h, self.t = w, h, t
        self.title, self.desc = title, desc
        self.parts: list[str] = []

    def add(self, s: str) -> None:
        self.parts.append(s)

    def rect(self, x, y, w, h, fill, stroke=None, rx=8, sw=1.5, dash=None):
        st = f' stroke="{stroke}" stroke-width="{sw}"' if stroke else ""
        da = f' stroke-dasharray="{dash}"' if dash else ""
        self.add(f'<rect x="{x:.6g}" y="{y:.6g}" width="{w:.6g}" height="{h:.6g}" rx="{rx}" fill="{fill}"{st}{da}/>')

    def text(self, x, y, s, size=13, weight=400, fill=None, anchor="start", mono=False, italic=False):
        fam = escape(MONO if mono else SANS, {"'": "&apos;"})
        it = ' font-style="italic"' if italic else ""
        self.add(
            f'<text x="{x:.6g}" y="{y:.6g}" font-family="{fam}" font-size="{size}" font-weight="{weight}"{it} '
            f'fill="{fill or self.t["fg"]}" text-anchor="{anchor}">{escape(s)}</text>'
        )

    def chip(self, x, y, key, anchor="start") -> float:
        label, pal = CHIPS[key]
        bg, fg = self.t["chips"][pal]
        w = _w(label, size=11) + 16
        if anchor == "end":
            x -= w
        self.rect(x, y, w, 20, bg, fg, rx=10, sw=1)
        self.text(x + w / 2, y + 14, label, size=11, weight=600, fill=fg, anchor="middle")
        return w

    def chips(self, x, y, keys, gap=6, anchor="start") -> None:
        if anchor == "end":
            for k in reversed(keys):
                x -= self.chip(x, y, k, anchor="end") + gap
        else:
            for k in keys:
                x += self.chip(x, y, k) + gap

    def path(self, d, color=None, dash=None, sw=1.6, marker=True):
        c = color or self.t["arrow"]
        da = f' stroke-dasharray="{dash}"' if dash else ""
        mk = ' marker-end="url(#arrow)"' if marker else ""
        self.add(f'<path d="{d}" fill="none" stroke="{c}" stroke-width="{sw}"{da}{mk}/>')

    def arrow(self, x1, y1, x2, y2, **kw):
        self.path(f"M{x1:.6g},{y1:.6g} L{x2:.6g},{y2:.6g}", **kw)

    def box(self, x, y, w, h, pal, title, lines=()):
        bg, fg = self.t[pal]
        self.rect(x, y, w, h, bg, fg)
        self.text(x + 12, y + 22, title, size=14, weight=600, fill=fg)
        cy = y + 42
        for ln in lines:
            s, kw = (ln, {}) if isinstance(ln, str) else ln
            self.text(
                x + 12,
                cy,
                s,
                size=kw.get("size", 12),
                fill=kw.get("fill", self.t["muted"]),
                mono=kw.get("mono", False),
                weight=kw.get("weight", 400),
            )
            cy += 17

    def render(self) -> str:
        t = self.t
        head = (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{self.w}" height="{self.h}" '
            f'viewBox="0 0 {self.w} {self.h}" role="img" aria-labelledby="title desc">\n'
            f'<title id="title">{escape(self.title)}</title>\n<desc id="desc">{escape(self.desc)}</desc>\n'
            "<defs>"
            '<marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
            f'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="{t["arrow"]}"/></marker>'
            "</defs>\n"
            f'<rect x="0.5" y="0.5" width="{self.w - 1}" height="{self.h - 1}" rx="12" fill="{t["bg"]}" '
            f'stroke="{t["border"]}"/>\n'
        )
        return head + "\n".join(self.parts) + "\n</svg>\n"


# --------------------------------------------------------------------------- big picture
def big_picture(t: dict) -> Svg:
    s = Svg(
        1040,
        640,
        t,
        "How one day of data moves through the pipeline",
        "A seeded Python generator writes one Parquet folder per day. An Apache Airflow DAG runs four tasks per "
        "day: land the raw partition, validate it, run dbt build against DuckDB for that run date, then run data "
        "quality checks. Inside DuckDB, dbt turns raw files into staging views, intermediate models, SCD Type 2 "
        "snapshots and marts. GitHub Actions runs the same build offline on every push.",
    )
    s.text(24, 34, "How one day of data moves through the pipeline", size=18, weight=700)
    s.text(
        24,
        54,
        "Airflow decides when and in what order. dbt decides what the tables look like. DuckDB stores them.",
        size=12,
        fill=t["muted"],
    )

    # Airflow band
    bg, fg = t["airflow"]
    s.rect(20, 70, 1000, 108, bg, fg, rx=10)
    s.chip(34, 82, "airflow")
    s.text(34, 126, "DAG support_daily", size=13, weight=600, fill=fg, mono=True)
    s.text(34, 144, "@daily · catchup=True", size=11, fill=t["muted"], mono=True)
    s.text(34, 160, "max_active_runs=1", size=11, fill=t["muted"], mono=True)
    tasks = [
        (215, 190, "land_raw_partition", "write dt=ds Parquet"),
        (430, 190, "validate_landing", "rows · columns · keys"),
        (645, 190, "dbt_build", "dbt build, run_date = ds"),
        (860, 150, "data_quality", "read-only checks"),
    ]
    for i, (x, w, name, sub) in enumerate(tasks):
        s.rect(x, 104, w, 54, t["bg"], fg, rx=8)
        s.text(x + w / 2, 126, name, size=12.5, weight=600, mono=True, anchor="middle")
        s.text(x + w / 2, 145, sub, size=11, fill=t["muted"], anchor="middle")
        if i < len(tasks) - 1:
            s.arrow(x + w + 2, 131, tasks[i + 1][0] - 3, 131)
    s.text(1006, 94, "one run per logical date (ds)", size=11, fill=t["muted"], anchor="end", italic=True)

    # Source
    s.box(
        20,
        214,
        170,
        196,
        "source",
        "Synthetic source",
        [
            ("generate_data.py", {"mono": True, "fill": t["fg"]}),
            "seeded, so every run",
            "produces identical rows",
            ("built-in mess:", {"fill": t["fg"], "weight": 600}),
            "• ~5% late interactions",
            "• ~1% duplicate rows",
            "• tickets re-sent on change",
        ],
    )
    s.chips(32, 380, ["python", "pandas"])
    s.arrow(192, 300, 212, 300)

    # Raw zone
    s.box(
        215,
        214,
        190,
        196,
        "raw",
        "Raw zone",
        [
            ("data/raw/", {"mono": True, "fill": t["fg"]}),
            ("├ tickets/dt=…/", {"mono": True}),
            ("├ interactions/dt=…/", {"mono": True}),
            ("├ customers/dt=…/", {"mono": True}),
            ("└ agents/dt=…/", {"mono": True}),
            "one folder per day,",
            "overwritten on re-run",
        ],
    )
    s.chip(227, 380, "parquet")
    s.arrow(310, 160, 310, 211, dash="5 4")
    s.arrow(407, 300, 427, 300)

    # Warehouse
    bg, fg = t["warehouse"]
    s.rect(430, 196, 590, 330, bg, fg, rx=10)
    s.text(446, 221, "DuckDB warehouse, built by dbt", size=14, weight=600, fill=fg)
    s.chips(1006, 207, ["duckdb", "dbtduckdb", "dbt"], anchor="end")
    s.arrow(740, 160, 740, 193, dash="5 4")
    s.arrow(935, 160, 935, 193, dash="5 4")

    s.box(446, 240, 140, 56, "seed", "seeds", ["SLA + channel targets"])
    s.box(
        446,
        312,
        140,
        196,
        "staging",
        "staging",
        [
            "views",
            "clean + rename",
            "drop duplicates",
            "keep the latest",
            "version of a ticket",
            "",
            ("4 models", {"fill": t["fg"]}),
        ],
    )
    s.box(
        608,
        240,
        168,
        110,
        "intermediate",
        "intermediate",
        ["views", "SLA targets joined", "handle time per ticket", ("2 models", {"fill": t["fg"]})],
    )
    s.box(
        608,
        366,
        168,
        142,
        "snapshot",
        "snapshots",
        ["history of customers", "and agents", "valid_from / valid_to", ("2 snapshots", {"fill": t["fg"]})],
    )
    s.chip(620, 478, "scd2")
    s.box(
        798,
        240,
        208,
        268,
        "mart",
        "marts",
        [
            ("facts (incremental merge)", {"fill": t["fg"], "weight": 600}),
            ("fct_tickets", {"mono": True}),
            ("fct_interactions", {"mono": True}),
            ("dimensions (Type 2)", {"fill": t["fg"], "weight": 600}),
            ("dim_customers", {"mono": True}),
            ("dim_agents", {"mono": True}),
            ("daily KPIs (incremental)", {"fill": t["fg"], "weight": 600}),
            ("agg_daily_support_kpis", {"mono": True}),
            "",
            "ready for BI / notebooks",
        ],
    )
    s.arrow(588, 268, 605, 268)
    s.arrow(588, 330, 605, 330)
    s.arrow(588, 420, 605, 420)
    s.arrow(778, 295, 795, 295)
    s.arrow(778, 437, 795, 437)

    # CI
    bg, fg = t["ci"]
    s.rect(20, 546, 1000, 76, bg, fg, rx=10, dash="6 4")
    x = 34
    for k in ["gha", "pytest", "ruff"]:
        x += s.chip(x, 558, k) + 6
    s.text(34, 604, "On every push, fully offline:", size=12, weight=600)
    steps = ["ruff lint", "dbt build ×2 (first + incremental)", "pytest (replay = no change)", "Airflow DAG import"]
    x = 236
    for i, st in enumerate(steps):
        w = _w(st, size=12) + 22
        s.rect(x, 586, w, 26, t["bg"], t["border"], rx=6, sw=1)
        s.text(x + w / 2, 603, st, size=12, anchor="middle")
        if i < len(steps) - 1:
            s.arrow(x + w + 2, 599, x + w + 14, 599)
        x += w + 18
    s.text(1006, 572, "no cloud account, no Docker", size=11, fill=t["muted"], anchor="end", italic=True)
    return s


# --------------------------------------------------------------------------- lineage
def lineage(t: dict) -> Svg:
    s = Svg(
        1160,
        480,
        t,
        "dbt lineage: staging to marts",
        "Four staging views read the raw Parquet. Tickets and interactions flow through two intermediate models "
        "into incremental fact tables. Customers and agents go through dbt snapshots into Type 2 dimensions, "
        "which the facts join point-in-time. The daily KPI table is built from both facts and a seed of targets.",
    )
    s.text(24, 34, "dbt lineage: staging → intermediate and snapshots → marts", size=18, weight=700)
    s.text(
        24,
        54,
        "Every box is a file under dbt/. ⟳ marks an incremental model that merges on its key.",
        size=12,
        fill=t["muted"],
    )

    cols = {"stg": (24, 228), "mid": (290, 292), "dim": (614, 150), "fct": (792, 172)}
    rows = {0: 96, 1: 166, 2: 236, 3: 306, 4: 376}
    h = 50
    for key, label, pal in [
        ("stg", "staging (views)", "staging"),
        ("mid", "intermediate · snapshots", "snapshot"),
        ("dim", "Type 2 dimensions", "mart"),
        ("fct", "facts", "mart"),
    ]:
        s.text(cols[key][0], 84, label, size=12, weight=600, fill=t[pal][1])
    s.text(992, 84, "KPIs", size=12, weight=600, fill=t["mart"][1])

    def node(col, row, name, pal, sub):
        x, w = cols[col]
        y = rows[row] + (6 if row else 0)
        bg, fg = t[pal]
        s.rect(x, y, w, h, bg, fg, rx=8, dash="5 3" if pal == "seed" else None)
        s.text(x + 12, y + 21, name, size=13, weight=600, mono=True)
        s.text(x + 12, y + 39, sub, size=11, fill=t["muted"])
        return x, y, w

    st = node("stg", 1, "stg_support__tickets", "staging", "← raw tickets/dt=*")
    si = node("stg", 2, "stg_support__interactions", "staging", "← raw interactions/dt=*")
    sc = node("stg", 3, "stg_support__customers", "staging", "← raw customers/dt=*")
    sa = node("stg", 4, "stg_support__agents", "staging", "← raw agents/dt=*")
    sla = node("stg", 0, "sla_policies", "seed", "seed (CSV)")
    ie = node("mid", 1, "int_tickets__enriched", "intermediate", "SLA targets + durations")
    ir = node("mid", 2, "int_interactions__rollup_by_ticket", "intermediate", "count, handle time, CSAT")
    nc = node("mid", 3, "snap_customers", "snapshot", "SCD2 · timestamp strategy")
    na = node("mid", 4, "snap_agents", "snapshot", "SCD2 · timestamp strategy")
    dc = node("dim", 3, "dim_customers", "mart", "is_current, customer_sk")
    da = node("dim", 4, "dim_agents", "mart", "is_current, agent_sk")
    ft = node("fct", 1, "fct_tickets ⟳", "mart", "merge on ticket_id")
    fi = node("fct", 2, "fct_interactions ⟳", "mart", "merge on interaction_id")
    ct = node("fct", 0, "channel_targets", "seed", "seed (CSV)")
    ag_x, ag_y, ag_w, ag_h = 992, 196, 144, 76
    bg, fg = t["mart"]
    s.rect(ag_x, ag_y, ag_w, ag_h, bg, fg, rx=8)
    s.text(ag_x + 12, ag_y + 22, "agg_daily_", size=13, weight=600, mono=True)
    s.text(ag_x + 12, ag_y + 40, "support_kpis ⟳", size=13, weight=600, mono=True)
    s.text(ag_x + 12, ag_y + 60, "day × channel", size=11, fill=t["muted"])

    def right(n):
        return n[0] + n[2], n[1] + h / 2

    def left(n):
        return n[0], n[1] + h / 2

    def link(a, b, **kw):
        (x1, y1), (x2, y2) = right(a), left(b)
        x1, x2 = x1 + 2, x2 - 3
        mx = (x1 + x2) / 2
        s.path(f"M{x1:.6g},{y1:.6g} C{mx:.6g},{y1:.6g} {mx:.6g},{y2:.6g} {x2:.6g},{y2:.6g}", **kw)

    link(st, ie)
    link(si, ir)
    link(sc, nc)
    link(sa, na)
    link(nc, dc)
    link(na, da)
    link(ie, ft)
    link(sla, ie, dash="4 3")
    # the interaction rollup feeds the enriched tickets (same column, upward)
    cx = ir[0] + ir[2] - 30
    s.arrow(cx, ir[1] - 2, cx, ie[1] + h + 3)
    # stg_support__interactions -> fct_interactions, routed through the gap between rows 1 and 2
    gy = (ie[1] + h + ir[1]) / 2
    x1, y1 = right(si)
    s.path(
        f"M{x1 + 2:.6g},{y1:.6g} L{x1 + 18:.6g},{y1:.6g} L{x1 + 18:.6g},{gy:.6g} L{fi[0] - 24:.6g},{gy:.6g} "
        f"L{fi[0] - 24:.6g},{y1:.6g} L{fi[0] - 3:.6g},{y1:.6g}"
    )
    pit = t["snapshot"][1]
    link(dc, ft, color=pit, dash="6 4")
    link(da, fi, color=pit, dash="6 4")
    s.text(dc[0] + 4, dc[1] - 10, "point-in-time join ↗", size=11, fill=pit, italic=True)
    for n in (ft, fi):
        x1, y1 = right(n)
        y2 = ag_y + ag_h / 2
        s.path(f"M{x1 + 2:.6g},{y1:.6g} C{x1 + 22:.6g},{y1:.6g} {ag_x - 22:.6g},{y2:.6g} {ag_x - 3:.6g},{y2:.6g}")
    x1, y1 = right(ct)
    s.path(
        f"M{x1 + 2:.6g},{y1:.6g} C{ag_x + 70:.6g},{y1:.6g} {ag_x + 70:.6g},{y1:.6g} {ag_x + 70:.6g},{ag_y - 3:.6g}",
        dash="4 3",
    )

    lx = 24
    for pal, label in [
        ("staging", "staging view"),
        ("intermediate", "intermediate view"),
        ("snapshot", "snapshot (SCD2)"),
        ("mart", "mart table"),
        ("seed", "seed CSV"),
    ]:
        bg, fg = t[pal]
        s.rect(lx, 446, 14, 14, bg, fg, rx=3, sw=1.2)
        s.text(lx + 20, 458, label, size=12, fill=t["muted"])
        lx += _w(label, size=12) + 46
    s.path(f"M{lx:.6g},453 L{lx + 30:.6g},453", color=pit, dash="6 4", marker=False)
    s.text(lx + 38, 458, "point-in-time join", size=12, fill=t["muted"])
    return s


# --------------------------------------------------------------------------- SCD2
def scd2(t: dict) -> Svg:
    s = Svg(
        1040,
        600,
        t,
        "SCD Type 2 with dbt snapshots: one real customer",
        "Customer C00038's tier in the daily export is gold from Jan 1 to Jan 4, silver from Jan 5 to Jan 12 and gold "
        "again from Jan 13. The dbt snapshot, run once per day in order, keeps three versions with valid_from and "
        "valid_to. Each ticket joins the version that was valid when the ticket was created, so T0000065 keeps "
        "gold, T0000291 gets silver and T0000720 gets gold.",
    )
    s.text(24, 34, "SCD Type 2 with dbt snapshots, shown on one customer", size=18, weight=700)
    s.text(
        24, 54, "Real output of the 14-day backfill on the synthetic data (customer C00038).", size=12, fill=t["muted"]
    )
    s.chips(1016, 22, ["snapshot", "scd2", "duckdb"], anchor="end")

    s.text(24, 90, "1. The source sends a full customer file every day", size=14, weight=600)
    tiers = ["gold"] * 4 + ["silver"] * 8 + ["gold"] * 2
    x0, cw, y = 136, 63, 104
    s.text(24, y + 24, "tier of C00038", size=12, fill=t["muted"])
    for i, tier in enumerate(tiers):
        bg, fg = t[tier]
        x = x0 + i * cw
        s.rect(x, y, cw - 5, 38, bg, fg, rx=6, sw=1.2)
        s.text(x + (cw - 5) / 2, y + 16, f"Jan {i + 1:02d}", size=11, fill=t["muted"], anchor="middle")
        s.text(x + (cw - 5) / 2, y + 32, tier, size=12, weight=600, fill=fg, anchor="middle")
    for i, when in [(4, "changed 03:00"), (12, "changed 04:37")]:
        x = x0 + i * cw - 2.5
        s.path(f"M{x:.6g},{y - 6:.6g} L{x:.6g},{y + 44:.6g}", color=t["snapshot"][1], dash="3 3", marker=False)
        s.text(x, y + 58, when, size=11, fill=t["snapshot"][1], anchor="middle", italic=True)

    s.arrow(520, 168, 520, 198)
    s.text(
        532,
        188,
        "dbt snapshot, once per day, in date order (strategy: timestamp on updated_at)",
        size=12,
        fill=t["muted"],
    )
    s.text(24, 220, "2. The snapshot keeps every version instead of overwriting it", size=14, weight=600)
    hdr = ["version", "tier", "valid_from", "valid_to", "is_current", "customer_sk"]
    cx = [44, 134, 234, 454, 674, 794]
    bg, fg = t["snapshot"]
    s.rect(24, 232, 992, 150, bg, fg, rx=10)
    s.text(40, 254, "dim_customers  (built from snap_customers)", size=12, weight=600, fill=fg, mono=True)
    for x, hname in zip(cx, hdr, strict=True):
        s.text(x, 278, hname, size=12, weight=600, fill=t["muted"], mono=True)
    versions = [
        ("1", "gold", "1900-01-01 00:00 *", "2026-01-05 03:00", "false", "9ee2b16d…"),
        ("2", "silver", "2026-01-05 03:00", "2026-01-13 04:37", "false", "e9cb17c1…"),
        ("3", "gold", "2026-01-13 04:37", "9999-12-31 00:00", "true", "ab7e820f…"),
    ]
    for ry, row in zip([300, 328, 356], versions, strict=True):
        s.rect(32, ry - 16, 976, 24, t["bg"], t["border"], rx=5, sw=1)
        for x, val in zip(cx, row, strict=True):
            is_tier = val == row[1]
            s.text(
                x,
                ry + 1,
                val,
                size=12,
                mono=True,
                fill=t[row[1]][1] if is_tier else t["fg"],
                weight=700 if is_tier else 400,
            )
    s.text(
        24,
        400,
        "* the first version is opened back to 1900-01-01 so facts older than the first snapshot still find a row.",
        size=11,
        fill=t["muted"],
        italic=True,
    )

    s.text(24, 434, "3. Each ticket joins the version that was valid when it was created", size=14, weight=600)
    s.text(
        24,
        454,
        "customer_id = customer_id and created_at >= valid_from and created_at < valid_to",
        size=12,
        mono=True,
        fill=t["muted"],
    )
    tickets = [
        ("T0000065", "created 2026-01-02 18:49", "gold", 1),
        ("T0000291", "created 2026-01-06 10:39", "silver", 2),
        ("T0000720", "created 2026-01-13 20:39", "gold", 3),
    ]
    bg, fg = t["mart"]
    for i, (tid, created, tier, v) in enumerate(tickets):
        x = 24 + i * 336
        s.rect(x, 472, 320, 70, bg, fg, rx=8)
        s.text(x + 12, 494, f"fct_tickets · {tid}", size=12.5, weight=600, mono=True)
        s.text(x + 308, 494, f"→ version {v}", size=12, weight=600, fill=t["snapshot"][1], anchor="end")
        s.text(x + 12, 513, created, size=12, fill=t["muted"])
        s.text(x + 12, 531, "customer_tier_at_creation =", size=12, fill=t["muted"], mono=True)
        s.text(
            x + 12 + len("customer_tier_at_creation = ") * 7.25,
            531,
            tier,
            size=12,
            weight=700,
            fill=t[tier][1],
            mono=True,
        )
    s.text(
        24,
        574,
        "So reports show the tier a customer had at the time, not the tier they have today. "
        "Filter on is_current for today's view.",
        size=12,
        fill=t["muted"],
    )
    return s


def main() -> None:
    for name, fn in [("big-picture", big_picture), ("lineage", lineage), ("scd2-snapshots", scd2)]:
        for theme, suffix in [("light", ""), ("dark", "-dark")]:
            svg = fn(THEMES[theme]).render()
            (OUT / f"{name}{suffix}.svg").write_text(svg, encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main()
