"""Draw the docs diagrams that change with the code, as SVG, in the house style.

    uv run python docs/images/diagrams.py

Each diagram is plain data below (boxes, groups, arrows), so a change to the pipeline is a change
here and a rerun, not a redraw. The other diagrams in this folder are images that don't track code.
"""

from __future__ import annotations

from dataclasses import dataclass
from html import escape
from itertools import pairwise
from pathlib import Path

HERE = Path(__file__).parent
FONT = "'Segoe UI', 'Helvetica Neue', Arial, sans-serif"
BG = "#F4F6FB"

# Colour roles: stroke / fill / text.
STYLES = {
    "blue": ("#2563C9", "#FFFFFF", "#2563C9"),
    "blue_soft": ("#2563C9", "#E9F0FD", "#2563C9"),
    "purple": ("#6B46C9", "#FFFFFF", "#6B46C9"),
    "purple_solid": ("#6B46C9", "#6B46C9", "#FFFFFF"),
    "teal": ("#0E7C6B", "#FFFFFF", "#0E7C6B"),
    "teal_soft": ("#0E7C6B", "#E3F5EF", "#0E7C6B"),
    "bronze": ("#A0583A", "#FDEEE4", "#A0583A"),
    "gold": ("#A0700F", "#FFF3DC", "#A0700F"),
    "red": ("#C0283F", "#FCEBEE", "#C0283F"),
    "grey": ("#CDD5E5", "#FFFFFF", "#13203D"),
}
GROUPS = {
    "blue": ("#CDD5E5", "#E9F0FD", "#2563C9"),
    "purple": ("#6B46C9", "#EFEAFB", "#6B46C9"),
    "teal": ("#A9D8CB", "#E3F5EF", "#0E7C6B"),
    "plain": ("#CDD5E5", "#FFFFFF", "#13203D"),
}
ARROWS = {"blue": "#2563C9", "purple": "#6B46C9", "grey": "#6F7C99", "teal": "#0E7C6B"}


@dataclass
class Box:
    x: float
    y: float
    w: float
    h: float
    label: str
    style: str = "blue"
    sub: str = ""

    @property
    def left(self):
        return (self.x, self.y + self.h / 2)

    @property
    def right(self):
        return (self.x + self.w, self.y + self.h / 2)

    @property
    def top(self):
        return (self.x + self.w / 2, self.y)

    @property
    def bottom(self):
        return (self.x + self.w / 2, self.y + self.h)


def text(x, y, value, size, colour, weight=600, anchor="middle"):
    return (
        f'<text x="{x:.0f}" y="{y:.0f}" font-family="{FONT}" font-size="{size}" font-weight="{weight}" '
        f'fill="{colour}" text-anchor="{anchor}" dominant-baseline="middle">{escape(value)}</text>'
    )


def rect(b: Box, fill: str, stroke: str) -> str:
    return (
        f'<rect x="{b.x}" y="{b.y}" width="{b.w}" height="{b.h}" rx="18" '
        f'fill="{fill}" stroke="{stroke}" stroke-width="2.5"/>'
    )


def box(b: Box) -> str:
    stroke, fill, ink = STYLES[b.style]
    parts = [rect(b, fill, stroke)]
    if b.sub:
        parts.append(text(b.x + b.w / 2, b.y + b.h / 2 - 15, b.label, 26, ink, 700))
        parts.append(text(b.x + b.w / 2, b.y + b.h / 2 + 20, b.sub, 19, "#5B6785" if fill != ink else ink, 400))
    else:
        parts.append(text(b.x + b.w / 2, b.y + b.h / 2, b.label, 26, ink, 700))
    return "\n".join(parts)


def group(x, y, w, h, title, style="blue", title_size=28):
    stroke, fill, ink = GROUPS[style]
    return (
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="24" fill="{fill}" stroke="{stroke}" stroke-width="2"/>\n'
        + text(x + w / 2, y + 42, title, title_size, ink, 700)
    )


def arrow(points, colour="grey", label="", dashed=False):
    c = ARROWS[colour]
    path = " ".join(f"{'M' if i == 0 else 'L'}{x:.0f},{y:.0f}" for i, (x, y) in enumerate(points))
    dash = ' stroke-dasharray="8 6"' if dashed else ""
    out = f'<path d="{path}" fill="none" stroke="{c}" stroke-width="2.5"{dash} marker-end="url(#head-{colour})"/>'
    if label:
        (x1, y1), (x2, y2) = points[-2], points[-1]
        out += "\n" + text((x1 + x2) / 2, min(y1, y2) - 14, label, 15, c, 500)
    return out


def svg(width, height, body: list[str], caption: str, top: int = 0) -> str:
    """`top` crops empty space above the drawing: the view starts there."""
    markers = "".join(
        f'<marker id="head-{name}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" '
        f'orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="{c}"/></marker>'
        for name, c in ARROWS.items()
    )
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 {top} {width} {height}" width="{width}" height="{height}" '
        f'role="img" aria-label="{escape(caption)}">\n<title>{escape(caption)}</title>\n<defs>{markers}</defs>\n'
        f'<rect y="{top}" width="{width}" height="{height}" fill="{BG}"/>\n' + "\n".join(body) + "\n</svg>\n"
    )


def h(a: Box, b: Box, colour="grey", label=""):
    return arrow([a.right, b.left], colour, label)


# --- 02: one pipeline, many feeds -----------------------------------------------------------------
def pipeline() -> str:
    feeds = [
        Box(40, 110 + i * 150, 230, 90, name, "grey")
        for i, name in enumerate(["orders.yml", "sap.yml", "postgres.yml"])
    ]
    feed = Box(330, 275, 120, 70, "feed", "blue_soft")
    land = Box(560, 260, 200, 100, "Land batch", "blue")
    load = Box(840, 260, 200, 100, "Load bronze", "blue")
    apply_ = Box(1120, 260, 200, 100, "Apply records", "teal")
    dbt = Box(1400, 260, 200, 100, "Transform dbt", "purple_solid")
    reconcile = Box(1120, 470, 200, 90, "Reconcile", "teal_soft")
    body = [group(510, 130, 1130, 470, "pl_ingest_feed")]
    body += [box(b) for b in (*feeds, feed, land, load, apply_, dbt, reconcile)]
    for f in feeds:
        body.append(arrow([f.right, (300, f.right[1]), (300, 310), feed.left], "blue"))
    body += [
        arrow([feed.right, land.left], "blue"),
        h(land, load, "grey", "new batch?"),
        h(load, apply_, "grey"),
        h(apply_, dbt, "purple"),
        arrow([land.bottom, (660, 515), reconcile.left], "teal", dashed=True),
        text(890, 540, "every run, if the feed reconciles", 17, "#0E7C6B", 500),
        text(1220, 385, "feeds with an apply section", 16, "#5B6785", 400),
        text(840, 680, "Add a source = add a file", 34, "#13203D", 700),
    ]
    return svg(
        1680,
        660,
        body,
        "One pipeline for every feed: land, load to bronze, apply records, run dbt; reconcile when configured",
        top=80,
    )


# --- 05: deploy flow ------------------------------------------------------------------------------
def deploy() -> str:
    commit = Box(30, 330, 150, 100, "Commit", "blue")
    checks = Box(225, 290, 190, 180, "Checks", "grey", "")
    doctor = Box(500, 330, 160, 100, "Doctor", "teal")
    plan = Box(700, 330, 160, 100, "Plan", "teal")
    dep = Box(930, 310, 170, 140, "Deploy", "purple_solid")
    ws = Box(1150, 330, 200, 100, "Fabric", "blue", "workspace")
    verify = Box(1400, 310, 170, 140, "Verify", "teal", "integration test")
    body = [
        group(470, 250, 420, 260, "read-only", "teal", 22),
        box(commit),
        rect(checks, "#FFFFFF", "#2563C9"),
        text(320, 325, "Checks", 26, "#13203D", 700),
        text(320, 370, "lint, types, tests", 18, "#5B6785", 400),
        text(320, 400, "Spark on Delta", 18, "#5B6785", 400),
        text(320, 430, "repository rules", 18, "#5B6785", 400),
        *[box(b) for b in (doctor, plan, dep, ws, verify)],
        h(commit, checks),
        h(checks, doctor),
        h(doctor, plan),
        h(plan, dep, "purple"),
        h(dep, ws),
        h(ws, verify),
        text(1015, 500, "GitHub Actions, OIDC", 18, "#6B46C9", 500),
        text(1015, 525, "no stored secret", 18, "#6B46C9", 500),
        text(1485, 500, "reads the tables back", 18, "#0E7C6B", 500),
        text(1485, 525, "from OneLake", 18, "#0E7C6B", 500),
    ]
    return svg(
        1600,
        380,
        body,
        "From commit to verified deployment: checks, read-only doctor and plan, deploy, integration test",
        top=200,
    )


# --- 06: medallion layers -------------------------------------------------------------------------
def layers() -> str:
    landing = Box(70, 300, 200, 130, "Landing", "blue", "raw files")
    bronze = Box(320, 300, 210, 130, "Bronze", "bronze", "every delivery")
    current = Box(580, 230, 230, 120, "Current state", "teal", "one row per key")
    history = Box(580, 380, 230, 120, "History", "teal", "SCD2 versions")
    tests = Box(915, 325, 120, 80, "Tests", "teal_soft")
    silver = Box(1090, 300, 200, 130, "Silver", "purple", "staged, typed")
    gold = Box(1340, 300, 200, 130, "Gold", "gold", "business ready")
    body = [
        group(40, 150, 810, 420, "Ingestion library"),
        group(880, 150, 690, 420, "dbt", "purple", 34),
        *[box(b) for b in (landing, bronze, current, history, tests, silver, gold)],
        h(landing, bronze, "blue"),
        arrow([bronze.right, (555, 365), (555, 290), current.left], "teal"),
        text(695, 530, "match · compare · apply", 19, "#0E7C6B", 600),
        arrow([bronze.right, (555, 365), (555, 440), history.left], "teal"),
        arrow([current.right, (870, 290), (870, 365), tests.left], "blue"),
        arrow([history.right, (870, 440), (870, 365), tests.left], "blue"),
        h(tests, silver, "purple"),
        h(silver, gold, "purple"),
        text(805, 640, "Bronze never changes; append-only feeds go straight from bronze to dbt", 20, "#5B6785", 400),
    ]
    return svg(
        1600,
        580,
        body,
        "Landing, bronze and the current-state or history tables come from the ingestion library; "
        "dbt builds tested silver and gold",
        top=110,
    )


# --- 09: record handling --------------------------------------------------------------------------
def record_handling() -> str:
    contract = Box(560, 70, 480, 100, "Source contract", "grey", "complete or partial · version order · deletes")
    steps = [
        Box(40, 300, 330, 130, "Extract", "blue", "snapshot · watermark · range"),
        Box(430, 300, 330, 130, "Match", "blue", "business key · duplicates"),
        Box(820, 300, 330, 130, "Compare", "blue", "row hash · columns"),
        Box(1210, 300, 350, 130, "Apply", "teal", "upsert · SCD2 · range replace"),
    ]
    questions = [
        "What to retrieve?",
        "Which records are the same?",
        "Which ones changed?",
        "How does the target reflect them?",
    ]
    body = [box(contract), *[box(s) for s in steps]]
    for s, q in zip(steps, questions, strict=True):
        body.append(text(s.x + s.w / 2, 470, q, 20, "#5B6785", 400))
    for a, b in pairwise(steps):
        body.append(h(a, b, "blue"))
    body += [
        arrow([contract.bottom, (800, 240), (205, 240), steps[0].top], "grey", dashed=True),
        arrow([(800, 240), (1385, 240), steps[3].top], "grey", dashed=True),
        text(815, 212, "deletes and ordering rely on what the source promises", 18, "#5B6785", 500, "start"),
        box(Box(1210, 540, 350, 90, "Reconcile", "teal_soft", "keys and counts against the source")),
        arrow([(1225, 430), (1225, 540)], "teal", dashed=True),
        box(Box(430, 540, 330, 90, "Quarantine", "red", "rows that break the key rules")),
        arrow([(445, 430), (445, 540)], "grey", dashed=True),
    ]
    return svg(
        1600,
        640,
        body,
        "Four separate decisions: extract, match, compare and apply, governed by the source contract",
        top=40,
    )


DIAGRAMS = {
    "02-one-pipeline-many-feeds.svg": pipeline,
    "05-deploy-flow.svg": deploy,
    "06-medallion-layers.svg": layers,
    "09-record-handling.svg": record_handling,
}

if __name__ == "__main__":
    for name, draw in DIAGRAMS.items():
        (HERE / name).write_text(draw(), encoding="utf-8")
    print(f"drew {len(DIAGRAMS)} diagrams")
