"""Lays out a DAG as an SVG: one column per level, arrows from each task to its downstreams."""

from html import escape

COLORS = {
    "success": "#12a150",
    "failed": "#c4321f",
    "upstream_failed": "#e8a200",
    "running": "#2563eb",
    "queued": "#8b5cf6",
    "pending": "#98a2b3",
    None: "#d0d5dd",
}
W, H, GAP_X, GAP_Y = 170, 34, 70, 14


def svg(tasks: list[dict], states: dict[str, str] | None = None) -> str:
    states = states or {}
    cols: dict[int, list[dict]] = {}
    for t in tasks:
        cols.setdefault(t["level"], []).append(t)
    pos = {}
    for lv, items in cols.items():
        for i, t in enumerate(items):
            pos[t["id"]] = (lv * (W + GAP_X) + 10, i * (H + GAP_Y) + 10)
    width = (max(cols) + 1) * (W + GAP_X) - GAP_X + 20
    height = max(len(v) for v in cols.values()) * (H + GAP_Y) - GAP_Y + 20
    parts = [
        f'<svg class="dag" viewBox="0 0 {width} {height}" width="{width}" height="{height}" '
        f'role="img" aria-label="Task graph">',
        '<defs><marker id="arrow" viewBox="0 0 10 10" refX="10" refY="5" markerWidth="7" markerHeight="7" '
        'orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="#98a2b3"/></marker></defs>',
    ]
    for t in tasks:
        x2, y2 = pos[t["id"]]
        for u in t["upstream"]:
            x1, y1 = pos[u]
            parts.append(
                f'<path d="M{x1 + W},{y1 + H / 2} C{x1 + W + GAP_X / 2},{y1 + H / 2} '
                f'{x2 - GAP_X / 2},{y2 + H / 2} {x2},{y2 + H / 2}" fill="none" stroke="#98a2b3" '
                f'stroke-width="1.3" marker-end="url(#arrow)"/>'
            )
    for t in tasks:
        x, y = pos[t["id"]]
        st = states.get(t["id"])
        c = COLORS.get(st, COLORS[None])
        label = escape(t["id"])
        title = escape(f"{t['id']}: {st or 'not started'}")
        parts.append(
            f'<g><title>{title}</title><rect x="{x}" y="{y}" width="{W}" height="{H}" rx="6" '
            f'fill="#fff" stroke="{c}" stroke-width="2"/><rect x="{x}" y="{y}" width="7" height="{H}" '
            f'rx="3" fill="{c}"/><text x="{x + 16}" y="{y + H / 2 + 4.5}" font-size="13">{label}</text></g>'
        )
    parts.append("</svg>")
    return "".join(parts)
