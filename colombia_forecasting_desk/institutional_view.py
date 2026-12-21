"""Self-contained, offline view of the same dated point estimates as the text report."""
from __future__ import annotations

from html import escape
from math import ceil, floor

from .institutional_evidence import period_start, report_page


def _number(value, suffix="%", *, signed=False):
    if value is None:
        return "—"
    return (f"{value:+.2f}" if signed and value else f"{value:.2f}") + suffix


def _chart(rows: list[dict], *, narrow: bool = False) -> str:
    series = (("persistence", "#667587"), ("analysts", "#047568"), ("banrep", "#bd4825"))
    actual = rows[-1]["actual_pct"]
    values = [r[key]["pct"] for r in rows for key, _ in series if r[key]["pct"] is not None]
    if actual is not None:
        values.append(actual)
    bottom, top = floor(min(values) - .15), ceil(max(values) + .15)
    step = max(1, ceil((top - bottom) / 5))
    top = bottom + step * ceil((top - bottom) / step)

    def y(value):
        return round(20 + 208 * (top - value) / (top - bottom), 2)

    width = 360 if narrow else 880
    layout = "narrow" if narrow else "wide"
    parts = [f'<svg class="{layout}" role="img" aria-label="December inflation by edition. '
             f'Values follow in the table." viewBox="0 0 {width} 276">']
    for tick in range(bottom, top + 1, step):
        parts.append(f'<path d="M36 {y(tick)}H{width - 10}" stroke="#e4e8ea"/>'
                     f'<text x="29" y="{y(tick) + 5}" text-anchor="end">{tick}%</text>')
    if actual is not None:
        parts.append(f'<path d="M36 {y(actual)}H{width - 10}" stroke="#18293b" stroke-width="2" stroke-dasharray="7 5"/>')
    first, last = rows[0]["months_ahead"], rows[-1]["months_ahead"]
    xs = [round(50 + (width - 78) * (first - r["months_ahead"]) / (first - last), 2)
          if first != last else width // 2 for r in rows]
    for x, r in zip(xs, rows):
        period = period_start(r["edition"])
        label = {1: "Jan", 4: "Apr", 7: "Jul", 10: "Oct"}[period.month]
        year = f"’{period.year % 100:02d}"
        label += f'<tspan x="{x}" dy="16">{year}</tspan>' if narrow else f" {year}"
        parts.append(f'<text x="{x}" y="255" text-anchor="middle">{label}</text>')
    for key, color in series:
        previous = None
        for x, row in zip(xs, rows):
            value = row[key]["pct"]
            if value is None:
                previous = None
                continue
            if previous and previous[2] - row["months_ahead"] == 3:
                dash = ' stroke-dasharray="3 4"' if key == "persistence" else ""
                width = 3.5 if key == "banrep" else 2
                parts.append(f'<path d="M{previous[0]} {previous[1]}L{x} {y(value)}" stroke="{color}" '
                             f'stroke-width="{width}"{dash}/>')
            previous = (x, y(value), row["months_ahead"])
        for x, row in zip(xs, rows):
            value = row[key]["pct"]
            if value is None:
                continue
            marker = (f'<rect x="{x - 4}" y="{y(value) - 4}" width="8" height="8" fill="{color}"/>'
                      if key == "analysts" else
                      f'<circle cx="{x}" cy="{y(value)}" r="5" stroke="{color}" stroke-width="2" '
                      f'fill="{color if key == "banrep" else "white"}"/>')
            parts.append(f'<g><title>{row["edition"]} · {key.title()} {_number(value)}</title>{marker}</g>')
    return "".join(parts) + "</svg>"


def _panel(rows: list[dict], sources: dict, active: bool) -> str:
    latest = rows[-1]
    target = latest["target"]
    year = target[:4]
    actual = latest["actual_pct"]
    status = "Awaiting DANE" if latest["status"] == "awaiting_evidence" else "Open"
    if actual is not None:
        status = f'<a href="{sources["ipc:" + target]["url"]}">DANE {_number(actual)}</a>'
    body = []
    for r in reversed(rows):
        edition = r["edition"]
        cells = []
        for key, source in (("banrep", "ipm:" + edition), ("analysts", "eme:" + edition),
                            ("persistence", "ipc:" + r["persistence_period"])):
            label = _number(r[key]["pct"])
            if source in sources:
                label = f'<a href="{sources[source]["url"]}">{label}</a>'
            cells.append(f"<td>{label}</td>")
        body.append(f'<tr><th><a href="{report_page(edition)}">{edition}</a>{" †" if r["historical"] else ""}</th>'
                    f'<td>{r["published"]}</td>{cells[0]}<td>{_number(r["revision_pp"], "", signed=True)}</td>'
                    f'{cells[1]}{cells[2]}<td>{_number(r["banrep"]["error_pp"], "", signed=True)}</td></tr>')
    legend = '<span>– – DANE outcome</span>' if actual is not None else ''
    return f"""<section id="y{year}" {'' if active else 'hidden'}>
    <div class="row"><h2>December {year}</h2><strong>{status}</strong></div>
    <div class="metrics">
    <div>Latest staff forecast<b>{_number(latest['banrep']['pct'])}</b></div>
    <div>Revision<b>{_number(latest['revision_pp'], ' pp', signed=True)}</b></div>
    <div>Analyst mean<b>{_number(latest['analysts']['pct'])}</b></div>
    <div>Unchanged CPI<b>{_number(latest['persistence']['pct'])}</b></div></div>
    <div class="legend"><span style="color:#bd4825">● BanRep staff</span>
    <span style="color:#047568">■ Analyst mean</span><span>○ Unchanged CPI</span>{legend}</div>
    {_chart(rows)}{_chart(rows, narrow=True)}
    <div class="scroll"><table><thead><tr><th>Edition</th><th>Published</th><th>Staff</th>
    <th>Change (pp)</th><th>Analysts</th><th>Unchanged</th><th>Error (pp)</th></tr></thead>
    <tbody>{''.join(body)}</tbody></table></div></section>"""


def _accuracy(card: dict) -> str:
    if not card["by_horizon"]:
        return ""
    rows = []
    for group in card["by_horizon"]:
        cells = []
        for name in ("analysts", "persistence"):
            pair = group[name]
            staff = _number(pair["banrep_mae_pp"], "")
            base = _number(pair["benchmark_mae_pp"], "")
            cells.append(f'<td>{staff} / {base} ({pair["n"]})</td>')
        rows.append(f'<tr><th>{group["months_ahead"]}{" †" if group["historical"] else ""}</th>'
                    + "".join(cells) + "</tr>")
    outcomes = "outcome" if card["distinct_outcomes"] == 1 else "outcomes"
    return f"""<details><summary>Accuracy by horizon · {card['scored']} estimates across
    {card['distinct_outcomes']} December {outcomes}</summary>
    <p>Mean absolute error in percentage points. Each pair uses the same targets and edition months.
    Counts in parentheses. Lower is better.</p>
    <div class="scroll"><table><thead><tr><th>Months ahead</th><th>Staff / analysts</th>
    <th>Staff / unchanged CPI</th></tr></thead><tbody>{''.join(rows)}</tbody></table></div></details>"""


def render_html(card: dict) -> str:
    rows = card["forecasts"]
    years = sorted({r["target"][:4] for r in rows})
    active = next((r["target"][:4] for r in rows if r["status"] != "scored"), years[-1] if years else None)
    buttons = "".join(f'<button aria-controls="y{year}" aria-pressed="{str(active == year).lower()}">'
                      f'{year}</button>' for year in years)
    panels = "".join(_panel([r for r in rows if r["target"][:4] == year], card["sources"], year == active)
                     for year in years)
    notes = "".join(f"<li>{escape(n)}</li>" for n in card["notices"])
    return f"""<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>December inflation · Colombia Forecasting Desk</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;background:#f4f5f2;color:#192c3d;font:15px/1.5 system-ui,sans-serif}}
main{{max-width:1040px;padding:35px 24px;margin:auto}}.row,.legend,.metrics{{display:flex;align-items:center;gap:18px;flex-wrap:wrap}}
.row{{justify-content:space-between}}header{{border-top:4px solid #192c3d;padding-top:12px;font-weight:650}}
h1,h2{{font-family:Georgia,serif;font-weight:normal;margin:0}}h1{{font-size:clamp(32px,5vw,48px);line-height:1.2}}
h2{{font-size:28px}}p,footer,.metrics,.legend{{color:#506171}}.intro{{margin:28px 0 20px}}p{{margin:6px 0}}
button{{background:white;border:1px solid #becacb;font:inherit;padding:6px 14px;color:inherit;cursor:pointer}}
button:first-child{{border-radius:6px 0 0 6px}}button:last-child{{border-radius:0 6px 6px 0}}
button[aria-pressed=true]{{background:#192c3d;color:white;border-color:#192c3d}}button:hover{{text-decoration:underline}}
section{{padding:22px 30px;background:white;border:1px solid #dde3e2;border-radius:10px}}
strong{{border-radius:5px;padding:4px 12px;color:#075e57;background:#e9f5f1}}
.metrics{{margin:18px 0 24px;display:grid;grid-template-columns:repeat(4,1fr)}}
b{{display:block;color:#192c3d;font-size:26px}}.metrics div:first-child b{{color:#bd4825}}
.legend,footer,.metrics,table{{font-size:14px}}.legend{{font-weight:600;gap:14px}}svg{{width:100%}}
.narrow{{display:none}}details{{margin-top:18px}}summary{{font-weight:600;cursor:pointer}}
svg text{{font:14px system-ui;fill:#506171}}.scroll{{overflow-x:auto}}table{{width:100%;text-align:right;border-collapse:collapse;margin-top:10px}}
td,th{{padding:8px;white-space:nowrap;border-top:1px solid #e5e8e8}}th:first-child{{text-align:left}}
th{{font-weight:600}}a{{color:inherit;text-decoration-color:#9aafb6;text-underline-offset:3px}}a:hover{{color:#ba421c}}
body{{font-variant-numeric:tabular-nums}}footer{{margin-top:20px}}footer a{{color:#045d54}}
@media(max-width:680px){{main{{padding:18px 12px}}section{{padding:16px}}.metrics{{grid-template-columns:1fr 1fr}}
.wide{{display:none}}.narrow{{display:block}}section td,section th{{padding:6px}}
section th:first-child{{position:sticky;left:0;background:white}}
section .scroll:before{{content:"Scroll table sideways for comparisons";font-size:12px;color:#506171}}}}
</style>
<main><header class="row">Colombia Forecasting Desk <span>As of {card['as_of']}</span></header>
<div class="row intro"><div><h1>December inflation</h1><p>Annual change in Colombia’s national consumer price index</p></div>
<nav aria-label="Target December">{buttons}</nav></div>
{panels or '<p>No editions recorded by this cutoff.</p>'}
{_accuracy(card)}
<footer><p>Forecasts refer to the same December. The survey closed before the staff report.
Unchanged CPI carries forward annual inflation from the month before the edition.
Changes and staff errors are in percentage points. Positive error means the forecast was too high.</p>
<p>† Entered after year-end. Estimates for the same year share an outcome.
Open a linked value to see its source.</p>
<p><a href="institutional_scorecard.md">Text report</a> · <a href="institutional_scorecard.json">Source data</a></p>
<ul>{notes}</ul></footer></main>
<script>
for(const button of document.querySelectorAll('button')) button.onclick = () => {{
  for(const b of document.querySelectorAll('button')) b.setAttribute('aria-pressed', b === button);
  for(const panel of document.querySelectorAll('section')) panel.hidden = panel.id !== button.getAttribute('aria-controls');
}};
</script></html>
"""
