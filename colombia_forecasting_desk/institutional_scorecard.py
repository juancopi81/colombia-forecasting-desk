"""Offline scorecard for BanRep staff projections of Colombia's December CPI."""
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from statistics import fmean

from .forecast_families import _write
from .institutional_evidence import period_start, records, report_page
from .institutional_view import render_html

BENCHMARKS = ("analysts", "persistence")


def _estimate(value: float | None, actual: float | None) -> dict:
    error = None if value is None or actual is None else round(value - actual, 2)
    return {"pct": value, "error_pp": error, "absolute_error_pp": None if error is None else abs(error)}


def _mae(rows: list[dict], key: str) -> float | None:
    return round(fmean(row[key]["absolute_error_pp"] for row in rows), 3) if rows else None


def _summary(rows: list[dict]) -> dict:
    """Each group contains at most one estimate per target year."""
    result = {"n": len(rows), "mae_pp": _mae(rows, "banrep"),
              "mean_error_pp": round(fmean(r["banrep"]["error_pp"] for r in rows), 3)}
    for name in BENCHMARKS:
        pairs = [r for r in rows if r[name]["pct"] is not None]
        result[name] = {"n": len(pairs), "banrep_mae_pp": _mae(pairs, "banrep"),
                        "benchmark_mae_pp": _mae(pairs, name)}
    return result


def build_institutional_scorecard(root: Path, *, as_of: str) -> dict:
    cutoff = date.fromisoformat(as_of)
    evidence = {key: row for key, row in records(root).items()
                if date.fromisoformat(row["recorded_on"]) <= cutoff}
    editions = sorted(p for kind, p in evidence if kind == "ipm")
    rows, notices, previous = [], [], {}
    for edition in editions:
        start = period_start(edition)
        report = evidence["ipm", edition]
        issued = report["source_date"]
        prior_month = (start - timedelta(days=1)).isoformat()[:7]
        survey = evidence.get(("eme", edition))
        persistence = evidence.get(("ipc", prior_month))
        if not survey or survey["source_date"] > issued:
            notices.append(f"{edition} has no verified matching analyst workbook.")
            survey = None
        if not persistence or persistence["source_date"] > issued:
            notices.append(f"{edition} lacks verified first-release CPI for {prior_month}.")
            persistence = None
        for year, value in sorted(report["values"].items()):
            target = f"{year}-12"
            end = date.fromisoformat(target + "-31")
            outcome = evidence.get(("ipc", target))
            actual = outcome["values"][target] if outcome else None
            last = previous.get(target)
            rows.append({
                "edition": edition, "published": issued, "recorded_on": report["recorded_on"],
                "target": target, "months_ahead": 12 * (end.year - start.year) + 12 - start.month,
                "days_from_publication": (end - date.fromisoformat(issued)).days,
                "historical": report["recorded_on"] > end.isoformat(),
                "banrep": _estimate(value, actual),
                "previous_edition": last[0] if last else None,
                "revision_pp": round(value - last[1], 2) if last else None,
                "analysts": _estimate(survey["values"][year] if survey else None, actual),
                "persistence": _estimate(persistence["values"][prior_month] if persistence else None, actual),
                "persistence_period": prior_month, "actual_pct": actual,
                "released": outcome["source_date"] if outcome else None,
                "status": "scored" if outcome else "awaiting_evidence" if cutoff > end else "open",
            })
            previous[target] = (edition, value)

    if editions:
        for year in range(int(editions[0][:4]), cutoff.year + 1):
            for month in (1, 4, 7, 10):
                expected = f"{year}-{month:02d}"
                if editions[0] <= expected and date(year, month + 1, 8) <= cutoff and expected not in editions:
                    notices.append(f"Check the {expected} IPM edition and its benchmarks.")
    for target in sorted({r["target"] for r in rows if r["status"] == "awaiting_evidence"}):
        notices.append(f"Check DANE's original {target} CPI bulletin. No score yet.")

    scored = [r for r in rows if r["status"] == "scored"]
    groups = [
        {"months_ahead": lead, "historical": historical,
         **_summary([r for r in scored if (r["months_ahead"], r["historical"]) == (lead, historical)])}
        for lead, historical in sorted({(r["months_ahead"], r["historical"]) for r in scored})
    ]
    return {
        "schema_version": "institutional_scorecard.v1", "as_of": cutoff.isoformat(),
        "series": "Colombia national headline IPC, December year over year",
        "institution": "Banco de la República technical staff",
        "editions": len(editions), "scored": len(scored), "pending": len(rows) - len(scored),
        "distinct_outcomes": len({r["target"] for r in scored}),
        "by_horizon": groups, "forecasts": rows, "notices": notices,
        "sources": {f"{kind}:{period}": evidence[kind, period] for kind, period in sorted(evidence)},
    }


def _fmt(value: float | None, signed: bool = False) -> str:
    if value is None:
        return "—"
    return f"{value:+.2f}" if signed and value else f"{value:.2f}"


def render_institutional_scorecard(card: dict) -> str:
    rows = card["forecasts"]
    sources = card["sources"]
    lines = [
        "# Colombia · December inflation forecasts", "",
        f"**{card['as_of']}** · {card['editions']} quarterly reports · {card['pending']} pending estimates "
        f"· {card['scored']} scored estimates · {card['distinct_outcomes']} distinct December "
        f"{'outcome' if card['distinct_outcomes'] == 1 else 'outcomes'}", "",
        "Banco de la República staff forecast of annual headline inflation, compared with the "
        "same edition month's analyst mean and the prior month's unchanged annual CPI. "
        "The survey closes earlier. The comparisons use different information dates.", "",
        "Values are percentages. Revisions compare consecutive available forecasts for the same December. "
        "Errors equal forecast minus DANE's first release, in percentage points. A positive error is an overestimate.", "",
    ]
    for target in sorted({r["target"] for r in rows}, reverse=True):
        group = [r for r in rows if r["target"] == target]
        latest = group[-1]
        lines.extend([f"## December {target[:4]}", ""])
        if latest["released"]:
            release = sources["ipc:" + target]
            lines.append(f"[DANE reported {_fmt(latest['actual_pct'])}%]({release['url']}) "
                         f"on {latest['released']}.")
        else:
            lines.append(f"Latest staff projection **{_fmt(latest['banrep']['pct'])}%** · "
                         + ("Awaiting the original bulletin." if latest["status"] == "awaiting_evidence"
                            else "Target still open."))
        lines.extend(["", "| Report | Published | Staff | Revision | Analyst mean | Unchanged CPI | Staff error |",
                      "|---|---|---:|---:|---:|---:|---:|"])
        for r in group:
            edition = r["edition"]
            label = f"[{edition}]({report_page(edition)})" + (" †" if r["historical"] else "")
            lines.append(f"| {label} | {r['published']} | {_fmt(r['banrep']['pct'])} | "
                         f"{_fmt(r['revision_pp'], True)} | {_fmt(r['analysts']['pct'])} | "
                         f"{_fmt(r['persistence']['pct'])} | {_fmt(r['banrep']['error_pp'], True)} |")
        lines.append("")
    lines.extend(["## Accuracy at matching horizons", "",
                  "† Historical estimates entered after the target year ended. Multiple editions for one December "
                  "share a single outcome. Each comparison uses only matched observations. "
                  "Lower mean absolute error (MAE) is better.", ""])
    if card["by_horizon"]:
        lines.extend(["| Months from edition to December | Staff MAE (n) | Staff / analysts MAE (pairs) | Staff / unchanged MAE (pairs) |",
                      "|---:|---:|---:|---:|"])
        for group in card["by_horizon"]:
            cells = []
            for name in BENCHMARKS:
                pair = group[name]
                cells.append(f"{_fmt(pair['banrep_mae_pp'])} / {_fmt(pair['benchmark_mae_pp'])} ({pair['n']})")
            lines.append(f"| {group['months_ahead']}{' †' if group['historical'] else ''} | "
                         f"{_fmt(group['mae_pp'])} ({group['n']}) | " + " | ".join(cells) + " |")
    else:
        lines.append("No verified outcomes yet.")
    if card["notices"]:
        lines.extend(["", "## Evidence to check", ""] + [f"- {n}" for n in card["notices"]])
    lines.extend(["", "## Source files", "",
                  "| Edition | Staff workbook | Survey fieldwork ended | Prior CPI |", "|---|---|---|---|"])
    for r in rows:
        edition = r["edition"]
        if edition[:4] != r["target"][:4]:
            continue
        ipm = sources["ipm:" + edition]
        survey = sources.get("eme:" + edition)
        base = sources.get("ipc:" + r["persistence_period"])
        eme = f"[{survey['fieldwork_end']}]({survey['url']})" if survey else "—"
        prior = f"[{base['period']}]({base['url']})" if base else "—"
        lines.append(f"| {edition} | [Annual table]({ipm['url']}) | {eme} | {prior} |")
    return "\n".join(lines) + "\n"


def write_institutional_scorecard(root: Path, *, as_of: str) -> dict:
    card = build_institutional_scorecard(root, as_of=as_of)
    target = root / "forecasts"
    text = render_institutional_scorecard(card)
    html = render_html(card)
    _write(target / "institutional_scorecard.json", card)
    (target / "institutional_scorecard.md").write_text(text, encoding="utf-8")
    (target / "institutional_scorecard.html").write_text(html, encoding="utf-8")
    return card
