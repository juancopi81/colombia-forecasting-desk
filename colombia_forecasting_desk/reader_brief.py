"""Validated, deterministic reader-facing daily briefs. No network or LLM work."""
from __future__ import annotations

import html
import re
from typing import Any, Iterable
from urllib.parse import quote

from .plain_language import markdown_prose, record_check_label, validate_plain_text, word_count
from .schemas._common import iso_date, probability
from .schemas.family_forecast_slots import validate as validate_slots
from .schemas.reader_brief import validate as validate_schema
from .shadow_forecasts import forecast_event_key
from .brief_charts import chart_html, chart_markdown, selected_chart, validate_chart_decision

_BLANKET_FORECAST_CLAIM = re.compile(
    r"\b(?:blocked|prevented|ruled out|missed)\s+"
    r"(?:(?:any|new|all|further|our)\s+)*(?:forecasts?|calls?|forecasting)\b",
    re.IGNORECASE,
)


def _text(value: str) -> str:
    return " ".join(value.split())


def _md(value: str) -> str:
    escaped = markdown_prose(value)
    # Parentheses and plus signs are ordinary prose except in leading list markers.
    escaped = re.sub(r"^\+(?=\s|$)", r"\\+", escaped)
    return re.sub(r"^(\d{1,9})\)(?=\s|$)", r"\1\\)", escaped)


def _percent(value: float) -> str:
    return f"{value * 100:g}%"


def coverage_note_for_run(art: dict[str, Any]) -> str:
    """Describe only the schedule visible that day, independently of the write gate."""
    report = art.get("acceptance_report.json")
    if not isinstance(report, dict) or (
        report.get("status") == "pass" and report.get("strict_pass") is not False
    ):
        return ""
    note = "Coverage was incomplete."
    day = art.get("_run_date")
    schedule = art.get("family_forecast_slots.json")
    if not day or validate_slots(schedule) or schedule["run_date"] != day:
        return note
    eligible = {slot["slot_id"] for slot in schedule["slots"] if slot["enabled"]}
    if not eligible:
        return note + " We could not confirm any events eligible for a forecast."
    if art.get("_forecast_log_parse_errors") or art.get("_shadow_forecast_log_parse_errors"):
        return note
    recorded = {
        forecast_event_key(row)
        for ledger in ("_forecast_log", "_shadow_forecast_log")
        for row in art.get(ledger) or []
        if row.get("status") in ("open", "resolved") and probability(row.get("probability"))
        and iso_date(row.get("run_date")) and row["run_date"] <= day
    }
    if eligible - recorded:
        return note + " We could not verify a forecast for at least one eligible event."
    if len(eligible) == 1:
        return note + " The only eligible event we found already had a forecast."
    return note + " All eligible events we found already had forecasts."


def _quiet(brief: dict[str, Any]) -> bool:
    return not brief["needs_you"]["required"] and not any(
        brief[key] for key in ("changes", "coming_up", "open_forecasts", "data_problems")
    )


def _separate_open_forecasts(brief: dict[str, Any]) -> list[dict[str, Any]]:
    upcoming_ids = {item["our_call"]["forecast_id"] for item in brief["coming_up"] if item.get("our_call")}
    return [row for row in brief["open_forecasts"] if row["forecast_id"] not in upcoming_ids]


def _markdown(brief: dict[str, Any], chart_data: dict | None = None,
              chart_image_path: str = "brief_chart.png", coverage_note: str = "") -> str:
    if _quiet(brief):
        return "Nothing needs you today.\n"
    needs = brief["needs_you"]
    if needs["required"]:
        due = f" By {needs['by']}." if needs.get("by") else ""
        lines = [f"**Needs you:** {_md(needs['action'])}{due}"]
    else:
        lines = ["**Nothing needs you today.**"]
    if coverage_note:
        lines[0] += " " + _md(coverage_note)
    lines.extend(["", _md(brief["headline"])])
    for index, item in enumerate(brief["changes"]):
        url = quote(item["source_url"], safe=":/?#[]@!$&'*+,;=%")
        confidence = "" if item["confidence"] == "confirmed" else f" ({item['confidence']})"
        lines.extend(["", f"- **{_md(item['title'])}{confidence}:** {_md(item['what_happened'])} "
                      f"{_md(item['why_it_matters'])} Affected: {_md(item['who_is_affected'])} "
                      f"[Source]({url})."])
        if selected_chart(brief) and selected_chart(brief)["story_index"] == index:
            lines.extend(["", chart_markdown(brief, chart_data, chart_image_path)])
    if brief["coming_up"]:
        lines.extend(["", "**Coming up**"])
        for item in brief["coming_up"]:
            call = item.get("our_call")
            view = (f"Our call: {_percent(call['probability'])} — {_md(call['outcome'])}."
                    if call else _md(item["no_call_reason"]))
            lines.append(f"- {item['date']} — {_md(item['event'])}. {view}")
    open_forecasts = _separate_open_forecasts(brief)
    if open_forecasts:
        lines.extend(["", "**Open forecasts**"])
        for item in open_forecasts:
            lines.append(f"- {_md(item['plain_question'])} {_percent(item['probability'])}; "
                         f"{record_check_label(item['resolves_by'], as_of=brief['run_date'])}.")
    if brief["data_problems"]:
        lines.extend(["", "**Data problems**"])
        lines.extend(f"- {_md(problem)}" for problem in brief["data_problems"])
    return "\n".join(lines) + "\n"


def validate_reader_brief(
    brief: Any,
    *,
    run_date: str | None = None,
    forecast_rows: Iterable[dict[str, Any]] | None = None,
    source_urls: set[str] | None = None,
    chart_data: dict | None = None,
    coverage_note: str = "",
) -> list[str]:
    """Validate the shared shape, complete rendered text and optional provenance.

    Providing ledger rows checks IDs and probabilities. Providing source URLs
    checks each change against evidence already captured in the run.
    """
    issues = validate_schema(brief)
    if issues:
        return issues
    issues.extend(validate_chart_decision(brief, chart_data=chart_data))
    if selected_chart(brief) and chart_data is None:
        return [*issues, "selected chart needs validated prepared data"]
    if run_date is not None and brief["run_date"] != run_date:
        issues.append("reader brief run_date does not match the run folder")
    if coverage_note and not brief["data_problems"]:
        issues.append("an incomplete run must disclose its material data problem")
    explanations = list(brief["data_problems"])
    fields = [brief["headline"], *explanations]
    if selected_chart(brief):
        fields.append(selected_chart(brief)["why_it_matters"])
    if brief["needs_you"]["required"]:
        fields.append(brief["needs_you"]["action"])
    for item in brief["changes"]:
        fields.extend(item[key] for key in ("title", "what_happened", "why_it_matters", "who_is_affected"))
        if any(char.isspace() for char in item["source_url"]) or any(char in item["source_url"] for char in '<>"'):
            issues.append("changes.source_url contains unsafe URL characters")
        if source_urls is not None and item["source_url"] not in source_urls:
            issues.append(f"change source is not captured in the run: {item['source_url']}")
    for item in brief["coming_up"]:
        fields.append(item["event"])
        if item.get("our_call"):
            fields.append(item["our_call"]["outcome"])
        else:
            reason = item["no_call_reason"]
            explanations.append(reason)
            fields.append(reason)
            if len(re.findall(r"[.!?](?:\s|$)", reason)) > 1 or "\n" in reason:
                issues.append("no_call_reason must be one sentence")
    fields.extend(item["plain_question"] for item in brief["open_forecasts"])
    if any(re.search(r"<[^>]+>", field) for field in fields):
        issues.append("reader fields must be plain text, without HTML tags")
    for field in fields:
        issues.extend(validate_plain_text(field))
    if coverage_note and any(_BLANKET_FORECAST_CLAIM.search(text) for text in explanations):
        issues.append("name the source gap without claiming it blocked new forecasts")
    rendered = _markdown(brief, chart_data, coverage_note=coverage_note)
    count = word_count(rendered)
    if count > 250:
        issues.append(f"rendered reader brief has {count} words; maximum is 250")
    if forecast_rows is not None:
        rows = {row.get("forecast_id"): row for row in forecast_rows}
        calls = [item["our_call"] for item in brief["coming_up"] if item.get("our_call")]
        calls.extend(brief["open_forecasts"])
        for call in calls:
            row = rows.get(call["forecast_id"])
            if row is None:
                issues.append(f"unknown forecast_id: {call['forecast_id']}")
                continue
            if row.get("probability") != call["probability"]:
                issues.append(f"probability differs from recorded forecast: {call['forecast_id']}")
            if row.get("status") == "void":
                issues.append(f"void forecast cannot be presented as a call: {call['forecast_id']}")
            if str(row.get("run_date", "")) > brief["run_date"]:
                issues.append(f"forecast postdates the brief: {call['forecast_id']}")
        for call in brief["open_forecasts"]:
            row = rows.get(call["forecast_id"])
            if row is not None:
                if row.get("status") != "open":
                    issues.append(f"open_forecasts contains a closed forecast: {call['forecast_id']}")
                due = row.get("resolution_check_window_end") or row.get("resolution_deadline")
                if due != call["resolves_by"]:
                    issues.append(f"record-check date differs from ledger: {call['forecast_id']}")
    return list(dict.fromkeys(issues))


def render_reader_brief(brief: dict[str, Any], *, chart_data: dict | None = None,
                        chart_image_path: str = "brief_chart.png", coverage_note: str = "") -> str:
    issues = validate_reader_brief(brief, chart_data=chart_data, coverage_note=coverage_note)
    if issues:
        raise ValueError("; ".join(issues))
    return _markdown(brief, chart_data, chart_image_path, coverage_note)


def render_reader_brief_html(brief: dict[str, Any], *, chart_data: dict | None = None,
                             coverage_note: str = "") -> str:
    """Render the same content as Markdown without interpreting authored markup."""
    issues = validate_reader_brief(brief, chart_data=chart_data, coverage_note=coverage_note)
    if issues:
        raise ValueError("; ".join(issues))
    esc = lambda value: html.escape(_text(str(value)), quote=True)
    start = '<section class="reader-brief" aria-label="Daily brief">'
    if _quiet(brief):
        return start + '<p class="reader-brief__attention">Nothing needs you today.</p></section>'
    needs = brief["needs_you"]
    attention = (f"Needs you: {esc(needs['action'])}" if needs["required"] else "Nothing needs you today.")
    if needs["required"] and needs.get("by"):
        attention += f" By {esc(needs['by'])}."
    if coverage_note:
        attention += " " + esc(coverage_note)
    parts = [start, f'<p class="reader-brief__attention">{attention}</p>',
             f'<p class="kicker">Colombia Forecasting Desk · {esc(brief["run_date"])}</p>',
             f'<h1>{esc(brief["headline"])}</h1>']
    if brief["changes"]:
        parts.append('<ul class="reader-brief__changes">')
        for index, item in enumerate(brief["changes"]):
            confidence = "" if item["confidence"] == "confirmed" else f" ({esc(item['confidence'])})"
            parts.append(f'<li><strong>{esc(item["title"])}{confidence}:</strong> '
                         f'{esc(item["what_happened"])} {esc(item["why_it_matters"])} '
                         f'Affected: {esc(item["who_is_affected"])} '
                         f'<a href="{esc(item["source_url"])}">Source</a>.</li>')
            if selected_chart(brief) and selected_chart(brief)["story_index"] == index:
                parts[-1] = parts[-1][:-5] + chart_html(brief, chart_data) + '</li>'
        parts.append("</ul>")
    if brief["coming_up"]:
        parts.append("<h2>Coming up</h2><ul>")
        for item in brief["coming_up"]:
            call = item.get("our_call")
            view = (f"Our call: {_percent(call['probability'])} — {esc(call['outcome'])}."
                    if call else esc(item["no_call_reason"]))
            parts.append(f'<li>{esc(item["date"])} — {esc(item["event"])}. {view}</li>')
        parts.append("</ul>")
    open_forecasts = _separate_open_forecasts(brief)
    if open_forecasts:
        parts.append("<h2>Open forecasts</h2><ul>")
        for item in open_forecasts:
            parts.append(f'<li>{esc(item["plain_question"])} {_percent(item["probability"])}; '
                         f'{esc(record_check_label(item["resolves_by"], as_of=brief["run_date"]))}.</li>')
        parts.append("</ul>")
    if brief["data_problems"]:
        parts.append("<h2>Data problems</h2><ul>")
        parts.extend(f"<li>{esc(problem)}</li>" for problem in brief["data_problems"])
        parts.append("</ul>")
    return "".join(parts) + "</section>"
