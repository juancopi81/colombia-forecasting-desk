"""Deterministic HTML review surface for daily runs and recent-run trends.

This module renders a human-friendly review surface from the structured run
artifacts that the M1/M2 pipeline already writes plus the forecast log. It is
intentionally a *pure renderer*: it never runs an LLM, never touches the
network, and adds no new dependency. HTML is hand-built with
:func:`html.escape`, mirroring the way ``brief.py`` builds Markdown.

Two surfaces are produced:

* a per-run "daily review" (``runs/YYYY-MM-DD/review.html``) that makes a
  monitor/no-post day feel informative, and
* a recent-runs index (``runs/review_index.html``) that surfaces patterns
  across runs, most importantly forecast-question droughts and recurring
  themes.

Determinism note: every timestamp shown comes from the artifacts themselves
(``finished_at`` / ``generated_at``), never ``datetime.now()``. Given the same
artifacts the output is byte-stable, so re-rendering is a no-op and the smoke
tests stay meaningful. These HTML files are derived purely from artifacts that
``check_artifact_parity.py`` already compares, so they are deliberately left out
of that guard (CSS tweaks must not trip a behavior-parity check).

The renderer never promotes, scores, or reinterprets anything. Tension cards,
market-pricing rows, and co-occurrence bundles are shown with their own
advisory/context labels and caveats so the surface cannot be mistaken for a
probability input.
"""
from __future__ import annotations

import html
import json
import re
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

from .agent_analysis import validate_agent_analysis
from .brief import _indicator_alerts
from .m3_case_file import extract_m3_case_file, validate_evidence_pack_markdown
from .models import IndicatorComponent, IndicatorObservation
from .reader_brief import coverage_note_for_run, render_reader_brief_html, validate_reader_brief

SCHEMA_VERSION = "review_html.v1"
DEFAULT_WINDOW = 14
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

# Per-card display caps keep the page scannable; full detail lives in the
# linked source artifacts.
INSIGHT_LIMIT = 8
INVESTIGATION_LIMIT = 8
EVIDENCE_LIMIT = 4
CAVEAT_LIMIT = 3
BUNDLE_LIMIT = 6
MONITOR_QUEUE_LIMIT = 8
RECURRING_LIMIT = 12
MARKET_STALE_AFTER_DAYS = 3
INDICATOR_COVERAGE_ALERT_CODES = {"observation_lag", "stale_observation"}

# JSON artifacts the renderer reads. Missing files load as ``None`` so old runs
# (which may lack newer artifacts) render without crashing.
JSON_ARTIFACTS = (
    "run_summary.json",
    "run_manifest.json",
    "acceptance_report.json",
    "family_forecast_slots.json",
    "analyst_leads.json",
    "m2_ranked_questions.json",
    "m2_sampling_decisions.json",
    "indicator_watch.json",
    "indicator_tension_cards.json",
    "market_pricing_watch.json",
    "cooccurrence_bundles.json",
    "m3_preflight_opportunities.json",
    "agent_analysis.json",
    "source_health.json",
    "reader_brief.json",
    "brief_chart_data.json",
)

# Ordered list of files the daily view links back to, when present.
LINK_ARTIFACTS: tuple[tuple[str, str], ...] = (
    ("metasource_brief.md", "Daily brief (human-readable)"),
    ("analyst_leads.md", "Analyst leads"),
    ("m2_review_packet.md", "M2 review packet"),
    ("m2_handoff.md", "M2 handoff packet"),
    ("indicator_tension_cards.md", "Indicator tension cards"),
    ("market_pricing_watch.md", "Market-pricing watch"),
    ("cooccurrence_bundles.md", "Co-occurrence bundles"),
    ("m3_preflight_opportunities.md", "M3 preflight opportunities"),
    ("agent_analysis.md", "Agent intelligence pass"),
    ("candidate_questions.md", "Candidate questions"),
    ("m2_sampling_decisions.md", "M2 sampling decisions"),
    ("analyst_leads.json", "Analyst leads (JSON)"),
    ("m1_candidates.json", "M1 candidates (JSON)"),
    ("m2_sampling_decisions.json", "M2 sampling decisions (JSON)"),
    ("m3_preflight_opportunities.json", "M3 preflight opportunities (JSON)"),
    ("agent_analysis.json", "Agent intelligence pass (JSON)"),
    ("indicator_watch.json", "Indicator watch (JSON)"),
    ("source_health.json", "Source health (JSON)"),
    ("acceptance_report.json", "Acceptance report (JSON)"),
    ("run_manifest.json", "Run manifest (JSON)"),
    ("run_trace.json", "Run trace (JSON)"),
)

# Hand-written narrative files the human/LLM may add to a run. They are linked,
# never embedded, so the HTML stays deterministic.
HUMAN_NOTE_FILES: tuple[tuple[str, str], ...] = (
    ("human_decisions.md", "Human decisions"),
    ("daily_comparison.md", "Daily comparison"),
    ("pl119_pre_event_check.md", "PL 119 pre-event check"),
)

HIGH_IMPACT_SOURCE_TERMS = {
    "registraduria",
    "registraduría",
    "cne",
    "dian",
    "minhacienda",
    "banrep",
    "dane",
    "congreso",
    "senado",
    "camara",
    "cámara",
    "gacetas",
    "diario_oficial",
}
INDICATOR_COVERAGE_TERMS = {
    "indicator",
    "current result",
    "labor",
    "mercado_laboral",
    "geih",
    "empleo",
    "ipc",
    "inflation",
    "icoced",
    "tax_collection",
    "recaudo",
}
EXECUTION_ENVIRONMENT_FAILURE_TERMS = {
    "connecterror",
    "dns",
    "host allowlist",
    "name resolution",
    "network is unreachable",
    "nodename nor servname",
    "sandbox",
    "targetclosederror",
    "temporary failure",
}

SOURCE_RELIABILITY_BUCKETS: tuple[dict[str, str], ...] = (
    {
        "id": "high_impact_failures",
        "label": "High-impact source failures",
        "note": "Priority sources that failed or degraded, reducing decision confidence.",
        "variant": "alert",
    },
    {
        "id": "decision_relevant_parser_gaps",
        "label": "Decision-relevant parser gaps",
        "note": "Link-only or document-unparsed sources that can block top-lead review.",
        "variant": "watch",
    },
    {
        "id": "indicator_coverage_gaps",
        "label": "Indicator coverage gaps",
        "note": "Indicator-specific failed, stale, or unparsed coverage.",
        "variant": "watch",
    },
    {
        "id": "execution_environment_failures",
        "label": "Execution environment failures",
        "note": "Sandbox, DNS, or network-wide failures; rerun before treating as source health.",
        "variant": "muted",
    },
    {
        "id": "background_parser_debt",
        "label": "Background parser debt",
        "note": "Lower-priority parser or link-only debt to keep visible but de-emphasized.",
        "variant": "muted",
    },
)
SOURCE_RELIABILITY_BUCKET_BY_ID = {
    bucket["id"]: bucket for bucket in SOURCE_RELIABILITY_BUCKETS
}


# --------------------------------------------------------------------------- #
# Loading
# --------------------------------------------------------------------------- #
def _read_json(path: Path) -> Any | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return None


def _read_jsonl(path: Path) -> tuple[list[dict[str, Any]], int]:
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return [], 0

    rows: list[dict[str, Any]] = []
    parse_errors = 0
    for line in lines:
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            parse_errors += 1
            continue
        if isinstance(row, dict):
            rows.append(row)
        else:
            parse_errors += 1
    return rows, parse_errors


def _extract_recorded_decision(
    run_dir: Path, present: set[str], filename: str = "human_decisions.md"
) -> dict[str, str] | None:
    """Read explicit editorial fields, retaining undated notes for display only."""
    if filename not in present:
        return None
    try:
        text = (run_dir / filename).read_text(encoding="utf-8")
    except OSError:
        return None
    # Candidate-level decisions below the global review must not become the
    # day's public decision.
    text = re.split(r"^###\s", text, maxsplit=1, flags=re.MULTILINE)[0]
    out: dict[str, str] = {}
    heading = re.search(r"^#\s+[^\n]*?(\d{4}-\d{2}-\d{2})\s*$", text, re.MULTILINE)
    if heading:
        out["run_date"] = heading.group(1)
    for field, labels in (
        ("decision", ("Public decision", "Overall decision", "Decision")),
        ("post_today", ("Post today",)),
    ):
        for label in labels:
            values = set(re.findall(
                rf"^\s*(?:[-*]\s+)?{label}:\s*`?([A-Za-z0-9_]+)`?\b",
                text,
                flags=re.MULTILINE | re.IGNORECASE,
            ))
            if values:
                if len(values) == 1:
                    out[field] = values.pop().lower()
                else:
                    out["invalid"] = "conflicting fields"
                break
    return out or None


def _extract_human_monitor_queue(run_dir: Path, present: set[str]) -> list[dict[str, str]]:
    """Parse a numbered human follow-up queue from ``human_decisions.md``.

    The daily workflow often records a short editorial queue under headings like
    ``## Monitor Queue`` or ``## Election And Market Follow-Up Queue``. This
    parser intentionally reads only numbered Markdown list items from queue-ish
    sections and ignores all other prose, so drift elsewhere in the file cannot
    affect the generated review surface.
    """
    return _extract_numbered_monitor_queue(
        run_dir,
        present,
        filename="human_decisions.md",
        kind="human priority",
    )


def _extract_candidate_monitor_queue(
    run_dir: Path, present: set[str]
) -> list[dict[str, str]]:
    """Parse reviewed monitor queue items from ``candidate_questions.md``.

    ``candidate_questions.md`` often records the final reviewed queue under
    ``## Monitor Queue`` even when ``human_decisions.md`` only records the post
    decision. This source is still editorial context only; it does not affect
    M3 readiness.
    """
    return _extract_numbered_monitor_queue(
        run_dir,
        present,
        filename="candidate_questions.md",
        kind="candidate review",
    )


def _extract_numbered_monitor_queue(
    run_dir: Path,
    present: set[str],
    *,
    filename: str,
    kind: str,
) -> list[dict[str, str]]:
    if filename not in present:
        return []
    try:
        lines = (run_dir / filename).read_text(encoding="utf-8").splitlines()
    except OSError:
        return []

    items: list[dict[str, str]] = []
    active_heading = ""
    current: str | None = None
    item_re = re.compile(r"^\s*\d+[.)]\s+(.+?)\s*$")

    def flush() -> None:
        nonlocal current
        if current:
            items.append(
                {
                    "label": normalize_markdown_text(current),
                    "kind": kind,
                    "note": normalize_markdown_text(active_heading),
                }
            )
        current = None

    for line in lines:
        heading = re.match(r"^#{2,6}\s+(.+?)\s*$", line)
        if heading:
            flush()
            label = heading.group(1)
            active_heading = label if _is_queue_heading(label) else ""
            continue
        if not active_heading:
            continue
        match = item_re.match(line)
        if match:
            flush()
            current = match.group(1)
            continue
        if current and line.startswith((" ", "\t")) and line.strip():
            current = f"{current} {line.strip()}"
    flush()
    return items[:MONITOR_QUEUE_LIMIT]


def _is_queue_heading(text: str) -> bool:
    folded = text.lower()
    return "queue" in folded or "follow-up" in folded or "follow up" in folded


def normalize_markdown_text(text: str) -> str:
    text = re.sub(r"`([^`]+)`", r"\1", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    return " ".join(text.split())


def load_run_artifacts(run_dir: Path) -> dict[str, Any]:
    """Load a run directory's artifacts into a plain dict for pure rendering.

    Keys prefixed with ``_`` are renderer metadata (run date, present files,
    recorded human decision). All render functions operate on this dict, so they
    can be unit-tested with a hand-built dict and never hit the filesystem.
    """
    art: dict[str, Any] = {name: _read_json(run_dir / name) for name in JSON_ARTIFACTS}
    present = (
        {p.name for p in run_dir.iterdir() if p.is_file()} if run_dir.exists() else set()
    )
    art["_run_date"] = run_dir.name
    art["_present"] = present
    art["_human_decision"] = _extract_recorded_decision(run_dir, present)
    art["_candidate_decision"] = _extract_recorded_decision(
        run_dir, present, "candidate_questions.md"
    )
    art["_human_monitor_queue"] = _extract_human_monitor_queue(run_dir, present)
    art["_candidate_monitor_queue"] = _extract_candidate_monitor_queue(run_dir, present)
    forecast_log, forecast_log_parse_errors = _read_jsonl(
        run_dir.parent.parent / "forecasts" / "forecast_log.jsonl"
    )
    art["_forecast_log"] = forecast_log
    art["_forecast_log_parse_errors"] = forecast_log_parse_errors
    forecasts_dir = run_dir.parent.parent / "forecasts"
    shadow_log, shadow_log_parse_errors = _read_jsonl(
        forecasts_dir / "shadow_forecast_log.jsonl"
    )
    art["_shadow_forecast_log"] = shadow_log
    art["_shadow_forecast_log_parse_errors"] = shadow_log_parse_errors
    art["_shadow_experiment_summary"] = _read_json(
        forecasts_dir / "shadow_experiment_summary.json"
    )
    art["_active_research_packs"] = _load_active_research_packs(run_dir, present)
    return art


def _load_active_research_packs(
    run_dir: Path, present: set[str]
) -> list[dict[str, Any]]:
    """Load research-stage packs explicitly kept active by human notes.

    Pack files are historical run artifacts, so discovering every
    ``research_more`` file would surface stale or closed cases. The current
    human decision is the authority for which existing packs remain active;
    this function only matches those statements to validated pack metadata.
    """
    if "human_decisions.md" not in present:
        return []
    try:
        human_text = (run_dir / "human_decisions.md").read_text(encoding="utf-8")
    except OSError:
        return []

    descriptors = [
        normalize_markdown_text(match.group(1))
        for match in re.finditer(
            r"Existing\s+(.+?)\s+research pack still warranted:\s*yes",
            human_text,
            flags=re.IGNORECASE,
        )
    ]
    if not descriptors:
        return []

    repo_root = run_dir.parent.parent
    packs: list[dict[str, Any]] = []
    for pack_path in sorted(
        run_dir.parent.glob("*/evidence_packs/*.md"),
        key=lambda path: (path.parent.parent.name, path.name),
    ):
        try:
            text = pack_path.read_text(encoding="utf-8")
        except OSError:
            continue
        if validate_evidence_pack_markdown(text):
            continue
        case_file = extract_m3_case_file(text)
        if not isinstance(case_file, dict):
            continue
        gate = str(case_file.get("m3_gate") or "")
        if gate not in {"research_more", "ready_for_m3"}:
            continue
        search_text = normalize_markdown_text(
            f"{pack_path.stem} {case_file.get('question', '')}"
        ).lower()
        matched_descriptor = next(
            (
                descriptor
                for descriptor in descriptors
                if _descriptor_matches_pack(descriptor, search_text)
            ),
            None,
        )
        if matched_descriptor is None:
            continue
        packs.append(
            {
                "path": pack_path,
                "relative_path": pack_path.relative_to(repo_root),
                "link_path": Path("..")
                / pack_path.parent.parent.name
                / "evidence_packs"
                / pack_path.name,
                "run_date": pack_path.parent.parent.name,
                "question": str(case_file.get("question") or ""),
                "gate": gate,
                "gate_reason": str(case_file.get("gate_reason") or ""),
                "descriptor": matched_descriptor,
            }
        )
    return packs


def _descriptor_matches_pack(descriptor: str, search_text: str) -> bool:
    folded = descriptor.lower()
    tokens = [token for token in re.findall(r"[a-z0-9]+", folded) if len(token) >= 3]
    if not tokens:
        return False
    return all(token in search_text for token in tokens)


def find_run_dirs(runs_root: Path, window: int | None = DEFAULT_WINDOW) -> list[Path]:
    """Return dated run directories sorted ascending, limited to the last ``window``."""
    if not runs_root.exists():
        return []
    dirs = sorted(
        (p for p in runs_root.iterdir() if p.is_dir() and DATE_RE.match(p.name)),
        key=lambda p: p.name,
    )
    if window and window > 0:
        return dirs[-window:]
    return dirs


# --------------------------------------------------------------------------- #
# Derivations (deterministic, no rendering)
# --------------------------------------------------------------------------- #
def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def derive_forecast_resolution_queue(art: dict[str, Any]) -> dict[str, Any]:
    """Summarize unresolved forecasts whose check windows have passed.

    This is display-only state derived from ``forecast_log.jsonl``. It never
    resolves a forecast or changes the daily M3/post decision.
    """
    entries = art.get("_forecast_log")
    parse_error_count = _as_int(art.get("_forecast_log_parse_errors"))
    if not isinstance(entries, list) or not entries:
        return {
            "total_count": 0,
            "resolved_count": 0,
            "pending_count": 0,
            "overdue": [],
            "parse_error_count": parse_error_count,
        }

    run_date = _parse_date(art.get("_run_date"))
    resolved_count = 0
    pending_count = 0
    overdue: list[dict[str, Any]] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("status", "")).lower() == "resolved":
            resolved_count += 1
            continue

        pending_count += 1
        due_value = (
            entry.get("resolution_check_window_end")
            or entry.get("resolution_deadline")
            or ""
        )
        due_date = _parse_date(due_value)
        if not run_date or not due_date or due_date >= run_date:
            continue
        overdue.append(
            {
                "forecast_id": str(entry.get("forecast_id", "")),
                "question": str(entry.get("question", "")),
                "probability": entry.get("probability"),
                "due_date": due_date.isoformat(),
                "days_overdue": (run_date - due_date).days,
                "resolution_source": str(entry.get("resolution_source", "")),
            }
        )

    overdue.sort(key=lambda row: (row["due_date"], row["forecast_id"]))
    return {
        "total_count": resolved_count + pending_count,
        "resolved_count": resolved_count,
        "pending_count": pending_count,
        "overdue": overdue,
        "parse_error_count": parse_error_count,
    }


@dataclass
class Decision:
    # "monitor_no_post" | "review_for_post" | "blocked_network_not_decision_grade"
    # | "blocked_source_health_not_decision_grade"
    status: str
    label: str
    headline: str
    facts: list[str]
    m3_ready: bool
    recorded_human_decision: dict[str, str] | None = None


def _is_blocked_network_run(art: dict[str, Any]) -> bool:
    summary = art.get("run_summary.json") or {}
    manifest = art.get("run_manifest.json") or {}
    manifest_counts = manifest.get("counts", {}) or {}
    acceptance = art.get("acceptance_report.json") or {}

    raw = _as_int(summary.get("raw_items", manifest_counts.get("raw_items")))
    cleaned = _as_int(
        summary.get("cleaned_items", manifest_counts.get("cleaned_items"))
    )
    clusters = _as_int(summary.get("clusters", manifest_counts.get("clusters")))
    checked = _as_int(
        summary.get("sources_checked", manifest_counts.get("sources_checked"))
    )
    failed = _as_int(
        summary.get("sources_failed", manifest_counts.get("sources_failed"))
    )
    acceptance_status = str(
        acceptance.get("status") or manifest.get("acceptance_status") or ""
    )

    return (
        checked > 0
        and failed >= checked
        and raw == 0
        and cleaned == 0
        and clusters == 0
        and acceptance_status == "fail"
    )


def _completed_sampling(art: dict[str, Any]) -> dict[str, Any] | None:
    """Recognize a current, complete bridge without equating lanes to packet items."""
    sampling = art.get("m2_sampling_decisions.json")
    if not isinstance(sampling, dict) or (
        sampling.get("schema_version") != "m2_sampling_decisions.v1"
        or sampling.get("run_date") != art.get("_run_date")
        or not _parse_date(sampling.get("run_date"))
        or sampling.get("status") != "recorded"
    ):
        return None
    candidates = sampling.get("candidates")
    inputs = sampling.get("inputs")
    if (
        not isinstance(inputs, dict)
        or inputs.get("candidate_questions_artifact") != "candidate_questions.md"
        or not isinstance(candidates, list)
        or not candidates
        or type(sampling.get("candidate_count")) is not int
        or sampling["candidate_count"] != len(candidates)
    ):
        return None
    counts: dict[str, int] = {}
    for candidate in candidates:
        if not isinstance(candidate, dict):
            return None
        decision = candidate.get("decision")
        if (
            candidate.get("sample_status") != "reviewed_in_candidate_questions"
            or not isinstance(decision, str)
            or not decision.strip()
            or decision == "not_recorded"
        ):
            return None
        counts[decision] = counts.get(decision, 0) + 1
    return sampling if sampling.get("decision_counts") == counts else None


def _current_analysis(art: dict[str, Any]) -> dict[str, Any] | None:
    analysis = art.get("agent_analysis.json")
    if (
        not isinstance(analysis, dict)
        or analysis.get("run_date") != art.get("_run_date")
        or validate_agent_analysis(analysis)
    ):
        return None
    return analysis


def _public_decision_status(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    if value in {
        "monitor", "monitor_no_new_m3", "monitor_no_post",
        "monitor_select_m3_research", "research_more", "research_more_before_m3",
    }:
        return "monitor_no_post"
    if value in {"promote_to_m3", "select_for_evidence_pack", "select_m3_after_human_override"}:
        return "review_for_post"
    return None


def _editorial_decision(
    art: dict[str, Any],
    sampling: dict[str, Any] | None,
    analysis: dict[str, Any] | None,
) -> tuple[str, str, str] | None:
    """Use explicit current public decisions; conflicting records stay provisional.

    The analysis's public candidate is distinct from its internal disposition.
    In particular, a selected shadow never supplies a public M3 promotion.
    """
    decisions: list[tuple[str, str, str]] = []
    for key, source in (
        ("_human_decision", "human_decisions.md"),
        ("_candidate_decision", "candidate_questions.md"),
    ):
        record = art.get(key)
        if not isinstance(record, dict) or (
            record.get("invalid")
            or record.get("run_date") != art.get("_run_date")
            or not _parse_date(record.get("run_date"))
            or record.get("post_today") not in ("yes", "no")
        ):
            continue
        status = _public_decision_status(record.get("decision"))
        if status and not (status == "monitor_no_post" and record["post_today"] == "yes"):
            decisions.append((status, record["decision"], source))
    if sampling:
        status = _public_decision_status(sampling.get("overall_decision"))
        if status:
            decisions.append((status, sampling["overall_decision"], "m2_sampling_decisions.json"))
    if analysis:
        public = analysis["public_interest_candidate"]["disposition"]
        internal = analysis["overall_disposition"]
        if public == "promote_to_m3":
            if internal == "promote_to_m3":
                decisions.append(("review_for_post", public, "agent_analysis.json"))
        else:
            decisions.append(("monitor_no_post", public, "agent_analysis.json"))
    if not decisions or len({decision[0] for decision in decisions}) != 1:
        return None
    return decisions[0]


def derive_decision(art: dict[str, Any]) -> Decision:
    """Acceptance first, then current editorial decisions, then provisional scan."""
    if _is_blocked_network_run(art):
        summary = art.get("run_summary.json") or {}
        checked = _as_int(summary.get("sources_checked"))
        failed = _as_int(summary.get("sources_failed"))
        return Decision(
            status="blocked_network_not_decision_grade",
            label="Blocked - not decision-grade",
            headline=(
                "All enabled sources failed and the run produced no raw or cleaned "
                "items. Rerun with live network access before making a post or "
                "monitor decision."
            ),
            facts=[
                f"{failed}/{checked} enabled sources failed during the strict scan.",
                "0 raw items, 0 cleaned items, and 0 clusters were produced.",
                (
                    "Source silence is unreliable until the same command succeeds "
                    "with live network access."
                ),
                "No M3 evidence pack should be selected from this run.",
            ],
            m3_ready=False,
            recorded_human_decision=art.get("_human_decision"),
        )

    acceptance = art.get("acceptance_report.json") or {}
    manifest = art.get("run_manifest.json") or {}
    acceptance_status = acceptance.get("status") or manifest.get("acceptance_status")
    strict_pass = (
        acceptance.get("strict_pass") if acceptance else manifest.get("strict_pass")
    )
    if acceptance_status == "fail" or strict_pass is False:
        errors = [
            f"{issue.get('code', 'acceptance_error')}: {issue.get('message', '')}"
            for issue in (acceptance.get("issues") or [])
            if isinstance(issue, dict) and issue.get("severity") == "error"
        ]
        return Decision(
            status="blocked_source_health_not_decision_grade",
            label="Blocked - source health; no post",
            headline=(
                "Strict acceptance failed. This run is diagnostic-only and not "
                "decision-grade. Rerun successfully before making a post or "
                "monitor decision."
            ),
            facts=errors + [
                "Source gaps are unknown coverage, not negative evidence.",
                "No public post or M3 evidence-pack selection is supported by this run.",
            ],
            m3_ready=False,
            recorded_human_decision=art.get("_human_decision"),
        )

    leads = art.get("analyst_leads.json") or {}
    summary = leads.get("summary", {}) or {}
    fq = _as_int(summary.get("forecast_question_count"))
    insights = _as_int(summary.get("analyst_insight_count"))
    investigations = _as_int(summary.get("investigation_lead_count"))
    review_items = _as_int(summary.get("review_item_count"))
    preflight = len(
        (art.get("m3_preflight_opportunities.json") or {}).get("opportunities") or []
    )

    ranked = art.get("m2_ranked_questions.json") or {}
    buckets = ranked.get("bucket_counts", {}) or {}
    ready = _as_int(buckets.get("ready_for_m3"))

    m3_ready = fq > 0 or ready > 0
    sampling = _completed_sampling(art)
    analysis = _current_analysis(art)
    editorial = _editorial_decision(art, sampling, analysis)

    bucket_text = (
        ", ".join(
            f"{name.replace('_', ' ')} {count}"
            for name, count in sorted(buckets.items())
        )
        or "none recorded"
    )
    facts = [
        f"Scanner context: {fq} forecast-question lead(s) in analyst_leads.json.",
        f"Scanner M2 triage produced no ready_for_m3 bucket (buckets: {bucket_text})."
        if not ready
        else f"Scanner M2 triage flagged {ready} ready_for_m3 record(s) (buckets: {bucket_text}).",
        f"{insights} analyst insight(s) and {investigations} investigation lead(s) recorded.",
        (
            f"M2 sampling recorded for {sampling['candidate_count']} editorial lane(s). "
            f"The M2 packet contains {review_items} item(s); lane and packet counts need not match."
            if sampling else
            f"The M2 packet contains {review_items} item(s); no valid current sampling bridge is recorded."
        ),
    ]
    if analysis:
        facts.append(
            f"Internal disposition: {analysis['overall_disposition']} "
            "(agent_analysis.json); separate from the public decision."
        )
    if preflight:
        facts.append(
            f"{preflight} M3 preflight opportunity(s) surfaced for human review; "
            "these are not ready_for_m3 promotions."
        )

    if editorial:
        status, public_decision, source = editorial
        facts.insert(0, f"Public editorial decision: {public_decision} ({source}).")
        return Decision(
            status=status,
            label=(
                "Public monitor — no new public forecast" if status == "monitor_no_post"
                else "Editorial review — M3 selected for review"
            ),
            headline=(
                "Completed editorial review governs the public disposition. "
                "Scanner suggestions below remain context; M3 selection is not publication approval."
            ),
            facts=facts,
            m3_ready=status == "review_for_post",
            recorded_human_decision=art.get("_human_decision"),
        )
    facts.insert(0, "No consistent, valid current editorial decision is recorded; the scanner suggestion is provisional.")
    if m3_ready:
        return Decision(
            status="review_for_post",
            label="Provisional scanner suggestion — review for possible forecast",
            headline=(
                "The scanner carries an M3-ready signal. Complete or reconcile "
                "editorial review before making a public forecast decision."
            ),
            facts=facts,
            m3_ready=True,
            recorded_human_decision=art.get("_human_decision"),
        )
    return Decision(
        status="monitor_no_post",
        label="Public monitor — no new public forecast",
        headline=(
            "No M3-ready forecast question in today's artifacts. This is a "
            "monitoring run by design — the desk recorded insights and leads, "
            "not a publishable forecast."
        ),
        facts=facts,
        m3_ready=False,
        recorded_human_decision=art.get("_human_decision"),
    )


@dataclass
class RunRow:
    date: str
    raw_items: int
    cleaned_items: int
    clusters: int
    candidates: int
    analyst_leads: int
    forecast_questions: int
    analyst_insights: int
    investigation_leads: int
    tension_cards: int
    bundles: int
    market_observed: int
    m3_preflight_opportunities: int
    sources_checked: int
    sources_failed: int
    acceptance_status: str
    acceptance_warnings: int
    acceptance_errors: int
    review_items: int
    m2_buckets: dict[str, int]
    decision_status: str
    m3_ready: bool
    finished_at: str


def summarize_run(art: dict[str, Any]) -> RunRow:
    """Reduce one run's artifacts to a flat row of comparable counts."""
    summary = art.get("run_summary.json") or {}
    manifest = art.get("run_manifest.json") or {}
    manifest_counts = manifest.get("counts", {}) or {}
    leads = art.get("analyst_leads.json") or {}
    lead_summary = leads.get("summary", {}) or {}
    ranked = art.get("m2_ranked_questions.json") or {}
    buckets = {k: _as_int(v) for k, v in (ranked.get("bucket_counts", {}) or {}).items()}
    acceptance = art.get("acceptance_report.json") or {}
    markets = art.get("market_pricing_watch.json") or []
    bundles = art.get("cooccurrence_bundles.json") or []
    preflight = art.get("m3_preflight_opportunities.json") or {}

    decision = derive_decision(art)

    return RunRow(
        date=art.get("_run_date", summary.get("run_date", "")),
        raw_items=_as_int(summary.get("raw_items", manifest_counts.get("raw_items"))),
        cleaned_items=_as_int(
            summary.get("cleaned_items", manifest_counts.get("cleaned_items"))
        ),
        clusters=_as_int(summary.get("clusters", manifest_counts.get("clusters"))),
        candidates=_as_int(manifest_counts.get("m1_candidates")),
        analyst_leads=_as_int(lead_summary.get("lead_count")),
        forecast_questions=_as_int(lead_summary.get("forecast_question_count")),
        analyst_insights=_as_int(lead_summary.get("analyst_insight_count")),
        investigation_leads=_as_int(lead_summary.get("investigation_lead_count")),
        tension_cards=_as_int(lead_summary.get("indicator_tension_card_count")),
        bundles=len(bundles) if isinstance(bundles, list) else 0,
        market_observed=sum(
            1
            for row in (markets if isinstance(markets, list) else [])
            if (row or {}).get("status") == "observed"
        ),
        m3_preflight_opportunities=len(preflight.get("opportunities") or []),
        sources_checked=_as_int(summary.get("sources_checked")),
        sources_failed=_as_int(summary.get("sources_failed")),
        acceptance_status=str(acceptance.get("status", "unknown")),
        acceptance_warnings=_as_int(acceptance.get("warning_count")),
        acceptance_errors=_as_int(acceptance.get("error_count")),
        review_items=_as_int(lead_summary.get("review_item_count")),
        m2_buckets=buckets,
        decision_status=decision.status,
        m3_ready=decision.m3_ready,
        finished_at=str(summary.get("finished_at") or manifest.get("generated_at") or ""),
    )


def _leads_of_type(art: dict[str, Any], lead_type: str) -> list[dict[str, Any]]:
    leads = art.get("analyst_leads.json") or {}
    return [
        lead
        for lead in (leads.get("leads", []) or [])
        if isinstance(lead, dict) and lead.get("lead_type") == lead_type
    ]


def collect_source_caveats(art: dict[str, Any]) -> list[dict[str, Any]]:
    """List sources whose health makes silence unreliable today.

    This deliberately flags only *genuine visibility gaps*, not every non-ok
    status. A source that parsed content but produced no rankable candidate is
    working fine (a registry or agenda source often does this), so it is not a
    caveat. A source is flagged when:

    * it failed to fetch (``failure_count`` > 0 or ``status`` == ``failed``);
    * it has no parser yet (``onboarding_status`` == ``needs_parser``) and so
      returned nothing rankable/raw — we cannot see it, so silence is unreliable;
    * it returned document links it could not parse into content.

    Each entry carries a short reason and any failure messages so the reader
    knows whether "no signal" means "nothing happened" or "we could not see".
    Caveats also carry a deterministic reliability bucket for daily review and
    recent-run aggregation; the bucket changes presentation only, never M1/M2/M3
    decisions.
    """
    health = art.get("source_health.json") or []
    execution_environment_source_ids = _execution_environment_failure_source_ids(
        health, art.get("acceptance_report.json") or {}
    )
    current_lead_source_ids = _current_lead_source_ids(art)
    caveats: list[dict[str, Any]] = []
    for record in health if isinstance(health, list) else []:
        if not isinstance(record, dict):
            continue
        reasons: list[str] = []
        failure_count = _as_int(record.get("failure_count"))
        status = str(record.get("status", ""))
        onboarding = str(record.get("onboarding_status", ""))
        doc_links = _as_int(record.get("document_link_count"))
        parsed = _as_int(record.get("parsed_content_count"))
        rankable = _as_int(record.get("rankable_count"))
        if failure_count > 0:
            reasons.append(f"{failure_count} fetch failure(s)")
        elif status == "failed":
            reasons.append("fetch failed")
        elif status in ("stale", "unparsed"):
            reasons.append(status.replace("_", " "))
        if onboarding == "needs_parser" and status in ("no_raw", "no_rankable"):
            reasons.append(f"no parser yet ({status})")
        if doc_links > 0 and parsed == 0 and rankable == 0:
            reasons.append(f"{doc_links} document link(s) but no parsed content")
        if not reasons:
            continue
        bucket = _source_caveat_bucket(
            record,
            is_execution_environment_failure=(
                str(record.get("source_id", "")) in execution_environment_source_ids
            ),
            is_current_lead_source=(
                str(record.get("source_id", "")) in current_lead_source_ids
            ),
        )
        caveats.append(
            {
                "source_id": record.get("source_id", ""),
                "source_name": record.get("source_name", record.get("source_id", "")),
                "bucket": bucket,
                "reasons": reasons,
                "messages": list(record.get("failures", []) or [])[:2],
            }
        )
    for indicator in _indicator_coverage_caveats(art):
        caveats.append(indicator)
    caveats.sort(key=lambda c: c["source_id"])
    return caveats


def _indicator_coverage_caveats(art: dict[str, Any]) -> list[dict[str, Any]]:
    rows = art.get("indicator_watch.json") or []
    caveats: list[dict[str, Any]] = []
    for row in rows if isinstance(rows, list) else []:
        if not isinstance(row, dict):
            continue
        status = str(row.get("status", ""))
        freshness = str(row.get("freshness_status", ""))
        if status == "observed" and freshness not in {"failed", "stale", "unparsed"}:
            continue
        indicator_id = str(row.get("indicator_id") or row.get("name") or "")
        if not indicator_id:
            continue
        reason = f"indicator {status or freshness or 'not observed'}"
        if freshness and freshness != status:
            reason = f"{reason}; freshness {freshness}"
        messages = [
            str(value)
            for value in [
                row.get("headline"),
                row.get("error_message"),
                row.get("next_step"),
            ]
            if value
        ][:2]
        caveats.append(
            {
                "source_id": f"indicator:{indicator_id}",
                "source_name": row.get("name") or row.get("source_name") or indicator_id,
                "bucket": "indicator_coverage_gaps",
                "reasons": [reason],
                "messages": messages,
            }
        )
    return caveats


def _execution_environment_failure_source_ids(
    health: Any, acceptance: dict[str, Any]
) -> set[str]:
    records = [r for r in health if isinstance(r, dict)] if isinstance(health, list) else []
    failed = [
        record
        for record in records
        if _as_int(record.get("failure_count")) > 0
        or str(record.get("status", "")) == "failed"
    ]
    env_failed = [
        record for record in failed if _has_execution_environment_failure_message(record)
    ]
    issue_codes = {
        str(issue.get("code", ""))
        for issue in (acceptance.get("issues", []) or [])
        if isinstance(issue, dict)
    }
    mass_failure = len(env_failed) >= 3 or (
        "operational_source_failure_share_too_high" in issue_codes
        and len(env_failed) >= 2
    )
    if not mass_failure:
        return set()
    return {str(record.get("source_id", "")) for record in env_failed}


def _has_execution_environment_failure_message(record: dict[str, Any]) -> bool:
    messages = " ".join(str(message) for message in (record.get("failures", []) or []))
    haystack = messages.lower()
    return any(term in haystack for term in EXECUTION_ENVIRONMENT_FAILURE_TERMS)


def _current_lead_source_ids(art: dict[str, Any]) -> set[str]:
    source_ids: set[str] = set()

    def add(value: Any) -> None:
        if isinstance(value, str) and value.strip():
            source_ids.add(value.strip())
        elif isinstance(value, list):
            for item in value:
                add(item)

    leads = (art.get("analyst_leads.json") or {}).get("leads", []) or []
    for lead in leads if isinstance(leads, list) else []:
        if not isinstance(lead, dict):
            continue
        add(lead.get("source_id"))
        add(lead.get("source_ids"))
        for evidence in lead.get("evidence", []) or []:
            if not isinstance(evidence, dict):
                continue
            add(evidence.get("source_id"))
            add(evidence.get("source_ids"))

    ranked = art.get("m2_ranked_questions.json") or {}
    for entry in ranked.get("review_queue", []) or []:
        if not isinstance(entry, dict):
            continue
        add(entry.get("source_id"))
        add(entry.get("source_ids"))

    return source_ids


def _source_caveat_bucket(
    record: dict[str, Any],
    *,
    is_execution_environment_failure: bool = False,
    is_current_lead_source: bool = False,
) -> str:
    if is_execution_environment_failure:
        return "execution_environment_failures"
    source_id = str(record.get("source_id", ""))
    source_name = str(record.get("source_name", ""))
    haystack = f"{source_id} {source_name}".lower()
    is_high_impact = any(term in haystack for term in HIGH_IMPACT_SOURCE_TERMS)
    is_indicator_gap = any(term in haystack for term in INDICATOR_COVERAGE_TERMS)
    if is_indicator_gap:
        return "indicator_coverage_gaps"
    if _as_int(record.get("failure_count")) > 0 or str(record.get("status", "")) == "failed":
        if is_high_impact:
            return "high_impact_failures"
    if (
        _as_int(record.get("document_link_count")) > 0
        and _as_int(record.get("parsed_content_count")) == 0
        and _as_int(record.get("rankable_count")) == 0
        and (is_high_impact or is_current_lead_source)
    ):
        return "decision_relevant_parser_gaps"
    return "background_parser_debt"


def _canonical_bill_display(value: Any) -> str:
    match = re.match(r"^bill:(\d{4}):(camara|senado):(\d+)$", str(value or "").lower())
    if not match:
        return ""
    year, chamber, number = match.groups()
    chamber_label = "Cámara" if chamber == "camara" else "Senado"
    return f"PL {number}/{year} {chamber_label}"


def _bill_display_from_text(text: str) -> str:
    match = re.search(
        r"\bProyecto de Ley\s+(\d+)\s+de\s+(\d{4})\s+(C[aá]mara|Senado)\b",
        text,
        flags=re.IGNORECASE,
    )
    if not match:
        return ""
    number, year, chamber = match.groups()
    chamber_label = "Cámara" if chamber.lower().startswith(("cá", "ca")) else "Senado"
    return f"PL {number}/{year} {chamber_label}"


def _record_bill_display(record: dict[str, Any] | None) -> str:
    if not isinstance(record, dict):
        return ""
    for key in ("canonical_bill_id", "bill_id"):
        label = _canonical_bill_display(record.get(key))
        if label:
            return label

    refs = record.get("source_refs") or {}
    for artifact_ref in refs.get("artifact_refs", []) or []:
        if not isinstance(artifact_ref, dict):
            continue
        if artifact_ref.get("key") == "canonical_bill_id":
            label = _canonical_bill_display(artifact_ref.get("value"))
            if label:
                return label

    ctx = record.get("review_context") or {}
    origin = str(ctx.get("origin_id", ""))
    match = re.search(r"bill:(\d{4}):(camara|senado):(\d+)", origin)
    if match:
        year, chamber, number = match.groups()
        return _canonical_bill_display(f"bill:{year}:{chamber}:{number}")
    return ""


def _evidence_short_title(record: dict[str, Any] | None, bill_label: str) -> str:
    if not isinstance(record, dict):
        return ""
    for evidence in record.get("evidence", []) or []:
        if not isinstance(evidence, dict):
            continue
        label = normalize_markdown_text(str(evidence.get("label", "")))
        if bill_label.replace("PL ", "Proyecto de Ley ").split("/")[0] not in label:
            continue
        for sep in (" — ", " - "):
            if sep not in label:
                continue
            short = label.rsplit(sep, 1)[-1].strip()
            if short and len(short) <= 80 and not short.lower().startswith("proyecto"):
                return f"{bill_label} - {short}"
    return ""


def _compact_display_text(
    text: Any,
    record: dict[str, Any] | None = None,
    *,
    limit: int = 110,
) -> tuple[str, str]:
    """Return ``(display_text, full_text)`` for noisy legislative labels.

    ``full_text`` is non-empty only when the visible text was compacted; callers
    can render it in a details block while keeping the card/queue scannable.
    """
    full = normalize_markdown_text(str(text or ""))
    if len(full) <= limit:
        return full, ""
    bill_label = _record_bill_display(record) or _bill_display_from_text(full)
    if not bill_label:
        return full, ""
    return _evidence_short_title(record, bill_label) or bill_label, full


def _compact_claim_text(
    text: Any,
    record: dict[str, Any] | None,
    display_title: str,
    full_title: str,
    *,
    limit: int = 130,
) -> tuple[str, str]:
    full = normalize_markdown_text(str(text or ""))
    if len(full) <= limit:
        return full, ""
    if full_title and display_title and full_title in full:
        return full.replace(full_title, display_title, 1), full
    bill_label = _record_bill_display(record) or _bill_display_from_text(full)
    if not bill_label:
        return full, ""
    for prefix, marker in (
        ("Should ", " be reviewed alongside "),
        ("Could ", " become a forecastable "),
    ):
        if full.startswith(prefix) and marker in full:
            rest = full.split(marker, 1)[1]
            return f"{prefix}{bill_label}{marker}{rest}", full
    return bill_label, full


def _monitor_queue_source(art: dict[str, Any]) -> dict[str, str]:
    if art.get("_human_monitor_queue"):
        return {
            "label": "human",
            "file": "human_decisions.md",
            "daily_note": (
                "Parsed from human_decisions.md — recorded editorial priorities, "
                "not a promotion."
            ),
            "index_note": "Parsed from the latest run's human_decisions.md.",
        }
    if art.get("_candidate_monitor_queue"):
        return {
            "label": "candidate_questions",
            "file": "candidate_questions.md",
            "daily_note": (
                "Parsed from candidate_questions.md — reviewed monitor queue, "
                "not a promotion."
            ),
            "index_note": "Parsed from the latest run's candidate_questions.md.",
        }
    return {
        "label": "derived",
        "file": "",
        "daily_note": (
            "Derived from today's investigation leads and M2 review queue — what "
            "to sample next, not a promotion."
        ),
        "index_note": "Derived from the latest run's investigation leads and M2 review queue.",
    }


def derive_monitor_queue(
    art: dict[str, Any], limit: int = MONITOR_QUEUE_LIMIT
) -> list[dict[str, str]]:
    """Build a deterministic "what to sample next" queue from artifacts.

    Prefer explicit numbered queues from ``human_decisions.md``, then
    ``candidate_questions.md``. Otherwise fall back to a proxy that combines
    today's investigation leads with the top of the M2 review queue. It does not
    promote anything; it just collects what the artifacts already flagged for
    follow-up.
    """
    human_queue = [
        item for item in art.get("_human_monitor_queue") or [] if isinstance(item, dict)
    ]
    if human_queue:
        return human_queue[:limit]
    candidate_queue = [
        item
        for item in art.get("_candidate_monitor_queue") or []
        if isinstance(item, dict)
    ]
    if candidate_queue:
        return candidate_queue[:limit]

    items: list[dict[str, str]] = []
    seen: set[str] = set()

    for lead in _leads_of_type(art, "investigation_lead"):
        raw_label = (lead.get("title") or lead.get("claim_or_question") or "").strip()
        label, detail = _compact_display_text(raw_label, lead)
        seen_key = normalize_markdown_text(raw_label).lower()
        if not label or seen_key in seen:
            continue
        seen.add(seen_key)
        item = {
            "label": label,
            "kind": "investigation lead",
            "note": (lead.get("next_check") or "").strip(),
        }
        if detail:
            item["detail"] = detail
        items.append(item)

    ranked = art.get("m2_ranked_questions.json") or {}
    for entry in ranked.get("review_queue", []) or []:
        if not isinstance(entry, dict):
            continue
        raw_label = (
            entry.get("question_seed") or entry.get("canonical_bill_id") or ""
        ).strip()
        label, detail = _compact_display_text(raw_label, entry)
        seen_key = normalize_markdown_text(raw_label).lower()
        if not label or seen_key in seen:
            continue
        seen.add(seen_key)
        item = {
            "label": label,
            "kind": f"M2 {entry.get('bucket', 'review')}",
            "note": str(entry.get("canonical_bill_id") or ""),
        }
        if detail:
            item["detail"] = detail
        items.append(item)

    return items[:limit]


def count_forecast_drought(rows: list[RunRow]) -> int:
    """Count trailing monitoring runs, stopping at blocked or M3-ready runs."""
    streak = 0
    for row in reversed(rows):
        if row.m3_ready or row.decision_status.startswith("blocked_"):
            break
        streak += 1
    return streak


@dataclass
class ThemeCount:
    label: str
    family: str
    days: int
    dates: list[str] = field(default_factory=list)


def _aggregate(
    per_run: list[tuple[str, dict[str, Any]]],
    extract: Any,
) -> list[ThemeCount]:
    counts: dict[str, dict[str, Any]] = {}
    for date, art in per_run:
        seen: set[str] = set()
        for label, family in extract(art):
            label = (label or "").strip()
            if not label or label in seen:
                continue
            seen.add(label)
            bucket = counts.setdefault(label, {"family": family or "", "dates": []})
            bucket["dates"].append(date)
    out = [
        ThemeCount(label=label, family=v["family"], days=len(v["dates"]), dates=sorted(v["dates"]))
        for label, v in counts.items()
    ]
    out.sort(key=lambda t: (-t.days, t.label))
    return out


def aggregate_recurring_insights(
    per_run: list[tuple[str, dict[str, Any]]]
) -> list[ThemeCount]:
    def extract(art: dict[str, Any]):
        for lead in _leads_of_type(art, "analyst_insight"):
            ctx = lead.get("review_context") or {}
            yield lead.get("title") or lead.get("claim_or_question", "")[:80], ctx.get("family", "")

    return _aggregate(per_run, extract)


def aggregate_tension_cards(
    per_run: list[tuple[str, dict[str, Any]]]
) -> list[ThemeCount]:
    def extract(art: dict[str, Any]):
        cards = art.get("indicator_tension_cards.json") or []
        for card in cards if isinstance(cards, list) else []:
            if isinstance(card, dict):
                yield card.get("title") or card.get("card_id", ""), card.get("family", "")

    return _aggregate(per_run, extract)


def aggregate_source_issues(
    per_run: list[tuple[str, dict[str, Any]]]
) -> list[ThemeCount]:
    def extract(art: dict[str, Any]):
        for caveat in collect_source_caveats(art):
            label = caveat.get("source_name") or caveat.get("source_id", "")
            bucket = SOURCE_RELIABILITY_BUCKET_BY_ID.get(str(caveat.get("bucket", "")))
            yield label, (bucket or {}).get("label") or "; ".join(
                caveat.get("reasons", [])
            )

    return _aggregate(per_run, extract)


# --------------------------------------------------------------------------- #
# HTML helpers
# --------------------------------------------------------------------------- #
def _esc(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def _attr(value: Any) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def _safe_url(url: Any) -> str:
    """Return ``url`` only if it is a plausible http(s) link.

    Guards against malformed artifact data (e.g. a stringified dict that slipped
    into a ``url`` field) and against unsafe schemes such as ``javascript:``.
    Anything else degrades to plain text instead of a broken/unsafe href.
    """
    if isinstance(url, str) and (url.startswith("http://") or url.startswith("https://")):
        return url
    return ""


def _parse_date(value: Any) -> date | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return date.fromisoformat(value[:10])
    except ValueError:
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).date()
        except ValueError:
            return None


def _market_freshness_label(row: dict[str, Any], run_date: Any) -> str:
    freshness = str(row.get("freshness_status", ""))
    status = str(row.get("status", ""))
    observed = _parse_date(row.get("observed_date"))
    run = _parse_date(run_date)
    if status == "observed" and observed and run and observed < run:
        lag_days = (run - observed).days
        return "stale" if lag_days > MARKET_STALE_AFTER_DAYS else "lagged"
    return freshness


def _freshness_variant(freshness: str) -> str:
    return {
        "current": "ok",
        "lagged": "watch",
        "stale": "alert",
        "failed": "alert",
        "unparsed": "alert",
    }.get(freshness, "watch")


def _truncate(items: list[Any], limit: int) -> tuple[list[Any], int]:
    if len(items) <= limit:
        return items, 0
    return items[:limit], len(items) - limit


def _pill(text: str, variant: str = "") -> str:
    cls = "pill" + (f" pill--{variant}" if variant else "")
    return f'<span class="{cls}">{_esc(text)}</span>'


def _disposition_variant(disposition: str) -> str:
    return {
        "select_for_evidence_pack": "post",
        "monitor_or_research": "watch",
        "research_more_before_m3": "muted",
    }.get(disposition, "muted")


def _stat(value: Any, label: str, variant: str = "") -> str:
    cls = "stat__value" + (f" stat__value--{variant}" if variant else "")
    return (
        '<div class="stat">'
        f'<div class="{cls}">{_esc(value)}</div>'
        f'<div class="stat__label">{_esc(label)}</div>'
        "</div>"
    )


def _section(label: str, body: str, note: str = "", index: int = 0) -> str:
    note_html = f'<p class="section__note">{_esc(note)}</p>' if note else ""
    return (
        f'<section class="section" style="--i:{index}">'
        f'<div class="section__head"><h2 class="section__label">{_esc(label)}</h2>{note_html}</div>'
        f"{body}"
        "</section>"
    )


def _evidence_dl(evidence: list[Any]) -> str:
    shown, extra = _truncate([e for e in evidence if isinstance(e, dict)], EVIDENCE_LIMIT)
    if not shown:
        return ""
    rows: list[str] = []
    for item in shown:
        label = item.get("label") or item.get("source") or "evidence"
        value = item.get("value") or item.get("headline") or ""
        source = item.get("source") or ""
        url = _safe_url(item.get("url"))
        term = f'<a href="{_attr(url)}">{_esc(label)}</a>' if url else _esc(label)
        meta = f' <span class="dl__src">{_esc(source)}</span>' if source else ""
        rows.append(
            f'<div class="dl__row"><dt>{term}</dt>'
            f'<dd>{_esc(value)}{meta}</dd></div>'
        )
    extra_html = f'<p class="more">+{extra} more in source artifact</p>' if extra else ""
    return f'<dl class="dl">{"".join(rows)}</dl>{extra_html}'


def _caveats_list(caveats: list[Any]) -> str:
    shown, extra = _truncate([str(c) for c in caveats], CAVEAT_LIMIT)
    if not shown:
        return ""
    lis = "".join(f"<li>{_esc(c)}</li>" for c in shown)
    extra_html = f"<li class='more'>+{extra} more</li>" if extra else ""
    return f'<ul class="caveats">{lis}{extra_html}</ul>'


def _percent(value: Any) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return "n/a"
    return f"{float(value) * 100:.1f}%"


def _score(value: Any, *, signed: bool = False) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return "n/a"
    return f"{float(value):+.4f}" if signed else f"{float(value):.4f}"


def _render_evidence_refs(refs: Any) -> str:
    if not isinstance(refs, list):
        return ""
    rows: list[str] = []
    for ref in refs[:EVIDENCE_LIMIT]:
        if not isinstance(ref, dict):
            continue
        artifact = str(ref.get("artifact") or "artifact")
        locator = str(ref.get("locator") or "")
        note = str(ref.get("note") or "")
        detail = " · ".join(value for value in (locator, note) if value)
        rows.append(
            '<div class="dl__row">'
            f"<dt>{_esc(artifact)}</dt><dd>{_esc(detail)}</dd>"
            "</div>"
        )
    return f'<dl class="dl">{"".join(rows)}</dl>' if rows else ""


def _render_agent_intelligence(art: dict[str, Any], index: int) -> str:
    analysis = art.get("agent_analysis.json")
    if not isinstance(analysis, dict):
        return ""

    signal = analysis.get("strongest_changed_signal")
    signal = signal if isinstance(signal, dict) else {}
    disposition = str(analysis.get("overall_disposition") or "unknown")
    alternatives_list = _caveats_list(signal.get("alternative_explanations") or [])
    alternatives = (
        f'<h4 class="subhead">Alternative explanations</h4>{alternatives_list}'
        if alternatives_list
        else ""
    )
    falsifiers_list = _caveats_list(signal.get("falsifiers") or [])
    falsifiers = (
        f'<h4 class="subhead">Falsifiers</h4>{falsifiers_list}'
        if falsifiers_list
        else ""
    )
    signal_card = (
        '<article class="card">'
        '<div class="tags">'
        f'{_pill("LLM analysis", "watch")}'
        f'{_pill(disposition.replace("_", " "))}'
        "</div>"
        '<h3 class="card__title">Strongest changed signal</h3>'
        f'<p class="card__claim">{_esc(signal.get("signal") or "Not recorded.")}</p>'
        f'<p class="card__why">{_esc(signal.get("interpretation") or "")}</p>'
        f'{_render_evidence_refs(signal.get("evidence_refs"))}'
        f'{alternatives}{falsifiers}'
        "</article>"
    )

    reviews: list[str] = []
    for review in analysis.get("tension_card_reviews") or []:
        if not isinstance(review, dict):
            continue
        reviews.append(
            '<article class="card">'
            '<div class="tags">'
            f'{_pill("tension review", "watch")}'
            f'{_pill(str(review.get("disposition") or "unknown").replace("_", " "))}'
            "</div>"
            f'<h3 class="card__title">{_esc(review.get("card_id") or "Unknown card")}</h3>'
            f'<p class="card__claim">{_esc(review.get("assessment") or "")}</p>'
            f'<p class="card__why">{_esc(review.get("forecast_implication") or "")}</p>'
            "</article>"
        )

    relationship_cards: list[str] = []
    for relationship in analysis.get("relationships") or []:
        if not isinstance(relationship, dict):
            continue
        relationship_cards.append(
            '<article class="card">'
            '<div class="tags">'
            f'{_pill(str(relationship.get("type") or "relationship").replace("_", " "))}'
            "</div>"
            f'<h3 class="card__title">{_esc(relationship.get("relationship") or "Relationship")}</h3>'
            f'<p class="card__why">{_esc(relationship.get("interpretation") or "")}</p>'
            f'{_render_evidence_refs(relationship.get("evidence_refs"))}'
            f'{_caveats_list(relationship.get("caveats") or [])}'
            "</article>"
        )

    follow_up = analysis.get("official_source_follow_up")
    follow_up = follow_up if isinstance(follow_up, dict) else {}
    sources_checked = [
        source
        for source in follow_up.get("sources_checked") or []
        if isinstance(source, dict)
    ]
    source_rows = "".join(
        '<div class="dl__row">'
        f'<dt><a href="{_attr(_safe_url(source.get("url")))}">'
        f'{_esc(source.get("source_id") or "official source")}</a></dt>'
        f'<dd>{_esc(source.get("result") or "")}</dd>'
        "</div>"
        if _safe_url(source.get("url"))
        else '<div class="dl__row">'
        f'<dt>{_esc(source.get("source_id") or "official source")}</dt>'
        f'<dd>{_esc(source.get("result") or "")}</dd></div>'
        for source in sources_checked
    )
    follow_up_card = (
        '<article class="card">'
        f'<div class="tags">{_pill("bounded official follow-up", "ok")}</div>'
        f'<h3 class="card__title">{_esc(follow_up.get("candidate") or "Official-source follow-up")}</h3>'
        f'<p class="card__claim">{_esc(follow_up.get("bounded_scope") or "")}</p>'
        f'<p class="card__why">{_esc(follow_up.get("result") or "")}</p>'
        f'<dl class="dl">{source_rows}</dl>'
        "</article>"
    )

    candidate = analysis.get("public_interest_candidate")
    candidate = candidate if isinstance(candidate, dict) else {}
    candidate_card = (
        '<article class="card">'
        '<div class="tags">'
        f'{_pill("public-interest candidate", "watch")}'
        f'{_pill(str(candidate.get("disposition") or "unknown").replace("_", " "))}'
        "</div>"
        f'<h3 class="card__title">{_esc(candidate.get("candidate") or "No candidate recorded")}</h3>'
        f'<p class="card__why">{_esc(candidate.get("rationale") or "")}</p>'
        f'{_render_evidence_refs(candidate.get("evidence_refs"))}'
        f'{_caveats_list(candidate.get("missing_evidence") or [])}'
        "</article>"
    )

    cards = [signal_card, *reviews, *relationship_cards, follow_up_card, candidate_card]
    rationale = _esc(analysis.get("overall_rationale") or "")
    body = (
        f'<p class="section__summary">{rationale}</p>'
        f'<div class="cards">{"".join(cards)}</div>'
    )
    return _section(
        "Agent intelligence pass",
        body,
        note=(
            "Authored LLM judgment over the run artifacts. Internal analysis only; "
            "it cannot change the deterministic public-post or M3 gate."
        ),
        index=index,
    )


def _render_shadow_forecasts(art: dict[str, Any], index: int) -> str:
    analysis = art.get("agent_analysis.json")
    rows = [
        row
        for row in art.get("_shadow_forecast_log") or []
        if isinstance(row, dict)
    ]
    parse_errors = int(art.get("_shadow_forecast_log_parse_errors") or 0)
    summary = art.get("_shadow_experiment_summary")
    if not isinstance(analysis, dict) and not rows and not isinstance(summary, dict):
        return ""

    run_day = _parse_date(art.get("_run_date"))
    open_rows = [row for row in rows if row.get("status") == "open"]
    resolved_rows = [row for row in rows if row.get("status") == "resolved"]
    overdue = [
        row
        for row in open_rows
        if run_day
        and _parse_date(
            row.get("resolution_check_window_end")
            or row.get("resolution_deadline")
        )
        and _parse_date(
            row.get("resolution_check_window_end")
            or row.get("resolution_deadline")
        )
        < run_day
    ]

    current_rows = [row for row in rows if row.get("run_date") == art.get("_run_date")]
    cards: list[str] = []
    for row in current_rows:
        baseline = row.get("baseline") if isinstance(row.get("baseline"), dict) else {}
        cards.append(
            '<article class="card">'
            '<div class="tags">'
            f'{_pill("internal only", "watch")}'
            f'{_pill(str(row.get("status") or "unknown"))}'
            "</div>"
            f'<h3 class="card__title">{_esc(row.get("question") or "Shadow forecast")}</h3>'
            f'<p class="card__claim">Model {_percent(row.get("probability"))} · '
            f'baseline {_percent(baseline.get("probability"))}</p>'
            f'<p class="card__why">Resolver: {_esc(row.get("resolution_source") or "")}</p>'
            f'<p class="indicator__meta">deadline {_esc(row.get("resolution_deadline") or "n/a")} · '
            f'check through {_esc(row.get("resolution_check_window_end") or "n/a")}</p>'
            "</article>"
        )

    if not current_rows and isinstance(analysis, dict):
        disposition = str(analysis.get("overall_disposition") or "unknown")
        cards.append(
            '<article class="card">'
            f'<div class="tags">{_pill("internal disposition", "watch")}</div>'
            '<h3 class="card__title">No shadow forecast recorded today</h3>'
            f'<p class="card__claim">{_esc(disposition.replace("_", " "))}</p>'
            '<p class="card__why">Abstention is recorded rather than replaced by a quota-driven forecast.</p>'
            "</article>"
        )

    experiment_html = ""
    if isinstance(summary, dict):
        runs = summary.get("runs") if isinstance(summary.get("runs"), dict) else {}
        forecasts = (
            summary.get("shadow_forecasts")
            if isinstance(summary.get("shadow_forecasts"), dict)
            else {}
        )
        score_comparison = ""
        if forecasts.get("resolved_with_comparable_brier") or all(
            forecasts.get(field) is not None
            for field in (
                "model_brier_mean_comparable",
                "baseline_brier_mean_resolved",
                "brier_improvement_mean_resolved",
            )
        ):
            score_comparison = (
                '<p class="indicator__meta">Brier: model '
                f'{_score(forecasts.get("model_brier_mean_comparable"))} · baseline '
                f'{_score(forecasts.get("baseline_brier_mean_resolved"))} · '
                'improvement '
                f'{_score(forecasts.get("brier_improvement_mean_resolved"), signed=True)}</p>'
            )
        experiment_html = (
            '<article class="card">'
            f'<div class="tags">{_pill(str(summary.get("status") or "collecting").replace("_", " "), "ok")}</div>'
            '<h3 class="card__title">10-run experiment progress</h3>'
            f'<p class="card__claim">{_esc(runs.get("counted_decision_grade_runs") or 0)} / '
            f'{_esc(runs.get("target_decision_grade_runs") or 10)} decision-grade runs</p>'
            f'<p class="card__why">{_esc(forecasts.get("created") or 0)} created · '
            f'{_esc(forecasts.get("resolved") or 0)} resolved · '
            f'{_esc(forecasts.get("overdue") or 0)} overdue</p>'
            f'{score_comparison}'
            "</article>"
        )
        cards.append(experiment_html)

    warnings: list[str] = []
    if parse_errors:
        warnings.append(
            f"Shadow ledger contains {parse_errors} malformed row(s); counts may be incomplete."
        )
    if overdue:
        warnings.append(
            f"{len(overdue)} open shadow forecast(s) are past their resolution check window."
        )
    warning_html = _caveats_list(warnings)
    stats = (
        '<div class="stats">'
        + _stat(len(open_rows), "open shadows")
        + _stat(len(resolved_rows), "resolved shadows")
        + _stat(len(overdue), "overdue shadows", "post" if overdue else "muted")
        + "</div>"
    )
    links = (
        '<p class="more"><a href="../../forecasts/shadow_forecast_log.jsonl">Shadow ledger</a> · '
        '<a href="../../forecasts/shadow_experiment_summary.md">Experiment summary</a></p>'
    )
    return _section(
        "Internal shadow forecasting",
        stats + warning_html + f'<div class="cards">{"".join(cards)}</div>' + links,
        note=(
            "Protected internal experiment. These rows are never public posts and "
            "never write forecasts/forecast_log.jsonl."
        ),
        index=index,
    )


# --------------------------------------------------------------------------- #
# Daily view
# --------------------------------------------------------------------------- #
def _render_lead_card(lead: dict[str, Any], lead_type_variant: str) -> str:
    raw_title = lead.get("title") or lead.get("claim_or_question") or "(untitled lead)"
    title, full_title = _compact_display_text(raw_title, lead)
    raw_claim = lead.get("claim_or_question") or ""
    claim, full_claim = _compact_claim_text(raw_claim, lead, title, full_title)
    disposition = lead.get("disposition") or ""
    next_check = lead.get("next_check") or ""
    ctx = lead.get("review_context") or {}
    family = ctx.get("family") or ""

    tags = [_pill(lead.get("lead_type", "lead").replace("_", " "), lead_type_variant)]
    if disposition:
        tags.append(_pill(disposition.replace("_", " "), _disposition_variant(disposition)))
    if family:
        tags.append(_pill(family.replace("_", " ")))

    claim_html = (
        f'<p class="card__claim">{_esc(claim)}</p>'
        if claim and claim != title
        else ""
    )
    detail_rows = []
    if full_title:
        detail_rows.append(
            f'<details class="detail"><summary>Full title</summary><p>{_esc(full_title)}</p></details>'
        )
    if full_claim and full_claim != full_title:
        detail_rows.append(
            f'<details class="detail"><summary>Full claim</summary><p>{_esc(full_claim)}</p></details>'
        )
    detail_html = "".join(detail_rows)
    evidence_html = _evidence_dl(lead.get("evidence", []) or [])
    caveats_html = _caveats_list(lead.get("caveats", []) or [])
    next_html = (
        f'<p class="card__next"><span class="card__next-label">Next check</span>{_esc(next_check)}</p>'
        if next_check
        else ""
    )
    return (
        '<article class="card">'
        f'<div class="tags">{"".join(tags)}</div>'
        f'<h3 class="card__title">{_esc(title)}</h3>'
        f"{claim_html}"
        f"{detail_html}"
        f"{evidence_html}"
        f"{caveats_html}"
        f"{next_html}"
        "</article>"
    )


def _render_tension_cards(art: dict[str, Any], index: int) -> str:
    cards = art.get("indicator_tension_cards.json") or []
    if not isinstance(cards, list) or not cards:
        return ""
    blocks: list[str] = []
    for card in cards:
        if not isinstance(card, dict):
            continue
        tags = [_pill("tension card", "watch")]
        if card.get("family"):
            tags.append(_pill(str(card["family"]).replace("_", " ")))
        if card.get("severity"):
            tags.append(_pill(str(card["severity"])))
        evidence_html = _evidence_dl(card.get("evidence", []) or [])
        caveats_html = _caveats_list(card.get("caveats", []) or [])
        blocks.append(
            '<article class="card">'
            f'<div class="tags">{"".join(tags)}</div>'
            f'<h3 class="card__title">{_esc(card.get("title", card.get("card_id", "")))}</h3>'
            f'<p class="card__claim">{_esc(card.get("trigger", ""))}</p>'
            f'<p class="card__why">{_esc(card.get("why_it_matters", ""))}</p>'
            f"{evidence_html}"
            f"{caveats_html}"
            "</article>"
        )
    body = f'<div class="cards">{"".join(blocks)}</div>'
    return _section(
        "Indicator tension cards",
        body,
        note="Advisory cross-indicator screens only — review prompts, never probability inputs or conclusions.",
        index=index,
    )


def _render_m3_preflight_opportunities(art: dict[str, Any], index: int) -> str:
    payload = art.get("m3_preflight_opportunities.json") or {}
    opportunities = [
        item
        for item in payload.get("opportunities") or []
        if isinstance(item, dict)
    ]
    preflight_caveats = [
        item for item in payload.get("caveats") or [] if isinstance(item, dict)
    ]
    if not opportunities and not preflight_caveats:
        return ""

    blocks: list[str] = []
    for item in opportunities:
        tags = [_pill("preflight", "watch")]
        if item.get("urgency"):
            tags.append(
                _pill(
                    str(item["urgency"]),
                    "alert" if item["urgency"] == "imminent" else "watch",
                )
            )
        if item.get("disposition"):
            tags.append(_pill(str(item["disposition"]).replace("_", " ")))
        active_ids = [
            str(value)
            for value in item.get("active_forecast_ids") or []
            if value
        ]
        active_html = (
            "<p class=\"card__next\"><span class=\"card__next-label\">Already tracked</span>"
            f"{_esc(', '.join(active_ids))}</p>"
            if active_ids
            else ""
        )
        evidence_html = _evidence_dl(item.get("evidence", []) or [])
        resolver_html = _evidence_dl(item.get("resolution_sources", []) or [])
        linked_html = _evidence_dl(item.get("linked_tension_cards", []) or [])
        item_caveats = list(item.get("missing_evidence") or []) + list(
            item.get("guardrails") or []
        )
        caveats_html = _caveats_list(item_caveats)
        blocks.append(
            '<article class="card">'
            f'<div class="tags">{"".join(tags)}</div>'
            f'<h3 class="card__title">{_esc(item.get("title", item.get("opportunity_id", "")))}</h3>'
            f'<p class="indicator__meta">event date {_esc(item.get("event_date", ""))} · '
            f'{_esc(item.get("days_until_event", ""))} day(s) away</p>'
            f'<p class="card__claim">{_esc(item.get("question_seed", ""))}</p>'
            f'<p class="card__why">{_esc(item.get("why_now", ""))}</p>'
            f"{active_html}"
            f"{resolver_html}"
            f"{linked_html}"
            f"{evidence_html}"
            f"{caveats_html}"
            "</article>"
        )
    for caveat in preflight_caveats:
        detector = str(caveat.get("detector") or "unknown detector").replace("_", " ")
        reason = str(caveat.get("reason") or "unknown reason").replace("_", " ")
        blocks.append(
            '<article class="card">'
            f'<div class="tags">{_pill("coverage caveat", "alert")}</div>'
            '<h3 class="card__title">Schedule coverage caveat</h3>'
            f'<p class="card__claim">{_esc(detector)}</p>'
            f'<p class="card__why">{_esc(reason)}</p>'
            "</article>"
        )
    body = f'<div class="cards">{"".join(blocks)}</div>'
    return _section(
        "Upcoming M3 preflight opportunities",
        body,
        note=(
            "Scheduled-event prompts only. They ask whether to scaffold M3; "
            "they do not count as forecast questions or ready_for_m3."
        ),
        index=index,
    )


def _indicator_observation_from_row(row: dict[str, Any]) -> IndicatorObservation:
    components = [
        IndicatorComponent(
            component_id=str(component.get("component_id") or ""),
            name=str(component.get("name") or ""),
            status=str(component.get("status") or ""),
            source_name=str(component.get("source_name") or ""),
            source_url=str(component.get("source_url") or ""),
            period=str(component.get("period") or ""),
            release_date=component.get("release_date"),
            headline=str(component.get("headline") or ""),
            values=component.get("values") or {},
            freshness_status=str(component.get("freshness_status") or "unknown"),
            next_step=str(component.get("next_step") or ""),
        )
        for component in (row.get("components") or [])
        if isinstance(component, dict)
    ]
    return IndicatorObservation(
        indicator_id=str(row.get("indicator_id") or ""),
        name=str(row.get("name") or ""),
        category=str(row.get("category") or ""),
        status=str(row.get("status") or ""),
        frequency=str(row.get("frequency") or ""),
        source_name=str(row.get("source_name") or ""),
        source_url=str(row.get("source_url") or ""),
        period=str(row.get("period") or ""),
        release_date=row.get("release_date"),
        headline=str(row.get("headline") or ""),
        values=row.get("values") or {},
        freshness_status=str(row.get("freshness_status") or "unknown"),
        components=components,
        why_it_matters=str(row.get("why_it_matters") or ""),
        correlations=[str(item) for item in row.get("correlations") or []],
        next_step=str(row.get("next_step") or ""),
    )


def _indicator_alert_code(alert: str) -> str:
    match = re.match(r"`([^`]+)`", alert)
    return match.group(1).replace("_", " ") if match else alert.split(":", 1)[0]


def _indicator_alert_code_raw(alert: str) -> str:
    match = re.match(r"`([^`]+)`", alert)
    return match.group(1) if match else alert.split(":", 1)[0]


def _indicator_display_values(row: dict[str, Any]) -> list[tuple[str, Any]]:
    values = row.get("values") or {}
    if not isinstance(values, dict):
        return []
    priority = {
        "trm_usd_cop": [
            "trm_cop_per_usd",
            "seven_day_change_pct",
            "seven_day_change_cop",
            "daily_change_pct",
        ],
        "policy_rate_ibr": [
            "policy_rate_pct",
            "ibr_overnight_nominal_pct",
            "ibr_policy_spread_pp",
            "ibr_date",
        ],
        "ise_activity": ["ise_index", "annual_growth_pct"],
        "external_trade": ["observed_components", "total_components"],
    }.get(str(row.get("indicator_id") or ""), [])
    keys = [key for key in priority if key in values] + [
        key for key in sorted(values) if key not in set(priority)
    ]
    display: list[tuple[str, Any]] = []
    for key in keys:
        if key in {"components", "official_documents"}:
            continue
        value = values[key]
        if isinstance(value, (str, int, float)) or value is None:
            display.append((key, value))
        if len(display) >= 4:
            break
    if not display:
        observed = values.get("observed_components")
        total = values.get("total_components")
        if observed is not None and total is not None:
            display.append(("observed_components", f"{observed}/{total}"))
    return display


def _render_official_indicator_moves(art: dict[str, Any], index: int) -> str:
    rows = art.get("indicator_watch.json") or []
    if not isinstance(rows, list) or not rows:
        return ""

    observations_by_id: dict[str, IndicatorObservation] = {}
    original_rows: dict[str, dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, dict):
            continue
        observation = _indicator_observation_from_row(row)
        if observation.indicator_id:
            observations_by_id[observation.indicator_id] = observation
            original_rows[observation.indicator_id] = row
    observations = list(observations_by_id.values())

    blocks: list[str] = []
    for observation in observations:
        row = original_rows[observation.indicator_id]
        alerts = [
            alert
            for alert in _indicator_alerts(
                observation, observations, str(art.get("_run_date") or "")
            )
            if _indicator_alert_code_raw(alert) not in INDICATOR_COVERAGE_ALERT_CODES
        ]
        if (
            observation.status != "observed"
            or observation.freshness_status not in {"current", "unknown"}
            or not alerts
        ):
            continue
        status = observation.status
        freshness = observation.freshness_status
        tags = [_pill(status, "ok")]
        if freshness and freshness != status:
            tags.append(_pill(freshness, _freshness_variant(freshness)))
        tags.extend(_pill(_indicator_alert_code(alert), "watch") for alert in alerts)

        period_parts = [
            f"period {observation.period}" if observation.period else "",
            f"released {observation.release_date[:10]}" if observation.release_date else "",
        ]
        period_html = (
            f'<p class="indicator__meta">{_esc(" · ".join(p for p in period_parts if p))}</p>'
            if any(period_parts)
            else ""
        )
        value_rows = _indicator_display_values(row)
        values_html = (
            '<dl class="indicator__values">'
            + "".join(
                f"<div><dt>{_esc(key.replace('_', ' '))}</dt><dd>{_esc(value)}</dd></div>"
                for key, value in value_rows
            )
            + "</dl>"
            if value_rows
            else ""
        )
        source_url = _safe_url(observation.source_url)
        source_label = observation.source_name or "source"
        source_html = (
            f'<p class="indicator__source">Source: <a href="{_attr(source_url)}">{_esc(source_label)}</a></p>'
            if source_url
            else f'<p class="indicator__source">Source: {_esc(source_label)}</p>'
            if source_label
            else ""
        )
        next_html = (
            f'<p class="card__next"><span class="card__next-label">Next step</span>{_esc(observation.next_step)}</p>'
            if observation.next_step
            else ""
        )
        blocks.append(
            '<article class="card card--indicator">'
            f'<div class="tags">{"".join(tags)}</div>'
            f'<h3 class="card__title">{_esc(observation.name or observation.indicator_id)}</h3>'
            f"{period_html}"
            f'<p class="card__claim">{_esc(observation.headline)}</p>'
            f"{values_html}"
            f"{source_html}"
            f"{next_html}"
            "</article>"
        )

    if not blocks:
        return ""
    body = f'<div class="cards cards--indicator">{"".join(blocks)}</div>'
    return _section(
        "Official indicator moves",
        body,
        note="Observed official indicator alerts from indicator_watch.json only.",
        index=index,
    )


def _render_market_pricing(art: dict[str, Any], index: int) -> str:
    rows = art.get("market_pricing_watch.json") or []
    if not isinstance(rows, list) or not rows:
        return ""
    blocks: list[str] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        freshness = _market_freshness_label(row, art.get("_run_date"))
        status = str(row.get("status", ""))
        tags = []
        if status:
            tags.append(_pill(status, "ok" if status == "observed" else "alert"))
        if freshness and freshness != status:
            tags.append(_pill(freshness, _freshness_variant(freshness)))
        value = row.get("latest_close")
        unit = (row.get("values", {}) or {}).get("unit") or row.get("currency") or ""
        value_html = (
            f'<div class="market__value">{_esc(value)} <span class="market__unit">{_esc(unit)}</span></div>'
            if value is not None
            else ""
        )
        meta_parts = [
            f"observed {row.get('observed_date')}" if row.get("observed_date") else "",
            str(row.get("source_name") or ""),
        ]
        meta_html = (
            f'<p class="market__meta">{_esc(" · ".join(p for p in meta_parts if p))}</p>'
            if any(meta_parts)
            else ""
        )
        caveats_html = _caveats_list(row.get("caveats", []) or [])
        blocks.append(
            '<article class="card card--market">'
            f'<div class="tags">{"".join(tags)}</div>'
            f'<h3 class="card__title">{_esc(row.get("name", row.get("market_id", "")))}</h3>'
            f"{value_html}"
            f"{meta_html}"
            f'<p class="card__claim">{_esc(row.get("headline", ""))}</p>'
            f"{caveats_html}"
            "</article>"
        )
    body = f'<div class="cards cards--market">{"".join(blocks)}</div>'
    return _section(
        "Market-pricing context",
        body,
        note="Experimental, fail-closed context only. Not advice, not a ranking signal, not a probability input.",
        index=index,
    )


def _render_bundles(art: dict[str, Any], index: int) -> str:
    bundles = art.get("cooccurrence_bundles.json") or []
    if not isinstance(bundles, list) or not bundles:
        return ""
    shown, extra = _truncate([b for b in bundles if isinstance(b, dict)], BUNDLE_LIMIT)
    blocks: list[str] = []
    for bundle in shown:
        inputs = bundle.get("inputs", []) or []
        input_titles, more_inputs = _truncate(
            [str((i or {}).get("title", "")) for i in inputs if isinstance(i, dict)], 5
        )
        chips = "".join(_pill(t) for t in input_titles if t)
        more_html = f'<span class="more">+{more_inputs} more</span>' if more_inputs else ""
        blocks.append(
            '<article class="card">'
            f'<h3 class="card__title">{_esc(bundle.get("title", bundle.get("bundle_id", "")))}</h3>'
            f'<p class="card__claim">{_esc(bundle.get("description", ""))}</p>'
            f'<div class="tags tags--wrap">{chips}{more_html}</div>'
            "</article>"
        )
    extra_html = f'<p class="more">+{extra} more bundle(s) in cooccurrence_bundles.md</p>' if extra else ""
    body = f'<div class="cards">{"".join(blocks)}</div>{extra_html}'
    return _section(
        "Co-occurrence bundles",
        body,
        note="Neutral routing aids — ingredients that co-occurred today. Not a thesis, not causality.",
        index=index,
    )


def _render_source_caveats(art: dict[str, Any], index: int) -> str:
    caveats = collect_source_caveats(art)
    acceptance = art.get("acceptance_report.json") or {}
    issues = acceptance.get("issues", []) or []

    if not caveats and not issues:
        body = '<p class="empty">No source-health caveats today — coverage looks clean.</p>'
        return _section("Source-health caveats", body, index=index)

    caveat_html = _render_source_reliability_buckets(caveats)

    issue_rows: list[str] = []
    for issue in issues:
        if not isinstance(issue, dict):
            continue
        severity = str(issue.get("severity", ""))
        variant = "alert" if severity == "error" else "watch"
        issue_rows.append(
            '<li class="caveat">'
            f'{_pill(severity or "issue", variant)} '
            f'<span class="caveat__reason">{_esc(issue.get("message", issue.get("code", "")))}</span>'
            "</li>"
        )
    issue_html = (
        f'<h3 class="subhead">Acceptance issues</h3><ul class="caveat-list">{"".join(issue_rows)}</ul>'
        if issue_rows
        else ""
    )
    return _section(
        "Source-health caveats",
        caveat_html + issue_html,
        note="Where silence may mean 'we could not see', not 'nothing happened'.",
        index=index,
    )


def _render_source_reliability_buckets(caveats: list[dict[str, Any]]) -> str:
    blocks: list[str] = []
    for bucket in SOURCE_RELIABILITY_BUCKETS:
        bucket_id = bucket["id"]
        bucket_caveats = [c for c in caveats if c.get("bucket") == bucket_id]
        if not bucket_caveats:
            continue
        rows: list[str] = []
        for caveat in bucket_caveats:
            reason = "; ".join(caveat["reasons"])
            messages = "".join(
                f'<div class="caveat__msg">{_esc(m)}</div>'
                for m in caveat["messages"]
            )
            rows.append(
                f'<li class="caveat caveat--{_attr(bucket["variant"])}">'
                f'<div class="caveat__src">{_esc(caveat["source_name"])} '
                f'<code>{_esc(caveat["source_id"])}</code></div>'
                f'<div class="caveat__reason">{_esc(reason)}</div>'
                f"{messages}"
                "</li>"
            )
        blocks.append(
            '<div class="caveat-bucket">'
            f'<h3 class="subhead">{_esc(bucket["label"])} <code>{_esc(bucket_id)}</code></h3>'
            f'<p class="bucket__note">{_esc(bucket["note"])}</p>'
            f'<ul class="caveat-list caveat-list--{_attr(bucket_id)}">{"".join(rows)}</ul>'
            "</div>"
        )
    return "".join(blocks)


def _render_banner(decision: Decision) -> str:
    variant = (
        "blocked"
        if decision.status.startswith("blocked_")
        else "post"
        if decision.m3_ready
        else "monitor"
    )
    facts = "".join(f"<li>{_esc(f)}</li>" for f in decision.facts)
    recorded = decision.recorded_human_decision
    recorded_html = ""
    if recorded:
        parts = []
        if recorded.get("decision"):
            parts.append(f'recorded decision <code>{_esc(recorded["decision"])}</code>')
        if recorded.get("post_today"):
            parts.append(f'post today: <strong>{_esc(recorded["post_today"])}</strong>')
        if parts:
            recorded_html = (
                f'<p class="banner__recorded">Human notes — {", ".join(parts)} '
                "(see human_decisions.md).</p>"
            )
    return (
        f'<div class="banner banner--{variant}" style="--i:0">'
        f'<div class="banner__status">{_esc(decision.label)}</div>'
        f'<p class="banner__headline">{_esc(decision.headline)}</p>'
        f'<ul class="banner__facts">{facts}</ul>'
        f"{recorded_html}"
        "</div>"
    )


def _render_links(art: dict[str, Any], index: int) -> str:
    present = art.get("_present", set())
    artifact_links = [
        f'<li><a href="{_attr(name)}">{_esc(label)}</a> <code>{_esc(name)}</code></li>'
        for name, label in LINK_ARTIFACTS
        if name in present
    ]
    note_links = [
        f'<li><a href="{_attr(name)}">{_esc(label)}</a> <code>{_esc(name)}</code></li>'
        for name, label in HUMAN_NOTE_FILES
        if name in present
    ]
    blocks = ""
    if artifact_links:
        blocks += f'<ul class="linklist">{"".join(artifact_links)}</ul>'
    if note_links:
        blocks += (
            '<h3 class="subhead">Human notes (hand-written, not part of this generated view)</h3>'
            f'<ul class="linklist">{"".join(note_links)}</ul>'
        )
    return _section("Source artifacts", blocks, index=index)


def _render_queue_items(queue: list[dict[str, str]]) -> str:
    rows: list[str] = []
    for item in queue:
        detail = item.get("detail", "")
        detail_html = (
            '<details class="detail detail--queue">'
            f'<summary>Full item</summary><p>{_esc(detail)}</p></details>'
            if detail
            else ""
        )
        rows.append(
            '<li class="queue__item">'
            f'<div class="queue__label">{_esc(item["label"])}</div>'
            f'<div class="queue__meta">{_pill(item["kind"])}'
            f'<span class="queue__note">{_esc(item["note"])}</span></div>'
            f"{detail_html}"
            "</li>"
        )
    return "".join(rows)


def _render_forecast_resolution_queue(art: dict[str, Any], index: int) -> str:
    summary = derive_forecast_resolution_queue(art)
    total = summary["total_count"]
    parse_error_count = summary["parse_error_count"]
    if not total and not parse_error_count:
        return ""

    overdue = summary["overdue"]
    parse_warning = (
        '<p class="caveat__reason">'
        f'{_esc(parse_error_count)} forecast-log row(s) could not be parsed. '
        "Queue status is incomplete until the JSONL is repaired.</p>"
        if parse_error_count
        else ""
    )
    if overdue:
        rows: list[str] = []
        for item in overdue:
            probability = item.get("probability")
            probability_text = (
                f" · {float(probability):.0%} YES"
                if isinstance(probability, (int, float))
                else ""
            )
            source = item.get("resolution_source", "")
            source_html = (
                '<details class="detail detail--queue">'
                f"<summary>Resolver</summary><p>{_esc(source)}</p></details>"
                if source
                else ""
            )
            rows.append(
                '<li class="queue__item">'
                f'<div class="queue__label">{_esc(item["question"])}</div>'
                f'<div class="queue__meta">{_pill("overdue", "alert")}'
                f'<span class="queue__note">window ended {_esc(item["due_date"])} · '
                f'{_esc(item["days_overdue"])} days overdue{_esc(probability_text)} · '
                f'<code>{_esc(item["forecast_id"])}</code></span></div>'
                f"{source_html}"
                "</li>"
            )
        body = (
            f"{parse_warning}"
            f'<ol class="queue">{"".join(rows)}</ol>'
            '<p class="more">Resolve against the recorded criteria; do not infer '
            "health from an unchanged forecast-log hash.</p>"
        )
    elif parse_error_count:
        body = (
            f"{parse_warning}"
            '<p class="more">No overdue row was found among the forecast-log '
            "entries that parsed successfully.</p>"
        )
    else:
        body = (
            '<p class="empty">No tracked forecast is past its resolution check window.</p>'
            '<p class="more">'
            f'{_esc(summary["resolved_count"])} resolved · '
            f'{_esc(summary["pending_count"])} open within its window · '
            f"{_esc(total)} total tracked"
            "</p>"
        )

    return _section(
        "Forecast resolution queue",
        body,
        note=(
            "Derived from forecasts/forecast_log.jsonl for visibility only. "
            "It does not change M1, M2, M3, or the post decision."
        ),
        index=index,
    )


def _render_active_research_packs(art: dict[str, Any], index: int) -> str:
    packs = art.get("_active_research_packs") or []
    if not isinstance(packs, list) or not packs:
        return ""

    cards: list[str] = []
    for pack in packs:
        if not isinstance(pack, dict):
            continue
        gate = str(pack.get("gate") or "research_more")
        gate_variant = "watch" if gate == "research_more" else "post"
        link_path = str(pack.get("link_path") or "")
        link = (
            f'<a href="{_attr(link_path)}">Open evidence pack</a>'
            if link_path
            else ""
        )
        reason = str(pack.get("gate_reason") or "")
        reason_html = f'<p class="card__next">{_esc(reason)}</p>' if reason else ""
        cards.append(
            '<article class="card card--research">'
            '<div class="tags">'
            f'{_pill("research pack", "watch")}'
            f'{_pill(gate, gate_variant)}'
            "</div>"
            f'<h3 class="card__title">{_esc(pack.get("descriptor") or "Research case")}</h3>'
            f'<p class="card__claim">{_esc(pack.get("question") or "")}</p>'
            f'<p class="indicator__source">{_esc(pack.get("run_date") or "")} · {link}</p>'
            f"{reason_html}"
            "</article>"
        )
    if not cards:
        return ""
    return _section(
        "Active M3 research packs",
        f'<div class="cards">{"".join(cards)}</div>',
        note=(
            "Existing evidence packs explicitly kept active by human decisions. "
            "Research-stage only; no probability or forecast-log update."
        ),
        index=index,
    )


def render_daily_review_html(art: dict[str, Any]) -> str:
    """Render the per-run daily review HTML from a loaded artifact dict."""
    run_date = art.get("_run_date", "")
    row = summarize_run(art)
    decision = derive_decision(art)

    masthead = (
        '<header class="masthead">'
        '<p class="kicker">Colombia Forecasting Desk</p>'
        '<h1 class="title">Daily Review</h1>'
        '<div class="masthead__meta">'
        f"<span>{_esc(run_date)}</span>"
        f"<span>{_esc(row.sources_checked)} sources checked · {_esc(row.sources_failed)} failed</span>"
        f"<span>acceptance: {_esc(row.acceptance_status)}</span>"
        f"<span>generated {_esc(row.finished_at or 'n/a')}</span>"
        "</div>"
        "</header>"
    )

    stats = (
        '<div class="stats" style="--i:1">'
        + _stat(row.raw_items, "raw items")
        + _stat(row.cleaned_items, "cleaned")
        + _stat(row.clusters, "clusters")
        + _stat(row.candidates, "M1 candidates")
        + _stat(
            row.forecast_questions,
            "forecast questions",
            "post" if row.forecast_questions else "muted",
        )
        + _stat(row.analyst_insights, "analyst insights")
        + _stat(row.investigation_leads, "investigation leads")
        + _stat(row.tension_cards, "tension cards")
        + _stat(row.bundles, "bundles")
        + _stat(row.m3_preflight_opportunities, "M3 preflight")
        + _stat(row.market_observed, "market rows")
        + "</div>"
    )

    why_facts = "".join(f"<li>{_esc(f)}</li>" for f in decision.facts)
    why_body = f'<ul class="why">{why_facts}</ul>'
    why_section = _section(
        "Why no M3 today" if not decision.m3_ready else "M3 readiness",
        why_body,
        index=2,
    )

    insights = _leads_of_type(art, "analyst_insight")
    shown_insights, extra_insights = _truncate(insights, INSIGHT_LIMIT)
    insight_cards = "".join(_render_lead_card(lead, "insight") for lead in shown_insights)
    insight_extra = (
        f'<p class="more">+{extra_insights} more in analyst_leads.md</p>'
        if extra_insights
        else ""
    )
    insight_body = (
        f'<div class="cards">{insight_cards}</div>{insight_extra}'
        if shown_insights
        else '<p class="empty">No analyst insights recorded today.</p>'
    )
    insight_section = _section(
        "Top analyst insights",
        insight_body,
        note="Source-backed findings. These are not forecasts and carry no probability.",
        index=6,
    )

    investigations = _leads_of_type(art, "investigation_lead")
    shown_inv, extra_inv = _truncate(investigations, INVESTIGATION_LIMIT)
    inv_cards = "".join(_render_lead_card(lead, "watch") for lead in shown_inv)
    inv_extra = (
        f'<p class="more">+{extra_inv} more in analyst_leads.md</p>' if extra_inv else ""
    )
    inv_body = (
        f'<div class="cards">{inv_cards}</div>{inv_extra}'
        if shown_inv
        else '<p class="empty">No investigation leads recorded today.</p>'
    )
    inv_section = _section(
        "Top investigation leads",
        inv_body,
        note="Plausible leads that need more research before they could become insights or forecasts.",
        index=7,
    )

    queue = derive_monitor_queue(art)
    if queue:
        queue_source = _monitor_queue_source(art)
        queue_items = _render_queue_items(queue)
        queue_section = _section(
            f'Monitor queue ({queue_source["label"]})',
            f'<ol class="queue">{queue_items}</ol>',
            note=queue_source["daily_note"],
            index=8,
        )
    else:
        queue_section = ""

    brief = art.get("reader_brief.json")
    chart_data = art.get("brief_chart_data.json")
    coverage_note = coverage_note_for_run(art)
    if brief is not None and not validate_reader_brief(
        brief, run_date=run_date, chart_data=chart_data, coverage_note=coverage_note,
    ):
        def details(label: str, content: str) -> str:
            return f'<details class="reader-details"><summary>{_esc(label)}</summary>{content}</details>'

        body = (
            render_reader_brief_html(brief, chart_data=chart_data, coverage_note=coverage_note)
            + details("Daily analysis and decisions", masthead + _render_banner(decision)
                      + stats + why_section + _render_agent_intelligence(art, index=3)
                      + insight_section + inv_section + queue_section)
            + details("Forecasts and upcoming events", _render_shadow_forecasts(art, index=4)
                      + _render_forecast_resolution_queue(art, index=5)
                      + _render_active_research_packs(art, index=6)
                      + _render_m3_preflight_opportunities(art, index=7))
            + details("Economic indicators", _render_official_indicator_moves(art, index=8))
            + details("Source coverage", _render_source_caveats(art, index=11))
            + details("Indicator comparisons", _render_tension_cards(art, index=12))
            + details("Market context", _render_market_pricing(art, index=13))
            + details("Cross-source context", _render_bundles(art, index=14))
            + details("Source files", _render_links(art, index=15))
            + _footer()
        )
        return _page(f"Daily Review — {run_date}", body, reader_mode=True)

    body = (
        masthead
        + _render_banner(decision)
        + stats
        + why_section
        + _render_agent_intelligence(art, index=3)
        + _render_shadow_forecasts(art, index=4)
        + _render_forecast_resolution_queue(art, index=5)
        + _render_active_research_packs(art, index=6)
        + _render_m3_preflight_opportunities(art, index=7)
        + _render_official_indicator_moves(art, index=8)
        + insight_section
        + inv_section
        + queue_section
        + _render_source_caveats(art, index=11)
        + _render_tension_cards(art, index=12)
        + _render_market_pricing(art, index=13)
        + _render_bundles(art, index=14)
        + _render_links(art, index=15)
        + _footer()
    )
    return _page(f"Daily Review — {run_date}", body)


# --------------------------------------------------------------------------- #
# Global index view
# --------------------------------------------------------------------------- #
def _bar(days: int, total: int, label: str, sub: str = "") -> str:
    pct = int(round((days / total) * 100)) if total else 0
    sub_html = f'<span class="bar__sub">{_esc(sub)}</span>' if sub else ""
    return (
        '<li class="bar-row">'
        f'<div class="bar__label">{_esc(label)}{sub_html}</div>'
        '<div class="bar__track">'
        f'<div class="bar__fill" style="width:{pct}%"></div>'
        "</div>"
        f'<div class="bar__count">{days}/{total}</div>'
        "</li>"
    )


def _render_counts_table(rows: list[RunRow]) -> str:
    head = (
        "<thead><tr>"
        "<th>Date</th><th>Status</th><th class='num'>Raw</th><th class='num'>Clean</th>"
        "<th class='num'>Clusters</th><th class='num'>Leads</th><th class='num'>FQ</th>"
        "<th class='num'>Tension</th><th class='num'>Bundles</th>"
        "<th class='num'>Src fail</th><th>Accept.</th>"
        "</tr></thead>"
    )
    body_rows: list[str] = []
    for row in reversed(rows):  # newest first
        status_pill = (
            _pill("blocked / no post", "alert")
            if row.decision_status.startswith("blocked_")
            else _pill("review", "post") if row.m3_ready else _pill("monitor", "watch")
        )
        fq_cls = "num num--accent" if row.forecast_questions else "num num--zero"
        fail_cls = "num num--alert" if row.sources_failed else "num"
        accept_pill = (
            _pill(row.acceptance_status, "ok")
            if row.acceptance_status == "pass"
            else _pill(row.acceptance_status, "alert")
        )
        body_rows.append(
            "<tr>"
            f'<td><a href="{_attr(row.date + "/review.html")}">{_esc(row.date)}</a></td>'
            f"<td>{status_pill}</td>"
            f'<td class="num">{row.raw_items}</td>'
            f'<td class="num">{row.cleaned_items}</td>'
            f'<td class="num">{row.clusters}</td>'
            f'<td class="num">{row.analyst_leads}</td>'
            f'<td class="{fq_cls}">{row.forecast_questions}</td>'
            f'<td class="num">{row.tension_cards}</td>'
            f'<td class="num">{row.bundles}</td>'
            f'<td class="{fail_cls}">{row.sources_failed}</td>'
            f"<td>{accept_pill}</td>"
            "</tr>"
        )
    return f'<table class="table">{head}<tbody>{"".join(body_rows)}</tbody></table>'


def _render_recurring(title: str, items: list[ThemeCount], total: int, index: int, note: str) -> str:
    if not items:
        return ""
    shown, _ = _truncate(items, RECURRING_LIMIT)
    bars = "".join(_bar(t.days, total, t.label, t.family) for t in shown)
    return _section(title, f'<ul class="bars">{bars}</ul>', note=note, index=index)


def render_runs_index_html(run_dirs: list[Path]) -> str:
    """Render the recent-runs index from a list of run directories."""
    per_run = [(p.name, load_run_artifacts(p)) for p in run_dirs]
    rows = [summarize_run(art) for _, art in per_run]
    rows.sort(key=lambda r: r.date)

    if not rows:
        body = (
            '<header class="masthead"><p class="kicker">Colombia Forecasting Desk</p>'
            '<h1 class="title">Recent Runs</h1></header>'
            '<p class="empty">No dated run folders found.</p>' + _footer()
        )
        return _page("Recent Runs", body)

    latest = rows[-1]
    drought = count_forecast_drought(rows)
    total = len(rows)
    span = f"{rows[0].date} → {rows[-1].date}"

    masthead = (
        '<header class="masthead">'
        '<p class="kicker">Colombia Forecasting Desk</p>'
        '<h1 class="title">Recent Runs</h1>'
        '<div class="masthead__meta">'
        f"<span>{total} runs · {_esc(span)}</span>"
        f'<span><a href="{_attr(latest.date + "/review.html")}">latest daily review →</a></span>'
        "</div>"
        "</header>"
    )

    drought_variant = "monitor" if drought else "post"
    drought_headline = (
        f"{drought} consecutive monitoring run(s) with no M3-ready forecast question."
        if drought
        else "The most recent run carries an M3-ready signal."
    )
    banner = (
        f'<div class="banner banner--{drought_variant}" style="--i:0">'
        '<div class="banner__status">Forecast-question drought</div>'
        f'<p class="banner__headline">{_esc(drought_headline)}</p>'
        '<ul class="banner__facts">'
        f"<li>Window: last {total} run(s), {_esc(span)}.</li>"
        f"<li>Latest run recorded {latest.analyst_insights} insight(s) and "
        f"{latest.investigation_leads} investigation lead(s).</li>"
        "<li>A drought is expected: the desk only posts when an artifact clears the M3 gate.</li>"
        "</ul>"
        "</div>"
    )
    if latest.decision_status.startswith("blocked_"):
        latest_art = next(art for date, art in per_run if date == latest.date)
        banner = _render_banner(derive_decision(latest_art))

    counts_section = _section(
        "Counts over time",
        _render_counts_table(rows),
        note="Newest first. FQ = forecast-question leads. A column of zeros is the drought, by design.",
        index=1,
    )

    recurring_insights = _render_recurring(
        "Recurring analyst insights",
        aggregate_recurring_insights(per_run),
        total,
        index=2,
        note="How often each insight recurred across the window. Recurrence is a monitoring signal, not a forecast.",
    )
    recurring_tension = _render_recurring(
        "Repeated tension cards",
        aggregate_tension_cards(per_run),
        total,
        index=3,
        note="Advisory screens that keep firing. Persistent ≠ resolvable; still not a probability input.",
    )
    source_issues = _render_recurring(
        "Source reliability issues",
        aggregate_source_issues(per_run),
        total,
        index=4,
        note="Sources whose health repeatedly made silence unreliable across the window.",
    )

    queue = derive_monitor_queue(per_run[-1][1])
    if queue:
        queue_source = _monitor_queue_source(per_run[-1][1])
        queue_items = _render_queue_items(queue)
        queue_section = _section(
            "Active monitor queue (latest run)",
            f'<ol class="queue">{queue_items}</ol>',
            note=queue_source["index_note"],
            index=5,
        )
    else:
        queue_section = ""

    run_links = "".join(
        '<li class="queue__item">'
        f'<div class="queue__label"><a href="{_attr(row.date + "/review.html")}">{_esc(row.date)}</a></div>'
        f'<div class="queue__meta">{(_pill("review", "post") if row.m3_ready else _pill("monitor", "watch"))}'
        f'<span class="queue__note">{row.analyst_leads} leads · {row.tension_cards} tension cards</span></div>'
        "</li>"
        for row in reversed(rows)
    )
    links_section = _section(
        "Per-run reviews",
        f'<ol class="queue">{run_links}</ol>',
        index=6,
    )

    body = (
        masthead
        + banner
        + counts_section
        + recurring_insights
        + recurring_tension
        + source_issues
        + queue_section
        + links_section
        + _footer()
    )
    return _page("Recent Runs — Colombia Forecasting Desk", body)


# --------------------------------------------------------------------------- #
# Page scaffold
# --------------------------------------------------------------------------- #
def _footer() -> str:
    return (
        '<footer class="foot">'
        f"Generated deterministically by <code>scripts/render_review.py</code> "
        f"({SCHEMA_VERSION}) from run artifacts. The renderer makes no LLM or network call; "
        "the Agent intelligence pass is an explicitly authored input. "
        "Tension cards, market-pricing rows, and bundles are advisory context, "
        "never probability inputs."
        "</footer>"
    )


def _page(title: str, body: str, *, reader_mode: bool = False) -> str:
    return (
        "<!DOCTYPE html>\n"
        '<html lang="en">\n<head>\n'
        '<meta charset="utf-8">\n'
        '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
        f"<title>{_esc(title)}</title>\n"
        f"<style>{CSS + (READER_CSS if reader_mode else '')}</style>\n"
        "</head>\n"
        '<body>\n<div class="wrap">\n'
        f"{body}\n"
        "</div>\n</body>\n</html>\n"
    )


READER_CSS = """
html,body{max-width:100%;overflow-wrap:anywhere}
.wrap{width:100%;min-width:0}
.reader-brief{padding-bottom:28px;border-bottom:2px solid var(--rule-strong)}
.reader-brief h1{font-size:clamp(25px,4vw,36px);line-height:1.2;margin:12px 0 22px}
.reader-brief h2{font-family:var(--sans);font-size:16px;margin:22px 0 8px}
.reader-brief p,.reader-brief ul{margin:10px 0}
.reader-brief ul{padding-left:24px}
.reader-brief li{margin:10px 0}
.reader-brief__attention{font-family:var(--sans);font-weight:700;color:var(--ink)}
.reader-details{min-width:0;margin-top:18px;border:1px solid var(--rule);border-radius:8px;padding:14px 18px}
.reader-details>summary{cursor:pointer;font-family:var(--sans);font-weight:650}
.reader-details .masthead{margin-top:22px}
.reader-details .section{margin-top:24px}
.reader-details .title{font-size:28px}
.reader-details *{min-width:0;max-width:100%;overflow-wrap:anywhere}
.reader-details .pill{white-space:normal}
.reader-details .table{display:block;overflow-x:auto;width:100%;max-width:100%}
.reader-details pre{white-space:pre-wrap}
@media (max-width:680px){.reader-details{padding:12px}.wrap{padding:24px 16px 48px}}
"""


CSS = """
:root{
  --paper:#f2ede1; --card:#fbf8f0; --card-2:#f6f0e2;
  --ink:#211e18; --ink-soft:#5c5749; --ink-faint:#928c7c;
  --rule:#ddd5c2; --rule-strong:#cabfa6;
  --accent:#9c6611; --accent-soft:#f0e3c6;
  --link:#3a5a78; --alert:#963226; --alert-soft:#f1ddd5;
  --ok:#4e6b3d; --ok-soft:#e3ebd8; --watch:#9c6611; --watch-soft:#f3e8cf;
  --serif:"Charter","Iowan Old Style","Palatino Linotype",Palatino,Georgia,ui-serif,serif;
  --sans:ui-sans-serif,-apple-system,"Helvetica Neue","Segoe UI",system-ui,sans-serif;
  --mono:"SF Mono",ui-monospace,"JetBrains Mono",Menlo,Consolas,monospace;
}
*{box-sizing:border-box}
html{-webkit-text-size-adjust:100%}
body{
  margin:0; background:var(--paper); color:var(--ink);
  font-family:var(--serif); font-size:17px; line-height:1.6;
  background-image:radial-gradient(circle at 1px 1px, rgba(33,30,24,.035) 1px, transparent 0);
  background-size:22px 22px;
}
.wrap{max-width:1040px; margin:0 auto; padding:54px 28px 96px}
a{color:var(--link); text-decoration:none; border-bottom:1px solid rgba(58,90,120,.28)}
a:hover{border-bottom-color:var(--link)}
code{font-family:var(--mono); font-size:.82em; color:var(--ink-soft);
  background:rgba(33,30,24,.05); padding:.05em .35em; border-radius:3px}

/* Masthead */
.masthead{border-bottom:3px double var(--ink); padding-bottom:18px; margin-bottom:30px}
.kicker{font-family:var(--mono); text-transform:uppercase; letter-spacing:.22em;
  font-size:11.5px; color:var(--accent); margin:0 0 8px}
.title{font-family:var(--serif); font-weight:600; font-size:46px; line-height:1.02;
  letter-spacing:-.015em; margin:0}
.masthead__meta{display:flex; flex-wrap:wrap; gap:6px 20px; margin-top:14px;
  font-family:var(--mono); font-size:12px; color:var(--ink-faint)}
.masthead__meta a{color:var(--accent); border-bottom-color:rgba(156,102,17,.3)}

/* Banner */
.banner{background:var(--card); border:1px solid var(--rule); border-left:5px solid var(--accent);
  border-radius:4px; padding:22px 26px; margin-bottom:34px; box-shadow:0 1px 0 rgba(33,30,24,.04)}
.banner--monitor{border-left-color:var(--watch); background:linear-gradient(180deg,var(--watch-soft),var(--card) 70%)}
.banner--post{border-left-color:var(--ok); background:linear-gradient(180deg,var(--ok-soft),var(--card) 70%)}
.banner--blocked{border-left-color:var(--alert); background:linear-gradient(180deg,var(--alert-soft),var(--card) 70%)}
.banner__status{font-family:var(--mono); text-transform:uppercase; letter-spacing:.16em;
  font-size:12px; font-weight:600; color:var(--ink)}
.banner--monitor .banner__status{color:var(--accent)}
.banner--post .banner__status{color:var(--ok)}
.banner--blocked .banner__status{color:var(--alert)}
.banner__headline{font-size:21px; line-height:1.4; margin:8px 0 14px; max-width:60ch}
.banner__facts{margin:0; padding:0; list-style:none; display:grid; gap:6px}
.banner__facts li{font-family:var(--sans); font-size:14px; color:var(--ink-soft);
  padding-left:18px; position:relative}
.banner__facts li::before{content:"›"; position:absolute; left:2px; color:var(--accent)}
.banner__recorded{font-family:var(--sans); font-size:13.5px; color:var(--ink-soft);
  margin:14px 0 0; padding-top:12px; border-top:1px solid var(--rule)}

/* Stats */
.stats{display:grid; grid-template-columns:repeat(5,minmax(0,1fr)); gap:1px;
  background:var(--rule); border:1px solid var(--rule); border-radius:4px; overflow:hidden;
  margin-bottom:14px}
.stat{background:var(--card); padding:14px 12px; text-align:center}
.stat__value{font-family:var(--mono); font-size:26px; font-weight:600; line-height:1; letter-spacing:-.02em}
.stat__value--muted{color:var(--ink-faint)}
.stat__value--post{color:var(--ok)}
.stat__label{font-family:var(--sans); font-size:11px; text-transform:uppercase;
  letter-spacing:.08em; color:var(--ink-faint); margin-top:7px}

/* Sections */
.section{margin-top:42px}
.section__head{display:flex; align-items:baseline; gap:16px; flex-wrap:wrap;
  border-bottom:1px solid var(--rule); padding-bottom:10px; margin-bottom:20px}
.section__label{font-family:var(--mono); text-transform:uppercase; letter-spacing:.16em;
  font-size:13px; font-weight:600; color:var(--ink); margin:0; white-space:nowrap}
.section__note{font-style:italic; font-size:13.5px; color:var(--ink-faint); margin:0; flex:1}
.subhead{font-family:var(--mono); text-transform:uppercase; letter-spacing:.12em;
  font-size:11.5px; color:var(--ink-faint); margin:24px 0 10px}

/* Cards */
.cards{display:grid; gap:14px}
.cards--market{grid-template-columns:repeat(auto-fit,minmax(240px,1fr))}
.cards--indicator{grid-template-columns:repeat(auto-fit,minmax(260px,1fr))}
.card{background:var(--card); border:1px solid var(--rule); border-left:3px solid var(--rule-strong);
  border-radius:4px; padding:16px 18px}
.card--market{border-left-color:var(--link)}
.card--indicator{border-left-color:var(--accent)}
.card--research{border-left-color:var(--watch)}
.card__title{font-family:var(--serif); font-weight:600; font-size:18px; line-height:1.3;
  margin:8px 0 6px; letter-spacing:-.01em}
.card__claim{font-size:15px; color:var(--ink-soft); margin:0 0 10px}
.card__why{font-size:14px; color:var(--ink-faint); font-style:italic; margin:0 0 10px}
.card__next{font-family:var(--sans); font-size:13.5px; color:var(--ink-soft); margin:10px 0 0;
  padding-top:10px; border-top:1px dotted var(--rule)}
.card__next-label{font-family:var(--mono); text-transform:uppercase; letter-spacing:.1em;
  font-size:10px; color:var(--accent); display:block; margin-bottom:3px}
.market__value{font-family:var(--mono); font-size:24px; font-weight:600; margin:4px 0 8px}
.market__unit{font-size:13px; color:var(--ink-faint); font-weight:400}
.market__meta{font-family:var(--mono); font-size:11.5px; color:var(--ink-faint); margin:-2px 0 8px}
.indicator__meta,.indicator__source{font-family:var(--mono); font-size:11.5px;
  color:var(--ink-faint); margin:-2px 0 8px}
.indicator__values{display:grid; grid-template-columns:repeat(auto-fit,minmax(130px,1fr));
  gap:8px; margin:10px 0; font-family:var(--sans)}
.indicator__values div{border-top:1px dotted var(--rule); padding-top:7px}
.indicator__values dt{font-family:var(--mono); text-transform:uppercase; letter-spacing:.08em;
  font-size:9.5px; color:var(--ink-faint); margin-bottom:2px}
.indicator__values dd{margin:0; color:var(--ink); font-size:13.5px}
.detail{font-family:var(--sans); font-size:12.5px; color:var(--ink-soft);
  margin:8px 0 0; padding-top:8px; border-top:1px dotted var(--rule)}
.detail summary{font-family:var(--mono); text-transform:uppercase; letter-spacing:.08em;
  font-size:10px; color:var(--accent); cursor:pointer}
.detail p{margin:5px 0 0}
.detail--queue{border-top:0; padding-top:0; margin-top:2px}

/* Definition list (evidence) */
.dl{margin:10px 0 0; display:grid; gap:6px}
.dl__row{display:grid; grid-template-columns:minmax(120px,40%) 1fr; gap:12px;
  font-size:13.5px; padding:5px 0; border-top:1px solid rgba(33,30,24,.06)}
.dl dt{font-family:var(--sans); font-weight:600; color:var(--ink)}
.dl dd{margin:0; color:var(--ink-soft)}
.dl__src{color:var(--ink-faint); font-style:italic}

/* Caveats */
.caveats{margin:10px 0 0; padding:0 0 0 16px; list-style:none}
.caveats li{font-family:var(--sans); font-size:12.5px; color:var(--ink-faint);
  position:relative; padding:2px 0}
.caveats li::before{content:"–"; position:absolute; left:-14px; color:var(--accent)}

/* Pills */
.tags{display:flex; gap:6px; flex-wrap:wrap; align-items:center}
.tags--wrap{margin-top:10px}
.pill{font-family:var(--mono); text-transform:uppercase; letter-spacing:.07em;
  font-size:10px; font-weight:600; padding:3px 8px; border-radius:999px;
  background:rgba(33,30,24,.06); color:var(--ink-soft); white-space:nowrap}
.pill--post{background:var(--ok-soft); color:var(--ok)}
.pill--watch{background:var(--watch-soft); color:var(--accent)}
.pill--alert{background:var(--alert-soft); color:var(--alert)}
.pill--ok{background:var(--ok-soft); color:var(--ok)}
.pill--insight{background:#e2e9ef; color:var(--link)}
.pill--muted{background:rgba(33,30,24,.05); color:var(--ink-faint)}

/* why / lists */
.why{margin:0; padding:0; list-style:none; display:grid; gap:8px}
.why li{font-family:var(--sans); font-size:15px; color:var(--ink-soft);
  padding-left:20px; position:relative}
.why li::before{content:"■"; position:absolute; left:0; font-size:9px; top:6px; color:var(--accent)}
.empty{font-style:italic; color:var(--ink-faint)}
.more{font-family:var(--sans); font-size:12.5px; color:var(--ink-faint); font-style:italic; margin:8px 0 0}

/* Source caveats */
.caveat-list{margin:0; padding:0; list-style:none; display:grid; gap:10px}
.caveat-bucket + .caveat-bucket{margin-top:18px}
.bucket__note{font-family:var(--sans); font-size:12.5px; color:var(--ink-faint);
  margin:-4px 0 10px}
.caveat{background:var(--card); border:1px solid var(--rule); border-radius:4px; padding:12px 14px}
.caveat--alert{border-left:3px solid var(--alert)}
.caveat--watch{border-left:3px solid var(--watch)}
.caveat--muted{background:var(--card-2); border-style:dashed}
.caveat__src{font-family:var(--sans); font-weight:600; font-size:14px}
.caveat__reason{font-family:var(--sans); font-size:13.5px; color:var(--alert); margin-top:3px}
.caveat--watch .caveat__reason{color:var(--watch)}
.caveat--muted .caveat__reason{color:var(--ink-faint)}
.caveat__msg{font-family:var(--mono); font-size:11.5px; color:var(--ink-faint); margin-top:5px;
  word-break:break-word}

/* Queue */
.queue{margin:0; padding:0; list-style:none; counter-reset:q; display:grid; gap:10px}
.queue__item{display:grid; gap:4px; padding:12px 14px 12px 44px; position:relative;
  background:var(--card); border:1px solid var(--rule); border-radius:4px}
.queue__item::before{counter-increment:q; content:counter(q); position:absolute; left:14px; top:12px;
  font-family:var(--mono); font-size:13px; font-weight:600; color:var(--accent)}
.queue__label{font-size:15px; line-height:1.4}
.queue__meta{display:flex; gap:10px; align-items:center; flex-wrap:wrap}
.queue__note{font-family:var(--mono); font-size:11.5px; color:var(--ink-faint)}

/* Bars */
.bars{margin:0; padding:0; list-style:none; display:grid; gap:9px}
.bar-row{display:grid; grid-template-columns:1fr 160px auto; align-items:center; gap:14px}
.bar__label{font-size:14.5px}
.bar__sub{font-family:var(--mono); font-size:11px; color:var(--ink-faint); margin-left:8px;
  text-transform:uppercase; letter-spacing:.06em}
.bar__track{height:9px; background:rgba(33,30,24,.07); border-radius:999px; overflow:hidden}
.bar__fill{height:100%; background:linear-gradient(90deg,var(--accent),#c08a2e); border-radius:999px}
.bar__count{font-family:var(--mono); font-size:12.5px; color:var(--ink-soft); text-align:right}

/* Table */
.table{width:100%; border-collapse:collapse; font-size:13.5px}
.table th,.table td{padding:9px 10px; text-align:left; border-bottom:1px solid var(--rule)}
.table th{font-family:var(--mono); text-transform:uppercase; letter-spacing:.06em;
  font-size:10.5px; color:var(--ink-faint); font-weight:600; border-bottom:2px solid var(--rule-strong)}
.table .num{text-align:right; font-family:var(--mono)}
.table td.num{color:var(--ink-soft)}
.table .num--accent{color:var(--ok); font-weight:600}
.table .num--zero{color:var(--ink-faint)}
.table .num--alert{color:var(--alert); font-weight:600}
.table tbody tr:hover{background:var(--card-2)}

/* Footer */
.foot{margin-top:56px; padding-top:18px; border-top:1px solid var(--rule);
  font-family:var(--sans); font-size:12px; color:var(--ink-faint); line-height:1.6}

/* Motion */
@media (prefers-reduced-motion: no-preference){
  .banner,.stats,.section{opacity:0; transform:translateY(10px);
    animation:rise .5s cubic-bezier(.2,.7,.3,1) forwards; animation-delay:calc(var(--i,0) * 45ms)}
  @keyframes rise{to{opacity:1; transform:none}}
}
@media (max-width:680px){
  .title{font-size:34px}
  .stats{grid-template-columns:repeat(2,1fr)}
  .dl__row{grid-template-columns:1fr}
  .bar-row{grid-template-columns:1fr 90px auto; gap:10px}
  .table{font-size:12px}
  .table th:nth-child(3),.table td:nth-child(3),
  .table th:nth-child(4),.table td:nth-child(4){display:none}
}
"""
