from __future__ import annotations

import re

from bs4 import BeautifulSoup

from .models import CleanedItem, Metasource, RawItem
from .tagger import fold_accents, tag_item

_TRUST_ROLE_TO_SIGNAL = {
    "official_signal": "official_update",
    "media_signal": "media_narrative",
    "polling_signal": "poll",
    "agenda_signal": "calendar_event",
    "resolution_source": "official_update",
    "legal_signal": "court_or_regulatory_movement",
    "regulatory_signal": "court_or_regulatory_movement",
    "civic_signal": "new_data",
}

SHORT_TEXT_THRESHOLD = 40
SUMMARY_MAX_CHARS = 280
UI_ARTIFACT_RE = re.compile(r"\bui-button\b", re.IGNORECASE)
TRAILING_SEPARATOR_RE = re.compile(r"(?:\s*\|\s*)+$")
IMPRENTA_INDEX_EXTRACTION = "imprenta_nacional_jsf_table"


def strip_html(text: str) -> str:
    if not text:
        return ""
    if "<" not in text:
        return text
    return BeautifulSoup(text, "html.parser").get_text(separator=" ", strip=True)


def normalize_whitespace(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def strip_ui_artifacts(text: str) -> str:
    without_controls = UI_ARTIFACT_RE.sub("", text)
    return normalize_whitespace(TRAILING_SEPARATOR_RE.sub("", without_controls))


def truncate_summary(text: str, max_chars: int = SUMMARY_MAX_CHARS) -> str:
    if len(text) <= max_chars:
        return text
    cut = text[:max_chars]
    last_space = cut.rfind(" ")
    if last_space >= max_chars * 0.6:
        cut = cut[:last_space]
    return cut.rstrip(" ,.;:-") + "…"


def signal_type_for(source: Metasource) -> str:
    if source.type == "legal":
        return "court_or_regulatory_movement"
    return _TRUST_ROLE_TO_SIGNAL.get(source.trust_role, "unknown")


def _is_opaque_imprenta_index(raw: RawItem) -> bool:
    return (
        raw.metadata.get("extraction") == IMPRENTA_INDEX_EXTRACTION
        and not raw.metadata.get("document_title")
        and not raw.metadata.get("content_extraction")
    )


def _is_unparsed_pdf_link(raw: RawItem) -> bool:
    return raw.metadata.get("pdf_parse_status") == "not_parsed"


def clean(raw: RawItem, source: Metasource) -> CleanedItem:
    title = normalize_whitespace(raw.title or "")
    clean_text = strip_ui_artifacts(strip_html(raw.raw_text or ""))
    if not clean_text and title:
        clean_text = title

    summary = truncate_summary(clean_text)

    notes: list[str] = []
    if not title:
        notes.append("low_quality:no_title")
    if len(clean_text) < SHORT_TEXT_THRESHOLD:
        notes.append("low_quality:short_text")
    if _is_opaque_imprenta_index(raw):
        notes.append("low_quality:missing_document_title")
    if _is_unparsed_pdf_link(raw):
        notes.append("low_quality:unparsed_pdf_link")
    if raw.metadata.get("extraction") == "presidencia_sitemap" and not raw.raw_text:
        notes.append("low_quality:unparsed_presidencia_link")
    if raw.metadata.get("extraction") == "congress_press_listing" and not raw.raw_text:
        notes.append("low_quality:unparsed_congress_link")
    if (
        raw.source_id == "gacetas_congreso"
        and raw.metadata.get("content_extraction") == "gaceta_pdf_text"
        and not raw.metadata.get("project_records")
    ):
        notes.append("low_quality:missing_project_identity")
    if (
        raw.source_id == "diario_oficial"
        and raw.metadata.get("content_extraction") == "diario_oficial_pdf_text"
        and not raw.metadata.get("legal_act_records")
    ):
        notes.append("low_quality:no_legal_act_records")
    quality_notes = ",".join(notes)
    tag_metadata = {
        **(raw.metadata or {}),
        "source_id": raw.source_id,
        "source_name": raw.source_name,
        "source_type": raw.source_type,
        "trust_role": source.trust_role,
    }
    detected_entities, detected_topics = tag_item(title, clean_text, tag_metadata)

    return CleanedItem(
        id=raw.id,
        source_id=raw.source_id,
        source_name=raw.source_name,
        source_type=raw.source_type,
        url=raw.url,
        title=title,
        fetched_at=raw.fetched_at,
        published_at=raw.published_at,
        clean_text=clean_text,
        summary=summary,
        signal_type=signal_type_for(source),
        country_relevance=source.country_relevance,
        quality_notes=quality_notes,
        detected_entities=detected_entities,
        detected_topics=detected_topics,
        trust_role=source.trust_role,
        priority=source.priority,
        metadata=dict(raw.metadata or {}),
    )
