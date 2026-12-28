from __future__ import annotations

from urllib.parse import urlsplit

from .models import RawItem, SourceHealth

PDF_EXTENSIONS = (".pdf",)
SPREADSHEET_EXTENSIONS = (".xlsx", ".xls", ".csv", ".ods")
DOCUMENT_EXTENSIONS = (".doc", ".docx", ".ppt", ".pptx", ".zip")

LINK_ONLY_CONTENT_MODES = frozenset(
    {
        "pdf_links_only",
        "spreadsheet_links_only",
        "document_links_only",
    }
)


def raw_item_content_kind(item: RawItem) -> str:
    metadata = item.metadata or {}
    if metadata.get("content_extraction") or metadata.get("parsed_content"):
        return "parsed_content"
    if metadata.get("extraction") in (
        "imprenta_nacional_jsf_table", "presidencia_sitemap", "congress_press_listing",
    ):
        return "document_link"

    path = urlsplit(item.url).path.lower()
    if any(ext in path for ext in SPREADSHEET_EXTENSIONS):
        return "spreadsheet_link"
    if any(ext in path for ext in PDF_EXTENSIONS):
        return "pdf_link"
    if any(ext in path for ext in DOCUMENT_EXTENSIONS):
        return "document_link"
    return "html_or_api"


def is_unparsed_link_only_source(health: SourceHealth) -> bool:
    return (
        health.content_mode in LINK_ONLY_CONTENT_MODES
        and health.document_link_count > 0
        and health.parsed_content_count == 0
    )
