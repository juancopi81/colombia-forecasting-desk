"""Dated Presidency press releases and their published article text."""
from __future__ import annotations

import re
from datetime import datetime
from urllib.parse import unquote, urljoin, urlsplit
from xml.etree import ElementTree as ET

import httpx
from bs4 import BeautifulSoup

from ..cleaner import normalize_whitespace
from ..models import Metasource, RawItem
from .common import BotBlockError, _detect_bot_block, _http_get, _make_id


_ORIGIN = "https://www.presidencia.gov.co"
_PRESS_PATH = re.compile(r"/prensa/Paginas/([^/]+)-(\d{8})\.aspx", re.I)


def _press_url(url: str) -> str | None:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or parsed.netloc.lower() not in {
        "www.presidencia.gov.co", "www.presidencia.gov.co:443",
    }:
        return None
    if not _PRESS_PATH.fullmatch(unquote(parsed.path)):
        return None
    return _ORIGIN + parsed.path


def _blocked(text: str) -> bool:
    return bool(_detect_bot_block(text)) or (
        "Your support ID is:" in text and "Please enable JavaScript" in text
    ) or "Su ID de soporte BOT es:" in text


def _article(client: httpx.Client, url: str) -> tuple[str, str, str]:
    try:
        response = client.get(url, follow_redirects=False, timeout=5)
    except httpx.HTTPError as exc:
        return "", "", type(exc).__name__
    if response.status_code != 200:
        return "", "", f"http_{response.status_code}"
    if _blocked(response.text):
        return "", "", "blocked"
    soup = BeautifulSoup(response.text, "html.parser")
    canonical = soup.select_one('link[rel="canonical"][href]')
    if canonical and _press_url(urljoin(url, canonical["href"])) != url:
        return "", "", "different_article"
    heading = soup.select_one("main h1")
    article = soup.select_one("#ZonaNoticia .contenidoPagina")
    if not heading or not article:
        return "", "", "missing_article"
    title = normalize_whitespace(heading.get_text(" ", strip=True))
    body = normalize_whitespace(article.get_text(" ", strip=True).replace("\u200b", ""))
    if not title or not body or body == title:
        return "", "", "missing_article"
    return title, body, "parsed"


def fetch_presidencia_news(
    source: Metasource, client: httpx.Client, fetched_at: str
) -> list[RawItem]:
    response = _http_get(client, source.url)
    if _blocked(response.text):
        raise BotBlockError("Presidency sitemap requires verification")
    root = ET.fromstring(response.content)
    releases = {}
    for entry in root.findall("{*}url"):
        url = _press_url((entry.findtext("{*}loc") or "").strip())
        if not url or url in releases:
            continue
        slug, stamp = _PRESS_PATH.fullmatch(unquote(urlsplit(url).path)).groups()
        try:
            day = datetime.strptime(stamp, "%Y%m%d").date()
        except ValueError:
            continue
        # A later edit may reorder releases within the day, never redate one.
        releases[url] = (day, entry.findtext("{*}lastmod") or "", slug)
    if not releases:
        raise ValueError("Presidency sitemap contains no dated press releases")

    items = []
    limit = source.max_items if source.max_items is not None else 12
    for url in sorted(releases, key=releases.get, reverse=True)[:limit]:
        day, modified, slug = releases[url]
        title, body, status = _article(client, url)
        metadata = {
            "extraction": "presidencia_sitemap",
            "source_page_url": source.url,
            "publication_date_basis": "article_url_day",
            "last_modified": modified,
            "article_status": status,
        }
        if body:
            metadata["content_extraction"] = "presidencia_article"
        else:
            # Retain the discovery clue for editorial review only.
            metadata["content_extraction_error"] = status
            title = slug.replace("-", " ")
        items.append(RawItem(
            id=_make_id(source.id, url, slug),
            source_id=source.id, source_name=source.name, source_type=source.type,
            url=url, title=title, fetched_at=fetched_at,
            published_at=f"{day}T00:00:00-05:00",
            raw_text=body, metadata=metadata,
        ))
    return items
