"""Collect chamber press reports separately from bill registries and agendas."""
from __future__ import annotations

from datetime import datetime
import re
from urllib.parse import urljoin, urlsplit
from zoneinfo import ZoneInfo

from bs4 import BeautifulSoup
import httpx

from ..cleaner import normalize_whitespace
from ..models import Metasource, RawItem
from .common import BotBlockError, _detect_bot_block, _http_get, _make_id


_BOGOTA = ZoneInfo("America/Bogota")
_NEWS_LINKS = {
    "camara_noticias": "article.elementor-post .elementor-post__title a[href]",
    "senado_noticias": ".blog .article h2 a[href], .blog li a[href]",
}


def congress_article_body(soup: BeautifulSoup) -> str:
    bodies = soup.select('[itemprop="articleBody"], .featured-image-content, .entry-content')
    if len(bodies) != 1:
        raise ValueError("Expected one congressional article body")
    text = "\n".join(normalize_whitespace(p.get_text(" ", strip=True)) for p in bodies[0].find_all("p"))
    if not text.strip():
        raise ValueError("Congressional article has no readable paragraphs")
    return text.strip()


def _article_url(source: Metasource, href: str) -> str | None:
    url = urlsplit(urljoin(source.url, href))
    if url.scheme != "https" or url.netloc != urlsplit(source.url).netloc:
        return None
    if source.id == "senado_noticias":
        if not re.fullmatch(r"/index\.php/el-senado/noticias/\d+-[\w%-]+/?", url.path):
            return None
    elif not re.fullmatch(r"/[\w%-]+/?", url.path) or url.path.rstrip("/") == "/noticias":
        return None
    return url._replace(query="", fragment="").geturl()


def _published(value: str) -> str | None:
    try:
        if "/" in value:
            day = datetime.strptime(value.strip(), "%d/%m/%Y")
            return day.replace(tzinfo=_BOGOTA).isoformat()
        stamp = datetime.fromisoformat(value)
        return (stamp if stamp.tzinfo else stamp.replace(tzinfo=_BOGOTA)).isoformat()
    except ValueError:
        return None


def _listing_date(link, source_id: str) -> str | None:
    if source_id == "camara_noticias":
        node = link.find_parent("article").select_one(".elementor-post-date")
        return _published(node.get_text(strip=True)) if node else None
    card = link.find_parent(class_="article")
    node = card.select_one("time[datetime]") if card else None
    return _published(node["datetime"]) if node else None


def _read_article(client: httpx.Client, url: str) -> tuple[str, str | None]:
    response = client.get(url, follow_redirects=False, timeout=6)
    response.raise_for_status()
    if _detect_bot_block(response.text):
        raise BotBlockError("Chamber article blocked")
    soup = BeautifulSoup(response.text, "html.parser")
    canonical = soup.select_one('link[rel="canonical"][href]')
    if canonical and urljoin(url, canonical["href"]).rstrip("/") != url.rstrip("/"):
        raise ValueError("Article canonical URL differs from the listing")
    meta = soup.select_one('meta[property="article:published_time"][content]')
    stamp = soup.select_one('time[itemprop="datePublished"][datetime]')
    published = _published(meta["content"]) if meta else None
    if not published and stamp:
        published = _published(stamp["datetime"])
    return congress_article_body(soup), published


def fetch_congress_news(
    source: Metasource, client: httpx.Client, fetched_at: str
) -> list[RawItem]:
    index = _http_get(client, source.url)
    if _detect_bot_block(index.text):
        raise BotBlockError("Chamber news listing blocked")
    soup = BeautifulSoup(index.text, "html.parser")
    limit = source.max_items if source.max_items is not None else 8
    items = []
    seen = set()
    for link in soup.select(_NEWS_LINKS[source.id]):
        if len(items) >= limit:
            break
        url = _article_url(source, link["href"])
        title = normalize_whitespace(link.get_text(" ", strip=True))
        if not url or not title or url.rstrip("/") in seen:
            continue
        seen.add(url.rstrip("/"))
        published = _listing_date(link, source.id)
        metadata = {"extraction": "congress_press_listing", "source_page_url": source.url}
        try:
            body, article_date = _read_article(client, url)
            published = article_date or published
            metadata["content_extraction"] = "congress_press_article"
        except (httpx.HTTPError, ValueError, BotBlockError) as exc:
            # Keep the listing as a lead even if other articles are readable.
            body = ""
            metadata["content_extraction_error"] = str(exc)
        items.append(RawItem(
            id=_make_id(source.id, url, title),
            source_id=source.id, source_name=source.name, source_type=source.type,
            url=url, title=title, fetched_at=fetched_at, published_at=published,
            raw_text=body, metadata=metadata,
        ))
    if not items and limit:
        raise ValueError("Chamber news listing contains no direct article links")
    return items
