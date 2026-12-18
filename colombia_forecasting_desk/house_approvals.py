"""Locate chamber-specific plenary documents on an independently matched House bill."""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
import re
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
import httpx

from .cleaner import fold_accents, normalize_whitespace
from .gaceta_review import render_pages
from .source_fetching.registries import (
    _camara_search_form,
    _extract_camara_legislature_options,
    _extract_camara_pl_nonce,
    _registry_project_records,
)


_ROOT = "https://www.camara.gov.co/"
_PLENARY = re.compile(
    r"texto (?:definitivo )?aprobado (?:en (?:la )?)?plenaria "
    r"(?:del? (?:la )?)?(senado|camara)\b"
)


def _house_url(value: str, *, pdf: bool = False) -> str | None:
    parsed = urlsplit(urljoin(_ROOT, value.strip()))
    if parsed.scheme != "https" or parsed.netloc != "www.camara.gov.co" or parsed.query:
        return None
    pattern = r"/wp-content/uploads/[\w./%-]+\.pdf" if pdf else r"/[\w%-]+/?"
    if not re.fullmatch(pattern, parsed.path, re.I):
        return None
    return parsed._replace(fragment="").geturl()


def _bill_row(payload: dict, requested: list[dict], legislature: str) -> tuple[dict, list[dict]]:
    data = payload.get("data") if isinstance(payload, dict) else None
    rows = data.get("items") if isinstance(data, dict) else None
    if not isinstance(rows, list) or int(data.get("total_pages") or 1) > 1:
        raise ValueError("Incomplete House search results")
    matches = []
    for row in rows:
        if not isinstance(row, dict) or row.get("vigencia") != legislature:
            continue
        if "acto legislativo" in str(row.get("tipo")).lower():
            continue
        records = _registry_project_records(
            numero_camara=str(row.get("nro_camara") or ""),
            numero_senado=str(row.get("nro_senado") or ""),
        )
        if all(key in records for key in requested):
            matches.append((row, records))
    if len(matches) != 1:
        raise ValueError(f"Expected one exact House bill in {legislature}, found {len(matches)}")
    return matches[0]


def _approved_texts(html: str, records: list[dict], legislature: str) -> list[dict]:
    soup = BeautifulSoup(html, "html.parser")
    numbers = {}
    terms = []
    for card in soup.select(".pl-kpi-card"):
        label = card.select_one(".pl-kpi-label")
        value = card.select_one(".pl-kpi-value")
        if not label or not value:
            continue
        key = fold_accents(label.get_text(strip=True).lower())
        text = value.get_text(strip=True)
        if key == "legislatura":
            terms.append(text)
        elif key in {"senado", "camara"} and card.find_parent(class_="pl-nums-group"):
            # Filing dates are separate cards with the same chamber labels.
            if re.fullmatch(r"\d{1,4}/(?:20)?\d{2}[CS]?", text, re.I):
                if key in numbers:
                    raise ValueError("Ambiguous House bill identifiers")
                numbers[key] = text
    detail = _registry_project_records(
        numero_camara=numbers.get("camara"), numero_senado=numbers.get("senado"),
    )
    if terms != [legislature] or detail != records:
        raise ValueError("House detail does not confirm the bill and legislature")

    documents = {}
    for item in soup.select(".pl-pub-item"):
        title = item.select_one(".pl-pub-title")
        if not title:
            continue
        label = normalize_whitespace(title.get_text(" ", strip=True))
        match = _PLENARY.match(fold_accents(label.lower()))
        if not match:
            continue
        for anchor in item.select("a[href]"):
            url = _house_url(anchor["href"], pdf=True)
            if url:
                chamber = match.group(1)
                documents[chamber, url] = {
                    "chamber": chamber, "label": label, "url": url, "review_required": True,
                }
    return list(documents.values())


def check_house_approvals(
    client: httpx.Client, requested: list[dict], legislature: str, output_dir: Path,
    preserve: Callable[[str, httpx.Response], None], notices: list[str],
) -> dict:
    index = client.get(_ROOT + "proyectos-de-ley/", follow_redirects=False)
    preserve("house-index.html", index)
    nonce = _extract_camara_pl_nonce(index.text)
    term_id = _extract_camara_legislature_options(index.text).get(legislature)
    if not nonce or not term_id:
        raise ValueError("House search form or requested legislature unavailable")
    number = next((r for r in requested if r["chamber"] == "Cámara"), requested[0])["number"]
    search = client.post(
        _ROOT + "wp-admin/admin-ajax.php", follow_redirects=False,
        data=_camara_search_form(nonce, term_id, limit=20, term=number),
    )
    preserve("house-search.json", search)
    row, records = _bill_row(search.json(), requested, legislature)
    url = _house_url(str(row.get("link_web") or ""))
    if not url:
        raise ValueError("No direct official House bill URL")
    detail = client.get(url, follow_redirects=False)
    preserve("house-bill.html", detail)
    links = _approved_texts(detail.text, records, legislature)
    result = {
        "url": url, "title": row.get("titulo"), "records": records,
        "legislature": legislature, "approved_texts": links,
    }
    if not links:
        notices.append("No usable plenary PDF on the matched House page. Vote status remains open.")
    for doc in links:
        chamber = doc["chamber"]
        if sum(d["chamber"] == chamber or d["url"] == doc["url"] for d in links) != 1:
            notices.append(f"Ambiguous {chamber} plenary documents. Check the links manually.")
            continue
        name = f"house-{chamber}.pdf"
        try:
            response = client.get(doc["url"], follow_redirects=False)
            preserve(name, response)
            if not response.content.startswith(b"%PDF-"):
                raise ValueError("Attachment is not a PDF")
            doc["pdf"] = name
            doc.update(render_pages(output_dir / name))
        except Exception as exc:
            # A broken attachment does not invalidate the matched bill page.
            notices.append(f"Could not preview {chamber} plenary document: {exc}")
    return result
