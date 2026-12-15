"""Capture a selected congressional press article and the exact bill's registry entry."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
import httpx

from .cleaner import normalize_whitespace
from .source_fetching.common import _current_legislature_label, _now_iso
from .source_fetching.registries import _extract_detail_label_values, _registry_project_records


REGISTRY = "https://leyes.senado.gov.co/api/"


def _article_body(html: str) -> str:
    soup = BeautifulSoup(html, "html.parser")
    bodies = soup.select('[itemprop="articleBody"], .featured-image-content, .entry-content')
    if len(bodies) != 1:
        raise ValueError("Expected one congressional article body")
    text = "\n".join(normalize_whitespace(p.get_text(" ", strip=True)) for p in bodies[0].find_all("p"))
    if not text.strip():
        raise ValueError("Congressional article has no readable paragraphs")
    return text


def _bill_matches(row: dict, requested: list[dict[str, str]]) -> bool:
    records = _registry_project_records(
        numero_senado=str(row.get("numero_senado") or ""),
        numero_camara=str(row.get("numero_camara") or ""),
    )
    return all(record in records for record in requested)


def capture_congress_followup(
    output_dir: Path, *, article_url: str, senate: str, house: str,
    client: httpx.Client, legislature: str | None = None,
) -> dict:
    """Keep press and registry evidence separate for editorial review, even on partial failure."""
    url = urlsplit(article_url)
    if url.scheme != "https" or url.netloc not in {
        "www.senado.gov.co", "senado.gov.co", "www.camara.gov.co", "camara.gov.co",
    } or url.path.rstrip("/") in {"", "/index.php/el-senado/noticias", "/noticias", "/prensa"}:
        raise ValueError("Provide the direct HTTPS link to a Senate or House article")
    if not (senate or house) or any(
        number and not re.fullmatch(r"\d{1,4}/20\d{2}", number) for number in (senate, house)
    ):
        raise ValueError("Supply at least one chamber's bill number in N/YYYY form")
    legislature = legislature or _current_legislature_label()
    if not re.fullmatch(r"20\d{2}-20\d{2}", legislature):
        raise ValueError("Supply the registry legislature in YYYY-YYYY form")
    requested = _registry_project_records(numero_senado=senate, numero_camara=house)
    output_dir.mkdir(parents=True, exist_ok=False)
    receipts = []
    report = {
        "requested": requested, "legislature": legislature,
        "article": None, "registry": None, "notices": [],
    }

    def preserve(name: str, response: httpx.Response) -> None:
        path = output_dir / name
        path.write_bytes(response.content)
        receipts.append({
            "url": str(response.url), "artifact": str(path.resolve()),
            "fetched_at": _now_iso(), "status_code": response.status_code,
            "sha256": hashlib.sha256(response.content).hexdigest(),
        })
        response.raise_for_status()

    try:
        article = client.get(article_url, follow_redirects=False)
        preserve("article.html", article)
        report["article"] = {"url": article_url, "body": _article_body(article.text)}
    except (httpx.HTTPError, ValueError) as exc:
        report["notices"].append(f"Direct article unavailable: {exc}")

    try:
        search = client.post(
            REGISTRY + "search_pdly.php", data={"legislatura": legislature}, follow_redirects=False
        )
        preserve("search.json", search)
        payload = search.json()
        rows = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise ValueError("Unexpected Senate registry response")
        # The scan includes only recent filings. A plenary vote can concern an older bill.
        matches = [
            row for row in rows if isinstance(row, dict) and row.get("type", "pdly") == "pdly"
            and _bill_matches(row, requested)
        ]
        if len(matches) != 1:
            raise ValueError(f"Expected one exact bill in {legislature}, found {len(matches)}")
        row = matches[0]
        if not str(row.get("id", "")).isdigit():
            raise ValueError("Missing Senate registry detail ID")
        detail = client.get(
            REGISTRY + "get_detalle_pdly.php", params={"id": row["id"]}, follow_redirects=False
        )
        preserve("registry.html", detail)
        fields = _extract_detail_label_values(detail.text)
        if not _bill_matches(fields, requested) or fields.get("legislatura") != legislature:
            raise ValueError("Registry detail does not confirm the requested bill and legislature")
        report["registry"] = {
            "url": str(detail.url), "title": row.get("titulo"),
            "senate": fields.get("numero_senado"), "house": fields.get("numero_camara"),
            "status": fields.get("estado"),
            "senate_plenary_approval": fields.get("fecha_de_aprobacion_segundo_debate"),
            "house_plenary_approval": fields.get("fecha_de_aprobacion_segundo_debate_camara"),
        }
        if not fields.get("estado"):
            report["notices"].append("No status in the registry detail")
    except (httpx.HTTPError, ValueError) as exc:
        report["notices"].append(f"Registry check unavailable: {exc}")

    metadata = {"finished_at": _now_iso(), "sources": receipts}
    for name, data in (("receipts.json", metadata), ("capture.json", report)):
        (output_dir / name).write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return report
