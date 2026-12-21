"""Capture the press report, Senate record and any needed House cross-check."""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from bs4 import BeautifulSoup
import httpx

from .cleaner import fold_accents, normalize_whitespace
from .house_approvals import check_house_approvals
from .source_fetching.common import _current_legislature_label, _now_iso
from .source_fetching.congress import congress_article_body
from .source_fetching.registries import _extract_detail_label_values, _registry_project_records


REGISTRY = "https://leyes.senado.gov.co/api/"
_COMMITTEE = re.compile(r"\s+comisi[oó]n accidental de mediaci[oó]n\s*:\s*", re.I)


def _split_status(value: str | None) -> tuple[str, str]:
    """The Senate sometimes appends committee members in the same status cell."""
    parts = _COMMITTEE.split(normalize_whitespace(value or ""), maxsplit=1)
    return parts[0], parts[1] if len(parts) == 2 else ""


def _bill_matches(row: dict, requested: list[dict[str, str]]) -> bool:
    records = _registry_project_records(
        numero_senado=str(row.get("numero_senado") or ""),
        numero_camara=str(row.get("numero_camara") or ""),
    )
    return all(record in records for record in requested)


def _plenary_date(value: str | None) -> bool:
    if value:
        for fmt in ("%Y/%m/%d", "%Y-%m-%d", "%d/%m/%Y"):
            try:
                datetime.strptime(value, fmt)
                return True
            except ValueError:
                continue
    return False


def capture_congress_followup(
    output_dir: Path, *, article_url: str, senate: str, house: str,
    client: httpx.Client, legislature: str | None = None,
    check_house: bool = False,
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
        "article": None, "registry": None, "house_crosscheck": None, "notices": [],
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
        report["article"] = {
            "url": article_url,
            "body": congress_article_body(BeautifulSoup(article.text, "html.parser")),
        }
    except (httpx.HTTPError, ValueError) as exc:
        report["notices"].append(f"Direct article unavailable: {exc}")

    registry_notices = []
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
        detail_label, committee = _split_status(fields.get("estado"))
        search_label, _ = _split_status(str(row.get("estado") or ""))
        report["registry"] = {
            "url": str(detail.url), "title": row.get("titulo"),
            "senate": fields.get("numero_senado"), "house": fields.get("numero_camara"),
            "status": detail_label or None,
            "mediation_committee": committee or None,
            "senate_plenary_approval": fields.get("fecha_de_aprobacion_segundo_debate"),
            "house_plenary_approval": fields.get("fecha_de_aprobacion_segundo_debate_camara"),
        }
        status = fold_accents(detail_label.lower())
        search_status = fold_accents(search_label.lower())
        if not status:
            registry_notices.append("No status in the registry detail")
        elif search_status and status != search_status:
            registry_notices.append("Senate search and detail statuses disagree")
        if not all(_plenary_date(report["registry"][field]) for field in (
            "senate_plenary_approval", "house_plenary_approval",
        )):
            registry_notices.append("One or both Senate registry plenary dates are missing or invalid")
        elif re.search(r"pendiente.*debate|primer debate|en comision", status):
            registry_notices.append("Senate status conflicts with plenary dates")
    except (httpx.HTTPError, ValueError) as exc:
        registry_notices.append(f"Registry check unavailable: {exc}")

    report["notices"].extend(registry_notices)
    if check_house or registry_notices:
        # A registry gap must not erase press evidence or imply that no vote took place.
        identifiers = requested
        if report["registry"]:
            identifiers = _registry_project_records(
                numero_senado=report["registry"]["senate"],
                numero_camara=report["registry"]["house"],
            )
        try:
            report["house_crosscheck"] = check_house_approvals(
                client, identifiers, legislature, output_dir, preserve, report["notices"],
            )
        except (httpx.HTTPError, ValueError) as exc:
            report["notices"].append(f"House cross-check unavailable: {exc}")

    metadata = {"finished_at": _now_iso(), "sources": receipts}
    for name, data in (("receipts.json", metadata), ("capture.json", report)):
        (output_dir / name).write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return report
