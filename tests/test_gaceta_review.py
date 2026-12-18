from datetime import datetime, timezone
import hashlib
from io import BytesIO

import httpx
from PIL import Image
import pytest

from colombia_forecasting_desk.analyst_leads import build_analyst_leads, render_analyst_leads
from colombia_forecasting_desk.cleaner import clean
from colombia_forecasting_desk.config_loader import load_metasources
from colombia_forecasting_desk.fetchers import fetch_all
from colombia_forecasting_desk.gaceta_review import render_pages, review_reason
from colombia_forecasting_desk.models import RunSummary
from colombia_forecasting_desk.pipeline import _rankable_items
from colombia_forecasting_desk.source_fetching import imprenta
from colombia_forecasting_desk.weekly_brief import _source_receipts


INDEX = """
<form id="formResumen" action="/gacetas/index.xhtml" method="post">
<input type="hidden" name="formResumen" value="formResumen">
<input type="hidden" name="javax.faces.ViewState" value="state">
<table><tr><td>2035</td><td>Senado de la República</td><td>18/12/2026</td>
<td></td><td><button name="formResumen:dataTableResumen:0:btnDescargarPdf">ui-button</button></td>
</tr></table></form>"""


def _scan():
    pages = [Image.new("RGB", (100, 150), color) for color in ("red", "blue", "green")]
    content = BytesIO()
    pages[0].save(content, format="PDF", save_all=True, append_images=pages[1:])
    return content.getvalue()


def _fetch(tmp_path, content):
    source = next(s for s in load_metasources("config/metasources.yaml") if s.id == "gacetas_congreso")

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, text=INDEX)
        return httpx.Response(200, content=content, headers={"content-type": "application/pdf"})

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        rows, failures = fetch_all([source], client=client, run_dir=tmp_path)
    assert not failures
    row, = rows
    return clean(row, source)


def test_overlapping_gaceta_is_reviewed_visually_and_never_ranked(tmp_path, monkeypatch):
    text = (
        "Gaceta del congreso 186 RREEPPÚÚBBLLIICCAA SSEENNAADDOO YY CCÁÁMMAARRAA "
        "PROYECTO DE LEY NÚMERO 111 DE 2016 CÁMARA por la cual se regula "
        "el ejercicio de la actuación como una profesión en Colombia."
    )
    monkeypatch.setattr(imprenta, "_extract_gaceta_pdf_text", lambda _: (text, "layout"))
    content = _scan()
    item = _fetch(tmp_path, content)
    assert not _rankable_items([item])
    assert "2016" not in item.clean_text and not item.metadata.get("project_records")
    visual = item.metadata["visual_review"]
    assert "Overlapping" in visual["reason"]
    pdf = tmp_path / visual["pdf"]
    assert pdf.read_bytes() == content
    assert visual["sha256"] == hashlib.sha256(content).hexdigest()
    assert visual["images"] == ["source-p1.png", "source-p3.png"]
    with Image.open(pdf.with_name("source-p1.png")) as cover:
        assert cover.getpixel((50, 50))[0] > 230
    assert render_pages(pdf, (2,))["images"] == ["source-p2.png"]
    with pytest.raises(ValueError):
        render_pages(pdf, (4,))
    receipts = _source_receipts(tmp_path, datetime.now(timezone.utc), [])
    assert len(receipts) == 1 and receipts[0]["hash_verified"]

    summary = RunSummary("2026-12-18", item.fetched_at, item.fetched_at, 1, 0, 1, 1, 0)
    leads = build_analyst_leads(summary, {}, cleaned_items=[item])
    check, = leads["editorial_checks"]
    assert check["topic"] == "gaceta_visual_review"
    assert check["evidence"][0]["kind"] == "link_only"
    assert "source-p3.png" in render_analyst_leads(leads)


def test_scanned_body_is_detected_even_with_a_readable_cover():
    assert "Scanned" in review_reason(_scan(), "Proyecto de ley", parsed=True)
    assert review_reason(b"regular", "PROYECTO DE LEY", parsed=True) is None


def test_bad_pdf_or_extractor_failure_cannot_hide_the_lead(tmp_path, monkeypatch):
    def failed(_):
        raise ValueError("unreadable")

    monkeypatch.setattr(imprenta, "_extract_gaceta_pdf_text", failed)
    item = _fetch(tmp_path, b"%PDF-1.7\nunreadable")
    visual = item.metadata["visual_review"]
    assert visual["error"] and "unreadable" in visual["reason"]
    assert not _rankable_items([item])
