from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
from urllib.parse import parse_qs

import httpx
from PIL import Image
import pytest

from colombia_forecasting_desk.congress_followup import capture_congress_followup
from colombia_forecasting_desk.weekly_brief import _source_receipts


ARTICLE = "https://www.senado.gov.co/index.php/el-senado/noticias/7823-regalias"
BILL = {"id": 10212, "numero_senado": "288/26", "numero_camara": "499/26", "type": "pdly"}
DETAIL = """
<table>
<tr><td>Número Senado</td><td>288/26</td><td>Número Cámara</td><td>499/26</td></tr>
<tr><td>Legislatura</td><td>2026-2027</td><td>Estado</td><td>PENDIENTE ENVIAR A SANCIÓN</td></tr>
<tr><td>Fecha de aprobación segundo debate:</td><td>2026/12/10</td></tr>
<tr><td>Fecha de aprobación segundo debate Cámara:</td><td>2026/12/09</td></tr>
</table>
"""


def capture(directory, handler, article=ARTICLE):
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        return capture_congress_followup(
            directory, article_url=article, senate="288/2026", house="0499/2026",
            legislature="2026-2027", client=client,
        )


@pytest.mark.parametrize(("url", "body"), [
    (ARTICLE, '<div itemprop="articleBody"><p>Votación 55 a 14</p></div>'),
    ("https://www.camara.gov.co/avanza-vigilancia/", '<div class="featured-image-content"><p>Votación 55 a 14</p></div>'),
])
def test_article_and_older_bill_detail_with_weekly_receipts(tmp_path, url, body):
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if str(request.url) == url:
            return httpx.Response(200, text="<h1>Headline</h1>" + body + "<aside>Other news</aside>")
        if request.url.path == "/api/search_pdly.php":
            assert request.method == "POST" and request.content == b"legislatura=2026-2027"
            other = dict(BILL, id=10214, numero_senado="290/26", numero_camara="422/26")
            return httpx.Response(200, json={"data": [other] * 21 + [BILL]})
        assert request.url.params["id"] == "10212"
        return httpx.Response(200, text=DETAIL)

    directory = tmp_path / "sources" / "followup"
    result = capture(directory, handler, url)
    assert len(calls) == 3
    assert result["notices"] == []
    assert result["article"] == {"url": url, "body": "Votación 55 a 14"}
    assert result["registry"]["status"] == "PENDIENTE ENVIAR A SANCIÓN"
    assert result["registry"]["senate_plenary_approval"] == "2026/12/10"
    assert result["registry"]["house_plenary_approval"] == "2026/12/09"
    assert json.loads((directory / "capture.json").read_text()) == result
    now = datetime.now(timezone.utc)
    receipts = _source_receipts(tmp_path, now, [])
    assert len(receipts) == 3 and all(r["hash_verified"] for r in receipts)
    assert _source_receipts(tmp_path, now - timedelta(days=1), []) == []
    with pytest.raises(FileExistsError):
        capture(directory, handler, url)
    assert len(calls) == 3


@pytest.mark.parametrize(("rows", "detail"), [
    ([], None),
    ([dict(BILL, numero_camara="422/26")], None),
    ([dict(BILL, numero_senado="288/25")], None),
    ([BILL, dict(BILL, id=10213)], None),
    ([BILL], DETAIL.replace("499/26", "422/26")),
    ([BILL], DETAIL.replace("2026-2027", "2025-2026")),
])
def test_unconfirmed_bill_identity_keeps_the_article_if_house_unavailable(tmp_path, rows, detail):
    def handler(request):
        if str(request.url) == ARTICLE:
            return httpx.Response(200, text='<div itemprop="articleBody"><p>Informe</p></div>')
        if request.url.host == "www.camara.gov.co":
            assert request.url.path == "/proyectos-de-ley/"
            return httpx.Response(503)
        if request.method == "POST":
            return httpx.Response(200, json={"data": rows})
        assert detail is not None
        return httpx.Response(200, text=detail)

    result = capture(tmp_path / "capture", handler)
    assert result["article"]["body"] == "Informe"
    assert result["registry"] is None and result["notices"]
    assert result["house_crosscheck"] is None
    assert any("House cross-check unavailable" in n for n in result["notices"])


@pytest.mark.parametrize("status", [200, 403])
def test_unreadable_press_page_still_checks_the_registry(tmp_path, status):
    def handler(request):
        if str(request.url) == ARTICLE:
            return httpx.Response(status, text="<h1>Senate approves bill</h1>")
        if request.method == "POST":
            return httpx.Response(200, json={"data": [BILL]})
        return httpx.Response(200, text=DETAIL)

    result = capture(tmp_path / "capture", handler)
    assert result["article"] is None and result["notices"]
    assert result["registry"]["status"] == "PENDIENTE ENVIAR A SANCIÓN"


def test_news_index_is_not_an_article(tmp_path):
    with pytest.raises(ValueError, match="direct HTTPS"):
        capture(tmp_path / "capture", pytest.fail, ARTICLE.rsplit("/", 1)[0])


HOUSE = "https://www.camara.gov.co/"
PDF = HOUSE + "wp-content/uploads/2026/12/proyectos-ley/gaceta_2035.pdf"
ERRATA = HOUSE + "wp-content/uploads/2026/12/FE-DE-ERRATAS-PL-328-26S-477-26C-F.pdf"
HOUSE_PDF = HOUSE + "wp-content/uploads/2026/12/TEXTO-APROBADO-PLENARIA-CAMARA-1.pdf"
REPORT = HOUSE + "wp-content/uploads/2026/12/FINAL-TEXTO-CONCILIADO_20_12_26_9-PM-1.pdf"
ROSTER = " COMISION ACCIDENTAL DE MEDIACION: H.S. A, B"
HOUSE_ROW = {
    "nro_camara": "477/2026C", "nro_senado": "328/2026S", "vigencia": "2026-2027",
    "link_web": "ley-rescate-economico", "tipo": "Ley Ordinaria",
}
HOUSE_PAGE = f"""
<div class="pl-nums-group">
<div class="pl-kpi-card"><span class="pl-kpi-label">Cámara</span><b class="pl-kpi-value">477/2026C</b></div>
<div class="pl-kpi-card"><span class="pl-kpi-label">Senado</span><b class="pl-kpi-value">328/2026S</b></div>
</div>
<div class="pl-kpi-card"><span class="pl-kpi-label">Legislatura</span><b class="pl-kpi-value">2026-2027</b></div>
<li class="pl-pub-item"><div class="pl-pub-title">Texto Aprobado en Primer Debate</div>
<a href="/wp-content/uploads/first.pdf">Documento</a></li>
<li class="pl-pub-item"><div class="pl-pub-title">Texto Aprobado Plenaria Senado:</div>
<div><a href="{PDF}">Documento</a><a href="http://svrpubindc.imprenta.gov.co/">Gaceta 2035/2026</a></div></li>
"""


def _publication(title, url):
    return f'<li class="pl-pub-item"><div class="pl-pub-title">{title}</div><a href="{url}">Documento</a></li>'


def _rescue(directory, *, rows=None, page=HOUSE_PAGE, missing=True, conflict=False,
            force=False, pdf_status=200, roster=""):
    def handler(request):
        url = str(request.url)
        if url == ARTICLE:
            return httpx.Response(200, text='<div itemprop="articleBody"><p>Artículo 7</p></div>')
        if request.url.path == "/api/search_pdly.php":
            bill = dict(BILL, numero_senado="328/26", numero_camara="477/26")
            if roster:
                bill["estado"] = "PENDIENTE ENVIAR A SANCIÓN"
            if conflict:
                bill["estado"] = "PRIMER DEBATE"
            return httpx.Response(200, json={"data": [bill]})
        if request.url.path == "/api/get_detalle_pdly.php":
            detail = DETAIL.replace("288/26", "328/26").replace("499/26", "477/26")
            if roster:
                detail = detail.replace("SANCIÓN", "SANCIÓN" + roster)
                if missing:
                    detail = detail.replace("2026/12/10", "2026/12/13").replace("2026/12/09", "")
            elif missing:
                detail = detail.replace("PENDIENTE ENVIAR A SANCIÓN", "CONCILIACIÓN")
                detail = detail.replace("2026/12/10", "").replace("2026/12/09", "")
            return httpx.Response(200, text=detail)
        if url == HOUSE + "proyectos-de-ley/":
            return httpx.Response(200, text="""PL_NONCE: 'abc'
                <select id="legislaturaField"><option value="42">2026-2027</option></select>""")
        if url == HOUSE + "wp-admin/admin-ajax.php":
            data = parse_qs(request.content.decode())
            assert data["legislatura"] == ["42"] and data["term"] == ["477"]
            return httpx.Response(200, json={"data": {"items": [HOUSE_ROW] if rows is None else rows}})
        if url == HOUSE + "ley-rescate-economico":
            return httpx.Response(200, text=page)
        assert url in {PDF, ERRATA, HOUSE_PDF, REPORT}
        output = BytesIO()
        Image.new("RGB", (100, 150), "blue").save(output, format="PDF")
        return httpx.Response(pdf_status, content=output.getvalue())

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        return capture_congress_followup(
            directory, article_url=ARTICLE, senate="328/2026", house="477/2026",
            legislature="2026-2027", client=client, check_house=force,
        )


def test_incomplete_senate_record_finds_only_the_matched_plenary_pdf(tmp_path):
    directory = tmp_path / "sources" / "followup"
    report = _rescue(directory)
    assert report["registry"]["status"] == "CONCILIACIÓN"
    assert not report["registry"]["senate_plenary_approval"] and report["notices"]
    check = report["house_crosscheck"]
    assert check["url"] == HOUSE + "ley-rescate-economico"
    text, = check["approved_texts"]
    assert text["chamber"] == "senado" and text["url"] == PDF
    assert text["review_required"] and (directory / text["images"][0]).exists()
    receipts = _source_receipts(tmp_path, datetime.now(timezone.utc), [])
    assert len(receipts) == 7 and all(r["hash_verified"] for r in receipts)


@pytest.mark.parametrize("options", [
    {"rows": [HOUSE_ROW, HOUSE_ROW]},
    {"rows": [dict(HOUSE_ROW, nro_senado="328/2025S")]},
    {"rows": [dict(HOUSE_ROW, link_web="https://example.org/other")]},
    {"page": HOUSE_PAGE.replace("477/2026C", "478/2026C")},
    {"page": HOUSE_PAGE.replace("2026-2027", "2025-2026")},
])
def test_house_crosscheck_requires_independent_exact_match(tmp_path, options):
    report = _rescue(tmp_path / "capture", **options)
    assert report["house_crosscheck"] is None
    assert report["article"] and report["registry"] and report["notices"]


@pytest.mark.parametrize("options", [{"force": True}, {"conflict": True}])
def test_complete_dates_do_not_hide_conflicts_or_block_manual_check(tmp_path, options):
    result = _rescue(tmp_path / "capture", missing=False, pdf_status=403, **options)
    doc, = result["house_crosscheck"]["approved_texts"]
    assert doc["review_required"] and "images" not in doc
    assert any("Could not preview" in n for n in result["notices"])


def test_untrusted_attachment_and_first_debate_are_not_plenary_evidence(tmp_path):
    report = _rescue(tmp_path / "capture", page=HOUSE_PAGE.replace(PDF, "https://example.org/a.pdf"))
    assert report["house_crosscheck"]["approved_texts"] == []
    assert report["notices"]


def test_december_21_separates_chamber_texts_corrections_and_reconciliation(tmp_path):
    page = (
        HOUSE_PAGE
        + _publication("Fe de Erratas al Texto Aprobado Plenaria Senado de la Republica:", ERRATA)
        + _publication("Texto Definitivo Plenaria, Cámara:", HOUSE_PDF)
        + _publication("Informe de conciliación del Proyecto de Ley N° 477 de 2026 Cámara - 328 de 2026 Senado.", REPORT)
        + _publication("Informe de conciliación del Proyecto de Ley 478 de 2026 Cámara", HOUSE + "wp-content/uploads/other.pdf")
    )
    directory = tmp_path / "sources" / "followup"
    result = _rescue(directory, page=page, roster=ROSTER)
    assert result["notices"] == ["One or both Senate registry plenary dates are missing or invalid"]
    assert result["registry"]["status"] == "PENDIENTE ENVIAR A SANCIÓN"
    assert result["registry"]["mediation_committee"] == "H.S. A, B"
    assert result["registry"]["senate_plenary_approval"] == "2026/12/13"
    assert not result["registry"]["house_plenary_approval"]
    check = result["house_crosscheck"]
    assert [(d["chamber"], d["url"]) for d in check["approved_texts"]] == [
        ("senado", PDF), ("camara", HOUSE_PDF),
    ]
    correction, = check["errata"]
    report, = check["reconciliation_reports"]
    assert correction["chamber"] == "senado" and correction["url"] == ERRATA
    assert report["url"] == REPORT
    docs = [*check["approved_texts"], correction, report]
    assert len({d["pdf"] for d in docs}) == 4
    assert all(d["review_required"] and (directory / d["images"][0]).exists() for d in docs)
    receipts = _source_receipts(tmp_path, datetime.now(timezone.utc), [])
    assert len(receipts) == 10 and all(r["hash_verified"] for r in receipts)


def test_committee_suffix_alone_does_not_trigger_house_search(tmp_path):
    result = _rescue(tmp_path / "capture", missing=False, roster=" Comisión Accidental de Mediación: A")
    assert result["house_crosscheck"] is None
    assert not result["notices"]


def test_committee_suffix_does_not_mask_real_conflict(tmp_path):
    result = _rescue(tmp_path / "capture", missing=False, conflict=True, roster=ROSTER)
    assert "Senate search and detail statuses disagree" in result["notices"]
    assert result["house_crosscheck"]


def test_ambiguous_reports_do_not_block_a_clear_senate_text(tmp_path):
    page = HOUSE_PAGE + _publication("Informe de conciliación", REPORT) + _publication(
        "Informe de conciliación", HOUSE + "wp-content/uploads/other.pdf",
    )
    result = _rescue(tmp_path / "capture", page=page)
    check = result["house_crosscheck"]
    assert check["approved_texts"][0]["images"]
    assert len(check["reconciliation_reports"]) == 2
    assert not any("pdf" in d for d in check["reconciliation_reports"])
    assert any("Ambiguous" in n for n in result["notices"])
