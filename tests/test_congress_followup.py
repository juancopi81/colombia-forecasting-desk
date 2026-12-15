from datetime import datetime, timedelta, timezone
import json

import httpx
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
def test_unconfirmed_bill_identity_keeps_the_article_only(tmp_path, rows, detail):
    def handler(request):
        if str(request.url) == ARTICLE:
            return httpx.Response(200, text='<div itemprop="articleBody"><p>Informe</p></div>')
        if request.method == "POST":
            return httpx.Response(200, json={"data": rows})
        assert detail is not None
        return httpx.Response(200, text=detail)

    result = capture(tmp_path / "capture", handler)
    assert result["article"]["body"] == "Informe"
    assert result["registry"] is None and result["notices"]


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
