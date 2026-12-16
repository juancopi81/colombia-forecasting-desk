from dataclasses import replace

import httpx
import pytest

from colombia_forecasting_desk.cleaner import clean
from colombia_forecasting_desk.config_loader import load_metasources
from colombia_forecasting_desk.editorial import build_editorial_checks
from colombia_forecasting_desk.fetchers import fetch_all
from colombia_forecasting_desk.pipeline import _rankable_items, build_source_health


ORIGIN = "https://www.presidencia.gov.co"
WAGE = "/prensa/Paginas/Salario-minimo-para-2027-aumenta-10-1-20261215.aspx"
EARLIER = "/prensa/Paginas/Anuncio-de-la-Presidencia-20261214.aspx"
CHALLENGE = "<html>Please enable JavaScript to view the page content. Your support ID is: 123.</html>"


@pytest.fixture
def source():
    return next(s for s in load_metasources("config/metasources.yaml") if s.id == "presidencia_noticias")


def _sitemap(*entries):
    rows = "".join(
        f"<url><loc>{url}</loc><lastmod>{modified}</lastmod></url>"
        for url, modified in entries
    )
    return f'<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">{rows}</urlset>'


def _fetch(source, response_by_url):
    requests = []

    def handler(request):
        url = str(request.url)
        requests.append(url)
        return response_by_url[url]

    with httpx.Client(transport=httpx.MockTransport(handler), follow_redirects=True) as client:
        items, failures = fetch_all([source], client)
    return requests, items, failures


def test_dated_articles_use_body_and_publication_day_not_last_edit(source):
    sitemap = _sitemap(
        (ORIGIN + EARLIER, "2026-12-16T12:00:00Z"),
        (ORIGIN + ":443" + WAGE, "2026-12-15T19:42:46Z"),
        (ORIGIN + WAGE, ""),
        ("https://example.org" + WAGE, ""),
        (ORIGIN + "/prensa/Paginas/Invalid-20261330.aspx", ""),
        (ORIGIN + "/prensa/Paginas/default.aspx", ""),
    )
    html = f"""
        <link rel="canonical" href="{ORIGIN}:443{WAGE}">
        <main><h1>Salario mínimo para 2027 aumenta 10,1%</h1>
        <div id="ZonaNoticia"><div class="contenidoPagina">
        El salario mensual será de $1.927.746 desde el 1 de enero de 2027.
        </div></div><footer>Unrelated links</footer></main>
    """
    requests, rows, failures = _fetch(replace(source, max_items=1), {
        source.url: httpx.Response(200, text=sitemap),
        ORIGIN + WAGE: httpx.Response(200, text=html),
    })
    assert requests == [source.url, ORIGIN + WAGE]
    assert not failures
    assert len(rows) == 1
    item = rows[0]
    assert item.published_at == "2026-12-15T00:00:00-05:00"
    assert item.metadata["content_extraction"] == "presidencia_article"
    assert item.title == "Salario mínimo para 2027 aumenta 10,1%"
    assert "$1.927.746" in item.raw_text
    assert "Unrelated" not in item.raw_text
    assert not clean(item, source).quality_notes


@pytest.mark.parametrize("response, status", [
    (httpx.Response(200, text=CHALLENGE), "blocked"),
    (httpx.Response(200, text="<h1>Missing article</h1>"), "missing_article"),
    (httpx.Response(200, text=f'<link rel="canonical" href="{ORIGIN}{EARLIER}">'), "different_article"),
    (httpx.Response(302, headers={"location": "https://example.org"}), "http_302"),
    (httpx.Response(403), "http_403"),
])
def test_unreadable_article_is_only_a_verification_lead(source, response, status):
    sitemap = _sitemap((ORIGIN + WAGE, ""), (ORIGIN + ":443" + WAGE, ""))
    requests, rows, failures = _fetch(source, {
        source.url: httpx.Response(200, text=sitemap), ORIGIN + WAGE: response,
    })
    assert requests == [source.url, ORIGIN + WAGE]
    assert not failures
    assert rows[0].metadata["content_extraction_error"] == status
    assert not rows[0].raw_text
    cleaned = [clean(rows[0], source)]
    assert not _rankable_items(cleaned)
    health = build_source_health([source], rows, cleaned, [], failures)[0]
    assert health.document_link_count == 1 and health.parsed_content_count == 0
    check = build_editorial_checks(cleaned, "2026-12-16")[0]
    assert check["topic"] == "minimum_wage"
    assert check["evidence"][0]["kind"] == "link_only"


@pytest.mark.parametrize("body, error", [
    (CHALLENGE, "BotBlockError"),
    (_sitemap(), "ValueError"),
    ("<html>Unrelated content</html>", "ValueError"),
])
def test_no_silent_success_for_missing_press_index(source, body, error):
    _, rows, failures = _fetch(source, {source.url: httpx.Response(200, text=body)})
    assert not rows
    assert [failure.error_class for failure in failures] == [error]
