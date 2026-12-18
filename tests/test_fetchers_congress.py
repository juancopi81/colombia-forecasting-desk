from dataclasses import replace

import httpx
import pytest

from colombia_forecasting_desk.cleaner import clean
from colombia_forecasting_desk.config_loader import load_metasources
from colombia_forecasting_desk.editorial import build_editorial_checks
from colombia_forecasting_desk.fetchers import fetch_all
from colombia_forecasting_desk.pipeline import _rankable_items, build_source_health


@pytest.fixture(scope="module")
def chambers():
    return {
        s.id: s for s in load_metasources("config/metasources.yaml")
        if s.id in {"camara_noticias", "senado_noticias"} and s.enabled
    }


def house_card(url):
    return f"""
    <article class="elementor-post">
      <h6 class="elementor-post__title"><a href="{url}">Avanza la aprobación del articulado</a></h6>
      <span class="elementor-post-date">16/12/2026</span>
    </article>"""


def test_chamber_votes_reach_review_with_distinct_direct_evidence(chambers):
    house = chambers["camara_noticias"]
    senate = chambers["senado_noticias"]
    article = "https://www.camara.gov.co/articulado/"
    motion = senate.url + "/7842-archivo"
    vote = senate.url + "/7844-votacion"
    pages = {
        house.url: house_card("/articulado/") + house_card(article + "?utm_source=dup")
        + house_card("https://example.com/other/") + house_card("/noticias/")
        + house_card("/over-limit/"),
        article: f"""
            <link rel="canonical" href="{article}">
            <meta property="article:published_time" content="2026-12-16T17:55:17-05:00">
            <p>Unrelated footer text</p>
            <div class="featured-image-content">
              <p>La Cámara aprobó un primer grupo de artículos del proyecto de ley.</p>
              <p>La votación de la ponencia fue de 105 a 40.</p>
            </div>""",
        senate.url: f"""
            <div class="blog">
              <div class="article"><h2><a href="{motion}">Plenaria niega archivo</a></h2>
                <time datetime="2026-12-16T19:21:37-05:00"></time></div>
              <ul><li><a href="/index.php/el-senado/noticias/7844-votacion">Rescate Económico</a></li>
                  <li><a href="?start=5">Siguiente</a></li></ul>
            </div>""",
        motion: '<div itemprop="articleBody"><p>Se negó el archivo, con 56 votos en contra y 28 a favor.</p></div>',
        vote: """
            <time itemprop="datePublished" datetime="2026-12-17T07:53:56-05:00"></time>
            <div itemprop="articleBody"><p>La plenaria aprobó un primer bloque de 33 artículos.</p></div>""",
    }

    def serve(request):
        return httpx.Response(200, text=pages.pop(str(request.url)))

    with httpx.Client(transport=httpx.MockTransport(serve)) as client:
        raw, errors = fetch_all([replace(house, max_items=1), senate], client)
    assert not errors and not pages
    assert [r.url for r in raw] == [article, motion, vote]
    assert raw[0].published_at == "2026-12-16T17:55:17-05:00"
    assert "105 a 40" in raw[0].raw_text and "footer" not in raw[0].raw_text
    assert "56 votos" in raw[1].raw_text and "33 artículos" in raw[2].raw_text
    cleaned = [clean(r, chambers[r.source_id]) for r in raw]
    checks = build_editorial_checks(cleaned, "2026-12-17")
    assert {c["topic"]: [e["url"] for e in c["evidence"]] for c in checks} == {
        "camara_votes": [article], "senado_votes": [vote, motion],
    }
    assert all(e["kind"] == "official_text" for c in checks for e in c["evidence"])
    assert not build_editorial_checks(cleaned, "2026-12-22")


@pytest.mark.parametrize("bad_page", [
    httpx.Response(403),
    httpx.Response(302, headers={"location": "https://example.com/"}),
    httpx.Response(200, text="Radware Bot Manager"),
    httpx.Response(200, text="<p>Navigation only</p>"),
    httpx.Response(200, text='<link rel="canonical" href="/another/"><div class="entry-content"><p>Wrong story</p></div>'),
])
def test_unreadable_article_stays_link_only_alongside_readable_article(chambers, bad_page):
    source = chambers["camara_noticias"]
    pages = {
        "/noticias/": httpx.Response(200, text=(
            house_card("//example.com/foreign/") + house_card("/blocked/")
            + house_card("/blocked/#dup") + house_card("/ok/")
        )),
        "/blocked/": bad_page,
        "/ok/": httpx.Response(200, text=(
            '<div class="entry-content"><p>La Cámara aprobó varios artículos en la plenaria de ayer.</p></div>'
        )),
    }
    with httpx.Client(
        transport=httpx.MockTransport(lambda req: pages.pop(req.url.path)), follow_redirects=True,
    ) as client:
        raw, errors = fetch_all([source], client)
    assert not errors and not pages
    assert not raw[0].raw_text and raw[0].metadata["content_extraction_error"]
    cleaned = [clean(r, source) for r in raw]
    rankable = _rankable_items(cleaned)
    assert rankable == cleaned[1:]
    health, = build_source_health([source], raw, cleaned, rankable, errors)
    assert health.content_mode == "mixed_with_parsed_content"
    assert health.document_link_count == health.parsed_content_count == 1
    check, = build_editorial_checks(cleaned, "2026-12-17")
    assert [e["kind"] for e in check["evidence"]] == ["official_text", "link_only"]


@pytest.mark.parametrize("body", ["Radware Bot Manager", "<a href='/'>Menú</a>"])
def test_inaccessible_news_listing_reports_failure(chambers, body):
    with httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, text=body))) as client:
        raw, errors = fetch_all([chambers["senado_noticias"]], client)
    assert not raw and len(errors) == 1
    assert errors[0].source_id == "senado_noticias"
