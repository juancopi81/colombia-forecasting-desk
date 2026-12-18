from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from colombia_forecasting_desk.cleaner import clean
from colombia_forecasting_desk.fetchers import (
    _enrich_camara_agenda_pdfs,
    _extract_camara_agenda_entries_from_text,
    _extract_camara_agenda_pdf_links,
    fetch_html,
)
from tests.fetcher_helpers import _FakeBinaryResponse, _minimal_text_pdf

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures"
CAMARA_AGENDA_URL = "https://www.camara.gov.co/agenda-consolidada/"
EXPECTED_PDF_URL = (
    "https://www.camara.gov.co/wp-content/uploads/2026/04/"
    "AGENDA-LEGISLATIVA-DEL-27-AL-30-DE-ABRIL-DE-2026-MIERCOLES.pdf"
)


def _camara_source(sample_source):
    return replace(
        sample_source,
        id="camara_agenda_consolidada",
        name="Cámara — Agenda consolidada",
        type="calendar",
        url=CAMARA_AGENDA_URL,
        fetch_method="html",
    )


def _camara_agenda_pdf_text() -> str:
    return (
        "MIERCOLES 29 de abril TEMA: debate y votacion del "
        "Proyecto de Ley No. 562 de 2025 Camara, "
        "\"POR MEDIO DE LA CUAL SE FORTALECE LA POLITICA DE SALUD PUBLICA\". "
        "Autores: Representantes. La agenda contiene informacion suficiente "
        "para el analista y para el seguimiento oficial del Congreso."
    )


def test_extract_camara_agenda_pdf_link_from_embedpress_fixture(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    html = (
        FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
    ).read_text(encoding="utf-8")

    items = _extract_camara_agenda_pdf_links(
        html,
        CAMARA_AGENDA_URL,
        source,
        "2026-04-29T00:00:00Z",
    )

    assert len(items) == 1
    item = items[0]
    assert item.url == EXPECTED_PDF_URL
    assert item.published_at == "2026-04-27T00:00:00Z"
    assert item.title.startswith("Cámara agenda PDF — AGENDA LEGISLATIVA")
    assert "27 AL 30 DE ABRIL DE 2026" in item.title
    assert "MIÉRCOLES" in item.title
    assert item.raw_text.endswith("PDF body not parsed.")
    assert item.metadata["extraction"] == "camara_agenda_embedpress_pdf_link"
    assert item.metadata["document_link_type"] == "agenda_pdf"
    assert (
        item.metadata["pdf_discovery"]
        == "embedpress_iframe_data_src_file_param"
    )
    assert item.metadata["source_page_url"] == CAMARA_AGENDA_URL
    assert item.metadata["embedpress_viewer_url"].startswith(
        "https://www.camara.gov.co/wp-admin/admin-ajax.php?action=get_viewer"
    )
    assert item.metadata["agenda_title"].startswith("AGENDA LEGISLATIVA")
    assert item.metadata["pdf_parse_status"] == "not_parsed"
    assert "content_extraction" not in item.metadata
    assert "low_quality:unparsed_pdf_link" in clean(item, source).quality_notes


def test_extract_camara_agenda_entries_from_pdf_text(sample_source) -> None:
    source = _camara_source(sample_source)
    item = _extract_camara_agenda_pdf_links(
        (
            FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
        ).read_text(encoding="utf-8"),
        CAMARA_AGENDA_URL,
        source,
        "2026-04-29T00:00:00Z",
    )[0]

    entries = _extract_camara_agenda_entries_from_text(
        item,
        _camara_agenda_pdf_text(),
    )

    assert len(entries) == 1
    entry = entries[0]
    assert entry.published_at == "2026-04-29T00:00:00Z"
    assert "Proyecto de Ley 562 de 2025 Cámara" in entry.title
    assert entry.url == f"{EXPECTED_PDF_URL}#project-1"
    assert "official Cámara agenda PDF" in entry.raw_text
    assert entry.metadata["content_extraction"] == "camara_agenda_pdf"
    assert entry.metadata["extraction"] == "camara_agenda_pdf_entry"
    assert entry.metadata["agenda_source_url"] == CAMARA_AGENDA_URL
    assert entry.metadata["source_pdf_url"] == EXPECTED_PDF_URL
    assert entry.metadata["agenda_window_start"] == "2026-04-27T00:00:00Z"
    assert entry.metadata["agenda_window_end"] == "2026-04-30T00:00:00Z"
    assert entry.metadata["scheduled_date"] == "2026-04-29T00:00:00Z"
    assert entry.metadata["agenda_action_type"] == "votacion"
    assert entry.metadata["project_records"] == [
        {
            "kind": "Ley",
            "number": "562",
            "year": "2025",
            "chamber": "Cámara",
        }
    ]
    assert entry.metadata["document_title"] == (
        "POR MEDIO DE LA CUAL SE FORTALECE LA POLITICA DE SALUD PUBLICA"
    )
    assert entry.metadata["project_identity_status"] == "clean_project_identity"
    assert entry.metadata["has_clean_project_identity"] is True
    assert entry.metadata["follow_up_sources"][0]["source_id"] == (
        "camara_proyectos_ley_registry"
    )
    assert "pdf_parse_status" not in entry.metadata


def test_extract_camara_agenda_uses_short_section_date_inside_weekly_window(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    item = _extract_camara_agenda_pdf_links(
        (
            FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
        ).read_text(encoding="utf-8"),
        CAMARA_AGENDA_URL,
        source,
        "2026-08-31T00:00:00Z",
    )[0]
    item = replace(
        item,
        title=(
            "Cámara agenda PDF — AGENDA LEGISLATIVA DEL 31 DE AGOSTO "
            "AL 4 DE SEPTIEMBRE DE 2026"
        ),
        published_at="2026-09-04T00:00:00Z",
        metadata={
            **item.metadata,
            "agenda_title": (
                "AGENDA LEGISLATIVA DEL 31 DE AGOSTO "
                "AL 4 DE SEPTIEMBRE DE 2026"
            ),
        },
    )
    text = (
        FIXTURE_DIR
        / "camara_agenda_consolidada"
        / "2026-08-31_short_day_excerpt.txt"
    ).read_text(encoding="utf-8")

    entries = _extract_camara_agenda_entries_from_text(item, text)

    assert len(entries) == 1
    entry = entries[0]
    assert entry.published_at == "2026-09-02T00:00:00Z"
    assert entry.metadata["agenda_window_start"] == "2026-08-31T00:00:00Z"
    assert entry.metadata["agenda_window_end"] == "2026-09-04T00:00:00Z"
    assert entry.metadata["scheduled_date"] == "2026-09-02T00:00:00Z"
    assert entry.title.startswith("Cámara agenda 2026-09-02")


def test_extract_camara_agenda_rejects_short_date_outside_weekday_match(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    item = _extract_camara_agenda_pdf_links(
        (
            FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
        ).read_text(encoding="utf-8"),
        CAMARA_AGENDA_URL,
        source,
        "2026-08-31T00:00:00Z",
    )[0]
    item = replace(
        item,
        title=(
            "Cámara agenda PDF — AGENDA LEGISLATIVA DEL 31 DE AGOSTO "
            "AL 4 DE SEPTIEMBRE DE 2026"
        ),
        published_at="2026-09-04T00:00:00Z",
        metadata={
            **item.metadata,
            "agenda_title": (
                "AGENDA LEGISLATIVA DEL 31 DE AGOSTO "
                "AL 4 DE SEPTIEMBRE DE 2026"
            ),
        },
    )
    text = (
        FIXTURE_DIR
        / "camara_agenda_consolidada"
        / "2026-08-31_short_day_excerpt.txt"
    ).read_text(encoding="utf-8").replace("MIERCOLES 02", "MIERCOLES 03")

    entries = _extract_camara_agenda_entries_from_text(item, text)

    assert len(entries) == 1
    entry = entries[0]
    assert entry.metadata["scheduled_date"] is None
    assert entry.published_at == "2026-08-31T00:00:00Z"
    assert entry.title.startswith("Cámara agenda window")


@pytest.mark.parametrize(
    "agenda_title, heading, window_start, window_end, scheduled_date",
    [
        (
            "SEMANA DEL 27 ABRIL AL 30 DE ABRIL DE 2026",
            "MIERCOLES 29",
            "2026-04-27",
            "2026-04-30",
            "2026-04-29",
        ),
        (
            "SEMANA DEL 28 SEPTIEMBRE AL 2 DE OCTUBRE DE 2026.",
            "MARTES 29",
            "2026-09-28",
            "2026-10-02",
            "2026-09-29",
        ),
        (
            "SEMANA DEL 28 SEPTIEMBRE AL 2 DE OCTUBRE DE 2026.",
            "JUEVES 01",
            "2026-09-28",
            "2026-10-02",
            "2026-10-01",
        ),
        (
            "SEMANA DEL 28 DICIEMBRE AL 2 DE ENERO DE 2027",
            "MARTES 29",
            "2026-12-28",
            "2027-01-02",
            "2026-12-29",
        ),
        (
            "SEMANA DEL 28 DICIEMBRE AL 2 DE ENERO DE 2027",
            "VIERNES 01",
            "2026-12-28",
            "2027-01-02",
            "2027-01-01",
        ),
    ],
)
def test_extract_camara_agenda_accepts_start_month_without_de(
    make_raw,
    agenda_title,
    heading,
    window_start,
    window_end,
    scheduled_date,
) -> None:
    item = make_raw(
        title=f"Cámara agenda PDF — {agenda_title}",
        published_at=f"{window_end}T00:00:00Z",
        metadata={"agenda_title": agenda_title},
    )
    text = _camara_agenda_pdf_text().replace("MIERCOLES 29 de abril", heading)

    entry = _extract_camara_agenda_entries_from_text(item, text)[0]

    assert entry.metadata["agenda_window_start"] == f"{window_start}T00:00:00Z"
    assert entry.metadata["agenda_window_end"] == f"{window_end}T00:00:00Z"
    assert entry.metadata["scheduled_date"] == f"{scheduled_date}T00:00:00Z"
    assert entry.published_at == f"{scheduled_date}T00:00:00Z"
    assert entry.title.startswith(f"Cámara agenda {scheduled_date}")


@pytest.mark.parametrize("has_day_heading", [True, False])
def test_extract_camara_agenda_september_29_saved_excerpt(
    make_raw,
    has_day_heading,
) -> None:
    agenda_title = "SEMANA DEL 28 SEPTIEMBRE AL 2 DE OCTUBRE DE 2026."
    item = make_raw(
        title=f"Cámara agenda PDF — {agenda_title}",
        published_at="2026-10-02T00:00:00Z",
        metadata={"agenda_title": agenda_title},
    )
    # PL075's stored agenda excerpt from the 2026-09-29 run, before item 2.
    text = (
        FIXTURE_DIR / "camara_agenda_consolidada" / "2026-09-29_excerpt.txt"
    ).read_text(encoding="utf-8")
    if not has_day_heading:
        text = text.replace("MARTES 29", "")

    entries = _extract_camara_agenda_entries_from_text(item, text)

    assert len(entries) == 1
    entry = entries[0]
    assert entry.metadata["project_records"][0]["number"] == "075"
    assert entry.metadata["agenda_window_start"] == "2026-09-28T00:00:00Z"
    assert entry.metadata["agenda_window_end"] == "2026-10-02T00:00:00Z"
    assert entry.metadata["scheduled_date"] == (
        "2026-09-29T00:00:00Z" if has_day_heading else None
    )
    assert entry.published_at == (
        "2026-09-29T00:00:00Z" if has_day_heading else "2026-09-28T00:00:00Z"
    )
    assert entry.title.startswith(
        "Cámara agenda 2026-09-29" if has_day_heading else "Cámara agenda window"
    )
    assert not entry.title.startswith("Cámara agenda 2026-10-02")


def test_extract_camara_agenda_october_12_saved_sections(make_raw) -> None:
    agenda_title = "AGENDA LEGISLATIVA SEMANA DEL13 AL 16 DE OCTUBRE DE 2026."
    item = make_raw(
        title=f"Cámara agenda PDF — {agenda_title}",
        published_at="2026-10-16T00:00:00Z",
        metadata={"agenda_title": agenda_title},
    )
    # Complete physical pages 1-2 of the saved October 12 official follow-up.
    text = (
        FIXTURE_DIR / "camara_agenda_consolidada" / "2026-10-12_pages_1_2.txt"
    ).read_text(encoding="utf-8")

    entries = _extract_camara_agenda_entries_from_text(item, text)

    assert len(entries) == 3
    for entry in entries:
        assert entry.metadata["agenda_window_start"] == "2026-10-13T00:00:00Z"
        assert entry.metadata["agenda_window_end"] == "2026-10-16T00:00:00Z"
        assert entry.metadata["scheduled_date"] == "2026-10-13T00:00:00Z"
        assert entry.published_at == "2026-10-13T00:00:00Z"
    budget_report, voting_item, coordinators = entries
    assert budget_report.metadata["project_records"][0]["number"] == "152"
    assert budget_report.metadata["document_title"].startswith(
        "Por la cual se decreta el presupuesto de rentas"
    )
    assert budget_report.metadata["agenda_action_type"] == "agenda legislativa"
    assert "ROBERTO CAMACHO WEVERBERG" not in budget_report.raw_text
    assert "VOTACIÓN" not in budget_report.raw_text
    assert voting_item.metadata["project_records"][0]["number"] == "054"
    assert voting_item.metadata["agenda_action_type"] == "primer debate"
    assert voting_item.metadata["document_title"].startswith(
        "Por medio de la cual se adoptan medidas contra la reincidencia"
    )
    assert "124 de 2026" not in voting_item.raw_text
    assert [r["number"] for r in coordinators.metadata["project_records"]] == [
        "152", "111"
    ]
    assert coordinators.metadata["agenda_action_type"] == "reunion"
    assert "estudio en segundo debate" in coordinators.raw_text
    assert "COMISIÓN QUINTA" not in coordinators.raw_text
    assert "PRIMER DEBATE" not in coordinators.raw_text


def test_extract_camara_agenda_hearing_heading_overrides_bill_stage(make_raw) -> None:
    agenda_title = "AGENDA LEGISLATIVA SEMANA DEL 23 AL 27 DE NOVIEMBRE DE 2026."
    item = make_raw(
        title=agenda_title,
        published_at="2026-11-23T00:00:00Z",
        metadata={"agenda_title": agenda_title},
    )
    # Exact hearing and next-day first-debate sections from the saved official PDF.
    text = (
        FIXTURE_DIR
        / "camara_agenda_consolidada"
        / "2026-11-23_hearing_and_debate_excerpt.txt"
    ).read_text(encoding="utf-8")

    hearing, debate = _extract_camara_agenda_entries_from_text(item, text)

    assert hearing.metadata["agenda_action_type"] == "audiencia"
    assert hearing.title.startswith("Cámara agenda 2026-11-23 — audiencia:")
    assert hearing.metadata["scheduled_date"] == "2026-11-23T00:00:00Z"
    assert hearing.published_at == "2026-11-23T00:00:00Z"
    assert hearing.metadata["project_records"] == [
        {"kind": "Ley", "number": "477", "year": "2026", "chamber": "Cámara"},
        {"kind": "Ley", "number": "328", "year": "2026", "chamber": "Senado"},
    ]
    assert "estudio y discusión, en primer debate del Proyecto" in hearing.raw_text
    assert "LEY DE RESCATE ECONÓMICO" in hearing.metadata["document_title"]
    assert "499 de 2026" not in hearing.raw_text
    assert debate.metadata["agenda_action_type"] == "primer debate"
    assert debate.metadata["scheduled_date"] == "2026-11-24T00:00:00Z"
    assert debate.published_at == "2026-11-24T00:00:00Z"
    assert debate.metadata["project_records"] == [
        {"kind": "Ley", "number": "288", "year": "2026", "chamber": "Senado"},
        {"kind": "Ley", "number": "499", "year": "2026", "chamber": "Cámara"},
    ]
    assert "control fiscal" in debate.metadata["document_title"]
    assert "AUDIENCIA" not in debate.raw_text


@pytest.mark.parametrize(
    "heading, expected_action",
    [
        ("DISCUSIÓN Y VOTACIÓN EN SEGUNDO DEBATE", "segundo debate"),
        ("DISCUSIÓN Y VOTACIÓN EN TERCER DEBATE", "tercer debate"),
        ("DISCUSIÓN Y VOTACIÓN EN CUARTO DEBATE", "cuarto debate"),
        ("VOTACIÓN", "votacion"),
        ("REUNIÓN DE COORDINADORES Y PONENTES", "reunion"),
    ],
)
def test_extract_camara_agenda_hearing_reference_is_not_hearing_heading(
    make_raw, heading, expected_action
) -> None:
    text = (
        f"Tema: {heading}, tras la audiencia pública del "
        "Proyecto de Ley No. 301 de 2026 Cámara "
        '"Por la cual se establece un nuevo programa de educación pública".'
    )

    entry = _extract_camara_agenda_entries_from_text(make_raw(), text)[0]

    assert entry.metadata["agenda_action_type"] == expected_action


@pytest.mark.parametrize("day_heading", ["", "MARTES 14"])
def test_extract_camara_agenda_does_not_invent_missing_or_invalid_day(
    make_raw, day_heading
) -> None:
    agenda_title = "SEMANA DEL13 AL 16 DE OCTUBRE DE 2026"
    item = make_raw(
        title=agenda_title,
        published_at="2026-10-16T00:00:00Z",
        metadata={"agenda_title": agenda_title},
    )
    text = (
        FIXTURE_DIR / "camara_agenda_consolidada" / "2026-10-12_pages_1_2.txt"
    ).read_text(encoding="utf-8").replace("MARTES 13", day_heading)

    entries = _extract_camara_agenda_entries_from_text(item, text)

    assert entries
    assert all(entry.metadata["scheduled_date"] is None for entry in entries)
    assert all(entry.published_at == "2026-10-13T00:00:00Z" for entry in entries)
    assert all(entry.title.startswith("Cámara agenda window") for entry in entries)


@pytest.mark.parametrize(
    "new_heading, expected_date",
    [
        ("MIERCOLES 14", "2026-10-14T00:00:00Z"),
        ("MIERCOLES 15", None),
        ("miércoles 14 de octubre de 2026", "2026-10-14T00:00:00Z"),
        ("miércoles 15 de octubre de 2026", None),
    ],
)
def test_extract_camara_agenda_latest_day_overrides_earlier_full_date(
    make_raw, new_heading, expected_date
) -> None:
    agenda_title = "SEMANA DEL13 AL 16 DE OCTUBRE DE 2026"
    item = make_raw(
        title=agenda_title,
        published_at="2026-10-16T00:00:00Z",
        metadata={"agenda_title": agenda_title},
    )
    text = (
        "MARTES 13 de octubre de 2026\nTEMA: DISCUSIÓN Y VOTACIÓN\n"
        "Proyecto de Ley No. 301 de 2026 Cámara \"Por la cual se adopta "
        "el primer programa nacional de educación\".\n"
        f"{new_heading}\nCOMISIÓN QUINTA\n"
        "Proyecto de Ley No. 302 de 2026 Cámara \"Por la cual se adopta "
        "el segundo programa nacional de educación\"."
    )

    first, second = _extract_camara_agenda_entries_from_text(item, text)

    assert first.metadata["scheduled_date"] == "2026-10-13T00:00:00Z"
    assert second.metadata["scheduled_date"] == expected_date
    assert second.metadata["agenda_action_type"] == "agenda legislativa"
    assert "301 de 2026" not in second.raw_text


def test_extract_camara_agenda_room_and_bill_text_cannot_supply_action_or_title(
    make_raw,
) -> None:
    item = make_raw(title="SEMANA DEL13 AL 16 DE OCTUBRE DE 2026")
    text = (
        "MARTES 13\nCOMISIÓN PRIMERA\nLugar: Salón \"Un nombre de sala "
        "suficientemente largo\"\nTema: NEGOCIOS SUSTANCIADOS POR LA PRESIDENCIA\n"
        "Proyecto de Ley No. 301 de 2026 Cámara.\n"
        "DISCUSIÓN Y VOTACIÓN DE PROYECTOS EN PRIMER DEBATE\n"
        "Proyecto de Ley No. 302 de 2026 Cámara \"Por la cual se regula "
        "el segundo debate de los presupuestos\".\n"
        "Proyecto de Ley No. 303 de 2026 Cámara \"Por la cual se establece "
        "un nuevo programa de educación pública\"."
    )

    report, first_voting_item, second_voting_item = (
        _extract_camara_agenda_entries_from_text(item, text)
    )

    assert report.metadata["document_title"] == ""
    assert report.metadata["has_clean_project_identity"] is False
    assert report.metadata["agenda_action_type"] == "agenda legislativa"
    assert first_voting_item.metadata["agenda_action_type"] == "primer debate"
    assert second_voting_item.metadata["agenda_action_type"] == "primer debate"
    assert second_voting_item.metadata["document_title"].startswith(
        "Por la cual se establece"
    )


@pytest.mark.parametrize("heading, expected", [
    ("ProyectoS PARA SEGUNDO DEBATE Publicación ponencia para primer debate", "segundo debate"),
    ("Proyectos para primer debate Publicación de la ponencia para segundo debate", "primer debate"),
    ("DISCUSIÓN Y VOTACIÓN EN TERCER DEBATE Publicación ponencia para primer debate", "tercer debate"),
    ("Publicación ponencia para primer debate", "agenda legislativa"),
])
def test_camara_stage_ignores_interleaved_publication_history(make_raw, heading, expected):
    text = (
        f"{heading}: Gaceta del Congreso No. 1935 de 2026\n"
        "1. Proyecto de Ley N° 477 de 2026 Cámara - 328 de 2026 Senado "
        '"Por la cual se expide la Ley de Rescate Económico".'
    )
    entry, = _extract_camara_agenda_entries_from_text(make_raw(), text)
    assert entry.metadata["agenda_action_type"] == expected
    assert expected in entry.title


def test_extract_camara_agenda_entries_from_live_plenary_text_shape(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    item = _extract_camara_agenda_pdf_links(
        (
            FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
        ).read_text(encoding="utf-8"),
        CAMARA_AGENDA_URL,
        source,
        "2026-06-19T00:00:00Z",
    )[0]
    item = replace(
        item,
        title="Cámara agenda PDF — Plenaria-Orden del Dia-Proyectos (2026-06-17)",
        published_at="2026-06-17T00:00:00Z",
    )
    text = (
        "Para la Sesión Ordinaria del día miércoles 17 de junio de 2026. "
        "IV INFORMES DE CONCILIACIÓN Proyecto de Ley N° 058 de 2024 Cámara - "
        "077 de 2025 Senado “Por la cual se dictan normas para garantizar "
        "el derecho a la seguridad, integridad y vida de las personas en las "
        "vías de Colombia”. Publicado en la Gaceta del Congreso No. 695 de 2026. "
        "Anuncio: junio 16 de 2026. Proyecto de Ley N° 429 de 2025 Cámara - "
        "244 de 2024 Senado “Por medio de la cual se crea la política pública "
        "de estado de Familias Guardabosques”."
    )

    entries = _extract_camara_agenda_entries_from_text(item, text)

    assert len(entries) == 2
    assert entries[0].published_at == "2026-06-17T00:00:00Z"
    assert "Proyecto de Ley 058 de 2024 Cámara" in entries[0].title
    assert entries[0].metadata["project_records"] == [
        {
            "kind": "Ley",
            "number": "058",
            "year": "2024",
            "chamber": "Cámara",
        },
        {
            "kind": "Ley",
            "number": "077",
            "year": "2025",
            "chamber": "Senado",
        },
    ]
    assert entries[0].metadata["document_title"].startswith(
        "Por la cual se dictan normas"
    )
    assert entries[1].metadata["project_records"][0]["number"] == "429"


def test_fetch_camara_agenda_enriches_embedpress_pdf_entry(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    html = (
        FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
    ).read_text(encoding="utf-8")

    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == EXPECTED_PDF_URL:
            return httpx.Response(
                200,
                content=_minimal_text_pdf(_camara_agenda_pdf_text()),
                request=request,
            )
        return httpx.Response(200, text=html, request=request)

    transport = httpx.MockTransport(handler)
    with httpx.Client(transport=transport, follow_redirects=True) as client:
        items = fetch_html(source, client)

    assert len(items) == 1
    assert items[0].metadata["content_extraction"] == "camara_agenda_pdf"
    assert items[0].metadata["source_pdf_url"] == EXPECTED_PDF_URL
    assert "content_extraction_error" not in items[0].metadata


def test_enrich_camara_agenda_pdf_marks_readable_non_bill_document_as_parsed(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    items = _extract_camara_agenda_pdf_links(
        (
            FIXTURE_DIR / "camara_agenda_consolidada" / "2026-04-29.html"
        ).read_text(encoding="utf-8"),
        CAMARA_AGENDA_URL,
        source,
        "2026-04-29T00:00:00Z",
    )

    class NoProjectPdfClient:
        def get(self, url, params=None):  # noqa: ANN001 - mirrors httpx.Client.get
            text = (
                "La agenda legislativa contiene informacion general de la "
                "Camara para una sesion con datos de control politico, "
                "pero sin un numero de proyecto de ley recuperable."
            )
            return _FakeBinaryResponse(_minimal_text_pdf(text), url=url)

    enriched = _enrich_camara_agenda_pdfs(items, NoProjectPdfClient(), max_items=1)

    assert len(enriched) == 1
    item = enriched[0]
    assert item.url == EXPECTED_PDF_URL
    assert item.metadata["content_extraction"] == "camara_agenda_pdf"
    assert item.metadata["pdf_parse_status"] == "parsed_no_legislative_entries"
    assert item.metadata["document_row_type"] == "camara_agenda_document"
    assert "content_extraction_error" not in item.metadata
    assert item.metadata["pdf_text_chars"] > 0
    assert "PDF body parsed" in item.raw_text
    assert "low_quality:unparsed_pdf_link" not in clean(item, source).quality_notes


def test_fetch_camara_agenda_preserves_fail_closed_empty_result(
    sample_source,
) -> None:
    source = _camara_source(sample_source)
    html = """
    <html><body><main>
      <a href="/agenda-consolidada/">AGENDA LEGISLATIVA</a>
      <a href="/orden-del-dia/">Orden del dia comision primera</a>
    </main></body></html>
    """

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=html, request=request)

    transport = httpx.MockTransport(handler)
    with httpx.Client(transport=transport, follow_redirects=True) as client:
        items = fetch_html(source, client)

    assert items == []
