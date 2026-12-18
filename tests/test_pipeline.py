from __future__ import annotations

import pytest

from colombia_forecasting_desk import pipeline
from colombia_forecasting_desk.models import Metasource, RawItem


def _source() -> Metasource:
    return Metasource(
        id="test_source",
        name="Test Source",
        url="https://example.com/feed.xml",
        type="news",
        country_relevance="high",
        access_status="rss_public",
        fetch_method="rss",
        priority="medium",
        update_frequency="daily",
        trust_role="media_signal",
        parsing_difficulty="easy",
        enabled=True,
        notes="",
    )


def _raw(**overrides) -> RawItem:
    base = dict(
        id="item-1",
        source_id="test_source",
        source_name="Test Source",
        source_type="news",
        url="https://example.com/item-1",
        title="Colombia policy update with enough words",
        fetched_at="2026-04-27T12:00:00Z",
        published_at="2026-04-27T11:00:00Z",
        raw_text="This item has enough text to avoid low-quality short-text flags.",
        metadata={},
    )
    base.update(overrides)
    return RawItem(**base)


@pytest.fixture(autouse=True)
def _stub_market_pricing(monkeypatch) -> None:
    monkeypatch.setattr(
        pipeline,
        "fetch_market_pricing_observations",
        lambda now=None: [],
    )


@pytest.fixture(autouse=True)
def _stub_spending_execution(monkeypatch) -> None:
    monkeypatch.setattr(
        pipeline,
        "load_previous_spending_execution_audit",
        lambda runs_root, run_date: None,
    )

    def fake_fetch(*, now, previous_audit=None):
        return {
            "schema_version": "spending_execution_audit.v1",
            "run_date": now.date().isoformat(),
            "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "mode": "shadow_audit",
            "policy": {
                "decision_use": "diagnostic_only",
                "m2_m3_eligible": False,
                "automatic_promotion": False,
                "notes": [],
            },
            "summary": {
                "source_count": 2,
                "observed_count": 2,
                "failed_count": 0,
                "no_data_count": 0,
                "stale_count": 0,
                "truncated_count": 0,
                "quality_warning_count": 0,
                "m2_m3_eligible": False,
            },
            "sources": {
                "secop_ii_plan_pagos": {
                    "status": "observed",
                    "latest_payment_date": now.date().isoformat(),
                    "returned_rows": 0,
                    "complete_day": True,
                    "usable_for_analysis": True,
                    "caveats": [],
                },
                "cuipo_territorial_execution": {
                    "status": "observed",
                    "latest_period": "20260301",
                    "usable_for_analysis": True,
                    "scopes": [],
                    "caveats": [],
                },
            },
        }

    monkeypatch.setattr(pipeline, "fetch_spending_execution_audit", fake_fetch)


def test_run_date_controls_age_filter_and_low_quality_stays_out_of_clusters(
    monkeypatch,
    tmp_path,
) -> None:
    source = _source()
    items = [
        _raw(
            id="edge",
            url="https://example.com/edge",
            title="Edge dated item still inside the fourteen day window",
            published_at="2026-04-13T23:59:59Z",
        ),
        _raw(
            id="old",
            url="https://example.com/old",
            title="Old item outside the fourteen day window",
            published_at="2026-04-12T23:59:59Z",
        ),
        _raw(
            id="future",
            url="https://example.com/future",
            title="Future item outside the requested as-of window",
            published_at="2026-04-28T00:00:00Z",
        ),
        _raw(
            id="undated",
            url="https://example.com/undated",
            title="Undated item with enough words to avoid short text flags",
            published_at=None,
            raw_text="This item has enough text to avoid low-quality short-text flags.",
        ),
        _raw(
            id="short",
            url="https://example.com/short",
            title="Short",
            published_at="2026-04-27T11:00:00Z",
            raw_text="",
        ),
    ]

    monkeypatch.setattr(pipeline, "load_metasources", lambda _: [source])
    monkeypatch.setattr(pipeline, "fetch_all", lambda _, trace=None, run_dir=None: (items, []))

    result = pipeline.run(date="2026-04-27", runs_root=tmp_path)

    cleaned_ids = {item.id for item in result.cleaned_items}
    clustered_ids = {item_id for cluster in result.clusters for item_id in cluster.items}

    assert "edge" in cleaned_ids
    assert "old" not in cleaned_ids
    assert "future" not in cleaned_ids
    assert "undated" in cleaned_ids
    assert "undated" not in clustered_ids
    assert "short" in cleaned_ids
    assert "short" not in clustered_ids
    assert result.source_health[0].source_id == "test_source"
    assert result.source_health[0].raw_count == 5
    assert result.source_health[0].dated_count == 4
    assert result.source_health[0].rankable_count == 1
    assert result.source_health[0].content_mode == "html_or_api"
    assert result.source_health[0].document_link_count == 0
    assert result.source_health[0].parsed_content_count == 0
    assert result.source_health[0].acceptance_status == "untagged"
    assert result.run_dir == tmp_path / "2026-04-27"
    assert (result.run_dir / "source_health.json").exists()
    assert (result.run_dir / "indicator_tension_cards.json").exists()
    assert (result.run_dir / "indicator_tension_cards.md").exists()
    assert (result.run_dir / "market_pricing_watch.json").exists()
    assert (result.run_dir / "market_pricing_watch.md").exists()
    assert (result.run_dir / "spending_execution_audit.json").exists()
    assert (result.run_dir / "spending_execution_audit.md").exists()
    assert (result.run_dir / "cooccurrence_bundles.json").exists()
    assert (result.run_dir / "cooccurrence_bundles.md").exists()
    assert (result.run_dir / "m3_preflight_opportunities.json").exists()
    assert (result.run_dir / "m3_preflight_opportunities.md").exists()
    assert (result.run_dir / "m2_handoff.md").exists()
    assert (result.run_dir / "m2_ranked_questions.json").exists()
    assert (result.run_dir / "m2_review_packet.json").exists()
    assert (result.run_dir / "m2_review_packet.md").exists()
    assert (result.run_dir / "analyst_leads.json").exists()
    assert (result.run_dir / "analyst_leads.md").exists()
    assert (result.run_dir / "m1_candidates.json").exists()
    assert (result.run_dir / "acceptance_report.json").exists()
    assert (result.run_dir / "run_trace.json").exists()
    assert (result.run_dir / "run_manifest.json").exists()
    assert result.m2_ranked_questions["schema_version"] == "m2_legislative_ranking.v1"
    assert result.m2_review_packet["schema_version"] == "m2_review_packet.v1"
    assert result.analyst_leads["schema_version"] == "analyst_leads.v1"
    assert isinstance(result.indicator_tension_cards, list)
    assert isinstance(result.market_pricing_watch, list)
    assert result.spending_execution_audit is not None
    assert result.spending_execution_audit["policy"]["m2_m3_eligible"] is False
    assert isinstance(result.cooccurrence_bundles, list)
    assert result.m3_preflight_opportunities["schema_version"] == (
        "m3_preflight_opportunities.v2"
    )
    assert result.run_trace["schema_version"] == "run_trace.v1"
    assert result.run_trace["mode"] == "daily"
    assert result.run_trace["metadata"]["strict_requested"] is False
    trace_events = {event["name"]: event for event in result.run_trace["events"]}
    assert trace_events["fetch_sources"]["counts"]["raw_items"] == 5
    assert trace_events["clean_and_rank_items"]["counts"]["cleaned_items"] == 3
    assert (
        trace_events["build_acceptance_report"]["metadata"]["acceptance_status"]
        == result.acceptance_report["status"]
    )
    assert "build_analyst_leads" in trace_events
    assert "build_market_pricing_watch" in trace_events
    assert "fetch_spending_execution_audit" in trace_events
    assert (
        trace_events["fetch_spending_execution_audit"]["metadata"][
            "m2_m3_eligible"
        ]
        is False
    )
    assert "build_cooccurrence_bundles" in trace_events
    assert "build_m3_preflight_opportunities" in trace_events
    assert result.run_manifest["schema_version"] == "run_manifest.v1"
    assert result.run_manifest["artifact_schemas"]["run_trace.json"] == "run_trace.v1"
    assert (
        result.run_manifest["artifact_schemas"]["indicator_tension_cards.json"]
        == "indicator_tension_cards.v1"
    )
    assert (
        result.run_manifest["artifact_schemas"]["market_pricing_watch.json"]
        == "market_pricing_watch.v1"
    )
    assert (
        result.run_manifest["artifact_schemas"]["spending_execution_audit.json"]
        == "spending_execution_audit.v1"
    )
    assert (
        result.run_manifest["artifact_schemas"]["cooccurrence_bundles.json"]
        == "cooccurrence_bundles.v1"
    )
    assert (
        result.run_manifest["artifact_schemas"]["m3_preflight_opportunities.json"]
        == "m3_preflight_opportunities.v2"
    )
    assert (
        result.run_manifest["artifact_schemas"]["analyst_leads.json"]
        == "analyst_leads.v1"
    )
    assert result.run_manifest["capabilities"]["legislative_m2_ranking"] is True
    assert result.run_manifest["capabilities"]["m2_review_packet"] is True
    assert result.run_manifest["capabilities"]["indicator_tension_cards"] is True
    assert result.run_manifest["capabilities"]["market_pricing_watch"] is True
    assert result.run_manifest["capabilities"]["spending_execution_audit"] is True
    assert result.run_manifest["capabilities"]["cooccurrence_bundles"] is True
    assert result.run_manifest["capabilities"]["m3_preflight_opportunities"] is True
    assert result.run_manifest["capabilities"]["analyst_leads"] is True
    manifest_artifacts = {
        artifact["path"]: artifact["exists"]
        for artifact in result.run_manifest["artifacts"]
    }
    assert manifest_artifacts["run_trace.json"] is True
    assert manifest_artifacts["indicator_tension_cards.json"] is True
    assert manifest_artifacts["indicator_tension_cards.md"] is True
    assert manifest_artifacts["market_pricing_watch.json"] is True
    assert manifest_artifacts["market_pricing_watch.md"] is True
    assert manifest_artifacts["spending_execution_audit.json"] is True
    assert manifest_artifacts["spending_execution_audit.md"] is True
    assert manifest_artifacts["cooccurrence_bundles.json"] is True
    assert manifest_artifacts["cooccurrence_bundles.md"] is True
    assert manifest_artifacts["m3_preflight_opportunities.json"] is True
    assert manifest_artifacts["m3_preflight_opportunities.md"] is True
    assert manifest_artifacts["analyst_leads.json"] is True
    assert manifest_artifacts["analyst_leads.md"] is True


def test_run_keeps_future_calendar_items_inside_planning_window(
    monkeypatch,
    tmp_path,
) -> None:
    source = Metasource(
        id="calendar_source",
        name="Calendar Source",
        url="https://example.com/calendar",
        type="calendar",
        country_relevance="high",
        access_status="html_public",
        fetch_method="html",
        priority="high",
        update_frequency="event_driven",
        trust_role="agenda_signal",
        parsing_difficulty="medium",
        enabled=True,
        notes="",
    )
    items = [
        RawItem(
            id="future-calendar",
            source_id="calendar_source",
            source_name="Calendar Source",
            source_type="calendar",
            url="https://example.com/calendar/future",
            title="Calendario electoral fecha limite de inscripcion",
            fetched_at="2026-05-06T12:00:00Z",
            published_at="2026-06-15T00:00:00Z",
            raw_text="Calendario electoral fecha limite de inscripcion presidencial.",
            metadata={},
        )
    ]

    monkeypatch.setattr(pipeline, "load_metasources", lambda _: [source])
    monkeypatch.setattr(pipeline, "fetch_all", lambda _, trace=None, run_dir=None: (items, []))

    result = pipeline.run(date="2026-05-06", runs_root=tmp_path)

    assert [item.id for item in result.cleaned_items] == ["future-calendar"]
    assert result.source_health[0].rankable_count == 1


def test_daily_editorial_review_survives_a_nonforecastable_wage_headline(monkeypatch, tmp_path):
    # A short news headline is excluded from clustering and cannot seed a forecast.
    item = _raw(title="Nuevo salario mínimo para 2027", raw_text="")
    monkeypatch.setattr(pipeline, "load_metasources", lambda _: [_source()])
    monkeypatch.setattr(pipeline, "fetch_all", lambda _, trace=None, run_dir=None: ([item], []))
    monkeypatch.setattr(pipeline, "fetch_structured_indicator_observations", lambda now: [])
    result = pipeline.run(date="2026-04-27", runs_root=tmp_path)
    assert not result.clusters
    assert not result.m1_candidates["candidates"]
    checks = result.analyst_leads["editorial_checks"]
    assert [check["topic"] for check in checks] == ["minimum_wage"]
    assert checks[0]["evidence"][0]["kind"] == "media_lead"
    assert "Nuevo salario mínimo" in (result.run_dir / "analyst_leads.md").read_text()


def test_run_rejects_invalid_date(tmp_path) -> None:
    with pytest.raises(ValueError, match="--date must use YYYY-MM-DD format"):
        pipeline.run(date="2026/04/27", runs_root=tmp_path)


def test_run_single_source_writes_to_sandbox(monkeypatch, tmp_path) -> None:
    source = _source()
    items = [
        _raw(id="ok", url="https://example.com/ok"),
    ]

    captured: dict = {}

    def fake_fetch_all(sources, trace=None, run_dir=None):
        captured["sources"] = sources
        captured["trace"] = trace
        return items, []

    monkeypatch.setattr(pipeline, "load_metasources", lambda _: [source])
    monkeypatch.setattr(pipeline, "fetch_all", fake_fetch_all)

    result = pipeline.run_single_source(
        source_id="test_source",
        runs_root=tmp_path,
        date="2026-04-27",
    )

    assert [s.id for s in captured["sources"]] == ["test_source"]
    assert result.run_dir == tmp_path / "sandbox" / "test_source"
    assert (result.run_dir / "raw_items.json").exists()
    assert (result.run_dir / "source_health.json").exists()
    assert result.source_health[0].source_id == "test_source"
    assert result.source_health[0].rankable_count == 1
    assert (result.run_dir / "indicator_tension_cards.json").exists()
    assert (result.run_dir / "indicator_tension_cards.md").exists()
    assert (result.run_dir / "market_pricing_watch.json").exists()
    assert (result.run_dir / "market_pricing_watch.md").exists()
    assert not (result.run_dir / "spending_execution_audit.json").exists()
    assert not (result.run_dir / "spending_execution_audit.md").exists()
    assert (result.run_dir / "cooccurrence_bundles.json").exists()
    assert (result.run_dir / "cooccurrence_bundles.md").exists()
    assert (result.run_dir / "m3_preflight_opportunities.json").exists()
    assert (result.run_dir / "m3_preflight_opportunities.md").exists()
    assert (result.run_dir / "m2_ranked_questions.json").exists()
    assert (result.run_dir / "m2_review_packet.json").exists()
    assert (result.run_dir / "m2_review_packet.md").exists()
    assert (result.run_dir / "analyst_leads.json").exists()
    assert (result.run_dir / "analyst_leads.md").exists()
    assert (result.run_dir / "m1_candidates.json").exists()
    assert (result.run_dir / "acceptance_report.json").exists()
    assert (result.run_dir / "run_trace.json").exists()
    assert (result.run_dir / "run_manifest.json").exists()
    assert captured["trace"] is not None
    assert result.run_trace["schema_version"] == "run_trace.v1"
    assert result.run_trace["mode"] == "sandbox"
    assert result.run_trace["metadata"]["source_id"] == "test_source"
    assert result.spending_execution_audit is None
    assert result.run_manifest["capabilities"]["spending_execution_audit"] is False


def test_run_single_source_unknown_id_raises(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(pipeline, "load_metasources", lambda _: [_source()])
    with pytest.raises(ValueError, match="not found"):
        pipeline.run_single_source(source_id="missing", runs_root=tmp_path)


@pytest.mark.parametrize(
    "raw,rankable,failures,expected",
    [
        (5, 3, 0, "ok"),
        (5, 0, 0, "no_rankable"),
        (0, 0, 0, "no_raw"),
        (3, 1, 1, "failed"),
        (0, 0, 1, "failed"),
    ],
)
def test_derive_status(raw, rankable, failures, expected) -> None:
    assert pipeline._derive_status(raw, rankable, failures) == expected


def test_derive_content_mode_identifies_document_link_only_sources() -> None:
    source_items = [
        _raw(
            id="pdf",
            url="https://example.com/reports/agenda.pdf",
            metadata={},
        ),
        _raw(
            id="xlsx",
            url="https://example.com/data/anexo.xlsx",
            metadata={},
        ),
    ]

    mode, document_links, parsed = pipeline._derive_content_mode(source_items, 0)

    assert mode == "document_links_only"
    assert document_links == 2
    assert parsed == 0


def test_derive_content_mode_treats_imprenta_rows_as_document_links() -> None:
    mode, document_links, parsed = pipeline._derive_content_mode(
        [
            _raw(
                url="https://svrpubindc.imprenta.gov.co/gacetas/index.xhtml?gaceta=421",
                metadata={"extraction": "imprenta_nacional_jsf_table"},
            )
        ],
        0,
    )

    assert mode == "document_links_only"
    assert document_links == 1
    assert parsed == 0


def test_derive_content_mode_identifies_spreadsheet_link_only_sources() -> None:
    mode, document_links, parsed = pipeline._derive_content_mode(
        [_raw(url="https://example.com/data/anexo.xlsx")],
        0,
    )

    assert mode == "spreadsheet_links_only"
    assert document_links == 1
    assert parsed == 0


def test_derive_content_mode_identifies_parsed_document_content() -> None:
    mode, document_links, parsed = pipeline._derive_content_mode(
        [
            _raw(
                url="https://example.com/reports/agenda.pdf",
                metadata={"content_extraction": "pdf_text"},
            )
        ],
        0,
    )

    assert mode == "parsed_content"
    assert document_links == 0
    assert parsed == 1


def test_source_acceptance_status_helpers() -> None:
    assert pipeline._source_acceptance_status("failed", 0, 0, 0, 0) == "failed"
    assert (
        pipeline._source_acceptance_status("ok", 2, 0, 0, 0)
        == "document_unparsed"
    )
    assert pipeline._source_acceptance_status("no_raw", 0, 0, 0, 0) == "no_raw"
    assert pipeline._source_acceptance_status("ok", 0, 0, 0, 2) == "untagged"
    assert pipeline._source_acceptance_status("ok", 0, 0, 2, 0) == "ok"


def test_source_health_propagates_onboarding_status(monkeypatch, tmp_path) -> None:
    source = _source()
    object.__setattr__(source, "onboarding_status", "needs_parser")
    monkeypatch.setattr(pipeline, "load_metasources", lambda _: [source])
    monkeypatch.setattr(pipeline, "fetch_all", lambda _, trace=None, run_dir=None: ([], []))

    result = pipeline.run(date="2026-04-27", runs_root=tmp_path)

    health = result.source_health[0]
    assert health.onboarding_status == "needs_parser"
    assert health.status == "no_raw"
