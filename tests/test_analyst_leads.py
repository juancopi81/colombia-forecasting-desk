from __future__ import annotations

from colombia_forecasting_desk.editorial import build_editorial_checks
from colombia_forecasting_desk.analyst_leads import (
    OUTPUT_CONTRACT,
    build_analyst_leads,
    render_analyst_leads,
)
from colombia_forecasting_desk.models import RunSummary


def _summary() -> RunSummary:
    return RunSummary(
        run_date="2026-05-20",
        started_at="2026-05-20T12:00:00Z",
        finished_at="2026-05-20T12:00:30Z",
        sources_checked=14,
        sources_failed=0,
        raw_items=10,
        cleaned_items=8,
        clusters=3,
    )


def _excerpt() -> dict:
    return {
        "item_id": "gaceta-485-pl-560",
        "source_name": "Gacetas del Congreso",
        "url": "https://example.com/gaceta-485",
        "title": "Ponencia Proyecto de Ley 560 de 2025 Cámara",
        "content_kind": "parsed_content",
        "excerpt": "Official parsed text says the bill has a ponencia for debate.",
    }


def _required_fields_present(lead: dict) -> bool:
    required = OUTPUT_CONTRACT[lead["lead_type"]]["required_fields"]
    return all(field in lead for field in required)


def test_editorial_review_groups_wage_clues_outside_the_forecast_packet(make_cleaned):
    items = [
        make_cleaned(
            id=str(index), title=title, published_at="2026-12-15T20:23:00Z",
            trust_role="official_signal" if index == 0 else "media_signal",
        )
        for index, title in enumerate([
            "Función Pública acompaña la concertación del salario mínimo para 2027",
            "El nuevo salario mínimo elevaría el umbral de cotizaciones",
            "Salario mínimo del 2027 tuvo la menor brecha en seis años",
        ])
    ]
    checks = build_editorial_checks(items, "2026-12-16")
    assert len(checks) == 1
    assert checks[0]["topic"] == "minimum_wage"
    assert {row["item_id"] for row in checks[0]["evidence"]} == {"0", "1", "2"}
    assert checks[0]["evidence"][0]["kind"] == "official_lead"


def test_editorial_review_respects_local_dates_and_keeps_primary_evidence(make_cleaned):
    def item(key, when, **kwargs):
        return make_cleaned(id=key, title="Gobierno anunció ajuste de tarifas",
                            published_at=when, **kwargs)

    items = [
        item("friday", "2026-12-12T02:00:00Z", metadata={"content_extraction": "article"}),
        item("stale", "2026-12-11T04:50:00Z"),
        item("calendar", "2026-12-14T10:00:00Z", source_type="calendar"),
        item("future", "2026-12-15T08:00:00Z"),
        item("missing", None),
        make_cleaned(title="Foro de tarifas", published_at="2026-12-14T10:00:00Z"),
    ]
    check, = build_editorial_checks(items, "2026-12-14")
    assert check["topic"] == "household_costs"
    assert [row["item_id"] for row in check["evidence"]] == ["friday"]
    items.extend(item(str(i), "2026-12-14T10:00:00Z", trust_role="media_signal") for i in range(5))
    check, = build_editorial_checks(items, "2026-12-14")
    assert len(check["evidence"]) == 3
    assert check["evidence"][0]["kind"] == "official_text"


def test_analyst_leads_promotes_only_ready_evidenced_items_to_forecast_questions() -> None:
    packet = {
        "review_items": [
            {
                "packet_item_id": "ready-bill",
                "item_type": "legislative_ranked_record",
                "origin_id": "bill:2025:camara:560",
                "question_seed": "Will Proyecto de Ley 560 advance before June 30?",
                "recommendation": "select_for_evidence_pack",
                "bucket": "ready_for_m3",
                "missing_evidence": ["final deadline check"],
                "heuristic_penalties": [],
                "heuristic_risk_flags": [],
                "llm_review_hint": "Build the M3 Case File and verify deadline.",
                "source_excerpts": [_excerpt()],
                "traceability": {
                    "artifact_refs": [
                        {
                            "artifact": "m2_ranked_questions.json",
                            "key": "rank_id",
                            "value": "ready-bill",
                        }
                    ],
                    "source_item_ids": ["gaceta-485-pl-560"],
                    "source_urls": ["https://example.com/gaceta-485"],
                },
            },
            {
                "packet_item_id": "cross-impact",
                "item_type": "cross_impact_hypothesis",
                "origin_id": "cross:bill:2026:camara:550:fiscal_tax_pulse",
                "question_seed": "Should the budget bill be reviewed alongside TES pressure?",
                "recommendation": "review_hypothesis",
                "bucket": "cross_domain_hypothesis",
                "missing_evidence": ["causal mechanism", "timing alignment"],
                "heuristic_penalties": ["This is not causal evidence."],
                "heuristic_risk_flags": ["advisory_cross_impact"],
                "llm_review_hint": "Research timing before M3.",
                "source_excerpts": [_excerpt()],
                "traceability": {
                    "artifact_refs": [
                        {
                            "artifact": "m2_review_packet.json",
                            "key": "packet_item_id",
                            "value": "cross-impact",
                        }
                    ],
                    "source_item_ids": ["gaceta-485-pl-560"],
                    "source_urls": ["https://example.com/gaceta-485"],
                },
            },
            {
                "packet_item_id": "generic-watchlist",
                "item_type": "legislative_ranked_record",
                "origin_id": "bill:2026:senado:360",
                "question_seed": "Could a symbolic commemorative bill advance?",
                "recommendation": "monitor",
                "bucket": "watchlist",
                "missing_evidence": ["human public-interest framing"],
                "heuristic_penalties": [],
                "heuristic_risk_flags": [
                    "possible_false_negative_structurally_strong"
                ],
                "llm_review_hint": "Check if this has a real public-interest hook.",
                "source_excerpts": [_excerpt()],
                "traceability": {},
            },
        ]
    }

    payload = build_analyst_leads(_summary(), packet, [])
    by_type = {
        lead_type: [
            lead for lead in payload["leads"] if lead["lead_type"] == lead_type
        ]
        for lead_type in OUTPUT_CONTRACT
    }

    assert payload["schema_version"] == "analyst_leads.v1"
    assert len(by_type["forecast_question"]) == 1
    assert len(by_type["investigation_lead"]) == 1
    assert by_type["forecast_question"][0]["claim_or_question"].startswith("Will")
    assert (
        by_type["investigation_lead"][0]["disposition"]
        == "research_more_before_m3"
    )
    assert "causal mechanism" in by_type["investigation_lead"][0]["caveats"]
    assert all(_required_fields_present(lead) for lead in payload["leads"])

    rendered = render_analyst_leads(payload)
    assert "## Forecast Questions" in rendered
    assert "## Analyst Insights" in rendered
    assert "## Investigation Leads" in rendered
    assert "not forecast-log entries" in rendered
    assert "Should the budget bill" in rendered
    assert "symbolic commemorative" not in rendered


def test_tension_cards_become_analyst_insights_not_forecasts() -> None:
    tension_card = {
        "schema_version": "indicator_tension_cards.v1",
        "card_id": "real_tax_revenue_squeeze",
        "family": "fiscal_capacity",
        "title": "Real tax revenue squeeze",
        "severity": "review",
        "trigger": "Nominal gross tax-revenue growth minus annual IPC is -4.24 pp.",
        "why_it_matters": "Tax collection below inflation can flag fiscal pressure.",
        "agent_prompt": "Check whether this connects to budget or debt questions.",
        "evidence": [
            {
                "label": "DIAN nominal gross tax revenue growth",
                "value": "1.44%",
                "source": "DIAN",
                "period": "2026-03",
                "url": "https://example.com/dian",
            }
        ],
        "caveats": ["Monthly tax collection can be affected by calendars."],
        "suggested_questions": [
            "Will the next DIAN release again trail annual IPC?"
        ],
        "review_policy": "Advisory screen only.",
        "source_refs": [],
    }

    payload = build_analyst_leads(_summary(), {"review_items": []}, [tension_card])

    assert payload["summary"]["forecast_question_count"] == 0
    assert payload["summary"]["analyst_insight_count"] == 1
    lead = payload["leads"][0]
    assert lead["lead_type"] == "analyst_insight"
    assert lead["claim_or_question"].startswith("Nominal gross tax-revenue")
    assert lead["review_context"]["family"] == "fiscal_capacity"
    assert _required_fields_present(lead)

    rendered = render_analyst_leads(payload)
    assert "## Forecast Questions\n\nNo leads in this class." in rendered
    assert "Real tax revenue squeeze" in rendered


def test_court_order_clock_becomes_fail_closed_analyst_insight() -> None:
    court_excerpt = {
        "item_id": "corte-comunicado-26",
        "source_id": "corte_constitucional_comunicados",
        "source_name": "Corte Constitucional - Comunicados",
        "source_type": "legal",
        "title": "Comunicado 26 - Agosto 13 de 2026",
        "url": (
            "https://www.corteconstitucional.gov.co/comunicados/"
            "comunicado-26-agosto-13-de-2026.pdf"
        ),
        "published_at": "2026-08-14T21:04:34Z",
        "content_kind": "parsed_content",
        "metadata_hints": {
            "court_document_kind": "official_communication",
            "written_ruling_available": False,
            "deadline_status": "pending_written_ruling",
            "decision_references": [
                "Sentencia C-259 de 2026",
                "Sentencia SU-261/26",
            ],
            "implementation_or_correction_signal": True,
            "clock_language_signal": True,
        },
        "excerpt": (
            "Sentencia C-259 de 2026. La Corte ordeno al Congreso corregir "
            "la norma dentro de treinta dias. Sentencia SU-261/26 protege "
            "otros derechos."
        ),
    }
    packet = {
        "review_items": [
            {
                "packet_item_id": "court-pension-correction",
                "item_type": "event_signal",
                "origin_id": "cluster:corte:pension-correction",
                "question_seed": "What correction obligations apply?",
                "recommendation": "candidate",
                "bucket": "m1_candidate",
                "missing_evidence": ["Complete written ruling."],
                "heuristic_penalties": [],
                "heuristic_risk_flags": [
                    "possible_false_negative_public_interest"
                ],
                "source_excerpts": [court_excerpt],
                "traceability": {
                    "artifact_refs": [
                        {
                            "artifact": "m1_candidates.json",
                            "key": "candidate_id",
                            "value": "court-pension-correction",
                        }
                    ],
                    "source_item_ids": ["corte-comunicado-26"],
                    "source_urls": [court_excerpt["url"]],
                },
            }
        ]
    }

    payload = build_analyst_leads(_summary(), packet, [])

    assert payload["summary"]["forecast_question_count"] == 0
    assert payload["summary"]["court_ruling_insight_count"] == 1
    assert payload["summary"]["analyst_insight_count"] == 1
    assert payload["summary"]["investigation_lead_count"] == 0
    lead = payload["leads"][0]
    assert lead["lead_type"] == "analyst_insight"
    assert lead["review_context"]["family"] == "constitutional_court_ruling"
    assert lead["review_context"]["deadline_status"] == "pending_written_ruling"
    assert lead["review_context"]["written_ruling_available"] is False
    assert lead["title"].endswith("Comunicado 26 - Agosto 13 de 2026")
    assert "C-259" not in lead["claim_or_question"]
    assert "treinta dias" not in lead["claim_or_question"].lower()
    assert any("not the complete written" in caveat for caveat in lead["caveats"])
    assert "complete written sentencia/auto" in lead["next_check"]


def test_court_communication_without_clock_stays_out_of_analyst_insights() -> None:
    packet = {
        "review_items": [
            {
                "packet_item_id": "court-no-clock",
                "item_type": "event_signal",
                "origin_id": "cluster:corte:no-clock",
                "question_seed": "What did the Court decide?",
                "recommendation": "candidate",
                "bucket": "m1_candidate",
                "missing_evidence": ["Written ruling and operative orders."],
                "heuristic_penalties": [],
                "heuristic_risk_flags": [],
                "source_excerpts": [
                    {
                        "item_id": "corte-comunicado-27",
                        "source_id": "corte_constitucional_comunicados",
                        "source_name": "Corte Constitucional - Comunicados",
                        "title": "Comunicado 27",
                        "url": "https://www.corteconstitucional.gov.co/comunicados/27.pdf",
                        "content_kind": "parsed_content",
                        "metadata_hints": {
                            "implementation_or_correction_signal": True,
                            "clock_language_signal": False,
                        },
                        "excerpt": "La Corte ordeno ajustar la implementacion.",
                    }
                ],
                "traceability": {},
            }
        ]
    }

    payload = build_analyst_leads(_summary(), packet, [])

    assert payload["summary"]["court_ruling_insight_count"] == 0
    assert payload["summary"]["analyst_insight_count"] == 0


def test_procurement_concentration_leads_render_as_analyst_insights() -> None:
    procurement_lead = {
        "lead_id": "analyst_insight:procurement:abc123",
        "lead_type": "analyst_insight",
        "title": "SECOP repeated supplier-entity pair",
        "claim_or_question": (
            "Recent SECOP rows show repeated supplier-entity records worth review."
        ),
        "disposition": "monitor_or_research",
        "evidence": [
            {
                "label": "SECOP II Contrato",
                "value": "supplier: Demo SAS",
                "source": "SECOP II",
                "url": "https://example.com/secop",
            }
        ],
        "caveats": ["This is a concentration screen, not evidence of wrongdoing."],
        "next_check": "Open the underlying SECOP rows.",
        "source_refs": {
            "artifact_refs": [{"artifact": "raw_items.json", "key": "source_id", "value": "secop_*"}],
            "source_item_ids": ["secop-1"],
            "source_urls": ["https://example.com/secop"],
        },
        "review_context": {
            "family": "procurement_concentration",
            "pattern": "repeated_supplier_entity_pair",
        },
    }

    payload = build_analyst_leads(
        _summary(),
        {"review_items": []},
        [],
        [procurement_lead],
    )

    assert payload["summary"]["forecast_question_count"] == 0
    assert payload["summary"]["analyst_insight_count"] == 1
    assert payload["summary"]["procurement_concentration_lead_count"] == 1
    assert payload["leads"][0]["review_context"]["family"] == "procurement_concentration"
    assert _required_fields_present(payload["leads"][0])

    rendered = render_analyst_leads(payload)
    assert "SECOP repeated supplier-entity pair" in rendered
    assert "not evidence of wrongdoing" in rendered


def test_zona_franca_land_use_leads_render_as_analyst_insights() -> None:
    land_use_lead = {
        "lead_id": "analyst_insight:zona-franca:abc123",
        "lead_type": "analyst_insight",
        "title": "Zona franca land-use signal — Rionegro MRO",
        "claim_or_question": (
            "MinCIT's approved-zones registry added a named zona franca in Rionegro."
        ),
        "disposition": "monitor_or_research",
        "evidence": [
            {
                "label": "MinCIT zona franca registry change",
                "value": "location: Rionegro, Antioquia",
                "source": "MinCIT",
                "url": "https://example.com/zf",
            }
        ],
        "caveats": ["This is not investment advice."],
        "next_check": "Open the official resolution.",
        "source_refs": {
            "artifact_refs": [
                {
                    "artifact": "raw_items.json",
                    "key": "source_id",
                    "value": "mincit_zonas_francas",
                }
            ],
            "source_item_ids": ["mincit-zf-change-1"],
            "source_urls": ["https://example.com/zf"],
        },
        "review_context": {
            "family": "land_use_zona_franca",
            "pattern": "new_zona_franca_registry_row",
        },
    }

    payload = build_analyst_leads(
        _summary(),
        {"review_items": []},
        [],
        [],
        [land_use_lead],
    )

    assert payload["summary"]["forecast_question_count"] == 0
    assert payload["summary"]["analyst_insight_count"] == 1
    assert payload["summary"]["zona_franca_land_use_lead_count"] == 1
    assert payload["leads"][0]["review_context"]["family"] == "land_use_zona_franca"
    assert _required_fields_present(payload["leads"][0])

    rendered = render_analyst_leads(payload)
    assert "Zona franca land-use signal" in rendered
    assert "not investment advice" in rendered
