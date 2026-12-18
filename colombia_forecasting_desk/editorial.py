"""Find consequential public decisions even when no forecast question survives."""
from __future__ import annotations

import re
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from .cleaner import fold_accents
from .models import CleanedItem
from .ranker import parse_iso


_BOGOTA = ZoneInfo("America/Bogota")
_TOPICS = {
    "minimum_wage": r"salario minimo|salario vital|auxilio de transporte|smmlv|smlmv",
    "benefits": r"pensiones|subsidios?|colombia mayor|renta ciudadana|ingreso solidario",
    "household_costs": r"tarifas?|gasolina|diesel|acpm|peajes?|servicios publicos",
    "taxes": r"impuestos?|iva|retencion en la fuente|reforma tributaria|uvt",
    "public_budget": r"presupuesto (?:general|nacional)|recorte presupuestal|regalias",
    "labor_rights": r"jornada laboral|reforma laboral|licencia remunerada|recargo nocturno",
    "elections": r"elecciones|consulta popular|calendario electoral|inscripcion de cedulas",
}
_SUBJECTS = {key: re.compile(rf"\b(?:{terms})\b") for key, terms in _TOPICS.items()}
_CHAMBER_VOTES = {"camara_noticias": "camara_votes", "senado_noticias": "senado_votes"}
_VOTE = re.compile(
    r"\b(?:aprueban?|aprobo|aprobaron|aprobacion|aprobad[oa]s?|nego|niegan?|"
    r"rechazo|rechazan?|archivo|archiva|hundio|votacion(?:es)?|votos|avalo|conciliacion)\b"
)
_CHANGE = re.compile(
    r"\b(?:acuerd[oa]|acordaron|acordo|aprobo|aprueba|aprobaron|sanciono|expidio|"
    r"decreto|anuncio|anuncia|fij[ao]|definio|quedo|sube|subio|subira|aumenta(?:n|ra)?|"
    r"aumento|incremento|alza|baj[ao]|redujo|reduce|recorte|elimino|suspendio|"
    r"entra en vigor|rige|convoco|aplazo|modifica|ajust[aeo]|cambi[oa]|nuevo|nueva)\b"
)


def build_editorial_checks(items: list[CleanedItem], run_date: str) -> list[dict]:
    """Group recent leads by subject, independently of clustering and forecast scores."""
    today = date.fromisoformat(run_date)
    # Include Friday releases in Monday's review.
    since = today - timedelta(days=3 if today.weekday() == 0 else 1)
    groups: dict[str, list[dict]] = {}
    for item in items:
        visual = item.metadata.get("visual_review")
        if item.source_id == "gacetas_congreso" and visual:
            # The Imprenta listing stores the printed issue date at midnight UTC.
            published = parse_iso(item.published_at)
            if published and since <= published.date() <= today:
                groups.setdefault("gaceta_visual_review", []).append({
                    "item_id": item.id, "source_id": item.source_id, "url": item.url,
                    "title": item.title, "published_at": item.published_at,
                    "kind": "link_only", "visual_review": visual,
                })
            continue
        if item.trust_role not in {
            "media_signal", "official_signal", "legal_signal", "regulatory_signal",
            "resolution_source",
        } or item.source_type == "calendar":
            continue
        published = parse_iso(item.published_at)
        if not published or not since <= published.astimezone(_BOGOTA).date() <= today:
            continue
        text = fold_accents(f"{item.title} {item.summary}".lower())
        # Reports about the annual wage round often discuss consequences
        # without repeating the announcement verb or the agreed figure.
        wage_round = re.search(r"\b(?:concertacion|salario minimo (?:del? |para )?20\d\d)\b", text)
        # Keep motions and partial votes from the two chambers visible independently.
        chamber = _CHAMBER_VOTES.get(item.source_id)
        if chamber and _VOTE.search(text):
            topics = [chamber]
        elif _CHANGE.search(text) or wage_round:
            topics = [topic for topic, subject in _SUBJECTS.items() if subject.search(text)]
        else:
            continue
        if item.trust_role == "media_signal":
            kind = "media_lead"
        elif item.metadata.get("extraction") in {
            "presidencia_sitemap", "congress_press_listing",
        } and not item.metadata.get("content_extraction"):
            kind = "link_only"
        elif item.quality_notes or not item.metadata.get("content_extraction"):
            kind = "official_lead"
        else:
            kind = "official_text"
        for topic in topics:
            groups.setdefault(topic, []).append({
                "item_id": item.id, "source_id": item.source_id, "url": item.url,
                "title": item.title, "published_at": item.published_at, "kind": kind,
            })

    checks = []
    for topic, rows in sorted(groups.items()):
        # Show the strongest available evidence first. Retain the direct link
        # for verification even if several later reports only discuss effects.
        rows.sort(key=lambda row: (
            row["kind"] == "official_text", row["kind"] == "link_only",
            row["kind"] == "official_lead",
            parse_iso(row["published_at"]), row["item_id"],
        ), reverse=True)
        evidence = rows if topic == "gaceta_visual_review" else rows[:3]
        checks.append({"topic": topic, "evidence": evidence})
    return checks
