"""Indicator Watch parsing, fetching, and assembly.

Responsibility inventory:
- Load the durable indicator card catalog and bundle component defaults.
- Parse supported official HTML/API/XLSX/PDF inputs into observations/components.
- Fetch live structured indicator inputs with fail-closed source-specific cards.
- Convert selected RawItem families, such as ICOCED, TES auctions, and SECOP, into
  indicator observations.
- Merge observed, extra, and pending cards into the stable ordered watch consumed
  by the M1 brief, strict acceptance gates, and M2 review packet.

The static catalog lives in `data/indicator_catalog.json`; keep parser/fetch
logic here so source-specific behavior remains testable in Python.
"""

from __future__ import annotations

import hashlib
import io
import json
import math
import re
import unicodedata
import zipfile
from calendar import monthrange
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from importlib import resources
from typing import Any, Callable, Iterable
from urllib.parse import urljoin, urlsplit
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

import httpx
import pdfplumber
from bs4 import BeautifulSoup

from .cleaner import fold_accents, normalize_whitespace
from .banrep_tls import banrep_ssl_context
from .models import CleanedItem, IndicatorComponent, IndicatorObservation, RawItem


STRUCTURED_INDICATOR_TIMEOUT = httpx.Timeout(10.0, connect=5.0)
BANREP_SERIES_API_BASE = (
    "https://suameca.banrep.gov.co/estadisticas-economicas-back/rest/"
    "estadisticaEconomicaRestService"
)
BANREP_POLICY_RATE_SERIES_ID = 59
BANREP_IBR_OVERNIGHT_SERIES_ID = 241
BANREP_POLICY_IBR_ROWS_LIMIT = 30
BANREP_TES_CURVE_SERIES = {
    "tes_1y": {
        "series_id": 15272,
        "label": "TES pesos 1y zero-coupon",
        "value_key": "banrep_tes_1y_zero_coupon_pct",
    },
    "tes_5y": {
        "series_id": 15273,
        "label": "TES pesos 5y zero-coupon",
        "value_key": "banrep_tes_5y_zero_coupon_pct",
    },
    "tes_10y": {
        "series_id": 15274,
        "label": "TES pesos 10y zero-coupon",
        "value_key": "banrep_tes_10y_zero_coupon_pct",
    },
}
BANREP_POLICY_RATE_SOURCE_URL = (
    "https://suameca.banrep.gov.co/estadisticas-economicas/informacionSerie/"
    "59/tasas_interes_politica_monetaria/"
)
BANREP_IBR_SOURCE_URL = (
    "https://suameca.banrep.gov.co/estadisticas-economicas/informacionSerie/"
    "241/tasas_interes_indicador_bancario_referencia_ibr/"
)
BANREP_TES_CURVE_SOURCE_URL = (
    "https://suameca.banrep.gov.co/estadisticas-economicas/informacionSerie/"
    "220002/tasas_interes_cero_cupon_tes"
)
TRM_API_URL = "https://www.datos.gov.co/resource/32sa-8pi3.json"
TRM_SOURCE_URL = (
    "https://www.datos.gov.co/Econom-a-y-Finanzas/"
    "Tasa-de-Cambio-Representativa-del-Mercado-TRM/32sa-8pi3"
)
TRM_ROWS_LIMIT = 45
IPC_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "precios-y-costos/indice-de-precios-al-consumidor-ipc/"
    "ipc-informacion-tecnica"
)
EMC_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "comercio-interno/encuesta-mensual-de-comercio-emc"
)
EMMET_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/industria/"
    "encuesta-mensual-manufacturera-con-enfoque-territorial-emmet"
)
LABOR_MARKET_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "mercado-laboral/empleo-y-desempleo"
)
GDP_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "cuentas-nacionales/cuentas-nacionales-trimestrales/"
    "pib-informacion-tecnica"
)
ISE_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "cuentas-nacionales/indicador-de-seguimiento-a-la-economia-ise"
)
CEMENT_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "construccion/estadisticas-de-cemento-gris"
)
CONSTRUCTION_LICENSES_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "construccion/licencias-de-construccion"
)
HOUSING_FINANCE_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "construccion/financiacion-de-vivienda"
)
EXPORTS_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "comercio-internacional/exportaciones"
)
IMPORTS_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "comercio-internacional/importaciones"
)
TRADE_BALANCE_URL = (
    "https://www.dane.gov.co/index.php/estadisticas-por-tema/"
    "comercio-internacional/balanza-comercial"
)
ANH_PRODUCTION_URL = (
    "https://www.anh.gov.co/es/operaciones-y-regal%C3%ADas/"
    "sistemas-integrados-operaciones/estad%C3%ADsticas-de-producci%C3%B3n/"
)
XM_API_SOURCE_URL = "https://github.com/EquipoAnaliticaXM/API_XM"
XM_HOURLY_API_URL = "https://servapibi.xm.com.co/hourly"
XM_DAILY_API_URL = "https://servapibi.xm.com.co/daily"
XM_LOOKBACK_DAYS = 10
XM_SPOT_LOOKBACK_DAYS = 14  # Allow for publication lag before the seven-day comparison.
XM_MIN_FULL_DAY_DEMAND_GWH = 100
ANH_CRUDE_RESOURCE_ID = "fdvb-hsrf"
ANH_GAS_RESOURCE_ID = "5dux-bfvx"
ANH_CRUDE_API_URL = (
    f"https://www.datos.gov.co/resource/{ANH_CRUDE_RESOURCE_ID}.json"
)
ANH_GAS_API_URL = f"https://www.datos.gov.co/resource/{ANH_GAS_RESOURCE_ID}.json"
ANH_CRUDE_SOURCE_URL = (
    "https://www.datos.gov.co/Minas-y-Energ-a/"
    f"Produccion-Fiscalizada-Crudo-Consolidada/{ANH_CRUDE_RESOURCE_ID}"
)
ANH_GAS_SOURCE_URL = (
    "https://www.datos.gov.co/Minas-y-Energ-a/"
    f"Produccion-Fiscalizada-Gas-Consolidada/{ANH_GAS_RESOURCE_ID}"
)
ANH_PERIOD_COUNT_LIMIT = 18
ANH_COMPLETENESS_RATIO = 0.75
DIAN_TAX_REVENUE_PAGE_URL = (
    "https://www.dian.gov.co/dian/cifras/Paginas/EstadisticasRecaudo.aspx"
)


@dataclass(frozen=True, slots=True)
class IndicatorDefinition:
    indicator_id: str
    name: str
    category: str
    frequency: str
    source_name: str
    source_url: str
    why_it_matters: str
    correlations: tuple[str, ...]
    next_step: str


INDICATOR_CATALOG_RESOURCE = "indicator_catalog.json"


def _load_indicator_catalog() -> tuple[
    tuple[IndicatorDefinition, ...],
    dict[str, tuple[dict[str, str], ...]],
]:
    catalog_path = resources.files("colombia_forecasting_desk").joinpath(
        "data",
        INDICATOR_CATALOG_RESOURCE,
    )
    with catalog_path.open("r", encoding="utf-8") as handle:
        data = json.load(handle)

    definitions = tuple(
        IndicatorDefinition(
            indicator_id=str(entry["indicator_id"]),
            name=str(entry["name"]),
            category=str(entry["category"]),
            frequency=str(entry["frequency"]),
            source_name=str(entry["source_name"]),
            source_url=str(entry["source_url"]),
            why_it_matters=str(entry["why_it_matters"]),
            correlations=tuple(str(item) for item in entry.get("correlations", ())),
            next_step=str(entry["next_step"]),
        )
        for entry in data.get("indicators", ())
    )

    bundle_components: dict[str, tuple[dict[str, str], ...]] = {}
    for indicator_id, components in data.get("bundle_components", {}).items():
        bundle_components[str(indicator_id)] = tuple(
            {
                "component_id": str(component["component_id"]),
                "name": str(component["name"]),
                "source_name": str(component["source_name"]),
                "source_url": str(component["source_url"]),
                "next_step": str(component["next_step"]),
            }
            for component in components
        )
    return definitions, bundle_components


INDICATOR_DEFINITIONS, _BUNDLE_COMPONENTS = _load_indicator_catalog()


def _definition_map() -> dict[str, IndicatorDefinition]:
    return {definition.indicator_id: definition for definition in INDICATOR_DEFINITIONS}


def _format_period(year: Any, month: Any) -> str:
    if isinstance(year, int) and isinstance(month, int):
        return f"{year}-{month:02d}"
    return ""


def _parse_socrata_date(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _to_float_unrounded(value: Any) -> float | None:
    if value is None:
        return None
    if isinstance(value, int | float):
        return float(value)
    try:
        text = str(value).strip().replace(" ", "").strip(".,")
        if "," in text and "." in text:
            if text.rfind(",") > text.rfind("."):
                text = text.replace(".", "").replace(",", ".")
            else:
                text = text.replace(",", "")
        elif "," in text:
            text = text.replace(",", ".")
        elif text.count(".") > 1:
            text = text.replace(".", "")
        elif "." in text:
            before, after = text.split(".", 1)
            if len(after) == 3 and 1 <= len(before.lstrip("-")) <= 3:
                text = before + after
        return float(text)
    except ValueError:
        return None


def _to_float(value: Any) -> float | None:
    parsed = _to_float_unrounded(value)
    if parsed is None:
        return None
    return round(parsed, 2)


_MONTHS_ES = {
    "enero": 1,
    "febrero": 2,
    "marzo": 3,
    "abril": 4,
    "mayo": 5,
    "junio": 6,
    "julio": 7,
    "agosto": 8,
    "septiembre": 9,
    "setiembre": 9,
    "octubre": 10,
    "noviembre": 11,
    "diciembre": 12,
}

_MONTH_ABBR_ES = {
    "ene": 1,
    "feb": 2,
    "mar": 3,
    "abr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "ago": 8,
    "sep": 9,
    "set": 9,
    "oct": 10,
    "nov": 11,
    "dic": 12,
}

_NUMBER = r"(-?[\d.,]+)"
_PERCENT = rf"{_NUMBER}\s*%"
_MONTH_NAMES = "|".join(_MONTHS_ES)
_GROWTH_WITH_PERCENT = (
    rf"(?:crece|crecio|presento(?: un)? crecimiento(?: de| del)?|"
    rf"presento una variacion de|tuvo(?: un)? crecimiento(?: de| del)?)\s+"
    rf"{_PERCENT}"
)


def _text_from_html(html: str) -> str:
    return normalize_whitespace(
        BeautifulSoup(html, "html.parser").get_text(" ", strip=True)
    )


def _folded_text_from_html(html: str) -> str:
    return fold_accents(_text_from_html(html).lower())


def _month_period(month_name: str, year: str) -> str:
    month = _MONTHS_ES.get(fold_accents(month_name.lower()))
    if month is None:
        return ""
    return f"{int(year)}-{month:02d}"


def _iso_date(year: int, month: int, day: int) -> str | None:
    try:
        return datetime(year, month, day, tzinfo=timezone.utc).strftime(
            "%Y-%m-%dT00:00:00Z"
        )
    except ValueError:
        return None


def _release_date_from_text(text: str) -> str:
    folded = fold_accents(text.lower())
    dates: list[datetime] = []
    for match in re.finditer(r"\b(\d{1,2})[/-](\d{1,2})[/-](20\d{2})\b", folded):
        try:
            dates.append(
                datetime(
                    int(match.group(3)),
                    int(match.group(2)),
                    int(match.group(1)),
                    tzinfo=timezone.utc,
                )
            )
        except ValueError:
            continue
    month_words = "|".join((*_MONTHS_ES, *_MONTH_ABBR_ES))
    date_patterns = (
        rf"\b(\d{{1,2}})\s+de\s+({month_words})\s+(?:de\s+)?(20\d{{2}})\b",
        rf"\b(\d{{1,2}})[-\s]({month_words})[-\s](20\d{{2}})\b",
    )
    for pattern in date_patterns:
        for match in re.finditer(pattern, folded):
            month = _MONTHS_ES.get(match.group(2)) or _MONTH_ABBR_ES.get(
                match.group(2)[:3]
            )
            if month is None:
                continue
            try:
                dates.append(
                    datetime(
                        int(match.group(3)),
                        month,
                        int(match.group(1)),
                        tzinfo=timezone.utc,
                    )
                )
            except ValueError:
                continue
    if not dates:
        return ""
    return max(dates).strftime("%Y-%m-%dT00:00:00Z")


def _latest_release_date(html: str) -> str:
    return _release_date_from_text(_text_from_html(html))


def _date_text_from_iso(value: str) -> str:
    parsed = _parse_iso_date(value)
    return parsed.strftime("%d/%m/%Y") if parsed else ""


def _current_document_links_from_html(
    html: str,
    *,
    source_url: str,
    release_date: str,
) -> list[dict[str, str]]:
    release_date_text = _date_text_from_iso(release_date)
    if not release_date_text:
        return []
    soup = BeautifulSoup(html, "html.parser")
    links: list[dict[str, str]] = []
    seen: set[str] = set()
    for anchor in soup.find_all("a", href=True):
        href = str(anchor["href"])
        if "/files/" not in href:
            continue
        row = anchor.find_parent("tr")
        context = normalize_whitespace(
            (row or anchor.parent or anchor).get_text(" ", strip=True)
        )
        if release_date_text not in context:
            continue
        url = urljoin(source_url, href)
        if url in seen:
            continue
        seen.add(url)
        cells = [
            normalize_whitespace(cell.get_text(" ", strip=True))
            for cell in (row.find_all(["td", "th"]) if row else [])
        ]
        title = cells[0] if cells else context.replace("Descargar", "").strip()
        links.append(
            {
                "title": title,
                "url": url,
                "published_at": cells[1] if len(cells) > 1 else release_date_text,
                "format": cells[2] if len(cells) > 2 else "",
                "size": cells[3] if len(cells) > 3 else "",
            }
        )
    return links


_FRESHNESS_DAYS_BY_FREQUENCY = {
    "daily": 7,
    "monthly": 95,
    "quarterly": 150,
    "daily/monthly": 95,
}


def _parse_iso_date(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _freshness_status(
    status: str,
    release_date: str | None,
    frequency: str,
    now: datetime,
) -> str:
    if status in {"pending_source", "failed"}:
        return "pending" if status == "pending_source" else "failed"
    release = _parse_iso_date(release_date)
    if release is None:
        return "unknown"
    threshold_days = _FRESHNESS_DAYS_BY_FREQUENCY.get(frequency, 120)
    return "stale" if (now - release).days > threshold_days else "current"


def _component(
    *,
    component_id: str,
    name: str,
    status: str,
    source_name: str,
    source_url: str,
    period: str = "",
    release_date: str | None = None,
    headline: str = "",
    values: dict[str, Any] | None = None,
    freshness_status: str = "unknown",
    next_step: str = "",
) -> IndicatorComponent:
    return IndicatorComponent(
        component_id=component_id,
        name=name,
        status=status,
        source_name=source_name,
        source_url=source_url,
        period=period,
        release_date=release_date,
        headline=headline,
        values={
            key: value for key, value in (values or {}).items() if value is not None
        },
        freshness_status=freshness_status,
        next_step=next_step,
    )


def _pending_components(indicator_id: str) -> list[IndicatorComponent]:
    return [
        _component(
            component_id=str(component["component_id"]),
            name=str(component["name"]),
            status="pending_source",
            source_name=str(component["source_name"]),
            source_url=str(component["source_url"]),
            freshness_status="pending",
            next_step=str(component["next_step"]),
        )
        for component in _BUNDLE_COMPONENTS.get(indicator_id, ())
    ]


def _complete_bundle_components(
    indicator_id: str,
    components: list[IndicatorComponent],
) -> list[IndicatorComponent]:
    observed_by_id = {component.component_id: component for component in components}
    completed: list[IndicatorComponent] = []
    for component in _pending_components(indicator_id):
        completed.append(observed_by_id.get(component.component_id, component))
    for component in components:
        if component.component_id not in {item.component_id for item in completed}:
            completed.append(component)
    return completed


def _bundle_values(
    indicator_id: str,
    components: list[IndicatorComponent],
) -> dict[str, Any]:
    observed_components = [
        component for component in components if component.status == "observed"
    ]
    if not observed_components:
        return {}
    total_components = len(_BUNDLE_COMPONENTS.get(indicator_id, ()))
    return {
        "observed_components": len(observed_components),
        "total_components": total_components or len(components),
        "components": {
            component.component_id: component.values
            for component in observed_components
        },
    }


def _component_frequency(indicator_id: str) -> str:
    if indicator_id in {
        "construction_bundle",
        "oil_gas_production",
        "external_trade",
        "fiscal_tax_pulse",
    }:
        return "monthly"
    if indicator_id == "energy_system":
        return "daily"
    return _definition_map()[indicator_id].frequency


def _apply_freshness(
    observation: IndicatorObservation,
    now: datetime,
) -> IndicatorObservation:
    component_frequency = _component_frequency(observation.indicator_id)
    components = [
        replace(
            component,
            freshness_status=_freshness_status(
                component.status,
                component.release_date,
                component_frequency,
                now,
            ),
        )
        for component in observation.components
    ]
    return replace(
        observation,
        freshness_status=_freshness_status(
            observation.status,
            observation.release_date,
            observation.frequency,
            now,
        ),
        components=components,
    )


def _headline_definition(
    definition: IndicatorDefinition,
    *,
    status: str,
    period: str,
    release_date: str,
    headline: str,
    values: dict[str, Any],
    components: list[IndicatorComponent] | None = None,
) -> IndicatorObservation:
    return IndicatorObservation(
        indicator_id=definition.indicator_id,
        name=definition.name,
        category=definition.category,
        status=status,
        frequency=definition.frequency,
        source_name=definition.source_name,
        source_url=definition.source_url,
        period=period,
        release_date=release_date,
        headline=headline,
        values={key: value for key, value in values.items() if value is not None},
        components=components or [],
        why_it_matters=definition.why_it_matters,
        correlations=list(definition.correlations),
        next_step=definition.next_step,
    )


def ipc_observation_from_html(html: str) -> IndicatorObservation | None:
    original_text = _text_from_html(html)
    text = _folded_text_from_html(html)
    match = re.search(
        rf"en\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}}).*?"
        rf"variacion mensual del ipc fue\s+{_PERCENT}.*?"
        rf"variacion ano corrido fue\s+{_PERCENT}.*?"
        rf"(?:variacion\s+)?anual\s+{_PERCENT}",
        text,
    )
    if not match:
        return None
    month_name, year = match.group(1), match.group(2)
    monthly = _to_float(match.group(3))
    year_to_date = _to_float(match.group(4))
    annual = _to_float(match.group(5))
    previous_match = re.search(
        rf"variacion anual del ipc fue\s+{_PERCENT}.*?"
        rf"periodo del ano anterior.*?cuando fue de\s+\(?{_PERCENT}\)?",
        text,
    )
    divisions_match = re.search(
        rf"mayores variaciones se presentaron en las divisiones "
        rf"(.+?)\s+\({_PERCENT}\)\s+y\s+(.+?)\s+\({_PERCENT}\)",
        original_text,
        re.IGNORECASE,
    )
    definition = _definition_map()["ipc_inflation"]
    values: dict[str, Any] = {
        "monthly_variation_pct": monthly,
        "year_to_date_variation_pct": year_to_date,
        "annual_variation_pct": annual,
    }
    if previous_match:
        values["annual_previous_year_pct"] = _to_float(previous_match.group(2))
    if divisions_match:
        values["largest_monthly_divisions"] = [
            {
                "name": normalize_whitespace(divisions_match.group(1)),
                "monthly_variation_pct": _to_float(divisions_match.group(2)),
            },
            {
                "name": normalize_whitespace(divisions_match.group(3)),
                "monthly_variation_pct": _to_float(divisions_match.group(4)),
            },
        ]
    period = _month_period(month_name, year)
    headline = (
        f"DANE IPC {period}: monthly variation {monthly:.2f}%, "
        f"year-to-date {year_to_date:.2f}%, annual {annual:.2f}%."
    )
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=_latest_release_date(html),
        headline=headline,
        values=values,
    )


def _official_dane_url(url: str) -> bool:
    parts = urlsplit(url)
    return (
        parts.scheme == "https"
        and parts.netloc.lower() in {"www.dane.gov.co", "dane.gov.co"}
        and not parts.query
        and not parts.fragment
    )


def _ipc_bulletin_url_period(url: str) -> str:
    if not _official_dane_url(url):
        return ""
    match = re.fullmatch(
        r"/files/operaciones/IPC/(?:([a-z]{3}20\d{2})/)?"
        r"bol-IPC-([a-z]{3})(20\d{2})\.pdf",
        urlsplit(url).path,
        re.IGNORECASE,
    )
    if not match or match[2].lower() not in _MONTH_ABBR_ES:
        return ""
    if match[1] and match[1].lower() != (match[2] + match[3]).lower():
        return ""
    return f"{match[3]}-{_MONTH_ABBR_ES[match[2].lower()]:02d}"


def _current_ipc_bulletin(html: str, landing_url: str) -> tuple[str, str, str]:
    """Select one dated technical PDF under the current information heading."""
    if not _official_dane_url(landing_url):
        raise ValueError("IPC landing page is not an official DANE URL")
    soup = BeautifulSoup(html, "html.parser")
    headings = soup.find_all(re.compile(r"^h[1-6]$"))
    current = []
    for heading in headings:
        text = fold_accents(normalize_whitespace(heading.get_text(" ")).lower())
        match = re.fullmatch(
            rf"informacion\s+({_MONTH_NAMES})\s+(?:de\s+)?(20\d{{2}})", text
        )
        if match:
            current.append((heading, _month_period(match[1], match[2])))
    if len(current) != 1:
        raise ValueError("IPC current reference-period heading is missing or ambiguous")
    heading, period = current[0]
    candidates: set[tuple[str, str]] = set()
    for anchor in soup.find_all("a", href=True):
        # A later history/current-format heading cannot supply a fallback link.
        if anchor.find_previous(re.compile(r"^h[1-6]$")) is not heading:
            continue
        row = anchor.find_parent("tr")
        cells = row.find_all(["td", "th"]) if row else []
        if not cells or _folded_text_from_html(str(cells[0])) != "boletin tecnico":
            continue
        url = urljoin(landing_url, str(anchor["href"]))
        if _ipc_bulletin_url_period(url) != period:
            continue
        dates = {
            _release_date_from_text(match[0])
            for match in re.finditer(r"\b\d{1,2}/\d{1,2}/20\d{2}\b", row.get_text(" "))
        }
        if len(dates) != 1 or "" in dates:
            raise ValueError("IPC bulletin row has no unambiguous publication date")
        candidates.add((url, dates.pop()))
    if len(candidates) != 1:
        raise ValueError("IPC current-period technical bulletin link is missing or ambiguous")
    url, release_date = candidates.pop()
    return url, period, release_date


def _ipc_bulletin_values(
    content: bytes, *, period: str, release_date: str
) -> dict[str, Any]:
    """Extract current national headline facts, without first-release claims."""
    if not content.startswith(b"%PDF"):
        raise ValueError("IPC technical bulletin is not a PDF")
    try:
        with pdfplumber.open(io.BytesIO(content)) as document:
            pages = [page.extract_text() or "" for page in document.pages[:12]]
    except Exception as exc:
        raise ValueError("IPC technical bulletin PDF is unreadable") from exc
    if not pages or len(pages[0].strip()) < 60:
        raise ValueError("IPC technical bulletin has no readable title page")
    folded_pages = [fold_accents(normalize_whitespace(page).lower()) for page in pages]
    cover = folded_pages[0]
    title_pattern = (
        rf"indice de precios al consumidor\s*\(ipc\)\s+"
        rf"({_MONTH_NAMES})\s+(20\d{{2}})\b"
    )
    core_series = r"sin alimentos|sin regulados|inflacion (?:basica|subyacente)|nucleo"
    title_periods = {
        _month_period(match[1], match[2])
        for page in folded_pages
        for match in re.finditer(title_pattern, page)
    }
    if (
        "boletin tecnico" not in cover[:300]
        or not re.search(title_pattern, cover[:500])
        or title_periods != {period}
        or "total nacional" not in cover[:1500]
        or re.search(core_series, cover[:500])
    ):
        raise ValueError("IPC bulletin does not identify the exact national headline period/series")
    publication_dates = {
        _release_date_from_text(match[0])
        for match in re.finditer(
            rf"\b\d{{1,2}}\s+de\s+(?:{_MONTH_NAMES})\s+de\s+20\d{{2}}\b", cover[:500]
        )
    }
    if publication_dates != {release_date}:
        raise ValueError("IPC bulletin publication date disagrees with the landing-page row")

    year, month = map(int, period.split("-"))
    month_name = next(name for name, number in _MONTHS_ES.items() if number == month)
    previous = datetime(year, month, 1) - timedelta(days=1)
    comparison_keys = {
        (previous.year, previous.month): "monthly_variation_pct",
        (year - 1, month): "annual_variation_pct",
    }
    percent = r"(-?\d+(?:[,.]\d+)?)\s*%"
    comparison_pattern = (
        rf"en (?:el mes de )?{month_name} de {year},?\s+"
        rf"el ipc registro una variacion de\s+{percent}\s+"
        rf"en comparacion con\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}})\b"
    )
    ytd_pattern = (
        rf"en lo corrido del ano,?\s*\(enero\s*[-–]\s*{month_name}\),?"
        rf".{{0,300}}?promedio nacional\s*\({percent}\)"
    )
    evidence: dict[str, list[dict[str, Any]]] = {
        key: []
        for key in (
            "monthly_variation_pct", "year_to_date_variation_pct", "annual_variation_pct"
        )
    }
    for page_number, text in enumerate(folded_pages, 1):
        # Year-to-date narrative omits its year; require that page's exact title.
        if not re.search(title_pattern, text):
            continue
        for match in re.finditer(comparison_pattern, text):
            key = comparison_keys.get((int(match[3]), _MONTHS_ES[match[2]]))
            if key:
                evidence[key].append({
                    "page": page_number,
                    "text": match[0],
                    "value": float(match[1].replace(",", ".")),
                })
        for match in re.finditer(ytd_pattern, text):
            if re.search(core_series, match[0]):
                raise ValueError("IPC year-to-date narrative identifies a core series")
            evidence["year_to_date_variation_pct"].append({
                "page": page_number,
                "text": match[0],
                "value": float(match[1].replace(",", ".")),
            })
    values: dict[str, Any] = {}
    for key, matches in evidence.items():
        candidates = {match["value"] for match in matches}
        if len(candidates) != 1:
            raise ValueError(f"IPC national headline {key} is missing or conflicting")
        values[key] = candidates.pop()
    values.update({
        "content_extraction": "dane_ipc_technical_bulletin_pdf",
        "series_variant": "national_headline",
        "source_sha256": hashlib.sha256(content).hexdigest(),
        "extraction_scope": "first twelve pages; exact-period national headline narratives",
        "metric_provenance": evidence,
    })
    return values


def _fetch_ipc_bulletin_observation(
    client: httpx.Client, html: str, landing_url: str
) -> IndicatorObservation:
    linked_url, period, release_date = _current_ipc_bulletin(html, landing_url)
    url = linked_url
    for _ in range(4):
        # Check before each request, even when the supplied client follows redirects.
        if _ipc_bulletin_url_period(url) != period:
            raise ValueError("IPC bulletin redirected outside the official exact-period source")
        with client.stream("GET", url, follow_redirects=False) as response:
            if response.is_redirect:
                location = response.headers.get("location")
                if not location:
                    raise ValueError("IPC bulletin redirect has no destination")
                url = urljoin(url, location)
                continue
            response.raise_for_status()
            if _ipc_bulletin_url_period(str(response.url)) != period:
                raise ValueError("IPC bulletin response is not the official exact-period source")
            chunks = []
            size = 0
            for chunk in response.iter_bytes():
                size += len(chunk)
                if size > 25_000_000:
                    raise ValueError("IPC technical bulletin exceeds the bounded 25 MB download")
                chunks.append(chunk)
            values = _ipc_bulletin_values(
                b"".join(chunks), period=period, release_date=release_date
            )
            values.update({"landing_page_url": landing_url, "linked_bulletin_url": linked_url})
            definition = replace(_definition_map()["ipc_inflation"], source_url=str(response.url))
            return _headline_definition(
                definition,
                status="observed",
                period=period,
                release_date=release_date,
                headline=(
                    f"DANE IPC {period}: monthly variation {values['monthly_variation_pct']:.2f}%, "
                    f"year-to-date {values['year_to_date_variation_pct']:.2f}%, "
                    f"annual {values['annual_variation_pct']:.2f}%."
                ),
                values=values,
            )
    raise ValueError("IPC bulletin exceeded the bounded redirect limit")


def retail_sales_observation_from_html(html: str) -> IndicatorObservation | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"en\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}}),\s+las ventas reales "
        rf"del comercio minorista aumentaron\s+{_PERCENT}\s+y el personal "
        rf"ocupado crecio\s+{_PERCENT}.*?"
        rf"excluyendo el comercio de combustibles.*?fue de\s+{_PERCENT}",
        text,
    )
    if not match:
        return None
    month_name, year = match.group(1), match.group(2)
    sales = _to_float(match.group(3))
    employment = _to_float(match.group(4))
    ex_fuel = _to_float(match.group(5))
    definition = _definition_map()["retail_sales"]
    period = _month_period(month_name, year)
    headline = (
        f"DANE EMC {period}: real retail sales {sales:+.2f}% y/y, "
        f"employment {employment:+.2f}% y/y, ex-fuel sales {ex_fuel:+.2f}% y/y."
    )
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=_latest_release_date(html),
        headline=headline,
        values={
            "real_retail_sales_annual_variation_pct": sales,
            "employment_annual_variation_pct": employment,
            "real_retail_sales_ex_fuel_annual_variation_pct": ex_fuel,
        },
    )


def manufacturing_observation_from_html(html: str) -> IndicatorObservation | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"en\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}})\s+frente a\s+"
        rf"\1\s+de\s+20\d{{2}},\s+la produccion real de la industria "
        rf"manufacturera presento una variacion de\s+{_PERCENT},\s+"
        rf"las ventas reales de\s+{_PERCENT}\s+y el personal ocupado de\s+"
        rf"{_PERCENT}",
        text,
    )
    if not match:
        return None
    month_name, year = match.group(1), match.group(2)
    production = _to_float(match.group(3))
    sales = _to_float(match.group(4))
    employment = _to_float(match.group(5))
    activity_match = re.search(
        r"de las 39 actividades industriales representadas.*?un total de "
        r"(\d+) registraron variaciones positivas.*?(\d+) subsectores "
        r"(?:presentaron|con) variaciones negativas",
        text,
    )
    contribution_match = re.search(
        rf"(?:contribuyendo con|sumando)\s+{_NUMBER}\s+puntos porcentuales.*?"
        rf"(?:con(?: una)? contribucion de|restaron en conjunto)\s+{_NUMBER}"
        rf"\s+puntos porcentuales",
        text,
    )
    values: dict[str, Any] = {
        "real_production_annual_variation_pct": production,
        "real_sales_annual_variation_pct": sales,
        "employment_annual_variation_pct": employment,
    }
    if activity_match:
        values["activities_total_count"] = 39
        values["activities_positive_count"] = int(activity_match.group(1))
        values["activities_negative_count"] = int(activity_match.group(2))
    if contribution_match:
        values["positive_contribution_pp"] = _to_float(contribution_match.group(1))
        negative_contribution = _to_float(contribution_match.group(2))
        if (
            negative_contribution is not None
            and negative_contribution > 0
            and "restaron en conjunto" in contribution_match.group(0)
        ):
            negative_contribution = -negative_contribution
        values["negative_contribution_pp"] = negative_contribution
    definition = _definition_map()["manufacturing"]
    period = _month_period(month_name, year)
    headline = (
        f"DANE EMMET {period}: real production {production:+.2f}% y/y, "
        f"real sales {sales:+.2f}% y/y, employment {employment:+.2f}% y/y."
    )
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=_latest_release_date(html),
        headline=headline,
        values=values,
    )


def labor_market_observation_from_html(html: str) -> IndicatorObservation | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"para\s+(?:el mes de\s+)?({_MONTH_NAMES})\s+de\s+(20\d{{2}}),\s+la tasa de "
        rf"desocupacion del total nacional fue\s+{_PERCENT}",
        text,
    )
    if not match:
        return None
    month_name, year = match.group(1), match.group(2)
    unemployment = _to_float(match.group(3))
    national_context = text[match.end() : match.end() + 900]
    # Do not borrow a missing national comparator or participation value from
    # the following thirteen-cities paragraph.
    national_context = re.split(
        rf"(?:para|en)\s+(?:{_MONTH_NAMES})\s+de\s+20\d{{2}},\s+la tasa de "
        r"desocupacion en el total de las 13 ciudades",
        national_context,
        maxsplit=1,
    )[0]
    unemployment_context = national_context.split("la tasa global de participacion", 1)[0]
    change_match = re.search(
        rf"(disminucion|aumento) de\s+([\d,.]+)\s+puntos porcentuales.*?"
        rf"mismo mes de\s+20\d{{2}}\s+\({_PERCENT}\)",
        unemployment_context,
    )
    if change_match:
        change = _to_float(change_match.group(2))
        if change is not None and change_match.group(1) == "disminucion":
            change = -change
        previous_unemployment = _to_float(change_match.group(3))
    elif re.search(
        r"similar a la (?:registrada|observada).*?mismo mes de\s+20\d{2}",
        unemployment_context,
    ):
        change = 0.0
        previous_unemployment = unemployment
    else:
        change = None
        previous_unemployment = None

    if previous_unemployment is None:
        direct_comparison = re.search(
            rf"mientras que en el mismo mes de\s+{int(year) - 1}\s+fue\s+{_PERCENT}",
            unemployment_context,
        )
        if direct_comparison:
            previous_unemployment = _to_float(direct_comparison.group(1))
            if unemployment is not None and previous_unemployment is not None:
                change = round(unemployment - previous_unemployment, 2)

    participation_match = re.search(
        rf"tasa global de participacion se ubico en\s+{_PERCENT}.*?"
        rf"(?:frente a|en)\s+(?:{_MONTH_NAMES})\s+de\s+20\d{{2}}\s+\({_PERCENT}\)",
        national_context,
    ) or re.search(
        rf"tasa global de participacion se ubico en\s+{_PERCENT}.*?"
        rf"(?:en tanto que|mientras que) en\s+(?:{_MONTH_NAMES})\s+de\s+{int(year) - 1}\s+fue\s+{_PERCENT}",
        national_context,
    )
    occupation_match = re.search(
        rf"tasa de ocupacion (?:fue|en)\s+{_PERCENT}.*?"
        rf"(?:mismo mes del ano anterior|mismo mes de\s+20\d{{2}}|(?:{_MONTH_NAMES})\s+de\s+20\d{{2}})"
        rf"\s+\({_PERCENT}\)",
        national_context,
    )
    if participation_match and occupation_match:
        participation = _to_float(participation_match.group(1))
        previous_participation = _to_float(participation_match.group(2))
        occupation = _to_float(occupation_match.group(1))
        previous_occupation = _to_float(occupation_match.group(2))
    else:
        combined_rates_match = re.search(
            rf"tasa global de participacion se ubico en\s+{_PERCENT}\s+y la "
            rf"tasa de ocupacion en\s+{_PERCENT}.*?"
            rf"estas tasas fueron\s+{_PERCENT}\s+y\s+{_PERCENT}",
            national_context,
        )
        if not combined_rates_match:
            return None
        participation = _to_float(combined_rates_match.group(1))
        occupation = _to_float(combined_rates_match.group(2))
        previous_participation = _to_float(combined_rates_match.group(3))
        previous_occupation = _to_float(combined_rates_match.group(4))
    cities_match = re.search(
        rf"(?:para|en)\s+({_MONTH_NAMES})\s+de\s+20\d{{2}},\s+la tasa de "
        rf"desocupacion en el total de las 13 ciudades.*?fue\s+{_PERCENT},"
        rf".*?mismo mes de 20\d{{2}} fue\s+{_PERCENT}.*?"
        rf"tasa global de participacion se ubico en\s+{_PERCENT}\s+y la "
        rf"tasa de ocupacion en\s+{_PERCENT}.*?"
        rf"estas tasas fueron\s+{_PERCENT}\s+y\s+{_PERCENT}",
        text,
    )
    if not cities_match:
        cities_match = re.search(
            rf"para las 13 ciudades.*?tasa de desocupacion fue\s+{_PERCENT},.*?"
            rf"comparacion con\s+{_PERCENT}\s+observado en\s+({_MONTH_NAMES}) "
            rf"de 20\d{{2}}",
            text,
        )
    values: dict[str, Any] = {
        "national_unemployment_rate_pct": unemployment,
        "national_unemployment_annual_change_pp": change,
        "national_unemployment_previous_year_pct": previous_unemployment,
        "national_participation_rate_pct": participation,
        "national_occupation_rate_pct": occupation,
        "national_participation_previous_year_pct": previous_participation,
        "national_occupation_previous_year_pct": previous_occupation,
    }
    if cities_match:
        offset = 1 if len(cities_match.groups()) == 7 else 0
        values["thirteen_cities_unemployment_rate_pct"] = _to_float(
            cities_match.group(1 + offset)
        )
        values["thirteen_cities_unemployment_previous_year_pct"] = _to_float(
            cities_match.group(2 + offset)
        )
        if len(cities_match.groups()) == 7:
            values["thirteen_cities_participation_rate_pct"] = _to_float(
                cities_match.group(4)
            )
            values["thirteen_cities_occupation_rate_pct"] = _to_float(
                cities_match.group(5)
            )
            values["thirteen_cities_participation_previous_year_pct"] = _to_float(
                cities_match.group(6)
            )
            values["thirteen_cities_occupation_previous_year_pct"] = _to_float(
                cities_match.group(7)
            )
    definition = _definition_map()["labor_market"]
    period = _month_period(month_name, year)
    values["series_variant"] = "national_total_original"
    if previous_unemployment is not None:
        values["national_unemployment_previous_year_period"] = (
            f"{int(year) - 1:04d}-{period[-2:]}"
        )
    headline = (
        f"DANE GEIH {period}: national unemployment {unemployment:.2f}%, "
        f"participation {participation:.2f}%, occupation {occupation:.2f}%."
    )
    # The same page includes RELAB and other labor operations with newer dates.
    # Resolve GEIH's clock and documents only from its own current-period rows.
    soup = BeautifulSoup(html, "html.parser")
    period_month = int(period[-2:])
    month_abbr = next(key for key, value in _MONTH_ABBR_ES.items() if value == period_month)
    geih_rows = []
    for row in soup.find_all("tr"):
        if any(
            "/GEIH/" in str(anchor.get("href", ""))
            and re.search(rf"-{month_abbr}{year}\.(?:pdf|xlsx)(?:$|[?#])", str(anchor["href"]), re.I)
            for anchor in row.find_all("a", href=True)
        ):
            geih_rows.append(str(row))
    document_html = "<table>" + "".join(geih_rows) + "</table>" if geih_rows else html
    release_date = _release_date_from_text(national_context) or _latest_release_date(document_html)
    values["official_documents"] = _current_document_links_from_html(
        document_html,
        source_url=definition.source_url,
        release_date=release_date,
    )
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=release_date,
        headline=headline,
        values=values,
    )


def _gdp_sector_drivers_from_html(
    html: str, *, quarterly_narrative: str
) -> list[dict[str, Any]]:
    soup = BeautifulSoup(html, "html.parser")
    anchors = [
        paragraph
        for paragraph in soup.find_all("p")
        if _folded_text_from_html(str(paragraph)).startswith(quarterly_narrative)
    ]
    if len(anchors) != 1:
        return []

    # The headline and list have different div wrappers on DANE's page. Walk
    # through those wrappers, but never carry quarterly context into a new
    # period/series paragraph, heading, document table, or semantic section.
    anchor = anchors[0]
    scope_tags = ["section", "article", "main", "nav", "aside", "footer"]
    scope = anchor.find_parent(scope_tags)
    introduction = (
        "las actividades economicas que mas contribuyen a la dinamica "
        "del valor agregado son:"
    )
    driver_list = None
    for node in anchor.find_all_next(
        ["p", "ul", "ol", "table", "h1", "h2", "h3", "h4", "h5", "h6"]
        + scope_tags
    ):
        if node.find_parent(["ul", "ol"]):
            continue
        if node.find_parent(scope_tags) is not scope:
            break
        if node.name == "p":
            text = _folded_text_from_html(str(node))
            if not text or text == introduction:
                continue
            if driver_list is None and text.startswith("fuente:"):
                continue
            break
        if node.name not in {"ul", "ol"}:
            break
        if driver_list is not None:
            # Two unlabelled lists in the same context are not a safe match.
            return []
        driver_list = node
    if driver_list is None:
        return []

    drivers: list[dict[str, Any]] = []
    for item in driver_list.find_all("li"):
        text = normalize_whitespace(item.get_text(" ", strip=True))
        match = re.search(
            rf"(.+?)\s+crece\s+{_PERCENT}\s+\(contribuye\s+{_NUMBER}\s+"
            r"puntos? porcentual(?:es)? a la variaci[oó]n anual",
            text,
            re.IGNORECASE,
        )
        if not match:
            return []
        drivers.append(
            {
                "name": normalize_whitespace(match.group(1)),
                "annual_growth_pct": _to_float(match.group(2)),
                "contribution_pp": _to_float(match.group(3)),
            }
        )
    return drivers


def gdp_observation_from_html(html: str) -> IndicatorObservation | None:
    text = _folded_text_from_html(html)
    quarter_pattern = r"((?:primer|segundo|tercer|cuarto|i|ii|iii|iv)\s+trimestre)"
    match = re.search(
        rf"en\s+el\s+{quarter_pattern}\s+de\s+(20\d{{2}})\w*.*?"
        rf"producto interno bruto.*?serie original.*?{_GROWTH_WITH_PERCENT}"
        rf".*?respecto al mismo periodo",
        text,
    )
    if not match:
        return None
    quarter_text, year = match.group(1), match.group(2)
    annual_growth = _to_float(match.group(3))
    adjusted_match = re.search(
        rf"respecto al trimestre inmediatamente anterior.*?serie ajustada.*?"
        rf"{_GROWTH_WITH_PERCENT}",
        text,
    )
    adjusted_growth = _to_float(adjusted_match.group(1)) if adjusted_match else None
    period = _quarter_period(quarter_text, year)
    headline = f"DANE GDP {period}: real GDP {annual_growth:+.2f}% y/y"
    if adjusted_growth is not None:
        headline += f", seasonally adjusted {adjusted_growth:+.2f}% q/q"
    headline += "."
    definition = _definition_map()["gdp_growth"]
    release_date = _latest_release_date(html)
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=release_date,
        headline=headline,
        values={
            "real_gdp_annual_growth_pct": annual_growth,
            "real_gdp_qoq_adjusted_growth_pct": adjusted_growth,
            "sector_drivers": _gdp_sector_drivers_from_html(
                html, quarterly_narrative=match.group(0)
            ),
            "official_documents": _current_document_links_from_html(
                html,
                source_url=definition.source_url,
                release_date=release_date,
            ),
        },
    )


def _ise_series_sentence(text: str) -> str:
    # Stop before another series, release, or sentence; decimal points stay intact.
    return re.split(
        r"\bserie (?:original|ajustada)\b|\bpara el mes de\b|\.(?:\s|$)",
        text,
        maxsplit=1,
    )[0]


def _ise_annual_growth(text: str, *, period: str) -> float | None:
    if re.search(r"\b(?:mensual|mes (?:inmediatamente )?anterior)\b", text):
        return None
    prior_year_period = f"{int(period[:4]) - 1}{period[4:]}"
    for comparison in re.finditer(
        rf"\brespecto al mes de\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}})\w*\b",
        text,
    ):
        if _month_period(comparison.group(1), comparison.group(2)) != prior_year_period:
            return None
    directions = list(re.finditer(r"\b(decrecimiento|crecimiento)\b", text))
    if len(directions) != 1:
        return None
    direction = directions[0]
    value_match = re.match(
        r"\s+(?:de|del)\s+([+−-]?\s*\d+(?:[.,]\d+)?)\s*%",
        text[direction.end():],
    )
    if not value_match:
        return None
    number = value_match.group(1).replace(" ", "").replace("−", "-")
    value = float(number.replace(",", "."))
    if direction.group(1) == "decrecimiento":
        if number.startswith("+") and value > 0:
            return None
        value = -abs(value)
    return round(value, 2)


def ise_observation_from_html(html: str) -> IndicatorObservation | None:
    # Preserve signs and unsupported symbols while removing accents, so malformed
    # signs cannot disappear into an apparently positive rate during ASCII folding.
    text = "".join(
        char
        for char in unicodedata.normalize("NFKD", _text_from_html(html).lower())
        if not unicodedata.combining(char)
    )
    context = r"(?:(?!\bpara el mes de\b|\bserie (?:original|ajustada)\b).)*?"
    match = re.search(
        rf"\bpara el mes de\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}})\w*"
        rf"{context}\b(?:indicador de seguimiento a la economia|ise)\b"
        rf"{context}\bserie original\b",
        text,
    )
    if not match:
        return None
    month_name, year = match.group(1), match.group(2)
    period = _month_period(month_name, year)
    release_text = re.split(r"\bpara el mes de\b", text[match.end():], maxsplit=1)[0]
    original_text = _ise_series_sentence(release_text)
    annual_growth = _ise_annual_growth(original_text, period=period)
    if annual_growth is None:
        return None
    index_match = re.search(rf"\bse ubico en\s+{_NUMBER}", original_text)
    index_value = _to_float(index_match.group(1)) if index_match else None
    adjusted_match = re.search(r"\bserie ajustada\b", release_text)
    adjusted_growth = (
        _ise_annual_growth(
            _ise_series_sentence(release_text[adjusted_match.end():]), period=period
        )
        if adjusted_match
        else None
    )
    index_text = (
        f" index {index_value:.2f},"
        if isinstance(index_value, int | float)
        else ""
    )
    headline = f"DANE ISE {period}:{index_text} activity {annual_growth:+.2f}% y/y"
    if adjusted_growth is not None:
        headline += f", adjusted {adjusted_growth:+.2f}% y/y"
    headline += "."
    definition = _definition_map()["ise_activity"]
    release_date = _latest_release_date(html)
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=release_date,
        headline=headline,
        values={
            "ise_index": index_value,
            "annual_growth_pct": annual_growth,
            "adjusted_annual_growth_pct": adjusted_growth,
            "official_documents": _current_document_links_from_html(
                html,
                source_url=definition.source_url,
                release_date=release_date,
            ),
        },
    )


def cement_component_from_html(html: str) -> IndicatorComponent | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"en\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}}),\s+la produccion de "
        rf"cemento gris a nivel nacional fue de\s+{_NUMBER}\s+miles de "
        rf"toneladas.*?variacion de\s+{_PERCENT}.*?"
        rf"se despacharon al mercado nacional\s+{_NUMBER}\s+miles de "
        rf"toneladas.*?crecimiento del\s+{_PERCENT}",
        text,
    )
    if not match:
        return None
    ytd_match = re.search(
        rf"en el periodo .*? la produccion de cemento gris alcanzo los "
        rf"{_NUMBER}\s+miles de toneladas.*?aumento de\s+{_PERCENT}.*?"
        rf"los despachos al mercado nacional acumularon\s+{_NUMBER}\s+miles "
        rf"de toneladas.*?variacion positiva de\s+{_PERCENT}",
        text,
    )
    month_name, year = match.group(1), match.group(2)
    period = _month_period(month_name, year)
    production = _to_float(match.group(3))
    production_change = _to_float(match.group(4))
    shipments = _to_float(match.group(5))
    shipments_change = _to_float(match.group(6))
    values: dict[str, Any] = {
        "production_thousand_tons": production,
        "production_annual_variation_pct": production_change,
        "domestic_shipments_thousand_tons": shipments,
        "domestic_shipments_annual_variation_pct": shipments_change,
    }
    if ytd_match:
        values.update(
            {
                "year_to_date_production_thousand_tons": _to_float(
                    ytd_match.group(1)
                ),
                "year_to_date_production_variation_pct": _to_float(
                    ytd_match.group(2)
                ),
                "year_to_date_shipments_thousand_tons": _to_float(
                    ytd_match.group(3)
                ),
                "year_to_date_shipments_variation_pct": _to_float(
                    ytd_match.group(4)
                ),
            }
        )
    return _component(
        component_id="cement",
        name="Cement production and shipments",
        status="observed",
        source_name="DANE",
        source_url=CEMENT_URL,
        period=period,
        release_date=_latest_release_date(html),
        headline=(
            f"DANE ECG {period}: cement production {production:.1f}k tons "
            f"({production_change:+.2f}% y/y), domestic shipments "
            f"{shipments:.1f}k tons ({shipments_change:+.2f}% y/y)."
        ),
        values=values,
        next_step="Add regional and channel-distribution annex detail when needed.",
    )


def construction_licenses_component_from_html(html: str) -> IndicatorComponent | None:
    text = _folded_text_from_html(html)
    headline = re.search(
        rf"en\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}})\s+se licenciaron "
        rf"{_NUMBER}\s*m2?\s+para construccion",
        text,
    )
    if not headline:
        return None
    month_name, year, area = headline.groups()
    period = _month_period(month_name, year)
    licensed_area = _to_float(area)
    prior_year = int(year) - 1
    # Keep the comparison and breakdown within the same monthly release.
    body = text[headline.end() :].partition("se licenciaron ")[0]
    comparison = re.search(
        rf"frente a los {_NUMBER}\s*m2? registrados en el mismo mes de {prior_year}\b"
        rf".*?variacion anual de {_PERCENT}.*?destinos no habitacionales \({_PERCENT}\)"
        rf".*?area aprobada para vivienda \({_PERCENT}\)",
        body,
    )
    if comparison:
        prior, total, non_res, housing = comparison.groups()
        housing_declined = False
    else:
        # Earlier releases put the prior area in parentheses and spell out the sign.
        comparison = re.search(
            rf"registrada en el mismo mes de {prior_year}\s+\({_NUMBER}\s*m2?\)"
            rf".*?crecimiento anual de {_PERCENT}.*?aumento de {_PERCENT} en el area "
            rf"aprobada para destinos no habitacionales.*?area aprobada para vivienda "
            rf"(aumento|disminuyo|disminucion) {_PERCENT}",
            body,
        )
        if not comparison:
            return None
        prior, total, non_res, direction, housing = comparison.groups()
        housing_declined = direction.startswith("dismin")
    prior_area, total_growth, non_res_growth, housing_growth = map(
        _to_float, (prior, total, non_res, housing)
    )
    if None in (licensed_area, prior_area, total_growth, non_res_growth, housing_growth):
        return None
    if housing_declined:
        housing_growth = -abs(housing_growth)
    area_match = re.search(
        rf"se aprobaron\s+{_NUMBER}\s*m2?\s+para vivienda.*?"
        rf"destinos no habitacionales (?:alcanzo|fue de)\s+{_NUMBER}\s*m2?",
        body,
    )
    values: dict[str, Any] = {
        "licensed_area_m2": licensed_area,
        "prior_year_licensed_area_m2": prior_area,
        "licensed_area_annual_variation_pct": total_growth,
        "housing_area_annual_variation_pct": housing_growth,
        "non_residential_area_annual_variation_pct": non_res_growth,
    }
    if area_match:
        housing_area, non_res_area = map(_to_float, area_match.groups())
        if (
            housing_area is None
            or non_res_area is None
            or housing_area + non_res_area != licensed_area
        ):
            return None
        values["housing_area_m2"] = housing_area
        values["non_residential_area_m2"] = non_res_area
    return _component(
        component_id="licenses",
        name="Construction licenses",
        status="observed",
        source_name="DANE",
        source_url=CONSTRUCTION_LICENSES_URL,
        period=period,
        release_date=_latest_release_date(html),
        headline=(
            f"DANE ELIC {period}: licensed area {licensed_area:.0f} m2 "
            f"({total_growth:+.2f}% y/y); housing {housing_growth:+.2f}% "
            f"and non-residential {non_res_growth:+.2f}% y/y."
        ),
        values=values,
        next_step="Add destination, municipality, and VIS/non-VIS annex detail when needed.",
    )


def housing_finance_component_from_html(html: str) -> IndicatorComponent | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"durante el\s+(.+?)\s+de\s+(20\d{{2}}),\s+se desembolsaron "
        rf"\$\s*{_NUMBER}\s+millones de pesos corrientes para compra de "
        rf"vivienda.*?\$\s*{_NUMBER}\s+millones fueron creditos de vivienda "
        rf"y\s+\$\s*{_NUMBER}\s+millones fueron leasing habitacional",
        text,
    )
    if not match:
        return None
    real_match = re.search(
        rf"precios constantes.*?sumaron\s+\$\s*{_NUMBER}\s+millones.*?"
        rf"variacion anual de\s+{_PERCENT}",
        text,
    )
    quarter_text, year = match.group(1), match.group(2)
    quarter = _quarter_period(quarter_text, year)
    total = _to_float(match.group(3))
    credit = _to_float(match.group(4))
    leasing = _to_float(match.group(5))
    values: dict[str, Any] = {
        "purchase_disbursements_cop_millions": total,
        "housing_credit_disbursements_cop_millions": credit,
        "leasing_disbursements_cop_millions": leasing,
    }
    if real_match:
        values["real_purchase_disbursements_cop_millions"] = _to_float(
            real_match.group(1)
        )
        values["real_purchase_disbursements_annual_variation_pct"] = _to_float(
            real_match.group(2)
        )
    real_change = values.get("real_purchase_disbursements_annual_variation_pct")
    change_text = (
        f", real disbursements {real_change:+.2f}% y/y"
        if isinstance(real_change, float)
        else ""
    )
    return _component(
        component_id="housing_finance",
        name="Housing finance",
        status="observed",
        source_name="DANE",
        source_url=HOUSING_FINANCE_URL,
        period=quarter,
        release_date=_latest_release_date(html),
        headline=(
            f"DANE FIVI {quarter}: COP {total:.0f} million in purchase "
            f"disbursements{change_text}."
        ),
        values=values,
        next_step="Add credit-type, tenure, and geography annex detail when needed.",
    )


def exports_component_from_html(html: str) -> IndicatorComponent | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"informacion\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}}).*?"
        rf"ventas externas del pais fueron us\$?{_NUMBER}\s+millones fob "
        rf"y presentaron un crecimiento de\s+{_PERCENT}.*?"
        rf"aumento del\s+{_PERCENT}\s+en las ventas externas del grupo de "
        rf"(.+?)\.",
        text,
    )
    if not match:
        return None
    shares_match = re.search(
        rf"combustibles y productos de industrias extractivas participaron "
        rf"con\s+{_PERCENT}.*?agropecuarios, alimentos y bebidas con\s+"
        rf"{_PERCENT}.*?manufacturas con\s+{_PERCENT}.*?otros sectores "
        rf"con\s+{_PERCENT}",
        text,
    )
    period = _month_period(match.group(1), match.group(2))
    exports = _to_float(match.group(3))
    growth = _to_float(match.group(4))
    driver_growth = _to_float(match.group(5))
    driver_group = normalize_whitespace(match.group(6))
    values: dict[str, Any] = {
        "exports_usd_millions_fob": exports,
        "exports_annual_variation_pct": growth,
        "main_driver_group": driver_group,
        "main_driver_annual_variation_pct": driver_growth,
    }
    if shares_match:
        values["export_group_shares_pct"] = {
            "fuels_and_extractives": _to_float(shares_match.group(1)),
            "agriculture_food_beverages": _to_float(shares_match.group(2)),
            "manufacturing": _to_float(shares_match.group(3)),
            "other_sectors": _to_float(shares_match.group(4)),
        }
    return _component(
        component_id="exports",
        name="Goods exports",
        status="observed",
        source_name="DANE / DIAN",
        source_url=EXPORTS_URL,
        period=period,
        release_date=_latest_release_date(html),
        headline=(
            f"DANE exports {period}: US${exports:,.1f}m FOB "
            f"({growth:+.2f}% y/y); main driver {driver_group} "
            f"({driver_growth:+.2f}% y/y)."
        ),
        values=values,
        next_step="Add destination and product annex drivers when needed.",
    )


def imports_component_from_html(html: str) -> IndicatorComponent | None:
    text = _folded_text_from_html(html)
    match = re.search(
        rf"informacion\s+({_MONTH_NAMES})\s+(?:de\s+)?(20\d{{2}}).*?"
        rf"importaciones fueron us\$?{_NUMBER}\s+millones cif y presentaron "
        rf"un crecimiento de\s+{_PERCENT}.*?aumento de\s+{_PERCENT}\s+en "
        rf"el grupo de\s+(.+?)\.",
        text,
    )
    if not match:
        return None
    shares_match = re.search(
        rf"importaciones de manufacturas participaron con\s+{_PERCENT}.*?"
        rf"agropecuarios, alimentos y bebidas con\s+{_PERCENT}.*?"
        rf"combustibles y productos de las industrias extractivas con\s+"
        rf"{_PERCENT}.*?otros sectores con\s+{_PERCENT}",
        text,
    )
    period = _month_period(match.group(1), match.group(2))
    imports = _to_float(match.group(3))
    growth = _to_float(match.group(4))
    driver_growth = _to_float(match.group(5))
    driver_group = normalize_whitespace(match.group(6))
    values: dict[str, Any] = {
        "imports_usd_millions_cif": imports,
        "imports_annual_variation_pct": growth,
        "main_driver_group": driver_group,
        "main_driver_annual_variation_pct": driver_growth,
    }
    if shares_match:
        values["import_group_shares_pct"] = {
            "manufacturing": _to_float(shares_match.group(1)),
            "agriculture_food_beverages": _to_float(shares_match.group(2)),
            "fuels_and_extractives": _to_float(shares_match.group(3)),
            "other_sectors": _to_float(shares_match.group(4)),
        }
    return _component(
        component_id="imports",
        name="Goods imports",
        status="observed",
        source_name="DANE / DIAN",
        source_url=IMPORTS_URL,
        period=period,
        release_date=_latest_release_date(html),
        headline=(
            f"DANE imports {period}: US${imports:,.1f}m CIF "
            f"({growth:+.2f}% y/y); main driver {driver_group} "
            f"({driver_growth:+.2f}% y/y)."
        ),
        values=values,
        next_step="Add origin, CUODE, and product annex drivers when needed.",
    )


def trade_balance_component_from_html(html: str) -> IndicatorComponent | None:
    text = _folded_text_from_html(html)
    headings = re.findall(
        rf"\binformacion\s+({_MONTH_NAMES})\s+(?:de\s+)?(20\d{{2}})\b", text
    )
    # Require the published monthly narrative, including its explicit FOB basis.
    # A year-to-date total or a CIF figure is not a substitute.
    amount = r"((?:\d{1,3}(?:\.\d{3})+|\d+)(?:,\d+)?)"
    matches = list(re.finditer(
        rf"\ben\s+({_MONTH_NAMES})\s+de\s+(20\d{{2}})\s+se registro un "
        rf"(deficit|superavit) en la balanza comercial colombiana de "
        rf"us\$\s*{amount}\s+millones fob,\s+mientras que en "
        rf"({_MONTH_NAMES})\s+de\s+(20\d{{2}})\s+se presento un "
        rf"(deficit|superavit) de us\$\s*{amount}\s+millones fob\.",
        text,
    ))
    updates = re.findall(
        rf"informacion actualizada el \d{{1,2}} de (?:{_MONTH_NAMES}) de 20\d{{2}}\b",
        text,
    )
    if len(headings) != 1 or len(matches) != 1 or len(updates) != 1:
        return None
    match = matches[0]
    period = _month_period(match[1], match[2])
    prior_period = _month_period(match[5], match[6])
    release_date = _release_date_from_text(updates[0])
    if (
        period != _month_period(*headings[0])
        or prior_period != f"{int(match[2]) - 1}-{period[-2:]}"
        or not release_date
        or release_date[:7] <= period
    ):
        return None
    balance = float(match[4].replace(".", "").replace(",", "."))
    prior_balance = float(match[8].replace(".", "").replace(",", "."))
    if match[3] == "deficit":
        balance = -balance
    if match[7] == "deficit":
        prior_balance = -prior_balance
    return _component(
        component_id="trade_balance",
        name="Goods trade balance",
        status="observed",
        source_name="DANE / DIAN",
        source_url=TRADE_BALANCE_URL,
        period=period,
        release_date=release_date,
        headline=f"DANE goods trade balance {period}: US${balance:,.1f}m FOB.",
        values={
            "goods_trade_balance_usd_millions": balance,
            "valuation": "FOB",
            "frequency": "monthly",
            "prior_year_period": prior_period,
            "prior_year_goods_trade_balance_usd_millions": prior_balance,
            "content_extraction": "dane_trade_balance_headline_html",
            "source_text": match[0],
        },
        next_step="Use the monthly FOB balance. Compare growth only with matched FOB flows.",
    )


def _monthly_fob_flows(content: bytes, balance: IndicatorComponent) -> dict[str, Any]:
    """Check both national monthly rows against DANE's published balances."""
    rows = _xlsx_first_sheet_rows(content)
    labels = [
        [fold_accents(normalize_whitespace(cell).lower()) for cell in row]
        for row in rows
    ]
    columns = ["mes", "exportaciones", "importaciones", "balanza comercial"]
    if (
        labels.count(columns) != 1
        or ["colombia, balanza comercial mensual. total nacional"] not in labels
        or ["", "millones de dolares fob"] not in labels
    ):
        raise ValueError("Expected DANE's national monthly FOB series")
    updates = [row[0] for row in labels if row and row[0].startswith("actualizado el ")]
    if len(updates) != 1 or _release_date_from_text(updates[0]) != balance.release_date:
        raise ValueError("FOB workbook and published balance have different release dates")
    data = rows[labels.index(columns) + 1:]

    def flows(period: str, published: float) -> tuple[float, float]:
        month = date.fromisoformat(period + "-01")
        serial = str((month - date(1899, 12, 30)).days)
        matches = [row for row in data if row and row[0] == serial]
        if len(matches) != 1:
            raise ValueError(f"Expected one FOB row for {period}")
        exports, imports, net = map(float, matches[0][1:4])
        if (
            not all(math.isfinite(x) and x > 0 for x in (exports, imports))
            or round(net, 1) != published
            or round(exports - imports, 1) != published
        ):
            raise ValueError(f"FOB amounts do not reconcile for {period}")
        return exports, imports

    prior = balance.values["prior_year_period"]
    exports, imports = flows(balance.period, balance.values["goods_trade_balance_usd_millions"])
    old_exports, old_imports = flows(
        prior, balance.values["prior_year_goods_trade_balance_usd_millions"]
    )
    return {
        "period": balance.period,
        "prior_year_period": prior,
        "imports_usd_millions": imports,
        "exports_usd_millions": exports,
        "prior_year_imports_usd_millions": old_imports,
        "prior_year_exports_usd_millions": old_exports,
        "imports_yoy_pct": round((imports / old_imports - 1) * 100, 1),
        "exports_yoy_pct": round((exports / old_exports - 1) * 100, 1),
        "sha256": hashlib.sha256(content).hexdigest(),
    }


def _with_monthly_fob_flows(
    client: httpx.Client, html: str, balance: IndicatorComponent,
) -> IndicatorComponent:
    # A failed annex must never discard a verified balance from the HTML.
    links = set()
    for anchor in BeautifulSoup(html, "html.parser").select("a[href]"):
        try:
            url = urljoin(TRADE_BALANCE_URL, anchor["href"])
            if not _official_dane_url(url):
                continue
        except ValueError:
            continue
        match = re.fullmatch(
            r"/files/operaciones/BCOM/anex-BCOM-Mensual-([a-z]{3})(20\d{2})\.xlsx",
            urlsplit(url).path, re.I,
        )
        if match:
            period = _format_period(int(match[2]), _MONTH_ABBR_ES.get(match[1].lower()))
            if period == balance.period:
                links.add(url)
    if len(links) != 1:
        return replace(balance, values={
            **balance.values, "monthly_fob_gap": "No unique monthly workbook for this period.",
        })
    url = links.pop()
    try:
        response = client.get(url, follow_redirects=False)
        response.raise_for_status()
        flows = _monthly_fob_flows(response.content, balance)
    except (httpx.HTTPError, ValueError, KeyError, IndexError, zipfile.BadZipFile,
            ElementTree.ParseError, RuntimeError) as exc:
        return replace(balance, values={
            **balance.values, "monthly_fob_gap": f"{type(exc).__name__}: {exc}",
            "monthly_fob_source_url": url,
        })
    return replace(balance, values={
        **balance.values, "monthly_fob": {**flows, "source_url": url},
    })


def _quarter_period(quarter_text: str, year: str) -> str:
    folded = fold_accents(quarter_text.lower())
    mapping = {
        "primer trimestre": "Q1",
        "i trimestre": "Q1",
        "segundo trimestre": "Q2",
        "ii trimestre": "Q2",
        "tercer trimestre": "Q3",
        "iii trimestre": "Q3",
        "cuarto trimestre": "Q4",
        "iv trimestre": "Q4",
    }
    for key, quarter in mapping.items():
        if key in folded:
            return f"{year}-{quarter}"
    return year


def _bundle_observation_from_components(
    indicator_id: str,
    components: Iterable[IndicatorComponent],
    *,
    failed_headline: str,
    observed_headline_prefix: str,
) -> IndicatorObservation | None:
    component_list = list(components)
    observed_components = [
        component for component in component_list if component.status == "observed"
    ]
    failed_components = [
        component for component in component_list if component.status == "failed"
    ]
    if not observed_components:
        if not failed_components:
            return None
        definition = _definition_map()[indicator_id]
        return _headline_definition(
            definition,
            status="failed",
            period="",
            release_date="",
            headline=failed_headline,
            values={},
            components=_complete_bundle_components(indicator_id, component_list),
        )
    definition = _definition_map()[indicator_id]
    latest_component = max(
        observed_components,
        key=lambda component: component.release_date or "",
    )
    values = {
        component.component_id: component.values for component in observed_components
    }
    component_ids = ", ".join(component.component_id for component in observed_components)
    completed = _complete_bundle_components(indicator_id, component_list)
    return _headline_definition(
        definition,
        status="observed",
        period=latest_component.period,
        release_date=latest_component.release_date or "",
        headline=f"{observed_headline_prefix}: {component_ids}.",
        values={
            "observed_components": len(observed_components),
            "total_components": len(_BUNDLE_COMPONENTS[indicator_id]),
            "components": values,
        },
        components=completed,
    )


def construction_bundle_observation_from_components(
    components: Iterable[IndicatorComponent],
) -> IndicatorObservation | None:
    return _bundle_observation_from_components(
        "construction_bundle",
        components,
        failed_headline="Construction bundle components failed to fetch or parse.",
        observed_headline_prefix="Construction bundle has observed components",
    )


def energy_system_observation_from_components(
    components: Iterable[IndicatorComponent],
) -> IndicatorObservation | None:
    return _bundle_observation_from_components(
        "energy_system",
        components,
        failed_headline="Energy system components failed to fetch or parse.",
        observed_headline_prefix="Energy system has observed components",
    )


def oil_gas_observation_from_components(
    components: Iterable[IndicatorComponent],
) -> IndicatorObservation | None:
    return _bundle_observation_from_components(
        "oil_gas_production",
        components,
        failed_headline="Oil and gas production components failed to fetch or parse.",
        observed_headline_prefix="Oil and gas production has observed components",
    )


def external_trade_observation_from_components(
    components: Iterable[IndicatorComponent],
) -> IndicatorObservation | None:
    observation = _bundle_observation_from_components(
        "external_trade",
        components,
        failed_headline="External trade components failed to fetch or parse.",
        observed_headline_prefix="External trade has observed components",
    )
    if observation is None or observation.status != "observed":
        return observation
    by_id = {
        component.component_id: component
        for component in observation.components
        if component.status == "observed"
    }
    exports = by_id.get("exports")
    imports = by_id.get("imports")
    balance = by_id.get("trade_balance")
    if (
        exports is None
        or imports is None
        or exports.period != imports.period
        or not isinstance(exports.values.get("exports_usd_millions_fob"), float)
        or not isinstance(imports.values.get("imports_usd_millions_cif"), float)
    ):
        caveat = (
            "Exports, imports, and the official FOB balance are not all collected "
            "for one matching month; consult each component's period."
        )
        trade_components = [item for item in (exports, imports) if item is not None]
        latest_trade = max(trade_components, key=lambda item: item.period, default=None)
        return replace(
            observation,
            period=latest_trade.period if latest_trade else observation.period,
            release_date=latest_trade.release_date if latest_trade else observation.release_date,
            headline=f"{observation.headline} {caveat}",
            values={
                **observation.values,
                "goods_trade_balance_status": "unavailable_matched_components",
                "goods_trade_balance_caveat": caveat,
            },
        )
    caveat = (
        "Exports are valued FOB while imports are valued CIF and cannot be "
        "subtracted. The official monthly FOB balance was not collected."
    )
    values = {
        **observation.values,
        "goods_trade_balance_status": "unavailable_official_balance",
        "goods_trade_balance_caveat": caveat,
    }
    balance_text = "official comparable balance unavailable"
    if balance is not None and balance.period != exports.period:
        values["goods_trade_balance_status"] = "unavailable_period_mismatch"
        values["goods_trade_balance_caveat"] = (
            f"Official FOB balance covers {balance.period}, while exports and "
            f"imports cover {exports.period}; no matched balance is available. "
            "FOB exports and CIF imports cannot be subtracted."
        )
    elif (
        balance is not None
        and balance.values.get("valuation") == "FOB"
        and balance.values.get("frequency") == "monthly"
        and isinstance(balance.values.get("goods_trade_balance_usd_millions"), float)
    ):
        amount = balance.values["goods_trade_balance_usd_millions"]
        values.update({
            "goods_trade_balance_status": "observed_official_fob",
            "goods_trade_balance_usd_millions": amount,
            "goods_trade_balance_valuation": "FOB",
            "goods_trade_balance_source_url": balance.source_url,
            "goods_trade_balance_release_date": balance.release_date,
            "goods_trade_balance_caveat": (
                "Balance is DANE's published monthly FOB result, not a subtraction "
                "of the separately reported FOB exports and CIF imports."
            ),
        })
        balance_text = f"official balance US${amount:,.1f}m FOB"
    matched_components = [exports, imports]
    headline = f"DANE external trade {exports.period}: {balance_text}."
    if values["goods_trade_balance_status"] == "observed_official_fob":
        matched_components.append(balance)
        flows = balance.values.get("monthly_fob")
        if flows and flows["period"] == exports.period:
            values["goods_trade_fob_growth"] = flows
            headline += (
                f" On the same FOB basis, imports {flows['imports_yoy_pct']:+.1f}%"
                f" and exports {flows['exports_yoy_pct']:+.1f}% year over year."
            )
        else:
            headline += " Matched FOB growth rates could not be verified."
    return replace(
        observation,
        period=exports.period,
        release_date=max(item.release_date or "" for item in matched_components),
        headline=headline,
        values=values,
    )


def fiscal_tax_observation_from_components(
    components: Iterable[IndicatorComponent],
) -> IndicatorObservation | None:
    return _bundle_observation_from_components(
        "fiscal_tax_pulse",
        components,
        failed_headline="Fiscal/tax pulse components failed to fetch or parse.",
        observed_headline_prefix="Fiscal/tax pulse has observed components",
    )


@dataclass(frozen=True, slots=True)
class TrmPoint:
    value: float
    valid_from: datetime
    valid_to: datetime | None
    unit: str


def _trm_points(rows: Iterable[dict[str, Any]]) -> list[TrmPoint]:
    points: list[TrmPoint] = []
    for row in rows:
        if not isinstance(row, dict) or row.get("unidad", "COP") != "COP":
            continue
        value = _to_float(row.get("valor"))
        valid_from = _parse_socrata_date(row.get("vigenciadesde"))
        if value is None or not math.isfinite(value) or value <= 0 or valid_from is None:
            continue
        points.append(
            TrmPoint(
                value=value,
                valid_from=valid_from,
                valid_to=_parse_socrata_date(row.get("vigenciahasta")),
                unit=str(row.get("unidad") or "COP"),
            )
        )
    return sorted(points, key=lambda point: point.valid_from, reverse=True)


def _trm_covering(points: list[TrmPoint], day: date) -> TrmPoint | None:
    # Socrata publishes inclusive Colombian calendar dates, including weekends.
    matches = [
        point for point in points
        if point.valid_to and point.valid_from.date() <= day <= point.valid_to.date()
    ]
    return matches[0] if len(matches) == 1 else None


def _change(
    latest: TrmPoint,
    baseline: TrmPoint | None,
) -> tuple[float | None, float | None]:
    if baseline is None or baseline.value == 0:
        return None, None
    delta = round(latest.value - baseline.value, 2)
    return delta, round((delta / baseline.value) * 100, 2)


def trm_observation_from_rows(
    rows: Iterable[dict[str, Any]],
    *,
    as_of: date | None = None,
) -> IndicatorObservation | None:
    points = _trm_points(rows)
    if not points:
        return None

    latest = _trm_covering(points, as_of) if as_of else points[0]
    if latest is None:
        return None

    def baseline(days: int) -> TrmPoint | None:
        target = latest.valid_from.date() - timedelta(days=days)
        if as_of is not None:
            return _trm_covering(points, target)
        # Offline snapshots may only include effective start dates.
        return next((p for p in points if p.valid_from.date() <= target), None)

    previous, seven_day, thirty_day = baseline(1), baseline(7), baseline(30)
    daily_delta, daily_pct = _change(latest, previous)
    seven_day_delta, seven_day_pct = _change(latest, seven_day)
    thirty_day_delta, thirty_day_pct = _change(latest, thirty_day)
    definition = _definition_map()["trm_usd_cop"]
    valid_from = latest.valid_from.strftime("%Y-%m-%d")
    values = {
        "trm_cop_per_usd": latest.value,
        "valid_from": valid_from,
        "valid_to": latest.valid_to.date().isoformat() if latest.valid_to else None,
        "daily_change_cop": daily_delta,
        "daily_change_pct": daily_pct,
        "seven_day_change_cop": seven_day_delta,
        "seven_day_change_pct": seven_day_pct,
        "thirty_day_change_cop": thirty_day_delta,
        "thirty_day_change_pct": thirty_day_pct,
    }
    headline = f"TRM vigente desde {valid_from}: {latest.value:.2f} {latest.unit}/USD."
    if seven_day_delta is not None and seven_day_pct is not None:
        direction = "depreciation" if seven_day_delta > 0 else "appreciation"
        headline += (
            f" Seven-day move: {seven_day_delta:+.2f} COP "
            f"({seven_day_pct:+.2f}%), peso {direction}."
        )
    return IndicatorObservation(
        indicator_id=definition.indicator_id,
        name=definition.name,
        category=definition.category,
        status="observed",
        frequency=definition.frequency,
        source_name=definition.source_name,
        source_url=definition.source_url,
        period=valid_from,
        release_date=valid_from + "T00:00:00Z",
        headline=headline,
        values={k: v for k, v in values.items() if v is not None},
        why_it_matters=definition.why_it_matters,
        correlations=list(definition.correlations),
        next_step=definition.next_step,
    )


def _parse_dmy_date(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    match = re.search(r"\b(\d{1,2})/(\d{1,2})/(20\d{2})\b", value)
    if not match:
        return None
    try:
        return datetime(
            int(match.group(3)),
            int(match.group(2)),
            int(match.group(1)),
            tzinfo=timezone.utc,
        )
    except ValueError:
        return None


def _as_utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _latest_banrep_row(
    rows: Iterable[dict[str, Any]], as_of: datetime | None
) -> tuple[datetime, dict[str, Any]] | None:
    as_of_utc = _as_utc(as_of)
    dated_rows: list[tuple[datetime, dict[str, Any]]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        parsed = _parse_dmy_date(row.get("fecha"))
        if parsed is None:
            continue
        if as_of_utc is not None and parsed > as_of_utc:
            continue
        dated_rows.append((parsed, row))
    if not dated_rows:
        return None
    return max(dated_rows, key=lambda item: item[0])


def policy_rate_ibr_observation_from_rows(
    policy_rows: Iterable[dict[str, Any]],
    ibr_rows: Iterable[dict[str, Any]],
    as_of: datetime | None = None,
) -> IndicatorObservation | None:
    policy_latest = _latest_banrep_row(_policy_ibr_dated_rows(policy_rows), as_of)
    ibr_latest = _latest_banrep_row(_policy_ibr_dated_rows(ibr_rows), as_of)
    if policy_latest is None or ibr_latest is None:
        return None
    policy_date, policy = policy_latest
    ibr_date, ibr = ibr_latest
    policy_rate = _to_float_unrounded(policy.get("valor"))
    ibr_rate = _to_float_unrounded(ibr.get("valor"))
    if policy_rate is None or ibr_rate is None:
        return None
    latest_date = max(policy_date, ibr_date)
    period = latest_date.strftime("%Y-%m-%d")
    spread = round(ibr_rate - policy_rate, 3)
    definition = _definition_map()["policy_rate_ibr"]
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=period + "T00:00:00Z",
        headline=(
            f"BanRep {period}: policy rate {policy_rate:.2f}%, "
            f"IBR overnight nominal {ibr_rate:.3f}%, spread {spread:+.3f} pp."
        ),
        values={
            "policy_rate_pct": policy_rate,
            "policy_rate_date": policy_date.strftime("%Y-%m-%d"),
            "ibr_overnight_nominal_pct": ibr_rate,
            "ibr_date": ibr_date.strftime("%Y-%m-%d"),
            "ibr_policy_spread_pp": spread,
            "policy_rate_source_url": BANREP_POLICY_RATE_SOURCE_URL,
            "ibr_source_url": BANREP_IBR_SOURCE_URL,
        },
    )


def _policy_ibr_dated_rows(rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Read SUAMECA's nested series without mistaking its current header for history."""
    dated = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        data = row.get("data")
        if not isinstance(data, list):
            dated.append(row)
            continue
        for point in data:
            if not isinstance(point, list) or len(point) < 2:
                continue
            try:
                stamp = datetime.fromtimestamp(float(point[0]) / 1000, timezone.utc)
            except (ValueError, TypeError, OverflowError, OSError):
                continue
            dated.append({"fecha": stamp.strftime("%d/%m/%Y"), "valor": point[1]})
    return dated


def banrep_tes_curve_component_from_rows(
    rows_by_tenor: dict[str, Iterable[dict[str, Any]]],
) -> IndicatorComponent | None:
    values: dict[str, Any] = {}
    dates: list[datetime] = []
    observed_series: list[dict[str, Any]] = []
    for tenor_key, config in BANREP_TES_CURVE_SERIES.items():
        dated_rows: list[tuple[datetime, dict[str, Any]]] = []
        for row in rows_by_tenor.get(tenor_key, []):
            if not isinstance(row, dict) or row.get("isSerie") != "SI":
                continue
            date = _parse_dmy_date(row.get("fecha"))
            value = _to_float_unrounded(row.get("valor"))
            if date is None or value is None:
                continue
            dated_rows.append((date, row))
        if not dated_rows:
            return None
        latest_date, latest_row = max(dated_rows, key=lambda item: item[0])
        latest_value = _to_float_unrounded(latest_row.get("valor"))
        if latest_value is None:
            return None
        dates.append(latest_date)
        values[str(config["value_key"])] = latest_value
        values[f"{tenor_key}_date"] = latest_date.strftime("%Y-%m-%d")
        observed_series.append(
            {
                "tenor": tenor_key,
                "series_id": config["series_id"],
                "name": latest_row.get("nombre") or config["label"],
                "date": latest_date.strftime("%Y-%m-%d"),
                "value_pct": latest_value,
            }
        )
    period_date = max(dates)
    period = period_date.strftime("%Y-%m-%d")
    values["observed_series"] = observed_series
    return _component(
        component_id="banrep_tes_curve",
        name="BanRep TES zero-coupon curve",
        status="observed",
        source_name="Banco de la República",
        source_url=BANREP_TES_CURVE_SOURCE_URL,
        period=period,
        release_date=period + "T00:00:00Z",
        headline=(
            f"BanRep TES zero-coupon {period}: 1y "
            f"{values['banrep_tes_1y_zero_coupon_pct']:.2f}%, 5y "
            f"{values['banrep_tes_5y_zero_coupon_pct']:.2f}%, 10y "
            f"{values['banrep_tes_10y_zero_coupon_pct']:.2f}%."
        ),
        values=values,
        next_step="Uses verified SUAMECA child series 15272, 15273, and 15274 only.",
    )


def _iso_date_from_ymd(value: str) -> str:
    return value + "T00:00:00Z"


def _latest_xm_item(items: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    dated_items = [
        item for item in items if isinstance(item.get("Date"), str) and item.get("Date")
    ]
    if not dated_items:
        return None
    return max(dated_items, key=lambda item: str(item["Date"]))


def _hourly_entity_values(item: dict[str, Any]) -> list[float]:
    entities = item.get("HourlyEntities")
    if not isinstance(entities, list) or not entities:
        return []
    values = entities[0].get("Values")
    if not isinstance(values, dict):
        return []
    parsed: list[float] = []
    for hour in range(1, 25):
        value = _to_float(values.get(f"Hour{hour:02d}"))
        if value is not None:
            parsed.append(value)
    return parsed


def _daily_entity_value(item: dict[str, Any]) -> float | None:
    entities = item.get("DailyEntities")
    if not isinstance(entities, list) or not entities:
        return None
    return _to_float_unrounded(entities[0].get("Value"))


def electricity_demand_component_from_xm_response(
    payload: dict[str, Any],
) -> IndicatorComponent | None:
    candidates: list[tuple[str, list[float], float]] = []
    for item in payload.get("Items", []):
        if not isinstance(item, dict) or not isinstance(item.get("Date"), str):
            continue
        hourly_kwh = _hourly_entity_values(item)
        if not hourly_kwh:
            continue
        demand_gwh = round(sum(hourly_kwh) / 1_000_000, 2)
        candidates.append((str(item["Date"]), hourly_kwh, demand_gwh))
    if not candidates:
        return None
    complete_candidates = [
        candidate
        for candidate in candidates
        if candidate[2] >= XM_MIN_FULL_DAY_DEMAND_GWH
    ]
    period, hourly_kwh, demand_gwh = max(
        complete_candidates or candidates,
        key=lambda candidate: candidate[0],
    )
    peak_mw = round((max(hourly_kwh) / 1_000), 2)
    return _component(
        component_id="electricity_demand",
        name="Electricity demand",
        status="observed",
        source_name="XM",
        source_url=XM_API_SOURCE_URL,
        period=period,
        release_date=_iso_date_from_ymd(period),
        headline=(
            f"XM {period}: SIN electricity demand {demand_gwh:.2f} GWh; "
            f"hourly peak {peak_mw:.2f} MW."
        ),
        values={
            "demand_gwh": demand_gwh,
            "peak_hourly_mw": peak_mw,
            "hour_count": len(hourly_kwh),
        },
        next_step="Add regulated/non-regulated demand split when useful.",
    )


def reservoir_component_from_xm_response(
    payload: dict[str, Any],
) -> IndicatorComponent | None:
    item = _latest_xm_item(payload.get("Items", []))
    if item is None:
        return None
    value = _daily_entity_value(item)
    if value is None:
        return None
    reservoir_pct = round(value * 100, 2) if abs(value) <= 1 else value
    period = str(item["Date"])
    return _component(
        component_id="reservoir_useful_volume",
        name="Reservoir useful volume",
        status="observed",
        source_name="XM",
        source_url=XM_API_SOURCE_URL,
        period=period,
        release_date=_iso_date_from_ymd(period),
        headline=f"XM {period}: SIN useful reservoir volume {reservoir_pct:.2f}%.",
        values={"reservoir_useful_volume_pct": reservoir_pct},
        next_step="Add reservoir-level stress detail when useful.",
    )


def _xm_spot_price(item: dict[str, Any]) -> float | None:
    entities = item.get("DailyEntities")
    if not isinstance(entities, list) or len(entities) != 1:
        return None
    entity = entities[0]
    if not isinstance(entity, dict) or entity.get("Id", "Sistema") != "Sistema":
        return None
    # XM returns decimal strings, including values with exactly three decimals.
    try:
        value = float(str(entity.get("Value")).replace(",", "."))
    except ValueError:
        return None
    return value if math.isfinite(value) else None


def spot_price_component_from_xm_response(
    payload: dict[str, Any],
) -> IndicatorComponent | None:
    metric = payload.get("Metric")
    if isinstance(metric, dict) and metric.get("Id") not in (None, "PPPrecBolsNaci"):
        return None
    items = payload.get("Items")
    if not isinstance(items, list):
        return None
    prices: dict[date, float | None] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        try:
            day = date.fromisoformat(str(item.get("Date")))
        except ValueError:
            continue
        value = _xm_spot_price(item)
        if day in prices and prices[day] != value:
            # Conflicting observations do not establish a price for this date.
            value = None
        prices[day] = value
    if not prices:
        return None
    latest = max(prices)
    price = prices[latest]
    if price is None:
        return None
    period = latest.isoformat()
    headline = f"XM {period}: weighted national spot price {price:.2f} COP/kWh."
    # Anchor the history to the observation. A later scan with no new price
    # must not look like a revision simply because the request window moved.
    week_ago = latest - timedelta(days=7)
    history = []
    for day, base in sorted(prices.items()):
        if day < week_ago or base is None:
            continue
        point = {"date": day.isoformat(), "cop_per_kwh": base}
        if day < latest and base > 0:
            change = (price - base) / base * 100
            point["change_to_latest_pct"] = round(change, 4)
            if day == week_ago:
                headline += f" {change:+.1f}% from {base:.2f} on {day}."
        history.append(point)
    return _component(
        component_id="spot_price",
        name="Spot price",
        status="observed",
        source_name="XM",
        source_url="https://sinergox.xm.com.co/Paginas/Home.aspx",
        period=period,
        release_date=_iso_date_from_ymd(period),
        headline=headline,
        values={"spot_price_cop_per_kwh": round(price, 2), "spot_price_history": history},
        next_step="Use dates from this XM response for spot-price comparisons.",
    )


def _period_from_anh_count(row: dict[str, Any]) -> tuple[int, int, int] | None:
    year = _to_float(row.get("vigencia"))
    month = _to_float(row.get("mes"))
    count = _to_float(row.get("count"))
    if year is None or month is None or count is None:
        return None
    return int(year), int(month), int(count)


def latest_complete_anh_period(
    period_counts: Iterable[dict[str, Any]],
) -> tuple[int, int] | None:
    periods = [
        period for row in period_counts if (period := _period_from_anh_count(row))
    ]
    if not periods:
        return None
    max_count = max(count for _, _, count in periods)
    min_complete_count = max_count * ANH_COMPLETENESS_RATIO
    for year, month, count in sorted(periods, reverse=True):
        if count >= min_complete_count:
            return year, month
    year, month, _ = max(periods)
    return year, month


def _top_departments(
    rows: Iterable[dict[str, Any]],
    value_field: str,
) -> list[dict[str, Any]]:
    totals: dict[str, float] = {}
    for row in rows:
        department = normalize_whitespace(str(row.get("departamento") or "Unknown"))
        value = _to_float(row.get(value_field))
        if value is None:
            continue
        totals[department] = totals.get(department, 0.0) + value
    return [
        {"name": name, "value": round(value, 2)}
        for name, value in sorted(totals.items(), key=lambda item: item[1], reverse=True)[
            :5
        ]
    ]


def _anh_period_label(rows: list[dict[str, Any]], year: int, month: int) -> str:
    for row in rows:
        month_name = row.get("nombre_mes") or row.get("nombremes")
        if isinstance(month_name, str) and month_name.strip():
            return f"{month_name.strip()} {year}"
    return f"{year}-{month:02d}"


def crude_oil_component_from_anh_rows(
    rows: Iterable[dict[str, Any]],
    *,
    year: int,
    month: int,
    release_date: str,
) -> IndicatorComponent | None:
    row_list = list(rows)
    total_barrels = sum(
        value
        for row in row_list
        if (value := _to_float(row.get("produccion_bls"))) is not None
    )
    if not total_barrels:
        return None
    days = monthrange(year, month)[1]
    average_bpd = round(total_barrels / days, 2)
    period = f"{year}-{month:02d}"
    return _component(
        component_id="oil_production",
        name="Crude oil production",
        status="observed",
        source_name="ANH / datos.gov.co",
        source_url=ANH_CRUDE_SOURCE_URL,
        period=period,
        release_date=release_date,
        headline=(
            f"ANH crude {period}: {average_bpd:,.0f} barrels/day average "
            f"from {_anh_period_label(row_list, year, month)} field rows."
        ),
        values={
            "total_barrels": round(total_barrels, 2),
            "average_barrels_per_day": average_bpd,
            "field_rows": len(row_list),
            "top_departments_by_barrels": _top_departments(
                row_list, "produccion_bls"
            ),
        },
        next_step="Add field/operator contribution changes and royalty linkage later.",
    )


def fiscalized_gas_component_from_anh_rows(
    rows: Iterable[dict[str, Any]],
    *,
    year: int,
    month: int,
    release_date: str,
) -> IndicatorComponent | None:
    row_list = list(rows)
    total_kpc = sum(
        value
        for row in row_list
        if (value := _to_float(row.get("produccionkpc"))) is not None
    )
    if not total_kpc:
        return None
    days = monthrange(year, month)[1]
    average_mmcfd = round((total_kpc / days) / 1_000, 2)
    period = f"{year}-{month:02d}"
    return _component(
        component_id="gas_production",
        name="Fiscalized gas production",
        status="observed",
        source_name="ANH / datos.gov.co",
        source_url=ANH_GAS_SOURCE_URL,
        period=period,
        release_date=release_date,
        headline=(
            f"ANH gas {period}: {average_mmcfd:,.2f} million cubic feet/day "
            f"average from {_anh_period_label(row_list, year, month)} field rows."
        ),
        values={
            "total_kpc": round(total_kpc, 2),
            "average_million_cubic_feet_per_day": average_mmcfd,
            "field_rows": len(row_list),
            "top_departments_by_kpc": _top_departments(row_list, "produccionkpc"),
        },
        next_step="Add commercialized gas, demand balance, and import-risk linkage later.",
    )


def _socrata_rows_updated_release_date(metadata: dict[str, Any]) -> str:
    timestamp = metadata.get("rowsUpdatedAt") or metadata.get("viewLastModified")
    if isinstance(timestamp, int):
        return datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime(
            "%Y-%m-%dT00:00:00Z"
        )
    return ""


_XLSX_NS = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}


def _xlsx_column_index(cell_ref: str) -> int:
    letters = "".join(char for char in cell_ref if char.isalpha())
    index = 0
    for char in letters:
        index = index * 26 + (ord(char.upper()) - ord("A") + 1)
    return index - 1


def _xlsx_shared_strings(workbook: zipfile.ZipFile) -> list[str]:
    try:
        root = ElementTree.fromstring(workbook.read("xl/sharedStrings.xml"))
    except KeyError:
        return []
    shared: list[str] = []
    for item in root.findall("m:si", _XLSX_NS):
        shared.append(
            "".join(text.text or "" for text in item.findall(".//m:t", _XLSX_NS))
        )
    return shared


def _xlsx_first_sheet_rows(xlsx_bytes: bytes) -> list[list[str]]:
    workbook = zipfile.ZipFile(io.BytesIO(xlsx_bytes))
    shared = _xlsx_shared_strings(workbook)
    root = ElementTree.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
    rows: list[list[str]] = []
    for row in root.findall(".//m:row", _XLSX_NS):
        values_by_index: dict[int, str] = {}
        for cell in row.findall("m:c", _XLSX_NS):
            value_node = cell.find("m:v", _XLSX_NS)
            value = ""
            if value_node is not None and value_node.text is not None:
                value = value_node.text
                if cell.get("t") == "s":
                    value = shared[int(value)]
            elif cell.get("t") == "inlineStr":
                value = "".join(
                    text.text or "" for text in cell.findall(".//m:t", _XLSX_NS)
                )
            if value:
                values_by_index[_xlsx_column_index(str(cell.get("r") or ""))] = value
        if not values_by_index:
            rows.append([])
            continue
        max_index = max(values_by_index)
        rows.append([values_by_index.get(index, "") for index in range(max_index + 1)])
    return rows


def _month_number_from_text(value: Any) -> int | None:
    if not isinstance(value, str):
        return None
    folded = fold_accents(value.lower())
    return _MONTHS_ES.get(folded) or _MONTH_ABBR_ES.get(folded[:3])


def _row_value_by_header(
    row: list[str],
    headers: list[str],
    header_text: str,
) -> float | None:
    folded_header = fold_accents(header_text.lower())
    for index, header in enumerate(headers):
        if folded_header in fold_accents(str(header).lower()):
            if index < len(row):
                return _to_float(row[index])
            return None
    return None


def fiscal_tax_observation_from_dian_xlsx(xlsx_bytes: bytes) -> IndicatorObservation | None:
    rows = _xlsx_first_sheet_rows(xlsx_bytes)
    header_index = next(
        (
            index
            for index, row in enumerate(rows)
            if any(str(value).strip() == "Año" for value in row)
            and any(str(value).strip() == "Mes" for value in row)
        ),
        None,
    )
    if header_index is None:
        return None
    headers = [header.strip() for header in rows[header_index]]
    year_col = headers.index("Año")
    month_col = headers.index("Mes")
    data: list[tuple[int, int, list[str]]] = []
    for row in rows[header_index + 1 :]:
        if len(row) <= max(year_col, month_col):
            continue
        year = _to_float(row[year_col])
        month = _month_number_from_text(row[month_col])
        if year is None or month is None:
            continue
        data.append((int(year), month, row))
    if not data:
        return None
    year, month, latest_row = max(data, key=lambda item: (item[0], item[1]))
    previous_row = next(
        (
            row
            for row_year, row_month, row in data
            if row_year == year - 1 and row_month == month
        ),
        None,
    )
    total = _row_value_by_header(latest_row, headers, "Total (A+B+C)")
    internal = _row_value_by_header(latest_row, headers, "A. Internos")
    external = _row_value_by_header(latest_row, headers, "B. Externos")
    income_tax = _row_value_by_header(latest_row, headers, "1. Renta")
    internal_vat = _row_value_by_header(latest_row, headers, "2. IVA interno")
    tariff = _row_value_by_header(latest_row, headers, "19.Arancel")
    external_vat = _row_value_by_header(latest_row, headers, "20. IVA Externo")
    previous_total = (
        _row_value_by_header(previous_row, headers, "Total (A+B+C)")
        if previous_row
        else None
    )
    if total is None:
        return None
    annual_change = (
        round(((total - previous_total) / previous_total) * 100, 2)
        if total is not None and previous_total not in {None, 0}
        else None
    )
    release_text = " ".join(
        str(value)
        for row in rows[: header_index + 1] + rows[-4:]
        for value in row
        if value
    )
    release_date = _release_date_from_text(release_text)
    period = f"{year}-{month:02d}"
    definition = _definition_map()["fiscal_tax_pulse"]
    values = {
        "gross_tax_revenue_cop_millions": total,
        "gross_tax_revenue_annual_variation_pct": annual_change,
        "internal_tax_revenue_cop_millions": internal,
        "external_tax_revenue_cop_millions": external,
        "income_tax_cop_millions": income_tax,
        "internal_vat_cop_millions": internal_vat,
        "tariff_revenue_cop_millions": tariff,
        "external_vat_cop_millions": external_vat,
        "previous_year_same_month_cop_millions": previous_total,
    }
    headline = (
        f"DIAN tax collection {period}: COP {total:,.0f} million gross "
        f"revenue"
        + (
            f" ({annual_change:+.2f}% y/y)."
            if annual_change is not None
            else "."
        )
    )
    component = _component(
        component_id="tax_collection",
        name="DIAN tax collection",
        status="observed",
        source_name="DIAN",
        source_url=DIAN_TAX_REVENUE_PAGE_URL,
        period=period,
        release_date=release_date,
        headline=headline,
        values=values,
        next_step="Parsed from DIAN's official monthly tax-collection XLSX ZIP.",
    )
    return _headline_definition(
        definition,
        status="observed",
        period=period,
        release_date=release_date,
        headline=headline,
        values=values,
        components=_complete_bundle_components("fiscal_tax_pulse", [component]),
    )


def _failed_observation(
    definition: IndicatorDefinition,
    message: str,
) -> IndicatorObservation:
    return IndicatorObservation(
        indicator_id=definition.indicator_id,
        name=definition.name,
        category=definition.category,
        status="failed",
        frequency=definition.frequency,
        source_name=definition.source_name,
        source_url=definition.source_url,
        headline=message,
        why_it_matters=definition.why_it_matters,
        correlations=list(definition.correlations),
        next_step=definition.next_step,
    )


def _fetch_trm_observation(client: httpx.Client, *, as_of: date) -> IndicatorObservation:
    definition = _definition_map()["trm_usd_cop"]
    params = {
        "$select": "valor,unidad,vigenciadesde,vigenciahasta",
        "$order": "vigenciadesde DESC",
        "$limit": str(TRM_ROWS_LIMIT),
    }
    try:
        try:
            response = client.get(TRM_API_URL, params=params)
        except httpx.TimeoutException:
            response = client.get(TRM_API_URL, params=params)
        response.raise_for_status()
        rows = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        return _failed_observation(
            definition,
            f"Structured TRM fetch failed: {exc.__class__.__name__}: {exc}",
        )

    if not isinstance(rows, list):
        return _failed_observation(
            definition,
            "Structured TRM fetch returned non-list JSON.",
        )
    observation = trm_observation_from_rows(rows, as_of=as_of)
    if observation is None:
        return _failed_observation(
            definition,
            f"Structured TRM fetch found no unique valid rate covering {as_of} in Bogotá.",
        )
    return observation


def _fetch_banrep_series_rows(
    client: httpx.Client,
    series_id: int,
    *,
    limit: int = 5,
) -> list[dict[str, Any]] | None:
    response = client.get(
        f"{BANREP_SERIES_API_BASE}/consultaInformacionSerieXTipoDato",
        params={
            "idSerie": str(series_id),
            "tipoDato": "1",
            "cantDatos": str(limit),
        },
        headers={"Content-type": "application/json; charset=utf-8"},
    )
    response.raise_for_status()
    rows = response.json()
    if not isinstance(rows, list):
        return None
    return [row for row in rows if isinstance(row, dict)]


def _fetch_policy_rate_ibr_observation(
    client: httpx.Client, as_of: datetime | None = None
) -> IndicatorObservation:
    definition = _definition_map()["policy_rate_ibr"]
    try:
        policy_rows = _fetch_banrep_series_rows(
            client,
            BANREP_POLICY_RATE_SERIES_ID,
            limit=BANREP_POLICY_IBR_ROWS_LIMIT,
        )
        ibr_rows = _fetch_banrep_series_rows(
            client,
            BANREP_IBR_OVERNIGHT_SERIES_ID,
            limit=BANREP_POLICY_IBR_ROWS_LIMIT,
        )
    except (httpx.HTTPError, ValueError) as exc:
        return _failed_observation(
            definition,
            f"BanRep SUAMECA fetch failed: {exc.__class__.__name__}: {exc}",
        )
    if policy_rows is None or ibr_rows is None:
        return _failed_observation(
            definition,
            "BanRep SUAMECA fetch returned non-list JSON.",
        )
    observation = policy_rate_ibr_observation_from_rows(
        policy_rows, ibr_rows, as_of=as_of
    )
    if observation is None:
        return _failed_observation(
            definition,
            "BanRep SUAMECA fetch returned no parseable non-future policy/IBR rows.",
        )
    return observation


def _fetch_banrep_tes_curve_component(client: httpx.Client) -> IndicatorComponent:
    try:
        rows_by_tenor = {
            tenor_key: _fetch_banrep_series_rows(
                client,
                int(config["series_id"]),
            )
            for tenor_key, config in BANREP_TES_CURVE_SERIES.items()
        }
    except (httpx.HTTPError, ValueError) as exc:
        return _failed_component(
            "fiscal_tax_pulse",
            component_id="banrep_tes_curve",
            headline=f"BanRep TES SUAMECA fetch failed: {exc.__class__.__name__}: {exc}",
        )
    if any(rows is None for rows in rows_by_tenor.values()):
        return _failed_component(
            "fiscal_tax_pulse",
            component_id="banrep_tes_curve",
            headline="BanRep TES SUAMECA fetch returned non-list JSON.",
        )
    component = banrep_tes_curve_component_from_rows(
        {
            key: rows or []
            for key, rows in rows_by_tenor.items()
        }
    )
    if component is None:
        return _failed_component(
            "fiscal_tax_pulse",
            component_id="banrep_tes_curve",
            headline="BanRep TES SUAMECA fetch returned no parseable 1y/5y/10y rows.",
        )
    return component


_DANE_HTML_INDICATORS: tuple[
    tuple[
        str,
        str,
        Callable[[str], IndicatorObservation | None],
    ],
    ...,
] = (
    ("ipc_inflation", IPC_URL, ipc_observation_from_html),
    ("labor_market", LABOR_MARKET_URL, labor_market_observation_from_html),
    ("gdp_growth", GDP_URL, gdp_observation_from_html),
    ("ise_activity", ISE_URL, ise_observation_from_html),
    ("retail_sales", EMC_URL, retail_sales_observation_from_html),
    ("manufacturing", EMMET_URL, manufacturing_observation_from_html),
)

_DANE_CONSTRUCTION_COMPONENTS: tuple[
    tuple[
        str,
        str,
        Callable[[str], IndicatorComponent | None],
    ],
    ...,
] = (
    ("cement", CEMENT_URL, cement_component_from_html),
    ("licenses", CONSTRUCTION_LICENSES_URL, construction_licenses_component_from_html),
    ("housing_finance", HOUSING_FINANCE_URL, housing_finance_component_from_html),
)

_DANE_TRADE_COMPONENTS: tuple[
    tuple[
        str,
        str,
        Callable[[str], IndicatorComponent | None],
    ],
    ...,
] = (
    ("exports", EXPORTS_URL, exports_component_from_html),
    ("imports", IMPORTS_URL, imports_component_from_html),
    ("trade_balance", TRADE_BALANCE_URL, trade_balance_component_from_html),
)

_XM_ENERGY_COMPONENTS: tuple[
    tuple[
        str,
        str,
        str,
        Callable[[dict[str, Any]], IndicatorComponent | None],
    ],
    ...,
] = (
    (
        "electricity_demand",
        XM_HOURLY_API_URL,
        "DemaReal",
        electricity_demand_component_from_xm_response,
    ),
    (
        "reservoir_useful_volume",
        XM_DAILY_API_URL,
        "PorcVoluUtilDiar",
        reservoir_component_from_xm_response,
    ),
    (
        "spot_price",
        XM_DAILY_API_URL,
        "PPPrecBolsNaci",
        spot_price_component_from_xm_response,
    ),
)

_ANH_PRODUCTION_COMPONENTS: tuple[
    tuple[
        str,
        str,
        str,
        str,
        Callable[..., IndicatorComponent | None],
    ],
    ...,
] = (
    (
        "oil_production",
        ANH_CRUDE_RESOURCE_ID,
        ANH_CRUDE_API_URL,
        "produccion_bls",
        crude_oil_component_from_anh_rows,
    ),
    (
        "gas_production",
        ANH_GAS_RESOURCE_ID,
        ANH_GAS_API_URL,
        "produccionkpc",
        fiscalized_gas_component_from_anh_rows,
    ),
)


def _fetch_dane_html_observation(
    client: httpx.Client,
    indicator_id: str,
    url: str,
    parser: Callable[[str], IndicatorObservation | None],
) -> IndicatorObservation:
    definition = _definition_map()[indicator_id]
    try:
        response = client.get(url)
        response.raise_for_status()
    except httpx.HTTPError as exc:
        return _failed_observation(
            definition,
            f"DANE headline fetch failed: {exc.__class__.__name__}: {exc}",
        )
    observation = parser(response.text)
    if observation is None and indicator_id == "ipc_inflation":
        try:
            return _fetch_ipc_bulletin_observation(client, response.text, str(response.url))
        except (httpx.HTTPError, ValueError) as exc:
            return _failed_observation(
                definition,
                f"DANE IPC headline bulletin fallback failed: {exc.__class__.__name__}: {exc}",
            )
    if observation is None:
        return _failed_observation(
            definition,
            "DANE headline fetch returned no parseable current-result text.",
        )
    return observation


def _component_default(indicator_id: str, component_id: str) -> dict[str, Any]:
    defaults = {
        str(component["component_id"]): component
        for component in _BUNDLE_COMPONENTS[indicator_id]
    }
    return defaults[component_id]


def _failed_component(
    indicator_id: str,
    component_id: str,
    headline: str,
) -> IndicatorComponent:
    default = _component_default(indicator_id, component_id)
    return _component(
        component_id=component_id,
        name=str(default["name"]),
        status="failed",
        source_name=str(default["source_name"]),
        source_url=str(default["source_url"]),
        headline=headline,
        freshness_status="failed",
        next_step=str(default["next_step"]),
    )


def _fetch_dane_component(
    client: httpx.Client,
    component_id: str,
    url: str,
    parser: Callable[[str], IndicatorComponent | None],
    indicator_id: str = "construction_bundle",
) -> IndicatorComponent:
    try:
        response = client.get(url)
        response.raise_for_status()
    except httpx.HTTPError as exc:
        return _failed_component(
            indicator_id,
            component_id=component_id,
            headline=f"DANE component fetch failed: {exc.__class__.__name__}: {exc}",
        )
    component = parser(response.text)
    if component is None:
        return _failed_component(
            indicator_id,
            component_id=component_id,
            headline="DANE component fetch returned no parseable current-result text.",
        )
    if component_id == "trade_balance":
        return _with_monthly_fob_flows(client, response.text, component)
    return component


def _fetch_xm_component(
    client: httpx.Client,
    component_id: str,
    url: str,
    metric_id: str,
    parser: Callable[[dict[str, Any]], IndicatorComponent | None],
    *,
    end_date: date,
) -> IndicatorComponent:
    lookback = XM_SPOT_LOOKBACK_DAYS if component_id == "spot_price" else XM_LOOKBACK_DAYS
    start_date = end_date - timedelta(days=lookback)
    try:
        response = client.post(
            url,
            json={
                "MetricId": metric_id,
                "StartDate": start_date.isoformat(),
                "EndDate": end_date.isoformat(),
                "Entity": "Sistema",
            },
        )
        response.raise_for_status()
        payload = response.json()
    except (httpx.HTTPError, ValueError) as exc:
        return _failed_component(
            "energy_system",
            component_id=component_id,
            headline=f"XM component fetch failed: {exc.__class__.__name__}: {exc}",
        )
    if not isinstance(payload, dict):
        return _failed_component(
            "energy_system",
            component_id=component_id,
            headline="XM component fetch returned non-object JSON.",
        )
    component = parser(payload)
    if component is None:
        return _failed_component(
            "energy_system",
            component_id=component_id,
            headline="XM component fetch returned no parseable rows.",
        )
    return component


def _fetch_anh_component(
    client: httpx.Client,
    component_id: str,
    resource_id: str,
    api_url: str,
    value_field: str,
    parser: Callable[..., IndicatorComponent | None],
) -> IndicatorComponent:
    try:
        counts_response = client.get(
            api_url,
            params={
                "$select": "vigencia,mes,count(*)",
                "$group": "vigencia,mes",
                "$order": "vigencia DESC, mes DESC",
                "$limit": str(ANH_PERIOD_COUNT_LIMIT),
            },
        )
        counts_response.raise_for_status()
        period_counts = counts_response.json()
    except (httpx.HTTPError, ValueError) as exc:
        return _failed_component(
            "oil_gas_production",
            component_id=component_id,
            headline=f"ANH period lookup failed: {exc.__class__.__name__}: {exc}",
        )
    if not isinstance(period_counts, list):
        return _failed_component(
            "oil_gas_production",
            component_id=component_id,
            headline="ANH period lookup returned non-list JSON.",
        )
    period = latest_complete_anh_period(period_counts)
    if period is None:
        return _failed_component(
            "oil_gas_production",
            component_id=component_id,
            headline="ANH period lookup returned no parseable periods.",
        )
    year, month = period
    try:
        rows_response = client.get(
            api_url,
            params={
                "$select": f"vigencia,mes,departamento,{value_field}",
                "$where": f"vigencia='{year}' AND mes='{month}'",
                "$limit": "5000",
            },
        )
        rows_response.raise_for_status()
        rows = rows_response.json()
        metadata_response = client.get(
            f"https://www.datos.gov.co/api/views/{resource_id}"
        )
        metadata_response.raise_for_status()
        metadata = metadata_response.json()
    except (httpx.HTTPError, ValueError) as exc:
        return _failed_component(
            "oil_gas_production",
            component_id=component_id,
            headline=f"ANH rows fetch failed: {exc.__class__.__name__}: {exc}",
        )
    if not isinstance(rows, list) or not isinstance(metadata, dict):
        return _failed_component(
            "oil_gas_production",
            component_id=component_id,
            headline="ANH rows fetch returned an unexpected JSON shape.",
        )
    component = parser(
        rows,
        year=year,
        month=month,
        release_date=_socrata_rows_updated_release_date(metadata),
    )
    if component is None:
        return _failed_component(
            "oil_gas_production",
            component_id=component_id,
            headline="ANH rows fetch returned no parseable production values.",
        )
    return component


def _fetch_dian_tax_observation(client: httpx.Client) -> IndicatorObservation:
    try:
        index = client.get(DIAN_TAX_REVENUE_PAGE_URL, follow_redirects=True)
        index.raise_for_status()
        archive_urls = set()
        for link in BeautifulSoup(index.text, "html.parser").find_all("a", href=True):
            label = normalize_whitespace(link.get_text(" ", strip=True)).lower()
            if "recaudo mensual por tipo de impuesto" not in label:
                continue
            url = urljoin(str(index.url), link["href"])
            parsed = urlsplit(url)
            if (
                parsed.scheme == "https"
                and parsed.hostname in {"www.dian.gov.co", "dian.gov.co"}
                and parsed.path.lower().endswith(".zip")
            ):
                archive_urls.add(url)
        if len(archive_urls) != 1:
            return _failed_tax_collection_observation(
                f"DIAN statistics page listed {len(archive_urls)} distinct monthly tax archives; expected one."
            )
        response = client.get(archive_urls.pop(), follow_redirects=True)
        response.raise_for_status()
        archive = zipfile.ZipFile(io.BytesIO(response.content))
        xlsx_name = next(
            name for name in archive.namelist() if name.lower().endswith(".xlsx")
        )
        observation = fiscal_tax_observation_from_dian_xlsx(archive.read(xlsx_name))
    except (httpx.HTTPError, ValueError, KeyError, StopIteration, zipfile.BadZipFile, ElementTree.ParseError) as exc:
        return _failed_tax_collection_observation(
            f"DIAN tax collection fetch failed: {exc.__class__.__name__}: {exc}"
        )
    if observation is None:
        return _failed_tax_collection_observation(
            "DIAN tax collection XLSX returned no parseable latest monthly row.",
        )
    return observation


def _failed_tax_collection_observation(message: str) -> IndicatorObservation:
    observation = fiscal_tax_observation_from_components(
        [
            _failed_component(
                "fiscal_tax_pulse",
                component_id="tax_collection",
                headline=message,
            )
        ]
    )
    if observation is None:
        return _failed_observation(_definition_map()["fiscal_tax_pulse"], message)
    return observation


def fetch_structured_indicator_observations(
    now: datetime | None = None,
) -> list[IndicatorObservation]:
    run_date = (now or datetime.now(timezone.utc)).astimezone(ZoneInfo("America/Bogota")).date()
    with httpx.Client(timeout=STRUCTURED_INDICATOR_TIMEOUT) as client:
        observations = [_fetch_trm_observation(client, as_of=run_date)]
        # Limit the issuer-chain repair to the two policy/IBR series. Other
        # sources, including the experimental TES curve, keep their own path.
        with httpx.Client(
            timeout=STRUCTURED_INDICATOR_TIMEOUT, verify=banrep_ssl_context()
        ) as policy_client:
            observations.append(_fetch_policy_rate_ibr_observation(policy_client, as_of=now))
        observations.extend(
            _fetch_dane_html_observation(client, indicator_id, url, parser)
            for indicator_id, url, parser in _DANE_HTML_INDICATORS
        )
        construction_components = [
            _fetch_dane_component(client, component_id, url, parser)
            for component_id, url, parser in _DANE_CONSTRUCTION_COMPONENTS
        ]
        construction = construction_bundle_observation_from_components(
            construction_components
        )
        if construction:
            observations.append(construction)
        trade_components = [
            _fetch_dane_component(client, component_id, url, parser, "external_trade")
            for component_id, url, parser in _DANE_TRADE_COMPONENTS
        ]
        external_trade = external_trade_observation_from_components(trade_components)
        if external_trade:
            observations.append(external_trade)
        energy_components = [
            _fetch_xm_component(client, component_id, url, metric_id, parser, end_date=run_date)
            for component_id, url, metric_id, parser in _XM_ENERGY_COMPONENTS
        ]
        energy = energy_system_observation_from_components(energy_components)
        if energy:
            observations.append(energy)
        oil_gas_components = [
            _fetch_anh_component(
                client, component_id, resource_id, url, value_field, parser
            )
            for component_id, resource_id, url, value_field, parser in (
                _ANH_PRODUCTION_COMPONENTS
            )
        ]
        oil_gas = oil_gas_observation_from_components(oil_gas_components)
        if oil_gas:
            observations.append(oil_gas)
        observations.append(_fetch_dian_tax_observation(client))
        fiscal_tes = fiscal_tax_observation_from_components(
            [_fetch_banrep_tes_curve_component(client)]
        )
        if fiscal_tes:
            observations.append(fiscal_tes)
    return observations


def _icoced_observation(item: RawItem) -> IndicatorObservation | None:
    metadata = item.metadata or {}
    metrics = metadata.get("headline_metrics")
    if not isinstance(metrics, dict):
        return None
    total = metrics.get("total")
    if not isinstance(total, dict):
        return None
    definition = _definition_map()["construction_bundle"]
    values: dict[str, Any] = {
        "icoced_total_index": total.get("index"),
        "icoced_total_monthly_variation_pct": total.get("monthly_variation_pct"),
        "icoced_total_year_to_date_variation_pct": total.get(
            "year_to_date_variation_pct"
        ),
        "icoced_total_annual_variation_pct": total.get("annual_variation_pct"),
    }
    residential = metrics.get("residential")
    if isinstance(residential, dict):
        values["icoced_residential_monthly_variation_pct"] = residential.get(
            "monthly_variation_pct"
        )
    non_residential = metrics.get("non_residential")
    if isinstance(non_residential, dict):
        values["icoced_non_residential_monthly_variation_pct"] = non_residential.get(
            "monthly_variation_pct"
        )

    component = _component(
        component_id="icoced",
        name="ICOCED costs",
        status="observed",
        source_name=item.source_name,
        source_url=item.url,
        period=_format_period(metadata.get("period_year"), metadata.get("period_month")),
        release_date=item.published_at,
        headline=item.raw_text,
        values=values,
        next_step="Parsed from the latest XLSX annex.",
    )

    return IndicatorObservation(
        indicator_id=definition.indicator_id,
        name=definition.name,
        category=definition.category,
        status="observed",
        frequency=definition.frequency,
        source_name=item.source_name,
        source_url=item.url,
        period=_format_period(metadata.get("period_year"), metadata.get("period_month")),
        release_date=item.published_at,
        headline=item.raw_text,
        values={k: v for k, v in values.items() if v is not None},
        components=_complete_bundle_components("construction_bundle", [component]),
        why_it_matters=definition.why_it_matters,
        correlations=list(definition.correlations),
        next_step=definition.next_step,
    )


def _tes_auction_observation(
    item: RawItem, *, now: datetime
) -> IndicatorObservation | None:
    metadata = item.metadata or {}
    if metadata.get("content_extraction") != "minhacienda_tes_auction_pdf":
        return None
    # This component feeds the COP funding-cost screen. UVR and TCO auctions
    # remain available as raw items, but are not comparable replacements.
    if metadata.get("auction_type") != "COP":
        return None
    auction_date = metadata.get("auction_date") or item.published_at
    parsed_date = _parse_iso_date(auction_date)
    if parsed_date is None or parsed_date > now:
        return None
    rows = metadata.get("maturity_rows")
    if not isinstance(rows, list) or not rows:
        return None
    legacy_amounts = (
        metadata.get("amount_schema_version") is None
        and metadata.get("amount_unit") is None
    )
    current_amounts = (
        metadata.get("amount_schema_version") == 2
        and metadata.get("amount_unit") == "COP_trillions"
    )

    def amounts(record: dict[str, Any]) -> dict[str, Any]:
        # The unversioned MinHacienda parser divided COP by 10^12 and rounded
        # to three decimals despite naming its fields *_cop_billions. Use that
        # known parser contract, never an amount's magnitude, to read archives.
        suffix = "_cop_billions" if legacy_amounts else "_cop_trillions"
        return {
            key.removesuffix(suffix) + "_cop_trillions": value
            for key, value in record.items()
            if (legacy_amounts or current_amounts) and key.endswith(suffix)
        }

    amount_metadata = {
        "amount_schema_version": 2,
        "amount_unit": "COP_trillions",
        "amount_provenance": (
            "legacy_unversioned_parser; rounded to 0.001 COP trillion"
            if legacy_amounts
            else metadata.get("amount_provenance", "source_pdf")
        ),
    } if legacy_amounts or current_amounts else {
        "amount_provenance": "unsupported amount schema; amounts omitted",
    }
    source_url = metadata.get("source_pdf_url") or item.url
    values = {
        "auction_date": auction_date,
        "auction_type": metadata.get("auction_type"),
        "auction_number": metadata.get("auction_number"),
        "currency": metadata.get("currency"),
        "security_type": metadata.get("security_type"),
        **amount_metadata,
        **amounts(metadata),
        "bid_to_cover": metadata.get("bid_to_cover"),
        "bid_to_cover_basis": "published; denominator not inferred",
        "maturity_years": metadata.get("maturity_years"),
        "maturity_rows": [
            {
                **{
                    key: value for key, value in row.items()
                    if key in {
                        "tenor_years", "tenor_days", "maturity_date",
                        "maturity_year", "coupon_rate_pct", "cutoff_rate_pct",
                    }
                },
                **amounts(row),
            }
            for row in rows
        ],
        "max_cutoff_rate_pct": metadata.get("max_cutoff_rate_pct"),
        "long_cutoff_rate_pct": metadata.get("long_cutoff_rate_pct"),
        "long_maturity_year": metadata.get("long_maturity_year"),
        "source_pdf_url": source_url,
    }
    component = _component(
        component_id="tes_auction",
        name="MinHacienda TES auction",
        status="observed",
        source_name=item.source_name,
        source_url=source_url,
        period=auction_date[:10],
        release_date=auction_date,
        headline=item.raw_text,
        values=values,
        next_step="Parsed from official MinHacienda TES auction report PDFs.",
    )
    observation = fiscal_tax_observation_from_components([component])
    if observation is None:
        return None
    return replace(
        observation,
        source_name=item.source_name,
        source_url=source_url,
        headline=item.raw_text,
    )


_SECOP_PROCESS_TYPES = {
    "secop_ii_procesos": "secop_ii_processes",
    "secop_ii_contratos": "secop_ii_contracts",
    "secop_i_procesos": "secop_i_processes",
    "secop_ii_adiciones": "secop_ii_additions",
    "secop_multas_sanciones": "secop_sanctions",
}


def _top_counts(counts: dict[str, int], limit: int = 5) -> list[dict[str, int | str]]:
    return [
        {"name": key, "records": value}
        for key, value in sorted(counts.items(), key=lambda item: (-item[1], item[0]))[
            :limit
        ]
    ]


def _entity_from_item(item: CleanedItem, raw: RawItem | None) -> str:
    if raw and isinstance(raw.metadata.get("entity"), str):
        return raw.metadata["entity"]
    parts = item.clean_text.split("|")
    if len(parts) >= 2:
        return parts[-1].strip()
    parts = item.title.split(" — ")
    if len(parts) >= 3:
        return parts[-1].strip()
    return ""


def _secop_observation(
    raw_items: Iterable[RawItem],
    cleaned_items: Iterable[CleanedItem],
) -> IndicatorObservation | None:
    raw_by_id = {item.id: item for item in raw_items}
    secop_items = [
        item
        for item in cleaned_items
        if item.source_id
        in _SECOP_PROCESS_TYPES
        and not item.quality_notes
        and item.published_at
    ]
    if not secop_items:
        return None

    by_source: dict[str, int] = {}
    by_process_type: dict[str, int] = {}
    by_day: dict[str, int] = {}
    by_entity: dict[str, int] = {}
    latest: str | None = None
    for item in secop_items:
        raw = raw_by_id.get(item.id)
        by_source[item.source_id] = by_source.get(item.source_id, 0) + 1
        process_type = _SECOP_PROCESS_TYPES[item.source_id]
        by_process_type[process_type] = by_process_type.get(process_type, 0) + 1
        day = item.published_at[:10]
        by_day[day] = by_day.get(day, 0) + 1
        entity = _entity_from_item(item, raw)
        if entity:
            by_entity[entity] = by_entity.get(entity, 0) + 1
        if latest is None or item.published_at > latest:
            latest = item.published_at

    definition = _definition_map()["secop_procurement"]
    process_parts = [
        f"{count} {process_type}"
        for process_type, count in sorted(by_process_type.items())
    ]
    top_entity = _top_counts(by_entity, limit=1)
    entity_text = (
        f" Top entity: {top_entity[0]['name']} ({top_entity[0]['records']} records)."
        if top_entity
        else ""
    )
    headline = (
        f"SECOP pulse captured {len(secop_items)} rankable procurement records"
        f" in the freshness window ({', '.join(process_parts)})."
        + entity_text
    )
    return IndicatorObservation(
        indicator_id=definition.indicator_id,
        name=definition.name,
        category=definition.category,
        status="observed",
        frequency=definition.frequency,
        source_name=definition.source_name,
        source_url=definition.source_url,
        period="freshness_window",
        release_date=latest,
        headline=headline,
        values={
            "rankable_records": len(secop_items),
            "records_by_source": by_source,
            "records_by_process_type": by_process_type,
            "records_by_day": dict(sorted(by_day.items())),
            "top_entities": _top_counts(by_entity),
        },
        why_it_matters=definition.why_it_matters,
        correlations=list(definition.correlations),
        next_step=definition.next_step,
    )


def _pending_observation(definition: IndicatorDefinition) -> IndicatorObservation:
    return IndicatorObservation(
        indicator_id=definition.indicator_id,
        name=definition.name,
        category=definition.category,
        status="pending_source",
        frequency=definition.frequency,
        source_name=definition.source_name,
        source_url=definition.source_url,
        why_it_matters=definition.why_it_matters,
        correlations=list(definition.correlations),
        next_step=definition.next_step,
    )


def _latest_text(left: str | None, right: str | None) -> str | None:
    if not left:
        return right
    if not right:
        return left
    return max(left, right)


def _merge_observations(
    left: IndicatorObservation,
    right: IndicatorObservation,
) -> IndicatorObservation:
    if left.indicator_id != right.indicator_id:
        return right
    components_by_id: dict[str, IndicatorComponent] = {}
    for component in [*left.components, *right.components]:
        existing = components_by_id.get(component.component_id)
        if existing is None or (
            existing.status != "observed" and component.status == "observed"
        ) or (
            component.component_id == "tes_auction"
            and component.status == "observed"
            and (component.release_date or "") > (existing.release_date or "")
        ):
            components_by_id[component.component_id] = component
    components = _complete_bundle_components(
        left.indicator_id,
        list(components_by_id.values()),
    )
    latest_release = _latest_text(left.release_date, right.release_date)
    latest = right if right.release_date == latest_release else left
    if left.headline and right.headline and left.headline != right.headline:
        headline = f"{left.headline} {right.headline}"
    else:
        headline = latest.headline or left.headline or right.headline
    status = "observed" if "observed" in {left.status, right.status} else latest.status
    values = {**left.values, **right.values}
    if left.indicator_id in _BUNDLE_COMPONENTS:
        values.update(_bundle_values(left.indicator_id, components))
        observed_ids = [
            component.component_id
            for component in components
            if component.status == "observed"
        ]
        if observed_ids:
            indicator_name = _definition_map()[left.indicator_id].name
            headline = (
                f"{indicator_name} has observed components: "
                f"{', '.join(observed_ids)}."
            )
    return replace(
        latest,
        status=status,
        period=latest.period or left.period or right.period,
        release_date=latest_release,
        headline=headline,
        values=values,
        components=components,
    )


def _store_observation(
    observed: dict[str, IndicatorObservation],
    observation: IndicatorObservation,
) -> None:
    existing = observed.get(observation.indicator_id)
    observed[observation.indicator_id] = (
        _merge_observations(existing, observation) if existing else observation
    )


def build_indicator_watch(
    raw_items: list[RawItem],
    cleaned_items: list[CleanedItem],
    extra_observations: Iterable[IndicatorObservation] = (),
    now: datetime | None = None,
) -> list[IndicatorObservation]:
    current = now or datetime.now(timezone.utc)
    observed: dict[str, IndicatorObservation] = {}
    for observation in extra_observations:
        _store_observation(observed, observation)

    for item in raw_items:
        if item.source_id == "dane_icoced":
            observation = _icoced_observation(item)
            if observation:
                _store_observation(observed, observation)
        if item.source_id == "minhacienda_tes_reports":
            observation = _tes_auction_observation(item, now=current)
            if observation:
                _store_observation(observed, observation)

    secop = _secop_observation(raw_items, cleaned_items)
    if secop:
        _store_observation(observed, secop)

    watch: list[IndicatorObservation] = []
    for definition in INDICATOR_DEFINITIONS:
        observation = observed.get(definition.indicator_id) or _pending_observation(
            definition
        )
        if not observation.components:
            observation = replace(
                observation,
                components=_pending_components(observation.indicator_id),
            )
        elif observation.indicator_id in _BUNDLE_COMPONENTS:
            observation = replace(
                observation,
                components=_complete_bundle_components(
                    observation.indicator_id, observation.components
                ),
            )
        watch.append(_apply_freshness(observation, current))
    return watch
