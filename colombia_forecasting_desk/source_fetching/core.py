from __future__ import annotations

from contextlib import nullcontext

from ..acceptance import is_high_impact_failure
from ..observability import RunTrace
from ..source_quality import raw_item_content_kind
from ..banrep_tls import banrep_ssl_context
from .common import *
from .camara import *
from .congress import fetch_congress_news
from .corte import *
from .dane import *
from .html import *
from .imprenta import *
from .mincit import *
from .minhacienda import *
from .pdf import *
from .presidencia import fetch_presidencia_news
from .registraduria import *
from .registries import *
from .rss import *
from .senado import *
from .socrata import *

RECOVERY_DELAY_SECONDS = 15


def fetch_html(
    source: Metasource, client: httpx.Client, *, run_dir: Path | None = None,
) -> list[RawItem]:
    if source.id == "banrep_junta_calendar":
        try:
            items = _fetch_html_once(source, client)
        except DynamicShellError:
            items = []
        if items:
            return items
        logger.warning("No rate decisions parsed from %s, retrying once", source.id)
    return _fetch_html_once(source, client, run_dir=run_dir)


def _fetch_html_once(
    source: Metasource, client: httpx.Client, *, run_dir: Path | None = None,
) -> list[RawItem]:
    fetched_at = _now_iso()
    if source.id == "banrep_eme_expectations" and urlsplit(source.url).hostname == "suameca.banrep.gov.co":
        with httpx.Client(timeout=30, follow_redirects=True, verify=banrep_ssl_context()) as eme_client:
            return _fetch_banrep_eme_portal(source, eme_client, fetched_at)
    if source.id == "corte_constitucional_comunicados":
        return _fetch_corte_comunicados_api(source, client, fetched_at)
    if source.id == "dian_proyectos_normas":
        return _fetch_dian_regulatory_projects_api(source, client, fetched_at)
    if source.id == "presidencia_noticias":
        return fetch_presidencia_news(source, client, fetched_at)
    if source.id in {"camara_noticias", "senado_noticias"}:
        return fetch_congress_news(source, client, fetched_at)
    if source.id == "registraduria_noticias":
        return _fetch_registraduria_noticias(
            source,
            client,
            fetched_at,
            max_items=source.max_items
            if source.max_items is not None
            else REGISTRADURIA_NEWS_PARSE_LIMIT,
        )
    if source.id == "minhacienda_tes_reports" and "irc.gov.co" in source.url:
        return _fetch_minhacienda_tes_reports_with_browser(
            source,
            fetched_at,
            max_items=source.max_items
            if source.max_items is not None
            else MINHACIENDA_TES_PARSE_LIMIT,
        )
    response = _http_get(client, source.url)
    marker = _detect_bot_block(response.text)
    if marker:
        if source.id == "minhacienda_tes_reports":
            browser_items = _fetch_minhacienda_tes_reports_with_browser(
                source,
                fetched_at,
                max_items=source.max_items
                if source.max_items is not None
                else MINHACIENDA_TES_PARSE_LIMIT,
            )
            if browser_items:
                return browser_items
        if source.id == "banrep_junta_comunicados":
            browser_items = _fetch_banrep_junta_with_browser(source, fetched_at)
            if browser_items:
                return browser_items
        if source.id == "banrep_junta_calendar":
            browser_items = _fetch_banrep_calendar_with_browser(source, fetched_at)
            if browser_items:
                return browser_items
        if source.id == "minhacienda_proyectos_decreto":
            browser_items = _fetch_minhacienda_decree_projects_with_fallbacks(
                source,
                client,
                fetched_at,
                max_items=source.max_items
                if source.max_items is not None
                else MINHACIENDA_DECREE_PARSE_LIMIT,
            )
            if browser_items:
                return browser_items
        raise BotBlockError(f"bot block detected: {marker}")
    if _detect_spa_shell(response.text):
        raise DynamicShellError(
            "page is a JS app shell with no static content; "
            "needs a headless renderer or a different URL"
        )
    if source.id == "senado_leyes_registry":
        return _fetch_senado_leyes_registry(source, client, fetched_at)
    if source.id == "camara_proyectos_ley_registry":
        return _fetch_camara_proyectos_ley_registry(
            source,
            client,
            response.text,
            fetched_at,
        )
    if source.id == "camara_agenda_consolidada":
        items = _extract_camara_agenda_pdf_links(
            response.text,
            str(response.url),
            source,
            fetched_at,
        )
        if items:
            return _enrich_camara_agenda_pdfs(items, client)
        return items
    if source.id == "dane_comunicados_prensa":
        items = _extract_dane_comunicados(
            response.text, str(response.url), source, fetched_at
        )
        if items:
            return _enrich_pdf_text(items, client)
    if source.id == "mincit_zonas_francas":
        items = _extract_dated_anchors(
            response.text,
            str(response.url),
            source,
            fetched_at,
            "anchor",
            require_date=False,
        )
        if items:
            return _enrich_mincit_zonas_francas(items, client)
    if source.id == "senado_agenda_legislativa":
        items = _extract_dated_anchors(
            response.text,
            str(response.url),
            source,
            fetched_at,
            "anchor",
            require_date=False,
        )
        if items:
            return _enrich_senado_agenda_pdfs(items, client)
    if source.id == "dane_icoced":
        items = _extract_dane_icoced(
            response.text, str(response.url), source, fetched_at
        )
        if items:
            return _enrich_dane_icoced_xlsx(
                items,
                client,
                max_items=source.max_items,
            )
    if source.id == "minhacienda_tes_reports":
        items = _extract_minhacienda_tes_reports(
            response.text, str(response.url), source, fetched_at
        )
        if items:
            return _enrich_minhacienda_tes_reports(
                items,
                client,
                max_items=source.max_items
                if source.max_items is not None
                else MINHACIENDA_TES_PARSE_LIMIT,
            )
    if source.id == "minhacienda_proyectos_decreto":
        return _extract_minhacienda_decree_projects(
            response.text,
            str(response.url),
            source,
            fetched_at,
            max_items=source.max_items
            if source.max_items is not None
            else MINHACIENDA_DECREE_PARSE_LIMIT,
        )
    if source.id == "banrep_junta_comunicados":
        items = _extract_dated_anchors(
            response.text,
            str(response.url),
            source,
            fetched_at,
            "anchor",
            require_date=False,
        )
        if items:
            return _enrich_banrep_minutas_html(items, client)
    if source.id == "banrep_junta_calendar":
        return _extract_banrep_junta_calendar(
            response.text,
            str(response.url),
            source,
            fetched_at,
        )
    if source.id == "banrep_eme_expectations":
        return _fetch_banrep_eme_expectations(
            source,
            client,
            response.text,
            fetched_at,
        )
    if source.id == "diario_oficial":
        items = _extract_imprenta_jsf_table(
            response.text,
            str(response.url),
            source,
            fetched_at,
            edition_label="Diario Oficial",
            query_param="edicion",
        )
        if items:
            return _enrich_diario_oficial_pdfs(
                items,
                client,
                response.text,
                str(response.url),
                max_items=source.max_items
                if source.max_items is not None
                else PDF_TEXT_PARSE_LIMIT,
            )
    if source.id == "gacetas_congreso":
        items = _extract_imprenta_jsf_table(
            response.text,
            str(response.url),
            source,
            fetched_at,
            edition_label="Gaceta del Congreso",
            query_param="gaceta",
        )
        if items:
            return _enrich_gaceta_pdfs(
                items, client, response.text, str(response.url), run_dir=run_dir,
            )
    items = _extract_dated_anchors(
        response.text,
        str(response.url),
        source,
        fetched_at,
        "anchor",
        require_date=False,
    )
    if source.id in {"gestor_normativo_fp", "suin_juriscol", "suin_juriscol_normas"}:
        return _annotate_legal_identity_items(items)
    return items



def _cap_items(source: Metasource, items: list[RawItem]) -> list[RawItem]:
    if source.max_items is None or source.max_items < 0:
        return items
    if len(items) <= source.max_items:
        return items
    logger.info("Capping %s items: %d -> %d", source.id, len(items), source.max_items)
    return items[: source.max_items]


def _fetch_one(
    source: Metasource, client: httpx.Client, *, run_dir: Path | None = None,
) -> list[RawItem]:
    if source.fetch_method == "rss":
        return fetch_rss(source, client)
    if source.fetch_method == "html":
        return fetch_html(source, client, run_dir=run_dir)
    if source.fetch_method == "api":
        return fetch_api(source, client)
    raise ValueError(f"unsupported fetch_method: {source.fetch_method}")


def _transient_failure(exc: Exception) -> bool:
    if isinstance(exc, httpx.HTTPStatusError):
        return exc.response.status_code in {500, 502, 503, 504}
    return isinstance(exc, (
        httpx.TimeoutException, httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError,
    ))


def _usable_recovery(source: Metasource, items: list[RawItem]) -> bool:
    # A listing or fallback navigation page cannot restore a missing gazette.
    for item in items:
        if not item.raw_text.strip() or item.metadata.get("content_extraction_error"):
            continue
        kind = raw_item_content_kind(item)
        if kind == "parsed_content":
            return True
        if kind == "html_or_api" and source.id not in {"diario_oficial", "gacetas_congreso"}:
            return True
    return False


def fetch_all(
    sources: list[Metasource],
    client: httpx.Client | None = None,
    trace: RunTrace | None = None,
    *, run_dir: Path | None = None, recover_transient: bool = False,
) -> tuple[list[RawItem], list[SourceFailure]]:
    """Optionally give transient high-impact failures one late pass in this scan."""
    items, failures, candidates = _fetch_batch(sources, client, trace, run_dir)
    if not recover_transient or not candidates:
        return items, failures

    time.sleep(RECOVERY_DELAY_SECONDS)
    recovered, errors, _ = _fetch_batch(candidates, client, trace, run_dir, recovery=True)
    restored = {item.source_id for item in recovered}
    latest = {failure.source_id: failure for failure in errors}
    failures = [latest.get(f.source_id, f) for f in failures if f.source_id not in restored]
    # Restore configuration order before deduplication and ranking.
    order = {source.id: index for index, source in enumerate(sources)}
    items.extend(recovered)
    items.sort(key=lambda item: order[item.source_id])
    return items, failures


def _fetch_batch(
    sources: list[Metasource], client: httpx.Client | None, trace: RunTrace | None,
    run_dir: Path | None, *, recovery: bool = False,
) -> tuple[list[RawItem], list[SourceFailure], list[Metasource]]:
    items: list[RawItem] = []
    failures: list[SourceFailure] = []
    candidates: list[Metasource] = []

    owns_client = client is None
    if client is None:
        client = httpx.Client(
            timeout=HTTP_TIMEOUT,
            follow_redirects=True,
            headers=DEFAULT_HEADERS,
        )

    try:
        for source in sources:
            source_client = client
            source_owns_client = False
            if source.verify_ssl is False:
                source_client = httpx.Client(
                    timeout=HTTP_TIMEOUT,
                    follow_redirects=True,
                    verify=False,
                    headers=DEFAULT_HEADERS,
                )
                source_owns_client = True
            try:
                attempt = trace.span(
                    "recover_source" if recovery else "fetch_source",
                    category="source_fetch",
                    metadata={
                        "source_id": source.id,
                        "source_name": source.name,
                        "fetch_method": source.fetch_method,
                        "trust_role": source.trust_role,
                        "priority": source.priority,
                        "verify_ssl": source.verify_ssl,
                    },
                ) if trace else nullcontext()
                with attempt as span:
                    fetched = _cap_items(source, _fetch_one(source, source_client, run_dir=run_dir))
                    usable = not recovery or _usable_recovery(source, fetched)
                    if span:
                        span.set_counts(raw_items=len(fetched))
                        if recovery:
                            span.set_metadata(usable=usable)
                if not usable:
                    logger.warning("No usable content on recovery of %s", source.id)
                    continue
                items.extend(fetched)
                logger.info("Fetched %d items from %s", len(fetched), source.id)
            except Exception as exc:  # noqa: BLE001 — boundary catch by design
                failures.append(
                    SourceFailure(
                        source_id=source.id,
                        source_name=source.name,
                        url=source.url,
                        error_class=exc.__class__.__name__,
                        error_message=str(exc),
                        occurred_at=_now_iso(),
                    )
                )
                if not recovery and _transient_failure(exc) and is_high_impact_failure(failures[-1]):
                    candidates.append(source)
                logger.warning(
                    "FAILED %s: %s: %s",
                    source.id,
                    exc.__class__.__name__,
                    exc,
                )
            finally:
                if source_owns_client:
                    source_client.close()
    finally:
        if owns_client:
            client.close()

    return items, failures, candidates


__all__ = [name for name in globals() if not name.startswith("__")]
