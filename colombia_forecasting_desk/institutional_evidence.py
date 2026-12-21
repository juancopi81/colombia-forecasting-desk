"""Immutable, source-dated point forecasts and comparators. No Desk calls here."""
from __future__ import annotations

from datetime import date, datetime, timedelta
from email.utils import parsedate_to_datetime
import fcntl
import hashlib
import io
import json
from pathlib import Path
import re
import xml.etree.ElementTree as ET
from zipfile import BadZipFile, ZipFile

from .family_evidence import (
    FULL_MONTHS, MONTHS, _date_in_text, parse_first_release, pdf_text_and_metadata,
    verified_release_for_row,
)
from .forecast_families import BOGOTA, _number, _read, _rows
from .source_fetching.dane import (
    _parse_banrep_eme_fieldwork, _xlsx_rows, _xlsx_shared_strings, _xlsx_sheet_paths,
)

LEDGER = "forecasts/institutional_forecasts.jsonl"
ARCHIVE = "data/institutional_evidence"
ANNUAL = "Anexo estadístico (anual)"
IPM_BASE = "https://www.banrep.gov.co/es/publicaciones-investigaciones/informe-politica-monetaria/"
EME_BASES = (
    "https://suameca.banrep.gov.co/archivos/encuestas/encuesta_mensual_analistas_economicos/",
    "https://www.banrep.gov.co/sites/default/files/",
)


def period_start(period: str) -> date:
    if not isinstance(period, str) or not re.fullmatch(r"20\d\d-\d\d", period):
        raise ValueError("Use a YYYY-MM period")
    return date.fromisoformat(period + "-01")


def report_page(period: str) -> str:
    start = period_start(period)
    month = next(name for name, number in FULL_MONTHS.items() if number == start.month)
    return f"{IPM_BASE}{month}-{start.year}"


def source_urls(kind: str, period: str) -> list[str]:
    start = period_start(period)
    month = next(name for name, number in MONTHS.items() if number == start.month)
    tag = f"{month}{start.year}"
    if kind == "ipc":
        return [f"https://www.dane.gov.co/files/operaciones/IPC/{tag}/bol-IPC-{tag}.pdf"]
    if kind == "eme":
        return [base + f"res_inf_{tag}.xlsx" for base in EME_BASES]
    raise ValueError("Supply the IPM annual workbook URL linked by the official report")


def check_source(kind: str, period: str, url: str) -> None:
    month = period_start(period).month
    if kind == "ipc":
        if month not in (3, 6, 9, 12):
            raise ValueError("Only quarter-end CPI evidence is needed")
    elif month not in (1, 4, 7, 10):
        raise ValueError("Expected a January, April, July or October edition")
    if kind == "ipm":
        if not re.fullmatch(r"https://repositorio\.banrep\.gov\.co/server/api/core/bitstreams/"
                            r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/content", str(url)):
            raise ValueError("Expected an official BanRep repository workbook")
    elif url not in source_urls(kind, period):
        raise ValueError(f"Wrong source or period for {kind} {period}")


def _day(value: str) -> date:
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("Expected an ISO date")
    return date.fromisoformat(value)


def _version_day(header: str) -> date:
    try:
        stamp = parsedate_to_datetime(header)
        if stamp.tzinfo:
            return stamp.astimezone(BOGOTA).date()
    except (ValueError, TypeError, AttributeError):
        pass
    raise ValueError("Missing or invalid Last-Modified evidence")


def _sheet(content: bytes, name: str, start: date, through: date) -> list[dict]:
    try:
        with ZipFile(io.BytesIO(content)) as book:
            if sum(item.file_size for item in book.infolist()) > 35_000_000:
                raise ValueError("Workbook exceeds size limit")
            stamp = ET.fromstring(book.read("docProps/core.xml")).findtext("{*}modified")
            if not stamp or not start <= _day(stamp[:10]) <= through:
                raise ValueError("Workbook version outside the edition's time window")
            return _xlsx_rows(book, _xlsx_sheet_paths(book)[name], _xlsx_shared_strings(book))
    except (BadZipFile, KeyError, ET.ParseError) as exc:
        raise ValueError(f"Expected a dated workbook with sheet {name}") from exc


def _one(items: list, label: str):
    if len(items) != 1:
        raise ValueError(f"Missing or ambiguous {label}")
    return items[0]


def _ipm(content: bytes, start: date, issued: date) -> dict:
    rows = _sheet(content, ANNUAL, start, issued)
    years = [str(start.year), str(start.year + 1)]
    header = _one([r for r in rows[:5] if list(r.values())[-2:] == years], "forecast years")
    total = _one([r for r in rows if re.fullmatch(r"IPC total(?: [a-z]/)?", r.get("B", "").strip())],
                 "headline IPC row")
    if total.get("F") != "Porcentaje, var. anual, fin del período":
        raise ValueError("Expected end-of-period annual inflation")
    return {year: round(float(total.get(col, "")), 2) for col, year in list(header.items())[-2:]}


def _eme(content: bytes, start: date, version: date) -> dict:
    rows = _sheet(content, "RESUMEN", start, version)
    begin, end = _parse_banrep_eme_fieldwork(rows)
    if not begin or not end or not start <= _day(begin) <= _day(end) <= version:
        raise ValueError("Survey fieldwork outside the edition's time window")
    section = _one([i for i, r in enumerate(rows) if r.get("A", "").strip().lower() in
                    ("expectativas de inflación", "expectativas de inflación total")], "headline section")
    if section + 1 >= len(rows) or rows[section + 1].get("B") != "Promedio":
        raise ValueError("Expected the analyst mean")
    values = {}
    for r in rows[section + 2:]:
        label = r.get("A", "").strip().lower()
        if label.startswith("expectativas"):
            break
        match = re.fullmatch(r"% anual en diciembre de (20\d\d)", label)
        if match:
            if match[1] in values:
                raise ValueError("Ambiguous December analyst estimate")
            values[match[1]] = round(100 * float(r.get("B", "")), 2)
    return {"fieldwork_end": end, "values": values}


def validate(record: dict) -> None:
    """Validate compact extracts even on a checkout without the binary archive."""
    required = {"kind", "period", "url", "sha256", "recorded_on", "source_date", "values"}
    kind = record.get("kind")
    extra = {"ipm": set(), "eme": {"last_modified", "fieldwork_end"}, "ipc": {"last_modified"}}
    if not isinstance(kind, str) or kind not in extra or set(record) != required | extra[kind]:
        raise ValueError("Invalid institutional evidence fields")
    period = record["period"]
    check_source(kind, period, record["url"])
    start, issued = period_start(period), _day(record["source_date"])
    if not start <= issued <= _day(record["recorded_on"]):
        raise ValueError("Source date outside the recording window")
    if not re.fullmatch("[0-9a-f]{64}", str(record["sha256"])):
        raise ValueError("Invalid source digest")
    if kind == "eme":
        if (
            not start <= _day(record["fieldwork_end"]) <= issued
            or issued.isoformat()[:7] != period
            or issued != _version_day(record["last_modified"])
        ):
            raise ValueError("Wrong survey workbook date")
    else:
        following = (start + timedelta(days=32)).replace(day=1)
        if issued.replace(day=1) != following:
            raise ValueError("Source date does not match the edition or CPI reference period")
        if kind == "ipc" and _version_day(record["last_modified"]) != issued:
            raise ValueError("Expected original CPI release evidence")
    expected = {period} if kind == "ipc" else {str(start.year), str(start.year + 1)}
    values = record["values"]
    if not isinstance(values, dict) or set(values) != expected or not all(
        _number(v) and -100 < v < 100 and v == round(v, 2) for v in values.values()
    ):
        raise ValueError("Expected finite annual headline percentages for the exact targets")


def extract(kind: str, period: str, url: str, content: bytes, *, recorded_on: str,
            published: str | None = None, last_modified: str | None = None) -> dict:
    check_source(kind, period, url)
    start = period_start(period)
    record = {"kind": kind, "period": period, "url": url, "recorded_on": recorded_on,
              "sha256": hashlib.sha256(content).hexdigest()}
    if kind == "ipm":
        record.update(source_date=published, values=_ipm(content, start, _day(published)))
    elif kind == "eme":
        version = _version_day(last_modified)
        record.update(last_modified=last_modified, source_date=version.isoformat(),
                      **_eme(content, start, version))
    else:
        publication = _date_in_text(pdf_text_and_metadata(content)[0][:500])
        if not publication:
            raise ValueError("Missing DANE publication date")
        event = {"reference_period": period, "series_variant": "headline_annual", "event_date": publication}
        release = parse_first_release(content, source_url=url, family="ipc_annual_up",
                                      event=event, last_modified=last_modified)
        record.update(source_date=publication, last_modified=last_modified, values={period: release["value"]})
    validate(record)
    return record


def records(root: Path) -> dict[tuple[str, str], dict]:
    result = {}
    for row in _rows(root / LEDGER):
        validate(row)
        key = row["kind"], row["period"]
        if key in result:
            raise ValueError(f"Duplicate institutional evidence for {key}")
        result[key] = row
    return result


def archive_file(root: Path, row: dict) -> Path:
    return root / ARCHIVE / (row["sha256"] + (".pdf" if row["kind"] == "ipc" else ".xlsx"))


def verify_archive(root: Path) -> int:
    ledger = records(root)
    for row in ledger.values():
        content = archive_file(root, row).read_bytes()
        if extract(row["kind"], row["period"], row["url"], content, recorded_on=row["recorded_on"],
                   published=row["source_date"], last_modified=row.get("last_modified")) != row:
            raise ValueError(f"Archive mismatch for {row['kind']} {row['period']}")
    return len(ledger)


def capture(root: Path, kind: str, period: str, url: str, content: bytes, *,
            published: str | None = None, last_modified: str | None = None) -> dict:
    """Append once, with the real capture date. Never backdate a historical estimate."""
    entry = extract(kind, period, url, content, recorded_on=datetime.now(BOGOTA).date().isoformat(),
                    published=published, last_modified=last_modified)
    ledger = root / LEDGER
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("a+", encoding="utf-8") as stream:
        fcntl.flock(stream, fcntl.LOCK_EX)
        prior = records(root).get((kind, period))
        if prior and prior != {**entry, "recorded_on": prior["recorded_on"]}:
            raise ValueError(f"Conflicting {kind} {period} evidence needs review")
        path = archive_file(root, entry)
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(content)
        elif path.read_bytes() != content:
            raise ValueError("Archive digest mismatch")
        if not prior:
            stream.write(json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n")
            stream.flush()
    return prior or entry


def capture_run_cpi(root: Path, run_date: str) -> list[str]:
    """Reuse verified quarter-end bulletins without touching family evidence or calls."""
    run = root / "runs" / run_date
    if _day(run_date) > datetime.now(BOGOTA).date():
        raise ValueError("Run date is in the future")
    evidence = _read(run / "family_release_evidence.json", {})
    captured = []
    for obs in evidence.get("observations", []):
        if obs.get("family_id") != "ipc_annual_up":
            continue
        period = obs.get("period")
        if period_start(period).month not in (3, 6, 9, 12):
            continue
        event = {"event_date": obs.get("event_date"), "reference_period": period,
                 "series_variant": "headline_annual"}
        row = {"forecast_family": "ipc_annual_up", "family_event": event,
               "slot_id": f"ipc_annual_up:{event['event_date']}"}
        verified = verified_release_for_row(row, run)
        if not verified or verified["sha256"] != obs.get("source_sha256"):
            raise ValueError(f"Unverified CPI evidence for {period}")
        capture(root, "ipc", period, verified["source_url"], (root / verified["artifact"]).read_bytes(),
                last_modified=verified["last_modified"])
        captured.append(period)
    return captured
