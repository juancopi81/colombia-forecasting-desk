from datetime import datetime
from io import BytesIO
import json
from zipfile import ZipFile

import httpx
import pytest
from bs4 import BeautifulSoup

from colombia_forecasting_desk import family_evidence, institutional_evidence as evidence
from colombia_forecasting_desk.institutional_scorecard import (
    build_institutional_scorecard, render_institutional_scorecard,
)
from tests.test_forecast_families import load_cli


IPM = "https://repositorio.banrep.gov.co/server/api/core/bitstreams/850721b4-84ea-434d-b985-868788b8f511/content"
EME = evidence.source_urls("eme", "2025-10")[1]
CPI = evidence.source_urls("ipc", "2025-12")[0]
CPI_HEADER = "Thu, 08 Jan 2026 23:02:54 GMT"
BULLETIN = ("Boletín técnico Bogotá, 8 de enero de 2026. Total nacional. "
            "En diciembre de 2025, la variación anual del IPC fue 5,10 %.")


def workbook(sheet, values, modified):
    out = BytesIO()
    rows = []
    for n, row in enumerate(values, start=1):
        cells = "".join(f'<c r="{key}{n}" t="inlineStr"><is><t>{v}</t></is></c>' for key, v in row.items())
        rows.append(f"<row>{cells}</row>")
    ns = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    with ZipFile(out, "w") as z:
        z.writestr("docProps/core.xml", f"<core><modified>{modified}T12:00:00Z</modified></core>")
        z.writestr("xl/workbook.xml", f'<workbook xmlns="{ns}" xmlns:r="http://schemas.openxmlformats.org/'
                   f'officeDocument/2006/relationships"><sheets><sheet name="{sheet}" r:id="s"/></sheets></workbook>')
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships><Relationship Id="s" Target="sheet.xml"/></Relationships>')
        z.writestr("xl/sheet.xml", f'<worksheet xmlns="{ns}"><sheetData>{"".join(rows)}</sheetData></worksheet>')
    return out.getvalue()


def ipm(value=5.1, label="IPC total d/", modified="2025-11-04"):
    return workbook(evidence.ANNUAL, [{"V": 2025, "W": 2026},
                    {"B": label, "F": "Porcentaje, var. anual, fin del período", "V": value, "W": 3.6}], modified)


def survey(second="% anual en diciembre de 2026"):
    return workbook("RESUMEN", [
        {"A": "Fecha de realización: del 8 de octubre al 10 de octubre de 2025"},
        {"A": "Expectativas de Inflación"}, {"B": "Promedio"},
        {"A": "% anual en diciembre de 2025", "B": .05214},
        {"A": "% anual en octubre de 2026", "B": .99},
        {"A": second, "B": .04233},
        {"A": "Expectativas de Inflación sin alimentos"},
        {"A": "% anual en diciembre de 2025", "B": .98}], "2025-10-14")


def store(root, *rows):
    path = root / evidence.LEDGER
    path.parent.mkdir(exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))


def vintage():
    return evidence.extract("ipm", "2025-10", IPM, ipm(), published="2025-11-05", recorded_on="2025-11-05")


def analysts():
    return evidence.extract("eme", "2025-10", EME, survey(), recorded_on="2025-10-17",
                            last_modified="Thu, 16 Oct 2025 19:29:25 GMT")


def release():
    return {"kind": "ipc", "period": "2025-12", "url": CPI, "source_date": "2026-01-08",
            "recorded_on": "2026-01-09", "sha256": "1" * 64, "last_modified": CPI_HEADER,
            "values": {"2025-12": 5.10}}


def test_annual_cells_and_analyst_mean_are_horizon_specific():
    assert vintage()["values"] == {"2025": 5.1, "2026": 3.6}
    assert analysts()["values"] == {"2025": 5.21, "2026": 4.23}
    with pytest.raises(ValueError, match="exact targets"):
        evidence.extract("eme", "2025-10", EME, survey("annual average"), recorded_on="2025-10-17",
                         last_modified="Thu, 16 Oct 2025 19:29:25 GMT")


@pytest.mark.parametrize("bad", [ipm(label="IPC sin alimentos"), ipm(value="nan"),
                                 ipm(modified="2025-11-06"), b"<html>challenge</html>"])
def test_rejects_wrong_series_later_workbook_and_bad_values(bad):
    with pytest.raises(ValueError):
        evidence.extract("ipm", "2025-10", IPM, bad, published="2025-11-05", recorded_on="2026-01-01")


@pytest.mark.parametrize("change", [{"kind": "unknown"}, {"url": "https://example.org/"},
                                    {"recorded_on": "2025-11-04"}, {"period": "2025-08"},
                                    {"values": {"2025": True, "2026": 4.8}}])
def test_invalid_compact_records_fail_closed(tmp_path, change):
    store(tmp_path, vintage() | change)
    with pytest.raises(ValueError):
        evidence.records(tmp_path)


def test_append_rerun_conflict_and_source_audit(tmp_path):
    content = ipm()
    def add(data):
        return evidence.capture(tmp_path, "ipm", "2025-10", IPM, data, published="2025-11-05")
    row = add(content)
    assert add(content) == row
    assert evidence.verify_archive(tmp_path) == 1
    with pytest.raises(ValueError, match="Conflicting"):
        add(ipm(5.2))
    assert evidence.records(tmp_path)["ipm", "2025-10"] == row
    evidence.archive_file(tmp_path, row).write_bytes(ipm(5.2))
    with pytest.raises(ValueError, match="Archive mismatch"):
        evidence.verify_archive(tmp_path)
    store(tmp_path, row, row)
    with pytest.raises(ValueError, match="Duplicate"):
        evidence.records(tmp_path)


def test_cutoff_revisions_and_first_release(tmp_path):
    newer = vintage() | {"period": "2026-01", "source_date": "2026-02-03", "recorded_on": "2026-02-04",
                         "values": {"2026": 6.3, "2027": 3.7}, "sha256": "a" * 64}
    store(tmp_path, newer, release(), analysts(), vintage())
    before = build_institutional_scorecard(tmp_path, as_of="2025-11-04")
    assert not before["forecasts"] and "ipm:2025-10" not in before["sources"]
    waiting = build_institutional_scorecard(tmp_path, as_of="2026-01-08")
    assert waiting["forecasts"][0]["status"] == "awaiting_evidence"
    assert waiting["scored"] == 0 and "ipc:2025-12" not in waiting["sources"]
    current = build_institutional_scorecard(tmp_path, as_of="2026-02-04")
    old, first, next_edition, later = current["forecasts"]
    assert old["banrep"]["error_pp"] == 0
    assert old["analysts"]["error_pp"] == .11
    assert first["banrep"]["pct"] == 3.6 and first["revision_pp"] is None
    assert next_edition["revision_pp"] == 2.7 and next_edition["persistence"]["pct"] == 5.10
    assert later["actual_pct"] is None and later["revision_pp"] is None
    assert current["by_horizon"][0]["persistence"]["n"] == 0
    assert current["by_horizon"][0]["analysts"]["n"] == 1


def test_aggregate_matches_only_same_horizon_and_available_pairs(tmp_path):
    past = vintage() | {"period": "2024-10", "source_date": "2024-11-05", "recorded_on": "2024-11-06",
                        "values": {"2024": 4.0, "2025": 4.5}, "sha256": "a" * 64}
    actual = release() | {"period": "2024-12", "source_date": "2025-01-09", "recorded_on": "2025-01-10",
                          "last_modified": "Thu, 09 Jan 2025 23:04:07 GMT", "values": {"2024-12": 5.2},
                          "url": evidence.source_urls("ipc", "2024-12")[0]}
    store(tmp_path, actual, past, analysts(), vintage(), release())
    score = build_institutional_scorecard(tmp_path, as_of="2026-01-09")
    near, far = score["by_horizon"]
    assert (near["months_ahead"], near["mae_pp"], near["mean_error_pp"]) == (2, .6, -.6)
    assert near["analysts"] == {"n": 1, "banrep_mae_pp": 0, "benchmark_mae_pp": .11}
    assert (far["months_ahead"], far["n"]) == (14, 1)
    assert score["distinct_outcomes"] == 2 and score["scored"] == 3


def test_quarter_end_capture_rechecks_preserved_bytes_and_rejects_revisions(tmp_path, monkeypatch):
    for module in (evidence, family_evidence):
        monkeypatch.setattr(module, "pdf_text_and_metadata", lambda _: (BULLETIN, {}))
    with pytest.raises(ValueError, match="modified"):
        evidence.capture(tmp_path, "ipc", "2025-12", CPI, b"bad", last_modified="Mon, 12 Jan 2026 00:00:00 GMT")
    run = tmp_path / "runs/2026-01-09"
    run.mkdir(parents=True)
    event = {"family_id": "ipc_annual_up", "reference_period": "2025-12", "series_variant": "headline_annual",
             "event_date": "2026-01-08"}
    transport = httpx.MockTransport(lambda req: httpx.Response(200, content=b"%PDF-test",
                                                               headers={"last-modified": CPI_HEADER}))
    with httpx.Client(transport=transport) as client:
        obs = family_evidence.capture_first_release(run, event, client=client, source_url=CPI,
                                                   now=datetime.fromisoformat("2026-01-09T12:00:00-05:00"))
    assert evidence.capture_run_cpi(tmp_path, run.name) == ["2025-12"]
    assert evidence.records(tmp_path)["ipc", "2025-12"]["values"]["2025-12"] == 5.1
    (run / obs["source_artifact"]).write_bytes(b"changed")
    with pytest.raises(ValueError, match="Unverified"):
        evidence.capture_run_cpi(tmp_path, run.name)


def test_both_build_paths_are_offline_and_do_not_create_desk_calls(tmp_path):
    store(tmp_path, vintage(), analysts(), release())
    args = ["--repo-root", str(tmp_path)]
    assert load_cli("build_scoreboard").main([*args, "--date", "2026-01-10"]) == 0
    directory = tmp_path / "forecasts"
    path = directory / "institutional_scorecard.json"
    data = path.read_bytes()
    assert not json.loads((directory / "scoreboard.json").read_text())["internal"]["resolved"]
    assert load_cli("institutional_forecasts").main([*args, "build", "--date", "2026-01-10"]) == 0
    assert data == path.read_bytes()
    assert (directory / "institutional_scorecard.md").read_text() == render_institutional_scorecard(json.loads(data))
    page = BeautifulSoup((directory / "institutional_scorecard.html").read_text(), "html.parser")
    assert page.select_one("button[aria-pressed=true]")["aria-controls"] == "y2026"
    assert page.select_one("#y2025 strong a")["href"] == CPI
    assert "0.00 / 0.11 (1)" in page.details.get_text()
    assert page.select_one("#y2026 .metrics b").text == "3.60%"
    assert not (directory / "shadow_forecast_log.jsonl").exists()
    assert not (directory / "forecast_log.jsonl").exists()


def test_historical_backfill_does_not_create_a_live_result_or_leak_into_past(tmp_path):
    store(tmp_path, vintage() | {"recorded_on": "2026-02-10"}, release())
    earlier = build_institutional_scorecard(tmp_path, as_of="2026-02-09")
    assert earlier["forecasts"] == []
    now = build_institutional_scorecard(tmp_path, as_of="2026-02-10")
    assert now["by_horizon"][0]["historical"] is True
    assert now["by_horizon"][0]["analysts"]["n"] == 0
    assert any("2026-01 IPM" in msg for msg in now["notices"])
