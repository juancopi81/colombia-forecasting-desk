from copy import deepcopy
import importlib.util
import json
from pathlib import Path

from bs4 import BeautifulSoup
import pytest

from colombia_forecasting_desk.plain_language import word_count
from colombia_forecasting_desk.reader_brief import (
    coverage_note_for_run, render_reader_brief, render_reader_brief_html, validate_reader_brief,
)

FIXTURES = Path(__file__).parent / "fixtures" / "reader_brief"


@pytest.fixture
def brief():
    return json.loads((FIXTURES / "oct27.json").read_text())


def test_october_27_golden_example(brief):
    rendered = render_reader_brief(brief)
    assert rendered == (FIXTURES / "oct27.md").read_text()
    assert word_count(rendered) <= 250
    html = render_reader_brief_html(brief)
    assert 'aria-label="Daily brief"' in html
    assert "55%" in html and "2026-10-30" in html


@pytest.mark.parametrize("render", [render_reader_brief, render_reader_brief_html])
@pytest.mark.parametrize("run_date, label", [
    ("2026-10-29", "record check scheduled for 2026-10-30"),
    ("2026-10-30", "record check scheduled for today (2026-10-30)"),
    ("2026-10-31", "record-check date passed (2026-10-30); outcome unverified"),
])
@pytest.mark.parametrize("date_field", ["resolution_check_window_end", "resolution_deadline"])
def test_record_check_labels_use_brief_date_without_changing_forecasts(brief, render, run_date, label, date_field):
    brief["run_date"] = run_date
    call = brief["open_forecasts"][0]
    row = {"forecast_id": call["forecast_id"], "run_date": "2026-10-26", "status": "open",
           "probability": call["probability"], date_field: call["resolves_by"]}
    original_brief, original_row = deepcopy(brief), deepcopy(row)
    assert not validate_reader_brief(brief, forecast_rows=[row])
    rendered = render(brief)
    assert f"55%; {label}." in rendered
    assert "official record due" not in rendered
    assert brief == original_brief and row == original_row


def test_truly_quiet_day_is_one_line(brief):
    for key in ("changes", "coming_up", "open_forecasts", "data_problems"):
        brief[key] = []
    assert render_reader_brief(brief) == "Nothing needs you today.\n"
    brief["data_problems"] = ["The official rate is unavailable."]
    assert "Data problems" in render_reader_brief(brief)


def test_upcoming_call_is_shown_once_in_markdown_and_html(brief):
    call = brief["open_forecasts"][0]
    brief["coming_up"][0].update(our_call={"forecast_id": call["forecast_id"], "probability": call["probability"], "outcome": "The committee approves the food-tax repeal."}, no_call_reason=None)
    for rendered in (render_reader_brief(brief), render_reader_brief_html(brief)):
        assert rendered.count("55%") == 1
        assert "Open forecasts" not in rendered
    brief["coming_up"][0].update(our_call=None, no_call_reason="This is a different upcoming event.")
    assert "Open forecasts" in render_reader_brief(brief)


def test_duplicate_hidden_call_still_has_to_match_the_ledger(brief):
    call = brief["open_forecasts"][0]
    brief["coming_up"][0].update(our_call={"forecast_id": call["forecast_id"], "probability": .8, "outcome": "The committee approves the food-tax repeal."}, no_call_reason=None)
    row = {**call, "status": "open", "run_date": "2026-10-26", "resolution_check_window_end": call["resolves_by"]}
    assert any("probability differs" in issue for issue in validate_reader_brief(brief, forecast_rows=[row]))


def test_total_visible_words_include_headings_and_labels(brief):
    brief["changes"][0]["why_it_matters"] = " ".join(["costs"] * 250)
    issues = validate_reader_brief(brief)
    assert any("maximum is 250" in issue for issue in issues)
    with pytest.raises(ValueError):
        render_reader_brief(brief)


@pytest.mark.parametrize("change", [
    lambda b: b["changes"][0].update(title="M3 decision"),
    lambda b: b["changes"][0].update(source_url="http://example.gov.co"),
    lambda b: b["coming_up"][0].update(no_call_reason="No source. Need more evidence."),
    lambda b: b["coming_up"][0].update(no_call_reason=None),
    lambda b: b["changes"].extend([deepcopy(b["changes"][0])] * 3),
    lambda b: b["open_forecasts"][0].update(plain_question="PL 012"),
    lambda b: b.update(headline="x" * 30),
])
def test_invalid_reader_fields(brief, change):
    change(brief)
    assert validate_reader_brief(brief)


def test_html_is_escaped_and_authored_html_is_rejected(brief):
    brief["headline"] = "Growth & rates < 3 percent"
    rendered = render_reader_brief_html(brief)
    assert "Growth &amp; rates &lt; 3 percent" in rendered
    brief["headline"] = '<script>alert("bad")</script>'
    assert validate_reader_brief(brief)


@pytest.mark.parametrize("headline, expected", [
    (
        "Dollar costs (+1.37%); [details](https://example.gov.co), *unverified*.",
        r"Dollar costs (+1.37%); \[details\](https://example.gov.co), \*unverified\*.",
    ),
    ("+ Dollar costs (+1.37%).", r"\+ Dollar costs (+1.37%)."),
    ("1) Dollar costs (+1.37%).", r"1\) Dollar costs (+1.37%)."),
    ("+", r"\+"),
    ("1)", r"1\)"),
])
def test_markdown_keeps_numeric_prose_without_allowing_authored_markup(
    brief, headline, expected
):
    brief["headline"] = headline

    assert f"\n\n{expected}\n" in render_reader_brief(brief)


@pytest.mark.parametrize("address", [
    "subdir_recaudo@dian.gov.co",
    "Subdir_Cobranzas_Controlextensivo@dian.gov.co",
])
def test_markdown_links_the_complete_dian_address(brief, address):
    brief["changes"][0]["why_it_matters"] = f"Anyone can comment by emailing {address}."
    rendered = render_reader_brief(brief)
    assert f"emailing [{address}](mailto:{address}). Affected:" in rendered
    assert r"subdir\_" not in rendered


def test_unsafe_url_cannot_be_interpreted_as_markup(brief):
    brief["changes"][0]["source_url"] = 'https://example.gov.co/" onmouseover="alert(1)'
    assert validate_reader_brief(brief)


def test_provenance_checks_recorded_probabilities_and_sources(brief):
    call = brief["open_forecasts"][0]
    row = {"forecast_id": call["forecast_id"], "run_date": "2026-10-26", "status": "open",
           "probability": 0.55, "resolution_check_window_end": "2026-10-30"}
    sources = {brief["changes"][0]["source_url"]}
    assert not validate_reader_brief(brief, run_date="2026-10-27", forecast_rows=[row], source_urls=sources)
    assert validate_reader_brief(brief, forecast_rows=[], source_urls=set())
    row["probability"] = 0.65
    assert any("probability differs" in issue for issue in validate_reader_brief(brief, forecast_rows=[row]))
    row["probability"] = 0.55
    row["status"] = "resolved"
    assert any("closed forecast" in issue for issue in validate_reader_brief(brief, forecast_rows=[row]))


def _finalizer():
    path = Path(__file__).parent.parent / "scripts" / "finalize_reader_brief.py"
    spec = importlib.util.spec_from_file_location("finalize_reader_brief", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_finalizer_validates_before_writing_and_never_mutates_ledgers(tmp_path, brief):
    run = tmp_path / "runs" / "2026-10-27"
    run.mkdir(parents=True)
    forecasts = tmp_path / "forecasts"
    forecasts.mkdir()
    call = brief["open_forecasts"][0]
    row = {"forecast_id": call["forecast_id"], "run_date": "2026-10-26", "status": "open",
           "probability": 0.55, "resolution_check_window_end": "2026-10-30"}
    ledger = forecasts / "shadow_forecast_log.jsonl"
    ledger.write_text(json.dumps(row) + "\n")
    original = ledger.read_bytes()
    (run / "reader_brief.json").write_text(json.dumps(brief))
    authored = (run / "reader_brief.json").read_bytes()
    with pytest.raises(ValueError, match="not captured"):
        _finalizer().finalize(run_date="2026-10-27", runs_dir=run.parent)
    assert not (run / "reader_brief.md").exists()
    (run / "raw_items.json").write_text(json.dumps([{"url": brief["changes"][0]["source_url"]}]))
    _finalizer().finalize(run_date="2026-10-27", runs_dir=run.parent)
    assert ledger.read_bytes() == original
    assert (run / "reader_brief.json").read_bytes() == authored
    assert (run / "reader_brief.md").read_text() == render_reader_brief(brief)
    page = BeautifulSoup((run / "review.html").read_text(), "html.parser")
    assert page.select_one(".wrap").find().get("class") == ["reader-brief"]


def test_non_object_brief_is_rejected_without_writing(tmp_path):
    run = tmp_path / "2026-10-27"
    run.mkdir()
    (run / "reader_brief.json").write_text("[]")
    with pytest.raises(ValueError):
        _finalizer().finalize(run_date="2026-10-27", runs_dir=tmp_path)
    assert not (run / "review.html").exists()


@pytest.fixture
def schedule():
    return json.loads((FIXTURES.parent / "shared_interfaces/family_forecast_slots.valid.json").read_text())


@pytest.mark.parametrize("ledger_name", ["forecast_log.jsonl", "shadow_forecast_log.jsonl"])
def test_failed_scan_discloses_already_covered_schedule_in_both_outputs(tmp_path, brief, schedule, ledger_name):
    run = tmp_path / "runs" / brief["run_date"]
    run.mkdir(parents=True)
    (run / "acceptance_report.json").write_text('{"status":"fail","strict_pass":false}')
    (run / "family_forecast_slots.json").write_text(json.dumps(schedule))
    ledger = tmp_path / "forecasts" / ledger_name
    ledger.parent.mkdir()
    row = {"forecast_id": "existing", "slot_id": schedule["slots"][0]["slot_id"],
           "status": "open", "probability": 0.55, "run_date": "2026-10-26"}
    ledger.write_text(json.dumps(row) + "\n")
    original = ledger.read_bytes()
    brief.update(changes=[], coming_up=[], open_forecasts=[], data_problems=[])
    authored = run / "reader_brief.json"
    finalize = _finalizer().finalize
    for problems, issue in [
        ([], "material data problem"),
        (["Gaps in official publications and the central bank calendar blocked new forecasts."],
         "name the source gap"),
    ]:
        brief["data_problems"] = problems
        authored.write_text(json.dumps(brief))
        with pytest.raises(ValueError, match=issue):
            finalize(run_date=run.name, runs_dir=run.parent)
        assert not (run / "reader_brief_receipt.json").exists()

    brief["data_problems"] = ["The central bank calendar and two official gazettes were unavailable."]
    authored.write_text(json.dumps(brief))
    finalize(run_date=run.name, runs_dir=run.parent)
    note = "Coverage was incomplete. The only eligible event we found already had a forecast."
    assert (run / "reader_brief.md").read_text().startswith("**Nothing needs you today.** " + note)
    page = BeautifulSoup((run / "review.html").read_text(), "html.parser")
    assert page.select_one(".reader-brief__attention").get_text() == "Nothing needs you today. " + note
    assert ledger.read_bytes() == original
    assert json.loads(authored.read_text()) == brief


def test_coverage_only_describes_known_events_and_prior_calls(schedule):
    slot = schedule["slots"][0]
    row = {"slot_id": slot["slot_id"], "run_date": "2026-10-28", "status": "open", "probability": 0.5}
    art = {"_run_date": schedule["run_date"], "acceptance_report.json": {"status": "pass", "strict_pass": False},
           "_shadow_forecast_log": [row]}
    assert coverage_note_for_run(art) == "Coverage was incomplete."
    art["family_forecast_slots.json"] = schedule
    assert "could not verify a forecast" in coverage_note_for_run(art)
    row.update(run_date="2026-10-26", status="void")
    assert "could not verify a forecast" in coverage_note_for_run(art)
    row.update(status="open")
    schedule["slots"].append(dict(slot, slot_id="ise_annual_up:2026-10-30"))
    assert "could not verify a forecast" in coverage_note_for_run(art)
    art["_forecast_log"] = [dict(row, slot_id=schedule["slots"][1]["slot_id"])]
    assert "All eligible events we found" in coverage_note_for_run(art)
    schedule["slots"][1]["enabled"] = False
    assert "only eligible event" in coverage_note_for_run(art)
    slot["enabled"] = False
    assert "could not confirm any events" in coverage_note_for_run(art)
    schedule["run_date"] = "2026-10-26"
    assert coverage_note_for_run(art) == "Coverage was incomplete."
    art["acceptance_report.json"]["strict_pass"] = True
    assert coverage_note_for_run(art) == ""


def test_coverage_note_keeps_action_deadline_and_counts_against_word_limit(brief):
    brief["needs_you"] = {"required": True, "action": "Review the notice.", "by": "2026-10-29"}
    note = "Coverage was incomplete."
    for render in (render_reader_brief, render_reader_brief_html):
        rendered = render(brief, coverage_note=note)
        assert "By 2026-10-29." in rendered and note in rendered
    brief["changes"][0]["why_it_matters"] += " more" * (250 - word_count(render_reader_brief(brief)))
    assert not validate_reader_brief(brief)
    assert any("maximum is 250" in issue for issue in validate_reader_brief(brief, coverage_note=note))


def test_coverage_check_allows_news_about_forecast_misses(brief):
    note = "Coverage was incomplete."
    brief["headline"] = "Factory sales missed forecasts in October."
    assert not validate_reader_brief(brief, coverage_note=note)
    brief["coming_up"][0]["no_call_reason"] = "The missing calendar prevented new forecasts."
    assert any("name the source gap" in issue for issue in validate_reader_brief(brief, coverage_note=note))
