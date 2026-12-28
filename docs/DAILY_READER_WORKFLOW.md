# Daily and Friday reader workflow

Run for today's date in `America/Bogota`, using `./.venv/bin/python`. All
reader-facing writing is in English; preserve official names and identifiers.
The dated artifacts and validators are the interface between deterministic
collection and the model's narrative and probability judgments.

## Collect and review

Request live-network execution before the strict scan. A denied or unavailable
network permission ends the run as `blocked_network_not_decision_grade`; do not
interpret sandbox DNS failures or all-zero artifacts as source evidence.

```bash
./.venv/bin/python scripts/scan_metasources.py --date YYYY-MM-DD --strict --source-report
./.venv/bin/python scripts/capture_family_evidence.py --date YYYY-MM-DD
```

After the first source pass, a strict daily scan waits 15 seconds once if any
high-impact feeds timed out, had a read, write or remote protocol error, or
returned HTTP 500, 502, 503 or 504. It retries only those feeds once through
their usual fetchers. Check `fetch_source` and `recover_source` in
`run_trace.json` for both attempts. Empty results and document links without
readable content leave the failure in place. Acceptance uses the final source
results from that scan alone. Never combine runs to meet a threshold.

The second command is also network-dependent. It collects the official GEIH
historical comparator for an upcoming jobs release, exact dated bulletins
for due open DANE family calls, and bounded Comisión Tercera minutes for the
open PL012 food-tax call after its event deadline has elapsed. An open ledger
row means no definitive registry outcome has been accepted; it triggers the
other declared resolver source without inferring a result from registry status.
Exit 2 means the capture report has actionable source notices; inspect
`family_evidence_capture.json` and `due_shadow_evidence_capture.json` and keep
affected outcomes unresolved. Never invent
a first-release marker or substitute a current revised value. See
[Forecast families](FORECAST_FAMILIES.md) for targeted capture options.

The PL012 intake queries index dates from seven days before its original event
date through today's Bogotá date, including records posted after the event or
record-check date. This bounded search never changes the exclusive event
cutoff or establishes complete session coverage. Each invocation permits two
filtered pages and one PDF, plus the collector's single empty-query diagnostic.
Complete same-day captures are reused; failed, partial or interrupted attempts
may be retried into a fresh directory with all prior receipts preserved. A
targeted `--slot-id`, `--history` or `--history-url` call does not collect unrelated
minutes. The due-minutes helper rejects live intake into a historical run.

Compare with the previous decision-grade run. Read source excerpts, source
health, official indicators, all triggered tensions, market context, bundles,
legislative identities and heuristic audit flags. Read the actual case material
and challenge deterministic rankings. A calendar event or proposal is not an
outcome. Treat failed, stale, link-only and unparsed sources as coverage gaps.
Market rows and deterministic screens are context, not probability formulas.

For XM, compare only dates present in a single `energy_system` card's
`values.components.spot_price.spot_price_history`. Each `change_to_latest_pct`
uses the unrounded price on that row and the latest date in the same response.
Earlier runs can identify a comparison date, but XM can revise its price.
If a date is missing, omit that comparison. Use the spot component's own date
and source link. The BanRep decision calendar retries once on an empty result.
If it stays empty, record the gap and keep any earlier date attributed to its
original capture.

Before selecting the lead, review `analyst_leads.json` → `editorial_checks`
and scan rejected headlines for other decisions affecting readers. Weigh
consequences independently of forecastability. For example, a national wage
agreement may warrant the lead after negotiations end. Compare the dated
announcement with the previous brief and distinguish an agreement, an
implementing decree and the effective date.

The Presidency collector uses the official press sitemap. It sorts by the
date in each release URL and tries to read the newest 12 articles. A blocked
article remains a link with an extraction error. Its filename supplies a
search clue only. If this is the most consequential gap, use the existing
follow-up to read the exact official article or another primary document.
When retrieval fails, record the gap and withhold unsupported figures.

Keep the current `candidate_questions.md`, `human_decisions.md`,
`daily_comparison.md` and sampling bridge. Complete one bounded official-source
follow-up on the case with the most consequential missing evidence: at most
three official sources or about ten minutes. It may legitimately end with an
unknown result. Author `agent_analysis.json` using
[its contract](AGENT_ANALYSIS_CONTRACT.md) and `prompts/agent_analysis.md`.
Review every triggered tension and at least one cross-bundle or unbundled
relationship. Distinguish the public editorial decision from internal calls.

The scan follows direct links from both chambers' news pages. Check
`camara_votes` and `senado_votes` separately in `editorial_checks`. Read the
article body to identify the motion, the chamber and the scope of each vote.
An agenda shows the scheduled stage. Publication references can describe
earlier debates. A vote on a report or a block of articles leaves the
outcome of the full bill open.

For Diario Oficial, check `pdf_text_limit_reached` and `pdf_parse_status`.
A limited excerpt or unreadable text cannot rule out a law or resolution.
When the issue matters to a story, use the existing follow-up to check the
contents and the operative articles, including later pages. Cite page numbers.

When `gaceta_visual_review` appears in `analyst_leads.md`, open the linked
cover and closing images. Overlapping text layers can supply another bill's
number, and a scanned body can be absent from extracted text. The scan keeps
these issues out of ranking and stores the original, hash receipt and previews
under `sources/gacetas/` in the run. Check the printed title, bill numbers,
chamber, vote date and signed certification. Read the relevant provision
before reporting its wording. Render additional pages from the saved PDF
offline, using the actual page numbers needed for this issue.

```bash
./.venv/bin/python scripts/render_gaceta_pages.py --pdf PATH_TO_CAPTURED_PDF --pages 2 3
```

Record the page references and findings in the editorial review. If the
document remains unreadable, keep the lead unverified. A preview alone
cannot confirm a vote or resolve a forecast.

For a congressional outcome, check the exact bill in the legislative registry
alongside the direct article. If only a headline was captured, follow the link
before relying on it. The strict scan samples recent filings,
so an older bill can be missing even after a new vote. Within the same follow-up
budget, use the following command with the selected article and bill numbers.

```bash
./.venv/bin/python scripts/capture_congress_followup.py --article-url ARTICLE_URL --senate N/YYYY --house N/YYYY --output-dir runs/YYYY-MM-DD/sources/followup
```

Supply both chamber numbers when known, or omit the unknown one. For an older
legislature specify `--legislature YYYY-YYYY`. Use a new output directory.
The command checks the article and the Senate registry. Missing records,
incomplete dates or conflicting statuses trigger a third source, the House
bill registry. Add `--check-house` when another report contradicts an otherwise
complete Senate record. A mediation committee roster appended to the Senate
status is stored separately in `registry.mediation_committee`. Compare the
actual status labels and check the registry dates against the signed texts.
The House search matches the requested legislature and bill numbers, checks
them again on the individual bill page and follows at most one unambiguous
plenary text and one correction per chamber, plus one reconciliation report.
When both the scan and the House supply a Gaceta, compare the SHA-256 values in their receipts
before carrying page references from one copy to the other.

Read `approved_texts`, `errata` and `reconciliation_reports` under
`house_crosscheck` in `capture.json` even on exit 2 (partial coverage).
Check the rendered pages as above. A House page may host
the Senate text. Attribute it to the chamber named in the document. Keep
article votes, passage in one chamber, reconciliation and enactment separate.
Check each correction against the original it amends. For reconciliation,
read the agreed wording after the comparison table and verify adoption
independently in each chamber.
Record source URLs, verified pages and unresolved discrepancies in
`official_source_follow_up.sources_checked` and `official_followup.md`.
The saved originals and `receipts.json` support Friday review.
If the budget is spent, keep any headline-only lead out of confirmed changes.

The optional [Croma MCP connection](CROMA_RESEARCH.md) can help retrieve a
missing Gaceta document, full court ruling, tax doctrine or legal act during
this same follow-up. Use it only when it addresses a concrete evidence gap.
Unavailable access does not block the normal workflow.

Review the due PL012 capture before choosing additional follow-up sources.
Its PDFs remain unread until their identity and outcome are reviewed. For a
separate selected Cámara Comisión Tercera minutes follow-up, use
`capture_camara_minutes.py --date-from YYYY-MM-DD --date-to YYYY-MM-DD
--output-dir NEW_CAPTURE_DIR` with live-network execution; see
[Cámara minutes capture](CAMARA_MINUTES.md). Review its JSON index and bounded
PDF receipts instead of rereading the empty HTML table. An empty/stale index,
partial capture or unread PDF leaves the vote outcome unknown.
Place normal captures under the current run's `sources/camara-minutes-HHMMSS/`
so its `receipts.json` enters weekly provenance; use `/tmp` for debugging.
The automatic due check uses
`sources/camara-minutes-due-<forecast_id>/attempt-NNNN/` with the same receipt
contract. It is required resolver intake, separate from the one discretionary
editorial follow-up; reuse its evidence rather than repeat the query.

```bash
./.venv/bin/python scripts/write_m2_sampling_decisions.py --date YYYY-MM-DD
./.venv/bin/python scripts/finalize_agent_analysis.py --date YYYY-MM-DD
./.venv/bin/python scripts/plan_family_forecasts.py --date YYYY-MM-DD
```

## Make and score the scheduled calls

Author `family_forecasts.json` from the preserved slots, current evidence and
counterarguments. Every enabled due event needs one call or written skip.
Already-recorded events use their existing immutable call. No quota forces a
discretionary shadow; at most one discretionary shadow can come from the
separate analysis. Family calls are a separate required internal workflow.

Use the actual model and reasoning information available in the session. Never
substitute a configured model for an unknown actual runtime. The appender uses
the actual clock and rejects backdated or post-event calls. Baselines must be
published YES shares or documented relevant empirical frequencies; a median or
mean is not a probability. Otherwise label the 50/50 comparator uninformative.

```bash
./.venv/bin/python scripts/append_family_forecasts.py --date YYYY-MM-DD --model ACTUAL_MODEL --reasoning-effort ACTUAL_EFFORT
./.venv/bin/python scripts/resolve_family_forecasts.py --date YYYY-MM-DD
./.venv/bin/python scripts/institutional_forecasts.py from-run YYYY-MM-DD
./.venv/bin/python scripts/build_scoreboard.py --date YYYY-MM-DD
./.venv/bin/python scripts/summarize_shadow_experiment.py
```

The institutional import rechecks any quarter-end DANE bulletin captured above.
The build also refreshes the separate [BanRep inflation scorecard](INSTITUTIONAL_FORECASTS.md).
Check its notices for new IPM editions and missing December releases. Capture the
dated official files as described there and rebuild the institutional report.
Keep these point estimates out of Desk forecast counts and X draft selection.

Check due discretionary shadows too. Only their declared official records may
establish YES or NO through `resolve_shadow_forecast.py`. Source silence is not
NO. The family resolver flags missing records after the check window plus 21
days; it never voids automatically. A specific human-approved void needs a
written reason. Do not change existing questions, probabilities, cutoffs,
baselines, rationales or evidence. Public and internal scores remain separate,
with paired baseline sample sizes and no calibration claim from small samples.

## Carry the stories and watchlist, then write the brief

```bash
./.venv/bin/python scripts/update_cases.py --date YYYY-MM-DD
```

Read candidate evidence and edit `cases/*.yaml` only when it warrants a changed
view. Keep prior dated updates and sources; a repeated source is not a new
development. Identify proposals, adopted text and certified outcomes separately.
For the economic activity case and brief, use DANE's monthly goods balance.
Compare import and export growth only when `external_trade.values.goods_trade_fob_growth`
contains the matching FOB pair. Otherwise omit that comparison. Check the
TRM validity interval against the Bogotá run date before calling a rate current.

Link each newly recorded family forecast ID into the corresponding case's
`forecast_ids`: rate/inflation calls belong in the interest-rates case, and
activity/jobs calls belong in the economic-activity case. Keep existing IDs and
do not modify an already frozen historical snapshot. Then validate and freeze
today's state:

```bash
./.venv/bin/python scripts/validate_cases.py
./.venv/bin/python scripts/snapshot_cases.py --date YYYY-MM-DD
```

History collection stays separate from the daily scanner. When a configured
organization's cache is absent, more than seven days old, or the watchlist has
changed, refresh only the affected entries with network execution:
`build_entity_history.py --date YYYY-MM-DD --watch-id WATCH_ID`. Preserve
unknown/truncated coverage and natural-person aggregation. The shipped entries
are labeled demos, not Juan's stated interests. See [Entity memory](ENTITY_MEMORY.md).

Refresh the affected caches before matching, so today's output uses their new
state. Then run the offline matcher:

```bash
./.venv/bin/python scripts/watchlist_hits.py --date YYYY-MM-DD
```

Write `reader_brief.json` using `prompts/reader_brief.md` and the current analysis,
family calls, scoreboard, case updates and watchlist hits. New briefs use
`reader_brief.v2` and must record `chart_decision`: one source-checked chart
attached to a changed story, or a specific written skip. Follow
[the chart contract](BRIEF_CHART_CONTRACT.md). When a trend or historical
comparison carries the story, prepare captured official JSON/XLSX observations
with `prepare_brief_chart.py` before finalization. Use the existing bounded
follow-up for any necessary intake; no extra collection allowance. Explain at most three
changes, affected people and upcoming calls in plain words. Include waiting
official records and material data problems. Keep the complete rendered brief
at or below 250 words. A genuinely quiet day is one line.

If strict acceptance fails, keep the action line accurate and name the
unverified sources in `data_problems`. Finalization adds a coverage notice
to the opening line in both formats. It checks enabled events in the dated
`family_forecast_slots.json` against both ledgers as of the brief date.
An incomplete calendar may hide other events. A blocked ledger write alone
does not establish a missed forecast. Failed runs still do not count toward
the usefulness review.

Show a call once: upcoming calls belong under Coming up; other outstanding
calls belong under Open forecasts. Both renderers suppress repeated forecast
IDs across those sections while still validating every authored reference.
Open forecasts show their internal record-check date relative to the brief's
run_date, not an official publication deadline. After that date passes, the
label says the outcome remains unverified; the forecast and its date stay intact.

```bash
./.venv/bin/python scripts/finalize_reader_brief.py --date YYYY-MM-DD
./.venv/bin/python scripts/check_usefulness.py --date YYYY-MM-DD
```

The final weekday message is `reader_brief.md` verbatim. Counts, validation logs
and the old pilot retrospective stay in supporting artifacts. Avoid appending
another process report after the reader brief.

Preserve the finalized chart image embed in that Markdown. The finalizer supplies
its absolute local PNG path and an accessible SVG in the HTML; do not replace
the image with a link or a prose description. At most one chart, no chart quota,
and title/caption text stays within the word limit. Existing historical v1
briefs may only be rebuilt with the finalizer CLI's `--allow-legacy` option.

After the brief (on Fridays, after the weekly brief), write the Spanish X draft
with `prompts/x_post_es.md` and add it below the brief. On ordinary weekdays
one particularly consequential change may accompany results, upcoming calls
or public actions within the three-post limit. Juan reviews and posts by hand.
Render the saved posts together with
`./.venv/bin/python scripts/render_x_drafts.py runs/YYYY-MM-DD/x_post_es.md`.
Use the complete output, including the final disclosure and closing fence.

## Fridays and usefulness

On Fridays, capture the current timezone-aware timestamp and build that ISO
week's facts with that timestamp as `--cutoff-at`:

Prepare any chosen structured chart evidence in today's run before taking that
cutoff. The builder freezes validated datasets in `weekly_facts.json.chart_data`.
Author `weekly_brief.v2` with a chart decision selecting only those frozen values
or a written skip. Later source files or revisions cannot supply weekly charts.

```bash
./.venv/bin/python scripts/build_weekly_facts.py --week YYYY-Www --cutoff-at ISO_TIMESTAMP
# Author weekly/<week>/weekly_brief.json from these frozen facts and the weekly prompt.
./.venv/bin/python scripts/finalize_weekly_brief.py --week YYYY-Www
```

The Friday final message is `weekly_brief.md` verbatim, at most 450 words,
followed only by the X draft. Use
dated case snapshots and archived first-release evidence, never live cases or
later resolutions to rewrite a past week. A retrospective demo is labeled with
its historical cutoff; it is not a new forecast. Missing inputs remain explicit
coverage gaps. Source corrections and superseded legal wording must survive.

Log only explicit user feedback using the finalizer's `--feedback-file` option;
the [weekly contract](WEEKLY_BRIEF_CONTRACT.md) defines its fields and source
reference. Do not infer the user's answer or assume access to another chat.
`check_usefulness.py` counts only successfully finalized weekday reader briefs
on strict-pass runs, using a context-validation receipt matching the JSON and
Markdown hashes. Drafts, failed finalizations and edited outputs do not count.
At ten runs, review the briefs and event coverage against explicit answers
in `reviews/usefulness_log.md`. If feedback is absent, ask the weekly question
and mark usefulness unknown. Record the qualitative review in
`reviews/usefulness_review.md`; narrow topics only when the evidence or Juan's
feedback supports it. This is a new usefulness check, not a restart of the old
shadow pilot or a claim of forecasting calibration.

Keep the automation memory under 5 KB, with dated entries at most ten lines.
Refer to repo artifacts rather than copying counts and compressed run logs.
The October 2026 archive preserves the earlier history.

Public M3 evidence packs still need the existing exact-source/cutoff/readiness
contract and human publication review. A Court communication cannot establish
an operative deadline without the complete written ruling. Family calls never
authorize public posting, investment advice or public-ledger migration.
