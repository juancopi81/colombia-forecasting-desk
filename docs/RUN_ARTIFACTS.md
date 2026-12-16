# Run Artifacts

Each pipeline run writes a dated folder under `runs/YYYY-MM-DD/`. This page is
the artifact-by-artifact catalog, plus the validation tools that operate on run
folders. For what each section of the HTML review surface means, see
[`REVIEW_SURFACE.md`](REVIEW_SURFACE.md).

## Artifact catalog

The [daily reader procedure](DAILY_READER_WORKFLOW.md) adds these opt-in artifacts:

- `reader_brief.json` / `.md` — authored, validated reader output, capped at 250 rendered words
- `reader_brief_receipt.json` — successful contextual validation and output hashes; required by the ten-run counter
- `brief_chart_request.json` — selected official source, exact cell/JSON locators and bounded historical window; no authored numeric values
- `brief_chart_data.json` — immutable extracted observations, source/receipt hashes, units, series and capture/extraction clocks
- `brief_chart.svg` / `.png` — deterministic chart embedded under the selected story in HTML/Markdown and covered by the daily receipt; no chart when the authored decision is a written skip
- `family_evidence_capture.json` — history/release and due PL012 minutes capture results with actionable source notices
- `due_shadow_evidence_capture.json` — bounded due PL012 record checks, unchanged resolver criteria, query bounds and review notices; no outcome decision
- `sources/camara-minutes-due-<forecast_id>/attempt-NNNN/` — preserved minutes index/PDF bodies, detailed `capture.json` and weekly-compatible `receipts.json`; complete same-day captures are reused and failed attempts retained
- `family_reference_history.json` — hash-verified current official GEIH history with exact cells and a revised-history caveat
- `family_release_evidence.json` — exact-period/series/date first-release observations and provenance
- `sources/family_evidence/<sha>.*` — original official history/bulletin/page bytes used by the intake
- `family_forecast_slots.json` — deterministic upcoming contracts, baselines, cutoffs and unavailable reasons
- `family_forecasts.json` — authored calls or explicit skips for enabled due events
- `scoreboard.json` — dated public/internal scores and observed calendar coverage, also rendered to `forecasts/scoreboard.json` / `.md`
- `case_updates.json` — candidate official evidence for the running stories
- `cases_snapshot/` — frozen validated story YAML and SHA-256 manifest
- `watchlist_hits.json` / `.md` — cross-source matches, review prompts, demo labels and coverage gaps
- `usefulness_check.json` — valid strict-pass reader-run count and the ten-run qualitative review trigger

Other new durable or refreshable outputs are `cases/*.yaml`,
`forecasts/family_skips.jsonl`, `data/entity_history/`, and
`weekly/<ISO-week>/{weekly_facts.json,weekly_brief.json,weekly_brief.md,weekly.html}`.
V2 weekly finalization also writes `weekly_brief_receipt.json`, hashing those
frozen inputs and rendered outputs plus any `brief_chart.svg` / `.png`.
Explicit feedback goes to `reviews/usefulness_log.md`; the qualitative ten-run
review goes to `reviews/usefulness_review.md`. Generated weekly/history outputs
stay ignored. Forecast prediction fields stay immutable; only declared resolver
operations may update resolution fields. Historical weekly facts enforce their
cutoff and use dated snapshots rather than current case state.

- `raw_items.json` — every item fetched from each enabled metasource
- `cleaned_items.json` — items after HTML stripping, normalization, filtering, and dedupe
- `clusters.json` — clusters of related items, ranked by simple heuristics
- `indicator_watch.json` — curated latest-known indicator cards for durable economic, fiscal, energy, and activity signals
- `indicator_tension_cards.json` / `.md` — advisory cross-indicator screens that flag official-data tensions for M2 review without making conclusions
- `market_pricing_watch.json` / `.md` — experimental fail-closed ADR, ETF, and Brent/oil pricing context for M2 review
- `spending_execution_audit.json` / `.md` — bounded shadow-only SECOP II payment and CUIPO territorial-execution diagnostics; excluded from M2/M3, ranking, probabilities, and strict acceptance during the trial
- `cooccurrence_bundles.json` / `.md` — neutral M2 context bundles that package related ingredients that co-occurred today without choosing a thesis
- `m3_preflight_opportunities.json` / `.md` — advisory scheduled-event prompts across a 60-day research horizon; only the final seven days are M3-imminent, and no forecast, probability, or evidence pack is created
- `agent_analysis.json` — authored, contract-validated LLM intelligence pass with the strongest changed signal, alternatives, falsifiers, tension-card reviews, relationships, one bounded official follow-up, and an explicit disposition
- `agent_analysis.md` — deterministic human-readable rendering of `agent_analysis.json`
- `legislative_reconciler.json` — one bill-status record per reconciled legislative identity, including M2 readiness and contradictions
- `m2_ranked_questions.json` — advisory M2 legislative triage with transparent scores, buckets, review queue, and heuristic-risk audit
- `m2_review_packet.json` — balanced, content-rich M2 review queue that attaches source excerpts, structured context, traceability, and advisory cross-impact hypotheses to M1/M2 candidates
- `m2_review_packet.md` — paste-ready M2 review packet that tells the reviewer to read excerpts before trusting heuristic scores or cross-impact prompts
- `analyst_leads.json` / `.md` — forecast questions, analyst insights, investigation leads and a separate `editorial_checks` list for public decisions. The checks scan recent dated items independently of forecast ranking and retain up to three leads per topic. Each topic requires a [review](AGENT_ANALYSIS_CONTRACT.md#editorial-review).
- `m2_sampling_decisions.json` / `.md` — post-editorial bridge artifacts generated after `candidate_questions.md`, recording sampled candidates, M2 decisions, missing M3 fields, duplicate status, and deterministic M2-ranker links
- `m1_candidates.json` — deterministic candidate/rejection/source-caveat database used as the M2 input contract
- `metasource_brief.md` — the human-readable daily brief
- `m2_handoff.md` — paste-ready M2 question-selection packet for manual AI testing
- `acceptance_report.json` — hard M1 quality checks and warning-level source/candidate caveats
- `source_failures.json` — per-source errors (run never crashes on a single source)
- `source_health.json` — per-source raw, dated, rankable, tag, content-mode, document-link, parsed-content, and failure counts
- `run_summary.json` — counts and timestamps for the run
- `run_trace.json` — diagnostic stage/source trace with durations, counts, metadata, and caught errors for debugging and AI-agent handoffs
- `run_manifest.json` — run provenance, artifact inventory, schema versions, git context, and enabled capabilities for fair historical comparison
- `review.html` — deterministic daily review surface rendered by `scripts/render_review.py` (gitignored; regenerate any time). A recent-runs `runs/review_index.html` is rendered alongside it.

Repository-level experiment artifacts live outside the dated run folder:

- `forecasts/shadow_forecast_log.jsonl` — protected internal ledger; at most one resolvable binary forecast may be appended per run, with a named baseline, paired model/baseline Brier scores after resolution, and no public-post authority
- `forecasts/shadow_experiment_summary.json` / `.md` — deterministic progress, compliance, and paired model-versus-baseline scoring summary for the configured 10 decision-grade-run experiment
- `forecasts/shadow_experiment_retrospective.md` — human-authored closeout of the initial 10-run experiment, separating established process value from unresolved calibration questions and recording the operating decision for continued shadow collection

## How the artifacts relate

For legislative sources, `legislative_reconciler.json` is the broad case-file
artifact, while `m2_ranked_questions.json` is only an advisory triage layer.
The reconciler also ingests the tracked manual override file
`colombia_forecasting_desk/data/resolved_status_overrides.json`. That file is
desk memory for already-reviewed hygiene contradictions, such as an archived
registry row followed only by Gaceta project-text publication. It does not
replace official evidence, and it is condition-gated so later ponencias,
agendas, debate results, transfers, corrections, archive reversals, or Diario
Oficial items still surface for review.
`m2_review_packet.json` / `.md` are the content-first M2 inputs: they package
source excerpts and structured context so low-ranked items can still be sampled
by a human or LLM when the evidence suggests possible heuristic blind spots.
They reserve room for legislative records, Indicator Watch seeds, event leads,
explicitly advisory cross-impact hypotheses, and Indicator Tension Cards so
structured bills do not crowd out macro/fiscal/market signals.
`indicator_tension_cards.json` / `.md` are deterministic review prompts, not
probability inputs. They currently look for TES-policy spread pressure, high
ex-post real policy rates, real tax-revenue squeeze, high TES auction cutoff
rates, and construction-cost pressure versus headline IPC.
`market_pricing_watch.json` / `.md` is experimental, fail-closed market context
for EC, CIB, COLO, and Brent spot. It is not investment advice, a ranking
signal, or a probability input; endpoint failures and stale closes are surfaced
as source-health caveats so silence is not mistaken for no market movement.
Market `fetched_at` records UTC HTTP response receipt time, including received
error responses; it is empty when no receipt timestamp is available. The run-date
clock still controls historical row selection and freshness, independently of
retrieval time. Receipt time does not certify source publication time or
first-release vintage. Existing saved runs are not rewritten, and older
run-date-anchored `fetched_at` values are not verified retrieval timestamps.
Yahoo daily bars need a valid exchange timezone and receipt time. Earlier dates
are eligible, constrained by the provider's quote time when available; a bar on
that current date also needs matching regular-session start/end metadata and
both source quote time and actual receipt at or after session end. This handles
provider-declared early closes without a fixed UTC closing hour. Unconfirmed
bars are skipped with a caveat; missing completion evidence never borrows the
run-date end-of-day clock. These checks do not certify first-release vintage.
`spending_execution_audit.json` / `.md` is a separate shadow diagnostic. The
daily command collects one bounded latest-day SECOP II payment snapshot and the
latest CUIPO territorial-execution aggregate, but does not attach either source
to the M2 packet, co-occurrence bundles, analyst leads, acceptance report, or
agent-analysis prompt. Truncated or quality-warning SECOP days withhold totals;
CUIPO reuses the previous aggregate only when the official dataset revision
timestamp is unchanged. See [`SPENDING_EXECUTION_AUDIT.md`](SPENDING_EXECUTION_AUDIT.md)
for source and promotion policy.
`cooccurrence_bundles.json` / `.md` group related active ingredients such as
fiscal/TES pressure, monetary/credit transmission, construction/housing costs,
energy/tariff/subsidy context, and Colombia market-pricing context. They are
neutral routing aids for M2: the agent must review cross-bundle links and
unbundled items instead of treating the bundles as the only possible stories.
`m3_preflight_opportunities.json` / `.md` flags scheduled official events with
clean resolution sources across an early 60-day research horizon. BanRep
policy decisions use the official
Junta calendar as the primary schedule clock and parsed minutes as a fallback;
DANE economic releases use the official publication-calendar RSS and linked
statistical-operation pages. DANE opportunity IDs include a stable suffix from
the canonical calendar-event URL (falling back to raw-record identity), so
distinct same-day releases remain separate regardless of input order. The
September 9, 2026 repair replaces the earlier family/date-only DANE IDs in
regenerated artifacts; historical artifacts retain their original IDs.
Events eight to sixty days away are
`research_only`; only the final seven days invite human M3-preflight review.
Missing calendar coverage is surfaced as a caveat instead of looking like a
quiet day. The artifact asks whether to scaffold M3; it does not create a
forecast, assign probability, update `forecast_log.jsonl`, or mark a lead
`ready_for_m3`.
BanRep EME rows in `raw_items.json` are compact official consensus baselines,
not conclusions. Their metadata includes release/fieldwork dates, participant
counts, and explicit freshness. A stale EME row remains available for audit and
historical comparison but is not exempted from normal cleaned-item age limits.
The daily HTML also shows an `Active M3 research packs` section when the current
`human_decisions.md` explicitly keeps an older validated evidence pack active.
This is a display bridge across run folders, not a new promotion artifact: it
does not infer activity from every historical `research_more` file and it never
assigns probability or changes the forecast log.
`analyst_leads.json` / `.md` apply the
[`Final Output Contract`](FINAL_OUTPUT_CONTRACT.md): `forecast_question`
for evidenced M3-ready questions, `analyst_insight` for source-backed findings
that do not need to become forecasts, and `investigation_lead` for plausible
but underqualified leads. This keeps useful civic/economic insights visible
without adding them to the forecast log or assigning probabilities too early.
SECOP procurement concentration screens can now contribute conservative
`analyst_insight` leads when recent official rows show repeated supplier/entity
pairs, direct-contracting concentration, low-competition process clusters, or
cancelled-process clusters. These are review prompts, not fraud findings.
MinCIT zona-franca registry diffs can also contribute land-use/economic
development insights when the approved-zones registry adds or changes a named
zone. These are not investment recommendations; they are prompts to verify the
resolution text and local implications.
Corte Constitucional communications with parsed implementation/correction and
clock language can contribute fail-closed analyst insights. The communication
proves the reported decision, while the exact operative deadline remains
unknown until the complete written sentencia/auto is cited; such leads do not
become M3-ready or shadow forecasts from the communication alone.
`run_trace.json` is diagnostic only; it helps explain how a run executed, but it
does not feed candidate ranking, acceptance gates, or M2 question selection.

After a decision-grade run, the LLM authors `agent_analysis.json` from the
content-first artifacts. The deterministic finalizer validates it, renders the
Markdown, appends a selected internal forecast idempotently, refreshes the
experiment summary, and rerenders HTML:

```bash
uv run python scripts/finalize_agent_analysis.py --date YYYY-MM-DD
```

This command never updates `forecasts/forecast_log.jsonl`.

## Validating and comparing run folders

For refactors that should preserve behavior, compare regenerated run folders
with the stable artifact parity guard:

```bash
uv run python scripts/check_artifact_parity.py runs/YYYY-MM-DD runs/YYYY-MM-DD-candidate
```

For M3 evidence packs, validate the required `## M3 Case File` section before
probability or draft-post work:

```bash
uv run python scripts/validate_m3_case_file.py runs/YYYY-MM-DD/evidence_packs/<slug>.md
```
