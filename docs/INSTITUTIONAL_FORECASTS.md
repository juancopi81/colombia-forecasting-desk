# Institutional forecast scorecard

[Read the scorecard](../forecasts/institutional_scorecard.md) or open
[the interactive report](../forecasts/institutional_scorecard.html) locally.
Choose a December to see how projections for that same target changed. The
[JSON](../forecasts/institutional_scorecard.json) contains dates, signed and
absolute errors, paired sample sizes, source URLs and file digests.

## What we measure

The first series covers Colombia's national headline December CPI change from
a year earlier. Each January, April, July and October edition of BanRep's
*Informe de Política Monetaria* (IPM) supplies two estimates, for December of
that year and the following one. They represent the technical staff's published
central scenario. This exercise cannot recover individual model runs, attribute
the Board's vote to one model or assess whether its policy decision was correct.

- **Staff.** Use the annual statistical sheet in *Principales variables del
  pronóstico macroeconómico*, row *IPC total*, end-of-period annual change.
  Keep the two year columns, edition month and actual publication date.
- **Analysts.** Match the same edition month's *Encuesta mensual de expectativas*
  (EME), sheet RESUMEN, headline inflation section, December annual row for the
  same target year, Promedio column. Use the mean in percent. The fieldwork
  ends earlier than the staff report. The workbook's HTTP Last-Modified date
  is a version check, not an assertion about the exact publication time.
- **Unchanged CPI.** Carry the previous calendar month's national annual IPC
  forward to the target. For the October edition this means September, even
  though the IPM comes out in November. Use only a verified original bulletin
  available by the report date. Never substitute a later observation.
- **Outcome.** Use the original December DANE technical bulletin. The same
  first-release checks used for Desk IPC calls apply. The institutional
  importer also requires a same-day HTTP modification date. A missing or
  conflicting release leaves the target unscored.

Annual percentages are rounded to two decimals before comparison. Signed
error equals estimate minus outcome. Revisions are changes from the previous
available staff estimate for that same December. All differences are in
percentage points. The accuracy table groups by months from the **edition**
to December. Each pair uses the same report edition and target, excluding
missing benchmarks independently. Exact days from publication to year-end
are available separately. Assess differences across forecasters cautiously
because their information dates differ.

The ledger records each source when the Desk collects it. Historical cutoffs
exclude later captures, even if a source was originally published earlier.
Forecasts entered after December 31 of the target year carry a dagger and
are scored separately. Four historical estimates of December 2025 share one
outcome. They provide a worked example and cannot establish forecasting skill.
These point estimates are separate from both Desk probability ledgers, their
Brier scores and publication decisions.

## Refresh and audit

Use the normal [daily procedure](DAILY_READER_WORKFLOW.md). The offline
`from-run` step rechecks a stored quarter-end family bulletin, including its
bytes, dates and hash. The existing scoreboard command rebuilds this report
when its ledger is present. For a standalone refresh or a full local audit use

```sh
./.venv/bin/python scripts/institutional_forecasts.py build
./.venv/bin/python scripts/institutional_forecasts.py verify
```

The build accepts `--date YYYY-MM-DD` and writes only the three institutional
outputs. For historical work use an isolated root with a copy of the ledger
and pass `--repo-root PATH` before the subcommand. Build reads the compact
[ledger](../forecasts/institutional_forecasts.jsonl) offline. Verify separately
rehashes and reparses every original in the local, ignored
`data/institutional_evidence/` archive. A checkout without those originals
can render the extracts but cannot attest to the binaries.

### When a new edition appears

The report flags missing editions for review on the eighth of the month after
each quarter's edition month. That is a reminder, not evidence of publication.
Confirm the date on the official IPM page and follow its *Principales variables*
link to the BanRep repository. Record the direct workbook URL and the publication
date together. The following commands illustrate the October 2026 intake.

```sh
./.venv/bin/python scripts/institutional_forecasts.py capture ipm 2026-10 \
  --published 2026-11-04 \
  --url https://repositorio.banrep.gov.co/server/api/core/bitstreams/22599e01-c62c-4be0-b4df-b62688b54efc/content
./.venv/bin/python scripts/institutional_forecasts.py capture eme 2026-10
./.venv/bin/python scripts/institutional_forecasts.py capture ipc 2026-09
./.venv/bin/python scripts/institutional_forecasts.py build
```

These captures are the explicit network step. If the repository returns HTML,
download the workbook through the linked official page and also pass
`--file PATH` to the IPM command. Confirm the file and URL belong to that
edition. The command checks the sheet, units, years and workbook date.
For an older EME release, `--url` may specify its original dated BanRep archive
link. If a December family call was skipped, capture its official bulletin
directly with `capture ipc YYYY-12` once released.

A repeated capture of the same evidence is harmless. Changed evidence for an
existing source and period stops for review. Preserve the original. A failed
benchmark capture leaves a gap without dropping the staff projection.
In the initial archive, the March 2026 CPI bulletin was dated April 9 and its
HTTP modification date was April 14. The April 2026 unchanged-CPI cells
therefore remain blank.
