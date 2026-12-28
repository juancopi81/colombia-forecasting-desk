# Write the daily reader brief

Author `runs/<date>/reader_brief.json` using `reader_brief.v2` and the
chart contract in `docs/BRIEF_CHART_CONTRACT.md`. Preserve the existing reader
fields shown in `tests/fixtures/brief_charts/reader_brief.v2.json`. Finalize
it with `scripts/finalize_reader_brief.py --date YYYY-MM-DD`.

Read the validated daily analysis and its evidence first. Then read the family
slots and forecasts, case updates and dated case snapshots, watchlist hits and
the refreshed scoreboard. These are inputs to your judgment, not conclusions.

Read the analysis's `editorial_reviews` before choosing the lead. Weigh
verified changes against the other stories by impact and urgency, even if
they have no forecast. A media lead or an unreadable official link alone
cannot support a confirmed change. For a minimum wage announcement, check
the base wage, who qualifies for any allowance and when the change starts.

Write in English, using plain names before official codes. Say what happened,
why it matters and who is affected. Include at most three changed items, five
upcoming events and two material data problems. The complete rendered Markdown,
including headings, source labels and forecasts, must contain at most 250 words.
Do not narrate the workflow or use internal codes. Use plain text in all fields;
the renderer supplies formatting and source links.

Assess a chart on every run. Make consequential changes clear through the prior
value, current value, historical scale and why they matter. Select at most one
chart when the trend or comparison materially improves a changed story; otherwise
record a specific skip in `chart_decision`. No chart quota or invented materiality
threshold. Prepare source-checked structured data with `prepare_brief_chart.py`
and select its `data_id` and zero-based story index. Never hand-copy plotted
values, mix series or revisions, or add research beyond the bounded follow-up.
The finalizer embeds the chart under that story. Its title and caption count
toward the narrative limit. Keep the lead and why-it-matters sentence strong
even when no valid structured chart source is available.

Lead with whether Juan needs to do something and the date, if applicable. An
otherwise quiet day is exactly "Nothing needs you today." A quiet day still
includes relevant upcoming events, open forecasts and material coverage gaps.

Check `acceptance_report.json`. If strict acceptance failed, name the missing
sources or figures in `data_problems`. Keep `needs_you` about actual reader
action. Allow up to 16 words for the automatic coverage note, which compares
the visible eligible events with both ledgers. Do not repeat it or infer
that a new forecast was missed from a failed scan or a blocked ledger write.
For a specific event without a call, explain the evidence gap under Coming up.

For every change, cite an HTTPS source URL already captured in the run. Verify
the actual supporting excerpt before summarizing it. Describe a document as a
proposal, report, schedule or decision according to what the evidence establishes.
Do not promote a vote schedule into an approval or a truncated excerpt into an
unread finding. Use confirmed, likely or uncertain confidence accurately.
When reporting an application or comment period, use the issuing body's written
dates. A participating institution can confirm its own intake window. Name the
institution and who can use that window. For email consultations, include
the exact verified address for that project, preserving underscores. Check
DIAN's `comment_mailbox` on the matching row and prefer a verified direct notice.

For congressional outcomes, cite the direct article or identified bill record.
Leave a headline-only lead out of confirmed changes. State the latest verified
step, including any pending transmission or signature, and attribute staffing
figures or other provisions to the text or chamber that supports them. Specify
whether a vote covered a motion, a report, a group of articles or the full bill.

For goods trade, use the published monthly balance. Compare import and export
growth only from `external_trade.values.goods_trade_fob_growth` for that month.
If absent, report the verified balance alone. The headline import series
includes freight and insurance and cannot be compared with FOB export growth.

For XM, use the spot component's dates, source link and `spot_price_history`
from the current response. Use `change_to_latest_pct` for the chosen base date.
Omit a comparison if its base is unavailable. Distinguish wholesale prices from
the effect on household bills.

Every upcoming event has either our_call or a one-sentence no_call_reason. A call
must use the exact recorded forecast ID and probability. Never invent a call,
backdate one or change one while writing a brief. List open forecasts waiting for
official records, including rows flagged for review. A call already shown under
Coming up must not be repeated under Open forecasts; that section is for other
outstanding calls. Use their recorded
resolution_check_window_end as resolves_by, falling back to resolution_deadline.
This is the desk's internal record-check date, not an official publication
deadline. The renderer compares it with run_date: scheduled, scheduled today,
or date passed with outcome unverified. Preserve the recorded date after it
passes; an overdue check does not resolve or void a forecast.
Mention missing official records explicitly; silence never means NO. Public and
internal forecasts remain distinct in the scoreboard, and no brief authoring or
rendering step changes either ledger.

Use the format in the plan's October 27 example as the style target. Avoid long
bullet lists, raw bill numbers, process counts and unsupported causal claims.
