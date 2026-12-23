# Write the daily Spanish X draft

After the reader brief is finalized (on Fridays, after the weekly brief), write
`runs/<date>/x_post_es.md`: up to three short X posts in Spanish for the general
public. Juan approved quoting the desk's internal calls here. He reviews the
draft and posts it by hand. Never post, open X or use a browser for X.

Use only what today's finalized brief and the two ledgers already establish.
Copy probabilities, thresholds, dates and official links exactly; never create,
round or update a call here, and add no new claims.

Every post must stand on its own for someone who has not read the brief or
followed the story. Name the issue, explain the concrete change and say why it
matters. The source link supports the explanation; it must not be needed to
understand the post.

Use a verified, familiar public name first, with a short explanation on first
mention. For example, this bill is known as "Ley de Sometimiento"; calling it
only a "bill on public order" hides a name readers may already recognize. Verify
the name against the exact bill identity. A familiar name containing "law" does
not establish that the proposal is already in force.

For legislation, explain what the bill concerns before describing its progress.
When comparing versions, explain what the earlier proposal would have allowed
and what changed. Translate legal and procedural terms into everyday actions;
phrases such as "reserved procurement", "committee version" and "promulgation"
need an explanation. State approval by one chamber and uncertain current-law
status in plain words. Do not imply that a missing proposal repeals existing law.

Read the draft as a new reader: can they explain the issue and the change
without opening the link? If the necessary context and caveat cannot fit within
280 characters, skip the item. A difficult legislative item does not need a post
just because it is the only new development.

Include, in this order and only when present:

1. Results: calls resolved since the most recent earlier draft, hits and misses
   alike. Give the official outcome, our probability and whether the outcome
   happened.
2. Upcoming calls: open calls whose official event falls after today and within
   seven days. Name the event, the reference value and the estimated
   probability of the stated outcome.
3. Public actions with an official date and link: comment periods, voter or
   program registrations, application windows and filing deadlines. Say who
   can act and where. If the event page links to the service, the draft may use
   that verified destination. If linking to instructions, describe them as a guide.
   For consultations, say that the issuing agency takes
   comments from anyone, so readers don't mistake it for replying on X.
   If the notice conflicts with the form title about a proposal's year,
   keep the verified comment deadline and omit the disputed issuance year.
   If the deadline itself is unclear, hold the post. For fee waivers, name
   the fee, the eligibility conditions and the costs that still apply.
   When the brief gives a verified contact email for that project, copy it
   exactly, including underscores. Shorten the surrounding prose to fit.
4. Official news. When items 1–3 leave nothing new, select up to two confirmed
   changes in the brief that cite official sources. Otherwise, if space remains
   within the three-post limit, include at most one particularly consequential
   change alongside those posts. Keep items 1–3 in priority order.

   For this exception, require a new, officially verified decision or material
   change that directly affects people's income, costs, rights, obligations or
   access to public services. Name the affected group and explain the practical
   difference. A confirmed vote changing when contractors would pay contributions
   qualifies if the post makes any pending signature and start date clear.
   Routine agenda listings, speculation and repeats of another post do not qualify.

   For statistics, give the official figure, its period and what it is
   compared with. For legal or policy news, explain the concrete proposed or
   adopted change and who it affects. Keep the brief's caveat in plain words.
   When necessary context is absent from the brief, use only verified context
   in the item's case file in today's `cases_snapshot`; otherwise skip it.
   Add no causes, forecasts or advice.

Leave out calls whose event has passed but whose record is pending (they become
results once resolved), watchlist or procurement patterns about named companies
or people, data problems, anything addressed to Juan, and any investment,
trading, borrowing or betting language. Skip items already in any
`runs/*/x_post_es.md` from the previous seven days unless their status changed.
If nothing remains, write exactly `Hoy no hay borrador para X.`

On Fridays, replace items 1–4 with a recap of the week from
`weekly/<week>/weekly_brief.json`, in up to three posts:

- The week: top stories that fit in one short line each, with the official
  figure.
- One top legal or policy story that needs more explanation, written by the
  rules above, or none.
- Our calls: those resolved this week, hits and misses alike, and the
  probability of each open call whose official event falls in the next seven
  days.

The recap may repeat items drafted earlier in the week; every other rule still
applies.

Write plain Colombian Spanish: decimal comma and `%` without a space (12,25%),
dates such as "viernes 30 de octubre", and the word "probabilidad" next to every
probability so it cannot be read as the indicator's value. Separate posts with
a line containing only `---`. End every post with
`🤖 Hecho con IA · No es asesoría financiera` and link the official source when
it fits. Use a period for thousands (5.410,7).

Each post must fit X's 280 limit as X counts it: every URL counts 23;
characters in U+0000–U+10FF, U+2000–U+200D, U+2010–U+201F and U+2032–U+2037
count 1; everything else, including emoji and •, counts 2. After saving, run
`./.venv/bin/python scripts/render_x_drafts.py runs/YYYY-MM-DD/x_post_es.md`.
Correct any incomplete or oversized posts and rerun. Append the full rendered
section after the brief. Check that every saved post appears once, including
the final post's source, disclosure and closing fence.

Example of an upcoming-calls post:

    📅 Viernes 30 de octubre. Probabilidad estimada:

    • Que el Banco de la República suba su tasa de interés (hoy 12,25%): 65%
    • Que el desempleo de septiembre baje del 8,2% de hace un año (lo publica el DANE): 35%

    🤖 Hecho con IA · No es asesoría financiera

Example of a results post:

    Resultado de nuestras probabilidades:

    • Desempleo de septiembre (DANE): [valor oficial]. Le dimos 35% de probabilidad a que bajara del 8,2%, y [sí ocurrió / no ocurrió].

    🤖 Hecho con IA · No es asesoría financiera

Example of a consultation post:

    📝 Consulta pública hasta el 3 de noviembre: MinHacienda recibe comentarios de cualquier persona sobre un borrador de decreto para cooperativas de ahorro y crédito (servicios compartidos y corresponsales).
    https://www.minhacienda.gov.co/normativa/proyectos-de-decretos/2026
    🤖 Hecho con IA · No es asesoría financiera

Example of a public-action post:

    📍 ¿Te cambiaste de casa? Desde este sábado 31 de octubre puedes inscribir tu cédula en un nuevo puesto de votación para las elecciones de alcaldes, gobernadores, concejos y asambleas del 31 de octubre de 2027.
    https://www.registraduria.gov.co/Registraduria-Nacional-fijo-el-calendario-electoral-para-las-elecciones.html
    🤖 Hecho con IA · No es asesoría financiera

Example of an official-news post:

    📦 En septiembre, Colombia exportó bienes por 5.410,7 millones de dólares, 16,4% más que hace un año (DANE). Es un aumento en valor, no necesariamente en cantidades; no prueba que la producción se recupere.
    https://www.dane.gov.co/index.php/estadisticas-por-tema/comercio-internacional/exportaciones
    🤖 Hecho con IA · No es asesoría financiera

Example of a Friday recap post:

    📰 La semana en Colombia:
    • El Banco de la República mantuvo su tasa en 12,25% por 4 votos a 3; sus minutas dejan abierto el próximo paso.
    • Las exportaciones de septiembre subieron 16,4% frente a hace un año, en valor (DANE).
    🤖 Hecho con IA · No es asesoría financiera
