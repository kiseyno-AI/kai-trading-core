# Matched stock research

Run from `apps/api` in a separate research checkout. The replay opens a bounded
read-only PostgreSQL transaction, then reads the local KRX tapes, including
committed WAL observations. Keep all results private.

    python -m app.analytics.agent_comparison_replay --tape "$TAPE" --first YYYY-MM-DD --last YYYY-MM-DD

Dates are KRX entry dates. An optional `--as-of` needs an explicit offset.
Use the stored numeric inputs and original agent responses available before
the opening. Each stock enters at the first valid ask from open +5 to +10
minutes. Mark each session and sell at the first valid bid from close −20
to −10 minutes. Both exchange time and receipt must fall in the window,
with at most three seconds between them. Last prices, untimed quotes,
crossed books and missing sizes are ineligible.

This estimates allocation within an already selected population. Every arm
holds the same matched stocks, even those rejected by a decider. Only
quantities vary. It does not estimate the outcome of executing a WAIT plan.
A decider has already read the summaries. Comparisons are descriptive.

| Code | Input |
| --- | --- |
| EQ | Equal weight |
| N | Mean percentile of 5-day return and volume ratio for short, or 20-day return and quality for signal |
| E, T, F | Closing data grade, positive technical direction without high extension, fundamental quality grade |
| S | All three summaries |
| D | Stored decider confidence for buy or wait, reject and avoid-chase ranked below those |
| NS-E, NS-T, NS-F | Numeric plus summaries leaving out the named input |

Within role and date, average percentile ranks with tied values sharing a
rank. Missing values receive the midpoint. Constant or absent factors cannot
change combined weights. Check `varying_cohorts` before interpreting a
difference. Starting hypothetical capital is KRW 10 million per arm, with
90% of the lowest arm balance shared as the next group's sizing basis.
Integer shares use half to one and a half equal slots, capped by ask depth.
Unfilled slots stay in cash. Actual invested amounts can differ by arm. Each arm retains its own realized balance.

Report the book spread, commission, sale tax and per-side slippage assumption
through the fill prices and `costs`. A pending group contributes no result.
Missing marks or insufficient exit depth quarantine the whole group rather
than dropping a potential loser. No completed group means null return and
drawdown. Drawdown uses net bid marks once per session. Price returns exclude
corporate actions and distributions, so check splits, mergers and dividends
before interpreting results. Non-overlapping groups count the entry date
as day one and reserve their full horizon even when incomplete.

## Prospective coverage

Use a new owner-only directory for each experiment and restrict writes to
the research runner. The following commands are independent of Core startup
and the production daily pipeline. They install no timers.

    python -m app.analytics.agent_forward freeze --root "$PANEL"
    python -m app.analytics.agent_forward supplement --root "$PANEL" --tape "$TAPE"
    python -m app.analytics.agent_forward evaluate --root "$PANEL" --tape "$TAPE"

Freeze during the ten minutes before open. The first date anchors subsequent
3-session short and 5/20/60-session signal groups. Each due role freezes
up to ten names ordered by a deterministic hash of date and symbol.
A later pre-open check can fill a missing role without replacing saved rows.
The packet preserves the full eligible code list and checks sample membership
on every read. Inspect `missing_panels` by role and horizon and `invalid_panels`
for corrupt role files. A checksum detects accidental changes, which assumes
a trusted local writer. Run evaluate after close.

Sampling is offline unless `--online` is supplied to the supplement command.
Allow one minute for existing books before checking the remaining entry
or mark window. Follow ongoing research positions independent of today's
live universe. Request only missing observations from the existing KIS
asking-price endpoint. Use the existing token cache and shared limiter.
A given private root allows at most 20 entry and 40 mark attempts per day,
one per symbol in each slot, at least three seconds apart. Never run
multiple online roots for the same account. A provider failure halts the
slot. A quote without a business date is tagged as receipt-day evidence.
No fallback can synthesize an earlier observation or submit an order.

If a sender exits with a reserved attempt, leave the file intact. The affected
slot stops for that day to prevent a duplicate request. Subsequent slots have
separate ledgers. A crash may leave a private staging directory that is never
reused. Never reset a slot to recover a missing historical price.
