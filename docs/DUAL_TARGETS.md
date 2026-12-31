# ETF targets for a new allocation

From `apps/api`, use the same two private directories and independently pinned
dual seed SHA-256 as the installed dual paper job.

```sh
python -B -m app.krx_archive.dual_targets \
  --root "$DUAL_ETF" --upstream "$DUAL_OBSERVATIONS" --seed-sha "$DUAL_SEED_SHA"
```

This read-only preview examines the two local ledgers and their seeds. It
recomputes the current guard and dual decisions, checks the prior state and
session sequence, and compares the recorded reference closes. Each signal must
have been recorded after 19:00 KST on the source day and before 08:00 on the
next XKRX session. The CLI reads the current clock. Missing, expired, conflicting
or unreproducible evidence returns a nonzero exit with no target payload.
A missing final flow observation can reproduce the scheduled morning fallback
with zero leveraged exposure and a `flow_unavailable` warning. Verification
concerns the local records, with no independent live source check.

Each invocation starts with two hypothetical KRW 5,000,000 budgets and no
holdings. Only the first of five KRW 1,000,000 lots is modeled. The two books
share the same equity signal. A monthly guard halves the broad target before
whole-share sizing. In a qualifying uptrend the conditional book targets up to
75% of its equity allocation in the 2× ETF. The plain book stays unleveraged.
New purchases must fit a 3:1 leveraged-to-plain value limit, both within the
rotating lot and across the account. Sizing checks whole shares and checks
the limit again at the simulated fill price. Price drift can reduce purchases
without causing an unscheduled sale. Already frozen 50% orders keep their
original 1:1 limit.

The existing joint foreign selloff or unavailable flow protection converts
leveraged positions across all five lots at the next open. After a block,
re-entry requires a close above the 10-session average and a qualifying
uptrend. Only the scheduled lot resumes leverage. Replace the paper job and
the preview together between capture windows, preserving both ledgers and
settling prior orders as frozen. Do not regenerate missed targets.

The response shows each model's reference window, target
and change from zero for KODEX 200 (`069500`), KODEX Leverage (`122630`) and
the three-year Treasury ETF (`114260`). Prices are the source session's closes.

The JSON always sets `executable` to false. The preview ignores existing
positions and simulated orders. It cannot verify deposits, separate cash in a
shared account, check leverage eligibility or reconcile fills. It neither
persists state nor calls the broker, agents or execution service. An elapsed
opening or closing window remains visible until the end of the session date
while the frozen signal is available. Never carry it into a later window.

Use the optional `--destination` with a separate existing, owner-only directory
to retain the first successful preview per KRX date. Schedule after the 08:00
KST cutoff and before the exchange open. An invocation after open never creates
a file. Each record answers what an empty pair would target on that date.
Never accumulate these first-lot scenarios or treat them as an order ledger.

Before the first freeze, check for repairable gaps in the last 48 KRX
sessions. When the latest flow arrives, reuse that futures response for
the nearest missing session, with its own spot and turnover checks.
Keep a confirmed latest row even if the earlier row remains provisional.
Retry the missing session at 02:00 KST or in the final 07:00 window once
the latest row is present. Each external request can cover up to two
sessions. Spot and turnover checks read only the local database. The
daily limit stays at four requests with at least 30 minutes between them.
A gap yields `waiting_flow` until 07:30 on the trading day, extended to
07:45 for backoff or `core_busy`. At the deadline an incomplete sequence
keeps leverage off. From 07:45 to 08:00 use stored inputs only. An already
frozen allocation remains immutable.

When the upstream ledger is still behind at 19:00 KST on the pending
session, `dual_job` reports `waiting_upstream` and preserves the existing
plan. Historical flow repairs observed at 02:00 after a plan freezes stay
in `flow_repairs` until that session settles. This preserves the sequence
used for the morning preview. If recalculation disagrees, the preview
still refuses that session. A repeat capture also verifies the saved
result and its observation time. Preserve conflicting records for investigation.

For delayed paper marks, `dual_job` checks the sibling `daily` archive
beside the observation directory before requesting 122630. The folder
date is the following XKRX session. The FSC receipt must identify the
original price date, collection session, ETF operation, row count and
observation time. A conflicting receipt or quote produces
`waiting_fsc_price` without changing the ledger or public budget.
If the receipt or fund is absent, the existing public quote limit applies
(four attempts per Seoul date, at least 30 minutes apart). Each new
record identifies its 122630 source in `fund_source`. Recovery marks one
session per invocation and leaves missed plans unfilled.

## Inventory-based allocation variants

After verifying the preview, call `dual_rebalance.freeze_half` before the
session open for the 50% allocation. Only a qualifying 75% research signal
is resized. A zero signal stays zero. The ordinary book is unchanged.
Keep this frozen plan with its `leverage_cap` of 0.5 and call `deltas_half`
on current, segregated inventory. The original `freeze` and `deltas`
pair remains the 75% research variant. Each pair validates its own target
fractions, unique lot windows in chronological order and fresh two-sided
quotes for all three ETFs. A missing allocation marker always invalidates
a funded half-cap plan. The paper settlement job reads its own ledger
and never consumes these inventory-based targets.

For a 50% allocation, leveraged purchases at the ask require at least the
same value of settled ordinary equity at the bid within the lot and across
the five lots. Unfilled ordinary purchases supply no backing. Reservations
in another lot defer leverage additions. When reducing risk, leveraged
sales take priority. Retain enough ordinary shares to cover remaining
leverage at current quotes. Price drift by itself never schedules a sale.

Both variants return non-executable calculations. The caller must verify
funding, eligibility and balances, reserve each change exactly once,
reconcile fills and refresh inventory before requesting more changes.
The offline fixture `tests.four_etf_lab.exercise(inventory, stage, half=True)`
uses the same prices and signals as the study to replay the capped variant.
