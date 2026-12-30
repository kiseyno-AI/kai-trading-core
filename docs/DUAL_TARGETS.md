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

When the upstream ledger is still behind at 19:00 KST on the pending
session, `dual_job` reports `waiting_upstream` and preserves the existing
plan. Historical flow repairs observed at 02:00 after a plan freezes stay
in `flow_repairs` until that session settles. This preserves the sequence
used for the morning preview. If recalculation disagrees, the preview
still refuses that session. A repeat capture also verifies the saved
result and its observation time. Preserve conflicting records for investigation.
