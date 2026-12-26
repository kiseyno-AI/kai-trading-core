# Weekly KRX opportunity review

This private command runs after the Saturday Core [monitor learning](MONITOR_LEARNING.md)
publication. It has no scheduler, API route, provider, plan, order, policy or
agent installation side effects. Failure leaves daily processing and trading independent.

## Inputs and invocation

Choose the Monday of a completed KRX week. Keep a private directory per week
outside Git. In the Exec checkout with its live KIS service environment, run
the two stored-only exports. Reuse the exact files on retry. The trade export
contains private data and must never be attached to a PR.

```sh
umask 077
.venv/bin/python scripts/export_weekly_trade_review.py \
  --require-runtime-mode live --start-at 2026-12-07T00:00:00+09:00 \
  --end-at 2026-12-12T00:00:00+09:00 --max-range-days 7 \
  --timeout-seconds 30 --output-dir "$PRIVATE_WEEK_DIR"
.venv/bin/python scripts/export_weekly_monitor_audits.py \
  --week-start 2026-12-07 --output "$PRIVATE_WEEK_DIR/audits.json"
```

From Core apps/api, use its Python environment and database settings.
The KRW 10 million below is an illustrative simulation parameter.

```sh
python -m app.internal.weekly_opportunity_review \
  --week-start 2026-12-07 --starting-cash-krw 10000000 \
  --watch-root "$CORE_ROOT/apps/api/var/decider-evaluation-refresh/watch-audit" \
  --side-agents-root "$CORE_ROOT/var/side-agents" \
  --execution-export "$PRIVATE_WEEK_DIR/latest.json" \
  --audit-export "$PRIVATE_WEEK_DIR/audits.json" \
  --output-dir "$PRIVATE_REPORT_DIR"
```

Use trusted local exports from the same installation. SHA-256 detects drift,
but cannot authenticate the producer. The Exec audit exporter owns the reason
allowlist. Core checks token syntax, count, uniqueness, date and hash. Each
session must reproduce the original weekly source hash with strict KRX close
cutoffs. The Core plan lookup is read-only, date and ID bounded and time limited.
A changed or missing artifact, truncation, invalid range or conflicting identity
is a review failure. Publish reports as owner-only YYYY-MM-DD.json. Identical
retries reuse the first report. Keep earlier evidence when investigating revisions.

## Interpretation

- Global live export counts may include other markets. Cases link by immutable
  Core decision, role, symbol and source and target dates. Weekly buy and sell
  fill counts are separate from realized entry-family outcomes. Unlinked fills
  leave unproven activity unknown. Unfilled orders alone cannot invalidate a
  proven empty fill list. Unmatched live decisions stay separate.
- New WAIT watches and carry positions are distinct. Missing observations,
  trade touches, directional asks and asks inside the chase limit have separate
  meanings. No trade low or ask proves an order fill. REJECT decisions without
  observations are outside this universe.
- For each role and the carry cohort, `plan_timing_counts` partitions decisions
  separately at the watch's in-range ask (`watch_ask`) and the paper ledger's
  ask entry (`paper_entry`). Both counters cover the full cohort, including
  open and unverified entries excluded from the return comparison.
  Each counter uses `plan_unknown` for no unique
  matching snapshot, then `no_ask_time` for no recorded ask receipt. Otherwise
  it compares `updated_at` to receipt time. `updated_by_receipt` includes
  equality and `updated_after_receipt` leaves the earlier state unknown.
  Absent buckets count as zero. See `touch.missing_watch` for decisions
  without watch records. A matched plan retains both receipt times in
  KST when available. For compatibility a missing watch receipt leaves
  `known_by_ask` null and a missing entry receipt leaves `known_by_entry`
  false. The CLI currently queries only target dates in the review week.
  Its carry plans therefore count as `plan_unknown` even with ledger entries.
  PostgreSQL can timestamp an update at transaction start. Neither bucket
  proves commit visibility or an active veto at the ask.
- Audit counts include retries. First and last timestamps cannot establish a
  continuous veto at a specific ask. Retrospective flag counts overlap and show
  both wins and losses on unbought cases. They do not establish causality.
- Compare the original model confidence and recorded plan score separately.
  Relax only one role's reference score by 0.5. Missing scores stay unknown.
  Plan sensitivity adds only planned decisions blocked solely by the named
  strategy codes. Pattern-and-score adds the pattern-rejected group alone.
  The main comparison requires an update timestamp no later than the
  simulated ask receipt. The end-of-day diagnostic can include changes after an exit.
- Replay uses only verified, complete new ask-to-bid round trips, frozen costs,
  shared simulated cash and displayed size. Equal-time entries precede exits,
  with snapshot ID as a deterministic tie-break. A failed exit leaves return
  unknown. Empty starting holdings and immediate reuse of proceeds are model
  assumptions. The closed subset omits unresolved exposure, prior reservations,
  broker constraints, queues and impact. Winners-only is a hindsight diagnostic.
  Neither this simulation nor a single week establishes an attainable maximum.
- The report always denies promotion. Review coverage first. Freeze candidate
  rules before observing later weeks, purge overlapping outcomes, preserve failed
  trials, and require separate validation before any strategy or contract change.

## Prospective WAIT experiment

The separate shadow command freezes one question before observing outcomes.
Would removing signal-decider WAITs with the initial reason
`extended_entry_price` improve the Core preopen monitor simulation? Short-term
entries, even on the same symbol, stay in both arms. A decision needs to be
known after registration. The first cohort starts on the next KST Monday.
Historical reviews cannot enter the trial.

Run from Core apps/api on a trusted host. Use the same reviewed revision,
a private trial directory and the same OpenClaw workspaces throughout.
Keep the trial SHA-256 printed by registration separately as PIN.
The CLI uses the system clock. It accepts no historical capture time.

```sh
umask 077
python -m app.internal.weekly_forward_trial register \
  --root "$TRIAL" --agent-root "$HOME/.openclaw"
python -m app.internal.weekly_forward_trial capture \
  --root "$TRIAL" --pin "$PIN" --agent-root "$HOME/.openclaw"
python -m app.internal.weekly_forward_trial assess \
  --root "$TRIAL" --pin "$PIN" --review "$PRIVATE_REPORT_DIR/$MONDAY.json" \
  --watch-root "$CORE_ROOT/apps/api/var/decider-evaluation-refresh/watch-audit"
python -m app.internal.weekly_forward_trial status --root "$TRIAL" --pin "$PIN"
```

- Register once. Schedule capture once per KRX day within two hours before
  exchange open. Both ends of the bounded read-only transaction must be
  inside that window. On retries the first valid snapshot wins. Missing,
  late and ambiguous inputs cannot be reconstructed from closing plan state.
  The manifest binds the entry policy version, policy fingerprint, both
  workspace AGENTS.md hashes, cash and rule thresholds. The hashes cover
  those files, not the entire deployed model or every invocation.
- Assess consecutive Monday cohorts after the weekly review, earliest
  Saturday 09:00 KST. Retain contract.json, preopen/ and weeks/ outside Git.
  Identical retries reuse sealed reports. Report hashes, session digests,
  chained parents and decision IDs protect against accidental revisions,
  week gaps and repeated observations. Keep private backups. Hashes require
  trusted local storage and do not authenticate the source.
- Start each week flat with KRW 10 million in each arm. Share available cash
  and quote depth across roles within an arm. Require entry and exit
  verification and a frozen or stored plan quantity. A complete untouched
  watch adds no trade. A changed week needs an executable exclusion.
  Only removing all proven entries leaves an all-cash candidate at 0%.
  Insufficient cash, shared size conflicts, reference sizes, missing
  evidence or unclosed exposure hold review. Do not skip such weeks.
  An incomplete week restarts the review window from zero while retaining
  the full risk history. A new eight-week sample must accumulate. Require
  ledger enrollment within one minute of the open. Count a pending watch
  as untouched only with an observed ask in the final 15 minutes. This
  coverage check cannot prove uninterrupted streaming.
- The research defaults require eight changed weeks. In both ordinary
  and +100 bp round-trip cost runs require positive cumulative candidate
  P&L and at least 0.05 percentage points mean weekly advantage on changed
  weeks even after dropping the best difference. This sensitivity check
  supplies no statistical guarantee. The strongest result is
  `ready_for_review`. Every state retains the baseline and denies promotion.
- Stop the shadow candidate on contract drift, a single weekly lag of
  1 percentage point or a drawdown of 3% of the initial simulated cash
  from peak cumulative P&L at weekly closes, including stressed runs.
  These fixed-notional limits are research defaults. A stop is terminal
  for that experiment, including after review readiness. Inspect the
  evidence before registering any replacement.

The frozen preopen cohort can differ from later intraday eligibility.
Late decisions, actual Exec veto timing, reservations, existing holdings,
account constraints and broker fills are outside the paired model.
Do not use a positive result as authority to order, merge, install an
agent, activate a policy or restore a retired version. A capture, assessment
or integrity failure leaves live Core, Exec and protective sells unchanged.
