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
- Audit counts include retries. First and last timestamps cannot establish a
  continuous veto at a specific ask. Retrospective flag counts overlap and show
  both wins and losses on unbought cases. They do not establish causality.
- Compare the original model confidence and recorded plan score separately.
  Relax only one role's reference score by 0.5. Missing scores stay unknown.
  Plan sensitivity adds only planned decisions blocked solely by the named
  strategy codes. Pattern-and-score adds the pattern-rejected group alone.
  The main comparison requires a plan version available by the simulated ask
  receipt. The end-of-day diagnostic can include changes after an exit.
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
